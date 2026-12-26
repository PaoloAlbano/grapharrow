"""Native binding-table execution for ANA pattern and aggregate operations."""

from __future__ import annotations

import math
import sys
from collections import defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from functools import cmp_to_key
from heapq import nlargest, nsmallest
from itertools import islice
from typing import Any, overload
from uuid import uuid4

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.ana.handles import EntityPayload, EntityReference, _preview, entity_identity
from grapharrow.ana.values import (
    _bool_arg,
    _distinct_projection_vars,
    _int_arg,
    _metric_identity,
    _metric_scalar_value,
    _normalize_aggregate_select_to_group_by,
    _normalize_pattern_var_references,
    _optional_count_source_from_group_by,
    _pattern_var_contexts,
    _predicate,
    _row_property,
    _validate_membership_operand,
    equal,
)
from grapharrow.core import property_codec
from grapharrow.use_cases.ana_seed import select_node_ids

_BATCH_SOURCE_THRESHOLD = 8
_EDGE_ROW_BATCH_SIZE = 256
_MAX_SELECTIVE_EDGE_SOURCES = 32
_EDGE_PROPERTY_BATCH_SIZE = 2048


@dataclass(frozen=True, slots=True)
class TraversalScan:
    """Share the snapshot columns and reuse the relationship type mask across batches."""

    edges: pa.Table
    relationship_mask: pa.ChunkedArray | None

    @classmethod
    def for_relationship(cls, edges: pa.Table, rel_type: str) -> TraversalScan:
        mask = pc.equal(edges["rel_type"], rel_type)
        matches = pc.sum(mask).as_py() or 0
        if matches == edges.num_rows:
            return cls(edges, None)
        # A small relation is cheaper to scan repeatedly after one compaction.
        if matches * 4 <= edges.num_rows:
            return cls(edges.filter(mask), None)
        return cls(edges, mask)


def source_node_id(value: Any, owner: str) -> int:
    reference = entity_identity(value)
    if not isinstance(reference, EntityReference) or reference.owner != owner:
        raise ValueError("Source entity does not belong to this workflow")
    return int(reference.key)


def edges_for_sources(
    edges: pa.Table,
    node_ids: list[int],
    source_columns: tuple[str, ...],
    *,
    relationship_mask: pa.ChunkedArray | None = None,
    batch: bool = True,
    max_batch_rows: int | None = None,
    prefiltered: bool = False,
) -> Iterator[Iterable[dict[str, Any]]]:
    """Resolve candidates for each source without changing edge or input order."""
    if not batch or len(node_ids) < _BATCH_SOURCE_THRESHOLD:
        for node_id in node_ids:
            mask = pc.equal(edges[source_columns[0]], node_id)
            if len(source_columns) == 2:
                mask = pc.or_(mask, pc.equal(edges[source_columns[1]], node_id))
            if relationship_mask is not None:
                mask = pc.and_(mask, relationship_mask)
            yield _edge_rows(edges.filter(mask))
        return

    source_ids = set(node_ids)
    candidates = edges
    if not prefiltered:
        keys = pa.array(list(source_ids), type=pa.int64())
        mask = pc.is_in(edges[source_columns[0]], keys)
        if len(source_columns) == 2:
            mask = pc.or_(mask, pc.is_in(edges[source_columns[1]], keys))
        if relationship_mask is not None:
            mask = pc.and_(mask, relationship_mask)
        candidates = edges.filter(mask)
    if max_batch_rows is not None and candidates.num_rows > max_batch_rows:
        yield from edges_for_sources(candidates, node_ids, source_columns, batch=False)
        return
    buckets: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for edge in candidates.to_pylist():
        primary = edge[source_columns[0]]
        if primary in source_ids:
            buckets[primary].append(edge)
        if len(source_columns) == 2:
            secondary = edge[source_columns[1]]
            if secondary != primary and secondary in source_ids:
                buckets[secondary].append(edge)
    for node_id in node_ids:
        yield buckets.get(node_id, [])


def traversal_targets(
    scan: TraversalScan,
    node_ids: list[int],
    columns: tuple[str, ...],
    allowed: range | set[int],
    *,
    prefiltered: bool = False,
) -> set[int]:
    """Return complete branch membership independently of the visible row limit."""
    edges = scan.edges
    if not node_ids or not allowed:
        return set()

    def filter_targets(values: pa.Array | pa.ChunkedArray) -> set[int]:
        unique = pc.unique(values).to_pylist()
        if isinstance(allowed, set):
            return set(unique) & allowed
        return {node_id for node_id in unique if node_id in allowed}

    if prefiltered and len(columns) == 1:
        target = "dst_id" if columns[0] == "src_id" else "src_id"
        return filter_targets(edges[target])
    targets: set[int] = set()
    keys = pa.array(list(set(node_ids)), type=pa.int64())
    for column in columns:
        values = edges["dst_id" if column == "src_id" else "src_id"]
        mask = pc.is_in(edges[column], keys)
        if scan.relationship_mask is not None:
            mask = pc.and_(mask, scan.relationship_mask)
        targets.update(filter_targets(pc.filter(values, mask)))
    return targets


def _edge_rows(edges: pa.Table) -> Iterator[dict[str, Any]]:
    """Decode a bounded batch at a time so limited traversals can stop early."""
    for batch in edges.to_batches(max_chunksize=_EDGE_ROW_BATCH_SIZE):
        yield from batch.to_pylist()


def validate_filter(flt: dict[str, Any]) -> None:
    """Reject invalid predicates even when an earlier filter empties the rows."""
    op = str(flt.get("op", "eq"))
    if op not in {
        "eq",
        "eq_ci",
        "neq",
        "gt",
        "gte",
        "lt",
        "lte",
        "gte_or_null",
        "lte_or_null",
        "contains",
        "not_contains",
        "in",
        "not_in",
        "is_null",
        "is_not_null",
    }:
        raise ValueError(f"Unsupported filter op: {op}")
    _validate_membership_operand(op, flt.get("value"))


def _seed_ids(backend: Any, args: dict[str, Any]) -> tuple[list[int], str]:
    label = str(args["start_label"])
    variable = str(args.get("start_as") or label.lower())
    nodes = backend._label_ids.get(label, [])
    if args.get("from"):
        handle = backend._handle(str(args["from"]))
        backend._guard_large_handle_input(
            handle,
            tool="pattern_query",
            var=variable,
            args=args,
            alternatives=["start from a more selective search handle"],
        )
        allowed = set()
        for row in handle.rows:
            if variable not in row:
                continue
            allowed.add(source_node_id(row[variable], backend._owner))
        nodes = [node for node in nodes if node in allowed]
    return nodes, variable


@overload
def initial_rows(
    backend: Any, args: dict[str, Any], filters: None = None
) -> tuple[list[dict[str, Any]], str]: ...


@overload
def initial_rows(
    backend: Any, args: dict[str, Any], filters: list[dict[str, Any]]
) -> tuple[Iterable[dict[str, Any]], str]: ...


def initial_rows(
    backend: Any,
    args: dict[str, Any],
    filters: list[dict[str, Any]] | None = None,
) -> tuple[Iterable[dict[str, Any]], str]:
    label = str(args["start_label"])
    nodes, variable = _seed_ids(backend, args)
    if filters:

        def selected_rows() -> Iterator[dict[str, Any]]:
            selected = select_node_ids(
                backend,
                label,
                nodes,
                filters,
                lambda props, flt: matches({variable: {"properties": props}}, flt),
            )
            for entity in backend._materialize_nodes(selected):
                yield {variable: entity, "__rel_ids": []}

        # Predicate evaluation remains lazy, after eager hop validation, just
        # like the original filter pipeline.
        return selected_rows(), variable
    return [
        {variable: entity, "__rel_ids": []} for entity in backend._materialize_nodes(nodes)
    ], variable


def extend_rows(
    backend: Any,
    rows: list[dict[str, Any]],
    source: str,
    hop: dict[str, Any],
    index: int,
    *,
    exclude_traversed: bool = True,
) -> tuple[list[dict[str, Any]], str]:
    expanded, target = iter_extend_rows(
        backend, rows, source, hop, index, exclude_traversed=exclude_traversed
    )
    return list(expanded), target


def _validate_hop(backend: Any, source: str, hop: dict[str, Any], index: int) -> None:
    if hop.get("direction", "out") not in {"in", "out"}:
        raise ValueError("Pattern direction must be 'out' or 'in'")
    rel_type = str(hop["relationship_type"])
    if rel_type not in backend._relationship_types:
        raise ValueError(f"Unknown relationship_type {rel_type!r}")
    target = str(hop.get("as") or str(hop["target_label"]).lower())
    if str(hop.get("rel_as") or f"r{index}") in {source, target}:
        raise ValueError("Relationship and node variables must be distinct")


def iter_extend_rows(
    backend: Any,
    rows: Iterable[dict[str, Any]],
    source: str,
    hop: dict[str, Any],
    index: int,
    *,
    exclude_traversed: bool = True,
    max_rows: int | None = None,
    distinct: bool = False,
    matched_node_ids: set[int] | None = None,
    required_bindings: set[str] | None = None,
    selective_edge_properties: bool = False,
) -> tuple[Iterator[dict[str, Any]], str]:
    """Validate a hop eagerly and expand bounded input batches in binding order."""
    rel_type = str(hop["relationship_type"])
    target_label = str(hop["target_label"])
    target = str(hop.get("as") or target_label.lower())
    rel_var = str(hop.get("rel_as") or f"r{index}")
    direction = str(hop.get("direction", "out"))
    _validate_hop(backend, source, hop, index)
    topology = (
        backend._traversal_scan(rel_type)
        if selective_edge_properties and backend._edge_topology_only
        else None
    )
    source_column, target_column = (
        ("src_id", "dst_id") if direction == "out" else ("dst_id", "src_id")
    )
    label_nodes = backend._label_ids.get(target_label, ())
    target_ids = label_nodes if isinstance(label_nodes, range) else set(label_nodes)
    keep_target = required_bindings is None or target in required_bindings

    def matching_edges(
        batch: list[dict[str, Any]], scan: TraversalScan, *, properties: bool
    ) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
        candidates = backend._edges_for_sources(
            rel_type,
            [source_node_id(row[source], backend._owner) for row in batch],
            (source_column,),
            properties=properties,
            max_batch_rows=4096,
            scan=scan,
        )
        for row, selected in zip(batch, candidates, strict=True):
            for edge in selected:
                edge_id = str(edge["edge_id"])
                target_id = edge[target_column]
                if target_id not in target_ids:
                    continue
                if exclude_traversed and edge_id in row.get("__rel_ids", []):
                    continue
                if target in row and entity_identity(row[target]) != EntityReference(
                    backend._owner, str(target_id)
                ):
                    continue
                if rel_var in row and str(row[rel_var]["id"]) != edge_id:
                    continue
                yield row, edge

    def bind(row: dict[str, Any], edge: dict[str, Any], properties: str) -> dict[str, Any]:
        edge_id = str(edge["edge_id"])
        expanded = row.copy()
        if keep_target:
            expanded[target] = backend._node(edge[target_column])
        expanded[rel_var] = {
            "id": edge_id,
            "type": rel_type,
            "start": str(edge["src_id"]),
            "end": str(edge["dst_id"]),
            "properties": property_codec.loads(properties, public=True),
        }
        expanded["__rel_ids"] = [*row.get("__rel_ids", []), edge_id]
        return expanded

    def expand() -> Iterator[dict[str, Any]]:
        emitted = 0

        def admitted(
            pairs: Iterable[tuple[dict[str, Any], dict[str, Any]]],
        ) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
            nonlocal emitted
            for row, edge in pairs:
                if matched_node_ids is not None:
                    target_id = edge[target_column]
                    duplicate = target_id in matched_node_ids
                    matched_node_ids.add(target_id)
                    if (max_rows is not None and emitted >= max_rows) or distinct and duplicate:
                        continue
                emitted += 1
                yield row, edge

        inputs = iter(rows)
        full_scan = None
        while batch := list(islice(inputs, _EDGE_ROW_BATCH_SIZE)):
            if (
                topology is not None
                and full_scan is None
                and len(batch) <= _MAX_SELECTIVE_EDGE_SOURCES
            ):
                # Bound property reads without restarting the topology traversal.
                candidates = admitted(matching_edges(batch, topology, properties=False))
                while visible := list(islice(candidates, _EDGE_PROPERTY_BATCH_SIZE)):
                    properties = backend._edge_properties_for_ids(
                        {edge["edge_id"] for _, edge in visible}
                    )
                    for row, edge in visible:
                        yield bind(row, edge, properties[edge["edge_id"]])
                    del properties
                continue

            # Expansions with broad source batches share one full Arrow scan.
            if full_scan is None:
                full_scan = backend._traversal_scan(rel_type, properties=True)
            for row, edge in admitted(matching_edges(batch, full_scan, properties=True)):
                yield bind(row, edge, edge["properties_json"])

    return expand(), target


def matches(row: dict[str, Any], flt: dict[str, Any]) -> bool:
    actual = _row_property(row, str(flt["var"]), str(flt["property"]))
    expected = flt.get("value")
    op = str(flt.get("op", "eq"))
    _validate_membership_operand(op, expected)
    if op in {"is_null", "is_not_null"}:
        return bool(_predicate(actual, op, expected))
    if op in {"gte_or_null", "lte_or_null"}:
        return actual is None or matches(row, {**flt, "op": op.split("_", 1)[0]})
    if actual is None or expected is None:
        return False
    if flt.get("value_type") == "integer":
        expected = int(expected)
    if op == "eq_ci":
        return str(actual).lower() == str(expected).lower()
    if op in {"eq", "neq"}:
        return equal(actual, expected) == (op == "eq")
    return bool(_predicate(actual, op, expected))


def _binding_properties(
    backend: Any, label: str, fields: set[str], *, edge: bool = False
) -> dict[int, dict[str, Any]]:
    """Read only the requested fields, falling back to canonical values for unsafe projections."""
    if not fields:
        return {}
    graph = backend._application.use_cases.graph
    snapshot = backend._state.snapshot
    key = "edge_id" if edge else "node_id"
    reserved = {"edge_id", "src_id", "dst_id"} if edge else {"node_id"}
    columns = [key, *sorted(fields)]
    if not fields & reserved:
        try:
            table = (
                graph.load_edge_property_table(snapshot=snapshot, rel_type=label, columns=columns)
                if edge
                else graph.load_node_property_table(snapshot=snapshot, label=label, columns=columns)
            )
        except (KeyError, pa.ArrowInvalid):
            # An unknown property is valid in a pattern and evaluates to null.
            table = None
        if table is not None and all(name in table.column_names for name in columns):
            encodings = {
                name: (table.schema.field(name).metadata or {}).get(b"grapharrow.encoding")
                for name in columns
            }
            if not encodings[key] and all(
                encodings[name] in ({None, b"json"} if edge else {b"native", b"json"})
                for name in fields
            ):
                encoded = [name for name in fields if encodings[name] == b"json"]
                projected = {}
                for row in table.to_pylist():
                    identifier = row.pop(key)
                    for name in encoded:
                        if row[name] is not None:
                            row[name] = property_codec.loads(row[name], public=True)
                    projected[identifier] = row
                return projected

    # Reserved names, lossy numeric projections and older layouts require the original map.
    if edge:
        canonical = backend._traversal_scan(label, properties=True)
        edges = canonical.edges
        if canonical.relationship_mask is not None:
            edges = edges.filter(canonical.relationship_mask)
        rows = edges.select(["edge_id", "properties_json"])
    else:
        rows = backend._nodes(label).select(["node_id", "properties_json"])
    return {
        row[key]: property_codec.loads(row["properties_json"], public=True)
        for row in rows.to_pylist()
    }


def _relationship_rows(
    backend: Any, args: dict[str, Any], filters: list[dict[str, Any]]
) -> Iterator[dict[str, Any]]:
    """Bind a single hop by ID, preserving seed order and parallel relationships."""
    nodes, source = _seed_ids(backend, args)
    hop = args["hops"][0]
    target, rel = hop["as"], hop["rel_as"]
    rel_type = hop["relationship_type"]
    target_label = hop["target_label"]
    labels = backend._label_ids.get(target_label, ())
    if not nodes or not labels:
        return
    targets = labels if isinstance(labels, range) else set(labels)
    source_column, target_column = (
        ("src_id", "dst_id") if hop["direction"] == "out" else ("dst_id", "src_id")
    )
    fields: dict[str, set[str]] = defaultdict(set)
    required = {item["var"] for item in args.get("metrics") or []}
    for items in (
        filters,
        *(args.get(key) or [] for key in ("select", "group_by", "metrics", "order_by")),
    ):
        for item in items:
            if (
                "var" in item
                and item.get("property")
                and item.get("op") not in {"count", "count_distinct"}
            ):
                fields[item["var"]].add(item["property"])
    required.update(fields)
    if not any(args.get(k) for k in ("select", "group_by", "metrics")):
        required.update((source, target))
    properties = {
        source: _binding_properties(backend, args["start_label"], fields[source]),
        target: _binding_properties(backend, target_label, fields[target]),
        rel: _binding_properties(backend, rel_type, fields[rel], edge=True),
    }

    def bind_node(var: str, identifier: int) -> EntityPayload:
        entity = EntityPayload(properties=properties[var].get(identifier, {}))
        entity.reference = EntityReference(backend._owner, str(identifier))
        return entity

    seed_filters = [flt for flt in filters if flt["var"] == source]
    remaining = [flt for flt in filters if flt["var"] != source]
    scan = backend._traversal_scan(rel_type)
    for start in range(0, len(nodes), _EDGE_ROW_BATCH_SIZE):
        batch = nodes[start : start + _EDGE_ROW_BATCH_SIZE]
        candidates = backend._edges_for_sources(
            rel_type, batch, (source_column,), max_batch_rows=4096, scan=scan
        )
        for identifier, selected in zip(batch, candidates, strict=True):
            seed: dict[str, Any] = (
                {source: bind_node(source, identifier)} if source in required else {}
            )
            if not all(matches(seed, flt) for flt in seed_filters):
                continue
            for edge in selected:
                target_id = edge[target_column]
                if target_id not in targets:
                    continue
                edge_id = edge["edge_id"]
                row = seed.copy()
                if target in required:
                    row[target] = bind_node(target, target_id)
                if rel in required:
                    row[rel] = {"id": str(edge_id), "properties": properties[rel].get(edge_id, {})}
                if all(matches(row, flt) for flt in remaining):
                    yield row


def prepare_pattern(
    backend: Any,
    args: dict[str, Any],
    *,
    require_hops: bool = False,
    limit_final_rows: bool = False,
    project_aggregate_bindings: bool = False,
    single_relationship: bool = False,
    selective_edge_properties: bool = False,
) -> tuple[Iterable[dict[str, Any]], str, dict[str, Any], set[int] | None]:
    hops = list(args.get("hops") or [])
    if require_hops and not hops:
        raise ValueError("multi_hop_query requires at least one hop")
    if any(not isinstance(hop, dict) for hop in hops):
        raise ValueError("Each hop must be an object")
    contexts = _pattern_var_contexts(str(args["start_label"]), args.get("start_as"), hops)
    normalized = _normalize_pattern_var_references(
        _normalize_aggregate_select_to_group_by(dict(args)),
        contexts,
    )
    filters = list(normalized.get("filters") or [])
    for index, hop in enumerate(hops):
        for item in hop.get("relationship_filters") or []:
            filters.append({"var": str(hop.get("rel_as") or f"r{index}"), **item})
    normalized_filters = []
    for flt in filters:
        if not isinstance(flt, dict) or str(flt.get("var")) not in contexts:
            raise ValueError("Filter references an unknown pattern variable")
        normalized_filters.append(
            backend._normalize_filter_for_context(
                flt,
                contexts=contexts,
                context="pattern_query.filters",
            )
        )
        validate_filter(normalized_filters[-1])
    backend._validate_projection_context_properties(normalized, contexts, context="pattern_query")
    for metric in normalized.get("metrics") or []:
        if metric.get("var") not in contexts:
            raise ValueError("Metric references an unknown pattern variable")
        if metric.get("op") not in {"count", "count_distinct", "sum", "avg", "min", "max"}:
            raise ValueError(f"Unsupported metric op: {metric.get('op')}")
    start = str(normalized.get("start_as") or str(normalized["start_label"]).lower())
    if single_relationship:
        hop = hops[0]
        target = str(hop["as"])
        _validate_hop(backend, start, hop, 0)
        # Repeated variables and whole-binding metrics need the original bindings.
        if start != target and all(
            item["op"] in {"count", "count_distinct"} or item.get("property")
            for item in normalized.get("metrics") or []
        ):
            return (
                _relationship_rows(backend, normalized, normalized_filters),
                target,
                normalized,
                None,
            )
    initial, current = initial_rows(
        backend,
        normalized,
        [flt for flt in normalized_filters if str(flt["var"]) == start],
    )
    rows = initial
    matched_node_ids: set[int] | None = None
    pending = list(normalized_filters)

    def filter_bound(bound: set[str]) -> None:
        nonlocal rows, pending
        ready = [flt for flt in pending if str(flt["var"]) in bound]
        rows = (row for row in rows if all(matches(row, flt) for flt in ready))
        pending = [flt for flt in pending if str(flt["var"]) not in bound]

    bound = {current}
    filter_bound(bound)
    aggregate_bindings = None
    if project_aggregate_bindings and normalized.get("metrics"):
        aggregate_bindings = {str(flt["var"]) for flt in normalized_filters}
        aggregate_bindings.update(
            str(item["var"])
            for key in ("select", "group_by", "metrics", "order_by")
            for item in normalized.get(key) or []
            if item.get("var") is not None
        )
    for index, hop in enumerate(hops):
        max_rows = None
        final_hop = index == len(hops) - 1
        if (
            limit_final_rows
            and final_hop
            and normalized.get("limit") is not None
            and not pending
            and not any(
                normalized.get(key) for key in ("select", "group_by", "metrics", "order_by")
            )
        ):
            max_rows = _int_arg(normalized, "limit", 1, min_value=1)
            matched_node_ids = set()
        rows, current = iter_extend_rows(
            backend,
            rows,
            current,
            hop,
            index,
            max_rows=max_rows,
            distinct=_bool_arg(normalized.get("distinct")),
            matched_node_ids=matched_node_ids,
            selective_edge_properties=selective_edge_properties,
            required_bindings=(
                bound | aggregate_bindings if final_hop and aggregate_bindings is not None else None
            ),
        )
        bound.update({current, str(hop.get("rel_as") or f"r{index}")})
        filter_bound(bound)
    return rows, current, normalized, matched_node_ids


def freeze(value: Any) -> Any:
    if isinstance(value, EntityPayload):
        return value.reference
    if isinstance(value, dict):
        return tuple(sorted((key, freeze(item)) for key, item in value.items()))
    if isinstance(value, list):
        return tuple(freeze(item) for item in value)
    return (type(value).__name__, value)


def aggregate_rows(
    rows: Iterable[dict[str, Any]], args: dict[str, Any]
) -> tuple[list[dict[str, Any]], list[str]]:
    grouping = list(args.get("group_by") or [])
    metrics = list(args.get("metrics") or [])
    columns = [str(item.get("alias") or item["property"]) for item in grouping]
    columns += [str(metric["alias"]) for metric in metrics]
    if not grouping:
        accumulators = [_MetricAccumulator(metric) for metric in metrics]
        for row in rows:
            for accumulator in accumulators:
                accumulator.add(row)
        return [dict(zip(columns, (acc.result() for acc in accumulators), strict=True))], columns
    groups: dict[Any, tuple[list[Any], list[_MetricAccumulator]]] = {}
    for row in rows:
        values = [_row_property(row, str(item["var"]), str(item["property"])) for item in grouping]
        key = freeze(values)
        group = groups.get(key)
        if group is None:
            group = (values, [_MetricAccumulator(metric) for metric in metrics])
            groups[key] = group
        for accumulator in group[1]:
            accumulator.add(row)
    result = []
    for values, accumulators in groups.values():
        out = dict(zip(columns[: len(grouping)], values, strict=True))
        for metric, accumulator in zip(metrics, accumulators, strict=True):
            out[str(metric["alias"])] = accumulator.result()
        result.append(out)
    return result, columns


class _StreamingSum:
    """Match built-in sum, including CPython 3.12 floating-point compensation."""

    __slots__ = ("total", "correction", "generic", "values")

    def __init__(self) -> None:
        self.total: Any = 0
        self.correction = 0.0
        self.generic = False
        # Future runtimes may change sum again; retain scalars rather than assume their algorithm.
        self.values: list[Any] | None = [] if sys.version_info >= (3, 13) else None

    def add(self, value: Any) -> None:
        if self.values is not None:
            self.values.append(value)
        elif sys.version_info >= (3, 12) and type(self.total) is float and not self.generic:
            if type(value) is float:
                updated = self.total + value
                self.correction += (
                    (self.total - updated) + value
                    if abs(self.total) >= abs(value)
                    else (value - updated) + self.total
                )
                self.total = updated
            elif isinstance(value, int) and -sys.maxsize - 1 <= value <= sys.maxsize:
                self.total += value
            else:
                self.total = self.result() + value
                self.correction = 0.0
                self.generic = True
        else:
            self.total = self.total + value
            if type(self.total) is int and not -sys.maxsize - 1 <= self.total <= sys.maxsize:
                self.generic = True

    def result(self) -> Any:
        if self.values is not None:
            return sum(self.values)
        if self.correction and math.isfinite(self.correction):
            return self.total + self.correction
        return self.total


class _MetricAccumulator:
    """Retain scalar aggregate state, and identities only for exact distinct counts."""

    __slots__ = ("op", "var", "prop", "count", "total", "extreme", "seen")

    def __init__(self, metric: dict[str, Any]) -> None:
        self.op, self.var = str(metric["op"]), str(metric["var"])
        self.prop = metric.get("property")
        self.count = 0
        self.total = _StreamingSum()
        self.extreme: Any = None
        self.seen: set[Any] = set()
        if self.op not in {"count", "count_distinct", "sum", "avg", "min", "max"}:
            raise ValueError(f"Unsupported metric op: {self.op}")

    def add(self, row: dict[str, Any]) -> None:
        if self.op == "count":
            self.count += row.get(self.var) is not None
        elif self.op == "count_distinct":
            if row.get(self.var) is not None:
                self.seen.add(freeze(_metric_identity(row, self.var)))
        else:
            value = _metric_scalar_value(row, self.var, self.prop)
            if value is None:
                return
            if self.op in {"sum", "avg"}:
                self.total.add(value)
            elif self.count == 0:
                self.extreme = value
            elif self.op == "min":
                self.extreme = min(self.extreme, value)
            else:
                self.extreme = max(self.extreme, value)
            self.count += 1

    def result(self) -> Any:
        if self.op == "count":
            return self.count
        if self.op == "count_distinct":
            return len(self.seen)
        if self.op == "sum":
            return self.total.result()
        if self.op == "avg":
            return self.total.result() / self.count if self.count else None
        return self.extreme


def _order_keys(
    args: dict[str, Any], columns: list[str], grouped: bool
) -> list[tuple[Any, Any, bool]]:
    specs = []
    for order in args.get("order_by") or []:
        direction = str(order.get("direction", "asc")).lower()
        if direction not in {"asc", "desc"}:
            raise ValueError("Order direction must be asc or desc")
        field = order.get("field")
        if not field and grouped:
            field = next(
                (
                    str(item.get("alias") or item["property"])
                    for item in args.get("group_by") or []
                    if item["var"] == order.get("var") and item["property"] == order.get("property")
                ),
                None,
            )
        if field and field not in columns:
            raise ValueError(f"Unknown order field: {field}")
        specs.append((field, order, direction == "desc"))
    return specs


def _pair_order_value(pair: Any, field: Any, order: Any) -> Any:
    value = (
        pair[1].get(field)
        if field
        else _row_property(pair[0], str(order.get("var")), str(order.get("property")))
    )
    return value is None, value


def _compare_pairs(left: Any, right: Any, specs: list[tuple[Any, Any, bool]]) -> int:
    for field, order, descending in specs:
        lhs = _pair_order_value(left, field, order)
        rhs = _pair_order_value(right, field, order)
        compared = (lhs > rhs) - (lhs < rhs)
        if compared:
            return int(-compared if descending else compared)
    return 0


def _order_selection(specs: list[tuple[Any, Any, bool]]) -> tuple[Any, Any]:
    if len(specs) == 1:
        field, order, descending = specs[0]
        return (nlargest if descending else nsmallest), lambda pair: _pair_order_value(
            pair, field, order
        )
    return nsmallest, cmp_to_key(lambda left, right: _compare_pairs(left, right, specs))


def _can_bound_order(backend: Any, args: dict[str, Any], grouped: bool) -> bool:
    """Preserve full stable-sort behavior for NaNs and untyped historical projections."""
    if grouped:
        return False
    tables_for_order = getattr(backend, "_tables_for_order", None)
    labels = dict.fromkeys(
        str(label)
        for label in (
            args.get("start_label"),
            *(hop.get("target_label") for hop in args.get("hops", ())),
        )
        if label is not None
    )
    if not labels:
        return False
    tables = tuple(tables_for_order(labels)) if tables_for_order is not None else ()
    aliases = {
        str(item.get("alias") or item["property"]): item["property"]
        for item in args.get("select") or []
    }
    for order in args.get("order_by") or []:
        prop = aliases.get(order.get("field"), order.get("property"))
        for table in tables:
            if prop not in table.column_names:
                continue
            field = table.schema.field(prop)
            if (field.metadata or {}).get(b"grapharrow.encoding") != b"native":
                return False
            if pa.types.is_floating(field.type):
                if pc.any(pc.is_nan(table[prop])).as_py():
                    return False
            elif not (
                pa.types.is_integer(field.type)
                or pa.types.is_boolean(field.type)
                or pa.types.is_string(field.type)
            ):
                return False
    return True


def finish_pattern(
    backend: Any,
    rows: Iterable[dict[str, Any]],
    focus: str,
    args: dict[str, Any],
    *,
    relationship_variables: tuple[str, str] | None = None,
    node_ids: set[int] | None = None,
) -> dict[str, Any]:
    selected = list(args.get("select") or [])
    grouped = bool(args.get("metrics") or args.get("group_by"))
    distinct = _bool_arg(args.get("distinct"))
    table = grouped or bool(selected) or relationship_variables is not None
    limit = _int_arg(args, "limit", 1, min_value=1) if args.get("limit") is not None else None
    ordered = bool(args.get("order_by"))
    bounded_order = (
        ordered
        and limit is not None
        and relationship_variables is None
        and _can_bound_order(backend, args, grouped)
    )
    complete_node_ids = node_ids if node_ids is not None else set()
    pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []
    columns = [str(item.get("alias") or item["property"]) for item in selected]
    if relationship_variables and not selected:
        columns = ["source", "target"]
    if grouped:
        output, columns = aggregate_rows(rows, args)
        specs = _order_keys(args, columns, grouped)
        select_best, order_key = _order_selection(specs)
        pairs = [(row, row) for row in output]
    else:
        specs = _order_keys(args, columns, grouped)
        select_best, order_key = _order_selection(specs)
        variables = _distinct_projection_vars(args)
        seen = set()
        for row in rows:
            if not table and node_ids is None:
                reference = entity_identity(row[focus])
                if reference is not None:
                    complete_node_ids.add(int(reference.key))
            if selected:
                projected = {
                    alias: _row_property(row, str(item["var"]), str(item["property"]))
                    for alias, item in zip(columns, selected, strict=True)
                }
            elif relationship_variables:
                source_var, target_var = relationship_variables
                projected = {"source": row[source_var], "target": row[target_var]}
            else:
                projected = {focus: row[focus], "__rel_ids": []}
            if distinct:
                key = (
                    freeze({var: row[var] for var in variables}) if variables else freeze(projected)
                )
                if key in seen:
                    continue
                seen.add(key)
            if ordered or limit is None or len(pairs) < limit:
                # Ordering may reference original bindings outside the projection.
                pairs.append((row if ordered else projected, projected))
                if bounded_order and limit is not None and len(pairs) >= max(2 * limit, 32):
                    pairs = select_best(limit, pairs, key=order_key)
    if ordered:
        if bounded_order:
            pairs = select_best(limit, pairs, key=order_key)
        else:
            for field, order, descending in reversed(specs):

                def full_key(pair: Any, field: Any = field, order: Any = order) -> Any:
                    return _pair_order_value(pair, field, order)

                pairs.sort(key=full_key, reverse=descending)
            if limit is not None:
                pairs = pairs[:limit]
    elif limit is not None:
        pairs = pairs[:limit]
    output = [pair[1] for pair in pairs]
    if relationship_variables and not grouped and not selected:
        # Only returned endpoints need their full public payload, after sorting and limiting.
        for result in output:
            for field in ("source", "target"):
                entity = result[field]
                if "labels" not in entity:
                    result[field] = backend._node(source_node_id(entity, backend._owner))
    metadata = None
    if not table:
        # Prefer the declared focus label, including for empty branches.
        hops = list(args.get("hops") or [])
        target_label = str(hops[-1]["target_label"] if hops else args["start_label"])
        metadata = backend._entity_query_metadata(complete_node_ids, focus, target_label)
    return dict(
        backend._store(
            output,
            focus=None if table else focus,
            kind="table" if table else "rows",
            columns=columns if output else [],
            metadata=metadata,
        )
    )


def pattern_query(backend: Any, args: dict[str, Any], *, multi_hop: bool = False) -> dict[str, Any]:
    normalized = dict(args)
    if not multi_hop:
        normalized.setdefault("distinct", True)
        if not normalized.get("hops") and not any(
            normalized.get(k) for k in ("select", "group_by", "metrics")
        ):
            var = str(normalized.get("start_as") or str(normalized["start_label"]).lower())
            normalized["select"] = [{"var": var, "property": "name", "alias": "name"}]
    rows, focus, normalized, node_ids = prepare_pattern(
        backend,
        normalized,
        require_hops=multi_hop,
        limit_final_rows=True,
        project_aggregate_bindings=True,
        selective_edge_properties=True,
    )
    return finish_pattern(backend, rows, focus, normalized, node_ids=node_ids)


def relationship_query(backend: Any, args: dict[str, Any]) -> dict[str, Any]:
    source = str(args.get("source_as") or str(args["source_label"]).lower())
    target = str(args.get("target_as") or str(args["target_label"]).lower())
    normalized = {
        **args,
        "start_label": args["source_label"],
        "start_as": source,
        "hops": [
            {
                "relationship_type": args["relationship_type"],
                "target_label": args["target_label"],
                "direction": args.get("direction", "out"),
                "as": target,
                "rel_as": args.get("rel_as") or "rel",
            }
        ],
    }
    rows, focus, normalized, _ = prepare_pattern(backend, normalized, single_relationship=True)
    return finish_pattern(backend, rows, focus, normalized, relationship_variables=(source, target))


def top_entities_by_property(backend: Any, args: dict[str, Any]) -> dict[str, Any]:
    normalized = dict(args)
    hops = list(args.get("hops") or [])
    target = str(
        args.get("target")
        or (
            (hops[-1].get("as") or str(hops[-1]["target_label"]).lower())
            if hops
            else args.get("start_as") or str(args["start_label"]).lower()
        )
    )
    prop = str(args["property"])
    direction = str(args.get("order") or "desc").lower()
    if direction not in {"asc", "desc"}:
        raise ValueError("top_entities_by_property order must be asc or desc")
    contexts = _pattern_var_contexts(str(args["start_label"]), args.get("start_as"), hops)
    if target not in contexts or contexts[target]["kind"] != "node":
        raise ValueError("Ranking target must be a node variable produced by the pattern")
    selected = [dict(item) for item in args.get("select") or []]
    if not selected:
        selected = [{"var": target, "property": "name", "alias": args.get("name_alias") or "name"}]
    existing = next(
        (item for item in selected if item["var"] == target and item["property"] == prop), None
    )
    hidden = None
    if existing:
        rank_alias = str(existing.get("alias") or existing["property"])
    else:
        rank_alias = (
            str(args.get("property_alias") or prop)
            if _bool_arg(args.get("include_property"))
            else f"__rank_{uuid4().hex}"
        )
        if not _bool_arg(args.get("include_property")):
            hidden = rank_alias
        selected.append({"var": target, "property": prop, "alias": rank_alias})
    normalized.update(
        select=selected,
        order_by=[{"field": rank_alias, "direction": direction}],
        limit=_int_arg(args, "limit", 1, min_value=1),
        distinct=args.get("distinct", True),
    )
    result = pattern_query(backend, normalized)
    handle = backend._handle(str(result["handle"]))
    if hidden:
        for row in handle.rows:
            row.pop(hidden, None)
        handle.columns = [column for column in handle.columns if column != hidden]
        result["columns"] = handle.columns
        result["preview"] = _preview(handle.rows, focus=handle.focus, columns=handle.columns)
    result["ranking"] = {
        "target": target,
        "property": prop,
        "order": direction,
        "limit": normalized["limit"],
    }
    result["finalization_hint"] = (
        "This handle is already ranked. Fetch it if its columns match the question."
    )
    return result


def optional_expand_count(backend: Any, args: dict[str, Any]) -> dict[str, Any]:
    handle = backend._handle(str(args["from"]))
    source = str(args["source"])
    grouping = args.get("group_by") or [{"var": source, "property": "name", "alias": "name"}]
    alias = str(args.get("alias") or "count")
    distinct = args.get("distinct") is not False
    seen = set()
    sources = []
    for row in handle.rows:
        if source not in row:
            continue
        identity = entity_identity(row[source])
        if identity not in seen:
            sources.append(row)
            seen.add(identity)
    if args.get("limit") is not None:
        sources = sources[: _int_arg(args, "limit", 1, min_value=1)]
    out = []
    target = str(args.get("as") or str(args["target_label"]).lower())
    if target == source:
        target = "__optional_target"
    hop = {**args, "as": target, "rel_as": "__optional_relationship"}
    extend_rows(backend, [], source, hop, 0, exclude_traversed=False)
    for row in sources:
        expanded, _ = extend_rows(
            backend,
            [{source: row[source], "__rel_ids": []}],
            source,
            hop,
            0,
            exclude_traversed=False,
        )
        count = (
            len({entity_identity(item[target]) for item in expanded}) if distinct else len(expanded)
        )
        out.append(
            {
                **{
                    str(item.get("alias") or item["property"]): _row_property(
                        row, str(item["var"]), str(item["property"])
                    )
                    for item in grouping
                },
                alias: count,
            }
        )
    columns = [str(item.get("alias") or item["property"]) for item in grouping] + [alias]
    result = dict(backend._store(out, kind="table", columns=columns))
    result["finalization_hint"] = (
        "This is a left-preserving aggregate table. Fetch this handle next."
    )
    return result


def optional_count_by_pattern(backend: Any, args: dict[str, Any]) -> dict[str, Any]:
    optional = args.get("optional_relationship")
    if not isinstance(optional, dict):
        raise ValueError("optional_relationship must describe a relationship hop")
    source_args = {**args, "metrics": [], "select": []}
    rows, last, normalized, _ = prepare_pattern(backend, source_args, require_hops=True)
    contexts = _pattern_var_contexts(str(args["start_label"]), args.get("start_as"), args["hops"])
    grouping = list(args.get("group_by") or [])
    source = str(
        args.get("source") or _optional_count_source_from_group_by(grouping, contexts) or last
    )
    if source not in contexts or contexts[source]["kind"] != "node":
        raise ValueError("optional_count_by_pattern source must be a bound node variable")
    if not grouping:
        grouping = [{"var": source, "property": "name", "alias": "name"}]
    kept_vars = {source}
    for item in grouping:
        variable = str(item["var"])
        if variable not in contexts or contexts[variable]["kind"] != "node":
            raise ValueError("Optional grouping must reference a bound node variable")
        kept_vars.add(variable)
    target = str(optional.get("as") or str(optional["target_label"]).lower())
    rel_var = str(optional.get("rel_as") or "optional_rel")
    optional_contexts = {
        **contexts,
        target: {"kind": "node", "label": str(optional["target_label"])},
        rel_var: {"kind": "relationship", "relationship_type": str(optional["relationship_type"])},
    }
    filters = [
        backend._normalize_filter_for_context(
            {"var": rel_var, **flt},
            contexts=optional_contexts,
            context="optional_count_by_pattern.relationship_filters",
        )
        for flt in optional.get("relationship_filters") or []
    ]
    for flt in filters:
        validate_filter(flt)
    hop = {**optional, "as": target, "rel_as": rel_var}
    extend_rows(backend, [], source, hop, 0, exclude_traversed=False)
    seen = set()
    optional_rows = []
    for row in rows:
        bindings = {var: row[var] for var in kept_vars}
        key = freeze(bindings)
        if key in seen:
            continue
        seen.add(key)
        expanded, _ = extend_rows(
            backend,
            [{**bindings, "__rel_ids": []}],
            source,
            hop,
            0,
            exclude_traversed=False,
        )
        expanded = [item for item in expanded if all(matches(item, flt) for flt in filters)]
        optional_rows.extend(expanded or [{**bindings, target: bindings.get(target)}])
    metric_alias = next((m.get("alias") for m in args.get("metrics") or [] if m.get("alias")), None)
    alias = str(args.get("alias") or metric_alias or "count")
    result = finish_pattern(
        backend,
        optional_rows,
        source,
        {
            **normalized,
            "select": [],
            "group_by": grouping,
            "metrics": [
                {
                    "var": target,
                    "op": "count_distinct" if args.get("distinct") is not False else "count",
                    "alias": alias,
                }
            ],
        },
    )
    result["finalization_hint"] = (
        "This is a left-preserving optional aggregate table. Fetch it next."
    )
    columns = [str(item.get("alias") or item["property"]) for item in grouping] + [alias]
    backend._handle(str(result["handle"])).columns = columns
    result["columns"] = columns
    return result
