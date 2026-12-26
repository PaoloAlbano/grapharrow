"""Native GraphArrow execution behind the ANA v0 tool protocol."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, ExitStack, nullcontext
from copy import deepcopy
from threading import RLock
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.adapters.adjacency import GraphAdjacency
from grapharrow.ana.catalog import SUPPORTED_ANA_TOOLS as SUPPORTED_ANA_TOOLS
from grapharrow.ana.catalog import get_tool_specs, validate_args
from grapharrow.ana.handles import EntityPayload, EntityReference, HandleStore
from grapharrow.ana.values import _int_arg, _primary_label
from grapharrow.ana.values import equal as _property_equal
from grapharrow.app import GraphArrowApplication
from grapharrow.core import property_codec
from grapharrow.core.errors import StorageError
from grapharrow.repositories import GraphRepository
from grapharrow.storage.contracts import (
    MAX_SELECTIVE_ADJACENCY_ROWS as _MAX_SELECTIVE_EXPAND_EDGES,
)
from grapharrow.storage.contracts import (
    MAX_SELECTIVE_ADJACENCY_SOURCES as _MAX_SELECTIVE_EXPAND_SOURCES,
)
from grapharrow.storage.delta_graph import DeltaGraphStore
from grapharrow.use_cases import ana_patterns, ana_roles, ana_search
from grapharrow.use_cases.ana_edge_statistics import schema_property_type as _property_type
from grapharrow.use_cases.ana_node_lookup import AnaNodeLookup
from grapharrow.use_cases.ana_read_cache import AnaReadCache
from grapharrow.use_cases.ana_resources import (
    AnaLimits,
    AnaResourceBudget,
    AnaResources,
    retained_size,
)
from grapharrow.use_cases.ana_runtime import AnaRuntime
from grapharrow.use_cases.ana_schema_cache import SnapshotSchema
from grapharrow.use_cases.graph import GraphTabularState

_MAX_SCHEMA_LABEL_PAIRS = 1_048_576


class GraphArrowAgentBackend(AnaRuntime):
    """One read-only workflow over an in-memory view of one published snapshot."""

    def __init__(
        self,
        application: GraphArrowApplication,
        *,
        handle_store: HandleStore | None = None,
        schema_entry: str = "overview",
        resource_budget: AnaResourceBudget | None = None,
    ) -> None:
        self._handle_store = handle_store if handle_store is not None else HandleStore()
        if self._handle_store.counter or self._handle_store.handles or self._handle_store.lineage:
            raise ValueError("A new ANA workflow requires an empty handle store")
        self._application = application
        self._edge_topology_only = application.settings.storage_backend == "delta"
        store = application.repositories.graph
        self._lazy_expand_store: DeltaGraphStore | GraphRepository | None = None
        if (
            isinstance(store, GraphRepository)
            and application.settings.ana_native_lazy_edges_enabled
        ):
            self._lazy_expand_store = store
        elif (
            isinstance(store, DeltaGraphStore) and application.settings.ana_delta_lazy_edges_enabled
        ):
            self._lazy_expand_store = store
        self._call_edges: pa.Table | None = None
        self._schema_entry = schema_entry
        self._closed = False
        self._call_lock = RLock()
        self.last_fetch = None
        self._owner = self._handle_store.namespace
        with ExitStack() as leases:
            self._open_snapshot(leases, resource_budget)
            self._snapshot_leases = leases.pop_all()

    def _open_snapshot(self, leases: ExitStack, resource_budget: AnaResourceBudget | None) -> None:
        application = self._application
        graph = application.use_cases.graph
        with application.storage_backend.snapshot_open_guard():
            self._snapshot_state: GraphTabularState | None = leases.enter_context(
                graph.borrow_tabular_state(
                    include_edges=self._lazy_expand_store is None,
                    edge_topology_only=self._edge_topology_only,
                )
            )
        state = self._state
        self._property_sources = application.repositories.graph.group_node_property_files(
            state.snapshot.node_properties
        )
        self._property_tables: dict[str, pa.Table] = {}
        self._property_leases: dict[str, ExitStack] = {}
        self._new_projection_labels: list[str] | None = None
        node_files = application.repositories.graph.node_cache_files(state.snapshot.nodes)
        lookup = application._ana_node_lookups.get_or_create(node_files, state.node_table)
        self._node_lookup: AnaNodeLookup | None = lookup
        self._node_files = node_files
        self._schema_snapshot: SnapshotSchema | None = None
        self._schema_view: dict[str, Any] | None = None
        self._eager_relationship_types: tuple[str, ...] | None = None
        if isinstance(self._lazy_expand_store, DeltaGraphStore):
            self._eager_relationship_types = self._lazy_expand_store.relationship_types(
                state.snapshot
            )
        elif self._edge_topology_only:
            self._eager_relationship_types = tuple(
                pc.unique(state.edge_table["rel_type"]).to_pylist()
            )
        elif self._lazy_expand_store is None:
            schema = self._get_snapshot_schema()
            self._schema_snapshot = schema
            self._schema_view = deepcopy(schema.schema)
            self._eager_relationship_types = tuple(self._schema_view["relationship_types"])
        settings = application.settings
        adjacency_bytes = (
            0
            if self._eager_relationship_types is None
            else GraphAdjacency.reservation(
                state.edge_table.num_rows,
                self._eager_relationship_types,
                settings.ana_adjacency_index_max_bytes_per_session,
                node_count=state.node_table.num_rows,
            )
        )
        self._adjacency = graph.adjacency_for_state(self._state) if adjacency_bytes else None
        if (
            self._adjacency is not None
            and self._adjacency.reserved_bytes <= settings.ana_adjacency_index_max_bytes_per_session
        ):
            adjacency_bytes = self._adjacency.reserved_bytes
        else:
            self._adjacency = None
            adjacency_bytes = 0
        self._read_cache = (
            AnaReadCache(settings.ana_read_cache_max_bytes_per_session)
            if settings.ana_read_cache_enabled
            else None
        )
        self._resources = AnaResources(
            AnaLimits(
                max_handles=settings.ana_max_handles_per_session,
                max_rows=settings.ana_max_rows_per_session,
                max_bytes=settings.ana_max_bytes_per_session,
            ),
            resource_budget
            if resource_budget is not None
            else AnaResourceBudget(settings.ana_max_total_bytes),
            (self._snapshot_state, self._property_sources),
            shared_state=(self._schema_snapshot, self._schema_view, self._eager_relationship_types),
            reserved_bytes=lookup.retained_bytes
            + (self._read_cache.max_bytes if self._read_cache is not None else 0),
        )
        if adjacency_bytes and not self._resources.reserve_snapshot_capacity(adjacency_bytes):
            self._adjacency = None

    @property
    def resource_usage(self) -> dict[str, int]:
        """Conservative retained-state accounting, for local diagnostics and benchmarks."""
        with self._call_lock:
            usage = self._resources.usage
            if self._read_cache is not None:
                usage.update(
                    cache_used_bytes=self._read_cache.used_bytes,
                    cache_reserved_bytes=self._read_cache.max_bytes,
                    cache_hits=self._read_cache.hits,
                    cache_misses=self._read_cache.misses,
                )
            return usage

    def _cached_read(self, key: tuple[Any, ...], read: Callable[[], Any]) -> Any:
        if self._read_cache is None:
            return read()
        return self._read_cache.get_or_create(key, read)

    def _property_table(self, label: str) -> pa.Table | None:
        table = self._property_tables.get(label)
        if table is not None:
            return table
        files = self._property_sources.get(label)
        if files is None:
            return None
        graph = self._application.use_cases.graph
        with ExitStack() as leases:
            table = leases.enter_context(graph.borrow_node_property_projection(files, label=label))
            self._resources.charge_snapshot(retained_size(table))
            self._property_tables[label] = table
            self._property_leases[label] = leases.pop_all()
        if self._new_projection_labels is not None:
            self._new_projection_labels.append(label)
        return table

    def _tables_for_order(self, labels: Iterable[str]) -> Iterator[pa.Table]:
        for label in labels:
            table = self._property_table(label)
            if table is not None:
                yield table

    def _borrow_entity_search(
        self, label: str, load: Callable[[], pa.Table]
    ) -> AbstractContextManager[pa.Table]:
        graph = self._application.use_cases.graph
        files = self._property_sources.get(label, ())
        key = self._application.repositories.graph.node_cache_files(files)
        return graph.snapshot_tables.borrow(("ana_entity_search", key), load)

    def call(self, tool: str, args: dict[str, Any]) -> dict[str, Any]:
        """Validate the call and record lineage in the workflow's store."""
        with self._call_lock:
            if self._closed:
                raise RuntimeError("Graph backend is closed")
            if tool not in SUPPORTED_ANA_TOOLS:
                raise ValueError(f"Tool is not implemented by the GraphArrow ANA backend: {tool}")
            store = self._handle_store
            previous_fetch = self.last_fetch
            previous_schema = self._schema_snapshot, self._schema_view
            new_projection_labels: list[str] = []
            self._new_projection_labels = new_projection_labels
            try:
                with store.track_changes() as changes, self._resources.track_changes():
                    args = validate_args(tool, args)
                    operation = getattr(self, "_" + tool)
                    result = operation(args)
                    store.record_lineage(tool, args, result)
                    touched = set(changes.created)
                    if result.get("handle") in store.handles:
                        touched.add(result["handle"])
                    # Build the response before committing final resource admission.
                    response = dict(result)
                    self._resources.finalize(store, touched, self.last_fetch)
                    return response
            except BaseException:
                for label in reversed(new_projection_labels):
                    self._property_tables.pop(label)
                    self._property_leases.pop(label).close()
                self.last_fetch = previous_fetch
                self._schema_snapshot, self._schema_view = previous_schema
                raise
            finally:
                self._call_edges = None
                self._new_projection_labels = None

    def _store(
        self,
        rows: list[dict[str, Any]],
        *,
        focus: str | None = None,
        kind: str = "rows",
        columns: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        row_bytes, size = self._resources.reserve_handle(rows, (focus, kind, columns, metadata))
        result = self._handle_store.store(
            rows, focus=focus, kind=kind, columns=columns, metadata=metadata
        )
        self._resources.register_handle(str(result["handle"]), len(rows), row_bytes, size)
        return dict(result)

    def tool_specs(self, *, enable_planning_tools: bool = False) -> list[dict[str, Any]]:
        """Return locally maintained schemas for the implemented tools."""
        return get_tool_specs(
            schema_entry=self._schema_entry, enable_planning_tools=enable_planning_tools
        )

    def __enter__(self) -> GraphArrowAgentBackend:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        """Release all workflow state; repeated close is harmless."""
        with self._call_lock:
            if not self._closed:
                self._closed = True
                self._handle_store.clear()
                self._resources.close()
                self.last_fetch = None
                self._property_tables.clear()
                self._property_sources.clear()
                for lease in self._property_leases.values():
                    lease.close()
                self._property_leases.clear()
                self._node_lookup = None
                self._schema_view = None
                self._schema_snapshot = None
                self._snapshot_state = None
                self._snapshot_leases.close()
                self._adjacency = None
                if self._read_cache is not None:
                    self._read_cache.clear()
                    self._read_cache = None

    @property
    def _state(self) -> GraphTabularState:
        if self._snapshot_state is None:
            raise RuntimeError("Graph backend is closed")
        return self._snapshot_state

    @property
    def _positions(self) -> Mapping[int, int]:
        assert self._node_lookup is not None
        return self._node_lookup.positions

    @property
    def _relationship_types(self) -> tuple[str, ...]:
        if self._eager_relationship_types is not None:
            return self._eager_relationship_types
        return tuple(pc.unique(self._edges_with_properties()["rel_type"]).to_pylist())

    @property
    def _label_ids(self) -> Mapping[str, Sequence[int]]:
        assert self._node_lookup is not None
        return self._node_lookup.label_ids

    def _entity_query_metadata(self, node_ids: set[int], var: str, label: str) -> dict[str, Any]:
        """Preserve full branch membership separately from limited entity rows."""
        return {"native_entity_query": {"node_ids": node_ids, "var": var, "label": label}}

    def _combined_server_side_entity_metadata(
        self, *, op: str, left: Any, right: Any, left_var: str, right_var: str, out_var: str
    ) -> dict[str, Any] | None:
        if op != "union":
            return None
        branches = []
        for handle, variable in ((left, left_var), (right, right_var)):
            branch = handle.metadata.get("native_entity_query") or handle.metadata.get(
                "native_entity_set"
            )
            if not branch or branch["var"] != variable:
                return None
            branches.append(branch)
        if branches[0]["label"] != branches[1]["label"]:
            return None
        return {
            "native_entity_set": {
                "var": out_var,
                "label": branches[0]["label"],
                "node_ids": set(branches[0]["node_ids"]) | set(branches[1]["node_ids"]),
            }
        }

    def _server_side_entity_set_count(self, handle: Any, *, var: Any, distinct: bool) -> int | None:
        branch = handle.metadata.get("native_entity_set")
        if distinct and var and branch and branch["var"] == str(var):
            return len(branch["node_ids"])
        return None

    def _node(self, node_id: int) -> EntityPayload:
        row = self._state.node_table.slice(self._positions[node_id], 1).to_pylist()[0]
        return self._node_payload(row)

    def _node_payload(self, row: dict[str, Any]) -> EntityPayload:
        payload = EntityPayload(
            labels=list(row["labels"]),
            properties=property_codec.loads_property_map(row["properties_json"], public=True),
        )
        payload.reference = EntityReference(self._owner, str(row["node_id"]))
        return payload

    def _materialize_nodes(self, node_ids: Sequence[int]) -> list[EntityPayload]:
        if not node_ids:
            return []
        positions = pa.array([self._positions[node_id] for node_id in node_ids], type=pa.int64())
        columns = self._state.node_table.select(["node_id", "labels", "properties_json"])
        return [self._node_payload(row) for row in columns.take(positions).to_pylist()]

    def _nodes(self, label: str) -> Any:
        ids = pa.array(self._label_ids.get(label, ()), type=pa.int64())
        return self._state.node_table.filter(pc.is_in(self._state.node_table["node_id"], ids))

    def _node_search(self, args: dict[str, Any]) -> dict[str, Any]:
        label = str(args["label"])
        prop = str(args.get("property", "name"))
        var = str(args.get("as") or label.lower())
        limit = _int_arg(args, "limit", 1000, min_value=1)
        value = args["value"]
        if value is None:
            return dict(self._store([], focus=var))
        table = self._property_table(label)
        if (
            table is not None
            and prop in table.column_names
            and "node_id" in table.column_names
            and pa.types.is_int64(table["node_id"].type)
            and not table.schema.field("node_id").metadata
            and (table.schema.field(prop).metadata or {}).get(b"grapharrow.encoding")
            in {None, b"native"}
        ):
            try:
                selected = self._search_projected(label, table, prop, value)
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
                selected = self._search_canonical(label, prop, value)["node_id"]
        else:
            selected = self._search_canonical(label, prop, value)["node_id"]
        node_ids = selected.slice(0, limit).to_pylist()
        rows = [{var: entity, "__rel_ids": []} for entity in self._materialize_nodes(node_ids)]
        return dict(self._store(rows, focus=var))

    def _search_projected(
        self, label: str, table: pa.Table, prop: str, value: Any
    ) -> pa.Array | pa.ChunkedArray:
        indexed = self._application.use_cases.graph.lookup_node_property_table(
            snapshot=self._state.snapshot,
            catalog=self._state.catalog,
            label=label,
            equalities={prop: value},
            table=table,
        )
        matches = (
            indexed["node_id"]
            if indexed is not None
            else pc.filter(table["node_id"], pc.equal(table[prop], value))
        )
        if len(matches) <= 1 and pa.types.is_int64(matches.type):
            if len(matches) == 0:
                return matches
            position = self._positions.get(matches[0].as_py())
            if position is not None and label in self._state.node_table["labels"][position].as_py():
                return matches
            return matches.slice(0, 0)

        # Keep canonical node order when a projection has several matches.
        candidates = pa.array(self._label_ids.get(label, ()), type=pa.int64())
        return pc.filter(candidates, pc.is_in(candidates, matches))

    def _search_canonical(self, label: str, prop: str, value: Any) -> Any:
        table = self._nodes(label)
        mask = pa.array(
            [
                _property_equal(property_codec.loads(item.as_py(), public=True).get(prop), value)
                for item in table["properties_json"]
            ],
            type=pa.bool_(),
        )
        return table.filter(mask)

    def _node_scan(self, args: dict[str, Any]) -> dict[str, Any]:
        label = str(args["label"])
        var = str(args.get("as") or label.lower())
        limit = _int_arg(args, "limit", 50000, min_value=1)
        if limit > 5000 and not args.get("allow_large"):
            raise ValueError("node_scan is capped at 5000 unless allow_large=true")
        node_ids = self._label_ids.get(label, ())[:limit]
        rows = [{var: entity, "__rel_ids": []} for entity in self._materialize_nodes(node_ids)]
        return dict(self._store(rows, focus=var))

    def _count_nodes(self, args: dict[str, Any]) -> dict[str, Any]:
        label = str(args["label"])
        alias = str(args.get("alias") or f"{label.lower()}_count")
        return dict(
            self._store(
                [{alias: len(self._label_ids.get(label, ()))}], kind="table", columns=[alias]
            )
        )

    def _traversal_scan(
        self, rel_type: str, *, properties: bool = False
    ) -> ana_patterns.TraversalScan:
        """Prepare the scan fallback once per expansion or pattern hop."""
        source = (
            nullcontext(self._edges_with_properties()) if properties else self._borrow_topology()
        )
        with source as edges:
            if self._adjacency is not None:
                return ana_patterns.TraversalScan(edges, None)
            if not properties:
                edges = edges.select(["edge_id", "rel_type", "src_id", "dst_id"])
            return ana_patterns.TraversalScan.for_relationship(edges, rel_type)

    def _edges_for_sources(
        self,
        rel_type: str,
        node_ids: list[int],
        columns: tuple[str, ...],
        *,
        properties: bool = False,
        batch: bool = True,
        max_batch_rows: int | None = None,
        scan: ana_patterns.TraversalScan | None = None,
    ) -> Iterator[Iterable[dict[str, Any]]]:
        if scan is None:
            scan = self._traversal_scan(rel_type, properties=properties)
        if self._adjacency is not None:
            return self._adjacency.rows_for_sources(
                scan.edges, rel_type, node_ids, columns, properties=properties
            )
        return ana_patterns.edges_for_sources(
            scan.edges,
            node_ids,
            columns,
            relationship_mask=scan.relationship_mask,
            batch=batch,
            max_batch_rows=max_batch_rows,
        )

    def _expand(self, args: dict[str, Any]) -> dict[str, Any]:
        handle = self._handle(str(args["from"]))
        source = str(args["source"])
        rel_type = str(args["relationship_type"])
        label = str(args["target_label"])
        var = str(args.get("as") or label.lower())
        direction = str(args.get("direction", "out"))
        if direction not in {"in", "out", "both"}:
            raise ValueError(f"Unsupported direction: {direction}")
        expand_store = self._lazy_expand_store
        if expand_store is None and rel_type not in self._relationship_types:
            raise ValueError(f"Unknown relationship_type {rel_type!r}")
        limit = _int_arg(args, "limit", 10000, min_value=1)
        page_size = _int_arg(args, "page_size", 2000, min_value=1)
        self._guard_large_handle_input(
            handle,
            tool="expand",
            var=source,
            args=args,
            alternatives=["use a selective node_search"],
        )
        label_nodes = self._label_ids.get(label, ())
        targets = label_nodes if isinstance(label_nodes, range) else set(label_nodes)
        output = []
        inputs = [row for row in handle.rows if source in row]
        node_ids = [ana_patterns.source_node_id(row[source], self._owner) for row in inputs]
        source_columns = (
            ("src_id",)
            if direction == "out"
            else ("dst_id",)
            if direction == "in"
            else ("src_id", "dst_id")
        )
        max_batch_rows = max(1024, limit)
        indexed_candidates = None
        if expand_store is not None:
            frontier = tuple(sorted(set(node_ids))) if targets else ()
            if len(frontier) <= _MAX_SELECTIVE_EXPAND_SOURCES:
                indexed_candidates = expand_store.select_adjacency(
                    self._state.snapshot,
                    rel_type,
                    frontier,
                    source_columns,
                    max_rows=_MAX_SELECTIVE_EXPAND_EDGES,
                )
            if indexed_candidates is None and not expand_store.has_relationship_type(
                self._state.snapshot, rel_type
            ):
                raise ValueError(f"Unknown relationship type: {rel_type!r}")
        scan = (
            self._traversal_scan(rel_type)
            if indexed_candidates is None
            else ana_patterns.TraversalScan(indexed_candidates, None)
        )
        matches_by_source = self._edges_for_sources(
            rel_type,
            node_ids,
            source_columns,
            batch=limit >= len(node_ids),
            max_batch_rows=max_batch_rows,
            scan=scan,
        )
        if self._adjacency is not None and node_ids and targets:
            indexed_candidates = self._adjacency.select(
                scan.edges, node_ids, (rel_type,), source_columns
            )
        if (
            indexed_candidates is not None
            and len(node_ids) <= limit
            and indexed_candidates.num_rows <= max_batch_rows
        ):
            matches_by_source = ana_patterns.edges_for_sources(
                indexed_candidates.select(["edge_id", "src_id", "dst_id"]),
                node_ids,
                source_columns,
                prefiltered=True,
            )
        processed = 0
        for row, node_id, selected in zip(inputs, node_ids, matches_by_source, strict=True):
            processed += 1
            for edge in selected:
                edge_key = str(edge["edge_id"])
                if edge_key in row.get("__rel_ids", []):
                    continue
                target_id = edge["dst_id"] if edge["src_id"] == node_id else edge["src_id"]
                if target_id not in targets:
                    continue
                output.append(
                    {
                        **row,
                        var: self._node(target_id),
                        "__rel_ids": [*row.get("__rel_ids", []), edge_key],
                    }
                )
                if len(output) >= limit:
                    break
            if len(output) >= limit:
                break
        if indexed_candidates is not None:
            full_targets = ana_patterns.traversal_targets(
                ana_patterns.TraversalScan(indexed_candidates, None),
                node_ids,
                source_columns,
                targets,
                prefiltered=True,
            )
        elif self._adjacency is not None:
            full_targets = set()
        else:
            # Keep the full branch scan independent of the bounded row materialization.
            full_targets = ana_patterns.traversal_targets(scan, node_ids, source_columns, targets)
        metadata = self._entity_query_metadata(full_targets, var, label) if inputs else None
        result = self._store(output, focus=var, metadata=metadata)
        result.update(
            pages=(processed + page_size - 1) // page_size,
            page_size=page_size,
            input_count=len(inputs),
            limited=len(output) >= limit,
        )
        return dict(result)

    def _entity_resolve(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_search.entity_resolve(self, args)

    def _value_search(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_search.value_search(self, args)

    def _pattern_query(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_patterns.pattern_query(self, args)

    def _multi_hop_query(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_patterns.pattern_query(self, args, multi_hop=True)

    def _relationship_query(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_patterns.relationship_query(self, args)

    def _optional_expand_count(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_patterns.optional_expand_count(self, args)

    def _optional_count_by_pattern(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_patterns.optional_count_by_pattern(self, args)

    def _expand_aggregate(self, args: dict[str, Any]) -> dict[str, Any]:
        source = str(args["source"])
        handle = self._handle(str(args["from"]))
        entities = [row[source] for row in handle.rows if source in row]
        if not entities:
            return dict(self._store([], kind="table", columns=[]))
        label = _primary_label(entities[0]["labels"])
        if not args.get("group_by") and not args.get("metrics"):
            raise ValueError("expand_aggregate requires group_by and/or metrics")
        return self._multi_hop_query(
            {
                **args,
                "start_label": label,
                "start_as": source,
                "hops": [
                    {
                        "relationship_type": args["relationship_type"],
                        "direction": args["direction"],
                        "target_label": args["target_label"],
                        "as": args.get("as") or str(args["target_label"]).lower(),
                    }
                ],
                "limit": _int_arg(args, "limit", 1000, min_value=1),
            }
        )

    def _top_entities_by_property(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_patterns.top_entities_by_property(self, args)

    def _constraint_query(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_roles.constraint_query(self, args)

    def _same_target_role_intersection(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_roles.same_target_role_intersection(self, args)

    def _shared_role_aggregate(self, args: dict[str, Any]) -> dict[str, Any]:
        return ana_roles.shared_role_aggregate(self, args)

    def _label_counts(self, labels: list[str]) -> dict[str, int]:
        return {label: len(self._label_ids.get(label, ())) for label in labels}

    def _node_property_samples(self, label: str, prop: str, *, limit: int = 3) -> list[Any]:
        samples = []
        for item in self._nodes(label)["properties_json"]:
            value = property_codec.loads(item.as_py(), public=True).get(prop)
            if value is not None and value not in samples:
                samples.append(value)
            if len(samples) >= limit:
                break
        return samples

    def _relationship_property_samples(
        self, rel_type: str, prop: str, *, limit: int = 3
    ) -> list[Any]:
        samples = []
        edges = self._edges_with_properties()
        for item in edges.filter(pc.equal(edges["rel_type"], rel_type))["properties_json"]:
            value = property_codec.loads(item.as_py(), public=True).get(prop)
            if value is not None and value not in samples:
                samples.append(value)
            if len(samples) >= limit:
                break
        return samples

    def _edges_with_properties(self) -> pa.Table:
        if self._call_edges is not None:
            return self._call_edges
        if not self._edge_topology_only and self._lazy_expand_store is None:
            return self._state.edge_table
        with self._application.use_cases.graph.borrow_edge_table(self._state.snapshot) as edges:
            if self._lazy_expand_store is not None and self._new_projection_labels is not None:
                self._call_edges = edges
            return edges

    def _borrow_topology(self) -> AbstractContextManager[pa.Table]:
        if self._lazy_expand_store is None:
            return nullcontext(self._state.edge_table)
        return self._application.use_cases.graph.borrow_edge_table(
            self._state.snapshot, topology_only=True
        )

    def _edge_properties_for_ids(self, edge_ids: set[int]) -> dict[int, str]:
        rows = self._application.repositories.graph.load_edge_property_payloads(
            self._state.snapshot.edges, edge_ids
        )
        properties = dict(
            zip(rows["edge_id"].to_pylist(), rows["properties_json"].to_pylist(), strict=True)
        )
        if properties.keys() != edge_ids or rows.num_rows != len(edge_ids):
            raise StorageError(
                "The selected ANA edges could not be read from their pinned snapshot."
            )
        return properties

    def _get_snapshot_schema(self) -> SnapshotSchema:
        return self._application._ana_schema_cache.get_or_create(
            self._state.snapshot, self._discover_schema, node_files=self._node_files
        )

    @property
    def _schema(self) -> dict[str, Any]:
        if self._schema_view is None:
            schema = self._get_snapshot_schema()
            # Responses can expose nested schema values to native callers.
            view = deepcopy(schema.schema)
            self._resources.charge_snapshot(retained_size((schema, view)))
            self._schema_snapshot, self._schema_view = schema, view
        return self._schema_view

    def _discover_schema(
        self, node_properties: list[dict[str, Any]] | None = None
    ) -> dict[str, Any]:
        nodes = self._state.node_table
        node_labels = None
        if node_properties is None:
            node_labels = nodes["labels"].to_pylist()
            node_properties = self._discover_node_properties(node_labels)

        source = (
            nullcontext(self._edges_with_properties())
            if isinstance(self._lazy_expand_store, GraphRepository)
            else self._borrow_topology()
        )
        with source as edges:
            patterns = _arrow_label_relationships(nodes, edges)
            if patterns is None:
                if node_labels is None:
                    node_labels = nodes["labels"].to_pylist()
                labels_by_id = dict(zip(nodes["node_id"].to_pylist(), node_labels, strict=True))
                patterns = _python_label_relationships(
                    labels_by_id, edges["rel_type"].to_pylist(), edges
                )

        statistics = self._application._ana_schema_cache.edge_statistics
        sources = self._application.repositories.graph.edge_property_sources(
            self._state.snapshot.edges
        )
        relationship_types, relationship_properties = (
            statistics.discover_files(sources)
            if sources is not None
            else statistics.discover(self._edges_with_properties())
        )
        return {
            "labels": sorted(self._label_ids),
            "relationship_types": relationship_types,
            "node_properties": node_properties,
            "relationship_properties": relationship_properties,
            "label_relationships": [
                {"source_label": src, "relationship_type": rel, "target_label": dst}
                for src, rel, dst in patterns
            ],
        }

    def _discover_node_properties(self, node_labels: list[list[str]]) -> list[dict[str, Any]]:
        node_props: dict[tuple[str, str], set[str]] = defaultdict(set)
        node_values: dict[tuple[str, str], int] = defaultdict(int)
        for labels, raw in zip(
            node_labels, self._state.node_table["properties_json"].to_pylist(), strict=True
        ):
            if raw == "{}":
                continue
            for prop, value in property_codec.loads_property_map(raw).items():
                property_type = _property_type(value)
                for label in labels:
                    node_props[label, prop].add(property_type)
                    if value is not None:
                        node_values[label, prop] += 1
        return [
            {
                "nodeLabels": [label],
                "propertyName": prop,
                "propertyTypes": sorted(types),
                "mandatory": node_values[label, prop] == len(self._label_ids[label]),
            }
            for (label, prop), types in sorted(node_props.items())
        ]


def _arrow_label_relationships(
    nodes: pa.Table, edges: pa.Table
) -> list[tuple[str, str, str]] | None:
    """Find distinct directed label triples from the snapshot topology."""
    if not edges.num_rows:
        return []
    node_labels = nodes["labels"]
    lengths = pc.list_value_length(node_labels)
    if pc.any(pc.greater(lengths, 1)).as_py():
        labeled = pc.greater(lengths, 0)
        return _arrow_multi_label_relationships(
            nodes["node_id"].filter(labeled), node_labels.filter(labeled).combine_chunks(), edges
        )

    labeled = pc.equal(lengths, 1)
    ids = nodes["node_id"].filter(labeled)
    if not len(ids):
        return []
    labels = pc.list_flatten(node_labels.filter(labeled))
    distinct_labels = pc.unique(labels)
    if len(distinct_labels) == 1:
        label = distinct_labels[0].as_py()
        # Require both endpoints to belong to labeled nodes.
        known = pc.and_(
            pc.is_in(edges["src_id"], value_set=ids),
            pc.is_in(edges["dst_id"], value_set=ids),
        )
        rel_types = pc.unique(edges["rel_type"].filter(known)).to_pylist()
        return [(label, rel, label) for rel in sorted(rel_types)]

    sources = pc.take(labels, pc.index_in(edges["src_id"], value_set=ids))
    targets = pc.take(labels, pc.index_in(edges["dst_id"], value_set=ids))
    triples = pa.table({"src": sources, "rel": edges["rel_type"], "dst": targets})
    triples = triples.filter(pc.and_(pc.is_valid(sources), pc.is_valid(targets)))
    return _sorted_label_triples(triples)


def _arrow_multi_label_relationships(
    node_ids: pa.ChunkedArray, label_lists: pa.ListArray, edges: pa.Table
) -> list[tuple[str, str, str]] | None:
    """Deduplicate label groups before expanding their Cartesian products."""
    flat = pc.list_flatten(label_lists)
    if flat.null_count:
        return None
    # Joining integer label IDs produces an unambiguous key for each list,
    # including arbitrary punctuation in the original label names.
    tokens = pc.dictionary_encode(flat).indices.cast(pa.string())
    token_lists = pa.ListArray.from_arrays(label_lists.offsets, tokens)
    keys = pc.binary_join(token_lists, ",")
    groups = pc.dictionary_encode(keys)
    representatives = pc.index_in(groups.dictionary, value_set=keys)
    group_labels = pc.take(label_lists, representatives)
    sources = pc.take(groups.indices, pc.index_in(edges["src_id"], value_set=node_ids))
    targets = pc.take(groups.indices, pc.index_in(edges["dst_id"], value_set=node_ids))
    triples = pa.table({"src": sources, "rel": edges["rel_type"], "dst": targets})
    connected = triples.filter(pc.and_(pc.is_valid(sources), pc.is_valid(targets)))
    unique = connected.group_by(["src", "rel", "dst"]).aggregate([])
    sizes = pc.list_value_length(group_labels).cast(pa.int64())
    pairs = pc.multiply(pc.take(sizes, unique["src"]), pc.take(sizes, unique["dst"]))
    if (pc.sum(pairs).as_py() or 0) > _MAX_SCHEMA_LABEL_PAIRS:
        # The streaming set fallback avoids allocating very wide intermediate joins.
        return None
    left = pc.take(group_labels, unique["src"]).combine_chunks()
    right = pc.take(group_labels, unique["dst"]).combine_chunks()
    left_parent = pc.list_parent_indices(left)
    right_per_left = pc.take(right, left_parent)
    right_parent = pc.list_parent_indices(right_per_left)
    expanded = pa.table(
        {
            "src": pc.take(pc.list_flatten(left), right_parent),
            "rel": pc.take(unique["rel"], pc.take(left_parent, right_parent)),
            "dst": pc.list_flatten(right_per_left),
        }
    )
    return _sorted_label_triples(expanded)


def _sorted_label_triples(triples: pa.Table) -> list[tuple[str, str, str]]:
    unique = triples.group_by(["src", "rel", "dst"]).aggregate([])
    return sorted(
        zip(
            unique["src"].to_pylist(),
            unique["rel"].to_pylist(),
            unique["dst"].to_pylist(),
            strict=True,
        )
    )


def _python_label_relationships(
    labels_by_id: Mapping[int, list[str]], rel_types: list[str], edges: pa.Table
) -> list[tuple[str, str, str]]:
    patterns = set()
    for rel, source, target in zip(
        rel_types, edges["src_id"].to_pylist(), edges["dst_id"].to_pylist(), strict=True
    ):
        for src in labels_by_id.get(source, ()):
            for dst in labels_by_id.get(target, ()):
                patterns.add((src, rel, dst))
    return sorted(patterns)
