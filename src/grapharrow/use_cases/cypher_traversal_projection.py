"""Defer node properties until an ordered traversal has selected its rows."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field, replace

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.adapters.adjacency import AdjacencyRanges, GraphAdjacency
from grapharrow.adapters.tabular import _encode_nested_join_columns
from grapharrow.domain.scan import ScanPredicate
from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.cypher_traversal_aggregate import _direct_node_property

_WINDOW_JOIN_BATCH_ROWS = 65_536
_WINDOW_JOIN_MIN_ROWS = 4 * _WINDOW_JOIN_BATCH_ROWS
_WINDOW_JOIN_BATCH_BYTES = 8 * 1024 * 1024
_MAX_BATCHED_WINDOW = 4096
_MAX_RANKED_WINDOW = 256
_BINDING_METADATA = {core._NODE_ID_FIELD, core._ENTITY_ID_FIELD, "__join_id", "labels"}


def typed_endpoint_ranges(
    index: GraphAdjacency,
    edges: pa.Table,
    step: core.RelationshipStep,
    column: str,
) -> AdjacencyRanges | None:
    """Resolve one logical relationship type to an unambiguous index range."""
    names = [
        name for name in index.relationship_types(edges) if core._cypher_name(name) == step.rel_type
    ]
    return index.endpoint_ranges(names[0], column) if len(names) == 1 else None


@dataclass(slots=True)
class DeferredNodeProperties:
    """Properties that can be attached by node ID after an ordered window."""

    variable: str
    fields: set[str]
    binding: pa.Table | None = field(default=None, init=False)
    selected_scan: core.PropertyTableScan | None = field(default=None, init=False)

    def prepare(
        self,
        pattern: core.NodePattern,
        requested: set[str] | None,
        loader: core.PropertyTableLoader | None,
    ) -> set[str] | None:
        """Split compatible property scans; otherwise detach from the original binding."""
        self.binding = None
        self.selected_scan = None
        if (
            requested is None
            or len(pattern.labels) != 1
            or not isinstance(loader, core._PropertyProjectionLoader)
            or loader.scan is None
            or loader.schema is None
        ):
            return requested
        schema = loader.schema(pattern.labels[0])
        required = (requested - _BINDING_METADATA) | {"node_id"}
        if all(schema.names.count(name) == 1 for name in required) and pa.types.is_int64(
            schema.field("node_id").type
        ):
            self.selected_scan = loader.scan
            return requested - self.fields
        return requested

    def detach(self, nodes: pa.Table) -> pa.Table:
        """Keep the original binding types while dropping wide join payloads."""
        if self.selected_scan is not None:
            return nodes
        identity = core._binding_column_name(self.variable, core._NODE_ID_FIELD)
        names = [core._binding_column_name(self.variable, name) for name in sorted(self.fields)]
        present = [name for name in names if name in nodes.column_names]
        self.binding = nodes.select([identity, *present])
        return nodes.drop_columns(present)

    def restore(
        self,
        window: pa.Table,
        nodes: pa.Table,
        terminal: core.NodePattern,
        property_loader: core.PropertyTableLoader | None,
    ) -> pa.Table:
        """Gather by ID while keeping the selected order and multiplicity."""
        if not self.fields:
            return window
        identity = core._binding_column_name(self.variable, core._NODE_ID_FIELD)
        ids = window[identity]
        requested_ids = pc.unique(ids)
        values = self.binding
        if self.selected_scan is not None:
            properties = self.selected_scan(
                terminal.labels[0],
                self.fields,
                (ScanPredicate("node_id", "in", tuple(requested_ids.to_pylist())),),
            )
            # Keep just the selected rows even when the storage scan cannot push down IN.
            properties = properties.filter(pc.is_in(properties["node_id"], value_set=requested_ids))
            values = properties.rename_columns(
                [
                    identity
                    if name == "node_id"
                    else core._binding_column_name(self.variable, name)
                    for name in properties.column_names
                ]
            )
        if values is None:
            values = core._node_binding_table(
                nodes,
                self.variable,
                requested_fields=self.fields,
                pattern=terminal,
                node_property_loader=property_loader,
                candidate_ids=requested_ids,
            )
        names = [core._binding_column_name(self.variable, name) for name in sorted(self.fields)]
        present = [name for name in names if name in values.column_names]
        if not present:
            return window
        indices = pc.index_in(ids, value_set=values[identity])
        payload = _encode_nested_join_columns(values.select(present).take(indices))
        for name in present:
            window = window.append_column(name, payload[name])
        return window


@dataclass(slots=True)
class TerminalProjection(DeferredNodeProperties):
    reuse_binding: bool
    window: tuple[tuple[core.OrderByItem, ...], int] | None = None
    terminal_only_order: bool = False
    prefixes: dict[str, DeferredNodeProperties] = field(default_factory=dict)

    def can_scan_selected(
        self,
        label: str,
        score: str,
        requested: set[str],
        loader: core._PropertyProjectionLoader,
    ) -> bool:
        """Only split a ranked binding when both reads use the original projection types."""
        assert loader.schema is not None
        schema = loader.schema(label)
        required = requested - _BINDING_METADATA
        return (
            all(schema.names.count(name) == 1 for name in {"node_id", score, *required})
            and pa.types.is_int64(schema.field("node_id").type)
            and pa.types.is_integer(schema.field(score).type)
        )

    def can_batch(self, prefixes: pa.Table, terminal_nodes: pa.Table) -> bool:
        """Only batch orderings whose comparison is independent of the other rows."""
        assert self.window is not None
        order, _ = self.window
        for item in order:
            source = terminal_nodes if item.variable == self.variable else prefixes
            name = core._binding_column_name(item.variable, item.field)
            if name in source.column_names:
                kind = source[name].type
                if not (pa.types.is_integer(kind) or pa.types.is_null(kind)):
                    return False
        return True


def split_terminal_projection(
    query: core.CompiledMatchQuery,
) -> tuple[core.CompiledMatchQuery, TerminalProjection | None]:
    """Select a narrower plan for an ordered window over two fixed hops."""
    if (
        query.distinct
        or len(query.patterns) != 1
        or not isinstance(path := query.patterns[0], core.PathPattern)
        or len(path.steps) != 2
        or any(step.variable_length or step.direction == "undirected" for step in path.steps)
        or any(
            item.aggregate is not None or item.scalar_expression is not None
            for item in query.return_items
        )
    ):
        return query, None
    terminal = path.steps[-1].node
    fields = core._required_fields_for_match(
        query.patterns, query.where_predicate, return_items=(), order_by=query.order_by
    )
    metadata = {core._NODE_ID_FIELD, core._ENTITY_ID_FIELD}
    dependencies = fields.get(terminal.variable, set())
    order_properties = {
        item.field
        for item in query.order_by or ()
        if item.variable == terminal.variable and _direct_node_property(item.field)
    }
    if dependencies - (metadata | order_properties):
        return query, None
    late: set[str] = set()
    early = []
    for item in query.return_items:
        if item.variable != terminal.variable or item.field in dependencies | metadata:
            early.append(item)
        elif item.field is not None and _direct_node_property(item.field):
            late.add(item.field)
        else:
            return query, None
    # The presence of other columns can change whether binding uses a derived
    # table or canonical values. Keep a single binding when ordering by a property.
    reuse_binding = bool(dependencies - metadata)
    order = query.order_by or ()
    node_variables = {path.start.variable, *(step.node.variable for step in path.steps)}
    bound = (query.skip or 0) + (query.limit or 0)
    small_window = (
        query.where_predicate is None
        and not terminal.properties
        and query.limit is not None
        and query.limit > 0
        and bound <= _MAX_BATCHED_WINDOW
    )
    # With all node IDs as sort keys, a tie can differ only in relationship
    # identity. The returned values must also depend solely on those nodes.
    window = (
        (order, bound)
        if small_window
        and node_variables <= {item.variable for item in order if item.field in metadata}
        and all(
            item.variable in node_variables
            and (item.field in metadata or _direct_node_property(item.field))
            for item in order
        )
        and all(item.variable in node_variables for item in query.return_items)
        else None
    )
    terminal_only_order = (
        bool(late)
        and small_window
        and bound <= _MAX_RANKED_WINDOW
        and len(order) == 1
        and order[0].variable == terminal.variable
        and _direct_node_property(order[0].field)
        and all(item.variable == terminal.variable for item in query.return_items)
    )
    if not late and window is None:
        return query, None
    prefixes = {}
    if window is not None and not (path.start.properties or path.steps[0].node.properties):
        for node in (path.start, path.steps[0].node):
            items = [item for item in query.return_items if item.variable == node.variable]
            if not items or any(item.field is None for item in items):
                continue
            payload = {
                item.field
                for item in items
                if item.field is not None
                and _direct_node_property(item.field)
                and item.field not in fields.get(node.variable, set())
            }
            if payload:
                prefixes[node.variable] = DeferredNodeProperties(node.variable, payload)

    return (
        query if reuse_binding else replace(query, return_items=tuple(early)),
        TerminalProjection(
            terminal.variable, late, reuse_binding, window, terminal_only_order, prefixes
        ),
    )


def bounded_expansion_batches(
    prefixes: pa.Table,
    edges: pa.Table,
    prefix_key: str,
    edge_key: str,
    *,
    ranges: AdjacencyRanges | None = None,
) -> Iterator[tuple[pa.Table, pa.Table]] | None:
    """Limit the size of the final join using the degree of each prefix endpoint."""
    if not prefixes.num_rows or not edges.num_rows:
        return None
    row_bytes = max(1, prefixes.nbytes // prefixes.num_rows + edges.nbytes // edges.num_rows)
    batch_rows = min(_WINDOW_JOIN_BATCH_ROWS, max(1, _WINDOW_JOIN_BATCH_BYTES // row_bytes))
    min_rows = min(_WINDOW_JOIN_MIN_ROWS, 4 * batch_rows)
    if prefixes.num_rows * edges.num_rows <= min_rows:
        return None

    prefix_order = pc.sort_indices(prefixes[prefix_key])
    prefix_ids = pc.take(prefixes[prefix_key], prefix_order).to_numpy()
    if ranges is None:
        edge_order = pc.sort_indices(edges[edge_key])
        edge_ids = pc.take(edges[edge_key], edge_order).to_numpy()
        left = np.searchsorted(edge_ids, prefix_ids, side="left")
        right = np.searchsorted(edge_ids, prefix_ids, side="right")
    else:
        edge_order = ranges.positions
        left, right = ranges.bounds(prefix_ids)
    cumulative = np.cumsum(right - left)
    if cumulative[-1] <= min_rows:
        return None

    def edge_slice(start: int, length: int) -> pa.Table:
        if ranges is not None and ranges.contiguous_offset is not None:
            return edges.slice(start + ranges.contiguous_offset, length)
        return edges.take(edge_order.slice(start, length))

    def batches() -> Iterator[tuple[pa.Table, pa.Table]]:
        begin = 0
        while begin < len(left):
            previous = cumulative[begin - 1] if begin else 0
            end = min(
                int(np.searchsorted(cumulative, previous + batch_rows, side="right")),
                int(np.searchsorted(right, left[begin] + batch_rows, side="right")),
            )
            if end <= begin:
                prefix = prefixes.take(prefix_order.slice(begin, 1))
                for offset in range(left[begin], right[begin], batch_rows):
                    size = min(batch_rows, right[begin] - offset)
                    yield prefix, edge_slice(offset, size)
                end = begin + 1
            elif cumulative[end - 1] > previous:
                low, high = int(left[begin]), int(right[end - 1])
                yield (
                    prefixes.take(prefix_order.slice(begin, end - begin)),
                    edge_slice(low, high - low),
                )
            begin = end

    return batches()
