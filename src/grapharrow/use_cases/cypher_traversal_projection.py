"""Defer terminal properties until an ordered traversal has selected its rows."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field, replace

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.adapters.tabular import _encode_nested_join_columns
from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.cypher_traversal_aggregate import _direct_node_property

_WINDOW_JOIN_BATCH_ROWS = 65_536
_WINDOW_JOIN_MIN_ROWS = 4 * _WINDOW_JOIN_BATCH_ROWS
_MAX_BATCHED_WINDOW = 256


@dataclass(slots=True)
class TerminalProjection:
    """Properties that can be attached by node ID after an ordered window."""

    variable: str
    fields: set[str]
    reuse_binding: bool
    window: tuple[tuple[core.OrderByItem, ...], int] | None = None
    binding: pa.Table | None = field(default=None, init=False)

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

    def detach(self, nodes: pa.Table) -> pa.Table:
        """Keep the original binding types while dropping wide join payloads."""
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
        identity = core._binding_column_name(self.variable, core._NODE_ID_FIELD)
        ids = window[identity]
        values = self.binding
        if values is None:
            values = core._node_binding_table(
                nodes,
                self.variable,
                requested_fields=self.fields,
                pattern=terminal,
                node_property_loader=property_loader,
                candidate_ids=pc.unique(ids),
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
    if not late:
        return query, None
    # The presence of other columns can change whether binding uses a derived
    # table or canonical values. Keep a single binding when ordering by a property.
    reuse_binding = bool(dependencies - metadata)
    order = query.order_by or ()
    node_variables = {path.start.variable, *(step.node.variable for step in path.steps)}
    bound = (query.skip or 0) + (query.limit or 0)
    # With all node IDs as sort keys, a tie can differ only in relationship
    # identity. The returned values must also depend solely on those nodes.
    window = (
        (order, bound)
        if query.where_predicate is None
        and not terminal.properties
        and query.limit
        and bound <= _MAX_BATCHED_WINDOW
        and node_variables <= {item.variable for item in order if item.field in metadata}
        and all(
            item.variable in node_variables
            and (item.field in metadata or _direct_node_property(item.field))
            for item in order
        )
        and all(item.variable in node_variables for item in query.return_items)
        else None
    )
    return (
        query if reuse_binding else replace(query, return_items=tuple(early)),
        TerminalProjection(terminal.variable, late, reuse_binding, window),
    )


def bounded_expansion_batches(
    prefixes: pa.Table, edges: pa.Table, prefix_key: str, edge_key: str
) -> Iterator[tuple[pa.Table, pa.Table]] | None:
    """Limit the size of the final join using the degree of each prefix endpoint."""
    batch_rows = _WINDOW_JOIN_BATCH_ROWS
    if prefixes.num_rows * edges.num_rows <= _WINDOW_JOIN_MIN_ROWS:
        return None

    prefix_order = pc.sort_indices(prefixes[prefix_key])
    edge_order = pc.sort_indices(edges[edge_key])
    prefix_ids = pc.take(prefixes[prefix_key], prefix_order).to_numpy()
    edge_ids = pc.take(edges[edge_key], edge_order).to_numpy()
    left = np.searchsorted(edge_ids, prefix_ids, side="left")
    right = np.searchsorted(edge_ids, prefix_ids, side="right")
    cumulative = np.cumsum(right - left)
    if cumulative[-1] <= _WINDOW_JOIN_MIN_ROWS:
        return None

    def batches() -> Iterator[tuple[pa.Table, pa.Table]]:
        begin = 0
        while begin < len(left):
            previous = cumulative[begin - 1] if begin else 0
            end = int(np.searchsorted(cumulative, previous + batch_rows, side="right"))
            if end == begin:
                prefix = prefixes.take(prefix_order.slice(begin, 1))
                for offset in range(left[begin], right[begin], batch_rows):
                    size = min(batch_rows, right[begin] - offset)
                    yield prefix, edges.take(edge_order.slice(offset, size))
                end += 1
            elif cumulative[end - 1] > previous:
                low, high = int(left[begin]), int(right[end - 1])
                yield (
                    prefixes.take(prefix_order.slice(begin, end - begin)),
                    edges.take(edge_order.slice(low, high - low)),
                )
            begin = end

    return batches()
