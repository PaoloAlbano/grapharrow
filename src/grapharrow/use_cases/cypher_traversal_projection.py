"""Defer terminal properties until an ordered traversal has selected its rows."""

from __future__ import annotations

from dataclasses import replace

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.adapters.tabular import _encode_nested_join_columns
from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.cypher_traversal_aggregate import _direct_node_property


def split_terminal_projection(
    query: core.CompiledMatchQuery,
) -> tuple[core.CompiledMatchQuery, set[str]]:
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
        return query, set()
    terminal = path.steps[-1].node
    fields = core._required_fields_for_match(
        query.patterns, query.where_predicate, return_items=(), order_by=query.order_by
    )
    metadata = {core._NODE_ID_FIELD, core._ENTITY_ID_FIELD}
    if fields.get(terminal.variable, set()) - metadata:
        # Removing projected fields can change how the terminal property table
        # is bound. Only identity columns may be used before the late load.
        return query, set()
    late: set[str] = set()
    early = []
    for item in query.return_items:
        if item.variable != terminal.variable or item.field in metadata:
            early.append(item)
        elif item.field is not None and _direct_node_property(item.field):
            late.add(item.field)
        else:
            return query, set()
    return (replace(query, return_items=tuple(early)), late) if late else (query, late)


def load_terminal_projection(
    window: pa.Table,
    nodes: pa.Table,
    terminal: core.NodePattern,
    fields: set[str],
    property_loader: core.PropertyTableLoader | None,
) -> pa.Table:
    """Gather properties by node ID, keeping the selected order and multiplicity."""
    identity = core._binding_column_name(terminal.variable, core._NODE_ID_FIELD)
    ids = window[identity]
    values = core._node_binding_table(
        nodes,
        terminal.variable,
        requested_fields=fields,
        pattern=terminal,
        node_property_loader=property_loader,
        candidate_ids=pc.unique(ids),
    )
    names = [core._binding_column_name(terminal.variable, field) for field in sorted(fields)]
    available = [name for name in names if name in values.column_names]
    indices = pc.index_in(ids, value_set=values[identity])
    payload = _encode_nested_join_columns(values.select(available).take(indices))
    for name in available:
        window = window.append_column(name, payload[name])
    return window
