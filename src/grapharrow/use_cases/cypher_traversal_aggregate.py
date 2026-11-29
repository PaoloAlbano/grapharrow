"""Reduce directed two-hop aggregates without materializing path bindings."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, cast

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.cypher_plan import AggregateCountPlan, ExpandPlan, NodeScanPlan
from grapharrow.use_cases.graph import GraphTabularState, QueryResult


def try_aggregate_two_hop_path(
    plan: AggregateCountPlan,
    state: GraphTabularState,
    *,
    adjacency_loader: Callable[[str], pa.Table] | None,
    node_property_loader: core.PropertyTableLoader | None,
) -> QueryResult | None:
    """Count legal prefixes per middle node and use them as terminal weights."""
    second = plan.input
    if not isinstance(second, ExpandPlan) or not isinstance(first := second.input, ExpandPlan):
        return None
    start = first.input
    if (
        not isinstance(start, NodeScanPlan)
        or start.properties
        or start.pushdown_predicate is not None
        or any(
            hop.edge_properties
            or hop.end_properties
            or hop.edge_pushdown_predicate is not None
            or hop.end_pushdown_predicate is not None
            for hop in (first, second)
        )
    ):
        return None
    items = cast(tuple[core.ReturnItem, ...], plan.return_items)
    if any(
        item.aggregate_distinct
        or item.aggregate_transform is not None
        or item.scalar_expression is not None
        or item.metadata_only
        or (
            item.field is not None
            and (item.field == "keys" or core._decode_function_field(item.field) is not None)
        )
        or item.aggregate not in {"count", "sum"}
        or (not item.count_all and item.variable != second.end_variable)
        for item in items
    ):
        return None

    start_pattern = core.NodePattern(start.variable, start.labels, start.properties)
    first_step, second_step = core._expand_plan_step(first), core._expand_plan_step(second)
    start_ids = _node_ids(state.node_table, start_pattern)
    middle_ids = _node_ids(state.node_table, first_step.node)
    end = core._apply_node_pattern_filter(
        core._node_binding_table(
            state.node_table,
            second.end_variable,
            requested_fields=second.end_requested_fields,
            pattern=second_step.node,
            node_property_loader=node_property_loader,
        ),
        second_step.node,
    )
    end_ids = end[core._binding_column_name(second.end_variable, core._NODE_ID_FIELD)]
    columns = [None if item.count_all else core._aggregate_input_array(end, item) for item in items]
    if any(
        item.aggregate == "sum" and (column is None or not pa.types.is_signed_integer(column.type))
        for item, column in zip(items, columns, strict=True)
    ):
        # Floating-point reassociation and encoded values need the regular aggregate path.
        return None

    prefixes = _oriented_edges(state, first_step, first, adjacency_loader, start_ids)
    prefixes = prefixes.filter(
        pc.and_(
            pc.is_in(prefixes["start"], value_set=start_ids),
            pc.is_in(prefixes["end"], value_set=middle_ids),
        )
    )
    prefix_counts = pc.value_counts(prefixes["end"])
    reached = prefix_counts.field("values")
    terminal = _oriented_edges(state, second_step, second, adjacency_loader, reached)
    prefix_index = pc.index_in(terminal["start"], value_set=reached)
    weights = pc.fill_null(pc.take(prefix_counts.field("counts"), prefix_index), 0)
    reused = pc.is_in(terminal["edge_id"], value_set=prefixes["edge_id"])
    if first.direction == second.direction:
        # In the same direction an edge joins to itself only at a self-loop.
        reused = pc.and_(reused, pc.equal(terminal["start"], terminal["end"]))
    weights = pc.subtract(weights, pc.cast(reused, pa.int64()))
    end_index = pc.index_in(terminal["end"], value_set=end_ids)
    live = pc.and_(pc.greater(weights, 0), pc.is_valid(end_index))
    weights = pc.filter(weights, live)
    end_index = pc.filter(end_index, live)

    result: dict[str, Any] = {}
    for item, column in zip(items, columns, strict=True):
        if item.count_all:
            result[item.expression] = pc.sum(weights).as_py() or 0
        elif column is None:
            return None  # Preserve the regular executor's unknown-binding diagnostic.
        else:
            values = pc.take(column, end_index)
            if item.aggregate == "count":
                result[item.expression] = (
                    pc.sum(pc.filter(weights, pc.is_valid(values))).as_py() or 0
                )
            else:
                # Integer Arrow sums and multiplication have the same wraparound semantics.
                result[item.expression] = pc.sum(
                    pc.multiply(weights, pc.cast(values, pa.int64()))
                ).as_py()
    return QueryResult(tuple(item.expression for item in items), (result,))


def _node_ids(nodes: pa.Table, pattern: core.NodePattern) -> pa.ChunkedArray:
    bindings = core._node_binding_table(nodes, pattern.variable, requested_fields=set())
    matched = core._apply_node_pattern_filter(bindings, pattern)
    return matched[core._binding_column_name(pattern.variable, core._NODE_ID_FIELD)]


def _oriented_edges(
    state: GraphTabularState,
    step: core.RelationshipStep,
    plan: ExpandPlan,
    adjacency_loader: Callable[[str], pa.Table] | None,
    start_ids: pa.Array | pa.ChunkedArray,
) -> pa.Table:
    edges = core._edge_match_table(
        state.edge_table,
        plan.edge_variable,
        step,
        requested_fields=plan.edge_requested_fields,
        adjacency_by_source_loader=adjacency_loader,
        source_ids=start_ids,
    )
    if not core._uses_typed_adjacency_path(
        step, plan.edge_requested_fields
    ) or core._has_relationship_type_alternatives(step):
        edges = core._apply_edge_pattern_filter(edges, plan.edge_variable, step)
    start, end = ("source", "target") if plan.direction == "outgoing" else ("target", "source")
    return edges.select(
        [f"{plan.edge_variable}.{name}" for name in (core._ENTITY_ID_FIELD, start, end)]
    ).rename_columns(["edge_id", "start", "end"])
