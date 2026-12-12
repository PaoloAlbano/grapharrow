"""Reduce directed traversal aggregates without materializing path bindings."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from typing import Any, cast

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.cypher_plan import (
    AggregateCountPlan,
    ExpandPlan,
    LogicalPlan,
    NodeScanPlan,
)
from grapharrow.use_cases.graph import GraphTabularState, QueryResult


def _weighted_steps(plan: LogicalPlan) -> tuple[NodeScanPlan, tuple[ExpandPlan, ...]] | None:
    if not isinstance(plan, ExpandPlan) or not isinstance(previous := plan.input, ExpandPlan):
        return None
    if isinstance(previous.input, NodeScanPlan):
        return previous.input, (previous, plan)
    if not isinstance(first := previous.input, ExpandPlan) or not isinstance(
        first.input, NodeScanPlan
    ):
        return None
    steps = (first, previous, plan)
    # When each hop has a disjoint type, no count needs to remember edge identities.
    if any(step.rel_type is None or len(step.rel_type_alternatives) > 1 for step in steps):
        return None
    if len({step.rel_type for step in steps}) != len(steps):
        return None
    return first.input, steps


def supports_weighted_path_grouping(plan: LogicalPlan, grouping: tuple[core.WithItem, ...]) -> bool:
    """Support grouping by direct properties of the terminal node."""
    return (
        isinstance(plan, ExpandPlan)
        and _weighted_steps(plan) is not None
        and all(
            item.source_variable == plan.end_variable
            and item.source_field is not None
            and item.source_field not in {"keys", "labels"}
            and core._decode_function_field(item.source_field) is None
            for item in grouping
        )
    )


def try_aggregate_weighted_path(
    plan: AggregateCountPlan,
    state: GraphTabularState,
    *,
    adjacency_loader: Callable[[str], pa.Table] | None,
    node_property_loader: core.PropertyTableLoader | None,
) -> QueryResult | None:
    """Reduce the weighted terminal rows to scalar aggregates."""
    weighted = _weighted_terminal_rows(
        plan, state, adjacency_loader=adjacency_loader, node_property_loader=node_property_loader
    )
    if weighted is None:
        return None
    _, columns, weights, end_index = weighted
    items = cast(tuple[core.ReturnItem, ...], plan.return_items)
    result: dict[str, Any] = {}
    reached_nodes = None
    for item, column in zip(items, columns, strict=True):
        if item.aggregate_distinct:
            assert column is not None
            if reached_nodes is None:
                # Only positive path weights reach this point. Take each node
                # once, then deduplicate property values shared by different nodes.
                reached_nodes = pc.unique(end_index)
            result[item.expression] = core._count_distinct_non_null(pc.take(column, reached_nodes))
            continue
        contributions = _aggregate_contributions(item, column, weights, end_index)
        value = pc.sum(contributions).as_py()
        result[item.expression] = (value or 0) if item.aggregate == "count" else value
    return QueryResult(tuple(item.expression for item in items), (result,))


def try_group_weighted_path(
    plan: AggregateCountPlan,
    state: GraphTabularState,
    *,
    adjacency_loader: Callable[[str], pa.Table] | None,
    node_property_loader: core.PropertyTableLoader | None,
) -> pa.Table | None:
    """Group weighted terminal rows before applying the result window."""
    weighted = _weighted_terminal_rows(
        plan, state, adjacency_loader=adjacency_loader, node_property_loader=node_property_loader
    )
    if weighted is None:
        return None
    projection, columns, weights, end_index = weighted
    if projection is None:
        return None

    items = cast(tuple[core.ReturnItem, ...], plan.return_items)
    weighted_groups = projection.take(end_index)
    aggregate_names = [f"__weighted__.{i}" for i in range(len(items))]
    for name, item, column in zip(aggregate_names, items, columns, strict=True):
        weighted_groups = weighted_groups.append_column(
            name, _aggregate_contributions(item, column, weights, end_index)
        )
    keys = projection.column_names
    grouped = weighted_groups.group_by(keys, use_threads=False).aggregate(
        [(name, "sum") for name in aggregate_names]
    )
    return grouped.rename_columns(
        [*keys, *(core._binding_column_name(item.expression, "value") for item in items)]
    )


def _aggregate_contributions(
    item: core.ReturnItem,
    column: pa.ChunkedArray | pa.Array | None,
    weights: pa.ChunkedArray,
    end_index: pa.ChunkedArray,
) -> pa.Array | pa.ChunkedArray:
    if item.count_all:
        return weights
    assert column is not None
    values = pc.take(column, end_index)
    if item.aggregate == "count":
        return pc.if_else(pc.is_valid(values), weights, 0)
    # Integer Arrow sums and multiplication have the same wraparound semantics.
    return pc.multiply(weights, pc.cast(values, pa.int64()))


def _weighted_terminal_rows(
    plan: AggregateCountPlan,
    state: GraphTabularState,
    *,
    adjacency_loader: Callable[[str], pa.Table] | None,
    node_property_loader: core.PropertyTableLoader | None,
) -> (
    tuple[
        pa.Table | None, list[pa.ChunkedArray | pa.Array | None], pa.ChunkedArray, pa.ChunkedArray
    ]
    | None
):
    """Keep path counts per reached node instead of materializing prefixes."""
    traversal = _weighted_steps(plan.input)
    if traversal is None:
        return None
    start, steps = traversal
    first, *middle, last = steps
    if any(hop.edge_properties or hop.edge_pushdown_predicate is not None for hop in steps):
        return None
    items = cast(tuple[core.ReturnItem, ...], plan.return_items)
    if any(
        item.aggregate_transform is not None
        or item.scalar_expression is not None
        or item.metadata_only
        or (
            item.field is not None
            and (item.field == "keys" or core._decode_function_field(item.field) is not None)
        )
        or item.aggregate not in {"count", "sum"}
        or (not item.count_all and item.variable != last.end_variable)
        or (
            item.aggregate_distinct
            and (
                plan.grouping_items
                or item.aggregate != "count"
                or item.count_all
                or (item.field is not None and not _direct_node_property(item.field))
            )
        )
        for item in items
    ):
        return None

    start_pattern = core.NodePattern(start.variable, start.labels, start.properties)
    first_step, last_step = core._expand_plan_step(first), core._expand_plan_step(last)
    end = _filtered_nodes(
        state.node_table,
        last_step.node,
        last.end_requested_fields,
        last.end_pushdown_predicate,
        node_property_loader,
    )
    if end is None:
        return None
    columns = [None if item.count_all else core._aggregate_input_array(end, item) for item in items]
    if any(
        not item.count_all
        and (
            column is None
            or (item.aggregate == "sum" and not pa.types.is_signed_integer(column.type))
            or (item.aggregate_distinct and not _supports_distinct_values(column))
        )
        for item, column in zip(items, columns, strict=True)
    ):
        # Floating-point sums and encoded DISTINCT values use the regular plan.
        return None
    projection = None
    if plan.grouping_items:
        grouping = cast(tuple[core.WithItem, ...], plan.grouping_items)
        projection = core._project_with_items_table(end, grouping)
        if any(
            not (
                pa.types.is_null(column.type)
                or pa.types.is_boolean(column.type)
                or pa.types.is_integer(column.type)
                or pa.types.is_string(column.type)
            )
            or core._has_encoded_values(column)
            for column in projection.columns
        ) or any(column is not None and core._has_encoded_values(column) for column in columns):
            # Encoded values can require Python grouping and value equality.
            return None

    start_rows = _filtered_nodes(
        state.node_table,
        start_pattern,
        start.requested_fields,
        start.pushdown_predicate,
        node_property_loader,
    )
    middle_rows = _filtered_nodes(
        state.node_table,
        first_step.node,
        first.end_requested_fields,
        first.end_pushdown_predicate,
        node_property_loader,
    )
    if start_rows is None or middle_rows is None:
        return None
    start_ids = start_rows[core._binding_column_name(start.variable, core._NODE_ID_FIELD)]
    middle_ids = middle_rows[core._binding_column_name(first.end_variable, core._NODE_ID_FIELD)]
    end_ids = end[core._binding_column_name(last.end_variable, core._NODE_ID_FIELD)]
    del start_rows, middle_rows, end
    prefixes = _oriented_edges(state, first_step, first, adjacency_loader, start_ids)
    prefixes = prefixes.filter(
        pc.and_(
            pc.is_in(prefixes["start"], value_set=start_ids),
            pc.is_in(prefixes["end"], value_set=middle_ids),
        )
    )
    prefix_counts = pc.value_counts(prefixes["end"])
    reached = prefix_counts.field("values")
    counts = prefix_counts.field("counts")
    if middle:
        hop = middle[0]
        step = core._expand_plan_step(hop)
        next_rows = _filtered_nodes(
            state.node_table,
            step.node,
            hop.end_requested_fields,
            hop.end_pushdown_predicate,
            node_property_loader,
        )
        if next_rows is None:
            return None
        allowed = next_rows[core._binding_column_name(hop.end_variable, core._NODE_ID_FIELD)]
        edges = _oriented_edges(state, step, hop, adjacency_loader, reached)
        prefix_index = pc.index_in(edges["start"], value_set=reached)
        keep = pc.and_(pc.is_valid(prefix_index), pc.is_in(edges["end"], value_set=allowed))
        groups = (
            pa.table(
                {
                    "node": pc.filter(edges["end"], keep),
                    "weight": pc.take(counts, pc.filter(prefix_index, keep)),
                }
            )
            .group_by("node", use_threads=False)
            .aggregate([("weight", "sum")])
        )
        reached, counts = groups["node"], groups["weight_sum"]
    terminal = _oriented_edges(state, last_step, last, adjacency_loader, reached)
    prefix_index = pc.index_in(terminal["start"], value_set=reached)
    weights = pc.fill_null(pc.take(counts, prefix_index), 0)
    if not middle:
        reused = pc.is_in(terminal["edge_id"], value_set=prefixes["edge_id"])
        if first.direction == last.direction:
            # In the same direction an edge joins to itself only at a self-loop.
            reused = pc.and_(reused, pc.equal(terminal["start"], terminal["end"]))
        weights = pc.subtract(weights, pc.cast(reused, pa.int64()))
    end_index = pc.index_in(terminal["end"], value_set=end_ids)
    live = pc.and_(pc.greater(weights, 0), pc.is_valid(end_index))
    weights = pc.filter(weights, live)
    end_index = pc.filter(end_index, live)

    return projection, columns, weights, end_index


def _supports_distinct_values(column: pa.Array | pa.ChunkedArray) -> bool:
    """Keep scalar DISTINCT on the same Arrow value representation as a join."""
    kind = column.type
    return (
        pa.types.is_null(kind)
        or pa.types.is_boolean(kind)
        or pa.types.is_integer(kind)
        or pa.types.is_floating(kind)
        or pa.types.is_large_string(kind)
        or (pa.types.is_string(kind) and not core._has_encoded_values(column))
    )


def _direct_node_property(field: str) -> bool:
    return (
        field not in {"id", "keys", "labels", "node_id"}
        and not field.startswith("__")
        and core._decode_function_field(field) is None
    )


def _filtered_nodes(
    nodes: pa.Table,
    pattern: core.NodePattern,
    requested_fields: set[str] | None,
    pushdown_predicate: object,
    loader: core.PropertyTableLoader | None,
) -> pa.Table | None:
    """Apply eligible comparisons to each node once, before extending paths."""
    predicate = cast(core.WherePredicate | None, pushdown_predicate)
    conjuncts = core._flatten_and_predicates(predicate) if predicate is not None else ()
    comparisons = list(pattern.properties.items())
    for conjunct in conjuncts:
        if (
            not isinstance(conjunct, core.Comparison | core.NullPredicate)
            or conjunct.variable != pattern.variable
            or not _direct_node_property(conjunct.field)
        ):
            return None
        if isinstance(conjunct, core.Comparison):
            if conjunct.left_expression is not None:
                return None
            comparisons.append((conjunct.field, conjunct.value))
    if any(
        not _direct_node_property(field)
        or type(value) not in {bool, int, str, type(None)}
        or (type(value) is int and not -(2**63) <= value < 2**63)
        for field, value in comparisons
    ):
        return None

    # An unchecked comparison on the property side could evaluate rows the
    # original traversal would never reach.
    scan_pattern = replace(pattern, properties={}) if pattern.properties else pattern
    bindings = core._node_binding_table(
        nodes,
        pattern.variable,
        requested_fields=requested_fields,
        pattern=scan_pattern,
        node_property_loader=loader,
    )
    for field, value in comparisons:
        column = core._resolve_table_field_array(bindings, variable=pattern.variable, field=field)
        if column is None or pa.types.is_null(column.type) or value is None:
            continue
        if column.type != pa.scalar(value).type or core._has_encoded_values(column):
            return None
    return core._apply_where_predicate_table(
        core._apply_node_pattern_filter(bindings, pattern), predicate
    )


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
