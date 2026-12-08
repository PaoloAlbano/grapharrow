"""Materialize whole entities only after a bounded Cypher result window."""

from __future__ import annotations

from contextlib import nullcontext
from dataclasses import dataclass, replace
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.cypher_window import limit_optimizations_enabled
from grapharrow.use_cases.graph import GraphTabularState, QueryResult

_MAX_DEFERRED_ENTITIES_PER_BINDING = 4096


def try_entity_projection(
    executor: core.CypherQueryUseCase,
    query: core.CompiledMatchQuery | core.CompiledMatchOptionalQuery,
    state: GraphTabularState | None,
) -> QueryResult | None:
    if (
        query.limit is None
        or not core._cypher_planner_enabled()
        or not limit_optimizations_enabled()
    ):
        return None
    if isinstance(query, core.CompiledMatchOptionalQuery):
        patterns = query.match_patterns + query.optional_patterns
        include_edges = True
    else:
        if core._predicate_has_exists_pattern(query.where_predicate):
            return None
        patterns = query.patterns
        include_edges = core._match_requires_edges(patterns, query.where_predicate)
    returns, entities = _defer_entity_returns(
        query.return_items,
        patterns,
        distinct=query.distinct,
        order_by=query.order_by,
        limit=query.limit,
    )
    if not entities:
        return None
    scan = replace(query, return_items=returns)
    plan = (
        core._build_match_optional_logical_plan(scan)
        if isinstance(scan, core.CompiledMatchOptionalQuery)
        else core._build_match_logical_plan(scan)
    )
    if plan is None or not plan.planned_order_window:
        return None
    lease = (
        executor._graph_service.borrow_tabular_state(include_edges=include_edges)
        if state is None
        else nullcontext(state)
    )
    with lease as pinned:
        planned = executor._execute_match_logical_plan(plan, state=pinned)
        bindings = planned.table
        if bindings is None:
            return None
        values = _materialize_entity_returns(entities, bindings, pinned)
        if values is None:
            return None
        return core._build_query_result_from_table(query.return_items, bindings, entities=values)


@dataclass(frozen=True, slots=True)
class DeferredEntity:
    variable: str
    is_node: bool

    @property
    def field(self) -> str:
        return core._NODE_ID_FIELD if self.is_node else core._ENTITY_ID_FIELD

    def materialize(self, bindings: pa.Table, state: GraphTabularState) -> list[Any] | None:
        column = core._binding_column_name(self.variable, self.field)
        if column not in bindings.column_names:
            return None
        ids = bindings[column]
        unique_ids = pc.drop_null(pc.unique(ids))
        if not len(unique_ids):
            return [None] * bindings.num_rows
        canonical = state.node_table if self.is_node else state.edge_table
        if "properties_json" not in canonical.column_names:
            return None
        key = "node_id" if self.is_node else "edge_id"
        positions = pc.index_in(unique_ids, value_set=canonical[key])
        if positions.null_count:
            return None
        selected = canonical.take(positions)
        binder = (
            core._node_binding_table_from_canonical_table
            if self.is_node
            else core._edge_binding_table_from_canonical_table
        )
        values = core._project_bound_entity_values_from_table(
            binder(selected, self.variable, requested_fields=None), self.variable
        )
        return [
            None if index is None else values[index]
            for index in pc.index_in(ids, value_set=unique_ids).to_pylist()
        ]


def _defer_entity_returns(
    items: tuple[core.ReturnItem, ...],
    patterns: tuple[core.CompiledPattern, ...],
    *,
    distinct: bool,
    order_by: tuple[core.OrderByItem, ...] | None,
    limit: int | None,
) -> tuple[tuple[core.ReturnItem, ...], tuple[DeferredEntity, ...]]:
    """Keep row keys and all filter, sort and scalar dependencies in the plan."""
    if (
        distinct
        or order_by is None
        or limit is None
        or limit > _MAX_DEFERRED_ENTITIES_PER_BINDING
        or any(item.aggregate is not None or item.scalar_expression is not None for item in items)
        or not any(item.field is None for item in items)
    ):
        return items, ()
    roles: dict[str, bool] = {}
    for pattern in patterns:
        if isinstance(pattern, core.NodePattern):
            roles[pattern.variable] = True
            continue
        if pattern.capture_relationships or any(step.variable_length for step in pattern.steps):
            return items, ()
        roles[pattern.start.variable] = True
        for step in pattern.steps:
            roles[step.node.variable] = True
            if step.variable is not None:
                roles[step.variable] = False

    if any(item.field is None and item.variable not in roles for item in items):
        return items, ()
    entities = {
        item.variable: DeferredEntity(item.variable, roles[item.variable])
        for item in items
        if item.field is None
    }
    return (
        tuple(
            replace(item, field=entities[item.variable].field) if item.field is None else item
            for item in items
        ),
        tuple(entities.values()),
    )


def _materialize_entity_returns(
    entities: tuple[DeferredEntity, ...], bindings: pa.Table, state: GraphTabularState
) -> dict[str, list[Any]] | None:
    results = {}
    for entity in entities:
        values = entity.materialize(bindings, state)
        if values is None:
            return None
        results[entity.variable] = values
    return results
