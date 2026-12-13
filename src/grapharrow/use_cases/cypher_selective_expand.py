"""Read a directed Cypher hop from storage when only entity IDs are needed."""

from __future__ import annotations

import pyarrow as pa  # type: ignore[import-untyped]

from grapharrow.storage.contracts import MAX_SELECTIVE_ADJACENCY_SOURCES
from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.graph import GraphStateUseCase, QueryResult


def try_id_expand(
    executor: core.CypherQueryUseCase, query: core.CompiledMatchQuery, *, arrow: bool
) -> pa.Table | QueryResult | None:
    """Project IDs from the matched edge rows without loading canonical tables."""
    graph = executor._graph_service
    if not isinstance(graph, GraphStateUseCase) or len(query.patterns) != 1:
        return None
    pattern = query.patterns[0]
    if not isinstance(pattern, core.PathPattern) or len(pattern.steps) != 1:
        return None
    step = pattern.steps[0]
    if (
        step.rel_type is None
        or step.direction not in ("outgoing", "incoming")
        or step.variable_length
        or step.min_hops != 1
        or step.max_hops != 1
        or step.exclude_self_loops
        or pattern.capture_relationships
        or pattern.start.labels
        or pattern.start.properties
        or step.node.labels
        or step.node.properties
        or step.properties
    ):
        return None
    variables = core._pattern_variables(pattern)
    if len(set(variables)) != len(variables) or any(
        item.field != core._ENTITY_ID_FIELD
        or not item.metadata_only
        or item.variable not in variables
        or item.aggregate is not None
        or item.scalar_expression is not None
        for item in query.return_items
    ):
        return None
    if any(
        item.field != core._ENTITY_ID_FIELD
        or not item.metadata_only
        or item.variable not in variables
        for item in query.order_by or ()
    ):
        return None
    if query.order_by is None and (query.skip is not None or query.limit is not None):
        return None

    frontier = _frontier_ids(query.where_predicate, pattern.start.variable)
    if frontier is None:
        return None
    incoming = step.direction == "incoming"
    edges = graph.select_snapshot_adjacency(step.rel_type, frontier, incoming=incoming)
    if edges is None:
        return None

    source, target = ("dst_id", "src_id") if incoming else ("src_id", "dst_id")
    columns = {
        core._binding_column_name(pattern.start.variable, core._ENTITY_ID_FIELD): edges[source],
        core._binding_column_name(step.node.variable, core._ENTITY_ID_FIELD): edges[target],
    }
    if step.variable is not None:
        columns[core._binding_column_name(step.variable, core._ENTITY_ID_FIELD)] = edges["edge_id"]
    return executor._finalize_table_query_result(
        query.return_items,
        pa.table(columns),
        distinct=query.distinct,
        order_by=query.order_by,
        skip=query.skip,
        limit=query.limit,
        arrow=arrow,
    )


def _frontier_ids(predicate: core.WherePredicate | None, variable: str) -> tuple[int, ...] | None:
    if not isinstance(predicate, core.Comparison | core.InPredicate):
        return None
    if predicate.variable != variable or predicate.field != core._ENTITY_ID_FIELD:
        return None
    values: tuple[object, ...]
    if isinstance(predicate, core.Comparison):
        if predicate.operator != "=" or predicate.left_expression is not None:
            return None
        values = (predicate.value,)
    else:
        values = predicate.values
    if len(values) > MAX_SELECTIVE_ADJACENCY_SOURCES:
        return None
    ids = set()
    for value in values:
        if type(value) is not int or not 1 <= value < 2**63:
            return None
        ids.add(value)
    return tuple(sorted(ids))
