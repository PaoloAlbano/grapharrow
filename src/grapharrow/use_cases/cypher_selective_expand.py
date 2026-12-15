"""Read a directed Cypher hop and its selected relationship properties."""

from __future__ import annotations

import pyarrow as pa  # type: ignore[import-untyped]

from grapharrow.core import property_codec
from grapharrow.core.errors import StorageError
from grapharrow.domain import SnapshotManifest
from grapharrow.storage.contracts import MAX_SELECTIVE_ADJACENCY_SOURCES
from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.graph import GraphStateUseCase, QueryResult


def try_id_expand(
    executor: core.CypherQueryUseCase, query: core.CompiledMatchQuery, *, arrow: bool
) -> pa.Table | QueryResult | None:
    """Project IDs and relationship properties without loading canonical tables."""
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
        not _supported_field(item, variables, step.variable)
        or item.aggregate is not None
        or item.scalar_expression is not None
        for item in query.return_items
    ):
        return None
    if any(not _supported_field(item, variables, step.variable) for item in query.order_by or ()):
        return None
    if query.order_by is None and (query.skip is not None or query.limit is not None):
        return None

    predicates = _split_predicates(query.where_predicate, pattern.start.variable, step.variable)
    if predicates is None:
        return None
    frontier, filters = predicates
    incoming = step.direction == "incoming"
    with graph.borrow_snapshot() as snapshot:
        edges = graph.select_snapshot_adjacency(
            snapshot, step.rel_type, frontier, incoming=incoming
        )
        if edges is None:
            return None
        source, target = ("dst_id", "src_id") if incoming else ("src_id", "dst_id")
        columns = {
            core._binding_column_name(pattern.start.variable, core._ENTITY_ID_FIELD): edges[source],
            core._binding_column_name(step.node.variable, core._ENTITY_ID_FIELD): edges[target],
        }
        if step.variable is not None:
            columns[core._binding_column_name(step.variable, core._ENTITY_ID_FIELD)] = edges[
                "edge_id"
            ]
        rows = pa.table(columns)
        order_by, skip, limit = query.order_by, query.skip, query.limit
        projections: tuple[core.ReturnItem | core.OrderByItem, ...] = (
            *query.return_items,
            *(order_by or ()),
        )
        fields = {
            item.field for item in projections if item.field is not None and not item.metadata_only
        }
        fields.update(predicate.field for predicate in filters)
        if fields:
            assert step.variable is not None
            if (
                not filters
                and not query.distinct
                and all(item.metadata_only for item in order_by or ())
                and (skip is not None or limit is not None)
            ):
                rows = executor._apply_result_window(
                    rows, order_by=order_by, skip=skip, limit=limit
                )
                order_by, skip, limit = None, None, None
            rows = _with_edge_properties(graph, snapshot, rows, step.variable, fields)
        for predicate in filters:
            rows = core._apply_where_predicate_table(rows, predicate)
    return executor._finalize_table_query_result(
        query.return_items,
        rows,
        distinct=query.distinct,
        order_by=order_by,
        skip=skip,
        limit=limit,
        arrow=arrow,
    )


def _property_field(field: str) -> bool:
    return not field.startswith("__") and field not in {
        "type",
        "source",
        "target",
        "keys",
        "labels",
        "edge_id",
        "src_id",
        "dst_id",
    }


def _supported_field(
    item: core.ReturnItem | core.OrderByItem, variables: tuple[str, ...], edge: str | None
) -> bool:
    if item.metadata_only:
        return item.field == core._ENTITY_ID_FIELD and item.variable in variables
    return item.variable == edge and item.field is not None and _property_field(item.field)


_EdgeFilter = core.Comparison | core.InPredicate | core.NullPredicate | core.StringPredicate


def _split_predicates(
    predicate: core.WherePredicate | None, start: str, edge: str | None
) -> tuple[tuple[int, ...], list[_EdgeFilter]] | None:
    if predicate is None:
        return None
    frontier = None
    filters: list[_EdgeFilter] = []
    for part in core._flatten_and_predicates(predicate):
        ids = _frontier_ids(part, start)
        if ids is not None and frontier is None:
            frontier = ids
        elif (
            isinstance(part, _EdgeFilter)
            and part.variable == edge
            and _property_field(part.field)
            and (
                not isinstance(part, core.Comparison)
                or (
                    part.left_expression is None
                    and not isinstance(
                        part.value, core.PropertyReferenceValue | core.ScalarExpression
                    )
                )
            )
        ):
            filters.append(part)
        else:
            return None
    return None if frontier is None else (frontier, filters)


def _with_edge_properties(
    graph: GraphStateUseCase,
    snapshot: SnapshotManifest,
    rows: pa.Table,
    edge: str,
    fields: set[str],
) -> pa.Table:
    ids = rows[core._binding_column_name(edge, core._ENTITY_ID_FIELD)].to_pylist()
    requested = set(ids)
    if not requested:
        return rows
    payloads = graph.load_edge_property_payloads(snapshot, requested)
    by_id = dict(
        zip(payloads["edge_id"].to_pylist(), payloads["properties_json"].to_pylist(), strict=True)
    )
    if by_id.keys() != requested or payloads.num_rows != len(requested):
        raise StorageError("The selected edges could not be read from their pinned snapshot.")
    properties = {
        identifier: core._normalize_property_map(property_codec.loads_property_map(value))
        for identifier, value in by_id.items()
    }
    for field in sorted(fields):
        values = [properties[identifier].get(field) for identifier in ids]
        try:
            column = core._property_binding_array(values)
        except OverflowError:
            column = pa.array(
                [
                    core._JOIN_JSON_PREFIX + property_codec.dumps(value)
                    if value is not None
                    else None
                    for value in values
                ],
                type=pa.string(),
            )
        rows = rows.append_column(core._binding_column_name(edge, field), column)
    return rows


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
