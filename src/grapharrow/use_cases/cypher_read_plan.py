"""Use the tabular executor for validated composable reads with equivalent bindings."""

from __future__ import annotations

import os
from collections.abc import Callable
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]

from grapharrow.core.errors import QueryError
from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.cypher_expression import Expression
from grapharrow.use_cases.cypher_pipeline import MatchStage, ProjectionStage, ReadQuery
from grapharrow.use_cases.cypher_validation import LegacyValidator
from grapharrow.use_cases.graph import GraphStateUseCase, QueryResult

_TabularQuery = (
    core.CompiledMatchQuery | core.CompiledMatchOptionalQuery | core.CompiledMatchWithQuery
)


def try_tabular_read(
    executor: core.CypherQueryUseCase,
    tree: Any,
    parameters: dict[str, object],
    query: ReadQuery,
    *,
    arrow: bool,
) -> QueryResult | pa.Table | None:
    """Keep composable validation and share the established Arrow runtime when safe."""
    graph = executor._graph_service
    if not isinstance(graph, GraphStateUseCase) or os.environ.get(
        "GRAPHARROW_DISABLE_CYPHER_COLUMNAR", ""
    ).lower() in {"1", "true"}:
        return None
    expected = _tabular_query_type(query)
    if expected is None:
        return None
    try:
        LegacyValidator(parameters).validate(tree)
        compiled = core._compile_query(tree, parameters)
    except QueryError:
        return None
    if not isinstance(compiled, expected) or (
        tuple(item.expression for item in compiled.return_items) != query.columns
    ):
        return None
    if isinstance(compiled, core.CompiledMatchOptionalQuery):
        include_edges = True
    elif isinstance(compiled, core.CompiledMatchWithQuery):
        include_edges = core._match_requires_edges(
            compiled.match_patterns, compiled.match_where_predicate
        )
    else:
        include_edges = core._match_requires_edges(compiled.patterns, compiled.where_predicate)
    with graph.borrow_tabular_state(include_edges=include_edges) as state:
        loader = executor._node_property_loader_for_state(state)
        if (
            not isinstance(loader, core._PropertyProjectionLoader)
            or loader.schema is None
            or not _compatible_property_types(query, loader.schema)
        ):
            return None
        if isinstance(compiled, core.CompiledMatchQuery):
            return executor._execute_match(compiled, arrow=arrow, state=state)
        if isinstance(compiled, core.CompiledMatchWithQuery):
            return executor._execute_match_with(compiled, state=state)
        return executor._execute_match_optional(
            compiled, state=state, bounded_optional=_bounded_optional_path(compiled)
        )


def _bounded_optional_path(query: core.CompiledMatchOptionalQuery) -> core.PathPattern | None:
    """Recognize the validated scalar projection that can window the optional inputs."""
    if not query.distinct or query.limit is None or not query.order_by:
        return None
    if len(query.optional_patterns) != 1:
        return None
    pattern = query.optional_patterns[0]
    if not isinstance(pattern, core.PathPattern) or len(pattern.steps) != 1:
        return None
    (step,) = pattern.steps
    leading = query.order_by[0]
    if (
        leading.variable != pattern.start.variable
        or leading.metadata_only
        or core._decode_function_field(leading.field) is not None
        or pattern.start.labels
        or pattern.start.properties
        or step.direction != "outgoing"
        or step.exclude_self_loops
        or step.variable in {pattern.start.variable, step.node.variable}
        or not core._can_apply_projected_distinct_window(query.return_items, query.order_by)
    ):
        return None
    return pattern


def _compatible_property_types(
    query: ReadQuery, schema_for_label: Callable[[str], pa.Schema]
) -> bool:
    """Keep row evaluation for encodings whose property or equality semantics differ."""
    labels: dict[str, tuple[str, ...]] = {}
    fields: set[tuple[tuple[str, ...], str]] = set()

    def collect(expression: Expression) -> None:
        if expression.kind == "property":
            (owner,) = expression.arguments
            fields.add((labels.get(owner.value, ()), expression.value))
        for child in expression.arguments:
            collect(child)

    for stage in query.branches[0].stages:
        if isinstance(stage, MatchStage):
            (pattern,) = stage.patterns
            nodes = (
                (pattern.start, *(hop.node for hop in pattern.steps))
                if isinstance(pattern, core.PathPattern)
                else (pattern,)
            )
            for node in nodes:
                names = labels.setdefault(node.variable, node.labels)
                fields.update((names, name) for name in node.properties)
            if stage.predicate is not None:
                collect(stage.predicate)
        elif isinstance(stage, ProjectionStage):
            for _, expression in stage.items:
                collect(expression)
            for expression, _ in stage.ordering:
                collect(expression)
            labels = {
                alias: labels[expression.value]
                for alias, expression in stage.items
                if expression.kind == "variable" and expression.value in labels
            }

    for names, field_name in sorted(fields):
        if len(names) != 1:
            return False
        schema = schema_for_label(names[0])
        if schema.names.count(field_name) != 1:
            return False
        field = schema.field(field_name)
        if (field.metadata or {}).get(b"grapharrow.encoding") != b"native" or not (
            pa.types.is_integer(field.type)
            or pa.types.is_string(field.type)
            or pa.types.is_boolean(field.type)
        ):
            return False
    return True


def _tabular_query_type(query: ReadQuery) -> type[_TabularQuery] | None:
    if len(query.branches) != 1 or query.branches[0].initial_scope:
        return None
    stages = query.branches[0].stages
    if len(stages) not in {2, 3}:
        return None
    match, *middle, result = stages
    if (
        not isinstance(match, MatchStage)
        or match.optional
        or not isinstance(result, ProjectionStage)
        or not _projection_window(result)
    ):
        return None
    pattern = _simple_pattern(match)
    if pattern is None:
        return None
    if not middle:
        if (
            isinstance(pattern, core.PathPattern)
            and all(
                step.variable is None and step.direction == "outgoing" for step in pattern.steps
            )
            and _ordered_distinct(result)
            and _match_predicate(match.predicate, match.bindings)
        ):
            return core.CompiledMatchQuery
        return None
    stage = middle[0]
    if not _simple_predicate(match.predicate):
        return None
    if isinstance(stage, MatchStage):
        optional = _simple_pattern(stage)
        if (
            isinstance(pattern, core.NodePattern)
            and isinstance(optional, core.PathPattern)
            and optional.start.variable == pattern.variable
            and len(optional.steps) == 1
            and not optional.steps[0].variable_length
            and stage.optional
            and stage.predicate is None
            and _ordered_distinct(result, allow_relationship_type=True)
        ):
            return core.CompiledMatchOptionalQuery
    elif isinstance(stage, ProjectionStage) and _with_aggregate(stage, result):
        if isinstance(pattern, core.NodePattern) or all(
            not hop.variable_length and hop.rel_type is not None and hop.variable is None
            for hop in pattern.steps
        ):
            return core.CompiledMatchWithQuery
    return None


def _simple_pattern(stage: MatchStage) -> core.CompiledPattern | None:
    if stage.paths or len(stage.patterns) != 1:
        return None
    pattern = stage.patterns[0]
    if isinstance(pattern, core.PathPattern):
        if pattern.capture_relationships or len(pattern.steps) > 2:
            return None
        if any(step.properties or step.min_hops < 1 for step in pattern.steps):
            return None
        nodes = (pattern.start, *(step.node for step in pattern.steps))
    else:
        nodes = (pattern,)
    if len({node.variable for node in nodes}) != len(nodes):
        return None
    if any(
        type(value) not in {bool, int, float, str}
        for node in nodes
        for value in node.properties.values()
    ):
        return None
    return pattern


def _scalar(expression: Expression) -> bool:
    return expression.kind == "variable" or (
        expression.kind == "property" and expression.arguments[0].kind == "variable"
    )


def _simple_predicate(predicate: Expression | None) -> bool:
    if predicate is None:
        return True
    if predicate.kind == "and":
        return all(_simple_predicate(part) for part in predicate.arguments)
    if predicate.kind != "compare" or predicate.value != ("=",):
        return False
    left, right = predicate.arguments
    return (
        left.kind == "property"
        and _scalar(left)
        and right.kind == "literal"
        and type(right.value) in {bool, int, float, str}
    )


def _match_predicate(predicate: Expression | None, bindings: dict[str, str]) -> bool:
    if _simple_predicate(predicate):
        return True
    assert predicate is not None
    if predicate.kind == "and":
        return all(_match_predicate(part, bindings) for part in predicate.arguments)
    if predicate.kind != "not" or predicate.arguments[0].kind != "exists":
        return False
    exists = predicate.arguments[0].value
    if len(exists.branches) != 1 or len(exists.branches[0].stages) != 1:
        return False
    match = exists.branches[0].stages[0]
    if not isinstance(match, MatchStage) or match.optional or match.predicate is not None:
        return False
    pattern = _simple_pattern(match)
    if not isinstance(pattern, core.PathPattern) or len(pattern.steps) != 1:
        return False
    step = pattern.steps[0]
    return (
        step.variable is None
        and not step.variable_length
        and step.rel_type is not None
        and step.direction == "outgoing"
        and all(
            bindings.get(node.variable) == "node" and not node.properties and not node.labels
            for node in (pattern.start, step.node)
        )
    )


def _projection_window(stage: ProjectionStage) -> bool:
    return (
        not stage.globals
        and stage.predicate is None
        and all(
            bound is None
            or (bound.kind == "literal" and type(bound.value) is int and bound.value >= 0)
            for bound in (stage.skip, stage.limit)
        )
    )


def _ordered_distinct(stage: ProjectionStage, *, allow_relationship_type: bool = False) -> bool:
    aliases = dict(stage.items)
    return (
        stage.distinct
        and bool(stage.ordering)
        and all(
            expression.kind == "property"
            and _scalar(expression)
            or (
                allow_relationship_type
                and expression.kind == "function"
                and expression.value == "type"
                and expression.arguments[0].kind == "variable"
            )
            for expression in aliases.values()
        )
        and all(
            not descending and expression.kind == "variable" and expression.value in aliases
            for expression, descending in stage.ordering
        )
    )


def _with_aggregate(stage: ProjectionStage, result: ProjectionStage) -> bool:
    if (
        not _projection_window(stage)
        or stage.distinct
        or stage.ordering
        or stage.skip is not None
        or stage.limit is not None
        or result.distinct
    ):
        return False
    counts = set()
    collections = set()
    groups = set()
    for alias, expression in stage.items:
        if (
            expression.kind == "aggregate"
            and expression.value == ("count", False)
            and not expression.arguments
        ):
            counts.add(alias)
        elif (
            expression.kind == "aggregate"
            and expression.value == ("collect", False)
            and expression.arguments[0].kind == "property"
            and _scalar(expression.arguments[0])
        ):
            collections.add(alias)
        elif _scalar(expression):
            groups.add(alias)
        else:
            return False
    if not groups or not (counts or collections):
        return False
    if any(
        not _scalar(expression)
        and not (
            expression.kind == "function"
            and expression.value == "size"
            and expression.arguments[0].kind == "variable"
            and expression.arguments[0].value in collections
        )
        for _, expression in result.items
    ):
        return False
    aliases = dict(result.items)
    return all(
        _scalar(expression)
        and (
            not descending
            or (
                expression.kind == "variable"
                and aliases.get(expression.value, expression).kind == "variable"
                and aliases.get(expression.value, expression).value in counts
            )
        )
        for expression, descending in result.ordering
    )
