"""Narrow Parquet scans and Arrow projections for composable node reads.

Eligibility covers labeled node scans with projections and selective fixed-hop reads.
Physical encoding metadata is checked before offering any reader predicates.
Unsupported types or kernels fall back on the same captured snapshot.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.adapters.tabular import sort_window_indices
from grapharrow.domain.scan import ScanPredicate
from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.cypher_expression import Expression, freeze, has_aggregate, sort_key
from grapharrow.use_cases.cypher_pipeline import (
    MatchStage,
    ProjectionStage,
    ReadBranch,
    ReadQuery,
    ReadRuntime,
    Stage,
)
from grapharrow.use_cases.cypher_plan import AggregateCountPlan
from grapharrow.use_cases.cypher_window import (
    limit_optimizations_enabled,
    safe_to_defer,
    variables,
    window_value,
)
from grapharrow.use_cases.graph import GraphStateUseCase, GraphTransactionUseCase, QueryResult


class UnsupportedColumnar(Exception):
    """An internal eligibility signal, never a user-visible query error."""


@dataclass(frozen=True)
class EntityColumns:
    properties: dict[str, str]


@dataclass
class Batch:
    table: pa.Table
    scope: dict[str, str | EntityColumns]


@dataclass(frozen=True)
class ScanPlan:
    match: MatchStage
    pattern: core.NodePattern
    fields: tuple[str, ...]
    projections: tuple[ProjectionStage, ...]
    residual: tuple[ProjectionStage, ...]


def dependencies(expression: Expression, entities: set[str]) -> set[str]:
    kind, value, args = expression.kind, expression.value, expression.arguments
    if kind == "property" and args[0].kind == "variable" and args[0].value in entities:
        return {value}
    if kind == "literal":
        if value is not None and type(value) not in {bool, int, float, str}:
            raise UnsupportedColumnar
        return set()
    if kind == "variable":
        if value in entities:
            raise UnsupportedColumnar
        return set()
    if kind == "binary" and value not in {"+", "-", "*"}:
        raise UnsupportedColumnar
    if kind == "function" and value not in {
        "coalesce",
        "abs",
        "ceil",
        "size",
        "sqrt",
        "tolower",
        "toupper",
    }:
        raise UnsupportedColumnar
    if kind not in {
        "binary",
        "unary",
        "function",
        "case",
        "compare",
        "is_null",
        "not",
        "and",
        "or",
        "xor",
        "string",
    }:
        raise UnsupportedColumnar
    fields: set[str] = set()
    for child in args:
        fields.update(dependencies(child, entities))
    return fields


def plan_branch(branch: ReadBranch) -> ScanPlan:
    if branch.initial_scope or not branch.stages or not isinstance(branch.stages[0], MatchStage):
        raise UnsupportedColumnar
    match = branch.stages[0]
    if match.optional or match.paths or len(match.patterns) != 1:
        raise UnsupportedColumnar
    pattern = match.patterns[0]
    if not isinstance(pattern, core.NodePattern) or len(pattern.labels) != 1:
        raise UnsupportedColumnar
    fields = set(pattern.properties)
    for value in pattern.properties.values():
        dependencies(Expression("literal", value), set())
    entities = {pattern.variable}
    if match.predicate is not None:
        fields.update(dependencies(match.predicate, entities))
    projections = []
    residual: list[ProjectionStage] = []
    for stage in branch.stages[1:]:
        if not isinstance(stage, ProjectionStage) or stage.globals:
            raise UnsupportedColumnar
        if residual:
            residual.append(stage)
            continue
        try:
            if any(has_aggregate(e) for _, e in stage.items):
                raise UnsupportedColumnar
            if stage.distinct and (
                len(stage.items) != 1
                or not stage.ordering
                or stage.predicate is not None
                or any(
                    expression != Expression("variable", stage.items[0][0])
                    for expression, _ in stage.ordering
                )
            ):
                raise UnsupportedColumnar
            stage_fields: set[str] = set()
            projected_entities = set()
            for name, expression in stage.items:
                if expression.kind == "variable" and expression.value in entities:
                    projected_entities.add(name)
                else:
                    stage_fields.update(dependencies(expression, entities))
            for expression, _ in stage.ordering:
                stage_fields.update(dependencies(expression, entities | projected_entities))
            if stage.predicate is not None:
                stage_fields.update(dependencies(stage.predicate, entities | projected_entities))
            if stage.distinct and projected_entities:
                raise UnsupportedColumnar
        except UnsupportedColumnar:
            if entities:
                raise
            residual.append(stage)
            continue
        fields.update(stage_fields)
        entities = projected_entities
        projections.append(stage)
    if entities or not projections:
        raise UnsupportedColumnar
    return ScanPlan(match, pattern, tuple(sorted(fields)), tuple(projections), tuple(residual))


def _plan_selective_expansion(query: ReadQuery) -> core.CompiledMatchQuery | None:
    """Lower a pass-through WITH to the existing Arrow scan and expand operators."""
    if len(query.branches) != 1:
        return None
    branch = query.branches[0]
    if branch.initial_scope or len(branch.stages) != 4:
        return None
    start, carried, expansion, result = branch.stages
    if not isinstance(start, MatchStage) or not isinstance(expansion, MatchStage):
        return None
    if any(
        stage.optional or stage.paths or len(stage.patterns) != 1 for stage in (start, expansion)
    ):
        return None
    if expansion.predicate is not None:
        return None
    for stage in (carried, result):
        if not isinstance(stage, ProjectionStage) or (
            stage.globals
            or stage.distinct
            or stage.predicate
            or stage.ordering
            or stage.skip is not None
            or stage.limit is not None
        ):
            return None
    assert isinstance(carried, ProjectionStage) and isinstance(result, ProjectionStage)
    anchor, path = start.patterns[0], expansion.patterns[0]
    if not isinstance(anchor, core.NodePattern) or len(anchor.labels) != 1:
        return None
    if not isinstance(path, core.PathPattern) or not 1 <= len(path.steps) <= 2:
        return None
    if carried.items != ((path.start.variable, Expression("variable", anchor.variable)),):
        return None
    if path.start.labels or path.start.properties or path.capture_relationships:
        return None
    if any(
        step.variable is not None
        or step.rel_type is None
        or step.variable_length
        or step.direction == "undirected"
        or step.properties
        or len(step.node.labels) != 1
        or step.node.properties
        for step in path.steps
    ):
        return None

    equalities = anchor.properties
    if start.predicate is not None:
        predicate = start.predicate
        if equalities or predicate.kind != "compare" or predicate.value != ("=",):
            return None
        left, right = predicate.arguments
        if (
            left.kind != "property"
            or left.arguments != (Expression("variable", anchor.variable),)
            or right.kind != "literal"
        ):
            return None
        equalities = {left.value: right.value}
    if len(equalities) != 1 or any(
        type(value) not in {bool, int, str} for value in equalities.values()
    ):
        return None

    variables = {path.start.variable, *(step.node.variable for step in path.steps)}
    if len(variables) != len(path.steps) + 1:
        return None
    returns = []
    for name, expression in result.items:
        if expression.kind != "property":
            return None
        owner = expression.arguments[0]
        if owner.kind != "variable" or owner.value not in variables:
            return None
        returns.append(core.ReturnItem(name, owner.value, expression.value))
    fields = (*equalities, *(item.field for item in returns))
    if any(
        field in {None, "id", "keys", "labels", "node_id"} or field.startswith("__")
        for field in fields
    ):
        return None
    path = replace(path, start=replace(anchor, variable=path.start.variable, properties=equalities))
    return core.CompiledMatchQuery(
        patterns=(path,),
        where_predicate=None,
        return_items=tuple(returns),
        distinct=False,
        order_by=None,
        skip=None,
        limit=None,
    )


def _plan_distinct_count(query: ReadQuery) -> tuple[core.CompiledMatchQuery, str] | None:
    """Lower a fixed-hop MATCH, property WITH DISTINCT, and RETURN count(*)."""
    if len(query.branches) != 1:
        return None
    branch = query.branches[0]
    if branch.initial_scope or len(branch.stages) != 3:
        return None
    match, distinct, count = branch.stages
    if (
        not isinstance(match, MatchStage)
        or match.optional
        or match.paths
        or match.predicate is not None
        or len(match.patterns) != 1
        or not isinstance(distinct, ProjectionStage)
        or not distinct.distinct
        or not _plain_projection(distinct)
    ):
        return None
    name = _count_alias(count)
    if name is None:
        return None
    path = match.patterns[0]
    if not isinstance(path, core.PathPattern) or len(path.steps) != 1:
        return None
    step = path.steps[0]
    if (
        path.capture_relationships
        or step.variable is not None
        or step.variable_length
        or step.direction == "undirected"
        or step.rel_type is None
        or len(step.rel_type_alternatives) > 1
        or step.properties
        or path.start.variable == step.node.variable
        or any(len(node.labels) != 1 or node.properties for node in (path.start, step.node))
    ):
        return None

    items = []
    for alias, expression in distinct.items:
        if expression.kind != "property":
            return None
        owner = expression.arguments[0]
        field = expression.value
        if (
            owner.kind != "variable"
            or owner.value not in {path.start.variable, step.node.variable}
            or field in {"id", "keys", "labels", "node_id"}
            or field.startswith("__")
        ):
            return None
        items.append(core.ReturnItem(alias, owner.value, field))
    if not items:
        return None
    return core.CompiledMatchQuery(
        patterns=(path,),
        where_predicate=None,
        return_items=tuple(items),
        distinct=False,
        order_by=None,
        skip=None,
        limit=None,
    ), name


def _plain_projection(stage: ProjectionStage) -> bool:
    return (
        not stage.globals
        and stage.predicate is None
        and not stage.ordering
        and stage.skip is None
        and stage.limit is None
    )


def _plan_traversal_with_count(query: ReadQuery) -> core.CompiledMatchQuery | None:
    """Recognize a grouped terminal count followed by scalar projections."""
    if len(query.branches) != 1:
        return None
    branch = query.branches[0]
    if branch.initial_scope or len(branch.stages) < 3:
        return None
    match, grouped, *tail = branch.stages
    if (
        not isinstance(match, MatchStage)
        or match.optional
        or match.paths
        or len(match.patterns) != 1
        or not isinstance(path := match.patterns[0], core.PathPattern)
        or len(path.steps) != 2
        or not isinstance(grouped, ProjectionStage)
        or grouped.distinct
        or not _plain_projection(replace(grouped, predicate=None))
        or any(not isinstance(stage, ProjectionStage) for stage in tail)
    ):
        return None
    predicate = grouped.predicate
    if predicate is not None and (
        not safe_to_defer(predicate) or not variables(predicate).issubset(dict(grouped.items))
    ):
        return None
    terminal = path.steps[-1].node.variable
    returns = []
    for name, expression in grouped.items:
        count = expression.kind == "aggregate"
        if count:
            if expression.value != ("count", False):
                return None
            if not expression.arguments:
                returns.append(core.ReturnItem(name, "", None, aggregate="count", count_all=True))
                continue
            expression = expression.arguments[0]
        if (
            expression.kind != "property"
            or expression.arguments != (Expression("variable", terminal),)
            or expression.value in {"id", "keys", "labels", "node_id"}
            or expression.value.startswith("__")
        ):
            return None
        returns.append(
            core.ReturnItem(name, terminal, expression.value, aggregate="count" if count else None)
        )
    if not any(item.aggregate is not None for item in returns) or all(
        item.aggregate is not None for item in returns
    ):
        return None
    where = (
        _lower_traversal_node_filter(
            match.predicate, {path.start.variable, *(step.node.variable for step in path.steps)}
        )
        if match.predicate is not None
        else None
    )
    return core.CompiledMatchQuery(
        patterns=(path,),
        where_predicate=where,
        return_items=tuple(returns),
        distinct=False,
        order_by=None,
        skip=None,
        limit=None,
    )


def _lower_traversal_node_filter(
    expression: Expression, node_variables: set[str]
) -> core.WherePredicate:
    """Translate the same direct node comparisons supported by the weighted plan."""
    if expression.kind == "and":
        return core.AndPredicate(
            tuple(
                _lower_traversal_node_filter(child, node_variables)
                for child in expression.arguments
            )
        )
    bindings = variables(expression)
    if len(bindings) != 1 or not bindings.issubset(node_variables):
        raise UnsupportedColumnar
    (variable,) = bindings
    predicates = scan_predicates(expression, variable)
    if len(predicates) != 1:
        raise UnsupportedColumnar
    (predicate,) = predicates
    if predicate.operator in {"is_null", "is_not_null"}:
        return core.NullPredicate(variable, predicate.column, predicate.operator == "is_null")
    return core.Comparison(variable, predicate.column, predicate.operator, predicate.value)


def _count_alias(stage: Stage) -> str | None:
    if (
        isinstance(stage, ProjectionStage)
        and not stage.distinct
        and _plain_projection(stage)
        and len(stage.items) == 1
        and stage.items[0][1] == Expression("aggregate", ("count", False))
    ):
        return stage.items[0][0]
    return None


def _plan_optional_count(query: ReadQuery) -> core.CompiledMatchOptionalQuery | None:
    """Lower a pass-through WITH and fixed-hop optional grouped counts to Arrow."""
    if len(query.branches) != 1:
        return None
    branch = query.branches[0]
    if branch.initial_scope or len(branch.stages) != 4:
        return None
    start, carried, optional, result = branch.stages
    if (
        not isinstance(start, MatchStage)
        or start.optional
        or start.paths
        or start.predicate is not None
        or len(start.patterns) != 1
        or not isinstance(carried, ProjectionStage)
        or carried.distinct
        or not _plain_projection(carried)
        or not isinstance(optional, MatchStage)
        or not optional.optional
        or optional.paths
        or len(optional.patterns) != 1
        or not isinstance(result, ProjectionStage)
        or result.distinct
        or result.globals
        or result.predicate is not None
        or result.skip is not None
        or result.limit is not None
    ):
        return None
    anchor, path = start.patterns[0], optional.patterns[0]
    if (
        not isinstance(anchor, core.NodePattern)
        or len(anchor.labels) != 1
        or anchor.properties
        or not isinstance(path, core.PathPattern)
        or len(path.steps) != 1
        or path.start.variable != anchor.variable
        or path.start.labels
        or path.start.properties
        or path.capture_relationships
    ):
        return None
    step = path.steps[0]
    if (
        step.variable is not None
        or step.variable_length
        or step.direction == "undirected"
        or step.rel_type is None
        or len(step.rel_type_alternatives) > 1
        or step.properties
        or step.node.variable == anchor.variable
        or len(step.node.labels) != 1
        or step.node.properties
        or any(alias == step.node.variable for alias, _ in carried.items)
    ):
        return None
    binding = Expression("variable", anchor.variable)
    if (anchor.variable, binding) not in carried.items or any(
        expression != binding
        and (expression.kind != "property" or expression.arguments != (binding,))
        for _, expression in carried.items
    ):
        return None
    output = _optional_count_projection(result, carried, {anchor.variable, step.node.variable})
    if output is None:
        return None
    returns, ordering = output
    where = None
    predicate = optional.predicate
    if predicate is not None:
        if predicate.kind != "compare" or predicate.value != ("=",):
            return None
        left, right = predicate.arguments
        if (
            left.kind != "property"
            or left.arguments != (Expression("variable", step.node.variable),)
            or right.kind != "literal"
            or type(right.value) is not bool
            or left.value in {"id", "keys", "labels", "node_id"}
            or left.value.startswith("__")
        ):
            return None
        where = core.Comparison(step.node.variable, left.value, "=", right.value)
    return core.CompiledMatchOptionalQuery(
        match_patterns=(anchor,),
        match_where_predicate=None,
        optional_patterns=(path,),
        optional_where_predicate=where,
        return_items=returns,
        distinct=False,
        order_by=ordering or None,
        skip=None,
        limit=None,
    )


def _optional_count_projection(
    result: ProjectionStage, carried: ProjectionStage, variables: set[str]
) -> tuple[tuple[core.ReturnItem, ...], tuple[core.OrderByItem, ...]] | None:
    """Resolve scalar aliases and count inputs against the two node bindings."""
    aliases = dict(carried.items)
    returns = []
    for name, expression in result.items:
        count = expression.kind == "aggregate"
        if count:
            if expression.value != ("count", False):
                return None
            if not expression.arguments:
                returns.append(core.ReturnItem(name, "", None, aggregate="count", count_all=True))
                continue
            expression = expression.arguments[0]
        if expression.kind == "variable":
            expression = aliases.get(expression.value, expression)
        if expression.kind != "property":
            return None
        owner = expression.arguments[0]
        field = expression.value
        if (
            owner.kind != "variable"
            or owner.value not in variables
            or field in {"id", "keys", "labels", "node_id"}
            or field.startswith("__")
        ):
            return None
        returns.append(
            core.ReturnItem(name, owner.value, field, aggregate="count" if count else None)
        )

    if not any(item.aggregate for item in returns):
        return None
    names = {item.expression for item in returns}
    ordering = []
    for expression, descending in result.ordering:
        if expression.kind != "variable" or expression.value not in names:
            return None
        ordering.append(core.OrderByItem(expression.value, "value", descending))
    return tuple(returns), tuple(ordering)


def _category(dtype: pa.DataType) -> str:
    if pa.types.is_null(dtype):
        return "null"
    if pa.types.is_boolean(dtype):
        return "bool"
    if pa.types.is_integer(dtype):
        return "int"
    if pa.types.is_floating(dtype):
        return "float"
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "str"
    raise UnsupportedColumnar


# The separators match the canonical property codec, so equal eligible
# lists have identical keys without decoding nested values in Python.
_JSON_LIST_KEYS = tuple(
    r"^" + re.escape(core._JOIN_JSON_PREFIX) + rf"\[(?:{item}(?:, {item})*)?\]$"
    for scalar in (r"0|-?[1-9][0-9]*", r"true|false", r'"[\x20-\x21\x23-\x5b\x5d-\x7e]*"')
    for item in (rf"(?:null|{scalar})",)
)


def _check_list_keys(values: pa.ChunkedArray) -> None:
    """Hash canonical lists as stored strings when their equality is unambiguous."""
    if not (pa.types.is_string(values.type) or pa.types.is_large_string(values.type)):
        raise UnsupportedColumnar
    if any(
        pc.all(pc.fill_null(pc.match_substring_regex(values, pattern), True)).as_py()
        for pattern in _JSON_LIST_KEYS
    ):
        return
    raise UnsupportedColumnar


def _compatible(values: list[Any]) -> str:
    kinds = {_category(value.type) for value in values} - {"null"}
    if len(kinds) > 1:
        raise UnsupportedColumnar
    return next(iter(kinds), "null")


def evaluate(expression: Expression, batch: Batch) -> Any:
    kind, value, args = expression.kind, expression.value, expression.arguments

    def ev(child: Expression) -> Any:
        return evaluate(child, batch)

    if kind == "literal":
        return pa.scalar(value)
    if kind == "variable":
        binding = batch.scope[value]
        return binding if isinstance(binding, EntityColumns) else batch.table[binding]
    if kind == "property":
        entity = ev(args[0])
        if not isinstance(entity, EntityColumns):
            raise UnsupportedColumnar
        return batch.table[entity.properties[value]]
    if kind == "is_null":
        result = pc.is_null(ev(args[0]), nan_is_null=False)
        return result if value else pc.invert(result)
    if kind in {"and", "or", "xor", "not"}:
        operands = [ev(child) for child in args]
        if _compatible(operands) not in {"bool", "null"}:
            raise UnsupportedColumnar
        if kind == "not":
            return pc.invert(operands[0])
        result = operands[0]
        for right in operands[1:]:
            result = {"and": pc.and_kleene, "or": pc.or_kleene, "xor": pc.xor}[kind](result, right)
        return result
    if kind == "compare":
        operands = [ev(child) for child in args]
        result = pa.scalar(True)
        for operator, left, right in zip(value, operands[:-1], operands[1:], strict=True):
            _compatible([left, right])
            mask = {
                "=": pc.equal,
                "<>": pc.not_equal,
                "<": pc.less,
                "<=": pc.less_equal,
                ">": pc.greater,
                ">=": pc.greater_equal,
            }[operator](left, right)
            result = pc.and_kleene(result, mask)
        return result
    if kind in {"binary", "unary"}:
        operands = [ev(child) for child in args]
        category = _compatible(operands)
        if category not in {"null", "int", "float"}:
            raise UnsupportedColumnar
        if kind == "unary":
            return operands[0] if value == "+" else pc.negate_checked(operands[0])
        return {"+": pc.add_checked, "-": pc.subtract_checked, "*": pc.multiply_checked}[value](
            *operands
        )
    if kind == "function":
        operands = [ev(child) for child in args]
        category = _compatible(operands)
        if value == "coalesce":
            return pc.coalesce(*operands)
        operand = operands[0]
        if value == "abs" and category in {"null", "int", "float"}:
            return pc.abs_checked(operand)
        if value in {"ceil", "sqrt"} and category in {"null", "int", "float"}:
            return pc.ceil(operand) if value == "ceil" else pc.sqrt(operand)
        if value == "size" and category in {"null", "str"}:
            return pc.utf8_length(operand)
        if value in {"tolower", "toupper"} and category in {"null", "str"}:
            if pc.any(pc.match_substring_regex(operand, pattern=r"[^\x00-\x7f]")).as_py():
                raise UnsupportedColumnar
            return pc.utf8_lower(operand) if value == "tolower" else pc.utf8_upper(operand)
        raise UnsupportedColumnar
    if kind == "case":
        subject = ev(args[0]) if value else None
        choices = args[1:-1] if value else args[:-1]
        conditions, results = [], []
        for when, then in zip(choices[::2], choices[1::2], strict=True):
            condition = ev(when)
            if value:
                _compatible([subject, condition])
                condition = pc.equal(subject, condition)
            elif _category(condition.type) not in {"bool", "null"}:
                raise UnsupportedColumnar
            conditions.append(pc.fill_null(condition, False))
            results.append(ev(then))
        otherwise = ev(args[-1])
        _compatible([*results, otherwise])
        for condition, result in reversed(list(zip(conditions, results, strict=True))):
            otherwise = pc.if_else(condition, result, otherwise)
        return otherwise
    if kind == "string":
        operand, pattern = ev(args[0]), ev(args[1])
        if _category(operand.type) != "str" or _category(pattern.type) != "str":
            return pa.scalar(None, type=pa.bool_())
        if not isinstance(pattern, pa.Scalar):
            raise UnsupportedColumnar
        if not pattern.is_valid:
            return pa.scalar(None, type=pa.bool_())
        return {"starts": pc.starts_with, "ends": pc.ends_with, "contains": pc.match_substring}[
            value
        ](operand, pattern=pattern.as_py())
    raise UnsupportedColumnar


def scan_predicates(expression: Expression | None, variable: str) -> tuple[ScanPredicate, ...]:
    """Offer exact conjuncts only; the full Arrow predicate remains authoritative."""
    if expression is None:
        return ()
    if expression.kind == "and":
        return tuple(p for child in expression.arguments for p in scan_predicates(child, variable))
    args = expression.arguments
    if expression.kind == "is_null":
        prop = args[0]
        if prop.kind == "property" and prop.arguments[0] == Expression("variable", variable):
            return (ScanPredicate(prop.value, "is_null" if expression.value else "is_not_null"),)
    if expression.kind == "compare" and len(expression.value) == 1:
        prop, literal = args
        operator = expression.value[0]
        if prop.kind == "literal":
            prop, literal = literal, prop
            operator = {"<": ">", "<=": ">=", ">": "<", ">=": "<=", "=": "=", "<>": "<>"}[operator]
        if (
            prop.kind == "property"
            and prop.arguments[0] == Expression("variable", variable)
            and literal.kind == "literal"
        ):
            return (ScanPredicate(prop.value, {"<>": "!="}.get(operator, operator), literal.value),)
    return ()


class ColumnarReadRuntime:
    def __init__(self, runtime: ReadRuntime) -> None:
        self.runtime = runtime
        self.counter = 0

    def execute(self, query: ReadQuery) -> QueryResult | None:
        graph = self.runtime.executor._graph_service
        try:
            planner_enabled = core._cypher_planner_enabled()
            if planner_enabled:
                traversal_count = _plan_traversal_with_count(query)
                if traversal_count is not None:
                    return self._execute_traversal_with_count(graph, traversal_count, query)
            if not isinstance(graph, GraphStateUseCase):
                return None
            if planner_enabled:
                expansion = _plan_selective_expansion(query)
                if expansion is not None:
                    return self._execute_expansion(graph, expansion)
                distinct_count = _plan_distinct_count(query)
                if distinct_count is not None:
                    return self._execute_distinct_count(graph, *distinct_count)
                optional_count = _plan_optional_count(query)
                if optional_count is not None:
                    return self._execute_optional_count(graph, optional_count)
            plans = tuple(plan_branch(branch) for branch in query.branches)
            self.runtime._snapshot = graph.capture_snapshot()
            rows: list[dict[str, Any]] = []
            for plan in plans:
                batch, windowed, late_fields = self.scan(graph, plan)
                for index, stage in enumerate(plan.projections):
                    if index == 0 and windowed:
                        stage = replace(stage, skip=None, limit=None)
                    batch = self.project(
                        stage,
                        batch,
                        late_fields=late_fields if index == 0 else (),
                        label=plan.pattern.labels[0],
                    )
                if any(isinstance(binding, EntityColumns) for binding in batch.scope.values()):
                    raise UnsupportedColumnar
                names = tuple(batch.scope)
                result = (
                    batch.table.select([batch.scope[name] for name in names])
                    .rename_columns(names)
                    .to_pylist()
                )
                for stage in plan.residual:
                    result = self.runtime.project(stage, result, {})
                rows.extend({name: row[name] for name in query.columns or ()} for row in result)
            if len(plans) > 1 and not query.union_all:
                unique: dict[Any, dict[str, Any]] = {}
                for row in rows:
                    unique.setdefault(freeze(row), row)
                rows = list(unique.values())
            return QueryResult(query.columns or (), tuple(rows))
        except (UnsupportedColumnar, pa.ArrowException, OverflowError, TypeError, ValueError):
            return None

    def _execute_traversal_with_count(
        self,
        graph: GraphStateUseCase | GraphTransactionUseCase,
        match: core.CompiledMatchQuery,
        query: ReadQuery,
    ) -> QueryResult:
        from grapharrow.use_cases.cypher_traversal_aggregate import try_group_weighted_path

        logical = core._build_match_logical_plan(match)
        if logical is None or not isinstance(plan := logical.root, AggregateCountPlan):
            raise UnsupportedColumnar
        executor = self.runtime.executor
        with graph.borrow_tabular_state() as state:
            grouped = try_group_weighted_path(
                plan,
                state,
                adjacency_loader=executor._adjacency_loader_for_state(state),
                node_property_loader=executor._node_property_loader_for_state(state),
            )
            if grouped is None:
                raise UnsupportedColumnar
            self.runtime._snapshot = state.snapshot
            aggregate_stage, *tail = query.branches[0].stages[1:]
            assert isinstance(aggregate_stage, ProjectionStage)
            aliases = tuple(
                (name, Expression("variable", name)) for name, _ in aggregate_stage.items
            )
            result = core._build_grouped_aggregate_query_result(match.return_items, grouped)
            rows = self.runtime.project(
                replace(aggregate_stage, items=aliases), list(result.rows), {}
            )
            for stage in tail:
                assert isinstance(stage, ProjectionStage)
                rows = self.runtime.project(stage, rows, {})
            columns = query.columns or ()
            return QueryResult(
                columns, tuple({name: row[name] for name in columns} for row in rows)
            )

    def _execute_distinct_count(
        self, graph: GraphStateUseCase, query: core.CompiledMatchQuery, name: str
    ) -> QueryResult:
        logical = core._build_match_logical_plan(query)
        if logical is None:
            raise UnsupportedColumnar
        path = query.patterns[0]
        assert isinstance(path, core.PathPattern)
        with graph.borrow_tabular_state() as state:
            self.runtime._snapshot = state.snapshot
            labels = {node.variable: node.labels[0] for node in (path.start, path.steps[0].node)}
            schemas = {
                label: graph.load_node_property_schema(snapshot=state.snapshot, label=label)
                for label in {labels[item.variable] for item in query.return_items}
            }
            columns: dict[str, bool] = {}
            for item in query.return_items:
                assert item.field is not None
                schema = schemas[labels[item.variable]]
                if item.field not in schema.names:
                    raise UnsupportedColumnar
                field = schema.field(item.field)
                encoding = (field.metadata or {}).get(b"grapharrow.encoding")
                if encoding != b"json" and (
                    encoding != b"native"
                    or _category(field.type) not in {"int", "bool", "str", "null"}
                ):
                    raise UnsupportedColumnar
                columns[f"{item.variable}.{item.field}"] = encoding == b"json"
            planned = self.runtime.executor._execute_match_logical_plan(logical, state=state)
            assert planned.table is not None
            if not planned.table.num_rows:
                return QueryResult((name,), ({name: 0},))
            keys = list(columns)
            rows = planned.table.select(keys)
            for column, encoded in columns.items():
                if encoded:
                    _check_list_keys(rows[column])
            size = (
                len(pc.unique(rows[keys[0]]))
                if len(keys) == 1
                else rows.group_by(keys).aggregate([]).num_rows
            )
            return QueryResult((name,), ({name: size},))

    def _execute_optional_count(
        self, graph: GraphStateUseCase, query: core.CompiledMatchOptionalQuery
    ) -> QueryResult:
        with graph.borrow_tabular_state() as state:
            self.runtime._snapshot = state.snapshot
            path = query.optional_patterns[0]
            anchor = query.match_patterns[0]
            assert isinstance(path, core.PathPattern) and isinstance(anchor, core.NodePattern)
            target = path.steps[0].node
            predicate = query.optional_where_predicate
            for node in (anchor, target):
                fields = {
                    item.field for item in query.return_items if item.variable == node.variable
                }
                predicate_field = (
                    predicate.field
                    if isinstance(predicate, core.Comparison)
                    and node.variable == predicate.variable
                    else None
                )
                if predicate_field is not None:
                    fields.add(predicate_field)
                if not fields:
                    continue
                schema = graph.load_node_property_schema(
                    snapshot=state.snapshot, label=node.labels[0]
                )
                for name in fields:
                    if name not in schema.names:
                        raise UnsupportedColumnar
                    field = schema.field(name)
                    if (field.metadata or {}).get(b"grapharrow.encoding") != b"native":
                        raise UnsupportedColumnar
                    allowed = (
                        {"bool"} if name == predicate_field else {"bool", "int", "str", "null"}
                    )
                    if _category(field.type) not in allowed:
                        raise UnsupportedColumnar
            result = self.runtime.executor._execute_match_optional(
                replace(query, order_by=None), state=state
            )
            if query.order_by is None:
                return result
            # Composable projections place nulls first when sorting descending.
            rows = list(result.rows)
            for order in reversed(query.order_by):
                rows.sort(key=lambda row: sort_key(row[order.variable]), reverse=order.descending)
            return QueryResult(result.columns, tuple(rows))

    def _execute_expansion(
        self, graph: GraphStateUseCase, query: core.CompiledMatchQuery
    ) -> QueryResult:
        logical = core._build_match_logical_plan(query)
        if logical is None:
            raise UnsupportedColumnar
        path = query.patterns[0]
        assert isinstance(path, core.PathPattern)
        snapshot = self.runtime._snapshot = graph.capture_snapshot()
        anchor_field, anchor_value = next(iter(path.start.properties.items()))
        if isinstance(anchor_value, str) and anchor_value.startswith(core._JOIN_JSON_PREFIX):
            raise UnsupportedColumnar
        schemas: dict[str, Any] = {}
        for node in (path.start, *(step.node for step in path.steps)):
            fields = {item.field for item in query.return_items if item.variable == node.variable}
            fields.update(node.properties)
            if not fields:
                continue
            label = node.labels[0]
            if label not in schemas:
                schemas[label] = graph.load_node_property_schema(snapshot=snapshot, label=label)
            schema = schemas[label]
            if "node_id" not in schema.names or schema.field("node_id").metadata:
                raise UnsupportedColumnar
            for name in fields:
                assert name is not None
                if name not in schema.names:
                    raise UnsupportedColumnar
                field = schema.field(name)
                if (field.metadata or {}).get(b"grapharrow.encoding") != b"native":
                    raise UnsupportedColumnar
                category = _category(field.type)
                if (
                    node is path.start
                    and name == anchor_field
                    and category != _category(pa.scalar(anchor_value).type)
                ):
                    raise UnsupportedColumnar
        # The fixed-width IDs and offsets in canonical tables already imply this lower bound.
        minimum_canonical_bytes = (
            sum(item.row_count for item in snapshot.nodes) * 16
            + sum(item.row_count for item in snapshot.edges) * 32
        )
        scan_adjacency = minimum_canonical_bytes > graph.snapshot_tables.max_bytes and all(
            step.rel_type is not None
            and len(step.rel_type_alternatives) <= 1
            and graph.has_complete_adjacency(
                snapshot, step.rel_type, incoming=step.direction == "incoming"
            )
            for step in path.steps
        )
        with graph.borrow_tabular_state(
            snapshot=snapshot, include_edges=not scan_adjacency
        ) as state:
            planned = self.runtime.executor._execute_match_logical_plan(
                logical, state=state, scan_adjacency=scan_adjacency
            )
            table = planned.table
            assert table is not None
            names = tuple(item.expression for item in query.return_items)
            if not table.num_rows:
                return QueryResult(names, ())
            columns = [f"{item.variable}.{item.field}" for item in query.return_items]
            if not set(columns).issubset(table.column_names):
                raise UnsupportedColumnar
            return QueryResult(
                names, tuple(table.select(columns).rename_columns(names).to_pylist())
            )

    def scan(self, graph: GraphStateUseCase, plan: ScanPlan) -> tuple[Batch, bool, tuple[str, ...]]:
        assert self.runtime._snapshot is not None
        snapshot = self.runtime._snapshot
        label, variable = plan.pattern.labels[0], plan.pattern.variable
        schema = graph.load_node_property_schema(snapshot=snapshot, label=label)
        if "node_id" not in schema.names or schema.field("node_id").metadata:
            raise UnsupportedColumnar
        for field in plan.fields:
            if field == "node_id":
                raise UnsupportedColumnar
            if field in schema.names:
                physical = schema.field(field)
                if (physical.metadata or {}).get(b"grapharrow.encoding") != b"native":
                    raise UnsupportedColumnar
                _category(physical.type)
        columns = ["node_id", *(name for name in plan.fields if name in schema.names)]
        predicate = plan.match.predicate
        for field, value in plan.pattern.properties.items():
            inline = Expression(
                "compare",
                ("=",),
                (
                    Expression("property", field, (Expression("variable", variable),)),
                    Expression("literal", value),
                ),
            )
            predicate = (
                inline if predicate is None else Expression("and", arguments=(inline, predicate))
            )

        def binding(table: pa.Table) -> Batch:
            for name in plan.fields:
                if name not in table.column_names:
                    table = table.append_column(name, pa.nulls(table.num_rows))
            return Batch(table, {variable: EntityColumns({name: name for name in plan.fields})})

        # Validate complete expressions/types before pushing any part of WHERE.
        empty = binding(
            pa.Table.from_arrays(
                [pa.array([], type=schema.field(c).type) for c in columns], names=columns
            )
        )
        empty_scan = empty
        if predicate is not None:
            evaluate(predicate, empty)
        for stage in plan.projections:
            empty = self.project(stage, empty)
        first = plan.projections[0]
        if (
            limit_optimizations_enabled()
            and not first.distinct
            and first.limit is not None
            and not first.ordering
            and all(safe_to_defer(expression) for _, expression in first.items)
            and (predicate is None or safe_to_defer(predicate))
        ):
            skip = window_value(first.skip, 0, self.runtime.evaluator)
            limit = window_value(first.limit, 0, self.runtime.evaluator)
            if limit == 0:
                return empty_scan, True, ()
            selected = []
            consumed = 0
            # Apply the complete MATCH residual before counting rows. WITH's
            # predicate remains after this window, including across batches.
            batches = graph.iter_node_property_batches(
                snapshot=snapshot,
                label=label,
                columns=columns,
                predicates=scan_predicates(predicate, variable),
                batch_size=max(1024, min(skip + limit, 65536)),
            )
            try:
                for chunk in batches:
                    batch = binding(pa.Table.from_batches([chunk]))
                    if predicate is not None:
                        batch = self.filter(batch, evaluate(predicate, batch))
                    start = max(0, skip - consumed)
                    count = min(batch.table.num_rows - start, skip + limit - max(skip, consumed))
                    if count > 0:
                        selected.append(batch.table.slice(start, count))
                    consumed += batch.table.num_rows
                    if consumed >= skip + limit:
                        break
            finally:
                batches.close()
            table = pa.concat_tables(selected) if selected else empty_scan.table
            return Batch(table, empty_scan.scope), True, ()
        late_fields: tuple[str, ...] = ()
        if (
            limit_optimizations_enabled()
            and not first.distinct
            and first.ordering
            and first.limit is not None
        ):
            bound = window_value(first.skip, 0, self.runtime.evaluator) + window_value(
                first.limit, 0, self.runtime.evaluator
            )
            if 0 < bound <= 1024:
                entities = {variable}
                needed = set().union(*(variables(expression) for expression, _ in first.ordering))
                early = set(plan.pattern.properties)
                if predicate is not None:
                    early.update(dependencies(predicate, entities))
                aliases = set()
                for name, expression in first.items:
                    if expression.kind == "variable" and expression.value in entities:
                        aliases.add(name)
                    elif name in needed or not safe_to_defer(expression):
                        early.update(dependencies(expression, entities))
                for expression, _ in first.ordering:
                    early.update(dependencies(expression, entities | aliases))
                late_fields = tuple(
                    field for field in plan.fields if field not in early and field in schema.names
                )
        table = graph.load_node_property_table(
            snapshot=snapshot,
            label=label,
            columns=[column for column in columns if column not in late_fields],
            predicates=scan_predicates(predicate, variable),
        )
        batch = binding(table)
        for name in plan.fields:
            if (
                pa.types.is_floating(batch.table[name].type)
                and pc.any(pc.is_nan(batch.table[name])).as_py()
            ):
                raise UnsupportedColumnar
        return (
            (self.filter(batch, evaluate(predicate, batch)) if predicate is not None else batch),
            False,
            late_fields,
        )

    def filter(self, batch: Batch, mask: Any) -> Batch:
        if _category(mask.type) not in {"bool", "null"}:
            raise UnsupportedColumnar
        if isinstance(mask, pa.Scalar):
            return batch if mask.as_py() is True else Batch(batch.table.slice(0, 0), batch.scope)
        return Batch(batch.table.filter(mask), batch.scope)

    def project(
        self,
        stage: ProjectionStage,
        batch: Batch,
        *,
        late_fields: tuple[str, ...] = (),
        label: str | None = None,
    ) -> Batch:
        table = batch.table
        output: dict[str, str | EntityColumns] = {}
        deferred = []
        enabled = limit_optimizations_enabled()
        needed = set().union(*(variables(expression) for expression, _ in stage.ordering))

        def append(name: str, result: Any) -> None:
            nonlocal table
            if isinstance(result, EntityColumns):
                output[name] = result
            else:
                self.counter += 1
                column = f"__projection_{self.counter}"
                table = table.append_column(
                    column,
                    pa.repeat(result, table.num_rows) if isinstance(result, pa.Scalar) else result,
                )
                output[name] = column

        for name, expression in stage.items:
            if (
                enabled
                and not stage.distinct
                and stage.limit is not None
                and name not in needed
                and safe_to_defer(expression)
            ):
                deferred.append((name, expression))
            else:
                append(name, evaluate(expression, batch))

        if stage.distinct:
            column = next(iter(output.values()))
            assert isinstance(column, str)
            values = table[column]
            if pa.types.is_floating(values.type) and pc.any(pc.equal(values, 0)).as_py():
                # The row executor preserves the first representation of signed zero.
                raise UnsupportedColumnar
            table = pa.table({column: pc.unique(values)})

        skip = window_value(stage.skip, 0, self.runtime.evaluator)
        limit = window_value(stage.limit, table.num_rows, self.runtime.evaluator)
        working = Batch(table, batch.scope | output)
        key_columns = {}
        keys = []
        for index, (expression, descending) in enumerate(stage.ordering):
            values = evaluate(expression, working)
            if isinstance(values, pa.Scalar):
                continue
            _category(values.type)
            column = f"order_{index}"
            key_columns[column] = values
            keys.append(
                (
                    column,
                    "descending" if descending else "ascending",
                    "at_start" if descending else "at_end",
                )
            )
        if keys:
            indices = sort_window_indices(
                pa.table(key_columns),
                keys,
                skip=skip,
                limit=limit if stage.limit is not None else None,
                top_k=enabled,
            )
            table = table.take(indices)
        else:
            table = table.slice(skip, limit)
        if late_fields and table.num_rows:
            graph = self.runtime.executor._graph_service
            assert isinstance(graph, GraphStateUseCase) and self.runtime._snapshot is not None
            assert label is not None
            batches = graph.iter_node_property_batches(
                snapshot=self.runtime._snapshot,
                label=label,
                columns=["node_id", *late_fields],
                predicates=(ScanPredicate("node_id", "in", tuple(table["node_id"].to_pylist())),),
                batch_size=1024,
            )
            parts = []
            count = 0
            try:
                for chunk in batches:
                    part = pa.Table.from_batches([chunk])
                    part = part.filter(pc.is_in(part["node_id"], value_set=table["node_id"]))
                    if part.num_rows:
                        parts.append(part)
                        count += part.num_rows
                    if count == table.num_rows:
                        break
            finally:
                batches.close()
            if count != table.num_rows:
                raise UnsupportedColumnar
            fetched = pa.concat_tables(parts)
            positions = pc.index_in(table["node_id"], value_set=fetched["node_id"])
            if positions.null_count:
                raise UnsupportedColumnar
            for field in late_fields:
                table = table.set_column(
                    table.schema.get_field_index(field), field, pc.take(fetched[field], positions)
                )
        # Projection expressions always bind against the incoming scope, not
        # aliases declared by another item in the same projection.
        incoming = Batch(table, batch.scope)
        for name, expression in deferred:
            append(name, evaluate(expression, incoming))
        output = {name: output[name] for name, _ in stage.items}
        working = Batch(table, batch.scope | output)
        if stage.predicate is not None:
            working = self.filter(working, evaluate(stage.predicate, working))
        keep: set[str] = set()
        for binding in output.values():
            keep.update(
                binding.properties.values() if isinstance(binding, EntityColumns) else [binding]
            )
        return Batch(working.table.select(sorted(keep)), output)
