"""Probe ranked terminal nodes before expanding a small Cypher result window."""

from __future__ import annotations

from typing import cast

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.adapters.adjacency import AdjacencyRanges
from grapharrow.adapters.tabular import _encode_nested_join_columns
from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.cypher_plan import (
    ExpandPlan,
    LogicalPlan,
    NodeScanPlan,
    ProjectPlan,
    SlicePlan,
    SortPlan,
)
from grapharrow.use_cases.cypher_traversal_projection import (
    _MAX_RANKED_WINDOW,
    TerminalProjection,
    typed_endpoint_ranges,
)
from grapharrow.use_cases.graph import GraphTabularState

_MIN_INDEXED_EDGES = 16_384
_PROBE_TERMINALS = 16
_MAX_PROBED_TERMINALS = 256
_MAX_PROBED_ROWS = 65_536


def try_ranked_traversal(
    executor: core.CypherQueryUseCase,
    plan: LogicalPlan,
    state: GraphTabularState,
    projection: TerminalProjection,
    node_loader: core.PropertyTableLoader | None,
) -> pa.Table | None:
    """Expand directed, typed two-hop paths from complete terminal score groups."""
    if (
        state.edge_table.num_rows < _MIN_INDEXED_EDGES
        or not isinstance(plan, SlicePlan)
        or plan.limit is None
        or not isinstance(sort := plan.input, SortPlan)
        or not isinstance(project := sort.input, ProjectPlan)
        or not isinstance(second := project.input, ExpandPlan)
        or not isinstance(first := second.input, ExpandPlan)
        or not isinstance(start := first.input, NodeScanPlan)
    ):
        return None
    order = cast(tuple[core.OrderByItem, ...], sort.order_by)
    bound = (plan.skip or 0) + plan.limit
    primary = order[0]
    if (
        bound > _MAX_RANKED_WINDOW
        or primary.variable != second.end_variable
        or primary.field in {core._NODE_ID_FIELD, core._ENTITY_ID_FIELD}
        or any(item.field not in {core._NODE_ID_FIELD, core._ENTITY_ID_FIELD} for item in order[1:])
        or start.properties
        or first.end_properties
        or any(
            not hop.rel_type
            or len(hop.rel_type_alternatives) > 1
            or hop.edge_requested_fields != set()
            for hop in (first, second)
        )
    ):
        return None

    def binding(variable: str, labels: tuple[str, ...], fields: set[str] | None) -> pa.Table:
        pattern = core.NodePattern(variable, labels, {})
        prefix = projection.prefixes.get(variable)
        if prefix is not None:
            fields = prefix.prepare(pattern, fields, node_loader)
        values = core._apply_node_pattern_filter(
            core._node_binding_table(
                state.node_table,
                variable,
                requested_fields=fields,
                pattern=pattern,
                node_property_loader=node_loader,
            ),
            pattern,
        )
        return prefix.detach(values) if prefix is not None else values

    terminal_fields = second.end_requested_fields
    scan_selected = (
        bool(projection.fields)
        and terminal_fields is not None
        and len(second.end_labels) == 1
        and isinstance(node_loader, core._PropertyProjectionLoader)
        and node_loader.scan is not None
        and node_loader.schema is not None
        and projection.can_scan_selected(
            second.end_labels[0], primary.field, terminal_fields, node_loader
        )
    )
    if scan_selected:
        assert terminal_fields is not None
        terminal_fields = terminal_fields - projection.fields
    terminal = binding(second.end_variable, second.end_labels, terminal_fields)
    terminal_id = core._binding_column_name(second.end_variable, core._NODE_ID_FIELD)
    score = core._binding_column_name(second.end_variable, primary.field)
    if score not in terminal.column_names or not pa.types.is_integer(terminal[score].type):
        return None
    ranked = executor._apply_order_by(
        terminal.select([terminal_id, score]), (primary,), limit=_MAX_PROBED_TERMINALS + 1
    )
    if not ranked.num_rows or ranked.num_rows != min(terminal.num_rows, _MAX_PROBED_TERMINALS + 1):
        return None

    index = executor._graph_service.adjacency_for_state(state)
    if index is None:
        return None
    first_topology = _reverse_topology(state, first)
    second_topology = _reverse_topology(state, second)
    first_ranges = typed_endpoint_ranges(
        index, state.edge_table, core._expand_plan_step(first), first_topology[1]
    )
    second_ranges = typed_endpoint_ranges(
        index, state.edge_table, core._expand_plan_step(second), second_topology[1]
    )
    if first_ranges is None or second_ranges is None:
        return None

    source = binding(start.variable, start.labels, start.requested_fields)
    middle = binding(first.end_variable, first.end_labels, first.end_requested_fields)
    source_id = core._binding_column_name(start.variable, core._NODE_ID_FIELD)
    middle_id = core._binding_column_name(first.end_variable, core._NODE_ID_FIELD)
    keys = ranked[score].to_pylist()
    best = None
    begin = 0
    while begin < ranked.num_rows:
        end = min(begin + _PROBE_TERMINALS, ranked.num_rows)
        while end < ranked.num_rows and keys[end - 1] == keys[end]:
            end += 1
        if end > _MAX_PROBED_TERMINALS:
            return None
        if projection.terminal_only_order and any(
            keys[i - 1] == keys[i] for i in range(begin + 1, end)
        ):
            # A score tie across distinct terminals can change which payloads
            # the original plan selects. Ties among paths to one node are safe.
            return None
        destinations = ranked.slice(begin, end - begin)
        paths = _probe(
            executor,
            destinations,
            first_topology[0],
            second_topology[0],
            first_ranges,
            second_ranges,
            source[source_id],
            middle[middle_id],
            source_id,
            middle_id,
            terminal_id,
        )
        if paths is None:
            return None
        ranks = pc.index_in(paths[terminal_id], value_set=destinations[terminal_id])
        paths = paths.append_column(score, destinations[score].take(ranks))
        candidates = paths if best is None else pa.concat_tables((best, paths))
        best = executor._apply_order_by(candidates, order, limit=bound)
        if best.num_rows >= bound:
            break
        begin = end

    assert best is not None
    window = best.slice(plan.skip or 0, plan.limit)
    if scan_selected:
        assert isinstance(node_loader, core._PropertyProjectionLoader)
        projection.selected_scan = node_loader.scan
    for values, identity in (
        (source, source_id),
        (middle, middle_id),
        (terminal if scan_selected else projection.detach(terminal), terminal_id),
    ):
        join_key = identity.removesuffix(f".{core._NODE_ID_FIELD}") + ".__join_id"
        fields = [
            name
            for name in values.column_names
            if name not in window.column_names and name != join_key
        ]
        if fields:
            positions = pc.index_in(window[identity], value_set=values[identity])
            selected = values.select(fields).take(positions)
            payload = _encode_nested_join_columns(selected)
            for name in fields:
                window = window.append_column(name, payload[name])
    return window


def _reverse_topology(state: GraphTabularState, plan: ExpandPlan) -> tuple[pa.Table, str]:
    source, target = ("src_id", "dst_id") if plan.direction == "outgoing" else ("dst_id", "src_id")
    return (
        state.edge_table.select(["edge_id", source, target]).rename_columns(
            [
                core._binding_column_name(plan.edge_variable, core._ENTITY_ID_FIELD),
                core._binding_column_name(plan.start_variable, core._NODE_ID_FIELD),
                core._binding_column_name(plan.end_variable, core._NODE_ID_FIELD),
            ]
        ),
        target,
    )


def _probe(
    executor: core.CypherQueryUseCase,
    destinations: pa.Table,
    first: pa.Table,
    second: pa.Table,
    first_ranges: AdjacencyRanges,
    second_ranges: AdjacencyRanges,
    allowed_sources: pa.ChunkedArray,
    allowed_middles: pa.ChunkedArray,
    source_id: str,
    middle_id: str,
    terminal_id: str,
) -> pa.Table | None:
    suffixes = second_ranges.gather(
        second, destinations[terminal_id].combine_chunks(), max_rows=_MAX_PROBED_ROWS
    )
    if suffixes is None:
        return None
    suffixes = suffixes.filter(pc.is_in(suffixes[middle_id], value_set=allowed_middles))
    prefixes = first_ranges.gather(first, pc.unique(suffixes[middle_id]), max_rows=_MAX_PROBED_ROWS)
    if prefixes is None:
        return None
    prefixes = prefixes.filter(pc.is_in(prefixes[source_id], value_set=allowed_sources))
    counts = pc.value_counts(prefixes[middle_id])
    slots = pc.index_in(suffixes[middle_id], value_set=counts.field("values"))
    if (pc.sum(pc.take(counts.field("counts"), slots)).as_py() or 0) > _MAX_PROBED_ROWS:
        return None
    joined = executor._tabular.inner_join(prefixes, suffixes, left_keys=middle_id)
    matches = pc.not_equal(joined[first.column_names[0]], joined[second.column_names[0]])
    return joined.filter(matches).select([source_id, middle_id, terminal_id])
