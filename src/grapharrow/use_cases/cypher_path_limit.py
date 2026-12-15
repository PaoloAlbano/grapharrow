"""Generate only the paths needed by a bounded, unordered Cypher projection."""

from __future__ import annotations

from collections.abc import Callable, Generator, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from functools import partial
from sys import getsizeof
from typing import TypeAlias, cast

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.core.errors import QueryError, StorageError
from grapharrow.repositories.graph import (
    EDGE_PROPERTY_PAYLOAD_SCHEMA,
    edge_records_from_table,
    node_records_from_table,
)
from grapharrow.use_cases import cypher as core
from grapharrow.use_cases.cypher_expression import Expression, Row, equal, public_value
from grapharrow.use_cases.cypher_frontier import select_reachable_adjacency
from grapharrow.use_cases.cypher_memory import (
    FRONTIER_RESERVATION_BYTES,
    reserve_memory,
    reserve_python_rows,
)
from grapharrow.use_cases.cypher_path import PathValue
from grapharrow.use_cases.cypher_pipeline import (
    MatchStage,
    ProjectionStage,
    ReadCompiler,
    ReadQuery,
    ReadRuntime,
    _static_pattern,
    contains_updates,
)
from grapharrow.use_cases.cypher_window import limit_optimizations_enabled, window_value
from grapharrow.use_cases.graph import GraphStateUseCase, QueryResult

_PathIDs: TypeAlias = tuple[tuple[int, ...], tuple[int, ...]]
_Adjacency: TypeAlias = dict[int, list[tuple[int, int]]]
_PathProjection: TypeAlias = tuple[core.PathPattern, str, Expression | None]
_PayloadReader: TypeAlias = Callable[[set[int]], pa.Table]
_CURSOR_PAYLOAD_CACHE_BYTES = 2**20


@dataclass(slots=True)
class _PathSource:
    paths: Iterator[_PathIDs]
    nodes: pa.Table
    edges: pa.Table
    rel_type: str | None = None
    load_payloads: _PayloadReader | None = None


def try_path_limit(runtime: ReadRuntime, query: ReadQuery) -> list[Row] | None:
    """Apply LIMIT to a simple path projection before the row pipeline expands it."""
    if not limit_optimizations_enabled():
        return None
    plan = _path_projection(query)
    if plan is None:
        return None
    pattern, output, expression = plan
    if expression is None:
        return None
    limit = window_value(expression, 0, runtime.evaluator)
    if not limit or pattern.steps[0].min_hops > pattern.steps[0].max_hops:
        return []
    with _open_paths(runtime, pattern) as source:
        depth = pattern.steps[0].max_hops
        paths = _take_paths(source.paths, limit, depth)
        return _materialize_paths(paths, source, output, depth)


def _path_projection(query: ReadQuery) -> _PathProjection | None:
    if len(query.branches) != 1:
        return None
    (branch,) = query.branches
    if branch.initial_scope or len(branch.stages) != 2:
        return None
    match, projection = branch.stages
    if (
        not isinstance(match, MatchStage)
        or match.optional
        or match.predicate is not None
        or len(match.paths) != 1
        or len(match.patterns) != 1
        or not isinstance(projection, ProjectionStage)
        or len(projection.items) != 1
        or projection.distinct
        or projection.ordering
        or projection.skip is not None
        or (projection.limit is not None and projection.limit.kind != "literal")
    ):
        return None
    (pattern,) = match.patterns
    if not isinstance(pattern, core.PathPattern) or len(pattern.steps) != 1:
        return None
    (step,) = pattern.steps
    output, expression = projection.items[0]
    if (
        not step.variable_length
        or step.properties
        or pattern != _static_pattern(pattern)
        or expression.kind != "variable"
        or expression.value != match.paths[0].name
    ):
        return None
    return pattern, output, projection.limit


@contextmanager
def _open_paths(runtime: ReadRuntime, pattern: core.PathPattern) -> Iterator[_PathSource]:
    """Pin one snapshot and prepare the adjacency used by a path iterator."""
    executor = runtime.executor
    graph = executor._graph_service
    (step,) = pattern.steps
    autocommit = isinstance(graph, GraphStateUseCase)
    with ExitStack() as leases:
        state = leases.enter_context(
            graph.borrow_tabular_state(include_edges=not autocommit and step.max_hops > 0)
        )
        with reserve_memory(96 * state.node_table.num_rows, "limited path endpoints"):
            starts = _matching_nodes(state.node_table, pattern.start)
            ends = set(_matching_nodes(state.node_table, step.node)) if starts else set()
        if not ends or step.min_hops > step.max_hops:
            yield _PathSource(iter(()), state.node_table, state.edge_table)
            return
        if (
            isinstance(graph, GraphStateUseCase)
            and step.max_hops
            and step.rel_type is not None
            and len(step.rel_type_alternatives) <= 1
            and step.direction in {"incoming", "outgoing"}
            and not step.exclude_self_loops
        ):
            edges = select_reachable_adjacency(
                graph,
                state.snapshot,
                step.rel_type,
                starts,
                step.max_hops,
                incoming=step.direction == "incoming",
            )
            if edges is not None:
                source, target = (
                    ("dst_id", "src_id") if step.direction == "incoming" else ("src_id", "dst_id")
                )
                adjacency = _adjacency(edges.select(["edge_id", source, target]))
                yield _PathSource(
                    _iter_paths(starts, ends, pattern, adjacency),
                    state.node_table,
                    edges,
                    step.rel_type,
                    partial(graph.load_edge_property_payloads, state.snapshot),
                )
                return
        if isinstance(graph, GraphStateUseCase) and step.max_hops:
            state = replace(
                state, edge_table=leases.enter_context(graph.borrow_edge_table(state.snapshot))
            )
        adjacency = (
            _adjacency(
                core._path_step_edges(
                    state.edge_table, step, executor._adjacency_loader_for_state(state)
                )
            )
            if step.max_hops
            else {}
        )
        yield _PathSource(
            _iter_paths(starts, ends, pattern, adjacency), state.node_table, state.edge_table
        )


def _take_paths(paths: Iterator[_PathIDs], limit: int, max_hops: int) -> list[_PathIDs]:
    selected: list[_PathIDs] = []
    paths_per_reservation = FRONTIER_RESERVATION_BYTES // (256 + 24 * max_hops)
    with ExitStack() as reservation:
        for path in paths:
            if len(selected) % paths_per_reservation == 0:
                reservation.close()
                reservation.enter_context(
                    reserve_memory(FRONTIER_RESERVATION_BYTES, "limited path selection")
                )
            selected.append(path)
            if len(selected) == limit:
                break
    return selected


@contextmanager
def open_path_pages(
    executor: core.CypherQueryUseCase,
    query: str,
    params: dict[str, object],
    page_size: int,
) -> Iterator[Iterator[QueryResult]]:
    """Expose an unordered path query as pages during the lifetime of a read lease."""
    if type(page_size) is not int or page_size <= 0:
        raise ValueError("Path page size must be a positive integer.")
    with executor._graph_service.cypher_query_slot():
        with core._query_phase("compile"):
            tree = executor._parse_cache.parse(query)
            if contains_updates(tree):
                raise QueryError.unsupported("Path pages require a read-only query.")
            plan = _path_projection(ReadCompiler(params, executor._procedures).compile(tree))
            if plan is None:
                raise QueryError.unsupported(
                    "Path pages require an unordered named path projection."
                )
        pattern, output, limit_expression = plan
        runtime = ReadRuntime(executor)
        with core._query_phase("runtime"):
            limit = (
                window_value(limit_expression, 0, runtime.evaluator)
                if limit_expression is not None
                else None
            )
        if limit == 0:
            yield iter(())
            return
        with _open_paths(runtime, pattern) as source:
            if source.load_payloads is not None:
                source.load_payloads = _reuse_cursor_payloads(source.load_payloads)
            pages = _path_pages(source, output, pattern.steps[0].max_hops, page_size, limit)
            try:
                yield pages
            finally:
                pages.close()


def _reuse_cursor_payloads(load: _PayloadReader) -> _PayloadReader:
    """Keep a bounded set of serialized payloads within one pinned cursor."""
    cached: dict[int, str] = {}
    available = _CURSOR_PAYLOAD_CACHE_BYTES

    def read(edge_ids: set[int]) -> pa.Table:
        nonlocal available
        missing = edge_ids.difference(cached)
        payloads = {edge_id: cached[edge_id] for edge_id in edge_ids - missing}
        if missing:
            rows = load(missing)
            fresh = dict(
                zip(rows["edge_id"].to_pylist(), rows["properties_json"].to_pylist(), strict=True)
            )
            if rows.num_rows != len(missing) or fresh.keys() != missing:
                raise StorageError("Path relationships could not be read from the pinned snapshot.")
            payloads.update(fresh)
            for edge_id, payload in fresh.items():
                # Include dictionary entries and integer keys in addition to the strings.
                charge = getsizeof(payload) + 128
                if charge <= available:
                    available -= charge
                    cached[edge_id] = payload
        return pa.Table.from_pydict(
            {"edge_id": list(payloads), "properties_json": list(payloads.values())},
            schema=EDGE_PROPERTY_PAYLOAD_SCHEMA,
        )

    return read


def _path_pages(
    source: _PathSource, output: str, max_hops: int, page_size: int, remaining: int | None
) -> Generator[QueryResult, None, None]:
    while remaining != 0:
        with core._query_phase("runtime"):
            size = min(page_size, remaining) if remaining is not None else page_size
            paths = _take_paths(source.paths, size, max_hops)
            if not paths:
                return
            rows = _materialize_paths(paths, source, output, max_hops)
            with reserve_memory((1024 + 1536 * max_hops) * len(rows), "path page result"):
                result = QueryResult(
                    (output,), tuple({output: public_value(row[output])} for row in rows)
                )
        yield result
        if remaining is not None:
            remaining -= len(paths)


def _select_ids(table: pa.Table, column: str, identifiers: set[int]) -> pa.Table:
    return table.filter(pc.is_in(table[column], value_set=pa.array(identifiers, type=pa.int64())))


def _matching_nodes(table: pa.Table, pattern: core.NodePattern) -> list[int]:
    if not pattern.labels and not pattern.properties:
        return cast(list[int], table["node_id"].to_pylist())
    matches = core._match_nodes_table(
        table, pattern, requested_fields={core._NODE_ID_FIELD, *pattern.properties}
    )
    ids = cast(
        list[int],
        matches[core._binding_column_name(pattern.variable, core._NODE_ID_FIELD)].to_pylist(),
    )
    if not pattern.properties:
        return ids

    # Apply the same value equality as the row matcher to the binding candidates.
    selected = _select_ids(table, "node_id", set(ids))
    with reserve_python_rows(selected, "limited path node predicates"):
        return [
            node.node_id
            for node in node_records_from_table(selected)
            if all(
                equal(node.properties.get(key), value) is True
                for key, value in pattern.properties.items()
            )
        ]


def _adjacency(edges: pa.Table) -> _Adjacency:
    with reserve_memory(160 * edges.num_rows, "limited path adjacency"):
        adjacency: _Adjacency = {}
        for batch in edges.to_batches(max_chunksize=4096):
            edge_ids, sources, targets = (column.to_pylist() for column in batch.columns)
            for edge_id, source, target in zip(edge_ids, sources, targets, strict=True):
                adjacency.setdefault(source, []).append((edge_id, target))
        return adjacency


def _iter_paths(
    start_ids: list[int], end_ids: set[int], pattern: core.PathPattern, adjacency: _Adjacency
) -> Iterator[_PathIDs]:
    (step,) = pattern.steps
    same_endpoint = pattern.start.variable == step.node.variable
    for start in start_ids:
        if step.min_hops == 0 and start in end_ids:
            yield (start,), ()
        if not step.max_hops:
            continue
        nodes = [start]
        edges: list[int] = []
        used: set[int] = set()
        stack = [iter(adjacency.get(start, ()))]
        while stack:
            arc = next(stack[-1], None)
            if arc is None:
                stack.pop()
                if edges:
                    used.remove(edges.pop())
                    nodes.pop()
                continue
            edge_id, target = arc
            if edge_id in used:
                continue
            depth = len(stack)
            if (
                depth >= step.min_hops
                and target in end_ids
                and (not same_endpoint or target == start)
            ):
                yield (*nodes, target), (*edges, edge_id)
            if depth < step.max_hops:
                used.add(edge_id)
                nodes.append(target)
                edges.append(edge_id)
                stack.append(iter(adjacency.get(target, ())))


def _materialize_paths(
    paths: list[_PathIDs], source: _PathSource, output: str, max_hops: int
) -> list[Row]:
    if not paths:
        return []
    nodes, edges = source.nodes, source.edges
    estimate = 64 * (
        min(nodes.num_rows, len(paths) * (max_hops + 1))
        + min(edges.num_rows, len(paths) * max_hops)
    )
    with reserve_memory(estimate, "limited path identities"):
        selected_nodes = _select_ids(
            nodes, "node_id", {node for node_ids, _ in paths for node in node_ids}
        )
        edge_ids = {edge for _, path_edges in paths for edge in path_edges}
        selected_edges = _select_ids(edges, "edge_id", edge_ids)
        if source.load_payloads is not None:
            payloads = source.load_payloads(edge_ids)
            positions = pc.index_in(selected_edges["edge_id"], value_set=payloads["edge_id"])
            if (
                positions.null_count
                or selected_edges.num_rows != len(edge_ids)
                or payloads.num_rows != len(edge_ids)
            ):
                raise StorageError("Path relationships could not be read from the pinned snapshot.")
            selected_edges = selected_edges.append_column(
                "rel_type", pa.repeat(pa.scalar(source.rel_type, type=pa.string()), len(edge_ids))
            ).append_column("properties_json", payloads["properties_json"].take(positions))
    with (
        reserve_python_rows(selected_nodes, "limited path nodes"),
        reserve_python_rows(selected_edges, "limited path relationships"),
        reserve_memory(384 * len(paths), "limited path rows"),
    ):
        node_records = {
            record.node_id: record for record in node_records_from_table(selected_nodes)
        }
        edge_records = {
            record.edge_id: record for record in edge_records_from_table(selected_edges)
        }
        return [
            {
                output: PathValue(
                    tuple(node_records[node_id] for node_id in node_ids),
                    tuple(edge_records[edge_id] for edge_id in edge_ids),
                )
            }
            for node_ids, edge_ids in paths
        ]
