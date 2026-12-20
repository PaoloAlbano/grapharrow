"""Read a bounded neighborhood selectively while its storage footprint stays small."""

from __future__ import annotations

import pyarrow as pa  # type: ignore[import-untyped]

from grapharrow.domain import SnapshotManifest
from grapharrow.repositories.graph import ADJACENCY_BY_SOURCE_SCHEMA
from grapharrow.storage.contracts import (
    MAX_SELECTIVE_ADJACENCY_ROWS,
    MAX_SELECTIVE_ADJACENCY_SOURCES,
)
from grapharrow.use_cases.graph import GraphStateUseCase


def select_reachable_adjacency(
    graph: GraphStateUseCase,
    snapshot: SnapshotManifest,
    rel_type: str,
    starts: list[int],
    max_hops: int,
    *,
    incoming: bool = False,
) -> pa.Table | None:
    """Return the reachable neighborhood or a prepared scan of its relationship type."""
    if not starts:
        return ADJACENCY_BY_SOURCE_SCHEMA.empty_table()
    if len(starts) > MAX_SELECTIVE_ADJACENCY_SOURCES:
        return None
    reader = graph.prepare_traversal_adjacency(snapshot, rel_type, incoming=incoming)
    if reader is None:
        return None
    frontier = set(starts)
    expanded: set[int] = set()
    chunks: list[pa.Table] = []
    row_count = 0
    target = "src_id" if incoming else "dst_id"
    for depth in range(max_hops):
        if not frontier:
            break
        # A wide frontier can still be cheap when its IDs share a few physical
        # ranges. Each storage reader decides whether the next scan is bounded.
        edges = reader.select(tuple(sorted(frontier)))
        if edges is None:
            return reader.scan() if reader.scan is not None else None
        row_count += edges.num_rows
        if row_count > MAX_SELECTIVE_ADJACENCY_ROWS:
            return None
        if edges.num_rows:
            chunks.append(edges)
        if depth + 1 < max_hops:
            expanded.update(frontier)
            frontier = set(edges[target].to_pylist()) - expanded
    return pa.concat_tables(chunks) if chunks else ADJACENCY_BY_SOURCE_SCHEMA.empty_table()
