"""Segmented Parquet adjacency wired into Native for benchmarks and tests."""

from __future__ import annotations

from collections.abc import Generator, Iterator, Sequence
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from typing import Any, Literal
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from grapharrow.adapters.parquet import ParquetAdapter
from grapharrow.adapters.snapshot_tables import SnapshotTableCache
from grapharrow.domain.scan import ScanPredicate
from grapharrow.domain.snapshot import DatasetFile, SnapshotManifest
from grapharrow.repositories.graph import (
    ADJACENCY_BY_SOURCE_SCHEMA,
    GraphRepository,
    _files_covering_keys,
)

Layout = Literal["current", "segmented-parquet"]
_MAX_SELECTIVE_SEGMENTS = 4
_ORDERED_IDS = {b"edge_ids_strictly_increasing": b"true"}


@contextmanager
def native_adjacency_layout(
    mode: Layout,
    segment_nodes: int,
    *,
    adaptive: bool = False,
    read_cache_bytes: int = 0,
    incremental: bool = False,
) -> Iterator[None]:
    """Inject a repository while constructing benchmark applications."""
    if mode == "current":
        factory = _UnsegmentedGraphRepository
    elif mode == "segmented-parquet":
        if segment_nodes <= 0:
            raise ValueError("The segment width must be positive.")
        factory = partial(
            SegmentedGraphRepository,
            segment_nodes=segment_nodes,
            adaptive=adaptive,
            read_cache_bytes=read_cache_bytes,
            incremental=incremental,
        )
    else:
        raise ValueError(f"Unknown Native adjacency layout: {mode!r}")
    with patch("grapharrow.repositories.GraphRepository", factory):
        yield


class _AdjacencyParquetAdapter(ParquetAdapter):
    """Cache immutable adjacency segments and canonical edge IDs for selective reads."""

    def __init__(self, base: ParquetAdapter, cache_bytes: int) -> None:
        super().__init__(base._filesystem, filter_pushdown_enabled=base.filter_pushdown_enabled)
        self._block_cache = SnapshotTableCache(cache_bytes)

    def _read_canonical_ids(self, path: str | Path) -> pa.Table:
        table = self.read_dataset_table([path], columns=["edge_id"]).combine_chunks()
        ids = table["edge_id"].combine_chunks()
        if not ids.null_count:
            values = ids.to_numpy(zero_copy_only=True)
            if not np.any(values[1:] <= values[:-1]):
                return table.replace_schema_metadata(_ORDERED_IDS)
        return table

    def iter_dataset_batches(
        self,
        paths: list[str | Path],
        *,
        columns: list[str],
        predicates: Sequence[ScanPredicate] = (),
        batch_size: int = 65536,
    ) -> Generator[pa.RecordBatch, None, None]:
        if (
            self._block_cache.max_bytes
            and columns == ["edge_id"]
            and len(predicates) == 1
            and predicates[0].column == "edge_id"
            and predicates[0].operator == "in"
        ):
            # Native consumes canonical IDs in file and row order. Keep the same
            # residual filtering in its caller. Ordered files allow a binary probe.
            keys = np.asarray(predicates[0].value, dtype=np.int64)
            for path in paths:
                file = DatasetFile(str(path), 0, "edges")
                with self._block_cache.borrow(
                    ("edge_endpoints", (file,)),
                    lambda path=path: self._read_canonical_ids(path),
                ) as table:
                    if table.schema.metadata == _ORDERED_IDS:
                        values = table["edge_id"].combine_chunks().to_numpy(zero_copy_only=True)
                        positions = np.searchsorted(values, keys)
                        in_bounds = positions < len(values)
                        positions = positions[in_bounds]
                        found = positions[values[positions] == keys[in_bounds]]
                        table = table.take(pa.array(np.unique(found)))
                    yield from table.to_batches(max_chunksize=batch_size)
            return
        if (
            paths
            and self._block_cache.max_bytes
            and "/derived/adjacency/" in str(paths[0])
            and str(paths[0]).endswith(".parquet")
        ):
            (predicate,) = predicates
            keys = pa.array(predicate.value, type=pa.int64())
            for path in paths:
                file = DatasetFile(str(path), 0, "adjacency_by_source")
                with self._block_cache.borrow(
                    ("edge_endpoints", (file,)),
                    lambda path=path: self.read_dataset_table(
                        [path], columns=ADJACENCY_BY_SOURCE_SCHEMA.names
                    ),
                ) as table:
                    rows = table.filter(pc.is_in(table[predicate.column], value_set=keys)).select(
                        columns
                    )
                    yield from rows.to_batches(max_chunksize=batch_size)
            return
        yield from super().iter_dataset_batches(
            paths, columns=columns, predicates=predicates, batch_size=batch_size
        )


class _UnsegmentedGraphRepository(GraphRepository):
    """Use one file per direction and relationship type for the benchmark baseline."""

    _adjacency_segment_nodes = 0


class SegmentedGraphRepository(GraphRepository):
    """Benchmark different segment widths and an experimental adaptive reader."""

    def __init__(
        self,
        *,
        segment_nodes: int,
        adaptive: bool,
        read_cache_bytes: int,
        incremental: bool,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._adjacency_segment_nodes = segment_nodes
        self.adaptive = adaptive
        self._incremental_adjacency = incremental
        if read_cache_bytes:
            self._parquet = _AdjacencyParquetAdapter(self._parquet, read_cache_bytes)

    def select_adjacency(
        self,
        snapshot: SnapshotManifest,
        rel_type: str,
        node_ids: tuple[int, ...],
        columns: tuple[str, ...],
        *,
        max_rows: int,
    ) -> pa.Table | None:
        if self.adaptive:
            selected = []
            for column in columns:
                files = (
                    snapshot.adjacency_by_source
                    if column == "src_id"
                    else snapshot.adjacency_by_dest
                )
                selected.extend(
                    _files_covering_keys(self.adjacency_files(files, rel_type=rel_type), node_ids)
                )
            if len(selected) > _MAX_SELECTIVE_SEGMENTS:
                # The caller uses the snapshot's shared Arrow topology on a miss.
                return None
        return super().select_adjacency(snapshot, rel_type, node_ids, columns, max_rows=max_rows)

    def has_relationship_type(self, snapshot: SnapshotManifest, rel_type: str) -> bool:
        if self.adaptive and self.has_complete_adjacency(snapshot, rel_type, incoming=False):
            return True
        return super().has_relationship_type(snapshot, rel_type)
