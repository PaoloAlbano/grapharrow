"""Select immutable Native adjacency row groups for a traversal."""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from functools import lru_cache, partial
from itertools import groupby
from pathlib import Path
from threading import Lock
from typing import Literal

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from grapharrow.adapters.parquet import ParquetAdapter
from grapharrow.adapters.snapshot_tables import SnapshotTableCache
from grapharrow.domain import DatasetFile
from grapharrow.storage.contracts import TraversalAdjacency

ADJACENCY_ROW_GROUP_SIZE = 16_384
ADJACENCY_BY_SOURCE_SCHEMA = pa.schema(
    [("src_id", pa.int64()), ("dst_id", pa.int64()), ("edge_id", pa.int64())]
)


@dataclass(frozen=True, slots=True)
class _RowGroup:
    index: int
    rows: int
    lower: int
    upper: int
    compressed_bytes: int

    def covers(self, keys: tuple[int, ...]) -> bool:
        first = bisect_left(keys, self.lower)
        return first < len(keys) and keys[first] <= self.upper


@dataclass(frozen=True, slots=True)
class _FileGroups:
    metadata: pq.FileMetaData
    groups: tuple[_RowGroup, ...]


_Part = tuple[DatasetFile, _RowGroup | None]
_SegmentReader = Callable[[tuple[DatasetFile, ...]], pa.Table]


class AdjacencyRowGroupReader:
    """Share immutable file metadata and prepare selective reads per query."""

    def __init__(
        self,
        parquet: ParquetAdapter,
        cache: SnapshotTableCache | None,
        absolute_path: Callable[[str], str | Path],
    ) -> None:
        self._parquet = parquet
        self._cache = cache
        self._absolute_path = absolute_path
        self._footer_lock = Lock()
        self._describe = lru_cache(maxsize=128)(self._describe_file)
        self._columns: list[str] = ADJACENCY_BY_SOURCE_SCHEMA.names

    def _describe_file(self, file: DatasetFile, column: str) -> _FileGroups | None:
        metadata = self._parquet.read_file_metadata(self._absolute_path(file.path))
        position = metadata.schema.to_arrow_schema().get_field_index(column)
        if position < 0 or metadata.num_row_groups < 2 or metadata.num_rows != file.row_count:
            return None
        groups = []
        for index in range(metadata.num_row_groups):
            group = metadata.row_group(index)
            column_stats = group.column(position).statistics
            if (
                column_stats is None
                or not column_stats.has_min_max
                or type(column_stats.min) is not int
                or type(column_stats.max) is not int
            ):
                return None
            compressed_bytes = sum(
                group.column(col).total_compressed_size for col in range(group.num_columns)
            )
            groups.append(
                _RowGroup(
                    index, group.num_rows, column_stats.min, column_stats.max, compressed_bytes
                )
            )
        return _FileGroups(metadata, tuple(groups))

    def _read_groups(self, file: DatasetFile, groups: _FileGroups, indices: list[int]) -> pa.Table:
        return self._parquet.read_row_groups(
            self._absolute_path(file.path), indices, metadata=groups.metadata, columns=self._columns
        ).cast(ADJACENCY_BY_SOURCE_SCHEMA)

    def prepare(
        self,
        files: tuple[DatasetFile, ...],
        covering_files: Callable[[tuple[int, ...]], Iterable[DatasetFile]],
        *,
        incoming: bool,
        max_rows: int,
        read_segments: _SegmentReader,
        scan_segments: _SegmentReader,
    ) -> TraversalAdjacency:
        column = "dst_id" if incoming else "src_id"
        direction: Literal["adjacency_by_dest", "adjacency_by_source"] = (
            "adjacency_by_dest" if incoming else "adjacency_by_source"
        )
        cache = self._cache
        cache_bytes = cache.max_bytes if cache is not None else 0
        row_width = 8 * len(self._columns)
        row_budget = max(max_rows, min(8 * 2**20, cache_bytes // 8) // row_width)
        descriptors: dict[DatasetFile, _FileGroups | None] = {}
        loaded: dict[_Part, pa.Table] = {}
        loaded_rows = 0
        read_bytes = 0
        scan_reuse: dict[_Part, pa.Table] | None = None

        def parts(keys: tuple[int, ...]) -> Iterator[_Part]:
            for file in covering_files(keys):
                if file not in descriptors:
                    groups = None
                    if (
                        self._parquet.filter_pushdown_enabled
                        and file.row_count > ADJACENCY_ROW_GROUP_SIZE
                    ):
                        with self._footer_lock:
                            groups = self._describe(file, column)
                    descriptors[file] = groups
                if (groups := descriptors[file]) is None:
                    yield file, None
                else:
                    yield from ((file, group) for group in groups.groups if group.covers(keys))

        def cache_key(
            file: DatasetFile, group: _RowGroup | None
        ) -> (
            tuple[Literal["adjacency_by_dest", "adjacency_by_source"], tuple[DatasetFile, ...]]
            | tuple[Literal["adjacency_row_group"], tuple[DatasetFile, ...], tuple[int]]
        ):
            if group is None:
                return direction, (file,)
            return "adjacency_row_group", (file,), (group.index,)

        def read_part(file: DatasetFile, group: _RowGroup | None) -> pa.Table:
            nonlocal read_bytes
            if group is None:
                return read_segments((file,))
            description = descriptors[file]
            assert description is not None
            table = self._read_groups(file, description, [group.index])
            read_bytes += group.compressed_bytes
            return table

        def select(keys: tuple[int, ...]) -> pa.Table | None:
            nonlocal loaded, loaded_rows, scan_reuse
            candidates = list(parts(keys))
            missing = [part for part in candidates if part not in loaded]
            retained = loaded
            retained_rows = loaded_rows + sum(
                file.row_count if group is None else group.rows for file, group in missing
            )
            if retained_rows > row_budget:
                # Preserve reuse across nearby hops while it fits. Under pressure,
                # let the shared cache keep any row groups outside the new frontier.
                active = set(candidates)
                retained = {}
                for part, table in loaded.items():
                    _, group = part
                    if group is None or part in active:
                        retained[part] = table
                    else:
                        retained_rows -= group.rows
            cached = (
                {
                    (file, group): table
                    for file, group in missing
                    if group is not None
                    and (table := cache.project_cached(cache_key(file, group))) is not None
                }
                if cache is not None
                else {}
            )
            # Account for storage misses across hops, including reads after eviction.
            broad = False
            if len(descriptors) == len(files) and all(descriptors.values()):
                total_bytes = sum(
                    group.compressed_bytes
                    for description in descriptors.values()
                    if description is not None
                    for group in description.groups
                )
                missing_bytes = sum(
                    group.compressed_bytes
                    for file, group in missing
                    if group is not None and (file, group) not in cached
                )
                broad = missing_bytes > 0 and (read_bytes + missing_bytes) * 4 >= total_bytes * 3
            if retained_rows > row_budget or broad:
                if any(descriptors.values()):
                    scan_reuse = loaded | cached
                return None

            loaded = retained
            loaded_rows = retained_rows
            for file, group in missing:
                key = file, group
                if key in cached:
                    loaded[key] = cached[key]
                elif cache is None:
                    loaded[key] = read_part(file, group)
                else:
                    with cache.borrow(
                        cache_key(file, group), partial(read_part, file, group)
                    ) as table:
                        loaded[key] = table
            ids = pa.array(keys, type=pa.int64())
            tables = [
                loaded[part].filter(pc.is_in(loaded[part][column], value_set=ids))
                for part in candidates
            ]
            if sum(table.num_rows for table in tables) > max_rows:
                if any(descriptors.values()):
                    scan_reuse = loaded
                return None
            return pa.concat_tables(tables) if tables else ADJACENCY_BY_SOURCE_SCHEMA.empty_table()

        def assemble_scan(reuse: dict[_Part, pa.Table]) -> pa.Table:
            # Keep segment keys for later snapshots only when the scan fits.
            # Otherwise a sequential scan would evict its own leading files.
            keep_segments = (
                len(files) > 1 and sum(file.row_count for file in files) * row_width <= cache_bytes
            )
            tables = []
            for grouped, segments in groupby(
                files, key=lambda file: descriptors.get(file) is not None
            ):
                if not grouped:
                    tables.append(scan_segments(tuple(segments)))
                    continue
                for file in segments:
                    description = descriptors[file]
                    assert description is not None
                    if cache is not None and keep_segments:
                        with cache.borrow(
                            (direction, (file,)), partial(self._scan_file, file, description, reuse)
                        ) as segment:
                            tables.append(segment)
                    else:
                        tables.append(self._scan_file(file, description, reuse))
            return pa.concat_tables(tables)

        def scan() -> pa.Table | None:
            if scan_reuse is None:
                return None
            if cache is None:
                return assemble_scan(scan_reuse)
            # The partial reads differ between traversals, but the assembled
            # adjacency is identical for the same ordered immutable files.
            with cache.borrow((direction, files), partial(assemble_scan, scan_reuse)) as table:
                return table

        return TraversalAdjacency(select, scan)

    def _scan_file(
        self, file: DatasetFile, groups: _FileGroups, cached: dict[_Part, pa.Table]
    ) -> pa.Table:
        missing = [group.index for group in groups.groups if (file, group) not in cached]
        if len(missing) == len(groups.groups):
            return self._read_groups(file, groups, missing)
        scanned = self._read_groups(file, groups, missing) if missing else None
        tables = []
        offset = 0
        for group in groups.groups:
            if (table := cached.get((file, group))) is not None:
                tables.append(table)
            else:
                assert scanned is not None
                tables.append(scanned.slice(offset, group.rows))
                offset += group.rows
        return pa.concat_tables(tables)
