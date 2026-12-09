"""Experimental layouts wired into Native only by the benchmark and its tests."""

from __future__ import annotations

from collections.abc import Generator, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from functools import partial
from hashlib import blake2b
from pathlib import Path, PurePosixPath
from typing import Any, Literal
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from grapharrow.adapters.parquet import ParquetAdapter
from grapharrow.adapters.snapshot_tables import SnapshotTableCache
from grapharrow.domain.records import EdgeRecord, NodeRecord
from grapharrow.domain.scan import ScanPredicate
from grapharrow.domain.snapshot import DatasetFile, SnapshotId, SnapshotManifest
from grapharrow.repositories.graph import (
    ADJACENCY_BY_SOURCE_SCHEMA,
    GraphRepository,
    PersistedGraph,
    _adjacency_rows_by_type,
    _dataset_file_for,
    _files_covering_keys,
)

Layout = Literal["current", "segmented-parquet", "csr"]
_TOPOLOGY_COLUMNS = [*ADJACENCY_BY_SOURCE_SCHEMA.names, "rel_type"]
_MAX_SELECTIVE_SEGMENTS = 4
_MAX_INCREMENTAL_CHANGES = 4096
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
    factory = GraphRepository
    if mode != "current":
        if segment_nodes <= 0:
            raise ValueError("The segment width must be positive.")
        factory = partial(
            SegmentedGraphRepository,
            mode=mode,
            segment_nodes=segment_nodes,
            adaptive=adaptive,
            read_cache_bytes=read_cache_bytes,
            incremental=incremental,
        )
    with patch("grapharrow.repositories.GraphRepository", factory):
        yield


def _read_csr(
    adapter: ParquetAdapter, path: str, column: str, keys: tuple[int, ...] | None
) -> pa.Table:
    groups = _read_groups(adapter, path)
    return _expand_csr(groups, column, keys)


def _read_groups(adapter: ParquetAdapter, path: str) -> pa.RecordBatch:
    filesystem, location = adapter._filesystem.resolve(path)
    with filesystem.open_input_file(location) as stream:
        return pa.ipc.open_file(stream).get_batch(0)


def _expand_csr(groups: pa.RecordBatch, column: str, keys: tuple[int, ...] | None) -> pa.Table:
    if keys is not None:
        # Probe sorted, unique owners without building a hash table over the segment.
        owners = groups.column(0).to_numpy()
        requested = np.asarray(keys, dtype=np.int64)
        positions = np.searchsorted(owners, requested)
        clipped = np.minimum(positions, len(owners) - 1)
        matched = positions[(positions < len(owners)) & (owners[clipped] == requested)]
        groups = groups.take(pa.array(matched))
    lists = groups.column(1)
    owner_ids = pc.take(groups.column(0), pc.list_parent_indices(lists))
    entries = pc.list_flatten(lists)
    neighbor_ids = entries.field("neighbor_id")
    src, dst = (owner_ids, neighbor_ids) if column == "src_id" else (neighbor_ids, owner_ids)
    return pa.Table.from_arrays(
        [src, dst, entries.field("edge_id")], schema=ADJACENCY_BY_SOURCE_SCHEMA
    )


class _AdjacencyParquetAdapter(ParquetAdapter):
    """Let Native's bounded selector consume the same rows from Arrow IPC segments."""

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
        if not paths or not str(paths[0]).endswith(".arrow"):
            yield from super().iter_dataset_batches(
                paths, columns=columns, predicates=predicates, batch_size=batch_size
            )
            return
        (predicate,) = predicates
        keys = tuple(sorted(set(predicate.value)))
        for path in paths:
            if not self._block_cache.max_bytes:
                table = _read_csr(self, str(path), predicate.column, keys)
                yield from table.select(columns).to_batches(max_chunksize=batch_size)
                continue
            file = DatasetFile(str(path), 0, "adjacency_by_source")
            with self._block_cache.borrow(
                ("edge_endpoints", (file,)),
                lambda path=path: pa.Table.from_batches([_read_groups(self, str(path))]),
            ) as groups:
                table = _expand_csr(groups.to_batches()[0], predicate.column, keys)
                yield from table.select(columns).to_batches(max_chunksize=batch_size)


class SegmentedGraphRepository(GraphRepository):
    """Keep Native snapshot commits and substitute only the derived adjacency datasets."""

    def __init__(
        self,
        *,
        mode: Layout,
        segment_nodes: int,
        adaptive: bool,
        read_cache_bytes: int,
        incremental: bool,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.mode = mode
        self.segment_nodes = segment_nodes
        self.adaptive = adaptive
        self.incremental = incremental
        self._previous_edge_table: ContextVar[pa.Table | None] = ContextVar(
            "previous_edge_table", default=None
        )
        if mode == "csr" or read_cache_bytes:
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

    def persist_snapshot(
        self,
        *,
        snapshot_id: SnapshotId,
        nodes: list[NodeRecord],
        edges: list[EdgeRecord],
        previous_snapshot: SnapshotManifest | None = None,
        previous_nodes: tuple[NodeRecord, ...] | None = None,
        previous_edges: tuple[EdgeRecord, ...] | None = None,
        previous_edge_table: pa.Table | None = None,
        edge_table: pa.Table | None = None,
    ) -> PersistedGraph:
        token = self._previous_edge_table.set(previous_edge_table if self.incremental else None)
        try:
            return super().persist_snapshot(
                snapshot_id=snapshot_id,
                nodes=nodes,
                edges=edges,
                previous_snapshot=previous_snapshot,
                previous_nodes=previous_nodes,
                previous_edges=previous_edges,
                previous_edge_table=previous_edge_table,
                edge_table=edge_table,
            )
        finally:
            self._previous_edge_table.reset(token)

    def _persist_adjacency(
        self,
        *,
        filename: str,
        relationship_types: set[str],
        edge_table: pa.Table | None,
        previous_snapshot: SnapshotManifest | None,
        unchanged: set[str],
    ) -> tuple[tuple[DatasetFile, ...], tuple[DatasetFile, ...]]:
        previous_source = previous_snapshot.adjacency_by_source if previous_snapshot else ()
        previous_dest = previous_snapshot.adjacency_by_dest if previous_snapshot else ()
        outgoing = [f for f in previous_source if PurePosixPath(f.path).parent.name in unchanged]
        incoming = [f for f in previous_dest if PurePosixPath(f.path).parent.name in unchanged]
        changed = relationship_types - unchanged
        if changed:
            assert edge_table is not None
            previous_edge_table = self._previous_edge_table.get()
            delta = None
            if (
                previous_edge_table is not None
                and sum(file.row_count for file in previous_source)
                == sum(file.row_count for file in previous_dest)
                == previous_edge_table.num_rows
            ):
                delta = _topology_delta(previous_edge_table, edge_table)
            if delta is not None:
                # Resolve both sets of prior blocks before creating any replacement.
                source_blocks = self._previous_blocks(previous_source, changed)
                dest_blocks = self._previous_blocks(previous_dest, changed)
                if source_blocks is not None and dest_blocks is not None:
                    removed, added = delta
                    outgoing.extend(
                        self._patch_blocks(
                            source_blocks, removed, added, filename, "src_id", changed
                        )
                    )
                    incoming.extend(
                        self._patch_blocks(dest_blocks, removed, added, filename, "dst_id", changed)
                    )
                    changed = set()
        if changed:
            assert edge_table is not None
            if changed != relationship_types:
                edge_table = edge_table.filter(
                    pc.is_in(edge_table["rel_type"], value_set=pa.array(sorted(changed)))
                )
            for kind, endpoints in _adjacency_rows_by_type(edge_table, changed):
                outgoing.extend(
                    self._write_segments(endpoints, kind, "src_id", filename, previous_source)
                )
                incoming.extend(
                    self._write_segments(endpoints, kind, "dst_id", filename, previous_dest)
                )
        return tuple(sorted(outgoing, key=lambda f: f.path)), tuple(
            sorted(incoming, key=lambda f: f.path)
        )

    def _previous_blocks(
        self, files: tuple[DatasetFile, ...], relationship_types: set[str]
    ) -> dict[tuple[str, int], DatasetFile] | None:
        blocks = {}
        extension = ".arrow" if self.mode == "csr" else ".parquet"
        for file in files:
            path = PurePosixPath(file.path)
            kind = path.parent.name
            if kind not in relationship_types:
                continue
            if (
                file.min_key is None
                or file.max_key is None
                or not path.name.startswith("segment-")
                or path.suffix != extension
            ):
                return None
            bucket = (file.min_key - 1) // self.segment_nodes
            if (
                (file.max_key - 1) // self.segment_nodes != bucket
                or not path.name.startswith(f"segment-{bucket:020d}-")
                or (kind, bucket) in blocks
            ):
                return None
            blocks[kind, bucket] = file
        return blocks

    def _patch_blocks(
        self,
        blocks: dict[tuple[str, int], DatasetFile],
        removed: pa.Table,
        added: pa.Table,
        filename: str,
        column: str,
        relationship_types: set[str],
    ) -> Iterator[DatasetFile]:
        removed_ids: dict[tuple[str, int], list[int]] = {}
        additions: dict[tuple[str, int], list[dict[str, Any]]] = {}
        for row in removed.to_pylist():
            if row["rel_type"] in relationship_types:
                key = (row["rel_type"], (row[column] - 1) // self.segment_nodes)
                removed_ids.setdefault(key, []).append(row["edge_id"])
        for row in added.to_pylist():
            if row["rel_type"] in relationship_types:
                key = (row.pop("rel_type"), (row[column] - 1) // self.segment_nodes)
                additions.setdefault(key, []).append(row)
        touched = removed_ids.keys() | additions.keys()
        for key in sorted(touched):
            kind, bucket = key
            previous = blocks.pop(key, None)
            rows = (
                self._load_segments((previous,), column, ())
                if previous is not None
                else pa.Table.from_batches([], ADJACENCY_BY_SOURCE_SCHEMA)
            )
            if key in removed_ids:
                ids = pa.array(removed_ids[key], type=pa.int64())
                rows = rows.filter(pc.invert(pc.is_in(rows["edge_id"], value_set=ids)))
            if key in additions:
                rows = pa.concat_tables(
                    [rows, pa.Table.from_pylist(additions[key], schema=ADJACENCY_BY_SOURCE_SCHEMA)]
                )
            if rows.num_rows:
                other = "dst_id" if column == "src_id" else "src_id"
                rows = rows.sort_by([(name, "ascending") for name in (column, other, "edge_id")])
                yield self._write_segment(rows, kind, column, bucket, filename, {})
        yield from blocks.values()

    def _write_segments(
        self,
        endpoints: pa.Table,
        rel_type: str,
        column: str,
        filename: str,
        previous: tuple[DatasetFile, ...],
    ) -> Iterator[DatasetFile]:
        other = "dst_id" if column == "src_id" else "src_id"
        existing = {
            PurePosixPath(f.path).name.split("-snapshot-", 1)[0]: f
            for f in self.adjacency_files(previous, rel_type=rel_type)
        }
        rows = endpoints.sort_by([(key, "ascending") for key in (column, other, "edge_id")])
        buckets = (rows[column].combine_chunks().to_numpy() - 1) // self.segment_nodes
        stops = np.flatnonzero(buckets[1:] != buckets[:-1]) + 1
        start = 0
        for stop in [*stops.tolist(), rows.num_rows]:
            yield self._write_segment(
                rows.slice(start, stop - start),
                rel_type,
                column,
                int(buckets[start]),
                filename,
                existing,
            )
            start = stop

    def _write_segment(
        self,
        rows: pa.Table,
        rel_type: str,
        column: str,
        bucket: int,
        filename: str,
        existing: dict[str, DatasetFile],
    ) -> DatasetFile:
        outgoing = column == "src_id"
        other = "dst_id" if outgoing else "src_id"
        root = (
            self._layout.adjacency_by_source_dir if outgoing else self._layout.adjacency_by_dest_dir
        )
        segment = rows.combine_chunks()
        digest = blake2b(digest_size=16)
        for name in ADJACENCY_BY_SOURCE_SCHEMA.names:
            digest.update(segment[name].chunk(0).to_numpy(zero_copy_only=True))
        key = f"segment-{bucket:020d}-{digest.hexdigest()}"
        if key in existing:
            return existing[key]
        suffix = filename if self.mode != "csr" else filename.removesuffix(".parquet") + ".arrow"
        directory = self._join(root, rel_type)
        self._filesystem.create_dir(directory)
        path = self._join(directory, f"{key}-{suffix}")
        if self.mode == "csr":
            self._write_csr(path, segment, column, other)
        else:
            self._parquet.write_table(segment, path)
        return _dataset_file_for(
            path=path,
            layout=self._layout,
            filesystem=self._filesystem,
            kind="adjacency_by_source" if outgoing else "adjacency_by_dest",
            row_count=segment.num_rows,
            min_key=segment[column][0].as_py(),
            max_key=segment[column][-1].as_py(),
        )

    def _write_csr(self, path: str, segment: pa.Table, column: str, other: str) -> None:
        nodes = segment[column].chunk(0)
        values = nodes.to_numpy(zero_copy_only=True)
        starts = np.r_[0, np.flatnonzero(values[1:] != values[:-1]) + 1]
        entries = pa.StructArray.from_arrays(
            [segment[other].chunk(0), segment["edge_id"].chunk(0)], ["neighbor_id", "edge_id"]
        )
        lists = pa.LargeListArray.from_arrays(pa.array(np.r_[starts, len(nodes)]), entries)
        groups = pa.record_batch(
            [pc.take(nodes, pa.array(starts)), lists], names=["node_id", "adjacency"]
        )
        filesystem, location = self._filesystem.resolve(path)
        with (
            filesystem.open_output_stream(location) as stream,
            pa.ipc.new_file(stream, groups.schema) as writer,
        ):
            writer.write_batch(groups)

    def load_adjacency_by_source_table(
        self, files: tuple[DatasetFile, ...], *, predicates: tuple[ScanPredicate, ...] = ()
    ) -> pa.Table:
        return self._load_segments(files, "src_id", predicates)

    def load_adjacency_by_dest_table(
        self, files: tuple[DatasetFile, ...], *, predicates: tuple[ScanPredicate, ...] = ()
    ) -> pa.Table:
        return self._load_segments(files, "dst_id", predicates)

    def _load_segments(
        self, files: tuple[DatasetFile, ...], column: str, predicates: tuple[ScanPredicate, ...]
    ) -> pa.Table:
        keys = None
        for predicate in predicates:
            if predicate.column == column and predicate.operator == "in":
                keys = tuple(sorted(set(predicate.value)))
                files = tuple(_files_covering_keys(files, keys))
                break
        paths = [self._absolute_location(f.path) for f in files]
        if self.mode == "segmented-parquet":
            return self._parquet.read_dataset_table(
                paths, schema=ADJACENCY_BY_SOURCE_SCHEMA, predicates=predicates
            )
        return pa.concat_tables(
            [pa.Table.from_batches([], ADJACENCY_BY_SOURCE_SCHEMA)]
            + [_read_csr(self._parquet, path, column, keys) for path in paths]
        )


def _topology_delta(before: pa.Table, after: pa.Table) -> tuple[pa.Table, pa.Table] | None:
    """Derive small appends and deletes, with a full rebuild for other graph edits."""
    difference = after.num_rows - before.num_rows
    if not difference or abs(difference) > _MAX_INCREMENTAL_CHANGES:
        return None
    old, new = before.select(_TOPOLOGY_COLUMNS), after.select(_TOPOLOGY_COLUMNS)
    if difference > 0:
        if old.equals(new.slice(0, old.num_rows)):
            return old.slice(0, 0), new.slice(old.num_rows)
        return None
    if new.equals(old.slice(0, new.num_rows)):
        return old.slice(new.num_rows), new.slice(0, 0)
    keep = pc.is_in(old["edge_id"], value_set=new["edge_id"])
    removed = old.filter(pc.invert(keep))
    if removed.num_rows == -difference and old.filter(keep).equals(new):
        return removed, new.slice(0, 0)
    return None
