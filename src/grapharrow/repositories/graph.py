"""Parquet-backed repository for node and edge records."""

from __future__ import annotations

import hashlib
import re
from bisect import bisect_left
from collections import Counter
from collections.abc import Callable, Generator, Iterable
from contextlib import ExitStack, closing
from dataclasses import replace
from functools import partial
from itertools import groupby
from pathlib import Path, PurePosixPath
from typing import Literal, cast
from uuid import uuid4

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.adapters import FileSystemAdapter, ParquetAdapter, PyArrowTabularAdapter
from grapharrow.adapters.checksum import sha256_file as _compute_sha256
from grapharrow.adapters.snapshot_tables import SnapshotTableCache
from grapharrow.core import DatabaseLayout, property_codec
from grapharrow.core.errors import NotFoundError
from grapharrow.domain import DatasetFile, SnapshotId, SnapshotManifest
from grapharrow.domain.records import EdgeInput
from grapharrow.domain.records import EdgeRecord as EdgeRecord
from grapharrow.domain.records import NodeRecord as NodeRecord
from grapharrow.domain.scan import ScanPredicate
from grapharrow.domain.snapshot import DatasetKind
from grapharrow.storage.models import EdgePropertyPatch, NodePropertyPatch
from grapharrow.storage.models import PersistedGraph as PersistedGraph

NODE_SCHEMA = pa.schema(
    [
        ("node_id", pa.int64()),
        ("labels", pa.list_(pa.string())),
        ("properties_json", pa.string()),
    ]
)

EDGE_SCHEMA = pa.schema(
    [
        ("edge_id", pa.int64()),
        ("rel_type", pa.string()),
        ("src_id", pa.int64()),
        ("dst_id", pa.int64()),
        ("properties_json", pa.string()),
    ]
)
EDGE_TOPOLOGY_SCHEMA = EDGE_SCHEMA.remove(EDGE_SCHEMA.get_field_index("properties_json"))
EDGE_PROPERTY_PAYLOAD_SCHEMA = pa.schema(
    [EDGE_SCHEMA.field(name) for name in ("edge_id", "properties_json")]
)

NODE_LABEL_SCHEMA = pa.schema([("node_id", pa.int64())])

ADJACENCY_BY_SOURCE_SCHEMA = pa.schema(
    [
        ("src_id", pa.int64()),
        ("dst_id", pa.int64()),
        ("edge_id", pa.int64()),
    ]
)

_EDGE_RANGE_PATH = re.compile(
    r"data/edges/range-([1-9][0-9]*)/([0-9]+)/snapshot-[0-9]+(?:-[0-9a-f]{32})?\.parquet"
)
_DEFAULT_EDGE_RANGE_SIZE = 32_768
NODE_RANGE_SIZE = 8192
_ADJACENCY_SEGMENT_NODES = 8192
_MAX_INCREMENTAL_ADJACENCY_EDITS = 4096


def node_records_from_table(table: pa.Table) -> list[NodeRecord]:
    """Convert a node Arrow table into canonical ``NodeRecord`` objects."""

    node_ids = table["node_id"].to_pylist()
    labels_values = table["labels"].to_pylist()
    properties_values = table["properties_json"].to_pylist()
    records: list[NodeRecord] = []
    for node_id, labels, properties_json in zip(
        node_ids,
        labels_values,
        properties_values,
        strict=True,
    ):
        records.append(
            NodeRecord(
                node_id=int(node_id),
                labels=tuple(labels or []),
                properties=property_codec.loads(properties_json),
            )
        )
    return records


def edge_records_from_table(table: pa.Table) -> list[EdgeRecord]:
    """Convert an edge Arrow table into canonical ``EdgeRecord`` objects."""

    edge_ids = table["edge_id"].to_pylist()
    rel_types = table["rel_type"].to_pylist()
    src_ids = table["src_id"].to_pylist()
    dst_ids = table["dst_id"].to_pylist()
    properties_values = table["properties_json"].to_pylist()
    records: list[EdgeRecord] = []
    for edge_id, rel_type, src_id, dst_id, properties_json in zip(
        edge_ids,
        rel_types,
        src_ids,
        dst_ids,
        properties_values,
        strict=True,
    ):
        records.append(
            EdgeRecord(
                edge_id=int(edge_id),
                rel_type=str(rel_type),
                src_id=int(src_id),
                dst_id=int(dst_id),
                properties=property_codec.loads(properties_json),
            )
        )
    return records


class GraphRepository:
    """Persist and load graph records from Parquet files."""

    _adjacency_segment_nodes = _ADJACENCY_SEGMENT_NODES
    _incremental_adjacency = True

    node_property_scans_materialized = False

    def __init__(
        self,
        layout: DatabaseLayout,
        parquet_adapter: ParquetAdapter | None = None,
        tabular_adapter: PyArrowTabularAdapter | None = None,
        filesystem: FileSystemAdapter | None = None,
        *,
        edge_parquet_range_size: int | None = None,
        snapshot_tables: SnapshotTableCache | None = None,
    ) -> None:
        """Bind the layout and adapters used to read and publish canonical and derived datasets."""
        self._layout = layout
        self._filesystem = filesystem or FileSystemAdapter()
        self._parquet = parquet_adapter or ParquetAdapter()
        self._tabular = tabular_adapter or PyArrowTabularAdapter()
        self._edge_parquet_range_size = edge_parquet_range_size
        self._snapshot_tables = snapshot_tables

    def stage_edge_appends(
        self,
        snapshot: SnapshotManifest,
        *,
        snapshot_id: SnapshotId,
        edges_to_create: tuple[EdgeInput, ...],
    ) -> tuple[SnapshotManifest, tuple[EdgeRecord, ...]] | None:
        """Stage each canonical range, property range and segment touched by a batch."""
        layout = _edge_range_layout(snapshot.edges)
        node_ranges = _node_range_files(snapshot.nodes)
        if (
            layout is None
            or not node_ranges
            or not self._adjacency_segment_nodes
            or not self._incremental_adjacency
            or not all(
                type(node_id) is int and 1 <= node_id < 2**63
                for src_id, dst_id, _, _ in edges_to_create
                for node_id in (src_id, dst_id)
            )
        ):
            return None

        width, edge_ranges = layout
        last_id = edge_ranges[max(edge_ranges)].max_key
        if (
            last_id is None
            or last_id + len(edges_to_create) >= 2**63
            or not _has_edge_range_bounds(edge_ranges, width)
        ):
            return None

        edges = [
            EdgeRecord(edge_id, rel_type, src_id, dst_id, dict(properties))
            for edge_id, (src_id, dst_id, rel_type, properties) in enumerate(
                edges_to_create, start=last_id + 1
            )
        ]
        added_by_type: dict[str, list[EdgeRecord]] = {}
        for edge in edges:
            added_by_type.setdefault(edge.rel_type, []).append(edge)
        target_types = set(added_by_type)
        source_blocks = self._previous_adjacency_blocks(snapshot.adjacency_by_source, target_types)
        dest_blocks = self._previous_adjacency_blocks(snapshot.adjacency_by_dest, target_types)
        if not source_blocks or not dest_blocks:
            return None

        previous_projections: dict[str, list[DatasetFile]] = {}
        for file in snapshot.edge_properties:
            rel_type = _rel_type_from_edge_property_file(file)
            if rel_type is not None and rel_type in target_types:
                previous_projections.setdefault(rel_type, []).append(file)
        if previous_projections.keys() != target_types:
            return None
        projected_counts = {
            rel_type: sum(file.row_count for file in files)
            for rel_type, files in previous_projections.items()
        }
        for blocks in (source_blocks, dest_blocks):
            counts: Counter[str] = Counter()
            for (rel_type, _), file in blocks.items():
                counts[rel_type] += file.row_count
            if counts != projected_counts:
                return None

        self._check_append_endpoints(node_ranges, edges)
        projection_updates = []
        for rel_type, records in added_by_type.items():
            updates = self._prepare_edge_append_projections(
                previous_projections[rel_type], records, width
            )
            if updates is None:
                return None
            projection_updates.extend(updates)

        filename = f"snapshot-{snapshot_id.value:06d}-{uuid4().hex}.parquet"
        added = _edges_table(edges)
        for bucket, rows in _edge_ranges(added, width):
            if (previous := edge_ranges.get(bucket)) is not None:
                rows = pa.concat_tables([self.load_edge_table((previous,)), rows])
            edge_ranges[bucket] = self._write_edge_file(
                rows, (f"range-{width}", f"{bucket:020d}", filename)
            )
        replaced = {previous for previous, _, _ in projection_updates}
        edge_properties = [file for file in snapshot.edge_properties if file not in replaced]
        edge_properties.extend(
            self._write_edge_property_table(rows, (*parts, filename))
            for _, parts, rows in projection_updates
        )

        endpoints = added.select([*ADJACENCY_BY_SOURCE_SCHEMA.names, "rel_type"])
        by_source = self._append_adjacency_segments(
            snapshot.adjacency_by_source, source_blocks, endpoints, filename, "src_id", target_types
        )
        by_dest = self._append_adjacency_segments(
            snapshot.adjacency_by_dest, dest_blocks, endpoints, filename, "dst_id", target_types
        )
        return replace(
            snapshot,
            edges=tuple(edge_ranges[index] for index in sorted(edge_ranges)),
            edge_properties=tuple(sorted(edge_properties, key=lambda file: file.path)),
            adjacency_by_source=by_source,
            adjacency_by_dest=by_dest,
        ), tuple(edges)

    def _prepare_edge_append_projections(
        self, files: list[DatasetFile], records: list[EdgeRecord], width: int
    ) -> list[tuple[DatasetFile | None, tuple[str, ...], pa.Table]] | None:
        if not all(_edge_property_file_matches_layout(file, width) for file in files):
            return None
        by_bucket = {PurePosixPath(file.path).parent: file for file in files}
        directories = {path.parent for path in by_bucket}
        if len(by_bucket) != len(files) or len(directories) != 1:
            return None
        directory = next(iter(directories))
        first_bucket = (records[0].edge_id - 1) // width
        first = by_bucket.get(directory / f"{first_bucket:020d}")
        # New IDs start after the maximum, so only the first range can already have rows.
        if first is None:
            schema = self._parquet.read_dataset_schema([self._absolute_location(files[0].path)])
            previous_rows = schema.empty_table()
        else:
            previous_rows = self._parquet.read_table(self._absolute_location(first.path))
            schema = previous_rows.schema
        if not _keeps_edge_projection_schema(records, schema):
            return None

        updates = []
        for bucket, group in _group_edge_records(records, width):
            rows = _edge_property_table(group, schema)
            previous = None
            if bucket == first_bucket and first is not None:
                previous = first
                rows = pa.concat_tables([previous_rows, rows])
            parts = (*directory.parts[2:], f"{bucket:020d}")
            updates.append((previous, parts, rows))
        return updates

    def _check_append_endpoints(
        self, files: dict[int, DatasetFile], edges: list[EdgeRecord]
    ) -> None:
        ids = tuple(sorted({node_id for edge in edges for node_id in (edge.src_id, edge.dst_id)}))
        buckets = {(node_id - 1) // NODE_RANGE_SIZE for node_id in ids}
        paths = [
            self._absolute_location(files[bucket].path)
            for bucket in sorted(buckets)
            if bucket in files
        ]
        rows = self._parquet.read_dataset_table(
            paths,
            schema=NODE_SCHEMA,
            columns=["node_id"],
            predicates=(ScanPredicate("node_id", "in", ids),),
        )
        keys = rows["node_id"]
        found = set(
            pc.filter(keys, pc.is_in(keys, value_set=pa.array(ids, type=pa.int64()))).to_pylist()
        )
        for edge in edges:
            if edge.src_id not in found:
                raise NotFoundError(f"Source node does not exist: {edge.src_id}")
            if edge.dst_id not in found:
                raise NotFoundError(f"Target node does not exist: {edge.dst_id}")

    def _append_adjacency_segments(
        self,
        files: tuple[DatasetFile, ...],
        blocks: dict[tuple[str, int], DatasetFile],
        added: pa.Table,
        filename: str,
        column: str,
        rel_types: set[str],
    ) -> tuple[DatasetFile, ...]:
        retained = [file for file in files if _adjacency_rel_type_from_file(file) not in rel_types]
        updated = self._patch_adjacency_blocks(
            blocks, added.slice(0, 0), added, filename, column, rel_types
        )
        return _ordered_adjacency_files({"retained": retained}, updated)

    def prepare_edge_property_patch(
        self,
        snapshot: SnapshotManifest,
        *,
        edge_id: int,
        rel_type: str | None,
        properties: dict[str, object],
    ) -> tuple[bool, EdgePropertyPatch | None]:
        """Read only the touched range; decline edits that could change a global schema."""
        layout = _edge_range_layout(snapshot.edges)
        if layout is None:
            return False, None
        width, files = layout
        bucket = (edge_id - 1) // width
        canonical_file = files.get(bucket)
        if canonical_file is None:
            return True, None
        table = self.load_edge_table((canonical_file,))
        positions = pc.indices_nonzero(pc.equal(table["edge_id"], edge_id)).to_pylist()
        if not positions:
            return True, None
        if len(positions) != 1:
            return False, None
        position = positions[0]
        before = self.edge_records_from_table(table.slice(position, 1))[0]
        if rel_type is not None and before.rel_type != rel_type:
            return True, None
        if not _can_patch_properties(before, properties):
            return False, None
        candidates = [
            file
            for file in snapshot.edge_properties
            if _rel_type_from_edge_property_file(file) == before.rel_type
            and _edge_property_file_matches_layout(file, width)
            and Path(file.path).parent.name == f"{bucket:020d}"
        ]
        if len(candidates) != 1:
            return False, None
        property_file = candidates[0]
        projection = self._parquet.read_table(self._absolute_location(property_file.path))
        if any(
            key not in projection.schema.names or key in _EDGE_ENDPOINT_FIELDS for key in properties
        ):
            return False, None
        projected_positions = pc.indices_nonzero(
            pc.equal(projection["edge_id"], edge_id)
        ).to_pylist()
        if len(projected_positions) != 1:
            return False, None
        after = EdgeRecord(
            before.edge_id,
            before.rel_type,
            before.src_id,
            before.dst_id,
            {**before.properties, **properties},
        )
        try:
            row = _edge_property_table([after], projection.schema)
        except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):
            return False, None
        canonical_row = table.slice(position, 1).set_column(
            table.schema.get_field_index("properties_json"),
            "properties_json",
            pa.array([property_codec.dumps(after.properties)], type=pa.string()),
        )
        return True, EdgePropertyPatch(
            before,
            after,
            canonical_file,
            _replace_row(table, position, canonical_row),
            property_file,
            _replace_row(projection, projected_positions[0], row),
        )

    def persist_edge_property_patch(
        self, patch: EdgePropertyPatch, snapshot_id: SnapshotId
    ) -> tuple[DatasetFile, DatasetFile]:
        """Write two immutable replacements without rebuilding unrelated graph datasets."""
        filename = f"snapshot-{snapshot_id.value:06d}-{uuid4().hex}.parquet"
        canonical_parts = (*Path(patch.canonical_file.path).parts[2:-1], filename)
        canonical = self._write_edge_file(patch.canonical_table, canonical_parts)
        property_parts = (*Path(patch.property_file.path).parts[2:-1], filename)
        projected = self._write_edge_property_table(patch.property_table, property_parts)
        return canonical, projected

    def prepare_node_property_patch(
        self,
        snapshot: SnapshotManifest,
        *,
        node_id: int,
        labels: tuple[str, ...],
        properties: dict[str, object],
    ) -> tuple[bool, NodePropertyPatch | None]:
        """Read the canonical node range and only the projections the edit can change."""
        files = _node_range_files(snapshot.nodes)
        if not files and snapshot.nodes:
            return False, None
        bucket = (node_id - 1) // NODE_RANGE_SIZE
        canonical = files.get(bucket)
        if canonical is None:
            return True, None
        table = self.load_node_table((canonical,))
        positions = pc.indices_nonzero(pc.equal(table["node_id"], node_id))
        if not len(positions):
            return True, None
        if len(positions) != 1:
            return False, None
        position = positions[0].as_py()
        before = node_records_from_table(table.slice(position, 1))[0]
        if not set(labels).issubset(before.labels):
            return True, None
        if not _can_patch_properties(before, properties):
            return False, None
        after = replace(before, properties={**before.properties, **properties})
        if before == after:
            return True, NodePropertyPatch(before, after, canonical, table, ())

        by_label = self.group_node_property_files(snapshot.node_properties)
        patches: list[tuple[DatasetFile, pa.Table]] = []
        for label in dict.fromkeys(before.labels):
            projection = _node_range_files(by_label.get(label, ())).get(bucket)
            if projection is None:
                return False, None
            projected = self._parquet.read_table(self._absolute_location(projection.path))
            positions = pc.indices_nonzero(pc.equal(projected["node_id"], node_id))
            if len(positions) != 1:
                return False, None
            index = positions[0].as_py()
            row = projected.slice(index, 1)
            for name, value in properties.items():
                column = projected.schema.get_field_index(name)
                if column < 0 or name == "node_id":
                    return False, None
                field = projected.schema.field(column)
                if (field.metadata or {}).get(b"grapharrow.encoding") != b"native":
                    return False, None
                try:
                    array = pa.array([value], type=field.type)
                except (pa.ArrowException, OverflowError):
                    return False, None
                row = row.set_column(column, field, array)
            patches.append((projection, _replace_row(projected, index, row)))

        replaced = _replace_row(table, position, _nodes_table([after]))
        return True, NodePropertyPatch(before, after, canonical, replaced, tuple(patches))

    def persist_node_property_patch(
        self, patch: NodePropertyPatch, snapshot_id: SnapshotId
    ) -> dict[DatasetFile, DatasetFile]:
        """Publish immutable replacements for a canonical range and its label projections."""
        filename = f"snapshot-{snapshot_id.value:06d}-{uuid4().hex}.parquet"
        bucket = (patch.after.node_id - 1) // NODE_RANGE_SIZE
        replacements = {
            patch.canonical_file: self._write_node_range(
                patch.canonical_table, self._layout.nodes_dir, bucket, filename, "nodes"
            )
        }
        for file, projection in patch.projections:
            label = _label_from_node_property_file(file)
            assert label is not None
            directory = self._join(self._layout.node_properties_dir, label)
            replacements[file] = self._write_node_range(
                projection, directory, bucket, filename, "node_properties"
            )
        return replacements

    @staticmethod
    def node_cache_files(files: tuple[DatasetFile, ...]) -> tuple[DatasetFile, ...]:
        return files

    def load_node_table(self, files: tuple[DatasetFile, ...]) -> pa.Table:
        """Load node tables referenced by ``files`` into one Arrow table."""
        cache = self._snapshot_tables
        if cache is None or not cache.max_bytes or len(files) < 2 or not _node_range_files(files):
            return self._read_node_files(files)

        cached = sum(cache.project_cached(("node_range", (file,))) is not None for file in files)
        if 2 * cached >= len(files):
            with ExitStack() as leases:
                return pa.concat_tables(
                    [
                        leases.enter_context(
                            cache.borrow(
                                ("node_range", (file,)), partial(self._read_node_files, (file,))
                            )
                        )
                        for file in files
                    ]
                )

        table = self._read_node_files(files)
        # A cold read still uses one dataset scan. Register its file slices
        # only if the manifest's disjoint bounds describe the scanned rows.
        ranges = (
            _node_range_slices(table, files)
            if table.get_total_buffer_size() <= cache.max_bytes
            else None
        )
        if ranges is not None:
            for file, rows in zip(files, ranges, strict=True):
                cache.retain(("node_range", (file,)), rows)
        return table

    def _read_node_files(self, files: tuple[DatasetFile, ...]) -> pa.Table:

        return self._parquet.read_dataset_table(
            [self._absolute_location(dataset_file.path) for dataset_file in files],
            schema=NODE_SCHEMA,
        )

    def load_edge_table(
        self, files: tuple[DatasetFile, ...], *, topology_only: bool = False
    ) -> pa.Table:
        """Load edge tables referenced by ``files`` into one Arrow table."""

        return self._parquet.read_dataset_table(
            [self._absolute_location(dataset_file.path) for dataset_file in files],
            schema=EDGE_TOPOLOGY_SCHEMA if topology_only else EDGE_SCHEMA,
        )

    @staticmethod
    def edge_cache_files(files: tuple[DatasetFile, ...]) -> tuple[DatasetFile, ...]:
        return files

    def load_edge_property_payloads(
        self, files: tuple[DatasetFile, ...], edge_ids: set[int]
    ) -> pa.Table:
        if not edge_ids or not files:
            return EDGE_PROPERTY_PAYLOAD_SCHEMA.empty_table()
        selected = tuple(sorted(edge_ids))
        table = self._parquet.read_dataset_table(
            [self._absolute_location(file.path) for file in _files_covering_keys(files, selected)],
            schema=EDGE_PROPERTY_PAYLOAD_SCHEMA,
            predicates=(ScanPredicate("edge_id", "in", selected),),
        )
        return table.filter(pc.is_in(table["edge_id"], value_set=pa.array(selected, pa.int64())))

    @staticmethod
    def edge_property_sources(files: tuple[DatasetFile, ...]) -> None:
        return None

    def load_node_label_table(self, files: tuple[DatasetFile, ...]) -> pa.Table:
        """Load node label index tables referenced by ``files`` into one Arrow table."""

        return self._parquet.read_dataset_table(
            [self._absolute_location(dataset_file.path) for dataset_file in files],
            schema=NODE_LABEL_SCHEMA,
        )

    @staticmethod
    def adjacency_files(
        files: tuple[DatasetFile, ...], *, rel_type: str
    ) -> tuple[DatasetFile, ...]:
        """Select native adjacency references for a relationship type."""
        return tuple(file for file in files if _adjacency_rel_type_from_file(file) == rel_type)

    @staticmethod
    def has_complete_adjacency(
        snapshot: SnapshotManifest, rel_type: str, *, incoming: bool
    ) -> bool:
        """Check native coverage before enabling a selective derived read."""
        files = snapshot.adjacency_by_dest if incoming else snapshot.adjacency_by_source
        if sum(file.row_count for file in files) != sum(file.row_count for file in snapshot.edges):
            return False
        names = {_adjacency_rel_type_from_file(file) for file in files}
        return None not in names and rel_type in names and f"`{rel_type}`" not in names

    @staticmethod
    def relationship_type_counts(snapshot: SnapshotManifest) -> dict[str, int] | None:
        counts: Counter[str] = Counter()
        for file in snapshot.adjacency_by_source:
            parts = PurePosixPath(file.path).parts
            if len(parts) != 5 or parts[:3] != ("derived", "adjacency", "by_source"):
                return None
            counts[parts[3]] += file.row_count
        return dict(counts)

    def has_relationship_type(self, snapshot: SnapshotManifest, rel_type: str) -> bool:
        """Check observed types without decoding edge payloads or retaining the topology."""
        with closing(
            self._parquet.iter_dataset_batches(
                [self._absolute_location(file.path) for file in snapshot.edges],
                columns=["rel_type"],
                predicates=(ScanPredicate("rel_type", "=", rel_type),),
                batch_size=4096,
            )
        ) as batches:
            return any(pc.any(pc.equal(batch["rel_type"], rel_type)).as_py() for batch in batches)

    def prepare_traversal_adjacency(
        self, snapshot: SnapshotManifest, rel_type: str, *, incoming: bool, max_rows: int
    ) -> Callable[[tuple[int, ...]], pa.Table | None] | None:
        """Reuse a bounded set of immutable segments across successive frontiers."""
        if not self.has_complete_adjacency(snapshot, rel_type, incoming=incoming):
            return None
        files = self.adjacency_files(
            snapshot.adjacency_by_dest if incoming else snapshot.adjacency_by_source,
            rel_type=rel_type,
        )
        path_prefix = ("derived", "adjacency", "by_dest" if incoming else "by_source")
        if any(
            len(parts := PurePosixPath(file.path).parts) != 5 or parts[:3] != path_prefix
            for file in files
        ):
            return None
        direction: Literal["adjacency_by_dest", "adjacency_by_source"] = (
            "adjacency_by_dest" if incoming else "adjacency_by_source"
        )
        column = "dst_id" if incoming else "src_id"
        loaded: dict[DatasetFile, pa.Table] = {}
        loaded_rows = 0
        # The result limit counts matching edges. Reading one compressed segment
        # can still be cheaper than rescanning the type, particularly for dense
        # segments whose three endpoint columns fit comfortably in the cache.
        cache_bytes = self._snapshot_tables.max_bytes if self._snapshot_tables is not None else 0
        row_width = 8 * len(ADJACENCY_BY_SOURCE_SCHEMA)
        segment_row_budget = max(max_rows, min(8 * 2**20, cache_bytes // 8) // row_width)

        def select(node_ids: tuple[int, ...]) -> pa.Table | None:
            nonlocal loaded_rows
            covering = tuple(_files_covering_keys(files, node_ids))
            missing = tuple(file for file in covering if file not in loaded)
            new_rows = sum(file.row_count for file in missing)
            if loaded_rows + new_rows > segment_row_budget:
                return None
            loaded_rows += new_rows
            for file in missing:
                load = partial(self._read_adjacency_segments, (file,))
                if self._snapshot_tables is None:
                    loaded[file] = load()
                else:
                    with self._snapshot_tables.borrow((direction, (file,)), load) as table:
                        loaded[file] = table
            keys = pa.array(node_ids, type=pa.int64())
            tables = [
                loaded[file].filter(pc.is_in(loaded[file][column], value_set=keys))
                for file in covering
            ]
            if sum(table.num_rows for table in tables) > max_rows:
                return None
            return pa.concat_tables(tables) if tables else ADJACENCY_BY_SOURCE_SCHEMA.empty_table()

        return select

    def select_adjacency(
        self,
        snapshot: SnapshotManifest,
        rel_type: str,
        node_ids: tuple[int, ...],
        columns: tuple[str, ...],
        *,
        max_rows: int,
        canonical_order: bool = True,
    ) -> pa.Table | None:
        """Read Native adjacency for a small frontier in canonical edge order."""
        keys = pa.array(node_ids, type=pa.int64())
        selected = []
        count = 0
        for column in columns:
            incoming = column == "dst_id"
            files = snapshot.adjacency_by_dest if incoming else snapshot.adjacency_by_source
            direction = "by_dest" if incoming else "by_source"
            if not self.has_complete_adjacency(snapshot, rel_type, incoming=incoming):
                return None
            for file in files:
                parts = PurePosixPath(file.path).parts
                if len(parts) != 5 or parts[:3] != ("derived", "adjacency", direction):
                    # Nested paths can make distinct types appear to have the same name.
                    return None
            if not node_ids:
                continue
            paths = [
                self._absolute_location(file.path)
                for file in _files_covering_keys(
                    self.adjacency_files(files, rel_type=rel_type), node_ids
                )
            ]
            with closing(
                self._parquet.iter_dataset_batches(
                    paths,
                    columns=ADJACENCY_BY_SOURCE_SCHEMA.names,
                    predicates=(ScanPredicate(column, "in", node_ids),),
                    batch_size=4096,
                )
            ) as batches:
                for batch in batches:
                    mask = pc.is_in(batch[column], value_set=keys)
                    if column == "dst_id" and "src_id" in columns:
                        # Edges with both endpoints in the frontier are already included.
                        mask = pc.and_(mask, pc.invert(pc.is_in(batch["src_id"], value_set=keys)))
                    rows = batch.filter(mask)
                    count += rows.num_rows
                    if count > max_rows:
                        return None
                    if rows.num_rows:
                        selected.append(rows)
        edges = pa.Table.from_batches(selected, schema=ADJACENCY_BY_SOURCE_SCHEMA)
        if count <= 1 or not canonical_order:
            return edges

        # Adjacency files are ordered by endpoints, while ANA exposes canonical row order.
        edge_ids = edges["edge_id"].combine_chunks()
        requested = tuple(sorted(edge_ids.to_pylist()))
        paths = [
            self._absolute_location(file.path)
            for file in _files_covering_keys(snapshot.edges, requested)
        ]
        positions = []
        count_positions = 0
        with closing(
            self._parquet.iter_dataset_batches(
                paths,
                columns=["edge_id"],
                predicates=(ScanPredicate("edge_id", "in", requested),),
                batch_size=4096,
            )
        ) as batches:
            for batch in batches:
                indices = pc.drop_null(pc.index_in(batch["edge_id"], value_set=edge_ids))
                count_positions += len(indices)
                if count_positions > count:
                    return None
                if len(indices):
                    positions.append(indices)
        order = pa.concat_arrays(positions) if positions else pa.array([], type=pa.int32())
        if len(order) != count or len(pc.unique(order)) != count:
            return None
        return edges.take(order)

    def load_adjacency_by_source_table(
        self, files: tuple[DatasetFile, ...], *, predicates: tuple[ScanPredicate, ...] = ()
    ) -> pa.Table:
        """Load adjacency-by-source tables referenced by ``files`` into one Arrow table."""

        return self._load_segments(files, "src_id", predicates)

    def load_adjacency_by_dest_table(
        self, files: tuple[DatasetFile, ...], *, predicates: tuple[ScanPredicate, ...] = ()
    ) -> pa.Table:
        """Load adjacency-by-destination tables referenced by ``files`` into one Arrow table."""

        return self._load_segments(files, "dst_id", predicates)

    def _load_segments(
        self, files: tuple[DatasetFile, ...], column: str, predicates: tuple[ScanPredicate, ...]
    ) -> pa.Table:
        if self._parquet.filter_pushdown_enabled:
            for predicate in predicates:
                if predicate.column == column and predicate.operator == "in":
                    # Restrict manifest pruning to integral keys with the same comparison
                    # semantics as the Parquet predicate.
                    if isinstance(predicate.value, list | tuple) and all(
                        type(key) is int for key in predicate.value
                    ):
                        keys = tuple(sorted(set(predicate.value)))
                        files = tuple(_files_covering_keys(files, keys))
                    break
        if not predicates and self._snapshot_tables is not None:
            direction: Literal["adjacency_by_dest", "adjacency_by_source"] = (
                "adjacency_by_dest" if column == "dst_id" else "adjacency_by_source"
            )
            segments = [
                (
                    file,
                    self._snapshot_tables.project_cached(
                        (direction, (file,)), ADJACENCY_BY_SOURCE_SCHEMA.names
                    ),
                )
                for file in files
            ]
            if any(table is not None for _, table in segments):
                tables: list[pa.Table] = []
                for cached, group in groupby(segments, key=lambda entry: entry[1] is not None):
                    if cached:
                        tables.extend(table for _, table in group)
                    else:
                        tables.append(
                            self._read_adjacency_segments(tuple(file for file, _ in group))
                        )
                return pa.concat_tables(tables)
        return self._read_adjacency_segments(files, predicates)

    def _read_adjacency_segments(
        self, files: tuple[DatasetFile, ...], predicates: tuple[ScanPredicate, ...] = ()
    ) -> pa.Table:
        return self._parquet.read_dataset_table(
            [self._absolute_location(dataset_file.path) for dataset_file in files],
            schema=ADJACENCY_BY_SOURCE_SCHEMA,
            predicates=predicates,
        )

    @staticmethod
    def node_property_files(
        files: tuple[DatasetFile, ...], *, label: str
    ) -> tuple[DatasetFile, ...]:
        """Select the immutable property-projection files for a label."""
        return tuple(item for item in files if _label_from_node_property_file(item) == label)

    @staticmethod
    def group_node_property_files(
        files: tuple[DatasetFile, ...],
    ) -> dict[str, tuple[DatasetFile, ...]]:
        """Group property-projection files by their manifest label."""
        by_label: dict[str, list[DatasetFile]] = {}
        for item in files:
            label = _label_from_node_property_file(item)
            if label is not None:
                by_label.setdefault(label, []).append(item)
        return {label: tuple(items) for label, items in by_label.items()}

    def load_node_property_projection(
        self, files: tuple[DatasetFile, ...], *, label: str
    ) -> pa.Table:
        """Load the full, unfiltered property projection for a shared snapshot lease."""
        return self._read_node_property_files(self.node_property_files(files, label=label))

    def load_node_property_table(
        self,
        files: tuple[DatasetFile, ...],
        *,
        label: str,
        columns: list[str] | None = None,
        predicates: tuple[ScanPredicate, ...] = (),
    ) -> pa.Table:
        """Load the property-projection dataset for ``label``."""

        selected = self.node_property_files(files, label=label)
        cache = self._snapshot_tables
        if not selected or cache is None or not cache.max_bytes:
            return self._read_node_property_files(selected, columns, predicates)

        full = cache.project_cached(("node_properties", selected))
        if full is not None:
            return self._parquet.scan_materialized(full, columns=columns, predicates=predicates)
        if columns is None:
            if predicates:
                return self._read_node_property_files(selected, predicates=predicates)
            with cache.borrow(
                ("node_properties", selected), partial(self._read_node_property_files, selected)
            ) as table:
                return table

        scope: Literal["node_property_columns"] = "node_property_columns"
        projection = (scope, selected, tuple(columns))
        # A filter may need a column outside the requested output. In that case
        # the Parquet predicate must still see the full schema.
        if not all(columns.count(predicate.column) == 1 for predicate in predicates):
            return self._read_node_property_files(selected, columns, predicates)
        table = cache.project_cached(projection)
        if table is not None:
            return self._parquet.scan_materialized(table, predicates=predicates)

        ranged = (
            len(selected) > 1
            and len(set(columns)) == len(columns)
            and bool(_node_range_files(selected))
        )
        if predicates:
            if not ranged:
                return self._read_node_property_files(selected, columns, predicates)
            reusable_rows = sum(
                file.row_count
                for file in selected
                if self._has_cached_node_property_range(cache, file, projection[2])
            )
            # Keep predicate pushdown on cold and mostly changed projections.
            if 2 * reusable_rows < sum(file.row_count for file in selected):
                return self._read_node_property_files(selected, columns, predicates)

        load = (
            partial(self._read_cached_node_property_ranges, cache, selected, columns)
            if ranged
            else partial(self._read_node_property_files, selected, columns)
        )
        with cache.borrow(projection, load) as table:
            return self._parquet.scan_materialized(table, predicates=predicates)

    def _read_cached_node_property_ranges(
        self, cache: SnapshotTableCache, files: tuple[DatasetFile, ...], columns: list[str]
    ) -> pa.Table:
        """Assemble an ordered projection while retaining its immutable ranges."""
        selection = tuple(columns)
        cached = sum(self._has_cached_node_property_range(cache, file, selection) for file in files)
        if "node_id" in selection and 2 * cached < len(files):
            table = self._read_node_property_files(files, columns)
            ranges = (
                _node_range_slices(table, files)
                if table.get_total_buffer_size() <= cache.max_bytes
                else None
            )
            if ranges is not None:
                for index, (file, rows) in enumerate(zip(files, ranges, strict=True)):
                    # The dataset schema comes from the first file. Later
                    # slices may have been cast to match that schema.
                    cache.retain(
                        (
                            "node_property_columns" if index == 0 else "node_property_range",
                            (file,),
                            selection,
                        ),
                        rows,
                    )
            return table

        try:
            with ExitStack() as leases:
                first = leases.enter_context(
                    cache.borrow(
                        ("node_property_columns", files[:1], selection),
                        partial(self._read_node_property_files, files[:1], columns),
                    )
                )
                tables = [first]
                for file in files[1:]:
                    projected = cache.project_cached(("node_property_range", (file,), selection))
                    if projected is None or not first.schema.equals(
                        projected.schema, check_metadata=True
                    ):
                        projected = leases.enter_context(
                            cache.borrow(
                                ("node_property_columns", (file,), selection),
                                partial(self._read_node_property_files, (file,), columns),
                            )
                        )
                        if not first.schema.equals(projected.schema, check_metadata=True):
                            break
                    tables.append(projected)
                else:
                    return pa.concat_tables(tables)
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
            # A historical fragment can require the dataset scanner's schema
            # reconciliation, including nulls for missing fields.
            pass
        return self._read_node_property_files(files, columns)

    @staticmethod
    def _has_cached_node_property_range(
        cache: SnapshotTableCache, file: DatasetFile, columns: tuple[str, ...]
    ) -> bool:
        return (
            cache.project_cached(("node_property_columns", (file,), columns)) is not None
            or cache.project_cached(("node_property_range", (file,), columns)) is not None
        )

    def _read_node_property_files(
        self,
        files: tuple[DatasetFile, ...],
        columns: list[str] | None = None,
        predicates: tuple[ScanPredicate, ...] = (),
    ) -> pa.Table:
        return self._parquet.read_dataset_table(
            [self._absolute_location(item.path) for item in files],
            columns=columns,
            predicates=predicates,
        )

    def iter_node_property_batches(
        self,
        files: tuple[DatasetFile, ...],
        *,
        label: str,
        columns: list[str],
        predicates: tuple[ScanPredicate, ...] = (),
        batch_size: int = 65536,
    ) -> Generator[pa.RecordBatch, None, None]:
        """Stream a property projection from one immutable snapshot."""
        return self._parquet.iter_dataset_batches(
            [
                self._absolute_location(item.path)
                for item in self.node_property_files(files, label=label)
            ],
            columns=columns,
            predicates=predicates,
            batch_size=batch_size,
        )

    def load_node_property_schema(self, files: tuple[DatasetFile, ...], *, label: str) -> pa.Schema:
        """Inspect the per-label projection before selecting columns or predicates."""
        return self._parquet.read_dataset_schema(
            [
                self._absolute_location(item.path)
                for item in self.node_property_files(files, label=label)
            ]
        )

    def prepare_node_property_scan(
        self, files: tuple[DatasetFile, ...], *, label: str
    ) -> tuple[pa.Schema, None]:
        return self.load_node_property_schema(files, label=label), None

    def load_edge_property_table(
        self,
        files: tuple[DatasetFile, ...],
        *,
        rel_type: str,
        columns: list[str] | None = None,
        predicates: tuple[ScanPredicate, ...] = (),
    ) -> pa.Table:
        """Load the property-projection dataset for ``rel_type``."""

        selected_files = tuple(
            dataset_file
            for dataset_file in files
            if _rel_type_from_edge_property_file(dataset_file) == rel_type
        )
        return self._parquet.read_dataset_table(
            [self._absolute_location(dataset_file.path) for dataset_file in selected_files],
            columns=columns,
            predicates=predicates,
        )

    def load_nodes(self, files: tuple[DatasetFile, ...]) -> list[NodeRecord]:
        """Load node records referenced by ``files``."""

        return self.node_records_from_table(self.load_node_table(files))

    def load_edges(self, files: tuple[DatasetFile, ...]) -> list[EdgeRecord]:
        """Load edge records referenced by ``files``."""

        return self.edge_records_from_table(self.load_edge_table(files))

    node_records_from_table = staticmethod(node_records_from_table)
    edge_records_from_table = staticmethod(edge_records_from_table)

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
        """Write graph records, optionally reusing the canonical table for ``edges``."""

        self._layout.ensure_base_directories()
        filename = f"snapshot-{snapshot_id.value:06d}-{uuid4().hex}.parquet"
        same_nodes = (
            previous_snapshot is not None
            and previous_nodes is not None
            and list(previous_nodes) == nodes
        )
        relationship_types = {edge.rel_type for edge in edges}
        edge_groups = _unchanged_edge_groups(previous_edges, edges)
        same_edges = (
            previous_snapshot is not None
            and previous_edges is not None
            and list(previous_edges) == edges
            and edge_groups == relationship_types
        )
        node_files = (
            previous_snapshot.nodes
            if same_nodes and previous_snapshot is not None
            else self._persist_node_files(
                filename,
                nodes,
                previous_nodes or (),
                previous_snapshot.nodes if previous_snapshot is not None else (),
            )
        )
        previous_edge_files = previous_snapshot.edges if previous_snapshot is not None else ()
        edge_files = previous_edge_files
        if not same_edges:
            if edge_table is None:
                edge_table = _edges_table(edges)
            edge_files = self._persist_edge_files(
                filename,
                edge_table,
                previous_edge_files=previous_edge_files,
                previous_edge_table=previous_edge_table,
                allow_conversion=previous_edges is None,
            )
        label_groups = _unchanged_label_groups(previous_nodes, nodes)
        topology_groups = _unchanged_topology_groups(previous_edges, edges)

        node_label_files = self._persist_node_label_indexes(
            filename=filename,
            nodes=nodes,
            reuse_files=previous_snapshot.node_labels if previous_snapshot is not None else (),
            unchanged=label_groups,
        )
        node_property_files = self._persist_node_property_tables(
            filename=filename,
            nodes=nodes,
            previous_nodes=previous_nodes or (),
            reuse_files=previous_snapshot.node_properties if previous_snapshot is not None else (),
        )
        adjacency_files, adjacency_by_dest_files = self._persist_adjacency(
            filename=filename,
            relationship_types=relationship_types,
            edge_table=edge_table,
            previous_snapshot=previous_snapshot if previous_edges is not None else None,
            previous_edge_table=previous_edge_table,
            unchanged=topology_groups,
        )
        edge_property_files = self._persist_edge_property_tables(
            filename=filename,
            edges=edges,
            edge_files=edge_files,
            previous_snapshot=previous_snapshot,
            unchanged=edge_groups,
        )

        persisted = PersistedGraph(
            nodes=node_files,
            edges=edge_files,
            node_labels=node_label_files,
            node_properties=node_property_files,
            adjacency_by_source=adjacency_files,
            adjacency_by_dest=adjacency_by_dest_files,
            edge_properties=edge_property_files,
        )
        return persisted

    def _persist_node_files(
        self,
        filename: str,
        nodes: list[NodeRecord],
        previous_nodes: tuple[NodeRecord, ...],
        previous_files: tuple[DatasetFile, ...],
    ) -> tuple[DatasetFile, ...]:
        files = _node_range_files(previous_files)
        prior = _group_node_ranges(previous_nodes) if files else {}
        ranges = _group_node_ranges(nodes) or {0: []}
        return tuple(
            files[bucket]
            if bucket in files and prior.get(bucket) == records
            else self._write_node_range(
                _nodes_table(records), self._layout.nodes_dir, bucket, filename, "nodes"
            )
            for bucket, records in sorted(ranges.items())
        )

    def _write_node_range(
        self, table: pa.Table, directory: str | Path, bucket: int, filename: str, kind: DatasetKind
    ) -> DatasetFile:
        parts = (f"range-{NODE_RANGE_SIZE}", f"{bucket:020d}", filename) if bucket else (filename,)
        path = self._join(directory, *parts)
        self._filesystem.create_dir(self._parent(path))
        self._parquet.write_table(table, path)
        bounds = pc.min_max(table["node_id"]).as_py()
        return _dataset_file_for(
            path=path,
            layout=self._layout,
            filesystem=self._filesystem,
            kind=kind,
            row_count=table.num_rows,
            min_key=bounds["min"],
            max_key=bounds["max"],
        )

    def _persist_edge_files(
        self,
        filename: str,
        table: pa.Table,
        *,
        previous_edge_files: tuple[DatasetFile, ...],
        previous_edge_table: pa.Table | None,
        allow_conversion: bool,
    ) -> tuple[DatasetFile, ...]:
        """Retain existing ranges and write one immutable file per changed range."""
        previous_layout = _edge_range_layout(previous_edge_files)
        previous_files: dict[int, DatasetFile]
        if allow_conversion and self._edge_parquet_range_size is not None:
            width, previous_files = self._edge_parquet_range_size, {}
        elif previous_layout is not None:
            width, previous_files = previous_layout
        elif allow_conversion or not previous_edge_files:
            width = (
                self._edge_parquet_range_size
                if self._edge_parquet_range_size is not None
                else _DEFAULT_EDGE_RANGE_SIZE
            )
            previous_files = {}
        else:
            width, previous_files = 0, {}

        if not width:
            return (self._write_edge_file(table, (filename,)),)

        previous_ranges = (
            dict(_edge_ranges(previous_edge_table, width))
            if previous_files and previous_edge_table is not None
            else {}
        )
        files = []
        for bucket, rows in _edge_ranges(table, width):
            previous_file = previous_files.get(bucket)
            previous_rows = previous_ranges.get(bucket)
            if (
                previous_file is not None
                and previous_rows is not None
                and previous_file.row_count == rows.num_rows
                and previous_rows.equals(rows)
            ):
                files.append(previous_file)
            else:
                parts = (f"range-{width}", f"{bucket:020d}", filename)
                files.append(self._write_edge_file(rows, parts))
        return tuple(files)

    def _write_edge_file(self, table: pa.Table, parts: tuple[str, ...]) -> DatasetFile:
        final_path = self._join(self._layout.edges_dir, *parts)
        self._filesystem.create_dir(self._parent(final_path))
        self._parquet.write_table(table, final_path)
        bounds = pc.min_max(table["edge_id"]).as_py()
        return _dataset_file_for(
            path=final_path,
            layout=self._layout,
            filesystem=self._filesystem,
            kind="edges",
            row_count=table.num_rows,
            min_key=bounds["min"],
            max_key=bounds["max"],
        )

    def _absolute_location(self, relative_path: str) -> str | Path:
        """Resolve a manifest-relative dataset path against the configured database root."""
        if isinstance(self._layout.root, Path):
            return self._layout.root / relative_path
        return f"{str(self._layout.root).rstrip('/')}/{relative_path}"

    def _join(self, base: str | Path, *parts: str) -> str | Path:
        """Join path fragments while supporting both local paths and object-store style strings."""
        if isinstance(base, Path):
            path = base
            for part in parts:
                path = path / part
            return path
        suffix = "/".join(part.strip("/") for part in parts)
        return f"{str(base).rstrip('/')}/{suffix}" if suffix else base

    def _parent(self, location: str | Path) -> str | Path:
        """Return the parent directory for a local path or object-store style location."""
        if isinstance(location, Path):
            return location.parent
        return str(location).rsplit("/", 1)[0]

    def _persist_node_label_indexes(
        self,
        *,
        filename: str,
        nodes: list[NodeRecord],
        reuse_files: tuple[DatasetFile, ...] = (),
        unchanged: set[str] | None = None,
    ) -> tuple[DatasetFile, ...]:
        """Write one derived node-label dataset per label to accelerate label-based scans."""
        dataset_files: list[DatasetFile] = []
        by_label: dict[str, list[int]] = {}
        for node in nodes:
            for label in node.labels:
                by_label.setdefault(label, []).append(node.node_id)

        for label, node_ids in sorted(by_label.items()):
            reused = tuple(item for item in reuse_files if Path(item.path).parent.name == label)
            if unchanged is not None and label in unchanged and reused:
                dataset_files.extend(reused)
                continue
            final_path = self._join(
                self._layout.node_labels_dir,
                label,
                filename,
            )
            self._filesystem.create_dir(self._parent(final_path))
            node_ids = sorted(node_ids)
            table = pa.Table.from_pydict({"node_id": node_ids}, schema=NODE_LABEL_SCHEMA)
            self._parquet.write_table(table, final_path)
            dataset_files.append(
                _dataset_file_for(
                    path=final_path,
                    layout=self._layout,
                    filesystem=self._filesystem,
                    kind="node_labels",
                    row_count=len(node_ids),
                    min_key=min(node_ids, default=None),
                    max_key=max(node_ids, default=None),
                )
            )
        return tuple(dataset_files)

    def _persist_adjacency(
        self,
        *,
        filename: str,
        relationship_types: set[str],
        edge_table: pa.Table | None,
        previous_snapshot: SnapshotManifest | None,
        previous_edge_table: pa.Table | None,
        unchanged: set[str],
    ) -> tuple[tuple[DatasetFile, ...], tuple[DatasetFile, ...]]:
        """Reuse intact indexes and build missing directions from canonical Arrow data."""
        by_source: dict[str, list[DatasetFile]] = {}
        by_dest: dict[str, list[DatasetFile]] = {}
        previous_source = previous_snapshot.adjacency_by_source if previous_snapshot else ()
        previous_dest = previous_snapshot.adjacency_by_dest if previous_snapshot else ()
        for files, grouped in ((previous_source, by_source), (previous_dest, by_dest)):
            for dataset in files:
                rel_type = PurePosixPath(dataset.path).parent.name
                if rel_type in unchanged:
                    grouped.setdefault(rel_type, []).append(dataset)

        missing = relationship_types - (by_source.keys() & by_dest.keys())
        if missing:
            if edge_table is None:
                # Older manifests may lack a direction even when canonical edges are unchanged.
                assert previous_snapshot is not None
                edge_table = self.load_edge_table(previous_snapshot.edges)
            if (
                self._incremental_adjacency
                and self._adjacency_segment_nodes
                and not (missing & unchanged)
                and previous_edge_table is not None
                and sum(file.row_count for file in previous_source)
                == sum(file.row_count for file in previous_dest)
                == previous_edge_table.num_rows
            ):
                delta = _adjacency_topology_delta(previous_edge_table, edge_table)
                if delta is not None:
                    source_blocks = self._previous_adjacency_blocks(previous_source, missing)
                    dest_blocks = self._previous_adjacency_blocks(previous_dest, missing)
                    if source_blocks is not None and dest_blocks is not None:
                        removed, added = delta
                        return (
                            _ordered_adjacency_files(
                                by_source,
                                self._patch_adjacency_blocks(
                                    source_blocks, removed, added, filename, "src_id", missing
                                ),
                            ),
                            _ordered_adjacency_files(
                                by_dest,
                                self._patch_adjacency_blocks(
                                    dest_blocks, removed, added, filename, "dst_id", missing
                                ),
                            ),
                        )
            if missing != relationship_types:
                edge_table = edge_table.select(
                    [*ADJACENCY_BY_SOURCE_SCHEMA.names, "rel_type"]
                ).filter(pc.is_in(edge_table["rel_type"], value_set=pa.array(list(missing))))
            for rel_type, endpoints in _adjacency_rows_by_type(edge_table, missing):
                if rel_type not in by_source:
                    by_source[rel_type] = list(
                        self._write_segments(
                            endpoints, rel_type, "src_id", filename, previous_source
                        )
                    )
                if rel_type not in by_dest:
                    by_dest[rel_type] = list(
                        self._write_segments(endpoints, rel_type, "dst_id", filename, previous_dest)
                    )
        ordered_types = sorted(relationship_types)
        return (
            tuple(dataset for rel_type in ordered_types for dataset in by_source[rel_type]),
            tuple(dataset for rel_type in ordered_types for dataset in by_dest[rel_type]),
        )

    def _previous_adjacency_blocks(
        self, files: tuple[DatasetFile, ...], relationship_types: set[str]
    ) -> dict[tuple[str, int], DatasetFile] | None:
        blocks: dict[tuple[str, int], DatasetFile] = {}
        width = self._adjacency_segment_nodes
        for file in files:
            path = PurePosixPath(file.path)
            kind = path.parent.name
            if kind not in relationship_types:
                continue
            if file.min_key is None or file.max_key is None or path.suffix != ".parquet":
                return None
            bucket = (file.min_key - 1) // width
            if (
                (file.max_key - 1) // width != bucket
                or not path.name.startswith(f"segment-{bucket:020d}-")
                or (kind, bucket) in blocks
            ):
                return None
            blocks[kind, bucket] = file
        return blocks

    def _patch_adjacency_blocks(
        self,
        blocks: dict[tuple[str, int], DatasetFile],
        removed: pa.Table,
        added: pa.Table,
        filename: str,
        column: str,
        relationship_types: set[str],
    ) -> Generator[DatasetFile, None, None]:
        removed_ids: dict[tuple[str, int], list[int]] = {}
        additions: dict[tuple[str, int], list[dict[str, int]]] = {}
        width = self._adjacency_segment_nodes
        for row in removed.to_pylist():
            if row["rel_type"] in relationship_types:
                key = (row["rel_type"], (row[column] - 1) // width)
                removed_ids.setdefault(key, []).append(row["edge_id"])
        for row in added.to_pylist():
            if row["rel_type"] in relationship_types:
                key = (row.pop("rel_type"), (row[column] - 1) // width)
                additions.setdefault(key, []).append(row)
        for key in sorted(removed_ids.keys() | additions.keys()):
            kind, bucket = key
            previous = blocks.pop(key, None)
            rows = (
                self._load_segments((previous,), column, ())
                if previous is not None
                else ADJACENCY_BY_SOURCE_SCHEMA.empty_table()
            )
            if key in removed_ids:
                ids = pa.array(removed_ids[key], type=pa.int64())
                rows = rows.filter(pc.invert(pc.is_in(rows["edge_id"], value_set=ids)))
            if key in additions:
                rows = pa.concat_tables(
                    [rows, pa.Table.from_pylist(additions[key], schema=ADJACENCY_BY_SOURCE_SCHEMA)]
                )
            if rows.num_rows:
                rows = _sort_adjacency(rows, column)
                yield self._write_adjacency_file(
                    rows, kind, column, _segment_filename(rows, bucket, filename)
                )
        yield from blocks.values()

    def _write_segments(
        self,
        endpoints: pa.Table,
        rel_type: str,
        column: str,
        filename: str,
        previous: tuple[DatasetFile, ...],
    ) -> Generator[DatasetFile, None, None]:
        rows = _sort_adjacency(endpoints, column)
        width = self._adjacency_segment_nodes
        if not width:
            yield self._write_adjacency_file(rows, rel_type, column, filename)
            return
        existing = {
            PurePosixPath(file.path).name.split("-snapshot-", 1)[0]: file
            for file in self.adjacency_files(previous, rel_type=rel_type)
        }
        ids = rows[column].combine_chunks().to_numpy()
        buckets = ids // width - (ids % width == 0)
        boundaries = np.flatnonzero(buckets[1:] != buckets[:-1]) + 1
        start = 0
        for stop in (*boundaries.tolist(), rows.num_rows):
            segment = rows.slice(start, stop - start)
            name = _segment_filename(segment, int(buckets[start]), filename)
            old = existing.get(name.split("-snapshot-", 1)[0])
            yield (
                old
                if old is not None
                else self._write_adjacency_file(segment, rel_type, column, name)
            )
            start = stop

    def _write_adjacency_file(
        self,
        table: pa.Table,
        rel_type: str,
        column: str,
        filename: str,
    ) -> DatasetFile:
        by_source = column == "src_id"
        final_dir = (
            self._layout.adjacency_by_source_dir
            if by_source
            else self._layout.adjacency_by_dest_dir
        )
        final_path = self._join(final_dir, rel_type, filename)
        self._filesystem.create_dir(self._parent(final_path))
        self._parquet.write_table(table, final_path)
        keys = table[column]
        return _dataset_file_for(
            path=final_path,
            layout=self._layout,
            filesystem=self._filesystem,
            kind="adjacency_by_source" if by_source else "adjacency_by_dest",
            row_count=table.num_rows,
            min_key=keys[0].as_py(),
            max_key=keys[-1].as_py(),
        )

    def _persist_node_property_tables(
        self,
        *,
        filename: str,
        nodes: list[NodeRecord],
        previous_nodes: tuple[NodeRecord, ...],
        reuse_files: tuple[DatasetFile, ...] = (),
    ) -> tuple[DatasetFile, ...]:
        """Retain unchanged ranges with the same per-label property schema."""
        dataset_files: list[DatasetFile] = []
        previous_labels = _group_nodes_by_label(previous_nodes)
        existing = self.group_node_property_files(reuse_files)
        for label, typed_nodes in sorted(_group_nodes_by_label(nodes).items()):
            reused = existing.get(label, ())
            prior_nodes = previous_labels.get(label, [])
            if reused and prior_nodes == typed_nodes:
                dataset_files.extend(reused)
                continue
            directory = self._join(self._layout.node_properties_dir, label)
            table = _node_property_table(sorted(typed_nodes, key=lambda node: node.node_id))
            files = _node_range_files(reused)
            reusable: set[int] = set()
            if files:
                prior = _group_node_ranges(prior_nodes)
                reusable = {
                    bucket
                    for bucket, records in _group_node_ranges(typed_nodes).items()
                    if bucket in files and prior.get(bucket) == records
                }
                if reusable and not table.schema.equals(
                    self._parquet.read_dataset_schema([self._absolute_location(reused[0].path)]),
                    check_metadata=True,
                ):
                    reusable.clear()
            dataset_files.extend(
                files[bucket]
                if bucket in reusable
                else self._write_node_range(rows, directory, bucket, filename, "node_properties")
                for bucket, rows in _id_ranges(table, "node_id", NODE_RANGE_SIZE)
            )
        return tuple(dataset_files)

    def _persist_edge_property_tables(
        self,
        *,
        filename: str,
        edges: list[EdgeRecord],
        edge_files: tuple[DatasetFile, ...],
        previous_snapshot: SnapshotManifest | None,
        unchanged: set[str],
    ) -> tuple[DatasetFile, ...]:
        """Write schema-consistent property projections on the canonical edge ranges."""
        dataset_files: list[DatasetFile] = []
        by_type: dict[str, list[EdgeRecord]] = {}
        for edge in edges:
            by_type.setdefault(edge.rel_type, []).append(edge)

        previous_by_type: dict[str, list[DatasetFile]] = {}
        if previous_snapshot is not None:
            for file in previous_snapshot.edge_properties:
                rel = _rel_type_from_edge_property_file(file)
                if rel is not None:
                    previous_by_type.setdefault(rel, []).append(file)

        layout = _edge_range_layout(edge_files)
        width, ranges = layout if layout is not None else (0, {})
        previous_edges = set(previous_snapshot.edges) if previous_snapshot is not None else set()
        reusable_buckets = {bucket for bucket, file in ranges.items() if file in previous_edges}

        for rel_type, typed_edges in sorted(by_type.items()):
            reused = previous_by_type.get(rel_type, [])
            if (
                rel_type in unchanged
                and reused
                and all(_edge_property_file_matches_layout(file, width) for file in reused)
            ):
                dataset_files.extend(reused)
                continue
            sorted_edges = sorted(typed_edges, key=lambda item: item.edge_id)
            schema = _edge_property_schema(sorted_edges)
            if not width:
                dataset_files.append(
                    self._write_edge_property_file((rel_type, filename), sorted_edges, schema)
                )
                continue

            # A changed field layout invalidates every fragment for this relationship type.
            signature = hashlib.sha256(schema.serialize()).hexdigest()
            directory = f"range-{width}-{signature}"
            prior = {Path(file.path).parent: file for file in reused}
            for bucket, records in _group_edge_records(sorted_edges, width):
                parts = (rel_type, directory, f"{bucket:020d}")
                old = prior.get(Path("derived", "edge_properties", *parts))
                if old is not None and bucket in reusable_buckets and old.row_count == len(records):
                    dataset_files.append(old)
                else:
                    dataset_files.append(
                        self._write_edge_property_file((*parts, filename), records, schema)
                    )
        return tuple(dataset_files)

    def _write_edge_property_file(
        self,
        parts: tuple[str, ...],
        records: list[EdgeRecord],
        schema: pa.Schema,
    ) -> DatasetFile:
        return self._write_edge_property_table(_edge_property_table(records, schema), parts)

    def _write_edge_property_table(self, table: pa.Table, parts: tuple[str, ...]) -> DatasetFile:
        final_path = self._join(self._layout.edge_properties_dir, *parts)
        self._filesystem.create_dir(self._parent(final_path))
        self._parquet.write_table(table, final_path)
        bounds = pc.min_max(table["edge_id"]).as_py()
        return _dataset_file_for(
            path=final_path,
            layout=self._layout,
            filesystem=self._filesystem,
            kind="edge_properties",
            row_count=table.num_rows,
            min_key=bounds["min"],
            max_key=bounds["max"],
        )


def _replace_row(table: pa.Table, position: int, replacement: pa.Table) -> pa.Table:
    """Reuse Arrow buffers outside one edited row."""
    return pa.concat_tables([table.slice(0, position), replacement, table.slice(position + 1)])


def _node_range_slices(table: pa.Table, files: tuple[DatasetFile, ...]) -> list[pa.Table] | None:
    if table.num_rows != sum(file.row_count for file in files):
        return None
    ranges = []
    offset = 0
    last_key = 0
    for file in files:
        if (
            file.row_count <= 0
            or file.min_key is None
            or file.max_key is None
            or not last_key < file.min_key <= file.max_key
        ):
            return None
        rows = table.slice(offset, file.row_count)
        identifiers = rows["node_id"]
        bounds = pc.min_max(identifiers).as_py()
        if identifiers.null_count or bounds != {"min": file.min_key, "max": file.max_key}:
            return None
        ranges.append(rows)
        offset += file.row_count
        last_key = file.max_key
    return ranges


def _can_patch_properties(entity: EdgeRecord | NodeRecord, properties: dict[str, object]) -> bool:
    return all(
        type(value) in (str, bool, int, float)
        and type(entity.properties.get(name)) is type(value)
        and (type(value) is not int or -(2**63) <= value < 2**63)
        for name, value in properties.items()
    )


def _edge_property_file_matches_layout(file: DatasetFile, width: int) -> bool:
    parts = Path(file.path).parts
    if not width:
        return len(parts) == 4
    return len(parts) == 6 and parts[3].startswith(f"range-{width}-")


def _group_edge_records(
    records: list[EdgeRecord], width: int
) -> Generator[tuple[int, list[EdgeRecord]], None, None]:
    start = 0
    bucket = (records[0].edge_id - 1) // width
    for position, edge in enumerate(records):
        current = (edge.edge_id - 1) // width
        if current != bucket:
            yield bucket, records[start:position]
            start, bucket = position, current
    yield bucket, records[start:]


def _edge_range_layout(files: tuple[DatasetFile, ...]) -> tuple[int, dict[int, DatasetFile]] | None:
    """Read the range width and bucket IDs from canonical file paths."""
    width = 0
    buckets: dict[int, DatasetFile] = {}
    for file in files:
        match = _EDGE_RANGE_PATH.fullmatch(Path(file.path).as_posix())
        if match is None:
            return None
        size, bucket = map(int, match.groups())
        if (width and size != width) or bucket in buckets:
            return None
        width = size
        buckets[bucket] = file
    return (width, buckets) if width else None


def _has_edge_range_bounds(files: dict[int, DatasetFile], width: int) -> bool:
    return all(
        file.min_key is not None
        and file.max_key is not None
        and bucket * width < file.min_key <= file.max_key <= (bucket + 1) * width
        for bucket, file in files.items()
    )


def _edge_ranges(table: pa.Table, width: int) -> Generator[tuple[int, pa.Table], None, None]:
    """Slice canonical rows by stable, one-based edge ID ranges."""
    yield from _id_ranges(table, "edge_id", width)


def _id_ranges(
    table: pa.Table, id_column: str, width: int
) -> Generator[tuple[int, pa.Table], None, None]:
    if not table.num_rows:
        # An empty file can retain the layout after the last row is removed.
        yield 0, table
        return
    groups = pc.divide(pc.subtract(table[id_column], 1), width)
    if pc.any(pc.less(groups.slice(1), groups.slice(0, len(groups) - 1))).as_py():
        order = pc.sort_indices(groups)
        table = table.take(order)
        groups = pc.take(groups, order)
    boundaries = pc.indices_nonzero(
        pc.not_equal(groups.slice(0, len(groups) - 1), groups.slice(1))
    ).to_pylist()
    start = 0
    for stop in [*(index + 1 for index in boundaries), table.num_rows]:
        yield groups[start].as_py(), table.slice(start, stop - start)
        start = stop


def _group_nodes_by_label(nodes: Iterable[NodeRecord]) -> dict[str, list[NodeRecord]]:
    groups: dict[str, list[NodeRecord]] = {}
    for node in nodes:
        for label in node.labels:
            groups.setdefault(label, []).append(node)
    return groups


def _group_node_ranges(nodes: Iterable[NodeRecord]) -> dict[int, list[NodeRecord]]:
    groups: dict[int, list[NodeRecord]] = {}
    for node in nodes:
        groups.setdefault((node.node_id - 1) // NODE_RANGE_SIZE, []).append(node)
    return groups


def _node_range_files(files: tuple[DatasetFile, ...]) -> dict[int, DatasetFile]:
    ranges: dict[int, DatasetFile] = {}
    for file in files:
        parts = Path(file.path).parts
        if len(parts) >= 5 and parts[-3] == f"range-{NODE_RANGE_SIZE}" and parts[-2].isdigit():
            bucket = int(parts[-2])
        elif len(parts) == (3 if file.kind == "nodes" else 4) and (
            not file.row_count
            or (
                file.min_key is not None
                and file.max_key is not None
                and 1 <= file.min_key <= file.max_key <= NODE_RANGE_SIZE
            )
        ):
            bucket = 0
        else:
            return {}
        ranges[bucket] = file
    return ranges if len(ranges) == len(files) else {}


def _unchanged_label_groups(
    previous: tuple[NodeRecord, ...] | None, current: list[NodeRecord]
) -> set[str]:
    before: dict[str, list[int]] = {}
    after: dict[str, list[int]] = {}
    for node in previous or ():
        for label in node.labels:
            before.setdefault(label, []).append(node.node_id)
    for node in current:
        for label in node.labels:
            after.setdefault(label, []).append(node.node_id)
    return {label for label, ids in after.items() if before.get(label) == ids}


def _unchanged_edge_groups(
    previous: tuple[EdgeRecord, ...] | None,
    current: list[EdgeRecord],
) -> set[str]:
    before: dict[str, list[EdgeRecord]] = {}
    after: dict[str, list[EdgeRecord]] = {}
    for edge in previous or ():
        before.setdefault(edge.rel_type, []).append(edge)
    for edge in current:
        after.setdefault(edge.rel_type, []).append(edge)
    unchanged = set()
    for kind, records in after.items():
        old = before.get(kind)
        if old is None or old != records:
            continue
        if any(
            left is not right
            and property_codec.dumps(left.properties) != property_codec.dumps(right.properties)
            for left, right in zip(old, records, strict=True)
        ):
            continue
        unchanged.add(kind)
    return unchanged


def _unchanged_topology_groups(
    previous: tuple[EdgeRecord, ...] | None, current: list[EdgeRecord]
) -> set[str]:
    before: dict[str, list[tuple[int, int, int]]] = {}
    after: dict[str, list[tuple[int, int, int]]] = {}
    for edge in previous or ():
        before.setdefault(edge.rel_type, []).append((edge.edge_id, edge.src_id, edge.dst_id))
    for edge in current:
        after.setdefault(edge.rel_type, []).append((edge.edge_id, edge.src_id, edge.dst_id))
    return {kind for kind, records in after.items() if before.get(kind) == records}


def _adjacency_rows_by_type(
    edges: pa.Table, relationship_types: set[str]
) -> Generator[tuple[str, pa.Table], None, None]:
    """Group topology columns once so both directions can sort the same rows."""
    columns = ADJACENCY_BY_SOURCE_SCHEMA.names
    if len(relationship_types) == 1:
        yield next(iter(relationship_types)), edges.select(columns)
        return
    rows = edges.select([*columns, "rel_type"]).sort_by([("rel_type", "ascending")])
    kinds = rows["rel_type"]
    boundaries = pc.indices_nonzero(
        pc.not_equal(kinds.slice(0, len(kinds) - 1), kinds.slice(1))
    ).to_pylist()
    endpoints = rows.select(columns)
    start = 0
    for stop in [*(index + 1 for index in boundaries), rows.num_rows]:
        yield kinds[start].as_py(), endpoints.slice(start, stop - start)
        start = stop


def _sort_adjacency(table: pa.Table, column: str) -> pa.Table:
    other = "dst_id" if column == "src_id" else "src_id"
    return table.sort_by([(key, "ascending") for key in (column, other, "edge_id")])


def _segment_filename(rows: pa.Table, bucket: int, filename: str) -> str:
    """Identify identical adjacency blocks across immutable snapshots."""
    digest = hashlib.blake2b(digest_size=16)
    for column in rows.columns:
        digest.update(column.combine_chunks().to_numpy(zero_copy_only=True))
    return f"segment-{bucket:020d}-{digest.hexdigest()}-{filename}"


def _ordered_adjacency_files(
    reused: dict[str, list[DatasetFile]], updated: Iterable[DatasetFile]
) -> tuple[DatasetFile, ...]:
    files = [file for group in reused.values() for file in group]
    files.extend(updated)
    return tuple(sorted(files, key=lambda file: (PurePosixPath(file.path).parent.name, file.path)))


def _adjacency_topology_delta(
    before: pa.Table, after: pa.Table
) -> tuple[pa.Table, pa.Table] | None:
    """Match small appends or deletes. Other edits require a fresh adjacency index."""
    difference = after.num_rows - before.num_rows
    if not difference or abs(difference) > _MAX_INCREMENTAL_ADJACENCY_EDITS:
        return None
    columns = [*ADJACENCY_BY_SOURCE_SCHEMA.names, "rel_type"]
    old, new = before.select(columns), after.select(columns)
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


def _nodes_table(records: list[NodeRecord]) -> pa.Table:
    """Build the canonical node table written to the snapshot's primary Parquet dataset."""
    return pa.table(
        {
            "node_id": pa.array([record.node_id for record in records], type=pa.int64()),
            "labels": pa.array(
                [list(record.labels) for record in records],
                type=pa.list_(pa.string()),
            ),
            "properties_json": pa.array(
                [property_codec.dumps(record.properties) for record in records],
                type=pa.string(),
            ),
        },
        schema=NODE_SCHEMA,
    )


def _edges_table(records: list[EdgeRecord]) -> pa.Table:
    """Build the canonical edge table written to the snapshot's primary Parquet dataset."""
    return pa.table(
        {
            "edge_id": pa.array([record.edge_id for record in records], type=pa.int64()),
            "rel_type": pa.array([record.rel_type for record in records], type=pa.string()),
            "src_id": pa.array([record.src_id for record in records], type=pa.int64()),
            "dst_id": pa.array([record.dst_id for record in records], type=pa.int64()),
            "properties_json": pa.array(
                [property_codec.dumps(record.properties) for record in records],
                type=pa.string(),
            ),
        },
        schema=EDGE_SCHEMA,
    )


def _node_property_table(records: list[NodeRecord]) -> pa.Table:
    """Build the per-label property-columnar table used by the Arrow-first read path."""
    return _node_property_columns(
        pa.array([record.node_id for record in records], type=pa.int64()),
        [record.properties for record in records],
    )


def _node_property_columns(
    node_ids: pa.Array | pa.ChunkedArray, properties: list[dict[str, object]]
) -> pa.Table:
    """Encode node properties without constructing node records or copying their IDs."""
    property_names = sorted({key for row in properties for key in row})
    columns = [node_ids]
    fields = [
        pa.field(
            "node_id",
            pa.int64(),
            metadata={"grapharrow.encoding": "reserved-collision"}
            if "node_id" in property_names
            else None,
        )
    ]
    for property_name in property_names:
        if property_name == "node_id":
            continue
        values = [row.get(property_name) for row in properties]
        array = _property_column_array(values)
        columns.append(array)
        types = {type(value) for value in values if value is not None}
        encoding = "native" if len(types) <= 1 and types <= {str, bool, int, float} else "json"
        if types and types <= {int, float} and len(types) > 1:
            encoding = "lossy"
        fields.append(
            pa.field(property_name, array.type, metadata={"grapharrow.encoding": encoding})
        )
    return pa.Table.from_arrays(columns, schema=pa.schema(fields))


_EDGE_ENDPOINT_FIELDS = ("edge_id", "src_id", "dst_id")


def _edge_property_schema(records: list[EdgeRecord]) -> pa.Schema:
    """Choose one encoding per property over the entire relationship type."""
    observed: dict[str, set[type[object]]] = {}
    for record in records:
        for name, value in record.properties.items():
            kinds = observed.setdefault(name, set())
            if value is not None:
                kind = type(value)
                if kind is int and not -(2**63) <= cast(int, value) < 2**63:
                    kind = object
                kinds.add(kind)

    fields = [pa.field(name, pa.int64()) for name in _EDGE_ENDPOINT_FIELDS]
    native = {bool: pa.bool_(), int: pa.int64(), float: pa.float64(), str: pa.string()}
    for name in sorted(observed.keys() - set(_EDGE_ENDPOINT_FIELDS)):
        kinds = observed[name]
        if not kinds:
            fields.append(pa.field(name, pa.null()))
        elif len(kinds) == 1 and (kind := next(iter(kinds))) in native:
            fields.append(pa.field(name, native[kind]))
        else:
            fields.append(pa.field(name, pa.string(), metadata={"grapharrow.encoding": "json"}))
    return pa.schema(fields)


def _keeps_edge_projection_schema(records: list[EdgeRecord], schema: pa.Schema) -> bool:
    """Adding a record may widen the observed schema across every range of its type."""
    for field in list(_edge_property_schema(records))[len(_EDGE_ENDPOINT_FIELDS) :]:
        index = schema.get_field_index(field.name)
        if index < 0:
            return False
        previous = schema.field(index)
        if (
            not pa.types.is_null(field.type)
            and (previous.metadata or {}).get(b"grapharrow.encoding") != b"json"
            and not previous.equals(field, check_metadata=True)
        ):
            return False
    return True


def _edge_property_table(records: list[EdgeRecord], schema: pa.Schema) -> pa.Table:
    """Build one projected file with the shared relationship-type schema."""
    columns = [
        pa.array([record.edge_id for record in records], type=pa.int64()),
        pa.array([record.src_id for record in records], type=pa.int64()),
        pa.array([record.dst_id for record in records], type=pa.int64()),
    ]
    for field in list(schema)[len(_EDGE_ENDPOINT_FIELDS) :]:
        values = [record.properties.get(field.name) for record in records]
        if field.metadata:
            values = [
                property_codec.dumps(value) if value is not None else None for value in values
            ]
        columns.append(pa.array(values, type=field.type))
    return pa.Table.from_arrays(columns, schema=schema)


def _property_column_array(values: list[object]) -> pa.Array:
    """Choose a stable Arrow column type for one observed property across many records."""
    non_null = [value for value in values if value is not None]
    if not non_null:
        return pa.array(values, type=pa.null())
    if all(isinstance(value, bool) for value in non_null):
        return pa.array(values, type=pa.bool_())
    if all(isinstance(value, int) and not isinstance(value, bool) for value in non_null):
        return pa.array(values, type=pa.int64())
    if all(isinstance(value, int | float) and not isinstance(value, bool) for value in non_null):
        return pa.array(
            [float(cast(int | float, value)) if value is not None else None for value in values],
            type=pa.float64(),
        )
    if all(isinstance(value, str) for value in non_null):
        return pa.array(values, type=pa.string())
    return pa.array(
        [property_codec.dumps(value) if value is not None else None for value in values],
        type=pa.string(),
    )


def _label_from_node_property_file(dataset_file: DatasetFile) -> str | None:
    """Recover the label name encoded in a derived node-properties dataset path."""
    path = Path(dataset_file.path)
    if len(path.parts) < 3 or path.parts[0] != "derived" or path.parts[1] != "node_properties":
        return None
    return path.parts[2]


def _rel_type_from_edge_property_file(dataset_file: DatasetFile) -> str | None:
    """Recover the relationship type encoded in a derived edge-properties dataset path."""
    path = Path(dataset_file.path)
    if len(path.parts) < 3 or path.parts[0] != "derived" or path.parts[1] != "edge_properties":
        return None
    return path.parts[2]


def _dataset_file_for(
    *,
    path: str | Path,
    layout: DatabaseLayout,
    filesystem: FileSystemAdapter,
    kind: DatasetKind,
    row_count: int,
    min_key: int | None,
    max_key: int | None,
) -> DatasetFile:
    """Build the manifest entry for one freshly written dataset file, including checksum data."""
    return DatasetFile(
        path=layout.relative_path(path),
        row_count=row_count,
        kind=kind,
        checksum=_compute_sha256(path, filesystem=filesystem),
        checksum_algorithm="sha256",
        min_key=min_key,
        max_key=max_key,
    )


def _adjacency_rel_type_from_file(dataset_file: DatasetFile) -> str | None:
    """Extract the relationship type encoded in an adjacency derived-dataset path."""
    parts = PurePosixPath(dataset_file.path).parts
    if (
        "adjacency" not in parts
        or ("by_source" not in parts and "by_dest" not in parts)
        or len(parts) < 2
    ):
        return None
    return parts[-2]


def _files_covering_keys(
    files: tuple[DatasetFile, ...], keys: tuple[int, ...]
) -> Generator[DatasetFile, None, None]:
    for file in files:
        if file.min_key is None or file.max_key is None:
            yield file
            continue
        first = bisect_left(keys, file.min_key)
        if first < len(keys) and keys[first] <= file.max_key:
            yield file


__all__ = ["EdgeRecord", "GraphRepository", "NodeRecord", "PersistedGraph"]
