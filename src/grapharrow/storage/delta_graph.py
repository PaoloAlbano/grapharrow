"""Arrow graph reads derived from an immutable Delta table version."""

from __future__ import annotations

from bisect import bisect_left
from collections import defaultdict
from collections.abc import Callable, Generator, Iterable
from contextlib import AbstractContextManager, ExitStack
from dataclasses import dataclass
from functools import partial
from typing import Literal
from urllib.parse import quote, unquote

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]
import pyarrow.dataset as ds  # type: ignore[import-untyped]

from grapharrow.adapters.scan_filter import dataset_filter
from grapharrow.adapters.snapshot_tables import SnapshotTableCache
from grapharrow.core import property_codec
from grapharrow.core.errors import StorageError
from grapharrow.domain import DatasetFile, SnapshotId, SnapshotManifest
from grapharrow.domain.records import EdgeRecord, NodeRecord
from grapharrow.domain.scan import ScanPredicate
from grapharrow.domain.snapshot import DatasetKind
from grapharrow.repositories.graph import (
    _EDGE_ENDPOINT_FIELDS,
    ADJACENCY_BY_SOURCE_SCHEMA,
    EDGE_PROPERTY_PAYLOAD_SCHEMA,
    EDGE_SCHEMA,
    EDGE_TOPOLOGY_SCHEMA,
    NODE_LABEL_SCHEMA,
    NODE_RANGE_SIZE,
    NODE_SCHEMA,
    _edge_property_schema,
    _edge_property_table,
    _id_ranges,
    _node_property_columns,
    edge_records_from_table,
    node_records_from_table,
)
from grapharrow.storage.contracts import (
    MAX_SELECTIVE_ADJACENCY_SOURCES,
    EdgePropertySource,
    NodePropertyScan,
    TraversalAdjacency,
)

_EDGE_RANGE_GROUP_SIZE = 32
_MIN_GROUPED_EDGE_RANGES = 4 * _EDGE_RANGE_GROUP_SIZE
_EDGE_PROPERTY_COLUMNS = ["rel_type", "properties_json"]
_ENDPOINT_COLUMNS = ["src_id", "dst_id"]
_MAX_INDEXED_ENDPOINT_RANGES = 256
_ESTIMATED_TOPOLOGY_ROW_BYTES = 32
_ENDPOINT_RANGE_SAMPLE = 4


def dataset_ref(
    snapshot_id: SnapshotId, kind: DatasetKind, count: int, name: str = ""
) -> DatasetFile:
    """Identify a logical projection at one Delta version for the engine's caches."""
    return DatasetFile(
        path=f"delta/{snapshot_id.value}/{kind}/{quote(name, safe='')}",
        row_count=count,
        kind=kind,
    )


def _name(file: DatasetFile) -> str:
    return unquote(file.path.rsplit("/", 1)[1])


def _snapshot_id(file: DatasetFile) -> SnapshotId:
    return SnapshotId(int(file.path.split("/")[1]))


def _edge_partition(bucket: int) -> str:
    return f"edges-{bucket:020d}"


def _node_partition(bucket: int) -> str:
    # Keep the original partition name for the first range.
    return "nodes" if bucket == 0 else f"nodes-{bucket:020d}"


def _contains_endpoint(table: pa.Table, column: str, node_ids: tuple[int, ...]) -> bool:
    values = table[column].chunk(0).values.to_numpy(zero_copy_only=True)
    for node_id in node_ids:
        index = bisect_left(values, node_id)
        if index != len(values) and values[index] == node_id:
            return True
    return False


@dataclass(frozen=True, slots=True)
class DeltaEdgeRange:
    partition: str
    files: tuple[DatasetFile, ...]
    width: int
    source_bounds: tuple[int, int] | None = None
    destination_bounds: tuple[int, int] | None = None


class DeltaGraphStore:
    """Read canonical rows and derive projections from that same captured version."""

    node_property_scans_materialized = True

    def __init__(
        self,
        read_partition: Callable[[SnapshotId, str, list[str], object], pa.Table],
        *,
        edge_ranges: Callable[[SnapshotId], tuple[DeltaEdgeRange, ...]],
        read_edge_partitions: Callable[[SnapshotId, tuple[str, ...], object, int], pa.Table],
        node_partitions: Callable[[SnapshotId], dict[str, tuple[DatasetFile, ...]]],
        read_node_range: Callable[[SnapshotId, str, list[str], object], pa.Table],
        snapshot_tables: SnapshotTableCache,
        filter_pushdown_enabled: bool,
    ) -> None:
        self._read_partition = read_partition
        self._edge_ranges = edge_ranges
        self._read_edge_partitions = read_edge_partitions
        self._node_partitions = node_partitions
        self._read_node_range = read_node_range
        self._snapshot_tables = snapshot_tables
        self._filter_pushdown_enabled = filter_pushdown_enabled

    def node_cache_files(self, files: tuple[DatasetFile, ...]) -> tuple[DatasetFile, ...]:
        if not files:
            return ()
        ref = files[0]
        active = tuple(
            item for group in self._node_partitions(_snapshot_id(ref)).values() for item in group
        )
        if not active:
            return files
        if ref.kind == "node_properties":
            return _label_projection_files(active, _name(ref))
        return active

    def load_node_table(self, files: tuple[DatasetFile, ...]) -> pa.Table:
        if not files:
            return NODE_SCHEMA.empty_table()
        return (
            self._read_partition(_snapshot_id(files[0]), "nodes", NODE_SCHEMA.names, None)
            .cast(NODE_SCHEMA)
            .sort_by([("node_id", "ascending")])
        )

    def edge_cache_files(self, files: tuple[DatasetFile, ...]) -> tuple[DatasetFile, ...]:
        if not files:
            return ()
        ranges = self._edge_ranges(_snapshot_id(files[0]))
        physical = tuple(file for item in ranges for file in item.files)
        if physical and sum(file.row_count for file in physical) == files[0].row_count:
            return physical
        return files

    def load_edge_table(
        self, files: tuple[DatasetFile, ...], *, topology_only: bool = False
    ) -> pa.Table:
        schema = EDGE_TOPOLOGY_SCHEMA if topology_only else EDGE_SCHEMA
        if not files:
            return schema.empty_table()
        snapshot_id = _snapshot_id(files[0])
        ranges = self._edge_ranges(snapshot_id)
        if not ranges:
            return self._edge_rows(files[0], schema)
        if len(ranges) < _MIN_GROUPED_EDGE_RANGES or not self._snapshot_tables.max_bytes:
            return self._load_edge_ranges(snapshot_id, ranges, schema)
        with ExitStack() as leases:
            blocks = []
            for start in range(0, len(ranges), _EDGE_RANGE_GROUP_SIZE):
                group = ranges[start : start + _EDGE_RANGE_GROUP_SIZE]
                key = tuple(physical for item in group for physical in item.files)
                blocks.append(
                    leases.enter_context(
                        self._snapshot_tables.borrow(
                            (
                                "edge_topology_range_group"
                                if topology_only
                                else "edge_range_group",
                                key,
                            ),
                            partial(self._load_edge_ranges, snapshot_id, group, schema),
                        )
                    )
                )
            return pa.concat_tables(blocks)

    def _load_edge_ranges(
        self, snapshot_id: SnapshotId, ranges: tuple[DeltaEdgeRange, ...], schema: pa.Schema
    ) -> pa.Table:
        with ExitStack() as leases:
            return pa.concat_tables(
                [
                    leases.enter_context(self._borrow_edge_range(snapshot_id, item, schema))
                    for item in ranges
                ]
            )

    def load_edge_property_payloads(
        self, files: tuple[DatasetFile, ...], edge_ids: set[int]
    ) -> pa.Table:
        if not edge_ids or not files:
            return EDGE_PROPERTY_PAYLOAD_SCHEMA.empty_table()
        snapshot_id = _snapshot_id(files[0])
        ranges = self._edge_ranges(snapshot_id)
        parts = {}
        requested: dict[str, list[int]] = defaultdict(list)
        if ranges:
            width = ranges[0].width
            parts = {item.partition: item.files for item in ranges}
            for edge_id in sorted(edge_ids):
                requested[_edge_partition((edge_id - 1) // width)].append(edge_id)
        else:
            parts["edges"] = files
            requested["edges"] = sorted(edge_ids)

        columns = EDGE_PROPERTY_PAYLOAD_SCHEMA.names
        tables = []
        for kind, ids in requested.items():
            physical = parts.get(kind)
            if not physical:
                raise StorageError("The selected edges are missing from their pinned range.")
            # Key the selection by immutable files so a later unrelated commit can reuse it.
            suffix = ",".join(map(str, ids))
            key = tuple(
                DatasetFile(f"{file.path}#{suffix}", file.row_count, file.kind) for file in physical
            )
            expression = ds.field("edge_id").isin(ids)
            with self._snapshot_tables.borrow(
                ("edge_property_payloads", key),
                partial(self._read_partition, snapshot_id, kind, columns, expression),
            ) as table:
                tables.append(table.cast(EDGE_PROPERTY_PAYLOAD_SCHEMA))
        return pa.concat_tables(tables)

    def edge_property_sources(
        self, files: tuple[DatasetFile, ...]
    ) -> Iterable[EdgePropertySource] | None:
        if not files:
            return ()
        snapshot_id = _snapshot_id(files[0])
        ranges = self._edge_ranges(snapshot_id)
        if not ranges:
            return None
        return (
            (item.files, partial(self._read_range_properties, snapshot_id, item)) for item in ranges
        )

    def _read_range_properties(self, snapshot_id: SnapshotId, item: DeltaEdgeRange) -> pa.Table:
        cached = self._snapshot_tables.project_cached(
            ("edge_range", item.files), _EDGE_PROPERTY_COLUMNS
        )
        if cached is not None:
            return cached
        return self._read_partition(snapshot_id, item.partition, _EDGE_PROPERTY_COLUMNS, None)

    def _borrow_edge_range(
        self, snapshot_id: SnapshotId, item: DeltaEdgeRange, schema: pa.Schema = EDGE_SCHEMA
    ) -> AbstractContextManager[pa.Table]:
        topology_only = schema == EDGE_TOPOLOGY_SCHEMA

        def load() -> pa.Table:
            if topology_only:
                cached = self._snapshot_tables.project_cached(
                    ("edge_range", item.files), schema.names
                )
                if cached is not None:
                    return cached
            return (
                self._read_partition(snapshot_id, item.partition, schema.names, None)
                .cast(schema)
                .sort_by([("edge_id", "ascending")])
            )

        return self._snapshot_tables.borrow(
            ("edge_topology_range" if topology_only else "edge_range", item.files), load
        )

    def _edge_rows(self, file: DatasetFile, schema: pa.Schema) -> pa.Table:
        rel_type = _name(file)
        return (
            self._read_partition(
                _snapshot_id(file),
                "edges",
                schema.names,
                ds.field("rel_type") == rel_type if rel_type else None,
            )
            .cast(schema)
            .sort_by([("edge_id", "ascending")])
        )

    @staticmethod
    def relationship_types(snapshot: SnapshotManifest) -> tuple[str, ...]:
        """Get observed relationship types from the captured graph metadata."""
        return tuple(_name(file) for file in snapshot.adjacency_by_source)

    def has_relationship_type(self, snapshot: SnapshotManifest, rel_type: str) -> bool:
        return rel_type in self.relationship_types(snapshot)

    def prepare_traversal_adjacency(
        self, snapshot: SnapshotManifest, rel_type: str, *, incoming: bool, max_rows: int
    ) -> TraversalAdjacency | None:
        """Reuse a bounded group of physical ranges across hops of one pinned traversal."""
        if not self.has_complete_adjacency(snapshot, rel_type, incoming=incoming):
            return None
        column = "dst_id" if incoming else "src_id"
        selective = partial(
            self.select_adjacency,
            snapshot,
            rel_type,
            columns=(column,),
            max_rows=max_rows,
            canonical_order=False,
        )
        if not self._filter_pushdown_enabled or not self._snapshot_tables.max_bytes:
            return TraversalAdjacency(selective)
        ranges = self._edge_ranges(snapshot.snapshot_id)
        if not ranges:
            return TraversalAdjacency(selective)
        # A decoded topology row holds three int64 values and a type string.
        # Bound the working set by both the graph size and the shared cache.
        row_budget = min(
            sum(file.row_count for item in ranges for file in item.files) // 2,
            self._snapshot_tables.max_bytes // (2 * _ESTIMATED_TOPOLOGY_ROW_BYTES),
        )
        loaded: dict[str, pa.Table] = {}
        loaded_rows = 0

        def select(node_ids: tuple[int, ...]) -> pa.Table | None:
            nonlocal loaded_rows
            if not loaded and len(node_ids) <= MAX_SELECTIVE_ADJACENCY_SOURCES:
                return selective(node_ids)
            pruned = _prune_endpoint_ranges(ranges, node_ids, (column,), row_budget=max_rows)
            if pruned is None:
                return None
            if not pruned:
                return ADJACENCY_BY_SOURCE_SCHEMA.empty_table()
            missing = [item for item in pruned if item.partition not in loaded]
            counts = [file.row_count for item in missing for file in item.files]
            new_rows = sum(counts)
            if not loaded and new_rows <= max_rows:
                return selective(node_ids)
            if (
                any(count <= 0 for count in counts)
                or loaded_rows + new_rows > row_budget
                or len(loaded) + len(missing) > _MAX_INDEXED_ENDPOINT_RANGES
            ):
                return None
            for item in missing:
                with self._borrow_edge_range(
                    snapshot.snapshot_id, item, EDGE_TOPOLOGY_SCHEMA
                ) as table:
                    loaded[item.partition] = table
            loaded_rows += new_rows
            topology = pa.concat_tables([loaded[item.partition] for item in pruned])
            mask = pc.and_(
                pc.equal(topology["rel_type"], rel_type),
                pc.is_in(topology[column], value_set=pa.array(node_ids, type=pa.int64())),
            )
            if (pc.sum(mask).as_py() or 0) > max_rows:
                return None
            return topology.select(ADJACENCY_BY_SOURCE_SCHEMA.names).filter(mask)

        return TraversalAdjacency(select)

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
        """Read matching immutable ranges for a small ANA frontier."""
        schema = ADJACENCY_BY_SOURCE_SCHEMA
        if not self.has_relationship_type(snapshot, rel_type):
            return None
        if not node_ids:
            return schema.empty_table()
        ranges = self._edge_ranges(snapshot.snapshot_id)
        if not self._filter_pushdown_enabled or not ranges:
            return None
        if (
            self._snapshot_tables.project_cached(("edge_topology", snapshot.edges), schema.names)
            is not None
        ):
            return None
        # Unordered Cypher projections can use a grouped scan. Canonical-order
        # callers keep the per-range cache so they can reuse unchanged ranges.
        pruned = (
            None
            if canonical_order
            else _prune_endpoint_ranges(ranges, node_ids, columns, row_budget=max_rows)
        )
        if not canonical_order and len(node_ids) > MAX_SELECTIVE_ADJACENCY_SOURCES:
            # Continue a wide traversal only when statistics bound the physical
            # rows read. Otherwise use the caller's full adjacency scan once.
            if pruned is None:
                return None
            counts = [file.row_count for item in pruned for file in item.files]
            if any(count <= 0 for count in counts) or sum(counts) > max_rows:
                return None
        expression = ds.field(columns[0]).isin(node_ids)
        if len(columns) == 2:
            expression = expression | ds.field(columns[1]).isin(node_ids)
        expression = (ds.field("rel_type") == rel_type) & expression
        # Key reusable reads by the immutable files and the complete selection.
        suffix = "/".join((quote(rel_type, safe=""), *columns, ",".join(map(str, node_ids))))
        if pruned is not None:
            if not pruned:
                return schema.empty_table()
            key = tuple(
                DatasetFile(f"{file.path}#{suffix}/{max_rows}", file.row_count, file.kind)
                for item in pruned
                for file in item.files
            )
            with self._snapshot_tables.borrow(
                ("edge_range_neighbors", key),
                partial(
                    self._read_edge_partitions,
                    snapshot.snapshot_id,
                    tuple(item.partition for item in pruned),
                    expression,
                    max_rows + 1,
                ),
            ) as rows:
                candidates = rows.cast(schema)
            if candidates.num_rows > max_rows:
                return None
            return candidates

        if not 1 < len(ranges) <= _MAX_INDEXED_ENDPOINT_RANGES:
            return None
        rows_per_range = [sum(file.row_count for file in item.files) for item in ranges]
        # Each distinct endpoint takes at most eight bytes. Reserve half of
        # the shared cache for the node and edge tables used by other tools.
        estimate = 16 * sum(rows_per_range) + sum(2048 + 512 * len(item.files) for item in ranges)
        if any(rows <= 0 for rows in rows_per_range) or estimate > (
            self._snapshot_tables.max_bytes // 2
        ):
            return None
        selected = []
        for i, item in enumerate(ranges, start=1):
            with self._snapshot_tables.borrow(
                ("edge_range_endpoints", item.files),
                partial(self._load_range_endpoints, snapshot.snapshot_id, item),
            ) as endpoints:
                if any(_contains_endpoint(endpoints, column, node_ids) for column in columns):
                    selected.append(item)
            # A frontier present in every sampled range is likely to be
            # cheaper to scan once, especially with a cold index.
            if i == len(selected) == _ENDPOINT_RANGE_SAMPLE or 2 * len(selected) > len(ranges):
                return None
        tables = []
        matched = 0
        for item in selected:
            key = tuple(
                DatasetFile(f"{file.path}#{suffix}", file.row_count, file.kind)
                for file in item.files
            )
            with self._snapshot_tables.borrow(
                ("edge_range_neighbors", key),
                partial(
                    self._read_partition,
                    snapshot.snapshot_id,
                    item.partition,
                    schema.names,
                    expression,
                ),
            ) as rows:
                table = rows.cast(schema)
            matched += table.num_rows
            if matched > max_rows:
                return None
            if table.num_rows:
                tables.append(table)
        if not tables:
            return schema.empty_table()
        candidates = pa.concat_tables(tables)
        return candidates.sort_by("edge_id") if canonical_order else candidates

    def _load_range_endpoints(self, snapshot_id: SnapshotId, item: DeltaEdgeRange) -> pa.Table:
        cached = self._snapshot_tables.project_cached(
            ("edge_topology_range", item.files), _ENDPOINT_COLUMNS
        )
        if cached is None:
            cached = self._read_partition(snapshot_id, item.partition, _ENDPOINT_COLUMNS, None)
        columns = []
        for name in _ENDPOINT_COLUMNS:
            distinct = pc.drop_null(pc.unique(cached[name]))
            sorted_ids = pc.take(distinct, pc.sort_indices(distinct))
            columns.append(pa.ListArray.from_arrays([0, len(sorted_ids)], sorted_ids))
        return pa.Table.from_arrays(columns, names=_ENDPOINT_COLUMNS)

    def _nodes_for_label(
        self, file: DatasetFile, columns: list[str], partition: str | None = None
    ) -> pa.Table:
        read = self._read_node_range if partition is not None else self._read_partition
        nodes = read(_snapshot_id(file), partition or "nodes", columns, None)
        return _select_node_label(nodes, _name(file))

    def load_node_label_table(self, files: tuple[DatasetFile, ...]) -> pa.Table:
        tables = [
            self._nodes_for_label(file, ["node_id", "labels"]).select(["node_id"]) for file in files
        ]
        return pa.concat_tables(tables) if tables else NODE_LABEL_SCHEMA.empty_table()

    @staticmethod
    def adjacency_files(
        files: tuple[DatasetFile, ...], *, rel_type: str
    ) -> tuple[DatasetFile, ...]:
        return tuple(file for file in files if _name(file) == rel_type)

    @staticmethod
    def has_complete_adjacency(
        snapshot: SnapshotManifest, rel_type: str, *, incoming: bool
    ) -> bool:
        files = snapshot.adjacency_by_dest if incoming else snapshot.adjacency_by_source
        return (
            sum(file.row_count for file in files) == sum(file.row_count for file in snapshot.edges)
            and any(_name(file) == rel_type for file in files)
            and not any(_name(file) == f"`{rel_type}`" for file in files)
        )

    @staticmethod
    def relationship_type_counts(snapshot: SnapshotManifest) -> dict[str, int]:
        return {_name(file): file.row_count for file in snapshot.adjacency_by_source}

    def load_adjacency_by_source_table(
        self, files: tuple[DatasetFile, ...], *, predicates: tuple[ScanPredicate, ...] = ()
    ) -> pa.Table:
        return self._load_adjacency(files, predicates, endpoint="src_id")

    def load_adjacency_by_dest_table(
        self, files: tuple[DatasetFile, ...], *, predicates: tuple[ScanPredicate, ...] = ()
    ) -> pa.Table:
        return self._load_adjacency(files, predicates, endpoint="dst_id")

    def _load_adjacency(
        self,
        files: tuple[DatasetFile, ...],
        predicates: tuple[ScanPredicate, ...],
        *,
        endpoint: str,
    ) -> pa.Table:
        if predicates:
            return self._scan_adjacency(files, predicates, endpoint=endpoint)
        if len(files) == 1 and self._snapshot_tables.max_bytes:
            snapshot_id = _snapshot_id(files[0])
            ranges = self._edge_ranges(snapshot_id)
            if ranges and all(part.row_count > 0 for item in ranges for part in item.files):
                physical = tuple(part for item in ranges for part in item.files)
                projection = (endpoint, _name(files[0]), str(ranges[0].width))
                with self._snapshot_tables.borrow(
                    ("delta_adjacency", physical, projection),
                    partial(self._assemble_adjacency, files, ranges, physical, projection),
                ) as table:
                    return table
        # Unpartitioned databases still share scans by logical snapshot.
        direction: Literal["adjacency_by_source", "adjacency_by_dest"] = (
            "adjacency_by_source" if endpoint == "src_id" else "adjacency_by_dest"
        )
        with self._snapshot_tables.borrow(
            (direction, files), partial(self._scan_adjacency, files, (), endpoint=endpoint)
        ) as table:
            return table

    def _assemble_adjacency(
        self,
        files: tuple[DatasetFile, ...],
        ranges: tuple[DeltaEdgeRange, ...],
        physical: tuple[DatasetFile, ...],
        projection: tuple[str, ...],
    ) -> pa.Table:
        """Reuse only complete, unchanged edge-ID ranges from a prior sorted scan."""
        endpoint, rel_type, _ = projection
        cached = self._snapshot_tables.cached_adjacency_prefix(physical, projection)
        if cached is None:
            return self._scan_adjacency(files, (), endpoint=endpoint)
        previous, common, complete = cached
        covered = 0
        for index, item in enumerate(ranges):
            if covered + len(item.files) > common:
                remaining = ranges[index:]
                break
            covered += len(item.files)
        else:
            return self._scan_adjacency(files, (), endpoint=endpoint)
        if not covered:
            return self._scan_adjacency(files, (), endpoint=endpoint)
        # A rewritten tail may delete edges or change their endpoints. Discard
        # its old rows before adding the current version of the entire range.
        if not complete or covered != common:
            first = remaining[0]
            cutoff = int(first.partition.removeprefix("edges-")) * first.width
            previous = previous.filter(pc.less_equal(previous["edge_id"], cutoff))
        tail = self._read_edge_partitions(
            _snapshot_id(files[0]),
            tuple(part.partition for part in remaining),
            ds.field("rel_type") == rel_type,
            sum(part.row_count for part in physical[covered:]),
        ).cast(ADJACENCY_BY_SOURCE_SCHEMA)
        if previous.num_rows + tail.num_rows != files[0].row_count:
            return self._scan_adjacency(files, (), endpoint=endpoint)
        if not tail.num_rows:
            return previous
        return pa.concat_tables([previous, tail]).sort_by(
            [(endpoint, "ascending"), ("edge_id", "ascending")]
        )

    def _scan_adjacency(
        self,
        files: tuple[DatasetFile, ...],
        predicates: tuple[ScanPredicate, ...],
        *,
        endpoint: str,
    ) -> pa.Table:
        schema = ADJACENCY_BY_SOURCE_SCHEMA
        expression = dataset_filter(schema, predicates) if self._filter_pushdown_enabled else None
        tables = []
        for file in files:
            selected = ds.field("rel_type") == _name(file)
            if expression is not None:
                selected = selected & expression
            table = self._read_partition(_snapshot_id(file), "edges", schema.names, selected).cast(
                schema
            )
            tables.append(table)
        if not tables:
            return schema.empty_table()
        return pa.concat_tables(tables).sort_by([(endpoint, "ascending"), ("edge_id", "ascending")])

    @staticmethod
    def node_property_files(
        files: tuple[DatasetFile, ...], *, label: str
    ) -> tuple[DatasetFile, ...]:
        return tuple(file for file in files if _name(file) == label)

    @staticmethod
    def group_node_property_files(
        files: tuple[DatasetFile, ...],
    ) -> dict[str, tuple[DatasetFile, ...]]:
        return {_name(file): (file,) for file in files}

    def load_node_property_projection(
        self, files: tuple[DatasetFile, ...], *, label: str, columns: list[str] | None = None
    ) -> pa.Table:
        selected = self.node_property_files(files, label=label)
        if not selected:
            return pa.table({})
        ref = selected[0]
        canonical = None
        if self._snapshot_tables.max_bytes:
            partitions = self._node_partitions(_snapshot_id(ref))
            active_files = tuple(file for files in partitions.values() for file in files)
            canonical = self._snapshot_tables.project_cached(
                ("nodes", active_files), NODE_SCHEMA.names
            )
            if len(partitions) > 1:
                cached_ranges = (
                    {
                        _node_partition(bucket): rows
                        for bucket, rows in _id_ranges(canonical, "node_id", NODE_RANGE_SIZE)
                    }
                    if canonical is not None
                    else {}
                )
                try:
                    with ExitStack() as leases:
                        ranges = []
                        for partition, files in partitions.items():
                            key = _label_projection_files(files, label)
                            load = partial(
                                self._load_node_property_range,
                                ref,
                                partition,
                                cached_ranges.get(partition),
                            )
                            if columns is not None:
                                cached = self._snapshot_tables.project_cached(
                                    ("node_range_properties", key)
                                )
                                if cached is not None:
                                    ranges.append(cached)
                                    continue
                                lease = self._snapshot_tables.borrow(
                                    ("node_property_columns", key, tuple(columns)),
                                    partial(load, columns=columns),
                                )
                            else:
                                lease = self._snapshot_tables.borrow(
                                    ("node_range_properties", key), load
                                )
                            ranges.append(leases.enter_context(lease))
                        combined = _combine_node_property_ranges(ranges)
                        if combined is not None:
                            return combined
                except (OverflowError, pa.ArrowInvalid):
                    # The whole-label encoder can preserve values that require
                    # a different type when observed across all partitions.
                    pass
        nodes = (
            self._nodes_for_label(ref, NODE_SCHEMA.names)
            if canonical is None
            else _select_node_label(canonical, label)
        )
        return _project_node_properties(nodes, columns)

    def _load_node_property_range(
        self,
        ref: DatasetFile,
        partition: str,
        canonical: pa.Table | None,
        *,
        columns: list[str] | None = None,
    ) -> pa.Table:
        nodes = (
            self._nodes_for_label(ref, NODE_SCHEMA.names, partition)
            if canonical is None
            else _select_node_label(canonical, _name(ref))
        )
        return _project_node_properties(nodes, columns)

    def load_node_property_table(
        self,
        files: tuple[DatasetFile, ...],
        *,
        label: str,
        columns: list[str] | None = None,
        predicates: tuple[ScanPredicate, ...] = (),
    ) -> pa.Table:
        selected = self.node_property_files(files, label=label)
        if not selected:
            return pa.table({})
        key = self.node_cache_files(selected)
        if columns is not None and not predicates:
            full = self._snapshot_tables.project_cached(("node_properties", key))
            if full is not None:
                return self._select(full, columns, predicates)
            with self._snapshot_tables.borrow(
                ("node_property_columns", key, tuple(columns)),
                partial(self.load_node_property_projection, selected, label=label, columns=columns),
            ) as table:
                return self._select(table, columns, predicates)
        with self._snapshot_tables.borrow(
            ("node_properties", key),
            partial(self.load_node_property_projection, selected, label=label),
        ) as table:
            return self._select(table, columns, predicates)

    def iter_node_property_batches(
        self,
        files: tuple[DatasetFile, ...],
        *,
        label: str,
        columns: list[str],
        predicates: tuple[ScanPredicate, ...] = (),
        batch_size: int = 65536,
    ) -> Generator[pa.RecordBatch, None, None]:
        table = self.load_node_property_table(
            files, label=label, columns=columns, predicates=predicates
        )
        yield from table.to_batches(max_chunksize=batch_size)

    def load_node_property_schema(self, files: tuple[DatasetFile, ...], *, label: str) -> pa.Schema:
        return self.load_node_property_table(files, label=label).schema

    def prepare_node_property_scan(
        self, files: tuple[DatasetFile, ...], *, label: str
    ) -> tuple[pa.Schema, NodePropertyScan | None]:
        table = self.load_node_property_table(files, label=label)
        return table.schema, partial(self._select, table) if table.num_columns else None

    def load_edge_property_table(
        self,
        files: tuple[DatasetFile, ...],
        *,
        rel_type: str,
        columns: list[str] | None = None,
        predicates: tuple[ScanPredicate, ...] = (),
    ) -> pa.Table:
        selected = self.adjacency_files(files, rel_type=rel_type)
        if not selected:
            return pa.table({})
        endpoints = ADJACENCY_BY_SOURCE_SCHEMA.names
        if (
            columns is not None
            and all(column in endpoints for column in columns)
            and all(predicate.column in endpoints for predicate in predicates)
        ):
            with self._snapshot_tables.borrow(
                ("edge_endpoints", selected),
                partial(self._edge_rows, selected[0], ADJACENCY_BY_SOURCE_SCHEMA),
            ) as table:
                return self._select(table, columns, predicates)
        # ID-keyed lookups do not need a full relationship projection. Reuse
        # one if available, otherwise build just the requested property fields.
        if columns is not None and not predicates and not set(endpoints).issubset(columns):
            full = self._snapshot_tables.project_cached(("edge_properties", selected))
            if full is not None:
                return self._select(full, columns, predicates)
            with self._snapshot_tables.borrow(
                ("edge_property_columns", selected, tuple(columns)),
                partial(self._load_edge_property_projection, selected[0], columns),
            ) as table:
                return self._select(table, columns, predicates)
        with self._snapshot_tables.borrow(
            ("edge_properties", selected),
            partial(self._load_edge_property_projection, selected[0]),
        ) as table:
            return self._select(table, columns, predicates)

    def _load_edge_property_projection(
        self, file: DatasetFile, columns: list[str] | None = None
    ) -> pa.Table:
        snapshot_id, rel_type = _snapshot_id(file), _name(file)
        ranges = self._edge_ranges(snapshot_id)
        if ranges:
            keys = [_edge_projection_files(item.files, rel_type) for item in ranges]
            # Keep a previously materialized full projection reusable by Cypher
            # after an append. Only the changed ranges need to be rebuilt.
            if columns is not None and any(
                self._snapshot_tables.project_cached(("edge_range_properties", key)) is not None
                for key in keys
            ):
                columns = None
            with ExitStack() as leases:
                tables = [
                    leases.enter_context(
                        self._borrow_range_projection(snapshot_id, item, rel_type, key, columns)
                    )
                    for item, key in zip(ranges, keys, strict=True)
                ]
                return _merge_edge_projections([table for table in tables if table.num_rows])
        return _edge_projection(self._edge_rows(file, EDGE_SCHEMA), columns)

    def _borrow_range_projection(
        self,
        snapshot_id: SnapshotId,
        item: DeltaEdgeRange,
        rel_type: str,
        files: tuple[DatasetFile, ...],
        columns: list[str] | None = None,
    ) -> AbstractContextManager[pa.Table]:
        def load() -> pa.Table:
            with self._borrow_edge_range(snapshot_id, item) as edges:
                rows = edges.filter(pc.equal(edges["rel_type"], rel_type))
                return _edge_projection(rows, columns)

        if columns is not None:
            return self._snapshot_tables.borrow(
                ("edge_property_columns", files, tuple(columns)), load
            )
        return self._snapshot_tables.borrow(("edge_range_properties", files), load)

    def _select(
        self, table: pa.Table, columns: list[str] | None, predicates: tuple[ScanPredicate, ...]
    ) -> pa.Table:
        expression = (
            dataset_filter(table.schema, predicates) if self._filter_pushdown_enabled else None
        )
        if columns is None and expression is None:
            return table
        dataset = ds.dataset(table)
        try:
            return dataset.to_table(columns=columns, filter=expression)
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
            if expression is None:
                raise
            return dataset.to_table(columns=columns)

    def load_nodes(self, files: tuple[DatasetFile, ...]) -> list[NodeRecord]:
        return node_records_from_table(self.load_node_table(files))

    def load_edges(self, files: tuple[DatasetFile, ...]) -> list[EdgeRecord]:
        return edge_records_from_table(self.load_edge_table(files))

    node_records_from_table = staticmethod(node_records_from_table)
    edge_records_from_table = staticmethod(edge_records_from_table)


def _edge_projection_files(
    files: tuple[DatasetFile, ...], rel_type: str
) -> tuple[DatasetFile, ...]:
    suffix = quote(rel_type, safe="")
    return tuple(DatasetFile(f"{file.path}#{suffix}", file.row_count, file.kind) for file in files)


def _label_projection_files(files: tuple[DatasetFile, ...], label: str) -> tuple[DatasetFile, ...]:
    suffix = quote(label, safe="")
    return tuple(
        DatasetFile(f"{item.path}#{suffix}", item.row_count, "node_properties") for item in files
    )


def _prune_endpoint_ranges(
    ranges: tuple[DeltaEdgeRange, ...],
    node_ids: tuple[int, ...],
    columns: tuple[str, ...],
    *,
    row_budget: int,
) -> tuple[DeltaEdgeRange, ...] | None:
    ids = sorted(node_ids)
    selected = []
    for item in ranges:
        for column in columns:
            bounds = item.source_bounds if column == "src_id" else item.destination_bounds
            if bounds is None:
                return None
            first = bisect_left(ids, bounds[0])
            if first < len(ids) and ids[first] <= bounds[1]:
                selected.append(item)
                break
    if len(ranges) > 1 and len(selected) * 2 > len(ranges):
        # A small scan of endpoint columns can cost less than building range
        # indexes and falling back to the full graph for a dispersed frontier.
        if (
            len(selected) > _MAX_INDEXED_ENDPOINT_RANGES
            or sum(file.row_count for item in selected for file in item.files) > row_budget
        ):
            return None
    return tuple(selected)


def _select_node_label(nodes: pa.Table, label: str) -> pa.Table:
    labels = nodes["labels"].combine_chunks()
    indices = pc.list_parent_indices(labels)
    matches = pc.equal(pc.list_flatten(labels), label)
    positions = pc.unique(indices.filter(matches))
    return nodes.take(positions).sort_by([("node_id", "ascending")])


def _project_node_properties(nodes: pa.Table, columns: list[str] | None = None) -> pa.Table:
    properties = [
        property_codec.loads_property_map(payload)
        for payload in nodes["properties_json"].to_pylist()
    ]
    return _node_property_columns(
        nodes["node_id"], properties, requested=set(columns) if columns is not None else None
    )


def _combine_node_property_ranges(ranges: list[pa.Table]) -> pa.Table | None:
    """Share range buffers when their non-null types and encodings agree."""
    fields: dict[str, pa.Field] = {}
    for table in ranges:
        for field in table.schema:
            old = fields.get(field.name)
            if old is None or pa.types.is_null(old.type):
                fields[field.name] = field
            elif field.name == "node_id":
                if field.metadata:
                    fields[field.name] = field
            elif not pa.types.is_null(field.type) and not old.equals(field, check_metadata=True):
                return None

    identity = fields.pop("node_id")
    schema = pa.schema([identity, *(fields[name] for name in sorted(fields))])
    return pa.concat_tables(
        [
            table
            if table.schema.equals(schema, check_metadata=True)
            else pa.Table.from_arrays(
                [
                    table[field.name]
                    if field.name in table.column_names and table[field.name].type == field.type
                    else pa.nulls(table.num_rows, type=field.type)
                    for field in schema
                ],
                schema=schema,
            )
            for table in ranges
        ]
    )


def _edge_projection(table: pa.Table, columns: list[str] | None = None) -> pa.Table:
    records = edge_records_from_table(table)
    schema = _edge_property_schema(
        records, properties=set(columns) if columns is not None else None
    )
    return _edge_property_table(records, schema)


def _merge_edge_projections(tables: list[pa.Table]) -> pa.Table:
    if not tables:
        return _edge_projection(EDGE_SCHEMA.empty_table())
    endpoints = list(tables[0].schema)[: len(_EDGE_ENDPOINT_FIELDS)]
    properties: dict[str, pa.Field] = {}
    for table in tables:
        for field in list(table.schema)[len(endpoints) :]:
            previous = properties.get(field.name)
            if previous is None or pa.types.is_null(previous.type):
                properties[field.name] = field
            elif not pa.types.is_null(field.type) and not previous.equals(
                field, check_metadata=True
            ):
                properties[field.name] = pa.field(
                    field.name, pa.string(), metadata={"grapharrow.encoding": "json"}
                )
    schema = pa.schema([*endpoints, *(properties[name] for name in sorted(properties))])
    return pa.concat_tables([_align_edge_projection(table, schema) for table in tables])


def _align_edge_projection(table: pa.Table, schema: pa.Schema) -> pa.Table:
    if table.schema.equals(schema, check_metadata=True):
        return table
    arrays = []
    for target in schema:
        index = table.schema.get_field_index(target.name)
        if index == -1 or pa.types.is_null(table.schema.field(index).type):
            arrays.append(pa.nulls(table.num_rows, type=target.type))
            continue
        source = table.schema.field(index)
        column = table.column(index)
        if target.metadata and not source.metadata:
            column = pa.array(
                [
                    property_codec.dumps(value) if value is not None else None
                    for value in column.to_pylist()
                ],
                type=target.type,
            )
        arrays.append(column)
    return pa.Table.from_arrays(arrays, schema=schema)
