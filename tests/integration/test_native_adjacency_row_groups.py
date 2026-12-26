"""Verify Native adjacency layout and adaptive reads through published snapshots."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from grapharrow.app import GraphArrowApplication, build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.domain import DatasetFile
from grapharrow.domain.scan import ScanPredicate
from grapharrow.repositories.graph import NODE_RANGE_SIZE

pytestmark = pytest.mark.integration
ROWS_PER_GROUP = 16_384


def _index_groups(root: Path, file: DatasetFile) -> list[int]:
    metadata = pq.read_metadata(root / file.path)
    return [metadata.row_group(index).num_rows for index in range(metadata.num_row_groups)]


def _link_table(sources: list[int], targets: list[int]) -> pa.Table:
    return pa.table(
        {"src_id": sources, "dst_id": targets, "rel_type": pa.repeat("LINK", len(sources))}
    )


@pytest.mark.parametrize("incoming", [False, True])
def test_selective_traversal_reads_and_reuses_one_row_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, incoming: bool
) -> None:
    app = build_application(tmp_path)
    graph = app.use_cases.graph
    graph.create_nodes_bulk(table=pa.table({"serial": list(range(1, 7))}), default_labels=("N",))
    filler = 2 * ROWS_PER_GROUP
    starts = [1, 2, *([5] * filler)]
    ends = [2, 3, *([6] * filler)]
    if incoming:
        starts, ends = ends, starts
    graph.create_edge_records_bulk(table=_link_table(starts, ends))
    snapshot = graph.capture_snapshot()
    for file in (*snapshot.adjacency_by_source, *snapshot.adjacency_by_dest):
        assert _index_groups(tmp_path, file) == [ROWS_PER_GROUP, ROWS_PER_GROUP, 2]

    reader = build_application(tmp_path)
    parquet = reader.adapters.parquet
    read_groups = parquet.read_row_groups
    read_metadata = parquet.read_file_metadata
    group_reads = []
    metadata_reads = []

    def observe_groups(path: str | Path, indices: list[int], **kwargs: Any) -> pa.Table:
        group_reads.append(indices)
        return read_groups(path, indices, **kwargs)

    def observe_metadata(path: str | Path) -> pq.FileMetaData:
        metadata_reads.append(path)
        return read_metadata(path)

    def fail(*args: Any, **kwargs: Any) -> None:
        pytest.fail("A narrow traversal should only read its matching row group")

    monkeypatch.setattr(parquet, "read_row_groups", observe_groups)
    monkeypatch.setattr(parquet, "read_file_metadata", observe_metadata)
    monkeypatch.setattr(reader.repositories.graph, "_read_adjacency_segments", fail)
    if incoming:
        query = "MATCH p=(:N {serial:1})<-[:LINK*2]-(b:N) RETURN p LIMIT 1"
        for _ in range(2):
            (row,) = reader.use_cases.cypher.execute(query).rows
            assert [node["properties"]["serial"] for node in row["p"]["nodes"]] == [1, 2, 3]
    else:
        query = "MATCH (:N {serial:1})-[:LINK*2]->(b:N) RETURN DISTINCT b.serial AS serial"
        for _ in range(2):
            assert reader.use_cases.cypher.execute(query).rows == ({"serial": 3},)
    assert group_reads == [[0]]
    assert len(metadata_reads) == 1


def test_broad_frontier_scans_only_row_groups_missing_from_the_query(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = build_application(tmp_path)
    graph = app.use_cases.graph
    graph.create_nodes_bulk(table=pa.table({"serial": list(range(1, 11))}), default_labels=("N",))
    leaves = list(range(2, 10))
    starts = [1] * len(leaves) + [leaf for leaf in leaves for _ in range(ROWS_PER_GROUP)]
    ends = leaves + [10] * (len(leaves) * ROWS_PER_GROUP)
    graph.create_edge_records_bulk(table=_link_table(starts, ends))
    snapshot = graph.capture_snapshot()
    (file,) = snapshot.adjacency_by_source
    assert _index_groups(tmp_path, file) == [ROWS_PER_GROUP] * len(leaves) + [len(leaves)]

    reader = build_application(tmp_path)
    parquet = reader.adapters.parquet
    read_groups = parquet.read_row_groups
    read_metadata = parquet.read_file_metadata
    group_reads = []
    footers = []

    def observe_groups(path: str | Path, indices: list[int], **kwargs: Any) -> pa.Table:
        group_reads.append(indices)
        return read_groups(path, indices, **kwargs)

    def observe_metadata(path: str | Path) -> pq.FileMetaData:
        footers.append(path)
        return read_metadata(path)

    def fail(*args: Any, **kwargs: Any) -> None:
        pytest.fail("The broad scan should reuse its prepared footer")

    monkeypatch.setattr(parquet, "read_row_groups", observe_groups)
    monkeypatch.setattr(parquet, "read_file_metadata", observe_metadata)
    monkeypatch.setattr(reader.repositories.graph, "_read_adjacency_segments", fail)
    query = "MATCH (:N {serial:1})-[:LINK*2]->(b:N) RETURN DISTINCT b.serial AS serial"
    start = Barrier(10)

    def execute(_: int) -> Any:
        start.wait(timeout=10)
        return reader.use_cases.cypher.execute(query).rows

    with ThreadPoolExecutor(max_workers=10) as pool:
        assert list(pool.map(execute, range(10))) == [({"serial": 10},)] * 10
    assert reader.use_cases.cypher.execute(query).rows == ({"serial": 10},)
    assert group_reads == [[0], list(range(1, len(leaves) + 1))]
    assert len(footers) == 1


def test_native_full_segment_reads_share_only_identical_unfiltered_scans(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = build_application(tmp_path).use_cases.graph
    far = NODE_RANGE_SIZE + 1
    writer.create_nodes_bulk(table=pa.table({"serial": range(far)}), default_labels=("N",))
    writer.create_edge_records_bulk(table=_link_table([1, far], [far, 1]))
    reader = build_application(tmp_path)
    graph = reader.use_cases.graph
    store = reader.repositories.graph
    read = store._read_adjacency_segments
    scans = []

    def observe(files, predicates=()):
        scans.append(files)
        return read(files, predicates)

    monkeypatch.setattr(store, "_read_adjacency_segments", observe)
    with graph.borrow_snapshot() as old:
        start = Barrier(10)

        def load(_: int) -> list[int]:
            start.wait(timeout=10)
            rows = graph.load_adjacency_by_source_table(snapshot=old, rel_type="LINK")
            return rows["edge_id"].to_pylist()

        with ThreadPoolExecutor(max_workers=10) as pool:
            assert list(pool.map(load, range(10))) == [[1, 2]] * 10
        assert scans == [old.adjacency_by_source]
        filtered = graph.load_adjacency_by_source_table(
            snapshot=old, rel_type="LINK", predicates=(ScanPredicate("src_id", "=", far),)
        )
        assert filtered["edge_id"].to_pylist() == [2]
        incoming = graph.load_adjacency_by_dest_table(snapshot=old, rel_type="LINK")
        assert incoming["edge_id"].to_pylist() == [2, 1]
        writer.create_edge_record(src_id=1, dst_id=2, rel_type="LINK", properties={})
        new = graph.capture_snapshot()
        assert graph.load_adjacency_by_source_table(snapshot=new, rel_type="LINK").num_rows == 3
        assert graph.load_adjacency_by_source_table(snapshot=old, rel_type="LINK").num_rows == 2
        assert scans == [
            old.adjacency_by_source,
            old.adjacency_by_source,
            old.adjacency_by_dest,
            new.adjacency_by_source,
        ]


def test_frontier_releases_inactive_groups_and_bounds_rereads_after_eviction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = build_application(tmp_path)
    graph = writer.use_cases.graph
    graph.create_nodes_bulk(table=pa.table({"serial": list(range(1, 45))}), default_labels=("N",))
    middle = list(range(4, 16, 2))
    tail = list(range(20, 32, 2))
    starts = [1] * len(middle) + [2] * (ROWS_PER_GROUP - len(middle))
    ends = middle + [44] * (ROWS_PER_GROUP - len(middle))
    for source, target in zip(middle + tail, tail + [40] * len(tail), strict=True):
        starts.extend([source - 1] * (ROWS_PER_GROUP - 1) + [source])
        ends.extend([44] * (ROWS_PER_GROUP - 1) + [target])
    starts.extend([42] * (6 * ROWS_PER_GROUP))
    ends.extend([44] * (6 * ROWS_PER_GROUP))
    graph.create_edge_records_bulk(table=_link_table(starts, ends))

    observations: list[list[int]] = []

    def observe_reads(budget: int) -> GraphArrowApplication:
        app = build_application(
            tmp_path, settings=GraphArrowSettings(snapshot_table_cache_max_bytes=budget)
        )
        read_groups = app.adapters.parquet.read_row_groups

        def observe(path: str | Path, indices: list[int], **kwargs: Any) -> pa.Table:
            observations.append(indices)
            return read_groups(path, indices, **kwargs)

        monkeypatch.setattr(app.adapters.parquet, "read_row_groups", observe)
        return app

    # Each frontier fits on its own. Together they would pin 13 groups and
    # exceed the decoded-row allowance for 32 MiB.
    app = observe_reads(32 * 2**20)
    query = "MATCH (:N {serial:1})-[:LINK*3]->(n:N) RETURN DISTINCT n.serial AS serial"
    assert app.use_cases.cypher.execute(query).rows == ({"serial": 40},)
    assert observations == [[index] for index in range(13)]

    # A smaller cache can retain only one group. Re-entering an evicted group
    # still returns its edges, and repeated storage reads eventually fall back.
    observations.clear()
    app = observe_reads(512 * 1024)
    reader = app.repositories.graph.prepare_traversal_adjacency(
        graph.capture_snapshot(), "LINK", incoming=False, max_rows=ROWS_PER_GROUP
    )
    assert reader is not None and reader.scan is not None
    for index in range(24):
        seed, expected = (1, middle) if index % 2 == 0 else (middle[0], tail[:1])
        edges = reader.select((seed,))
        if edges is None:
            break
        assert edges["dst_id"].to_pylist() == expected
    else:
        pytest.fail("Repeated storage reads should eventually prefer the prepared scan")
    assert observations[:3] == [[0], [1], [0]]
    full_scan = reader.scan()
    assert full_scan is not None and full_scan.num_rows == len(starts)


@pytest.mark.parametrize(
    "legacy_options", [{"row_group_size": 1_000_000}, {"write_statistics": False}]
)
def test_append_keeps_old_adjacency_readable_and_compact_rewrites_legacy_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, legacy_options: dict[str, Any]
) -> None:
    app = build_application(tmp_path)
    graph = app.use_cases.graph
    far = NODE_RANGE_SIZE + 1
    graph.create_nodes_bulk(
        table=pa.table({"serial": list(range(1, far + 2))}), default_labels=("N",)
    )
    filler = ROWS_PER_GROUP + 1
    write_table = app.adapters.parquet.write_table

    def write_legacy(table: pa.Table, path: str | Path, **options: Any) -> None:
        if "derived/adjacency" in str(path):
            options.update(legacy_options)
        write_table(table, path, **options)

    with monkeypatch.context() as legacy:
        legacy.setattr(app.adapters.parquet, "write_table", write_legacy)
        graph.create_edge_records_bulk(
            table=_link_table([1] * filler + [far] * filler, [2] * filler + [far + 1] * filler)
        )
    before = graph.capture_snapshot()
    graph.create_edge_record(src_id=1, dst_id=3, rel_type="LINK", properties={})
    after = graph.capture_snapshot()
    for old_files, new_files in (
        (before.adjacency_by_source, after.adjacency_by_source),
        (before.adjacency_by_dest, after.adjacency_by_dest),
    ):
        (retained,) = set(old_files) & set(new_files)
        (rewritten,) = set(new_files) - set(old_files)
        assert _index_groups(tmp_path, rewritten) == [ROWS_PER_GROUP, 2]
        if "row_group_size" in legacy_options:
            assert _index_groups(tmp_path, retained) == [filler]
        else:
            assert (
                not pq.read_metadata(tmp_path / retained.path).row_group(0).column(0).is_stats_set
            )

    fresh = build_application(tmp_path)
    store = fresh.repositories.graph
    old_reader = store.prepare_traversal_adjacency(
        before, "LINK", incoming=False, max_rows=2 * filler + 1
    )
    new_reader = store.prepare_traversal_adjacency(
        after, "LINK", incoming=False, max_rows=2 * filler + 1
    )
    assert old_reader is not None and new_reader is not None
    old = old_reader.select((1, far))
    new = new_reader.select((1, far))
    assert old is not None and new is not None
    assert old["dst_id"].to_pylist() == [2] * filler + [far + 1] * filler
    assert new["dst_id"].to_pylist() == [2] * filler + [3] + [far + 1] * filler
    compacted = fresh.use_cases.admin.compact()
    for file in (*compacted.adjacency_by_source, *compacted.adjacency_by_dest):
        assert _index_groups(tmp_path, file) == [ROWS_PER_GROUP, file.row_count - ROWS_PER_GROUP]
        assert pq.read_metadata(tmp_path / file.path).row_group(0).column(0).is_stats_set
