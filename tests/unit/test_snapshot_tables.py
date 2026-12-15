"""Canonical table sharing must preserve snapshot and memory ownership."""

import json
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier, Event
from typing import Any

import pyarrow as pa
import pytest

from grapharrow.adapters.snapshot_tables import SnapshotTableCache
from grapharrow.app import build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.domain import DatasetFile
from grapharrow.domain.scan import ScanPredicate
from grapharrow.repositories.graph import NODE_RANGE_SIZE


def test_cypher_shares_snapshot_tables_across_concurrent_matches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = build_application(tmp_path / "graph")
    cypher = app.use_cases.cypher
    cypher.execute("CREATE (:Person {name:'Alice'})-[:KNOWS]->(:Person {name:'Bob'})")
    store = app.repositories.graph
    calls: Counter[str] = Counter()
    node_loader, edge_loader = store.load_node_table, store.load_edge_table

    def load_nodes(files: tuple[DatasetFile, ...]) -> pa.Table:
        calls["nodes"] += 1
        return node_loader(files)

    def load_edges(files: tuple[DatasetFile, ...]) -> pa.Table:
        calls["edges"] += 1
        return edge_loader(files)

    monkeypatch.setattr(store, "load_node_table", load_nodes)
    monkeypatch.setattr(store, "load_edge_table", load_edges)
    barrier = Barrier(8)
    match = "MATCH (a:Person {name:$name})"
    queries = (
        f"{match}-[:KNOWS]->(b:Person) RETURN b.name AS name",
        f"{match} WITH a AS seed MATCH (seed)-[:KNOWS]->(b:Person) RETURN b.name AS name",
    )

    def select(index: int) -> Any:
        barrier.wait(timeout=5)
        return cypher.execute(queries[index % len(queries)], {"name": "Alice"}).rows

    with ThreadPoolExecutor(max_workers=8) as workers:
        assert list(workers.map(select, range(8))) == [({"name": "Bob"},)] * 8
    assert calls == {"nodes": 1, "edges": 1}


def test_borrowed_snapshot_tables_keep_the_published_version(tmp_path: Path) -> None:
    app = build_application(tmp_path / "graph")
    cypher, graph = app.use_cases.cypher, app.use_cases.graph
    cypher.execute("CREATE (:Person {name:'Alice'})")
    snapshot = graph.capture_snapshot()
    with graph.borrow_tabular_state(snapshot=snapshot) as old:
        cypher.execute("CREATE (:Person {name:'Bob'})")
        with graph.borrow_tabular_state() as current:
            assert current.snapshot != old.snapshot
            assert current.node_table.num_rows == 2
        with graph.borrow_tabular_state(snapshot=snapshot) as pinned:
            assert pinned.node_table is old.node_table
            assert pinned.node_table.num_rows == 1


def test_native_reuses_node_projections_by_files_and_columns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "projections"
    settings = GraphArrowSettings(_env_file=None, storage_backend="native")
    writer = build_application(path, settings=settings)
    writer.use_cases.cypher.execute(
        "CREATE (:Person {name:'Alice', age:31}), (:Person {name:'Bob', age:28})"
    )
    reader = build_application(path, settings=settings)
    graph = reader.use_cases.graph
    original = reader.adapters.parquet.read_dataset_table
    reads = []

    def observe(paths, **kwargs):
        reads.append(kwargs["predicates"])
        return original(paths, **kwargs)

    monkeypatch.setattr(reader.adapters.parquet, "read_dataset_table", observe)
    before = graph.capture_snapshot()
    alice = (ScanPredicate("name", "=", "Alice"),)
    bob = (ScanPredicate("name", "=", "Bob"),)
    age = (ScanPredicate("age", "=", 28),)

    def names(snapshot, predicates=()):
        return graph.load_node_property_table(
            snapshot=snapshot, label="Person", columns=["node_id", "name"], predicates=predicates
        )["name"].to_pylist()

    assert names(before, alice) == ["Alice"]
    assert reads == [alice]
    assert names(before) == ["Alice", "Bob"]
    assert names(before, bob) == ["Bob"]
    assert reads == [alice, ()]
    assert names(before, age) == ["Bob"]
    assert reads == [alice, (), age]
    writer.use_cases.cypher.execute("MATCH (n:Person {name:'Alice'}) SET n.name = 'Alicia'")
    after = graph.capture_snapshot()
    assert after.snapshot_id != before.snapshot_id
    assert names(after) == ["Alicia", "Bob"]
    assert names(before) == ["Alice", "Bob"]
    assert reads == [alice, (), age, ()]


def test_native_reader_reuses_unchanged_manifest_and_validation_rereads_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "snapshots"
    settings = GraphArrowSettings(_env_file=None, storage_backend="native")
    writer = build_application(path, settings=settings)
    writer.use_cases.cypher.execute("CREATE (:Person {name:'Alice'})")
    reader = build_application(path, settings=settings)
    snapshots = reader.repositories.snapshot
    graph = reader.use_cases.graph
    read_at = snapshots.load_at
    read_pointer = snapshots.try_load_current_pointer
    calls: Counter[str] = Counter()

    def observe_manifest(pointer):
        calls["manifest"] += 1
        return read_at(pointer)

    def observe_pointer():
        calls["pointer"] += 1
        return read_pointer()

    monkeypatch.setattr(snapshots, "load_at", observe_manifest)
    monkeypatch.setattr(snapshots, "try_load_current_pointer", observe_pointer)
    first = graph.capture_snapshot()
    assert graph.capture_snapshot() is first
    assert calls == {"pointer": 2, "manifest": 1}
    writer.use_cases.cypher.execute("CREATE (:Person {name:'Bob'})")
    second = graph.capture_snapshot()
    assert second.parent_snapshot_id == first.snapshot_id
    assert graph.capture_snapshot() is second
    assert calls == {"pointer": 4, "manifest": 2}
    assert reader.use_cases.admin.verify().ok
    assert calls == {"pointer": 5, "manifest": 3}


def test_native_projected_ranges_reload_only_the_file_changed_by_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "ranged-projections"
    settings = GraphArrowSettings(_env_file=None, storage_backend="native")
    writer = build_application(path, settings=settings)
    count = NODE_RANGE_SIZE + 1
    writer.use_cases.graph.create_nodes_bulk(
        table=pa.table({"serial": range(1, count + 1)}), default_labels=("Probe",)
    )
    reader = build_application(path, settings=settings)
    graph = reader.use_cases.graph
    before = graph.capture_snapshot()
    assert len(before.node_properties) == 2
    read_table = reader.adapters.parquet.read_dataset_table
    reads = []

    def observe(paths, **kwargs):
        reads.append(paths)
        return read_table(paths, **kwargs)

    monkeypatch.setattr(reader.adapters.parquet, "read_dataset_table", observe)
    assert (
        graph.load_node_property_table(
            snapshot=before, label="Probe", columns=["node_id", "serial"]
        ).num_rows
        == count
    )
    assert reads == [[path / file.path for file in before.node_properties]]

    writer.use_cases.cypher.execute(
        "MATCH (n:Probe) WHERE id(n)=$id SET n.serial=-1", {"id": count}
    )
    after = graph.capture_snapshot()
    (replacement,) = set(after.node_properties) - set(before.node_properties)

    def find(snapshot, serial):
        return graph.load_node_property_table(
            snapshot=snapshot,
            label="Probe",
            columns=["node_id", "serial"],
            predicates=(ScanPredicate("serial", "=", serial),),
        ).to_pylist()

    assert find(after, -1) == [{"node_id": count, "serial": -1}]
    assert find(after, count) == []
    assert find(after, 1) == [{"node_id": 1, "serial": 1}]
    assert find(before, count) == [{"node_id": count, "serial": count}]
    assert find(before, -1) == []
    assert reads[-1] == [path / replacement.path]
    assert len(reads) == 2


def test_native_canonical_ranges_are_shared_across_pinned_snapshots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "canonical-ranges"
    settings = GraphArrowSettings(_env_file=None, storage_backend="native")
    writer = build_application(path, settings=settings)
    count = NODE_RANGE_SIZE + 1
    writer.use_cases.graph.create_nodes_bulk(
        table=pa.table({"serial": range(1, count + 1)}), default_labels=("Probe",)
    )
    reader = build_application(path, settings=settings)
    graph = reader.use_cases.graph
    read_table = reader.adapters.parquet.read_dataset_table
    reads = []

    def observe(paths, **kwargs):
        reads.append(paths)
        return read_table(paths, **kwargs)

    monkeypatch.setattr(reader.adapters.parquet, "read_dataset_table", observe)

    with graph.borrow_tabular_state(include_edges=False) as before:
        assert len(before.snapshot.nodes) == 2
        assert reads == [[path / file.path for file in before.snapshot.nodes]]
        writer.use_cases.cypher.execute(
            "MATCH (n:Probe) WHERE id(n)=$id SET n.serial=-1", {"id": count}
        )
        with graph.borrow_tabular_state(include_edges=False) as after:
            (replacement,) = set(after.snapshot.nodes) - set(before.snapshot.nodes)
            assert reads[-1] == [path / replacement.path]
            assert len(reads) == 2
            old_ids = before.node_table["node_id"].chunk(0)
            new_ids = after.node_table["node_id"].chunk(0)
            assert old_ids.buffers()[1].address == new_ids.buffers()[1].address
            assert json.loads(before.node_table["properties_json"][-1].as_py())["serial"] == count
            assert json.loads(after.node_table["properties_json"][-1].as_py())["serial"] == -1
        with graph.borrow_tabular_state(include_edges=False, snapshot=before.snapshot) as pinned:
            assert pinned.node_table is before.node_table
            assert len(reads) == 2


def test_native_projected_ranges_keep_dataset_schema_reconciliation(tmp_path: Path) -> None:
    app = build_application(
        tmp_path, settings=GraphArrowSettings(_env_file=None, storage_backend="native")
    )
    nodes = (1, NODE_RANGE_SIZE + 1)
    files = tuple(
        DatasetFile(
            f"derived/node_properties/Probe/range-{NODE_RANGE_SIZE}/{bucket:020d}/part.parquet",
            1,
            "node_properties",
            min_key=node_id,
            max_key=node_id,
        )
        for bucket, node_id in enumerate(nodes)
    )
    for file, data in zip(
        files, ({"node_id": [nodes[0]], "score": [2]}, {"node_id": [nodes[1]]}), strict=True
    ):
        path = tmp_path / file.path
        path.parent.mkdir(parents=True, exist_ok=True)
        app.adapters.parquet.write_table(pa.table(data), path)
    table = app.repositories.graph.load_node_property_table(
        files, label="Probe", columns=["node_id", "score"]
    )
    assert table.to_pylist() == [
        {"node_id": nodes[0], "score": 2},
        {"node_id": nodes[1], "score": None},
    ]
    replacement = DatasetFile(
        str(Path(files[0].path).with_name("changed.parquet")),
        1,
        "node_properties",
        min_key=nodes[0],
        max_key=nodes[0],
    )
    app.adapters.parquet.write_table(
        pa.table({"node_id": [nodes[0]], "score": ["two"]}), tmp_path / replacement.path
    )
    changed = app.repositories.graph.load_node_property_table(
        (replacement, files[1]), label="Probe", columns=["node_id", "score"]
    )
    assert changed.schema.field("score").type == pa.string()
    assert changed.to_pylist() == [
        {"node_id": nodes[0], "score": "two"},
        {"node_id": nodes[1], "score": None},
    ]
    with pytest.raises(pa.ArrowInvalid, match="score"):
        app.repositories.graph.load_node_property_table(
            files[1:], label="Probe", columns=["node_id", "score"]
        )


def test_snapshot_table_cache_charges_borrowed_buffers_until_released() -> None:
    original = DatasetFile("original.parquet", 100, "nodes")
    replacement = DatasetFile("replacement.parquet", 100, "nodes")
    first = pa.table({"value": range(100)})
    second = pa.table({"value": range(100, 200)})
    cache = SnapshotTableCache(3000)

    def fail() -> pa.Table:
        raise AssertionError("Expected a retained table")

    with cache.borrow(("nodes", (original,)), lambda: first):
        used = cache.used_bytes
        assert used > first.get_total_buffer_size()
        with cache.borrow(("nodes", (replacement,)), lambda: second) as uncached:
            assert uncached is second
            assert cache.used_bytes == used
        with cache.borrow(("nodes", (original,)), fail) as reused:
            assert reused is first

    with cache.borrow(("nodes", (replacement,)), lambda: second) as cached:
        assert cached is second
    with cache.borrow(("nodes", (replacement,)), fail) as reused:
        assert reused is second


def test_snapshot_table_loader_can_retry_and_disable_caching() -> None:
    files = (DatasetFile("original.parquet", 1, "nodes"),)
    table = pa.table({"value": [1]})
    cache = SnapshotTableCache(3000)

    def fail() -> pa.Table:
        raise OSError("Read failed")

    with pytest.raises(OSError, match="Read failed"), cache.borrow(("nodes", files), fail):
        pytest.fail("The table loader should raise before borrowing")
    assert cache.used_bytes == 0
    with cache.borrow(("nodes", files), lambda: table) as borrowed:
        assert borrowed is table

    disabled = SnapshotTableCache(0)
    with disabled.borrow(("nodes", files), lambda: table):
        pass
    with pytest.raises(OSError, match="Read failed"), disabled.borrow(("nodes", files), fail):
        pytest.fail("The disabled cache should always call the table loader")


def test_snapshot_table_cache_allows_distinct_loads_and_hits_during_io() -> None:
    cache = SnapshotTableCache(1_000_000)
    table = pa.table({"id": [1]})
    first = ("nodes", (DatasetFile("first.parquet", 1, "nodes"),))
    second = ("nodes", (DatasetFile("second.parquet", 1, "nodes"),))
    cached = ("nodes", (DatasetFile("cached.parquet", 1, "nodes"),))
    with cache.borrow(cached, lambda: table):
        pass
    entered = Event()
    release = Event()

    def load_first() -> pa.Table:
        entered.set()
        assert release.wait(5)
        return table

    def read_first() -> None:
        with cache.borrow(first, load_first) as result:
            assert result is table

    def read_other_keys() -> None:
        with cache.borrow(cached, lambda: pytest.fail("Expected a cache hit")) as result:
            assert result is table
        with cache.borrow(second, lambda: table) as result:
            assert result is table

    with ThreadPoolExecutor(2) as workers:
        slow = workers.submit(read_first)
        try:
            assert entered.wait(5)
            workers.submit(read_other_keys).result(timeout=5)
        finally:
            release.set()
        slow.result(timeout=5)


def test_snapshot_table_cache_counts_shared_range_buffers_once() -> None:
    left = pa.table({"value": range(1024)})
    right = pa.table({"value": range(1024, 1536)})
    assembled = pa.concat_tables([left, right])
    left_key = ("edge_range", (DatasetFile("left.parquet", 1024, "edges"),))
    right_key = ("edge_range", (DatasetFile("right.parquet", 512, "edges"),))
    assembled_key = ("edges", (DatasetFile("snapshot.parquet", 1536, "edges"),))
    cache = SnapshotTableCache(18_100)

    def fail() -> pa.Table:
        pytest.fail("Expected a retained table")

    with (
        cache.borrow(left_key, lambda: left),
        cache.borrow(right_key, lambda: right),
        cache.borrow(assembled_key, lambda: assembled),
        cache.borrow(assembled_key, fail) as reused,
    ):
        assert reused is assembled
        assert assembled.get_total_buffer_size() < cache.used_bytes <= cache.max_bytes


def test_snapshot_table_cache_only_reclaims_unreferenced_buffers() -> None:
    table = pa.table({"value": range(1024)})
    alias = table.slice(20)
    replacement = pa.table({"value": range(1024, 2048)})
    first_key = ("edges", (DatasetFile("first.parquet", 1024, "edges"),))
    alias_key = ("edges", (DatasetFile("alias.parquet", 1004, "edges"),))
    next_key = ("edges", (DatasetFile("next.parquet", 1024, "edges"),))
    cache = SnapshotTableCache(15_500)

    def fail() -> pa.Table:
        pytest.fail("Expected a retained table")

    with cache.borrow(first_key, lambda: table), cache.borrow(alias_key, lambda: alias):
        pass
    with cache.borrow(alias_key, fail):
        before = cache.used_bytes
        with cache.borrow(next_key, lambda: replacement):
            assert cache.used_bytes == before
        with cache.borrow(first_key, fail):
            pass
    with cache.borrow(next_key, lambda: replacement), cache.borrow(next_key, fail) as reused:
        assert reused is replacement
        assert replacement.get_total_buffer_size() < cache.used_bytes < before


def test_snapshot_table_cache_includes_dictionary_values_in_the_budget() -> None:
    column = pa.DictionaryArray.from_arrays(pa.array([0]), pa.array(["a" * 4096]))
    table = pa.table({"value": column})
    files = (DatasetFile("dictionary.parquet", 1, "nodes"),)
    cache = SnapshotTableCache(3_000)

    with cache.borrow(("nodes", files), lambda: table):
        assert cache.used_bytes == 0
