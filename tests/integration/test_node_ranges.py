"""Node property writes retain unrelated Parquet ranges on both backends."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier
from typing import Literal
from uuid import uuid4

import pytest

from grapharrow.app import build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.core.temporal import Instant
from grapharrow.domain.records import NodeRecord
from grapharrow.repositories.graph import NODE_RANGE_SIZE

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("backend", ["native", "delta"])
def test_node_update_preserves_unmodified_ranges_and_historical_reads(
    backend: Literal["native", "delta"], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(
        tmp_path / "graph", settings=GraphArrowSettings(storage_backend=backend)
    )
    graph = app.use_cases.graph
    cypher = app.use_cases.cypher
    high_id = NODE_RANGE_SIZE + 1
    graph.publish_records(
        previous_state=graph.load_state(),
        new_nodes=(
            NodeRecord(1, ("Person",), {"rank": 10}),
            NodeRecord(high_id, ("Person",), {"rank": 20}),
        ),
        new_edges=(),
    )
    before = graph.capture_snapshot()
    files_before = app.repositories.graph.node_cache_files(before.nodes)
    assert len(files_before) == 2

    def forbid_full_graph() -> None:
        pytest.fail("Point SET loaded the complete graph.")

    with monkeypatch.context() as patch:
        patch.setattr(graph, "load_state", forbid_full_graph)
        assert (
            cypher.execute(
                "MATCH (n:WrongLabel) WHERE id(n)=$id SET n.rank=40 RETURN n.rank AS rank",
                {"id": high_id},
            ).rows
            == ()
        )
        assert (
            cypher.execute(
                "MATCH (n:Person) WHERE id(n)=$id SET n.rank=30 RETURN n.rank AS rank",
                {"id": high_id + 1},
            ).rows
            == ()
        )
        assert graph.capture_snapshot() == before
        assert cypher.execute(
            "MATCH (n:Person) WHERE id(n)=$id SET n.rank=30 RETURN n.rank AS rank",
            {"id": high_id},
        ).rows == ({"rank": 30},)
    after = graph.capture_snapshot()
    files_after = app.repositories.graph.node_cache_files(after.nodes)

    assert after.snapshot_id.value == before.snapshot_id.value + 1
    assert len(files_after) == 2
    assert len(set(files_before) & set(files_after)) == 1
    assert cypher.execute("MATCH (n:Person) RETURN n.rank AS rank ORDER BY id(n)").rows == (
        {"rank": 10},
        {"rank": 30},
    )
    old_rows = graph.load_node_property_table(snapshot=before, label="Person")
    assert old_rows.sort_by("node_id")["rank"].to_pylist() == [10, 20]
    new_rows = graph.load_node_property_table(snapshot=after, label="Person")
    assert new_rows.sort_by("node_id")["rank"].to_pylist() == [10, 30]
    if backend == "native":
        assert len(set(before.node_properties) & set(after.node_properties)) == 1
        assert before.node_labels == after.node_labels

    # A new property must reach the schema of every range for the label.
    cypher.execute("MATCH (n:Person) WHERE id(n)=$id SET n.extra='new'", {"id": high_id})
    assert cypher.execute("MATCH (n:Person) RETURN n.extra AS extra ORDER BY id(n)").rows == (
        {"extra": None},
        {"extra": "new"},
    )
    cypher.execute("MATCH (n:Person) WHERE id(n)=$id DELETE n", {"id": high_id})
    final = graph.capture_snapshot()
    assert len(app.repositories.graph.node_cache_files(final.nodes)) == 1
    assert cypher.execute("MATCH (n:Person) RETURN n.rank AS rank").rows == ({"rank": 10},)
    assert app.use_cases.admin.verify().ok


@pytest.mark.parametrize("backend", ["native", "delta"])
def test_node_point_set_limit_and_result_errors_leave_atomic_state(
    backend: Literal["native", "delta"], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(
        tmp_path / "graph", settings=GraphArrowSettings(storage_backend=backend)
    )
    graph, cypher = app.use_cases.graph, app.use_cases.cypher
    cypher.execute("CREATE (:Person {rank: 1})")
    original = graph.capture_snapshot()
    query = "MATCH (n:Person) WHERE id(n)=1 SET n.rank=$rank RETURN n.rank AS rank"
    assert cypher.execute(query + " LIMIT 0", {"rank": 2}).rows == ()
    published = graph.capture_snapshot()
    assert published.snapshot_id.value == original.snapshot_id.value + 1

    def fail_result(*args: object, **kwargs: object) -> None:
        raise RuntimeError("Could not build the result")

    with monkeypatch.context() as patch:
        patch.setattr(cypher, "_finalize_table_query_result", fail_result)
        with pytest.raises(RuntimeError, match="Could not build the result"):
            cypher.execute(query, {"rank": 3})
    assert graph.capture_snapshot() == published
    assert cypher.execute("MATCH (n:Person) RETURN n.rank AS rank").rows == ({"rank": 2},)


def test_delta_reuses_compatible_label_ranges_and_preserves_global_types(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("deltalake")
    from grapharrow.storage.delta_graph import DeltaGraphStore

    app = build_application(
        tmp_path / "graph", settings=GraphArrowSettings(storage_backend="delta")
    )
    graph, cypher = app.use_cases.graph, app.use_cases.cypher
    store = app.repositories.graph
    assert isinstance(store, DeltaGraphStore)
    high = NODE_RANGE_SIZE + 1
    graph.publish_records(
        previous_state=graph.load_state(),
        new_nodes=(
            NodeRecord(1, ("Person",), {"rank": 1}),
            NodeRecord(high, ("Person",), {"rank": 2, "tag": "second"}),
        ),
        new_edges=(),
    )
    before = graph.capture_snapshot()
    builds = []
    load_range = store._load_node_property_range

    def observe(ref, partition, canonical):
        builds.append(partition)
        return load_range(ref, partition, canonical)

    monkeypatch.setattr(store, "_load_node_property_range", observe)
    previous = graph.load_node_property_table(snapshot=before, label="Person")
    assert len(builds) == 2
    assert previous["tag"].to_pylist() == [None, "second"]
    builds.clear()
    cypher.execute("MATCH (n:Person) WHERE id(n)=$id SET n.rank=3", {"id": high})
    after = graph.capture_snapshot()
    changed = graph.load_node_property_table(snapshot=after, label="Person")
    assert len(builds) == 1
    assert changed["rank"].to_pylist() == [1, 3]
    assert (
        changed["rank"].chunk(0).buffers()[1].address
        == previous["rank"].chunk(0).buffers()[1].address
    )
    assert graph.load_node_property_table(snapshot=before, label="Person").equals(previous)

    cypher.execute("MATCH (n:Person) WHERE id(n)=$id SET n.rank=3.5", {"id": high})
    mixed = graph.capture_snapshot()
    actual = graph.load_node_property_table(snapshot=mixed, label="Person")
    with monkeypatch.context() as patch:
        patch.setattr(graph.snapshot_tables, "max_bytes", 0)
        reference = graph.load_node_property_table(snapshot=mixed, label="Person")
    assert actual.equals(reference, check_metadata=True)
    assert actual["rank"].to_pylist() == [1.0, 3.5]
    assert actual.schema.field("rank").metadata == {b"grapharrow.encoding": b"lossy"}


@pytest.mark.parametrize("cache_enabled", [False, True])
@pytest.mark.parametrize("indexed", [False, True])
def test_delta_cold_match_projects_properties_from_the_borrowed_nodes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cache_enabled: bool, indexed: bool
) -> None:
    pytest.importorskip("deltalake")
    from grapharrow.storage import delta_graph

    path = tmp_path / "graph"
    settings = GraphArrowSettings(
        storage_backend="delta",
        snapshot_table_cache_max_bytes=64 * 1024 * 1024 if cache_enabled else 0,
        property_index_max_bytes=1,
    )
    writer = build_application(path, settings=settings)
    graph = writer.use_cases.graph
    high = NODE_RANGE_SIZE + 1
    graph.publish_records(
        previous_state=graph.load_state(),
        new_nodes=(
            NodeRecord(1, ("Person", "Secondary"), {"rank": 3}),
            NodeRecord(2, ("Other",), {"rank": 3}),
            NodeRecord(high, ("Person",), {"rank": 4}),
        ),
        new_edges=(),
    )
    if indexed:
        writer.use_cases.indexes.create_index(
            name="person_rank",
            kind="range",
            owner_kind="label",
            owner_name="Person",
            property_names=("rank",),
        )
    reader = build_application(path, settings=settings)
    store = reader.repositories.graph
    assert isinstance(store, delta_graph.DeltaGraphStore)
    load_partition = store._read_partition
    load_projection = store.load_node_property_projection
    reads = []
    projections = []

    def read(snapshot_id, partition, columns, expression):
        if partition.startswith("nodes"):
            reads.append(partition)
        return load_partition(snapshot_id, partition, columns, expression)

    def fail(*args, **kwargs):
        pytest.fail("The borrowed Arrow nodes already contain the projected properties")

    def project(files, *, label):
        projections.append(label)
        return load_projection(files, label=label)

    monkeypatch.setattr(store, "_read_partition", read)
    monkeypatch.setattr(store, "_read_node_range", fail)
    monkeypatch.setattr(store, "load_node_property_projection", project)
    monkeypatch.setattr(delta_graph, "node_records_from_table", fail)
    result = reader.use_cases.cypher.execute(
        "MATCH (a:Person {rank:$rank}), (b:Person {rank:4}) "
        "RETURN id(a) AS source, id(b) AS target",
        {"rank": 3},
    )
    assert result.rows == ({"source": 1, "target": high},)
    assert projections == ["Person"]
    assert reads == ["nodes"] * (1 if cache_enabled else 2)


def test_delta_direct_node_projection_preserves_property_encodings() -> None:
    pytest.importorskip("deltalake")
    from grapharrow.repositories.graph import _node_property_table, _nodes_table
    from grapharrow.storage.delta_graph import _project_node_properties

    records = [
        NodeRecord(
            1,
            ("Person",),
            {
                "node_id": "user property",
                "rank": 1,
                "mixed": 2**65,
                "date": Instant("date"),
                "null": None,
            },
        ),
        NodeRecord(2, ("Person",), {"rank": 1.5, "mixed": "text", "flag": True}),
    ]
    result = _project_node_properties(_nodes_table(records))
    assert result.equals(_node_property_table(records), check_metadata=True)


def test_delta_converts_an_unsplit_node_partition_without_changing_history(tmp_path: Path) -> None:
    pytest.importorskip("deltalake")
    from grapharrow.repositories.graph import _nodes_table
    from grapharrow.storage.delta import DeltaStorageBackend, _metadata

    app = build_application(
        tmp_path / "legacy", settings=GraphArrowSettings(storage_backend="delta")
    )
    graph = app.use_cases.graph
    backend = app.storage_backend
    assert isinstance(backend, DeltaStorageBackend)
    graph.publish_records(
        previous_state=graph.load_state(),
        new_nodes=(
            NodeRecord(1, ("Person",), {"rank": 7}),
            NodeRecord(NODE_RANGE_SIZE + 1, ("Person",), {"rank": 8}),
        ),
        new_edges=(),
    )
    current = graph.capture_snapshot()
    base = backend._require_table(current.snapshot_id)
    head, catalog = _metadata(base)
    legacy = backend._commit(
        base,
        replace(
            head, commit_id=uuid4().hex, node_ranges=False, metadata_version=base.version() + 1
        ),
        catalog,
        {"nodes": _nodes_table(list(graph.load_state().nodes))},
        replace_all_nodes=True,
    )
    assert len(backend.graph.node_cache_files(legacy.nodes)) == 1
    app.use_cases.cypher.execute("MATCH (n:Person) WHERE id(n)=1 SET n.rank=9")
    after = graph.capture_snapshot()
    assert len(backend.graph.node_cache_files(after.nodes)) == 2
    assert [node.properties["rank"] for node in graph.load_state(snapshot=legacy).nodes] == [7, 8]
    assert [node.properties["rank"] for node in graph.load_state(snapshot=after).nodes] == [9, 8]


def test_delta_node_point_sets_rebase_on_disjoint_ranges(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("deltalake")
    from grapharrow.storage.delta import DeltaStorageBackend

    path = tmp_path / "graph"
    settings = GraphArrowSettings(storage_backend="delta", delta_managed_retention=True)
    first = build_application(path, settings=settings)
    graph = first.use_cases.graph
    high_id = NODE_RANGE_SIZE + 1
    graph.publish_records(
        previous_state=graph.load_state(),
        new_nodes=(
            NodeRecord(1, ("Person",), {"rank": 10}),
            NodeRecord(high_id, ("Person",), {"rank": 20}),
        ),
        new_edges=(),
    )
    second = build_application(path, settings=settings)
    before = graph.capture_snapshot()
    ready = Barrier(2)
    commit = DeltaStorageBackend._commit_point

    def concurrent_commit(self, *args, **kwargs):
        ready.wait(timeout=10)
        return commit(self, *args, **kwargs)

    monkeypatch.setattr(DeltaStorageBackend, "_commit_point", concurrent_commit)
    query = "MATCH (n:Person) WHERE id(n)=$id SET n.rank=$rank RETURN n.rank AS rank"
    with ThreadPoolExecutor(2) as workers:
        low = workers.submit(first.use_cases.cypher.execute, query, {"id": 1, "rank": 11})
        high = workers.submit(second.use_cases.cypher.execute, query, {"id": high_id, "rank": 21})
        assert low.result(timeout=15).rows == ({"rank": 11},)
        assert high.result(timeout=15).rows == ({"rank": 21},)
    after = graph.capture_snapshot()
    assert after.snapshot_id.value == before.snapshot_id.value + 2
    assert [node.properties["rank"] for node in graph.load_state(snapshot=before).nodes] == [10, 20]
    assert [node.properties["rank"] for node in graph.load_state(snapshot=after).nodes] == [11, 21]
