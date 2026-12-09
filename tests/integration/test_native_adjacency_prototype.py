"""Verify the benchmark layouts through Native's real storage and query APIs."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pyarrow as pa
import pytest
from neo4j import GraphDatabase

from grapharrow.app import GraphArrowApplication, build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.domain.records import EdgeRecord
from grapharrow.interfaces.bolt import run_bolt_server
from grapharrow.use_cases.ana import GraphArrowAgentBackend
from grapharrow.use_cases.graph import GraphTransactionUseCase
from scripts.benchmark_native_adjacency import ana_workflow, select_nodes
from scripts.native_adjacency_prototype import (
    Layout,
    SegmentedGraphRepository,
    native_adjacency_layout,
)
from tests.integration.support import MotoS3Context


def _seed(app: GraphArrowApplication) -> None:
    graph = app.use_cases.graph
    graph.create_nodes_bulk(table=pa.table({"serial": list(range(8))}), default_labels=("Probe",))
    graph.create_edges_bulk(
        table=pa.table(
            {
                "src_id": [1, 1, 1, 4, 5, 6, 8],
                "dst_id": [1, 4, 4, 1, 6, 7, 8],
                "rel_type": ["LINK", "LINK", "LINK", "LINK", "LINK", "LINK", "ALT"],
            }
        )
    )


@pytest.mark.parametrize("mode", ["segmented-parquet", "csr"])
@pytest.mark.parametrize("incremental", [False, True])
def test_native_experimental_adjacency_reads_and_updates(
    tmp_path: Path, mode: Layout, incremental: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = GraphArrowSettings(
        _env_file=None, ana_native_lazy_edges_enabled=True, snapshot_table_cache_max_bytes=0
    )
    with native_adjacency_layout(mode, segment_nodes=2, incremental=incremental):
        app = build_application(tmp_path, settings=settings)
    _seed(app)
    graph = app.use_cases.graph
    store = app.repositories.graph
    snapshot = graph.capture_snapshot()
    assert select_nodes(app, (1, 8, 999))["edge_id"].to_pylist() == [1, 2, 3]
    assert select_nodes(app, (1, 4), incoming=True).sort_by("edge_id")["edge_id"].to_pylist() == [
        1,
        2,
        3,
        4,
    ]
    both = store.select_adjacency(snapshot, "LINK", (1, 4), ("src_id", "dst_id"), max_rows=4)
    assert both is not None
    assert both["edge_id"].to_pylist() == [1, 2, 3, 4]
    assert (
        store.select_adjacency(snapshot, "LINK", (1, 4), ("src_id", "dst_id"), max_rows=3) is None
    )
    assert ana_workflow(app, 0) == [[0], [3], [3]]
    query = (
        "MATCH (a:Probe {serial:0})-[:LINK]->(:Probe)-[:LINK]->(b:Probe) "
        "RETURN b.serial AS serial ORDER BY serial"
    )
    assert [row["serial"] for row in app.use_cases.cypher.execute(query).rows] == [0, 0, 3, 3]

    transaction = GraphTransactionUseCase(graph)
    transaction.create_edges_batch(edges_to_create=((1, 4, "LINK", {}),))
    assert len(transaction.load_state().edges) == 8
    transaction.rollback()
    assert graph.capture_snapshot() == snapshot

    snapshot_store = app.repositories.snapshot
    with monkeypatch.context() as monkey:

        def fail_before_publication(manifest, *, base=None):
            assert snapshot_store.load_manifest() == snapshot
            assert manifest.parent_snapshot_id == snapshot.snapshot_id
            raise RuntimeError("Injected interruption before head publication")

        monkey.setattr(snapshot_store, "publish", fail_before_publication)
        with pytest.raises(RuntimeError, match="Injected interruption"):
            graph.create_edge(src_id=1, dst_id=4, rel_type="LINK", properties={})
    assert snapshot_store.load_manifest() == snapshot
    assert select_nodes(app, (1,))["edge_id"].to_pylist() == [1, 2, 3]

    _, edge = graph.create_edge(src_id=1, dst_id=4, rel_type="LINK", properties={})
    appended = graph.capture_snapshot()
    old_files = set(snapshot.adjacency_by_source + snapshot.adjacency_by_dest)
    new_files = set(appended.adjacency_by_source + appended.adjacency_by_dest)
    assert len(new_files - old_files) == 2
    pinned = store.select_adjacency(snapshot, "LINK", (1,), ("src_id",), max_rows=10)
    assert pinned is not None and pinned["edge_id"].to_pylist() == [1, 2, 3]
    assert select_nodes(app, (1,))["edge_id"].to_pylist() == [1, 2, 3, edge.edge_id]

    graph.update_properties_batch(node_updates=(), edge_updates=((edge.edge_id, "weight", 1),))
    after_set = graph.capture_snapshot()
    assert set(after_set.adjacency_by_source + after_set.adjacency_by_dest) == new_files
    graph.delete_entities_batch(node_ids=(), edge_ids=(edge.edge_id,))
    assert select_nodes(app, (1,))["edge_id"].to_pylist() == [1, 2, 3]
    assert ana_workflow(app, 0) == [[0], [3], [3]]
    app.use_cases.cypher.execute("MATCH (n:Probe {serial:5}) DETACH DELETE n")
    assert select_nodes(app, (5, 6)).num_rows == 0


@pytest.mark.parametrize("mode", ["segmented-parquet", "csr"])
def test_cached_adjacency_preserves_unsorted_canonical_edge_order(
    tmp_path: Path, mode: Layout
) -> None:
    settings = GraphArrowSettings(_env_file=None, ana_native_lazy_edges_enabled=True)
    with native_adjacency_layout(mode, 2, adaptive=True, read_cache_bytes=2**20, incremental=True):
        app = build_application(tmp_path, settings=settings)
    graph = app.use_cases.graph
    graph.create_nodes_bulk(table=pa.table({"serial": list(range(5))}), default_labels=("Probe",))
    graph.publish_records(
        previous_state=graph.load_state(),
        new_nodes=(),
        new_edges=(
            EdgeRecord(4, "LINK", 1, 2, {}),
            EdgeRecord(1, "LINK", 2, 5, {}),
            EdgeRecord(3, "LINK", 1, 5, {}),
            EdgeRecord(2, "LINK", 1, 4, {}),
        ),
    )
    before = graph.capture_snapshot()
    store = app.repositories.graph
    for _ in range(2):
        selected = store.select_adjacency(before, "LINK", (1,), ("src_id",), max_rows=3)
        assert selected is not None and selected["edge_id"].to_pylist() == [4, 3, 2]
        assert ana_workflow(app, 0) == [[1], [4], [3]]
    graph.delete_entities_batch(node_ids=(), edge_ids=(3,))
    assert ana_workflow(app, 0) == [[1], [3]]


@pytest.mark.parametrize("mode", ["segmented-parquet", "csr"])
def test_adaptive_adjacency_avoids_reading_dispersed_blocks(
    tmp_path: Path, mode: Layout, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = GraphArrowSettings(_env_file=None, ana_native_lazy_edges_enabled=True)
    with native_adjacency_layout(mode, segment_nodes=2, adaptive=True, read_cache_bytes=2**20):
        app = build_application(tmp_path, settings=settings)
    graph = app.use_cases.graph
    store = app.repositories.graph
    graph.create_nodes_bulk(table=pa.table({"serial": list(range(20))}), default_labels=("Probe",))
    neighbors = tuple(range(2, 20, 2))
    graph.create_edges_bulk(
        table=pa.table(
            {
                "src_id": [1] * len(neighbors) + list(neighbors),
                "dst_id": [*neighbors, *(node + 1 for node in neighbors)],
                "rel_type": ["LINK"] * (2 * len(neighbors)),
            }
        )
    )
    before = graph.capture_snapshot()
    cached = store.select_adjacency(before, "LINK", (1,), ("src_id",), max_rows=20)
    assert cached is not None and cached["dst_id"].to_pylist() == list(neighbors)
    with monkeypatch.context() as patch:

        def unexpected_scan(*args, **kwargs):
            pytest.fail("A dispersed frontier opened adjacency files")

        patch.setattr(store._parquet, "iter_dataset_batches", unexpected_scan)
        assert store.select_adjacency(before, "LINK", neighbors, ("src_id",), max_rows=20) is None
    assert ana_workflow(app, 0, hops=2) == [[node] for node in neighbors]

    graph.delete_entities_batch(node_ids=(), edge_ids=(1,))
    current = store.select_adjacency(
        graph.capture_snapshot(), "LINK", (1,), ("src_id",), max_rows=20
    )
    assert current is not None and current["dst_id"].to_pylist() == list(neighbors[1:])
    pinned = store.select_adjacency(before, "LINK", (1,), ("src_id",), max_rows=20)
    assert pinned is not None and pinned.equals(cached)


@pytest.mark.parametrize("mode", ["segmented-parquet", "csr"])
def test_incremental_adjacency_patches_only_touched_blocks(
    tmp_path: Path, mode: Layout, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = GraphArrowSettings(_env_file=None, ana_native_lazy_edges_enabled=True)
    with native_adjacency_layout(
        mode, segment_nodes=2, adaptive=True, read_cache_bytes=2**20, incremental=True
    ):
        writer = build_application(tmp_path, settings=settings)
        _seed(writer)
        writer.use_cases.graph.create_nodes_bulk(
            table=pa.table({"serial": [8]}), default_labels=("Probe",)
        )
        reader = build_application(tmp_path, settings=settings)
    graph = writer.use_cases.graph
    store = writer.repositories.graph
    assert isinstance(store, SegmentedGraphRepository)
    start = graph.capture_snapshot()
    loads = []
    original = store._load_segments

    def observe(files, column, predicates):
        loads.extend(file.path for file in files)
        return original(files, column, predicates)

    monkeypatch.setattr(store, "_load_segments", observe)

    def reject_full_rebuild(*args, **kwargs):
        pytest.fail("A small topology mutation rebuilt the relationship type")

    monkeypatch.setattr(store, "_write_segments", reject_full_rebuild)

    def expand(backend, seed):
        expanded = backend.call(
            "expand",
            {
                "from": seed,
                "source": "n",
                "relationship_type": "LINK",
                "target_label": "Probe",
                "as": "b",
            },
        )["handle"]
        rows = backend.call(
            "project", {"from": expanded, "select": [{"var": "b", "property": "serial"}]}
        )
        return backend.call("fetch", {"from": rows["handle"]})["rows"]

    with GraphArrowAgentBackend(reader) as pinned:
        seed = pinned.call(
            "node_search", {"label": "Probe", "property": "serial", "value": 0, "as": "n"}
        )["handle"]
        assert expand(pinned, seed) == [[0], [3], [3]]
        snapshot_store = writer.repositories.snapshot
        publish = snapshot_store.publish

        def verify_before_publication(manifest, *, base=None):
            assert expand(pinned, seed) == [[0], [3], [3]]
            assert reader.use_cases.graph.capture_snapshot().snapshot_id == base.snapshot_id
            return publish(manifest, base=base)

        monkeypatch.setattr(snapshot_store, "publish", verify_before_publication)
        # Also touches an empty destination bucket, and retains the old reader's view.
        _, edge = graph.create_edge(src_id=1, dst_id=9, rel_type="LINK", properties={})
        after_append = graph.capture_snapshot()
        assert len(loads) == 1
        assert ana_workflow(reader, 0) == [[0], [3], [3], [8]]
        assert select_nodes(reader, (9,), incoming=True)["edge_id"].to_pylist() == [edge.edge_id]

        loads.clear()
        # Remove a non-tail edge and one of two parallel edges.
        graph.delete_entities_batch(node_ids=(), edge_ids=(2, edge.edge_id))
        after_delete = graph.capture_snapshot()
        assert len(loads) == 3
        kept = {f.path for f in start.adjacency_by_source + start.adjacency_by_dest} - {
            f.path for f in after_append.adjacency_by_source + after_append.adjacency_by_dest
        }
        assert len(kept) == 1
        assert ana_workflow(reader, 0) == [[0], [3]]
        assert select_nodes(reader, (9,), incoming=True).num_rows == 0
        assert len(after_delete.adjacency_by_dest) == len(after_append.adjacency_by_dest) - 1
        assert expand(pinned, seed) == [[0], [3], [3]]


@pytest.mark.parametrize("mode", ["segmented-parquet", "csr"])
def test_incremental_adjacency_serializes_writers_on_one_native_instance(
    tmp_path: Path, mode: Layout
) -> None:
    settings = GraphArrowSettings(_env_file=None, ana_native_lazy_edges_enabled=True)
    with native_adjacency_layout(mode, segment_nodes=2, incremental=True):
        app = build_application(tmp_path, settings=settings)
    _seed(app)
    graph = app.use_cases.graph
    before = graph.capture_snapshot()

    def append(weight: int) -> int:
        _, edge = graph.create_edge(src_id=1, dst_id=4, rel_type="LINK", properties={"w": weight})
        return edge.edge_id

    with ThreadPoolExecutor(max_workers=10) as pool:
        appended = sorted(pool.map(append, range(10)))

    assert len(set(appended)) == 10
    after = graph.capture_snapshot()
    assert after.snapshot_id.value == before.snapshot_id.value + 10
    assert select_nodes(app, (1,)).sort_by("edge_id")["edge_id"].to_pylist() == [1, 2, 3, *appended]
    assert select_nodes(app, (4,), incoming=True).sort_by("edge_id")["edge_id"].to_pylist() == [
        2,
        3,
        *appended,
    ]
    pinned = app.repositories.graph.select_adjacency(before, "LINK", (1,), ("src_id",), max_rows=3)
    assert pinned is not None and pinned["edge_id"].to_pylist() == [1, 2, 3]


@pytest.mark.parametrize("mode", ["segmented-parquet", "csr"])
def test_native_experimental_adjacency_on_s3(
    moto_s3_filesystem: MotoS3Context, mode: Layout
) -> None:
    settings = GraphArrowSettings(_env_file=None, ana_native_lazy_edges_enabled=True)
    root = f"{moto_s3_filesystem.bucket_uri}/segments"
    with native_adjacency_layout(
        mode, segment_nodes=2, adaptive=True, read_cache_bytes=2**20, incremental=True
    ):
        app = build_application(root, settings=settings, filesystem=moto_s3_filesystem.filesystem)
        _seed(app)
        reopened = build_application(
            root, settings=settings, filesystem=moto_s3_filesystem.filesystem
        )
    assert select_nodes(reopened, (1,), incoming=True)["edge_id"].to_pylist() == [1, 4]
    assert ana_workflow(reopened, 0) == [[0], [3], [3]]
    graph = app.use_cases.graph
    _, edge = graph.create_edge(src_id=1, dst_id=8, rel_type="LINK", properties={})
    assert ana_workflow(reopened, 0) == [[0], [3], [3], [7]]
    graph.delete_entities_batch(node_ids=(), edge_ids=(edge.edge_id,))
    assert ana_workflow(reopened, 0) == [[0], [3], [3]]


@pytest.mark.parametrize("mode", ["segmented-parquet", "csr"])
def test_native_experimental_adjacency_through_bolt(tmp_path: Path, mode: Layout) -> None:
    settings = GraphArrowSettings(
        _env_file=None, bolt_port=0, bolt_host="127.0.0.1", snapshot_table_cache_max_bytes=0
    )
    with native_adjacency_layout(mode, segment_nodes=2):
        _seed(build_application(tmp_path, settings=settings))
        with run_bolt_server(tmp_path, settings=settings) as server:
            with GraphDatabase.driver(f"bolt://127.0.0.1:{server.port}", auth=None) as driver:
                with driver.session() as session:
                    result = session.run(
                        "MATCH (a:Probe {serial:0}) WITH a AS seed "
                        "MATCH (seed)-[:LINK]->(b:Probe) RETURN b.serial AS serial"
                    ).value()
    assert sorted(result) == [0, 3, 3]
