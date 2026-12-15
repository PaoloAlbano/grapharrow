"""Verify publication, retained snapshots and selective reads on RustFS."""

import json
import subprocess
import sys

import pyarrow as pa
import pytest

from grapharrow.app import build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.use_cases import GraphTransactionUseCase

pytestmark = [pytest.mark.integration, pytest.mark.rustfs]


def test_delta_rustfs_selective_relationship_reader_exits_cleanly(
    rustfs_database: tuple[str, GraphArrowSettings],
) -> None:
    pytest.importorskip("deltalake")
    address, settings = rustfs_database
    settings = settings.model_copy(update={"storage_backend": "delta"})
    writer = build_application(address, settings=settings)
    writer.use_cases.cypher.execute("CREATE (:A)-[:LINK {weight:3}]->(:B)")

    script = """
import json
import sys
import pyarrow as pa
from grapharrow.app import build_application
from grapharrow.config import GraphArrowSettings

pa.set_cpu_count(2)
pa.set_io_thread_count(2)
address, settings = json.load(sys.stdin)
reader = build_application(address, settings=GraphArrowSettings(_env_file=None, **settings))
query = "MATCH (a)-[r:LINK]->(b) WHERE id(a)=1 RETURN r.weight AS weight ORDER BY id(r) LIMIT 1"
print(json.dumps(reader.use_cases.cypher.execute(query).rows))
"""
    run = subprocess.run(
        [sys.executable, "-c", script],
        input=json.dumps([address, settings.model_dump(mode="json")]),
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    assert json.loads(run.stdout) == [{"weight": 3}]


def test_native_rustfs_readers_follow_commits_and_keep_previous_snapshots(
    rustfs_database: tuple[str, GraphArrowSettings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    address, settings = rustfs_database
    settings = settings.model_copy(update={"storage_backend": "native"})
    writer = build_application(address, settings=settings)
    writer.use_cases.cypher.execute(
        "CREATE (a:Probe {name:'a'})-[:LINK]->(:Probe {name:'b'}), (:Probe {name:'c'})"
    )
    reader = build_application(
        address, settings=settings.model_copy(update={"storage_read_only": True})
    )
    graph = reader.use_cases.graph
    before = graph.capture_snapshot()
    query = "MATCH (:Probe {name:'a'})-[:LINK]->(neighbor:Probe) RETURN neighbor.name AS name"
    assert list(reader.use_cases.cypher.execute(query).rows) == [{"name": "b"}]

    def fail() -> None:
        pytest.fail("The RustFS append must not materialize the full graph")

    with monkeypatch.context() as patch:
        patch.setattr(writer.use_cases.graph, "load_state", fail)
        edge = writer.use_cases.graph.create_edge_record(
            src_id=1, dst_id=3, rel_type="LINK", properties={}
        )
    appended = graph.capture_snapshot()
    assert appended.parent_snapshot_id == before.snapshot_id
    assert sorted(row["name"] for row in reader.use_cases.cypher.execute(query).rows) == ["b", "c"]
    assert [row.edge_id for row in graph.load_state(snapshot=before).edges] == [1]

    writer.use_cases.graph.delete_entities_batch(node_ids=(), edge_ids=(edge.edge_id,))
    assert graph.capture_snapshot().parent_snapshot_id == appended.snapshot_id
    assert list(reader.use_cases.cypher.execute(query).rows) == [{"name": "b"}]
    assert [row.edge_id for row in graph.load_state(snapshot=appended).edges] == [1, edge.edge_id]


@pytest.mark.parametrize("distributed", [False, True])
def test_native_rustfs_publishes_one_snapshot_for_a_batch(
    rustfs_database: tuple[str, GraphArrowSettings],
    monkeypatch: pytest.MonkeyPatch,
    distributed: bool,
) -> None:
    address, settings = rustfs_database
    settings = settings.model_copy(
        update={"storage_backend": "native", "edge_parquet_range_size": 2}
    )
    writer = build_application(address, settings=settings)
    graph = writer.use_cases.graph
    node_count = 8193 if distributed else 4
    graph.create_nodes_bulk(table=pa.table({"value": [None] * node_count}), default_labels=("N",))
    graph.create_edge_record(src_id=1, dst_id=2, rel_type="LINK", properties={})
    reader = build_application(
        address, settings=settings.model_copy(update={"storage_read_only": True})
    ).use_cases.graph
    before = reader.capture_snapshot()
    sources = [1, node_count, 1] if distributed else [1, 1, 1]
    targets = [node_count, 2, node_count]

    def fail() -> None:
        pytest.fail("The RustFS batch must not materialize the full graph")

    with monkeypatch.context() as patch:
        patch.setattr(graph, "load_state", fail)
        rows = pa.table({"src_id": sources, "dst_id": targets, "rel_type": ["LINK"] * 3})
        edges = graph.create_edge_records_bulk(table=rows)
    after = reader.capture_snapshot()
    assert after.snapshot_id.value == before.snapshot_id.value + 1
    assert after.parent_snapshot_id == before.snapshot_id
    assert [file.row_count for file in after.edges] == [2, 2]
    assert len(set(after.adjacency_by_source) - set(before.adjacency_by_source)) == (
        2 if distributed else 1
    )
    assert [edge.edge_id for edge in reader.load_state(snapshot=before).edges] == [1]
    assert reader.load_state().edges[1:] == edges
    assert writer.use_cases.admin.verify(verify_checksums=True).ok


def test_native_rustfs_match_create_publishes_one_snapshot(
    rustfs_database: tuple[str, GraphArrowSettings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    address, settings = rustfs_database
    settings = settings.model_copy(
        update={"storage_backend": "native", "edge_parquet_range_size": 2}
    )
    writer = build_application(address, settings=settings)
    writer.use_cases.cypher.execute("CREATE (:A)-[:LINK]->(:B), (:A), (:B)")
    reader = build_application(
        address, settings=settings.model_copy(update={"storage_read_only": True})
    ).use_cases.graph
    before = reader.capture_snapshot()

    def fail(*args, **kwargs):
        pytest.fail("The RustFS batch must not open a full graph transaction")

    monkeypatch.setattr(GraphTransactionUseCase, "__init__", fail)
    result = writer.use_cases.cypher.execute(
        "MATCH (a:A), (b:B) CREATE (a)-[:LINK]->(b) RETURN count(*) AS created"
    )
    after = reader.capture_snapshot()
    assert result.rows == ({"created": 4},)
    assert after.snapshot_id.value == before.snapshot_id.value + 1
    assert after.parent_snapshot_id == before.snapshot_id
    assert [file.row_count for file in after.edges] == [2, 2, 1]
    assert [edge.edge_id for edge in reader.load_state(snapshot=before).edges] == [1]
    assert [edge.edge_id for edge in reader.load_state().edges] == [1, 2, 3, 4, 5]
