"""Verify publication and retained Native snapshots on RustFS."""

import pytest

from grapharrow.app import build_application
from grapharrow.config import GraphArrowSettings

pytestmark = [pytest.mark.integration, pytest.mark.rustfs]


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
