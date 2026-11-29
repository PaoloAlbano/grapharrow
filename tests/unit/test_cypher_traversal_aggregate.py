from pathlib import Path

import pytest

from grapharrow.app import build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.domain.records import EdgeRecord, NodeRecord
from grapharrow.use_cases import cypher_traversal_aggregate as traversal

NODES = (
    NodeRecord(3, ("Node", "Start"), {"score": 8, "ratio": 0.75}),
    NodeRecord(9, ("Node", "Finish"), {"score": -3, "ratio": 1.5}),
    NodeRecord(42, ("Node", "Finish"), {"score": 5, "ratio": 0.5}),
    NodeRecord(97, ("Node", "Finish"), {}),
)
EDGES = (
    EdgeRecord(1, "LINK", 3, 9, {}),
    EdgeRecord(4, "LINK", 3, 9, {}),
    EdgeRecord(17, "LINK", 9, 9, {}),
    EdgeRecord(18, "LINK", 9, 9, {}),
    EdgeRecord(20, "ALSO", 9, 42, {}),
    EdgeRecord(88, "LINK", 9, 97, {}),
    EdgeRecord(91, "ALSO", 42, 3, {}),
)


@pytest.mark.parametrize("backend", ["native", "delta"])
def test_two_hop_aggregates_reduce_path_rows_without_changing_multiplicity(
    tmp_path: Path, backend: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(tmp_path / "db", settings=GraphArrowSettings(storage_backend=backend))
    graph = app.use_cases.graph
    graph.publish_records(previous_state=graph.load_state(), new_nodes=NODES, new_edges=EDGES)
    run = app.use_cases.cypher.execute
    paths = (
        "(a:Node:Start)-[:LINK]->(b:Node)-[:LINK|ALSO]->(c:Finish)",
        "(a:Node)-[:LINK]->(b:Node)<-[:LINK]-(c:Finish)",
        "(a:Node)<-[:LINK]-(b:Node)-[:LINK]->(c:Finish)",
        "(a:Node)<-[:LINK]-(b:Node)<-[:LINK]-(c:Finish)",
        "(a:Node)-->(b:Node)-->(c:Finish)",
        "(a:Node:Missing)-[:LINK]->(b:Node)-[:LINK]->(c:Finish)",
    )
    queries = [
        f"MATCH {path} RETURN count(*) AS paths, count(c) AS nodes, "
        "count(c.score) AS values, sum(c.score) AS score, count(c.missing) AS missing"
        for path in paths
    ]
    actual = [run(query) for query in queries]
    with monkeypatch.context() as patch:

        def reject_materialized_join(*args: object, **kwargs: object) -> None:
            pytest.fail("Two-hop aggregates must not materialize path bindings.")

        patch.setattr(app.use_cases.cypher._tabular, "inner_join", reject_materialized_join)
        assert [run(query) for query in queries] == actual
    monkeypatch.setattr(traversal, "try_aggregate_two_hop_path", lambda *args, **kwargs: None)
    assert [run(query) for query in queries] == actual
    assert actual[0].rows == ({"paths": 8, "nodes": 8, "values": 6, "score": -2, "missing": 0},)
    assert actual[-1].rows == ({"paths": 0, "nodes": 0, "values": 0, "score": None, "missing": 0},)


def test_two_hop_aggregation_preserves_float_and_distinct_fallbacks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = build_application(tmp_path / "db")
    graph = app.use_cases.graph
    graph.publish_records(previous_state=graph.load_state(), new_nodes=NODES, new_edges=EDGES)
    run = app.use_cases.cypher.execute
    path = "MATCH (:Start)-[:LINK]->(:Node)-[:LINK|ALSO]->(c:Finish) "
    queries = (
        path + "RETURN sum(c.ratio) AS total",
        path + "RETURN count(DISTINCT c.score) AS values",
    )
    expected = [run(query) for query in queries]
    monkeypatch.setattr(traversal, "try_aggregate_two_hop_path", lambda *args, **kwargs: None)
    assert [run(query) for query in queries] == expected


def test_two_hop_aggregation_reads_pending_transaction_changes(tmp_path: Path) -> None:
    from grapharrow import Database

    database = Database(tmp_path / "db")
    with database.write_transaction() as session:
        session.query("CREATE (:Start)-[:R]->(:Middle)-[:R]->(:End {score:4})")
        query = (
            "MATCH (:Start)-[:R]->(:Middle)-[:R]->(c:End) "
            "RETURN count(*) AS paths, sum(c.score) AS total"
        )
        assert session.query(query).rows == ({"paths": 1, "total": 4},)
        session.query("MATCH (c:End) SET c.score = -2")
        assert session.query(query).rows == ({"paths": 1, "total": -2},)
