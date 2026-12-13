"""Verify simple Cypher count plans against Native and Delta snapshots."""

from dataclasses import replace
from pathlib import Path
from typing import Literal

import pytest

from grapharrow.app import GraphArrowApplication, build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.use_cases import GraphTransactionUseCase

pytestmark = pytest.mark.integration
COUNT = "MATCH ()-[r:R]->() RETURN count(r) AS total"


@pytest.fixture(params=["native", "delta"])
def count_db(tmp_path: Path, request: pytest.FixtureRequest) -> GraphArrowApplication:
    backend: Literal["native", "delta"] = request.param
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(
        tmp_path / "counts", settings=GraphArrowSettings(storage_backend=backend)
    )
    app.use_cases.cypher.execute(
        "CREATE (a:A)-[:R {value:1}]->(b:B), (a)-[:R]->(a), "
        "(a)-[:S]->(b), (b)-[:`edge kind`]->(a), (:Other)"
    )
    return app


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (COUNT, ({"total": 2},)),
        (
            "MATCH (a)<-[r:R]-(b) "
            "RETURN count(a) AS endpoints, count(r) AS relationships, count(*) AS rows",
            ({"endpoints": 2, "relationships": 2, "rows": 2},),
        ),
        ("MATCH ()-->() RETURN count(*) AS total", ({"total": 4},)),
        ("MATCH ()-[r:Absent]->() RETURN count(r) AS total", ({"total": 0},)),
        ("MATCH ()-[r:`edge kind`]->() RETURN count(r) AS total", ({"total": 1},)),
        ("MATCH (n) RETURN count(n) AS total", ({"total": 3},)),
        (COUNT + " SKIP 1", ()),
        (COUNT + " LIMIT 0", ()),
    ],
)
def test_snapshot_count_avoids_canonical_and_derived_data_reads(
    count_db: GraphArrowApplication,
    monkeypatch: pytest.MonkeyPatch,
    query: str,
    expected: tuple[dict[str, int], ...],
) -> None:
    def fail(*args, **kwargs):
        pytest.fail("A metadata count must not load graph data")

    for method in (
        "load_node_table",
        "load_edge_table",
        "load_edge_property_table",
        "load_adjacency_by_source_table",
        "load_adjacency_by_dest_table",
    ):
        monkeypatch.setattr(count_db.repositories.graph, method, fail)
    cypher = count_db.use_cases.cypher
    assert cypher.execute(query).rows == expected


@pytest.mark.parametrize(
    ("query", "count"),
    [
        ("MATCH ()-[r:R]-() RETURN count(r) AS total", 3),
        ("MATCH (n)-[r:R]->(n) RETURN count(r) AS total", 1),
        ("MATCH ()-[r:R|S]->() RETURN count(r) AS total", 3),
        ("MATCH (a:A)-[r:R]->(b:B) RETURN count(r) AS total", 1),
        ("MATCH ()-[r:R {value:1}]->() RETURN count(r) AS total", 1),
        ("MATCH ()-[r:R]->() WHERE r.value IS NOT NULL RETURN count(*) AS total", 1),
        ("MATCH ()-[r:R]->() RETURN count(r.value) AS total", 1),
        ("MATCH (a)-[:R]->() RETURN count(DISTINCT a) AS total", 1),
        ("MATCH (n:Other) RETURN count(n) AS total", 1),
        ("OPTIONAL MATCH ()-[r:Absent]->() RETURN count(r) AS total", 0),
    ],
)
def test_snapshot_count_falls_back_when_rows_depend_on_graph_data(
    count_db: GraphArrowApplication,
    monkeypatch: pytest.MonkeyPatch,
    query: str,
    count: int,
) -> None:
    graph = count_db.use_cases.graph

    def fail(*args, **kwargs):
        pytest.fail("A count dependent on graph data must use the regular plan")

    monkeypatch.setattr(graph, "count_snapshot_relationships", fail)
    assert count_db.use_cases.cypher.execute(query).rows == ({"total": count},)


def test_snapshot_count_uses_one_published_version(
    count_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = GraphArrowSettings(storage_backend=count_db.storage_backend.name)
    reader = build_application(count_db.layout.root, settings=settings)
    graph = reader.use_cases.graph
    capture = graph.capture_snapshot

    def advance_after_capture():
        snapshot = capture()
        count_db.use_cases.cypher.execute("CREATE (:A)-[:R]->(:B)")
        return snapshot

    with monkeypatch.context() as patch:
        patch.setattr(graph, "capture_snapshot", advance_after_capture)
        assert reader.use_cases.cypher.execute(COUNT).rows == ({"total": 2},)
    assert reader.use_cases.cypher.execute(COUNT).rows == ({"total": 3},)


def test_snapshot_count_preserves_uncommitted_transaction_reads(
    count_db: GraphArrowApplication,
) -> None:
    with GraphTransactionUseCase(count_db.use_cases.graph) as transaction:
        executor = count_db.use_cases.cypher._transaction_executor(transaction)
        executor.execute("CREATE (:A)-[:R]->(:B)")
        assert executor.execute(COUNT).rows == ({"total": 3},)
        assert count_db.use_cases.cypher.execute(COUNT).rows == ({"total": 2},)


def test_incomplete_adjacency_metadata_falls_back_to_graph_data(
    count_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = count_db.use_cases.graph
    incomplete = replace(graph.capture_snapshot(), adjacency_by_source=())
    assert graph.count_snapshot_relationships(incomplete, "R") is None
    monkeypatch.setattr(graph, "capture_snapshot", lambda: incomplete)
    assert count_db.use_cases.cypher.execute(COUNT).rows == ({"total": 2},)
