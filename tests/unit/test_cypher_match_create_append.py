"""Verify snapshot-bound Native appends for Cypher autocommit writes."""

from collections import Counter
from pathlib import Path
from typing import Never

import pytest

from grapharrow.app import GraphArrowApplication, build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.core.errors import QueryError, WriteConflictError
from grapharrow.use_cases import CypherQueryUseCase, GraphTransactionUseCase

MATCH = "MATCH (a:Probe {seed:1}), (b:Probe {seed:2}) "
CREATE = "CREATE (a)-[:LINK]->(b) "
COUNT = "RETURN count(*) AS created"


@pytest.fixture
def append_db(tmp_path: Path) -> GraphArrowApplication:
    app = build_application(tmp_path / "db", settings=GraphArrowSettings(storage_backend="native"))
    app.use_cases.cypher.execute(
        "CREATE (a:Probe {seed:1, id:'a'})-[:LINK]->(b:Probe {seed:2, id:'b'}), "
        "(:Probe {seed:1, id:'c'}), (:Probe {seed:2, id:'d'})"
    )
    return app


def _fail_full_write(*args: object, **kwargs: object) -> Never:
    pytest.fail("The Native append must not open a full graph transaction")


def test_native_match_create_appends_all_rows_before_limiting_the_result(
    append_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph, cypher = append_db.use_cases.graph, append_db.use_cases.cypher
    before = graph.capture_snapshot()
    with monkeypatch.context() as patch:
        patch.setattr(GraphTransactionUseCase, "__init__", _fail_full_write)
        result = cypher.execute(
            MATCH
            + "CREATE (a)<-[:LINK]-(b), (a)-[:LINK]->(b), (a)-[:LINK]->(b) "
            + "RETURN a.id AS source, b.id AS target ORDER BY source, target LIMIT 1"
        )
    assert result.rows == ({"source": "a", "target": "b"},)
    state = graph.load_state()
    assert state.snapshot.parent_snapshot_id == before.snapshot_id
    assert state.snapshot.nodes == before.nodes
    created = state.edges[1:]
    assert [edge.edge_id for edge in created] == list(range(2, 14))
    expected = Counter(
        {(source, target): 2 for source in (1, 3) for target in (2, 4)}
        | {(target, source): 1 for source in (1, 3) for target in (2, 4)}
    )
    assert Counter((edge.src_id, edge.dst_id) for edge in created) == expected


def test_native_match_create_can_match_relationships(
    append_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    cypher = append_db.use_cases.cypher
    with monkeypatch.context() as patch:
        patch.setattr(GraphTransactionUseCase, "__init__", _fail_full_write)
        result = cypher.execute(
            "MATCH (a:Probe)-[:LINK]->(b:Probe) CREATE (a)<-[:LINK]-(b) " + COUNT
        )
    assert result.rows == ({"created": 1},)
    assert [
        (edge.src_id, edge.dst_id) for edge in append_db.use_cases.graph.load_state().edges
    ] == [(1, 2), (2, 1)]


def test_native_match_create_appends_parameter_properties_to_existing_schema(
    append_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph, cypher = append_db.use_cases.graph, append_db.use_cases.cypher
    cypher.execute(MATCH + "CREATE (a)-[:LINK {weight:1}]->(b)")
    monkeypatch.setattr(GraphTransactionUseCase, "__init__", _fail_full_write)
    result = cypher.execute(
        MATCH + "CREATE (a)-[:LINK {weight:$weight, ignored:null}]->(b) " + COUNT,
        {"weight": 8},
    )
    assert result.rows == ({"created": 4},)
    assert [edge.properties for edge in graph.load_state().edges[-4:]] == [{"weight": 8}] * 4


def test_native_match_create_empty_match_leaves_head_unchanged(
    append_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = append_db.use_cases.graph.capture_snapshot()
    monkeypatch.setattr(GraphTransactionUseCase, "__init__", _fail_full_write)
    result = append_db.use_cases.cypher.execute(MATCH.replace("seed:1", "seed:99") + CREATE + COUNT)
    assert result.rows == ({"created": 0},)
    assert append_db.use_cases.graph.capture_snapshot() == before


def test_native_match_create_rolls_back_if_return_fails(
    append_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph, cypher = append_db.use_cases.graph, append_db.use_cases.cypher
    before = graph.capture_snapshot()

    def fail_result(*args: object, **kwargs: object) -> Never:
        raise QueryError("Result projection failed")

    monkeypatch.setattr(GraphTransactionUseCase, "__init__", _fail_full_write)
    monkeypatch.setattr(cypher, "_finalize_table_query_result", fail_result)
    with pytest.raises(QueryError, match="Result projection failed"):
        cypher.execute(MATCH + CREATE + COUNT)
    assert graph.capture_snapshot() == before


@pytest.mark.parametrize("fallback", [False, True])
def test_native_match_create_rejects_a_head_change_after_match(
    append_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch, fallback: bool
) -> None:
    graph, cypher = append_db.use_cases.graph, append_db.use_cases.cypher
    before = graph.capture_snapshot()
    original_match = cypher._match_rows

    def advance_head(*args, **kwargs):
        state = kwargs["state"]
        rows = original_match(*args, **kwargs)
        assert state.snapshot == before
        graph.create_edge_record(src_id=3, dst_id=2, rel_type="LINK", properties={})
        return rows

    if not fallback:
        monkeypatch.setattr(GraphTransactionUseCase, "__init__", _fail_full_write)
    monkeypatch.setattr(cypher, "_match_rows", advance_head)
    create = "CREATE (a)-[:LINK {weight:4}]->(b) " if fallback else CREATE
    with pytest.raises(WriteConflictError):
        cypher.execute(MATCH + create + COUNT)
    state = graph.load_state()
    assert state.snapshot.parent_snapshot_id == before.snapshot_id
    assert [(edge.src_id, edge.dst_id) for edge in state.edges] == [(1, 2), (3, 2)]


def test_native_match_create_falls_back_when_relationship_properties_change(
    append_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph, cypher = append_db.use_cases.graph, append_db.use_cases.cypher
    before = graph.capture_snapshot()
    original_match = CypherQueryUseCase._match_rows

    def match_once(executor, *args, **kwargs):
        assert executor is cypher
        assert kwargs["state"].snapshot == before
        return original_match(executor, *args, **kwargs)

    monkeypatch.setattr(CypherQueryUseCase, "_match_rows", match_once)
    result = cypher.execute(
        MATCH + "CREATE (a)-[:LINK {weight:$weight}]->(b) " + COUNT, {"weight": 4}
    )
    assert result.rows == ({"created": 4},)
    state = graph.load_state()
    assert state.snapshot.parent_snapshot_id == before.snapshot_id
    assert [edge.properties for edge in state.edges[1:]] == [{"weight": 4}] * 4


def test_explicit_match_create_is_visible_only_inside_the_uncommitted_transaction(
    append_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = append_db.use_cases.graph
    before = graph.capture_snapshot()
    monkeypatch.setattr(graph, "append_edges", _fail_full_write)
    with GraphTransactionUseCase(graph) as transaction:
        cypher = CypherQueryUseCase(transaction)
        assert cypher.execute(MATCH + CREATE + COUNT).rows == ({"created": 4},)
        assert len(transaction.load_state().edges) == 5
        assert graph.capture_snapshot() == before
    assert graph.capture_snapshot() == before
