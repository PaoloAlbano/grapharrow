"""Verify that directed ID and property projections can read a small frontier."""

from pathlib import Path
from typing import Literal

import pytest

from grapharrow.app import GraphArrowApplication, build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.use_cases import GraphTransactionUseCase

pytestmark = pytest.mark.integration
HOP = "MATCH (a)-[:LINK]->(b) WHERE id(a)=$source RETURN id(b) AS neighbor"


@pytest.fixture(params=["native", "delta"])
def hop_db(tmp_path: Path, request: pytest.FixtureRequest) -> GraphArrowApplication:
    backend: Literal["native", "delta"] = request.param
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(
        tmp_path / "frontier",
        settings=GraphArrowSettings(storage_backend=backend, edge_parquet_range_size=2),
    )
    app.use_cases.cypher.execute(
        "CREATE (a:A)-[:LINK {weight:3}]->(b:B), (a)-[:LINK {weight:1}]->(b), (b)-[:LINK]->(b), "
        "(c:C)-[:LINK]->(d:D), (c)-[:LINK]->(d), (c)-[:LINK]->(d), (c)-[:OTHER]->(a)"
    )
    return app


@pytest.mark.parametrize(
    ("query", "params", "expected"),
    [
        (HOP, {"source": 1}, ({"neighbor": 2}, {"neighbor": 2})),
        (HOP, {"source": 999}, ()),
        (
            "MATCH (a)<-[r:LINK]-(b) WHERE id(a)=$source "
            "RETURN id(r) AS edge, id(b) AS neighbor ORDER BY edge",
            {"source": 2},
            ({"edge": 1, "neighbor": 1}, {"edge": 2, "neighbor": 1}, {"edge": 3, "neighbor": 2}),
        ),
        (
            "MATCH (a)-[:LINK]->(b) WHERE id(a) IN $sources "
            "RETURN id(b) AS neighbor ORDER BY neighbor SKIP 1 LIMIT 2",
            {"sources": [1, 2, 1]},
            ({"neighbor": 2}, {"neighbor": 2}),
        ),
        (HOP.replace("RETURN id", "RETURN DISTINCT id"), {"source": 1}, ({"neighbor": 2},)),
    ],
)
def test_id_expand_uses_only_the_selective_reader(
    hop_db: GraphArrowApplication,
    monkeypatch: pytest.MonkeyPatch,
    query: str,
    params: dict[str, object],
    expected: tuple[dict[str, int], ...],
) -> None:
    def fail(*args, **kwargs):
        pytest.fail("A selective ID expansion must not load a canonical table")

    for method in ("load_node_table", "load_edge_table"):
        monkeypatch.setattr(hop_db.repositories.graph, method, fail)
    if hop_db.storage_backend.name == "delta":
        monkeypatch.setattr(hop_db.repositories.graph, "_load_range_endpoints", fail)
    assert hop_db.use_cases.cypher.execute(query, params).rows == expected


@pytest.mark.parametrize(
    ("query", "params", "expected"),
    [
        (
            HOP.replace("id(a)=$source", "id(a) IN $sources"),
            {"sources": list(range(1, 34))},
            [2, 2, 2, 4, 4, 4],
        ),
        (HOP.replace("->(b)", "->(b:B)"), {"source": 1}, [2, 2]),
        (HOP.replace("]->", "]-"), {"source": 2}, [1, 1, 2]),
        (HOP.replace("id(a)=$source", "id(a)=$source AND id(b)=2"), {"source": 1}, [2, 2]),
    ],
)
def test_id_expand_declines_other_graph_dependencies(
    hop_db: GraphArrowApplication,
    monkeypatch: pytest.MonkeyPatch,
    query: str,
    params: dict[str, object],
    expected: list[int],
) -> None:
    def fail(*args, **kwargs):
        pytest.fail("This query must use the regular plan")

    monkeypatch.setattr(hop_db.use_cases.graph, "select_snapshot_adjacency", fail)
    assert (
        sorted(row["neighbor"] for row in hop_db.use_cases.cypher.execute(query, params).rows)
        == expected
    )


def test_id_expand_in_a_transaction_reads_uncommitted_relationships(
    hop_db: GraphArrowApplication,
) -> None:
    with GraphTransactionUseCase(hop_db.use_cases.graph) as transaction:
        cypher = hop_db.use_cases.cypher._transaction_executor(transaction)
        cypher.execute("MATCH (a:A), (d:D) CREATE (a)-[:LINK]->(d)")
        assert sorted(row["neighbor"] for row in cypher.execute(HOP, {"source": 1}).rows) == [
            2,
            2,
            4,
        ]
    assert hop_db.use_cases.cypher.execute(HOP, {"source": 1}).rows == (
        {"neighbor": 2},
        {"neighbor": 2},
    )


def test_id_expand_keeps_the_snapshot_captured_before_a_new_commit(
    hop_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    reader = build_application(hop_db.layout.root, settings=hop_db.settings)
    store = reader.repositories.graph
    select_adjacency = store.select_adjacency

    def advance_then_read(*args, **kwargs):
        hop_db.use_cases.graph.create_edge_record(
            src_id=1, dst_id=4, rel_type="LINK", properties={}
        )
        return select_adjacency(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(store, "select_adjacency", advance_then_read)
        assert reader.use_cases.cypher.execute(HOP, {"source": 1}).rows == (
            {"neighbor": 2},
            {"neighbor": 2},
        )
    assert sorted(
        row["neighbor"] for row in reader.use_cases.cypher.execute(HOP, {"source": 1}).rows
    ) == [2, 2, 4]


@pytest.mark.parametrize("hop_db", ["delta"], indirect=True)
def test_delta_id_expand_prunes_to_the_active_edge_range_and_reuses_the_read(
    hop_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    from grapharrow.storage.delta_graph import DeltaGraphStore

    store = hop_db.repositories.graph
    assert isinstance(store, DeltaGraphStore)
    load = store._read_edge_partitions
    partitions_read = []

    def observe(snapshot_id, partitions, expression, limit):
        partitions_read.append(partitions)
        return load(snapshot_id, partitions, expression, limit)

    monkeypatch.setattr(store, "_read_edge_partitions", observe)
    for _ in range(2):
        assert hop_db.use_cases.cypher.execute(HOP, {"source": 1}).rows == (
            {"neighbor": 2},
            {"neighbor": 2},
        )
    assert partitions_read == [("edges-00000000000000000000",)]


@pytest.mark.parametrize("hop_db", ["delta"], indirect=True)
def test_delta_expand_groups_dispersed_ranges_when_the_scan_is_small(
    hop_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*args, **kwargs):
        pytest.fail("Small dispersed frontiers should scan endpoint columns directly")

    store = hop_db.repositories.graph
    monkeypatch.setattr(store, "_load_range_endpoints", fail)
    monkeypatch.setattr(store, "load_edge_table", fail)
    query = (
        "MATCH (a)-[r:LINK]->(b) WHERE id(a) IN [1,3] "
        "RETURN r.weight AS weight ORDER BY id(r) LIMIT 1"
    )
    assert hop_db.use_cases.cypher.execute(query).rows == ({"weight": 3},)


@pytest.mark.parametrize(
    ("clause", "ordering", "edge_ids", "expected"),
    [
        ("", "id(r)", {2}, 1),
        (" AND r.weight > 1", "id(r) DESC", {1, 2, 3}, 3),
        ("", "r.weight DESC", {1, 2, 3}, 3),
    ],
)
def test_id_expand_loads_payloads_at_the_correct_stage(
    hop_db: GraphArrowApplication,
    monkeypatch: pytest.MonkeyPatch,
    clause: str,
    ordering: str,
    edge_ids: set[int],
    expected: int,
) -> None:
    store = hop_db.repositories.graph
    load = store.load_edge_property_payloads
    requests = []

    def observe(files, ids):
        requests.append(ids)
        return load(files, ids)

    def fail(*args, **kwargs):
        pytest.fail("The selective projection must not scan canonical graph tables")

    monkeypatch.setattr(store, "load_edge_property_payloads", observe)
    monkeypatch.setattr(store, "load_node_table", fail)
    monkeypatch.setattr(store, "load_edge_table", fail)
    bound = " IN [1,2]" if clause or ordering != "id(r)" else "=1"
    skip = " SKIP 1" if ordering == "id(r)" else ""
    result = hop_db.use_cases.cypher.execute(
        f"MATCH (a)-[r:LINK]->(b) WHERE id(a){bound}{clause} "
        f"RETURN id(b) AS neighbor, r.weight AS weight, r.absent AS missing "
        f"ORDER BY {ordering}{skip} LIMIT 1"
    )
    assert result.rows == ({"neighbor": 2, "weight": expected, "missing": None},)
    assert requests == [edge_ids]


def test_edge_payload_uses_the_same_snapshot_as_the_adjacency(
    hop_db: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    reader = build_application(hop_db.layout.root, settings=hop_db.settings)
    store = reader.repositories.graph
    select_adjacency = store.select_adjacency
    query = "MATCH (a)-[r:LINK]->(b) WHERE id(a)=1 RETURN r.weight AS weight ORDER BY id(r) LIMIT 1"

    def update_after_adjacency(*args, **kwargs):
        edges = select_adjacency(*args, **kwargs)
        hop_db.use_cases.graph.update_properties_batch(
            node_updates=(), edge_updates=((1, "weight", 9),)
        )
        return edges

    with monkeypatch.context() as patch:
        patch.setattr(store, "select_adjacency", update_after_adjacency)
        assert reader.use_cases.cypher.execute(query).rows == ({"weight": 3},)
    assert reader.use_cases.cypher.execute(query).rows == ({"weight": 9},)
