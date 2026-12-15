"""Verify bounded path generation through the public Cypher entry point."""

from contextlib import contextmanager
from pathlib import Path
from typing import Literal

import pyarrow as pa
import pytest

from grapharrow.app import GraphArrowApplication, build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.core.errors import QueryError
from grapharrow.database import Database
from grapharrow.repositories.graph import GraphRepository
from grapharrow.use_cases import cypher_path_limit

pytestmark = pytest.mark.integration


@pytest.fixture(params=["native", "delta"])
def settings(request: pytest.FixtureRequest) -> GraphArrowSettings:
    backend: Literal["native", "delta"] = request.param
    if backend == "delta":
        pytest.importorskip("deltalake")
    return GraphArrowSettings(storage_backend=backend)


@pytest.fixture
def app(tmp_path: Path, settings: GraphArrowSettings) -> GraphArrowApplication:
    instance = build_application(tmp_path / "paths", settings=settings)
    instance.use_cases.cypher.execute(
        "CREATE (a:A {serial:1}), (b:B {serial:2}), (c:C {serial:3}), "
        "(a)-[:LINK {weight:1}]->(b), (a)-[:LINK {weight:2}]->(b), "
        "(b)-[:LINK {weight:3}]->(c), (c)-[:LINK {weight:4}]->(a), "
        "(a)-[:LINK {weight:5}]->(a)"
    )
    return instance


def _signature(path):
    return tuple(node["id"] for node in path["nodes"]), tuple(
        edge["id"] for edge in path["relationships"]
    )


@pytest.mark.parametrize("limit", [0, 1, 100])
def test_path_limit_stops_generation(
    app: GraphArrowApplication, limit: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    cypher = app.use_cases.cypher
    query = "MATCH p=(:A {serial:1})-[:LINK*1..3]->() RETURN p AS route"
    full = {_signature(row["route"]): row for row in cypher.execute(query).rows}
    expected = min(limit, len(full))
    emitted = []
    generate = cypher_path_limit._iter_paths

    def observe(*args, **kwargs):
        for path in generate(*args, **kwargs):
            emitted.append(path)
            assert len(emitted) <= expected
            yield path

    monkeypatch.setattr(cypher_path_limit, "_iter_paths", observe)
    if limit == 0:

        def fail(*args, **kwargs):
            pytest.fail("A zero limit should return before borrowing the graph")

        monkeypatch.setattr(app.use_cases.graph, "borrow_tabular_state", fail)
    result = cypher.execute(query + " LIMIT $page_size", {"page_size": limit})
    assert result.columns == ("route",)
    assert len(result.rows) == len(emitted) == expected
    assert len({_signature(row["route"]) for row in result.rows}) == expected
    assert all(row == full[_signature(row["route"])] for row in result.rows)


@pytest.mark.parametrize(
    "pattern",
    [
        "(:A)<-[:LINK*2..3]-(:B {serial:2})",
        "(:A)-[:LINK*0..2]-()",
        "(a:A)-[:LINK*1..3]->(a)",
    ],
)
def test_limited_path_keeps_direction_and_physical_relationships(
    app: GraphArrowApplication, pattern: str
) -> None:
    cypher = app.use_cases.cypher
    query = f"MATCH p={pattern} RETURN p"
    full = {_signature(row["p"]): row for row in cypher.execute(query).rows}
    assert full
    result = cypher.execute(query + " LIMIT 100").rows
    assert len(result) == len(full)
    assert {_signature(row["p"]): row for row in result} == full


@pytest.mark.parametrize(
    ("clause", "expected"), [("ORDER BY length(p) DESC LIMIT 1", 1), ("LIMIT 1 + 1", 2)]
)
def test_complex_path_limit_uses_the_regular_pipeline(
    app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch, clause: str, expected: int
) -> None:
    def fail(*args, **kwargs):
        pytest.fail("This path query should retain its regular projection")

    monkeypatch.setattr(cypher_path_limit, "_iter_paths", fail)
    result = app.use_cases.cypher.execute(f"MATCH p=(:A)-[:LINK*1..3]->() RETURN p {clause}")
    assert len(result.rows) == expected
    if clause.startswith("ORDER"):
        assert len(result.rows[0]["p"]["relationships"]) == 3


def test_negative_parameterized_limit_is_rejected(app: GraphArrowApplication) -> None:
    with pytest.raises(QueryError) as error:
        app.use_cases.cypher.execute(
            "MATCH p=(:A)-[:LINK*1..3]->() RETURN p LIMIT $page_size", {"page_size": -1}
        )
    assert error.value.detail == "NegativeIntegerArgument"


def test_ten_hop_paths_read_only_reached_edges(
    app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = app.use_cases.graph
    graph.create_nodes_bulk(
        table=pa.table({"serial": list(range(4, 17))}), default_labels=("Probe",)
    )
    graph.create_edges_bulk(
        table=pa.table(
            {
                "src_id": [*range(4, 14), 15],
                "dst_id": [*range(5, 15), 16],
                "rel_type": ["CHAIN"] * 11,
                "weight": list(range(11)),
            }
        )
    )
    query = "MATCH p=(:Probe {serial:4})-[:CHAIN*10]->() RETURN p LIMIT 1"
    load_payloads = graph.load_edge_property_payloads
    hydrated = []

    def observe(snapshot, edge_ids):
        rows = load_payloads(snapshot, edge_ids)
        hydrated.extend(rows["edge_id"].to_pylist())
        return rows

    def fail(*args, **kwargs):
        pytest.fail("A narrow ten-hop traversal should not borrow canonical relationships")

    monkeypatch.setattr(graph, "load_edge_property_payloads", observe)
    monkeypatch.setattr(graph, "borrow_edge_table", fail)
    monkeypatch.setattr(graph, "load_adjacency_by_source_table", fail)
    segments_read = []
    store = app.repositories.graph
    if isinstance(store, GraphRepository):
        read_segments = store._read_adjacency_segments

        def count_segments(files, *args, **kwargs):
            segments_read.extend(files)
            return read_segments(files, *args, **kwargs)

        monkeypatch.setattr(store, "_read_adjacency_segments", count_segments)
    (row,) = app.use_cases.cypher.execute(query).rows
    path = row["p"]
    assert [node["properties"]["serial"] for node in path["nodes"]] == list(range(4, 15))
    assert [edge["properties"]["weight"] for edge in path["relationships"]] == list(range(10))
    assert set(hydrated) == {edge["id"] for edge in path["relationships"]}
    assert app.use_cases.cypher.execute(
        "MATCH (:Probe {serial:4})-[:CHAIN*9..10]->(b) RETURN DISTINCT b.serial AS serial"
    ).rows == ({"serial": 13}, {"serial": 14})
    if isinstance(store, GraphRepository):
        assert len(segments_read) == 1


def test_path_pages_retain_their_snapshot_after_a_write(
    app: GraphArrowApplication,
    tmp_path: Path,
    settings: GraphArrowSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = Database(tmp_path / "paths", settings=settings)
    query = "MATCH p=(:A {serial:1})-[:LINK*0..10]->() RETURN p AS route"
    cypher = app.use_cases.cypher
    before = {_signature(row["route"]): row for row in cypher.execute(query).rows}
    assert len(before) > 3

    graph = db._app.use_cases.graph
    load = graph.load_edge_property_payloads
    hydrated: set[int] = set()

    def observe(snapshot, edge_ids):
        assert hydrated.isdisjoint(edge_ids)
        hydrated.update(edge_ids)
        return load(snapshot, edge_ids)

    with monkeypatch.context() as page_reads:
        page_reads.setattr(graph, "load_edge_property_payloads", observe)
        with db.path_pages(query, page_size=2) as pages:
            first = next(pages)
            assert first.columns == ("route",)
            cypher.execute("MATCH ()-[r:LINK]->() SET r.weight = 99")
            remaining = list(pages)
    assert hydrated == {
        edge["id"] for row in before.values() for edge in row["route"]["relationships"]
    }
    assert all(1 <= len(page.rows) <= 2 for page in [first, *remaining])
    rows = [row for page in [first, *remaining] for row in page.rows]
    assert len(rows) == len(before)
    assert {_signature(row["route"]): row for row in rows} == before
    assert any(row != before[_signature(row["route"])] for row in cypher.execute(query).rows)

    with db.path_pages(query + " LIMIT $cap", {"cap": 0}, page_size=2) as pages:
        assert list(pages) == []
    with db.path_pages(query + " LIMIT $cap", {"cap": 3}, page_size=2) as pages:
        assert [len(page.rows) for page in pages] == [2, 1]
    with db.path_pages(query, page_size=1) as pages:
        assert len(next(pages).rows) == 1
    assert list(pages) == []
    with pytest.raises(ValueError, match="positive integer"), db.path_pages(query, page_size=0):
        pytest.fail("Invalid page sizes must fail before reading")
    with (
        pytest.raises(QueryError, match="unordered named path"),
        db.path_pages(query + " ORDER BY length(p)"),
    ):
        pytest.fail("Ordered paths must use the regular projection")


def test_native_traversal_can_select_from_a_dense_segment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = build_application(
        tmp_path / "dense", settings=GraphArrowSettings(storage_backend="native")
    )
    graph = app.use_cases.graph
    graph.create_nodes_bulk(
        table=pa.table({"serial": list(range(1, 14))}), default_labels=("Probe",)
    )
    background = 33_000
    graph.create_edge_records_bulk(
        table=pa.table(
            {
                "src_id": [*range(1, 11), *([12] * background)],
                "dst_id": [*range(2, 12), *([13] * background)],
                "rel_type": ["LINK"] * (10 + background),
            }
        )
    )

    def fail(**_):
        pytest.fail("A dense segment still supports selective traversal of a sparse neighborhood")

    monkeypatch.setattr(graph, "load_adjacency_by_source_table", fail)
    result = app.use_cases.cypher.execute(
        "MATCH (:Probe {serial:1})-[:LINK*10]->(b) RETURN DISTINCT b.serial AS serial"
    )
    assert result.rows == ({"serial": 11},)


@pytest.mark.parametrize("consumer_raises", [False, True])
def test_path_pages_release_snapshot_and_slot_on_early_exit(
    app: GraphArrowApplication,
    settings: GraphArrowSettings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    consumer_raises: bool,
) -> None:
    db = Database(
        tmp_path / "paths",
        settings=settings.model_copy(update={"cypher_max_concurrent_queries": 1}),
    )
    backend = db._app.storage_backend
    original = backend.borrow_current_snapshot
    pinned = []

    @contextmanager
    def observe_snapshot():
        with original() as snapshot:
            pinned.append(snapshot.snapshot_id)
            try:
                yield snapshot
            finally:
                pinned.pop()

    monkeypatch.setattr(backend, "borrow_current_snapshot", observe_snapshot)
    query = "MATCH p=(:A {serial:1})-[:LINK*1..10]->() RETURN p"

    def first_page() -> None:
        with db.path_pages(query, page_size=1) as pages:
            assert len(next(pages).rows) == 1
            assert len(pinned) == 1
            with pytest.raises(QueryError) as error, db.path_pages(query):
                pytest.fail("The active cursor should hold the only available slot")
            assert error.value.detail == "ConcurrentQueryLimit"
            if consumer_raises:
                raise RuntimeError("Stopped while consuming a page")

    if consumer_raises:
        with pytest.raises(RuntimeError, match="Stopped while consuming a page"):
            first_page()
    else:
        first_page()
    assert pinned == []
    with db.path_pages(query, page_size=1) as next_cursor:
        assert len(next(next_cursor).rows) == 1
    assert pinned == []
