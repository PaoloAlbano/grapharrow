"""Verify endpoint-only traversals retain directed relationship uniqueness."""

from pathlib import Path
from typing import Literal

import pyarrow as pa
import pytest

from grapharrow.app import build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.use_cases import cypher
from grapharrow.use_cases.cypher_traversal_projection import DeferredNodeProperties

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("backend", ["native", "delta"])
@pytest.mark.parametrize(
    "edges",
    [
        [(1, 2), (2, 1)],
        [(1, 2), (1, 2), (2, 1)],
        [(1, 2), (2, 3), (3, 2)],
        [(1, 1), (1, 1), (1, 1), (1, 2), (2, 3), (3, 1), (2, 3)],
    ],
)
def test_distinct_terminals_match_exhaustive_relationship_trails(
    tmp_path: Path,
    backend: Literal["native", "delta"],
    edges: list[tuple[int, int]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(tmp_path / "db", settings=GraphArrowSettings(storage_backend=backend))
    graph = app.use_cases.graph
    graph.create_nodes_bulk(table=pa.table({"serial": [1, 2, 3]}), default_labels=("Probe",))
    graph.create_edges_bulk(
        table=pa.table(
            {
                "src_id": [source for source, _ in edges],
                "dst_id": [target for _, target in edges],
                "rel_type": ["LINK"] * len(edges),
            }
        )
    )
    frontier: list[tuple[int, frozenset[int]]] = [(1, frozenset())]
    endpoints: dict[int, set[int]] = {}
    for depth in range(1, 6):
        frontier = [
            (target, used | {edge_id})
            for node, used in frontier
            for edge_id, (source, target) in enumerate(edges)
            if source == node and edge_id not in used
        ]
        endpoints[depth] = {node for node, _ in frontier}

    visited = []
    expand = cypher._distinct_endpoint_ids_with_relationship_uniqueness

    def observe(**kwargs):
        visited.append((kwargs["min_hops"], kwargs["max_hops"]))
        return expand(**kwargs)

    monkeypatch.setattr(cypher, "_distinct_endpoint_ids_with_relationship_uniqueness", observe)
    ranges = ((3, 3), (4, 4), (5, 5), (3, 5))
    for minimum, maximum in ranges:
        rows = app.use_cases.cypher.execute(
            f"MATCH (a:Probe {{serial:1}})-[:LINK*{minimum}..{maximum}]->(b) "
            "RETURN DISTINCT b.serial"
        ).rows
        expected = set().union(*(endpoints[depth] for depth in range(minimum, maximum + 1)))
        assert sorted(row["b.serial"] for row in rows) == sorted(expected)
    assert tuple(visited) == ranges


@pytest.mark.parametrize("backend", ["native", "delta"])
def test_acyclic_terminals_keep_depth_across_converging_paths(
    tmp_path: Path, backend: Literal["native", "delta"], monkeypatch: pytest.MonkeyPatch
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    settings = GraphArrowSettings(storage_backend=backend, cypher_max_variable_length_hops=10)
    app = build_application(tmp_path / "db", settings=settings)
    graph = app.use_cases.graph
    graph.create_nodes_bulk(
        table=pa.table({"serial": list(range(1, 15))}), default_labels=("Probe",)
    )
    # The start has the highest ID, and the graph also contains an unreachable cycle.
    edges = [(node, node + 1) for node in range(1, 11)]
    edges.extend([(14, 1), (1, 2), (1, 3), (12, 13), (13, 12)])
    graph.create_edges_bulk(
        table=pa.table(
            {
                "src_id": [source for source, _ in edges],
                "dst_id": [target for _, target in edges],
                "rel_type": ["LINK"] * len(edges),
            }
        )
    )

    def fail(**_):
        pytest.fail("Acyclic expansion should not track individual trails")

    monkeypatch.setattr(cypher, "_distinct_endpoint_ids_with_relationship_uniqueness", fail)
    for bounds, expected in (("9", [9, 10]), ("10", [10, 11]), ("9..10", [9, 10, 11])):
        rows = app.use_cases.cypher.execute(
            f"MATCH (a:Probe {{serial:14}})-[:LINK*{bounds}]->(b) RETURN DISTINCT b.serial"
        ).rows
        assert sorted(row["b.serial"] for row in rows) == expected


@pytest.mark.parametrize("backend", ["native", "delta"])
def test_cyclic_terminal_requires_ten_distinct_relationships(
    tmp_path: Path, backend: Literal["native", "delta"]
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    settings = GraphArrowSettings(storage_backend=backend, cypher_max_variable_length_hops=10)
    app = build_application(tmp_path / "db", settings=settings)
    graph = app.use_cases.graph
    graph.create_nodes_bulk(
        table=pa.table({"serial": list(range(1, 15))}), default_labels=("Probe",)
    )
    edges = [
        edge
        for hub, leaves in ((1, range(2, 6)), (6, range(7, 15)))
        for leaf in leaves
        for edge in ((hub, leaf), (leaf, hub))
    ]
    graph.create_edges_bulk(
        table=pa.table(
            {
                "src_id": [source for source, _ in edges],
                "dst_id": [target for _, target in edges],
                "rel_type": ["LINK"] * len(edges),
            }
        )
    )

    query = "MATCH (a:Probe {serial:$hub})-[:LINK*10]->(b) RETURN DISTINCT b.serial"
    # An even-length walk can return to either hub, but a ten-edge trail
    # needs five different spokes.
    assert app.use_cases.cypher.execute(query, {"hub": 1}).rows == ()
    assert app.use_cases.cypher.execute(query, {"hub": 6}).rows == ({"b.serial": 6},)


@pytest.mark.parametrize("backend", ["native", "delta"])
@pytest.mark.parametrize(("loops", "expected"), [(1, [10, 11]), (2, [9, 10, 11])])
def test_full_scan_builds_only_reachable_transitions_with_parallel_capacity(
    tmp_path: Path,
    backend: Literal["native", "delta"],
    loops: int,
    expected: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(tmp_path / "db", settings=GraphArrowSettings(storage_backend=backend))
    graph = app.use_cases.graph
    graph.create_nodes_bulk(
        table=pa.table({"serial": list(range(1, 15))}), default_labels=("Probe",)
    )
    edges = [(1, 1)] * loops + [(node, node + 1) for node in range(1, 12)]
    edges.extend([(13, 14), (14, 13)])
    graph.create_edges_bulk(
        table=pa.table(
            {
                "src_id": [source for source, _ in edges],
                "dst_id": [target for _, target in edges],
                "rel_type": ["LINK"] * len(edges),
            }
        )
    )
    monkeypatch.setattr(graph, "prepare_traversal_adjacency", lambda *args, **kwargs: None)
    groups = cypher._transitions_from_groups
    expanded: set[int] = set()

    def observe(table, source, target, count, **kwargs):
        sources = set(table[source].to_pylist())
        assert sources.isdisjoint(expanded)
        expanded.update(sources)
        return groups(table, source, target, count, **kwargs)

    monkeypatch.setattr(cypher, "_transitions_from_groups", observe)
    rows = app.use_cases.cypher.execute(
        "MATCH (:Probe {serial:1})-[:LINK*10]->(b) RETURN DISTINCT b.serial"
    ).rows
    assert sorted(row["b.serial"] for row in rows) == expected
    assert expanded == set(range(1, 11))


@pytest.mark.parametrize("backend", ["native", "delta"])
@pytest.mark.parametrize("pushdown", [True, False])
def test_distinct_terminal_projection_reads_only_matching_endpoints(
    tmp_path: Path,
    backend: Literal["native", "delta"],
    pushdown: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(
        tmp_path / "db",
        settings=GraphArrowSettings(
            storage_backend=backend, parquet_filter_pushdown_enabled=pushdown
        ),
    )
    graph = app.use_cases.graph
    graph.create_nodes_bulk(
        table=pa.table(
            {
                "serial": list(range(1, 7)),
                "score": [0, 0, 42, 42, None, 99],
                "active": [True, True, True, True, True, False],
            }
        ),
        default_labels=("Probe",),
    )
    graph.create_nodes_bulk(
        table=pa.table({"serial": [7], "score": [100], "active": [True]}),
        default_labels=("Other",),
    )
    graph.create_edges_bulk(
        table=pa.table(
            {
                "src_id": [1, 2, 2, 2, 2, 2],
                "dst_id": [2, 3, 4, 5, 6, 7],
                "rel_type": ["LINK"] * 6,
            }
        )
    )
    restored = []
    restore = DeferredNodeProperties.restore

    def observe(projection, window, *args):
        assert projection.selected_scan is not None
        restored.append(window["b.__id"].to_pylist())
        return restore(projection, window, *args)

    monkeypatch.setattr(DeferredNodeProperties, "restore", observe)
    query = (
        "MATCH (:Probe {serial:1})-[:LINK*2]->(b:Probe {active:true}) "
        "RETURN DISTINCT b.score AS score"
    )
    result = app.use_cases.cypher.execute(query + " ORDER BY score")
    assert result.rows == ({"score": 42}, {"score": None})
    assert restored == [[3, 4, 5]]
    assert app.use_cases.cypher.execute(query.replace("*2", "*3")).rows == ()
    assert restored == [[3, 4, 5]]
    unfiltered = query.replace(" {active:true}", "") + " ORDER BY score"
    assert app.use_cases.cypher.execute(unfiltered).rows == (
        {"score": 42},
        {"score": 99},
        {"score": None},
    )
    assert restored == [[3, 4, 5], [3, 4, 5, 6]]
    assert app.use_cases.cypher.execute(query.replace("b.score", "b.active")).rows == (
        {"score": True},
    )
    assert restored == [[3, 4, 5], [3, 4, 5, 6]]


@pytest.mark.parametrize(
    ("backend", "background"), [("native", 0), ("delta", 0), ("delta", 33_000)]
)
def test_ten_hop_hub_selects_a_frontier_by_storage_cost(
    tmp_path: Path,
    backend: Literal["native", "delta"],
    background: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(
        tmp_path / "hub",
        settings=GraphArrowSettings(
            storage_backend=backend, edge_parquet_range_size=65_536 if background else 128
        ),
    )
    graph = app.use_cases.graph
    leaves = range(2, 66)
    graph.create_nodes_bulk(
        table=pa.table({"serial": list(range(1, 76))}), default_labels=("Probe",)
    )
    edges = [(1, leaf) for leaf in leaves]
    edges.extend((leaf, 66) for leaf in leaves)
    edges.extend((node, node + 1) for node in range(66, 74))
    # Unreachable edges in the same type can make the selected range expensive.
    edges.extend([(75, 74)] * (1 + background))
    graph.create_edges_bulk(
        table=pa.table(
            {
                "src_id": [source for source, _ in edges],
                "dst_id": [target for _, target in edges],
                "rel_type": ["LINK"] * len(edges),
            }
        )
    )

    scans = []
    original = graph.load_adjacency_by_source_table

    def observe(**kwargs):
        scans.append(kwargs["rel_type"])
        return original(**kwargs)

    monkeypatch.setattr(graph, "load_adjacency_by_source_table", observe)
    result = app.use_cases.cypher.execute(
        "MATCH (:Probe {serial:1})-[:LINK*10]->(b) RETURN DISTINCT b.serial AS serial"
    )
    assert result.rows == ({"serial": 74},)
    assert scans == (["LINK"] if background else [])


def test_delta_wide_frontier_reuses_pruned_ranges_across_hops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("deltalake")
    from grapharrow.storage.delta_graph import DeltaGraphStore

    width = 16_384
    app = build_application(
        tmp_path / "hub",
        settings=GraphArrowSettings(storage_backend="delta", edge_parquet_range_size=width),
    )
    graph = app.use_cases.graph
    graph.create_nodes_bulk(
        table=pa.table({"serial": list(range(1, 77))}), default_labels=("Probe",)
    )
    # Three ranges overlap the second frontier. Only the first contains the
    # hub. The remaining three ranges contain disconnected background edges.
    edges = [(1, leaf) for leaf in range(2, 66)]
    edges.extend((node, node + 1) for node in range(66, 74))
    for index, leaves in enumerate((range(2, 24), range(24, 46), range(46, 66)), start=1):
        edges.extend((leaf, 66) for leaf in leaves)
        edges.extend([(75, 76)] * (width * index - len(edges)))
    edges.extend([(75, 76)] * (3 * width))
    graph.create_edges_bulk(
        table=pa.table(
            {
                "src_id": [source for source, _ in edges],
                "dst_id": [target for _, target in edges],
                "rel_type": ["LINK"] * len(edges),
            }
        )
    )

    store = app.repositories.graph
    assert isinstance(store, DeltaGraphStore)
    read = store._read_partition
    partitions = []

    def observe(snapshot_id, kind, *args, **kwargs):
        if kind.startswith("edges"):
            partitions.append(kind)
        return read(snapshot_id, kind, *args, **kwargs)

    monkeypatch.setattr(store, "_read_partition", observe)
    query = "MATCH (:Probe {serial:1})-[:LINK*10]->(b:Probe) RETURN DISTINCT b.serial AS serial"
    assert app.use_cases.cypher.execute(query).rows == ({"serial": 74},)
    assert partitions == [f"edges-{index:020d}" for index in range(3)]
    assert app.use_cases.cypher.execute(query).rows == ({"serial": 74},)
    assert len(partitions) == 3

    # A wider physical scan still respects the caller's limit on matching rows.
    reader = store.prepare_traversal_adjacency(
        graph.capture_snapshot(), "LINK", incoming=False, max_rows=63
    )
    assert reader is not None
    assert reader.select(tuple(range(2, 66))) is None
