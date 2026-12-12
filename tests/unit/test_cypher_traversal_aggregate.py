from dataclasses import replace
from pathlib import Path

import pytest

from grapharrow.app import GraphArrowApplication, build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.domain.records import EdgeRecord, NodeRecord
from grapharrow.use_cases import cypher as core
from grapharrow.use_cases import cypher_ranked_traversal as ranked
from grapharrow.use_cases import cypher_traversal_aggregate as traversal
from grapharrow.use_cases import cypher_traversal_projection as projection
from grapharrow.use_cases.cypher_pipeline import ReadRuntime

NODES = (
    NodeRecord(3, ("Node", "Start"), {"score": 8, "ratio": 0.75}),
    NodeRecord(9, ("Node", "Finish"), {"score": -3, "ratio": 1.5, "bucket": "blue"}),
    NodeRecord(
        42, ("Node", "Finish"), {"score": 5, "ratio": 0.5, "bucket": "blue", "active": True}
    ),
    NodeRecord(97, ("Node", "Finish"), {}),
)


@pytest.mark.parametrize("backend", ["native", "delta"])
def test_weighted_three_hop_aggregates_with_disjoint_types(
    tmp_path: Path, backend: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(tmp_path / "db", settings=GraphArrowSettings(storage_backend=backend))
    execute = app.use_cases.cypher.execute
    execute(
        "CREATE (a:Start), (b:Middle), (c:Next), (d:End {amount:7, bucket:'x'}), "
        "(e:End {bucket:'y'}), (a)-[:R]->(b), (a)-[:R]->(b), "
        "(b)-[:S]->(c), (b)-[:S]->(c), (c)-[:T]->(d), (c)-[:T]->(d), (c)-[:T]->(e)"
    )
    path = "MATCH (:Start)-[:R]->(:Middle)-[:S]->(:Next)-[:T]->(d:End) "
    plain = path + "RETURN count(*) AS paths, count(d.amount) AS present, sum(d.amount) AS total"
    grouped = (
        path
        + "RETURN d.bucket AS bucket, count(*) AS paths, sum(d.amount) AS total ORDER BY bucket"
    )
    with monkeypatch.context() as patch:

        def reject_join(*args: object, **kwargs: object) -> None:
            pytest.fail("The weighted plan must not materialize three-hop bindings.")

        patch.setattr(app.use_cases.cypher._tabular, "inner_join", reject_join)
        assert execute(plain).rows == ({"paths": 12, "present": 8, "total": 56},)
        assert execute(grouped).rows == (
            {"bucket": "x", "paths": 8, "total": 56},
            {"bucket": "y", "paths": 4, "total": None},
        )


def test_collect_size_fuses_only_when_no_result_needs_the_list(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execute = build_application(tmp_path / "db").use_cases.cypher.execute
    execute(
        "CREATE (a:Person {name:'a'}), (b:Person {rank:3}), (c:Person), "
        "(a)-[:LINK]->(b), (a)-[:LINK]->(b), (a)-[:LINK]->(c)"
    )
    start = "MATCH (a:Person)-[:LINK]->(b:Person) WITH a.name AS person, collect(b.rank) AS ranks "
    original = core._build_aggregate_table_from_table
    selected = []

    def observe(grouping, items, bindings):
        selected.extend(item.aggregate for item in items)
        return original(grouping, items, bindings)

    monkeypatch.setattr(core, "_build_aggregate_table_from_table", observe)
    assert execute(start + "RETURN person, size(ranks) AS total ORDER BY person").rows == (
        {"person": "a", "total": 2},
    )
    assert selected == ["count"]
    selected.clear()
    assert execute(start + "RETURN person, ranks, size(ranks) AS total ORDER BY person").rows == (
        {"person": "a", "ranks": [3, 3], "total": 2},
    )
    assert selected == ["collect"]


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
    monkeypatch.setattr(traversal, "try_aggregate_weighted_path", lambda *args, **kwargs: None)
    assert [run(query) for query in queries] == actual
    assert actual[0].rows == ({"paths": 8, "nodes": 8, "values": 6, "score": -2, "missing": 0},)
    assert actual[-1].rows == ({"paths": 0, "nodes": 0, "values": 0, "score": None, "missing": 0},)


@pytest.mark.parametrize("backend", ["native", "delta"])
def test_grouped_two_hop_aggregates_preserve_nulls_and_apply_the_result_window(
    tmp_path: Path, backend: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(tmp_path / "db", settings=GraphArrowSettings(storage_backend=backend))
    graph = app.use_cases.graph
    graph.publish_records(previous_state=graph.load_state(), new_nodes=NODES, new_edges=EDGES)
    run = app.use_cases.cypher.execute
    path = "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK|ALSO]->(c:Finish) "
    projection = (
        "RETURN c.bucket AS bucket, count(*) AS paths, count(c.score) AS values, "
        "sum(c.score) AS total"
    )
    queries = (
        path + projection + " ORDER BY bucket",
        path + projection + " ORDER BY paths DESC, bucket SKIP 1 LIMIT 1",
        path.replace(":Start", ":Missing") + projection + " ORDER BY bucket",
        path + "RETURN c.absent AS bucket, count(*) AS paths",
        path + "RETURN c.bucket AS bucket, c.active AS active, count(c) AS paths "
        "ORDER BY bucket, active",
    )

    with monkeypatch.context() as patch:

        def reject_path_bindings(*args: object, **kwargs: object) -> None:
            pytest.fail("Grouped traversal must reduce the paths before constructing bindings.")

        patch.setattr(app.use_cases.cypher, "_match_rows", reject_path_bindings)
        actual = [run(query).rows for query in queries]
    assert actual[0] == (
        {"bucket": "blue", "paths": 6, "values": 6, "total": -2},
        {"bucket": None, "paths": 2, "values": 0, "total": None},
    )
    assert actual[1] == (actual[0][1],)
    assert actual[2] == ()
    assert actual[3] == ({"bucket": None, "paths": 8},)
    assert actual[4] == (
        {"bucket": "blue", "active": True, "paths": 2},
        {"bucket": "blue", "active": None, "paths": 4},
        {"bucket": None, "active": None, "paths": 2},
    )

    monkeypatch.setattr(traversal, "try_group_weighted_path", lambda *args, **kwargs: None)
    assert [run(query).rows for query in queries] == actual


def test_grouped_two_hop_aggregates_preserve_unsupported_key_and_value_types(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = build_application(tmp_path / "db")
    graph = app.use_cases.graph
    graph.publish_records(previous_state=graph.load_state(), new_nodes=NODES, new_edges=EDGES)
    run = app.use_cases.cypher.execute
    path = "MATCH (:Start)-[:LINK]->(b:Node)-[:LINK|ALSO]->(c:Finish) "
    queries = (
        path + "RETURN c.ratio AS key, count(*) AS paths ORDER BY key",
        path + "RETURN c.bucket AS key, sum(c.ratio) AS paths ORDER BY key",
        path + "RETURN b.score AS key, count(*) AS paths ORDER BY key",
    )

    def reject_weighted_expansion(*args: object, **kwargs: object) -> None:
        pytest.fail("Unsupported grouping must be rejected before starting a weighted expansion.")

    with monkeypatch.context() as patch:
        patch.setattr(traversal, "_oriented_edges", reject_weighted_expansion)
        actual = [run(query) for query in queries]
    monkeypatch.setattr(traversal, "try_group_weighted_path", lambda *args, **kwargs: None)
    assert [run(query) for query in queries] == actual


def test_two_hop_aggregation_reads_pending_transaction_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from grapharrow import Database

    database = Database(tmp_path / "db")
    with database.write_transaction() as session:
        session.query("CREATE (:Start)-[:R]->(:Middle)-[:R]->(:End {score:4, bucket:'old'})")
        path = "MATCH (:Start)-[:R]->(:Middle)-[:R]->(c:End) "
        query = path + "RETURN count(*) AS paths, sum(c.score) AS total"
        grouped = path + "RETURN c.bucket AS bucket, count(*) AS paths, sum(c.score) AS total"
        with_count = path + "WITH c.bucket AS bucket, count(c.score) AS paths RETURN bucket, paths"
        distinct = path + "WHERE c.bucket = 'new' RETURN count(DISTINCT c.score) AS values"
        assert session.query(query).rows == ({"paths": 1, "total": 4},)
        assert session.query(grouped).rows == ({"bucket": "old", "paths": 1, "total": 4},)
        assert session.query(distinct).rows == ({"values": 0},)
        session.query("MATCH (c:End) SET c.score = -2, c.bucket = 'new'")
        assert session.query(query).rows == ({"paths": 1, "total": -2},)
        assert session.query(grouped).rows == ({"bucket": "new", "paths": 1, "total": -2},)
        assert session.query(distinct).rows == ({"values": 1},)
        with monkeypatch.context() as patch:

            def reject_path_rows(*args: object, **kwargs: object) -> None:
                pytest.fail("WITH should aggregate directly over the transaction's bindings.")

            patch.setattr(ReadRuntime, "match", reject_path_rows)
            assert session.query(with_count).rows == ({"bucket": "new", "paths": 1},)


@pytest.fixture(params=["native", "delta"])
def traversal_app(tmp_path: Path, request: pytest.FixtureRequest) -> GraphArrowApplication:
    if request.param == "delta":
        pytest.importorskip("deltalake")
    app = build_application(
        tmp_path / "db", settings=GraphArrowSettings(storage_backend=request.param)
    )
    graph = app.use_cases.graph
    nodes = tuple(
        replace(
            node, properties=node.properties | {"payload": [1, 2] if node.node_id == 9 else [3]}
        )
        if node.node_id in {9, 42}
        else node
        for node in NODES
    )
    graph.publish_records(previous_state=graph.load_state(), new_nodes=nodes, new_edges=EDGES)
    return app


def test_two_hop_distinct_counts_reduce_reached_nodes_without_joining_paths(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    executor = traversal_app.use_cases.cypher
    pattern = "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK|ALSO]->(c:Finish) "
    projection = (
        "RETURN count(DISTINCT c.bucket) AS buckets, count(DISTINCT c.score) AS scores, "
        "count(DISTINCT c.ratio) AS ratios, count(DISTINCT c.active) AS active, "
        "count(DISTINCT c.missing) AS missing, count(DISTINCT c) AS terminals, "
        "count(*) AS paths, sum(c.score) AS total"
    )
    queries = (
        pattern + projection,
        pattern + "WHERE c.active = true " + projection,
        "MATCH (a:Finish)-[:ALSO]->(b:Start)<-[:ALSO]-(c:Finish) "
        "RETURN count(DISTINCT c.score) AS scores",
        pattern.replace(":Start", ":Absent") + "RETURN count(DISTINCT c.score) AS scores",
    )
    with monkeypatch.context() as patch:

        def reject_path_bindings(*args: object, **kwargs: object) -> None:
            pytest.fail("Scalar distinct counts should use reachable terminal nodes.")

        patch.setattr(executor._tabular, "inner_join", reject_path_bindings)
        actual = [executor.execute(query).rows for query in queries]
    assert actual == [
        (
            {
                "buckets": 1,
                "scores": 2,
                "ratios": 2,
                "active": 1,
                "missing": 0,
                "terminals": 3,
                "paths": 8,
                "total": -2,
            },
        ),
        (
            {
                "buckets": 1,
                "scores": 1,
                "ratios": 1,
                "active": 1,
                "missing": 0,
                "terminals": 1,
                "paths": 2,
                "total": 10,
            },
        ),
        ({"scores": 0},),
        ({"scores": 0},),
    ]
    monkeypatch.setattr(traversal, "try_aggregate_weighted_path", lambda *args, **kwargs: None)
    assert [executor.execute(query).rows for query in queries] == actual


def test_two_hop_aggregation_preserves_unsupported_distinct_and_sum_fallbacks(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = traversal_app.use_cases.cypher.execute
    run("MATCH (c:Finish {score:-3}) SET c.mixed = 1")
    run("MATCH (c:Finish {score:5}) SET c.mixed = '1'")
    pattern = "MATCH (:Start)-[:LINK]->(b:Node)-[:LINK|ALSO]->(c:Finish) "
    with monkeypatch.context() as patch:

        def reject_weighted_expansion(*args: object, **kwargs: object) -> None:
            pytest.fail("An unsupported value or aggregate should use regular path bindings.")

        patch.setattr(traversal, "_oriented_edges", reject_weighted_expansion)
        assert run(pattern + "RETURN sum(c.ratio) AS total").rows == ({"total": 7.0},)
        assert run(pattern + "RETURN count(DISTINCT c.payload) AS values").rows == ({"values": 2},)
        assert run(pattern + "RETURN count(DISTINCT c.mixed) AS values").rows == ({"values": 2},)
        assert run(pattern + "RETURN count(DISTINCT b.score) AS values").rows == ({"values": 1},)
        assert run(
            pattern + "RETURN c.bucket AS bucket, count(DISTINCT c.score) AS values ORDER BY bucket"
        ).rows == ({"bucket": "blue", "values": 2}, {"bucket": None, "values": 0})


def test_two_hop_aggregates_apply_node_filters_before_counting_paths(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    cypher = traversal_app.use_cases.cypher
    path = "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK|ALSO]->(c:Finish) "
    grouped = " RETURN c.bucket AS bucket, count(*) AS paths, sum(c.score) AS total ORDER BY bucket"
    queries = (
        path + "WHERE c.active = true AND c.score IS NOT NULL" + grouped,
        path + "WHERE c.active IS NULL" + grouped,
        path + "WHERE b.score < 0 AND c.score > 0 RETURN count(*) AS paths",
        path + "WHERE c.unstored IS NULL RETURN count(*) AS paths",
    )

    with monkeypatch.context() as patch:

        def reject_path_bindings(*args: object, **kwargs: object) -> None:
            pytest.fail("A local node filter should keep the weighted traversal.")

        patch.setattr(cypher, "_match_rows", reject_path_bindings)
        patch.setattr(cypher._tabular, "inner_join", reject_path_bindings)
        actual = [cypher.execute(query).rows for query in queries]
    assert actual == [
        ({"bucket": "blue", "paths": 2, "total": 10},),
        ({"bucket": "blue", "paths": 4, "total": -12}, {"bucket": None, "paths": 2, "total": None}),
        ({"paths": 2},),
        ({"paths": 8},),
    ]
    monkeypatch.setattr(traversal, "try_group_weighted_path", lambda *args, **kwargs: None)
    monkeypatch.setattr(traversal, "try_aggregate_weighted_path", lambda *args, **kwargs: None)
    assert [cypher.execute(query).rows for query in queries] == actual


def test_two_hop_with_counts_group_before_evaluating_following_projections(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = traversal_app.use_cases.cypher.execute
    path = "MATCH (:Start)-[:LINK]->(:Node)-[:LINK|ALSO]->(c:Finish) "
    aggregate = "WITH c.bucket AS bucket, count(*) AS paths, count(c.score) AS values "
    queries = (
        path + aggregate + "WHERE paths > 2 RETURN bucket, paths, values",
        path + aggregate + "WHERE paths > 1 RETURN bucket, paths ORDER BY bucket SKIP 1 LIMIT 1",
        path
        + "WHERE c.active = true AND c.score IS NOT NULL "
        + aggregate
        + "RETURN bucket, paths",
        path.replace(":Start", ":Missing") + aggregate + "RETURN bucket, paths",
    )
    with monkeypatch.context() as patch:

        def reject_path_rows(*args: object, **kwargs: object) -> None:
            pytest.fail("WITH should receive groups without evaluating row-based MATCH.")

        patch.setattr(ReadRuntime, "match", reject_path_rows)
        actual = [run(query).rows for query in queries]
    assert actual == [
        ({"bucket": "blue", "paths": 6, "values": 6},),
        ({"bucket": None, "paths": 2},),
        ({"bucket": "blue", "paths": 2},),
        (),
    ]
    monkeypatch.setenv("GRAPHARROW_DISABLE_CYPHER_COLUMNAR", "1")
    assert [run(query).rows for query in queries] == actual


def test_ordered_two_hop_window_loads_only_the_selected_terminal_bindings(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = traversal_app.use_cases.cypher.execute
    path = "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK|ALSO]->(c:Finish) "
    items = "RETURN c.score AS score, c.payload AS payload, c.unstored AS missing "
    query = path + items + "ORDER BY id(a), id(b), id(c) SKIP 2 LIMIT 3"
    load = core._node_binding_table
    fetched = []

    def observe(nodes, variable, **kwargs):
        if variable == "c" and "payload" in (kwargs.get("requested_fields") or ()):
            ids = kwargs.get("candidate_ids")
            fetched.append(None if ids is None else ids.to_pylist())
        return load(nodes, variable, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(core, "_node_binding_table", observe)
        actual = run(query).rows
        assert fetched == [[9, 42]]
    monkeypatch.setattr(projection, "split_terminal_projection", lambda query: (query, None))
    assert (
        run(query).rows
        == actual
        == (
            {"score": -3, "payload": [1, 2], "missing": None},
            {"score": -3, "payload": [1, 2], "missing": None},
            {"score": 5, "payload": [3], "missing": None},
        )
    )


def test_ordered_two_hop_window_keeps_sort_properties_and_defers_payload(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    executor = traversal_app.use_cases.cypher
    run = executor.execute
    run("MATCH (c:Finish {score:5}) SET c.score = -3")
    path = "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK|ALSO]->(c:Finish) "
    query = (
        path + "RETURN c.score AS score, c.payload AS payload, c.unstored AS missing "
        "ORDER BY score DESC, id(c) SKIP 3 LIMIT 5"
    )
    join = executor._tabular.inner_join
    bindings = []

    def observe(left, right, **kwargs):
        if "c.__id" in right.column_names:
            bindings.append(set(right.column_names))
        return join(left, right, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(executor._tabular, "inner_join", observe)
        actual = run(query).rows
    assert len(bindings) == 1
    assert "c.score" in bindings[0] and "c.payload" not in bindings[0]
    assert actual == (
        {"score": -3, "payload": [1, 2], "missing": None},
        {"score": -3, "payload": [3], "missing": None},
        {"score": -3, "payload": [3], "missing": None},
        {"score": None, "payload": None, "missing": None},
        {"score": None, "payload": None, "missing": None},
    )
    monkeypatch.setattr(projection, "split_terminal_projection", lambda query: (query, None))
    assert run(query).rows == actual


def test_ordered_two_hop_expansion_bounds_join_batches(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    executor = traversal_app.use_cases.cypher
    run = executor.execute
    windows = (
        "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK|ALSO]->(c:Finish) "
        "RETURN c.payload AS payload ORDER BY c.score DESC, id(a), id(b), id(c) SKIP 1 LIMIT 6",
        "MATCH (a:Node)<-[:LINK]-(b:Node)-[:LINK]->(c:Finish) "
        "RETURN c.payload AS payload ORDER BY id(a), id(b), id(c) SKIP 2 LIMIT 6",
        "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK|ALSO]->(c:Finish) "
        "RETURN c.payload AS payload ORDER BY c.unstored, id(a), id(b), id(c) LIMIT 5",
    )
    expected = [run(query).rows for query in windows]
    join = executor._tabular.inner_join
    joined_rows = []

    def observe(left, right, **kwargs):
        result = join(left, right, **kwargs)
        if kwargs["left_keys"] == "b.__id":
            joined_rows.append(result.num_rows)
        return result

    monkeypatch.setattr(projection, "_WINDOW_JOIN_BATCH_ROWS", 3)
    monkeypatch.setattr(projection, "_WINDOW_JOIN_MIN_ROWS", 6)
    monkeypatch.setattr(executor._tabular, "inner_join", observe)
    for query, rows in zip(windows, expected, strict=True):
        joined_rows.clear()
        assert run(query).rows == rows
        assert len(joined_rows) > 1 and max(joined_rows) <= 3

    run("MATCH (c:Finish {score:5}) SET c.score = '5'")
    joined_rows.clear()
    mixed = run(windows[0]).rows
    assert joined_rows == [8]
    monkeypatch.setattr(projection, "split_terminal_projection", lambda query: (query, None))
    assert run(windows[0]).rows == mixed


def test_ordered_batches_reuse_snapshot_adjacency_ranges(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = traversal_app.use_cases.graph
    run = traversal_app.use_cases.cypher.execute
    run("MATCH ()-[r:ALSO]->() DELETE r")
    monkeypatch.setattr(projection, "_WINDOW_JOIN_BATCH_ROWS", 2)
    monkeypatch.setattr(projection, "_WINDOW_JOIN_MIN_ROWS", 2)
    with graph.borrow_tabular_state() as state:
        index = graph.adjacency_for_state(state)
        assert index is not None
        index.relationship_types(state.edge_table)
    indexed = []
    batch = projection.bounded_expansion_batches

    def observe(*args, **kwargs):
        ranges = kwargs.get("ranges")
        result = batch(*args, **kwargs)
        indexed.append(ranges is not None and result is not None)
        return result

    monkeypatch.setattr(projection, "bounded_expansion_batches", observe)
    queries = (
        "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK]->(c:Finish) ",
        "MATCH (a:Finish)-[:LINK]->(b:Finish)<-[:LINK]-(c:Node) ",
    )
    page = "RETURN c.score AS score ORDER BY id(a), id(b), id(c) SKIP 1 LIMIT 4"
    actual = [run(query + page).rows for query in queries]
    assert indexed == [True, True]
    assert all(actual)
    monkeypatch.setattr(projection, "typed_endpoint_ranges", lambda *args: None)
    assert [run(query + page).rows for query in queries] == actual
    run("MATCH (a:Start), (c:Finish {score:5}) CREATE (a)-[:LINK]->(c)")
    with graph.borrow_tabular_state() as state:
        assert graph.adjacency_for_state(state, prepared_only=True) is None


def test_ranked_traversal_keeps_ties_duplicates_nulls_and_skip(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = traversal_app.use_cases.cypher.execute
    run("MATCH (c:Finish {score:5}) SET c.score = -3")
    queries = (
        "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK]->(c:Finish) ",
        "MATCH (a:Finish)-[:LINK]->(b:Finish)<-[:LINK]-(c:Node) ",
        "MATCH (a:Start)-[:LINK]->(b:Node)-[:ALSO]->(c:Finish) ",
    )
    page = (
        "RETURN a.score AS source, c.payload AS payload ORDER BY c.score DESC, id(a), id(b), id(c) "
    )
    queries = tuple(query + page + "SKIP 1 LIMIT 6" for query in queries) + (
        queries[0] + page + "LIMIT 2",
    )
    expected = [run(query).rows for query in queries]
    monkeypatch.setattr(ranked, "_MIN_INDEXED_EDGES", 0)
    monkeypatch.setattr(ranked, "_PROBE_TERMINALS", 1)
    attempts = []
    probe = ranked._probe

    def observe(executor, destinations, *args):
        attempts.append(destinations["c.__id"].to_pylist())
        return probe(executor, destinations, *args)

    monkeypatch.setattr(ranked, "_probe", observe)
    assert [run(query).rows for query in queries] == expected
    assert attempts
    attempts.clear()
    assert run(queries[-1]).rows == expected[-1] == ({"source": 8, "payload": [1, 2]},) * 2
    assert attempts == [[9, 42]]
    monkeypatch.setattr(ranked, "_MAX_PROBED_TERMINALS", 1)
    attempts.clear()
    assert run(queries[-1]).rows == expected[-1]
    assert attempts == []


def test_terminal_only_order_probes_unique_scores_and_falls_back_on_ties(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = traversal_app.use_cases.cypher.execute
    run("MATCH (b:Finish {score:-3}), (c:Finish {score:5}) CREATE (b)-[:LINK]->(c)")
    query = (
        "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK]->(c:Finish) "
        "RETURN c.payload AS payload ORDER BY c.score DESC SKIP 1 LIMIT 1"
    )
    expected = run(query)
    monkeypatch.setattr(ranked, "_MIN_INDEXED_EDGES", 0)
    monkeypatch.setattr(ranked, "_PROBE_TERMINALS", 1)
    probe = ranked._probe
    visited = []

    def observe(executor, destinations, *args):
        visited.extend(destinations["c.__id"].to_pylist())
        return probe(executor, destinations, *args)

    monkeypatch.setattr(ranked, "_probe", observe)
    assert run(query) == expected
    assert expected.rows == ({"payload": [3]},)
    assert visited == [42]

    run("MATCH (c:Finish {score:5}) SET c.score = -3")
    visited.clear()
    actual = run(query)
    assert not visited
    monkeypatch.setattr(ranked, "try_ranked_traversal", lambda *args: None)
    assert run(query) == actual


def test_ranked_traversal_scans_payload_only_for_selected_ids(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = traversal_app.use_cases.graph
    run = traversal_app.use_cases.cypher.execute
    run("MATCH (b:Finish {score:-3}), (c:Finish {score:5}) CREATE (b)-[:LINK]->(c)")
    run("MATCH (b:Finish {score:-3}) SET b.payload = 'different type'")
    query = (
        "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK]->(c:Finish) "
        "RETURN c.payload AS payload ORDER BY c.score DESC SKIP 1 LIMIT 1"
    )
    expected = run(query)
    calls = []
    builds = []
    load = graph.load_node_property_table
    prepare = graph.prepare_node_property_scan
    load_projection = traversal_app.repositories.graph.load_node_property_projection

    def observe(**kwargs):
        if kwargs["label"] == "Finish":
            calls.append((kwargs["columns"], kwargs["predicates"]))
        return load(**kwargs)

    def observe_prepare(**kwargs):
        schema, scan = prepare(**kwargs)
        if scan is None or kwargs["label"] != "Finish":
            return schema, scan

        def observed_scan(columns, predicates):
            calls.append((columns, predicates))
            return scan(columns, predicates)

        return schema, observed_scan

    def observe_build(*args, **kwargs):
        if kwargs["label"] == "Finish":
            builds.append(kwargs["label"])
        return load_projection(*args, **kwargs)

    graph.snapshot_tables.max_bytes = 0
    monkeypatch.setattr(graph, "load_node_property_table", observe)
    monkeypatch.setattr(graph, "prepare_node_property_scan", observe_prepare)
    monkeypatch.setattr(
        traversal_app.repositories.graph, "load_node_property_projection", observe_build
    )
    monkeypatch.setattr(ranked, "_MIN_INDEXED_EDGES", 0)
    assert run(query) == expected
    assert [columns for columns, _ in calls] == [["node_id", "score"], ["node_id", "payload"]]
    assert not calls[0][1]
    assert len(calls[1][1]) == 1
    predicate = calls[1][1][0]
    assert (predicate.column, predicate.operator, predicate.value) == ("node_id", "in", (42,))
    assert expected.rows == ({"payload": [3]},)
    assert builds == (["Finish"] if traversal_app.settings.storage_backend == "delta" else [])


def test_edge_buffers_and_index_survive_a_node_only_commit(
    traversal_app: GraphArrowApplication,
) -> None:
    graph = traversal_app.use_cases.graph
    run = traversal_app.use_cases.cypher.execute
    with graph.borrow_tabular_state() as original:
        index = graph.adjacency_for_state(original)
        assert index is not None
        index.relationship_types(original.edge_table)
        run("MATCH (n:Start) SET n.marker = 'changed'")
        with graph.borrow_tabular_state() as changed_nodes:
            assert original.snapshot.snapshot_id != changed_nodes.snapshot.snapshot_id
            assert changed_nodes.edge_table is original.edge_table
            assert graph.adjacency_for_state(changed_nodes, prepared_only=True) is index
        run("MATCH ()-[r:LINK]->() SET r.marker = 'changed'")
        with graph.borrow_tabular_state() as changed_edges:
            assert changed_edges.edge_table.num_rows == original.edge_table.num_rows
            assert changed_edges.edge_table is not original.edge_table
            assert graph.adjacency_for_state(changed_edges, prepared_only=True) is None
            assert graph.adjacency_for_state(original, prepared_only=True) is index


def test_ordered_fallback_batches_wide_prefixes_for_larger_windows(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    executor = traversal_app.use_cases.cypher
    run = executor.execute
    run("MATCH (a:Start) SET a.body = $body", {"body": "x" * 2048})
    query = (
        "MATCH (a:Start)-[:LINK]->(b:Node)-[:LINK]->(c:Finish) "
        "RETURN a.body AS body, id(c) AS terminal "
        "ORDER BY id(a), id(b), id(c) SKIP 1 LIMIT 300"
    )
    with monkeypatch.context() as patch:
        patch.setattr(projection, "split_terminal_projection", lambda query: (query, None))
        expected = run(query)
    assert len(expected.rows) == 5
    batches = []
    join = executor._tabular.inner_join

    def observe(left, right, **kwargs):
        result = join(left, right, **kwargs)
        if kwargs["left_keys"] == "b.__id":
            batches.append(result.num_rows)
        return result

    split = projection.split_terminal_projection

    def retain_prefixes(query):
        scan, deferred = split(query)
        assert deferred is not None
        deferred.prefixes.clear()
        return scan, deferred

    monkeypatch.setattr(projection, "split_terminal_projection", retain_prefixes)
    monkeypatch.setattr(projection, "_WINDOW_JOIN_BATCH_BYTES", 1024)
    monkeypatch.setattr(executor._tabular, "inner_join", observe)
    assert run(query) == expected
    assert len(batches) > 1 and max(batches) == 1


def test_ordered_windows_gather_start_and_middle_payloads_after_sorting(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    executor = traversal_app.use_cases.cypher
    run = executor.execute
    run("MATCH (n:Start) SET n.body = $body", {"body": "x" * 2048})
    run("MATCH (n:Node {score:-3}) SET n.body = [1, 2]")
    query = (
        "MATCH (a:Node)-[:LINK]->(b:Node)-[:LINK]->(c:Finish) "
        "RETURN a.body AS source, b.body AS middle, c.payload AS payload ORDER BY "
    )
    queries = [
        query + order + " SKIP 1 LIMIT 3"
        for order in (
            "id(a), id(b), id(c)",
            "c.score DESC, id(a), id(b), id(c)",
            "b.score DESC, id(a), id(b), id(c)",
        )
    ]
    with monkeypatch.context() as patch:
        patch.setattr(projection, "split_terminal_projection", lambda query: (query, None))
        expected = [run(text) for text in queries]
    assert all(len(result.rows) == 3 for result in expected)
    restore = projection.DeferredNodeProperties.restore
    scanned = []
    prepared = []
    join = executor._tabular.inner_join
    graph = traversal_app.use_cases.graph
    prepare = graph.prepare_node_property_scan

    def observe_join(left, right, **kwargs):
        for name in ("a.body", "b.body"):
            assert name not in left.column_names and name not in right.column_names
        return join(left, right, **kwargs)

    def observe_restore(deferred, window, *args):
        if deferred.variable in {"a", "b"}:
            assert deferred.selected_scan is not None
            scanned.append(deferred.variable)
        return restore(deferred, window, *args)

    def observe_prepare(**kwargs):
        if kwargs["label"] == "Node":
            prepared.append(kwargs["label"])
        return prepare(**kwargs)

    graph.snapshot_tables.max_bytes = 0
    monkeypatch.setattr(graph, "prepare_node_property_scan", observe_prepare)
    monkeypatch.setattr(executor._tabular, "inner_join", observe_join)
    monkeypatch.setattr(projection.DeferredNodeProperties, "restore", observe_restore)
    monkeypatch.setattr(ranked, "_MIN_INDEXED_EDGES", 0)
    assert [run(text) for text in queries] == expected
    assert scanned == ["a", "b"] * len(queries)
    assert prepared == ["Node"] * len(queries)


def test_fixed_hop_joins_prune_unused_metadata_without_losing_bindings(
    traversal_app: GraphArrowApplication, monkeypatch: pytest.MonkeyPatch
) -> None:
    executor = traversal_app.use_cases.cypher
    run = executor.execute
    run("MATCH (c:Finish) SET c.type = 'terminal'")
    run("MATCH ()-[s:ALSO]->() SET s.__id = 123")
    path = "MATCH (a:Start)-[r:LINK]->(b:Node)-[s:LINK|ALSO]->(c:Finish) "
    narrow = path + "RETURN c.score AS score ORDER BY id(c)"
    queries = (
        narrow,
        path + "RETURN count(DISTINCT c.score) AS scores",
        path + "WHERE b:Finish RETURN labels(b) AS labels, type(s) AS kind, "
        "r.source AS source, s.target AS target ORDER BY id(r), id(s)",
        path + "RETURN a, s, c.unstored AS missing ORDER BY s.unstored, id(r), id(s)",
        "MATCH (a:Node)<-[r:LINK]-(b:Node)-[s:LINK]->(c:Finish) "
        "RETURN id(r) AS first, id(s) AS second, c.unstored AS missing "
        "ORDER BY r.unstored, id(r), id(s)",
        path + "WHERE b:Finish RETURN c.score AS score ORDER BY id(c)",
        path.rstrip() + "-[t:LINK|ALSO]->(d:Node) "
        "RETURN id(r) AS first, id(s) AS second, id(t) AS third, d.score AS score "
        "ORDER BY id(r), id(s), id(t)",
        path + "RETURN c.type AS kind ORDER BY c.source, id(c)",
    )
    join = executor._tabular.inner_join
    second_hop = []

    def observe(left, right, **kwargs):
        if kwargs["left_keys"] == "b.__id":
            second_hop.append((set(left.column_names), set(right.column_names)))
        return join(left, right, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(executor._tabular, "inner_join", observe)
        actual = run(narrow).rows
    assert len(second_hop) == 1
    prefixes, edges = second_hop[0]
    assert prefixes == {"a.__id", "r.__entity_id", "b.__id"}
    assert edges == {"s.__entity_id", "s.source", "s.target"}
    assert actual == tuple({"score": score} for score in (-3, -3, -3, -3, 5, 5, None, None))
    expected = [run(query).rows for query in queries]
    assert expected[1] == ({"scores": 2},)
    assert expected[2][0] == {
        "labels": ["Node", "Finish"],
        "kind": "LINK",
        "source": 3,
        "target": 9,
    }
    assert all(row["first"] != row["second"] for row in expected[4])
    assert expected[5] == actual
    assert expected[6] and all(
        len({row["first"], row["second"], row["third"]}) == 3 for row in expected[6]
    )
    assert expected[7] == ({"kind": "terminal"},) * 8
    build = core._build_match_scan_plan

    def unpruned(*args, **kwargs):
        kwargs["compact_bindings"] = False
        return build(*args, **kwargs)

    monkeypatch.setattr(core, "_build_match_scan_plan", unpruned)
    assert [run(query).rows for query in queries] == expected
