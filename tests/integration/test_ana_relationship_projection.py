"""Check selective ANA bindings against both storage backends."""

from pathlib import Path
from typing import Any

import pytest

from grapharrow.app import build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.core import property_codec
from grapharrow.use_cases.ana import GraphArrowAgentBackend

pytestmark = pytest.mark.integration
QUERY = {
    "source_label": "Person",
    "source_as": "a",
    "target_label": "Person",
    "target_as": "b",
    "relationship_type": "KNOWS",
    "rel_as": "r",
}


@pytest.fixture(params=["native", "delta"])
def app(tmp_path: Path, request: pytest.FixtureRequest) -> Any:
    if request.param == "delta":
        pytest.importorskip("deltalake")
    settings = GraphArrowSettings(storage_backend=request.param, edge_parquet_range_size=2)
    app = build_application(tmp_path, settings=settings)
    app.use_cases.cypher.execute(
        "CREATE (a:Person {name:'Sam', rank:1}), (b:Person {name:'Sam', rank:2}), "
        "(c:Person {name:'Lee', rank:3}), "
        "(a)-[:KNOWS {weight:1, tags:['x']}]->(b), "
        "(a)-[:KNOWS {weight:3, tags:['y']}]->(b), "
        "(b)-[:KNOWS {weight:4, tags:['x']}]->(c), (c)-[:KNOWS]->(c)"
    )
    return app


def rows(agent: GraphArrowAgentBackend, **args: Any) -> list[list[Any]]:
    handle = agent.call("relationship_query", {**QUERY, **args})
    return agent.call("fetch", {"from": handle["handle"]})["rows"]


def test_filter_reads_only_weight_and_counts_by_identity(
    app: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = app.use_cases.graph
    load = graph.load_edge_property_table
    columns = []

    def observe(**kwargs: Any) -> Any:
        columns.append(kwargs["columns"])
        return load(**kwargs)

    def unexpected(*args: Any, **kwargs: Any) -> None:
        pytest.fail("The aggregate only needs identities and one scalar property")

    with GraphArrowAgentBackend(app) as agent:
        schema = agent._schema_snapshot
        monkeypatch.setattr(graph, "load_edge_property_table", observe)
        monkeypatch.setattr(agent, "_node_payload", unexpected)
        monkeypatch.setattr(graph, "load_node_property_table", unexpected)
        args = {
            "filters": [{"var": "r", "property": "weight", "op": "gte", "value": 1}],
            "metrics": [
                {"var": "a", "op": "count_distinct", "alias": "sources"},
                {"var": "b", "op": "count_distinct", "alias": "targets"},
                {"var": "r", "op": "count_distinct", "alias": "edges"},
            ],
        }
        assert rows(agent, **args) == [[2, 2, 3]]
        if app.settings.storage_backend == "native":
            monkeypatch.setattr(property_codec, "loads", unexpected)
        assert rows(agent, **args) == [[2, 2, 3]]
        assert columns == [["edge_id", "weight"]] * 2
        assert agent._schema_snapshot is schema


def test_only_returned_endpoints_are_materialized(
    app: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    with GraphArrowAgentBackend(app) as agent:
        original = agent._node_payload
        ids = []

        def observe(row: dict[str, Any]) -> Any:
            ids.append(row["node_id"])
            return original(row)

        monkeypatch.setattr(agent, "_node_payload", observe)
        assert rows(
            agent,
            direction="in",
            order_by=[{"var": "r", "property": "weight", "direction": "asc"}],
            limit=1,
        ) == [["Sam", "Sam"]]
        assert ids == [2, 1]


def test_narrow_bindings_preserve_filters_groups_and_parallel_edges(app: Any) -> None:
    with GraphArrowAgentBackend(app) as agent:
        assert rows(
            agent,
            filters=[
                {"var": "a", "property": "rank", "op": "gte", "value": 1},
                {"var": "r", "property": "tags", "op": "eq", "value": "x"},
                {"var": "b", "property": "rank", "op": "gt", "value": 1},
            ],
            group_by=[{"var": "b", "property": "name"}],
            metrics=[{"var": "r", "property": "weight", "op": "sum", "alias": "total"}],
            order_by=[{"field": "name"}],
        ) == [["Lee", 4], ["Sam", 1]]
        assert rows(
            agent,
            filters=[{"var": "r", "property": "weight", "op": "is_null"}],
            select=[{"var": "a", "property": "rank"}, {"var": "r", "property": "missing"}],
        ) == [[3, None]]
        assert rows(agent, select=[{"var": "a", "property": "name"}], distinct=True) == [
            ["Sam"],
            ["Sam"],
            ["Lee"],
        ]


def test_relationship_query_retains_pinned_properties_across_writes(app: Any) -> None:
    query = {
        "filters": [{"var": "r", "property": "weight", "op": "gte", "value": 4}],
        "select": [
            {"var": "a", "property": "name"},
            {"var": "r", "property": "weight"},
        ],
    }
    with GraphArrowAgentBackend(app) as old:
        assert rows(old, **query) == [["Sam", 4]]
        app.use_cases.cypher.execute(
            "MATCH (a:Person)-[r:KNOWS]->() WHERE r.weight=4 SET r.weight=6, a.name='Changed'"
        )
        with GraphArrowAgentBackend(app) as new:
            assert rows(new, **query) == [["Changed", 6]]
        assert rows(old, **query) == [["Sam", 4]]


def test_relationship_query_reads_reserved_properties_as_user_data(app: Any) -> None:
    app.use_cases.cypher.execute(
        "CREATE (a:Special {node_id:100})-[:CUSTOM {edge_id:200}]->(b:Special {node_id:300})"
    )
    with GraphArrowAgentBackend(app) as agent:
        assert rows(
            agent,
            source_label="Special",
            target_label="Special",
            relationship_type="CUSTOM",
            select=[
                {"var": "a", "property": "node_id", "alias": "src"},
                {"var": "r", "property": "edge_id", "alias": "edge"},
                {"var": "b", "property": "node_id", "alias": "dst"},
            ],
        ) == [[100, 200, 300]]
