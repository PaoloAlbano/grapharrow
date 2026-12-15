"""Exercise adaptive traversal admission through the public Cypher entry point."""

from pathlib import Path
from typing import Literal

import pyarrow as pa
import pytest

from grapharrow.app import build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.core import memory_pressure
from grapharrow.core.errors import QueryError

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("backend", ["native", "delta"])
def test_default_ten_hop_traversal_and_adaptive_memory_pressure(
    backend: Literal["native", "delta"], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    monkeypatch.delenv("GRAPHARROW_CYPHER_MAX_VARIABLE_LENGTH_HOPS", raising=False)
    settings = GraphArrowSettings(_env_file=None, storage_backend=backend)
    path = tmp_path / "graph"
    app = build_application(path, settings=settings)
    graph = app.use_cases.graph
    graph.create_nodes_bulk(table=pa.table({"serial": list(range(1, 12))}), default_labels=("N",))
    graph.create_edges_bulk(
        table=pa.table(
            {"src_id": list(range(1, 11)), "dst_id": list(range(2, 12)), "rel_type": ["R"] * 10}
        )
    )
    available = 0
    monkeypatch.setattr(memory_pressure, "memory_headroom", lambda _: available)
    query = "MATCH (a:N {serial:1})-[:R*10]->(b) RETURN DISTINCT b.serial"
    with pytest.raises(QueryError) as pressure:
        app.use_cases.cypher.execute(query)
    assert pressure.value.category == "ResourceExhausted"
    assert pressure.value.detail == "MemoryPressure"
    assert app.use_cases.cypher.execute("RETURN 1 AS ready").rows == ({"ready": 1},)

    available = 1024**3
    assert app.use_cases.cypher.execute(query).rows == ({"b.serial": 11},)
    result = app.use_cases.cypher.execute("MATCH p=(:N {serial:1})-[:R*10]->(b) RETURN p")
    edges = result.rows[0]["p"]["relationships"]
    assert [edge["id"] for edge in edges] == list(range(1, 11))
    monkeypatch.setenv("GRAPHARROW_CYPHER_MAX_VARIABLE_LENGTH_HOPS", "5")
    restricted = build_application(
        path, settings=GraphArrowSettings(_env_file=None, storage_backend=backend)
    )
    with pytest.raises(QueryError, match="at most 5 hops"):
        restricted.use_cases.cypher.execute(query)
    with pytest.raises(QueryError, match="at most 10 hops"):
        app.use_cases.cypher.execute(query.replace("*10", "*11"))


def test_traversal_checks_join_cardinality_before_allocating(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from grapharrow.adapters import PyArrowTabularAdapter
    from grapharrow.use_cases.cypher_memory import TraversalJoin, execution_limits

    repeated = pa.table({"id": pa.repeat(pa.scalar(1), 5_000)})
    adapter = PyArrowTabularAdapter()
    joins = []

    def observe(left, right, **_keys):
        joins.append((left.num_rows, right.num_rows))
        return left

    monkeypatch.setattr(adapter, "inner_join", observe)
    available = 1024**2
    monkeypatch.setattr(memory_pressure, "memory_headroom", lambda _: available)
    with execution_limits(10, None):
        traversal = TraversalJoin(repeated["id"])
        with pytest.raises(QueryError, match="headroom for Cypher traversal join"):
            traversal.join(adapter, repeated, repeated, left_key="id", right_key="id")
        assert joins == []
        available = 4 * 1024**3
        assert (
            traversal.join(adapter, repeated, repeated, left_key="id", right_key="id") is repeated
        )
    assert joins == [(5_000, 5_000)]
