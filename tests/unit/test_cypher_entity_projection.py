"""Verify exact public entity results after a bounded Cypher window."""

from pathlib import Path
from typing import Any

import pytest

from grapharrow.app import build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.use_cases import cypher as core


@pytest.mark.parametrize("backend", ["native", "delta"])
def test_entity_payloads_are_decoded_after_the_result_window(
    tmp_path: Path, backend: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if backend == "delta":
        pytest.importorskip("deltalake")
    app = build_application(tmp_path / "db", settings=GraphArrowSettings(storage_backend=backend))
    execute = app.use_cases.cypher.execute
    execute("UNWIND range(1, 20) AS i CREATE (:Person {ord:i, payload:[i, null]})")
    execute(
        "MATCH (a:Person {ord:1}), (b:Person {ord:3}) "
        "CREATE (a)-[:R {rank:1, payload:{k:[1, 2]}}]->(b), (a)-[:R {rank:2}]->(b)"
    )
    queries = (
        "MATCH (a:Person)-[r:R]->(b:Person) RETURN a, r, b, r.rank AS rank "
        "ORDER BY a.ord, r.rank SKIP 1 LIMIT 1",
        "MATCH (a:Person) OPTIONAL MATCH (a)-[r:R]->(b:Person) "
        "RETURN a, r, b ORDER BY a.ord, r.rank LIMIT 3",
    )
    with monkeypatch.context() as patch:
        patch.setenv("GRAPHARROW_DISABLE_CYPHER_LIMIT_OPTIMIZATIONS", "1")
        expected = [execute(query) for query in queries]
    original = core._node_binding_table_from_canonical_table
    decoded: list[int] = []

    def observe(table: Any, variable: str, *, requested_fields: set[str] | None) -> Any:
        if requested_fields is None:
            decoded.append(table.num_rows)
        return original(table, variable, requested_fields=requested_fields)

    monkeypatch.setattr(core, "_node_binding_table_from_canonical_table", observe)
    assert [execute(query) for query in queries] == expected
    assert decoded and max(decoded) <= 3
    assert expected[1].rows[-1]["r"] is None
    assert expected[1].rows[-1]["b"] is None
    result = execute(
        "MATCH (a:Person)-[r:R]->(b:Person) RETURN b, b AS alias ORDER BY r.rank LIMIT 2"
    )
    result.rows[0]["b"]["properties"]["payload"].append("local edit")
    assert result.rows[0]["alias"]["properties"]["payload"] == [3, None]
    assert result.rows[1]["b"]["properties"]["payload"] == [3, None]
