"""Keep active ANA node lookups shared and bound retention between sessions."""

from pathlib import Path
from weakref import ref

import pyarrow as pa
import pytest

from grapharrow.app import build_application
from grapharrow.domain import DatasetFile
from grapharrow.use_cases.ana import GraphArrowAgentBackend
from grapharrow.use_cases.ana_node_lookup import AnaNodeLookupCache


@pytest.mark.parametrize("max_bytes", [0, 128, 4_096])
def test_ana_node_lookup_retains_only_a_recent_entry_that_fits(max_bytes: int) -> None:
    table = pa.table({"node_id": [1], "labels": [["Person"]]})
    first = (DatasetFile("first.parquet", 1, "nodes"),)
    second = (DatasetFile("second.parquet", 1, "nodes"),)
    cache = AnaNodeLookupCache(max_bytes)

    lookup = cache.get_or_create(first, table)
    assert cache.get_or_create(first, table) is lookup
    first_lookup = ref(lookup)
    del lookup
    assert (first_lookup() is not None) == (max_bytes == 4_096)

    lookup = cache.get_or_create(second, table)
    assert first_lookup() is None
    assert lookup.positions == {1: 0}


def test_native_ana_reuses_dense_lookup_and_pins_old_label_membership(tmp_path: Path) -> None:
    app = build_application(tmp_path / "db")
    execute = app.use_cases.cypher.execute
    execute("CREATE (:Person {name:'a'}), (:Person {name:'b'})")
    with GraphArrowAgentBackend(app) as workflow:
        original = workflow._node_lookup
        assert original is not None
        assert original.positions == {1: 0, 2: 1}
        assert list(original.label_ids["Person"]) == [1, 2]
        assert original.retained_bytes < 4096

    execute("MATCH (a:Person {name:'a'}), (b:Person {name:'b'}) CREATE (a)-[:LINK]->(b)")
    with GraphArrowAgentBackend(app) as old:
        assert old._node_lookup is original
        execute("MATCH (a:Person {name:'a'}) SET a:Other")
        with GraphArrowAgentBackend(app) as fresh:
            assert fresh._node_lookup is not original
            assert list(fresh._label_ids["Other"]) == [1]
            assert "Other" not in old._label_ids
        execute("MATCH (b:Person {name:'b'}) DETACH DELETE b")
        assert old._positions == {1: 0, 2: 1}
        with GraphArrowAgentBackend(app) as newest:
            assert newest._positions == {1: 0}


def test_lookup_preserves_sparse_unsorted_ids_and_multiple_labels() -> None:
    table = pa.table({"node_id": [12, 3, 5], "labels": [["A"], ["A", "B"], []]})
    lookup = AnaNodeLookupCache().get_or_create((DatasetFile("nodes", 3, "nodes"),), table)
    assert lookup.positions == {12: 0, 3: 1, 5: 2}
    assert lookup.label_ids == {"A": (12, 3), "B": (3,)}
    assert lookup.positions.get(4) is None
