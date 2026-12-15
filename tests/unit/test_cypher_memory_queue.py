"""Verify admission and cleanup of read traversals under memory pressure."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event
from weakref import ReferenceType, ref

import pyarrow as pa
import pytest

from grapharrow.core.errors import QueryError
from grapharrow.use_cases import cypher_memory


def pressure() -> QueryError:
    return QueryError(
        "Allocation does not fit", category="ResourceExhausted", detail="MemoryPressure"
    )


def test_traversal_waits_for_the_active_reader_and_keeps_arrival_order() -> None:
    class Frontier:
        pass

    queue = cypher_memory._TraversalQueue()
    active = Event()
    release = Event()
    entries = []
    attempts = 0
    abandoned_frontier: ReferenceType[Frontier] | None = None

    def first_reader() -> pa.Table:
        active.set()
        assert release.wait(5)
        return pa.table({"value": [1]})

    def contending_reader() -> pa.Table:
        nonlocal attempts, abandoned_frontier
        attempts += 1
        if attempts == 1:
            frontier = Frontier()
            abandoned_frontier = ref(frontier)
            raise pressure()
        entries.append(2)
        return pa.table({"value": [2]})

    def later_reader() -> pa.Table:
        entries.append(3)
        return pa.table({"value": [3]})

    with ThreadPoolExecutor(max_workers=3) as pool:
        first = pool.submit(queue.run, first_reader)
        assert active.wait(5)
        second = pool.submit(queue.run, contending_reader)
        try:
            with queue._changed:
                assert queue._changed.wait_for(
                    lambda: len(queue._waiting) == 1 and queue._active == 1, timeout=5
                )
            assert abandoned_frontier is not None
            assert abandoned_frontier() is None
            third = pool.submit(queue.run, later_reader)
            assert not second.done()
        finally:
            release.set()
        assert first.result(timeout=5)["value"].to_pylist() == [1]
        assert second.result(timeout=5)["value"].to_pylist() == [2]
        assert third.result(timeout=5)["value"].to_pylist() == [3]
    assert attempts == 2
    assert entries == [2, 3]


def test_an_isolated_memory_failure_is_returned_without_repeating_the_traversal() -> None:
    queue = cypher_memory._TraversalQueue()
    attempts = 0

    def too_large() -> pa.Table:
        nonlocal attempts
        attempts += 1
        raise pressure()

    with pytest.raises(QueryError, match="Allocation does not fit") as error:
        queue.run(too_large)
    assert error.value.detail == "MemoryPressure"
    assert attempts == 1
    assert queue.run(lambda: pa.table({"value": [1]})).num_rows == 1


def test_a_timed_out_reader_leaves_the_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    queue = cypher_memory._TraversalQueue()
    active = Event()
    release = Event()
    monkeypatch.setattr(cypher_memory, "_TRAVERSAL_WAIT_SECONDS", 0)

    def holder() -> pa.Table:
        active.set()
        assert release.wait(5)
        return pa.table({"value": [1]})

    def pressure_reader() -> pa.Table:
        raise pressure()

    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(queue.run, holder)
        try:
            assert active.wait(5)
            with pytest.raises(QueryError, match="Timed out waiting"):
                queue.run(pressure_reader)
            assert not queue._waiting
        finally:
            release.set()
        assert first.result(timeout=5).num_rows == 1
