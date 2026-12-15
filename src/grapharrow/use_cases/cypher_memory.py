"""Statement-scoped Cypher memory checks and variable-length traversal joins."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass
from threading import Condition

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]

from grapharrow.adapters import PyArrowTabularAdapter
from grapharrow.config import DEFAULT_VARIABLE_LENGTH_HOPS
from grapharrow.core.errors import QueryError
from grapharrow.core.memory_pressure import MemoryPressureGuard

FRONTIER_RESERVATION_BYTES = 1 << 20
_TRAVERSAL_WAIT_SECONDS = 30.0


@dataclass(slots=True)
class _ExecutionLimits:
    max_hops: int
    process_memory_limit: int | None
    has_traversal: bool = False
    queue_reads: bool = False


_limits: ContextVar[_ExecutionLimits | None] = ContextVar("cypher_execution_limits", default=None)
_guard = MemoryPressureGuard()


@contextmanager
def execution_limits(max_hops: int, process_memory_limit: int | None) -> Iterator[None]:
    token = _limits.set(_ExecutionLimits(max_hops, process_memory_limit))
    try:
        yield
    finally:
        _limits.reset(token)


def variable_length_hop_limit(*, compiling: bool = False) -> int:
    limits = _limits.get()
    if compiling and limits is not None:
        limits.has_traversal = True
    return limits.max_hops if limits else DEFAULT_VARIABLE_LENGTH_HOPS


def has_traversal() -> bool:
    limits = _limits.get()
    return limits is not None and limits.has_traversal


def enable_read_traversal_queue() -> None:
    limits = _limits.get()
    if limits is not None:
        limits.queue_reads = True


def reserve_memory(amount: int, operation: str) -> AbstractContextManager[None]:
    limits = _limits.get()
    if limits is None:
        return nullcontext()
    return _guard.reserve(amount, operation, limits.process_memory_limit)


def reserve_python_rows(
    table: pa.Table, operation: str, *, extra_per_row: int = 0
) -> AbstractContextManager[None]:
    # Account for Python containers/values as well as variable-width payloads.
    estimated = 2 * table.nbytes + table.num_rows * (256 + 72 * table.num_columns + extra_per_row)
    return reserve_memory(estimated, operation)


class _TraversalQueue:
    """Drain competing reads before replaying a pure traversal on its snapshot."""

    def __init__(self) -> None:
        self._changed = Condition()
        self._active = 0
        self._exclusive = False
        self._waiting: deque[object] = deque()

    def run(self, expand: Callable[[], pa.Table]) -> pa.Table:
        ticket = object()
        with self._changed:
            immediate = not self._exclusive and not self._waiting
            if immediate:
                self._active += 1
            else:
                self._waiting.append(ticket)
        if immediate:
            try:
                return expand()
            except QueryError as error:
                with self._changed:
                    if error.detail != "MemoryPressure" or (
                        self._active == 1 and not self._waiting
                    ):
                        raise
                    self._waiting.append(ticket)
            finally:
                with self._changed:
                    self._active -= 1
                    self._changed.notify_all()

        # The failed expansion has unwound here, releasing its frontier and
        # reservations before this reader waits for other readers to finish.
        with self._changed:
            try:
                admitted = self._changed.wait_for(
                    lambda: (
                        self._active == 0 and not self._exclusive and self._waiting[0] is ticket
                    ),
                    timeout=_TRAVERSAL_WAIT_SECONDS,
                )
            finally:
                self._waiting.remove(ticket)
                self._changed.notify_all()
            if not admitted:
                raise QueryError(
                    "Timed out waiting for other Cypher traversals to release memory.",
                    category="ResourceExhausted",
                    phase="runtime",
                    detail="MemoryPressure",
                )
            self._exclusive = True
        try:
            return expand()
        finally:
            with self._changed:
                self._exclusive = False
                self._changed.notify_all()


_queue = _TraversalQueue()


def run_read_traversal(expand: Callable[[], pa.Table]) -> pa.Table:
    limits = _limits.get()
    if limits is not None and limits.has_traversal and limits.queue_reads:
        return _queue.run(expand)
    return expand()


class TraversalJoin:
    """Reuse edge multiplicities to estimate each expansion before the Arrow join."""

    def __init__(self, keys: pa.ChunkedArray) -> None:
        with reserve_memory(keys.nbytes + 40 * len(keys), "adjacency cardinality estimation"):
            degree = pc.value_counts(keys)
        self._keys = degree.field("values")
        self._degrees = degree.field("counts")
        self._max_degree = pc.max(self._degrees).as_py() or 0
        self._input_rows = len(keys)

    def join(
        self,
        tabular: PyArrowTabularAdapter,
        left: pa.Table,
        right: pa.Table,
        *,
        left_key: str,
        right_key: str,
    ) -> pa.Table:
        if self._max_degree == 1 and self._input_rows:
            # A unique right key can yield at most one match per frontier row.
            candidates = left.num_rows
        else:
            keys = left[left_key]
            with reserve_memory(keys.nbytes + 48 * len(keys), "frontier cardinality estimation"):
                frequencies = pc.value_counts(keys)
                indices = pc.index_in(frequencies.field("values"), value_set=self._keys)
                candidates = (
                    pc.sum(
                        pc.multiply_checked(
                            frequencies.field("counts"), pc.take(self._degrees, indices)
                        )
                    ).as_py()
                    or 0
                )
        row_bytes = max(8 * left.num_columns, left.nbytes // max(left.num_rows, 1)) + max(
            8 * right.num_columns, right.nbytes // max(right.num_rows, 1)
        )
        # Arrow can retain both inputs and temporary hash/projection buffers.
        estimate = (
            left.nbytes + right.nbytes + 32 * right.num_rows + candidates * (2 * row_bytes + 32)
        )
        with reserve_memory(estimate, "traversal join"):
            return tabular.inner_join(left, right, left_keys=left_key, right_keys=right_key)
