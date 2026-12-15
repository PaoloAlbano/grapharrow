"""Verify memory headroom and concurrent allocation reservations."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest

from grapharrow.core import memory_pressure
from grapharrow.core.errors import QueryError


def test_cgroup_headroom_intersects_host_and_ancestor_limits(monkeypatch, tmp_path: Path) -> None:
    cap, used = tmp_path / "max", tmp_path / "current"
    parent_cap, parent_used = tmp_path / "parent-max", tmp_path / "parent-current"
    cap.write_text("max")
    used.write_text("1")
    parent_cap.write_text(str(1024**3))
    parent_used.write_text(str(512 * 1024**2))
    read = memory_pressure._read
    monkeypatch.setattr(
        memory_pressure, "_linux_cgroups", lambda: ((cap, used), (parent_cap, parent_used))
    )
    monkeypatch.setattr(
        memory_pressure,
        "_read",
        lambda path: "MemAvailable: 3145728 kB\n" if path == Path("/proc/meminfo") else read(path),
    )
    assert min(memory_pressure._linux_headroom()) == 448 * 1024**2
    parent_used.write_text(str(1024**3))
    assert min(memory_pressure._linux_headroom()) < 0


def test_guard_waits_for_an_overlapping_allocation_and_releases_after_failure(monkeypatch) -> None:
    guard = memory_pressure.MemoryPressureGuard()
    second_checked = Event()
    current_headroom = 100

    def reserve_second() -> None:
        with guard.reserve(70, "join", None):
            pass

    def available(_limit) -> int:
        second_checked.set()
        return current_headroom

    monkeypatch.setattr(memory_pressure, "memory_headroom", available)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with guard.reserve(60, "join", None):
            second_checked.clear()
            second = pool.submit(reserve_second)
            assert second_checked.wait(2)
            assert not second.done()
        second.result(timeout=2)

    with pytest.raises(RuntimeError, match="operation failed"):
        with guard.reserve(80, "materialization", None):
            raise RuntimeError("operation failed")
    current_headroom = 50
    with pytest.raises(QueryError, match="Insufficient memory headroom") as error:
        reserve_second()
    assert error.value.detail == "MemoryPressure"
    current_headroom = 100
    reserve_second()
