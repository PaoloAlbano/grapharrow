"""Estimate memory headroom for concurrent allocations in this process."""

from __future__ import annotations

import ctypes
import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path
from threading import Condition
from time import monotonic

from grapharrow.core.errors import QueryError

_MIB = 1024**2
_MAX_HEADROOM_RESERVE = 64 * _MIB


def _read(path: Path) -> str:
    try:
        return path.read_text()
    except OSError:
        return ""


@lru_cache(maxsize=1)
def _linux_cgroups() -> tuple[tuple[Path, Path], ...]:
    """Find the effective cgroup and its enclosing groups on v1 and v2."""
    groups = {}
    for line in _read(Path("/proc/self/cgroup")).splitlines():
        _, controllers, path = line.split(":", 2)
        if not controllers:
            groups["cgroup2"] = Path(path)
        elif "memory" in controllers.split(","):
            groups["cgroup"] = Path(path)
    files = []
    for line in _read(Path("/proc/self/mountinfo")).splitlines():
        mount, _, filesystem = line.partition(" - ")
        kind, _, options = filesystem.split(" ", 2)
        if kind not in groups or (kind == "cgroup" and "memory" not in options.split(",")):
            continue
        _, _, _, root, location, *_ = mount.split()
        mountpoint = Path(location.replace(r"\040", " "))
        group = groups[kind]
        root_path = Path(root.replace(r"\040", " "))
        # A cgroup namespace can report a path relative to the mounted root.
        relative = (
            group.relative_to(root_path)
            if group.is_relative_to(root_path)
            else group.relative_to("/")
        )
        directory = mountpoint / relative
        names = (
            ("memory.max", "memory.current")
            if kind == "cgroup2"
            else ("memory.limit_in_bytes", "memory.usage_in_bytes")
        )
        while directory.is_relative_to(mountpoint):
            files.append((directory / names[0], directory / names[1]))
            if directory == mountpoint:
                break
            directory = directory.parent
    return tuple(files)


def _linux_headroom() -> list[int]:
    available = []
    for line in _read(Path("/proc/meminfo")).splitlines():
        if line.startswith("MemAvailable:"):
            available.append(int(line.split()[1]) * 1024 - _MAX_HEADROOM_RESERVE)
            break
    for limit_file, usage_file in _linux_cgroups():
        limit, usage = _read(limit_file).strip(), _read(usage_file).strip()
        if limit.isdecimal() and usage.isdecimal() and int(limit) < 2**60:
            capacity = int(limit)
            available.append(capacity - int(usage) - _headroom_reserve(capacity))
    return available


@lru_cache(maxsize=1)
def _darwin_proc_info() -> ctypes.CDLL:
    return ctypes.CDLL("/usr/lib/libproc.dylib")


@lru_cache(maxsize=1)
def _darwin_available_for_tick(tick: int) -> int | None:
    try:
        output = subprocess.check_output(
            ["/usr/bin/vm_stat"], text=True, stderr=subprocess.DEVNULL, timeout=0.25
        )
        pages = dict(
            (key, value.strip().rstrip("."))
            for line in output.splitlines()[1:]
            for key, _, value in [line.partition(":")]
        )
        free = int(pages["Pages free"]) + int(pages["Pages inactive"])
        return free * os.sysconf("SC_PAGE_SIZE") - _MAX_HEADROOM_RESERVE
    except (OSError, ValueError, KeyError, subprocess.SubprocessError):
        return None


def _resident_bytes() -> int | None:
    if sys.platform == "linux":
        fields = _read(Path("/proc/self/statm")).split()
        if len(fields) >= 2:
            return int(fields[1]) * os.sysconf("SC_PAGE_SIZE")
    elif sys.platform == "darwin":
        # proc_taskinfo starts with virtual size and resident size, followed by
        # CPU time accounting and counters. PROC_PIDTASKINFO has flavor 4.
        info = (ctypes.c_uint64 * 16)()
        try:
            count = _darwin_proc_info().proc_pidinfo(
                os.getpid(), 4, ctypes.c_uint64(0), ctypes.byref(info), ctypes.sizeof(info)
            )
        except (OSError, AttributeError):
            return None
        if count >= 16:
            return int(info[1])
    return None


def _headroom_reserve(limit: int) -> int:
    return min(limit // 10, _MAX_HEADROOM_RESERVE)


def memory_headroom(process_limit: int | None) -> int | None:
    """Return a conservative reading, allowing for host and container limits."""
    available = _linux_headroom() if sys.platform == "linux" else []
    if sys.platform == "darwin":
        host = _darwin_available_for_tick(int(monotonic() * 4))
        if host is not None:
            available.append(host)
    if process_limit is not None:
        resident = _resident_bytes()
        if resident is not None:
            available.append(process_limit - resident - _headroom_reserve(process_limit))
    return max(0, min(available)) if available else None


class MemoryPressureGuard:
    """Coordinate estimates for allocations that can overlap across threads."""

    def __init__(self) -> None:
        self._changed = Condition()
        self._pending = 0

    @contextmanager
    def reserve(self, amount: int, operation: str, process_limit: int | None) -> Iterator[None]:
        if not amount:
            yield
            return
        deadline = monotonic() + 0.25
        with self._changed:
            while True:
                available = memory_headroom(process_limit)
                if available is None or amount <= available - self._pending:
                    self._pending += amount
                    break
                remaining = deadline - monotonic()
                # Only wait for an in-flight allocation to finish. Queries
                # can already hold live state when they reach this boundary.
                if not self._pending or remaining <= 0:
                    raise QueryError(
                        f"Insufficient memory headroom for Cypher {operation}. "
                        f"Estimated allocation is {amount} bytes and available headroom "
                        f"is {max(0, available - self._pending)} bytes. "
                        "Retry after other work finishes or narrow the traversal.",
                        category="ResourceExhausted",
                        phase="runtime",
                        detail="MemoryPressure",
                    )
                self._changed.wait(remaining)
        try:
            yield
        finally:
            with self._changed:
                self._pending -= amount
                self._changed.notify_all()
