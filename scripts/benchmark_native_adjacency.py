"""Compare experimental Native adjacency layouts on disposable databases.

Run as `python -m scripts.benchmark_native_adjacency --help` from the checkout.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import resource
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from statistics import median, quantiles
from threading import Barrier
from time import perf_counter_ns
from typing import Any
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from grapharrow.app import GraphArrowApplication, build_application
from grapharrow.config import GraphArrowSettings
from grapharrow.domain.scan import ScanPredicate
from grapharrow.use_cases.ana import GraphArrowAgentBackend
from scripts.native_adjacency_prototype import Layout, native_adjacency_layout

NODE = "MATCH (a:Probe {serial:$serial})"
OUT = "-[:LINK]->"
IN = "<-[:LINK]-"
RETURN = " RETURN b.serial AS serial ORDER BY serial"
QUERIES = {
    "out": NODE + OUT + "(b:Probe)" + RETURN,
    "in": NODE + IN + "(b:Probe)" + RETURN,
    "two_hops": NODE + OUT + "(:Probe)" + OUT + "(b:Probe)" + RETURN,
    "three_hops": NODE + OUT + "(:Probe)" + OUT + "(:Probe)" + OUT + "(b:Probe)" + RETURN,
    "broad": "MATCH (:Probe)-[:LINK]->(:Probe) RETURN count(*) AS edges",
}
WITH_QUERIES = {
    "out": NODE + " WITH a AS seed MATCH (seed)" + OUT + "(b:Probe) RETURN b.serial AS serial",
    "in": NODE + " WITH a AS seed MATCH (seed)" + IN + "(b:Probe) RETURN b.serial AS serial",
    "two_hops": NODE
    + " WITH a AS seed MATCH (seed)"
    + OUT
    + "(:Probe)"
    + OUT
    + "(b:Probe) RETURN b.serial AS serial",
}
MARKER = ".native-adjacency-benchmark.json"


def build_fixture(app: GraphArrowApplication, size: int, hub: bool) -> None:
    _, nodes = app.use_cases.graph.create_nodes_bulk(
        table=pa.table({"serial": np.arange(size, dtype=np.int64)}), default_labels=("Probe",)
    )
    ids = np.asarray([node.node_id for node in nodes], dtype=np.int64)
    sources = np.repeat(ids, 3)
    targets = ids[(np.arange(size)[:, None] + [1, 31, 97]) % size].reshape(-1)
    if hub:
        width = min(size - 1, 16_384)
        neighbors = ids[1 : width + 1]
        center = np.full(width, ids[0], dtype=np.int64)
        sources = np.concatenate((sources, center, neighbors))
        targets = np.concatenate((targets, neighbors, center))
    app.use_cases.graph.create_edges_bulk(
        table=pa.table({"src_id": sources, "dst_id": targets, "rel_type": ["LINK"] * len(sources)})
    )
    app.use_cases.indexes.create_index(
        name="probe_serial",
        kind="range",
        owner_kind="label",
        owner_name="Probe",
        property_names=("serial",),
    )


def application(
    root: Path,
    mode: Layout,
    width: int,
    *,
    selective: bool,
    adaptive: bool = False,
    read_cache_bytes: int = 0,
    incremental: bool = False,
) -> GraphArrowApplication:
    settings = GraphArrowSettings(
        _env_file=None,
        storage_backend="native",
        ana_native_lazy_edges_enabled=selective,
        snapshot_table_cache_max_bytes=(4 if selective and not adaptive else 64) * 1024**2,
    )
    with native_adjacency_layout(
        mode, width, adaptive=adaptive, read_cache_bytes=read_cache_bytes, incremental=incremental
    ):
        return build_application(root, settings=settings)


def observe_io(app: GraphArrowApplication, call: Callable[[], Any]) -> dict[str, int]:
    filesystem = app.adapters.filesystem
    resolve = filesystem.resolve
    selected = set()

    def observe(path: str | Path) -> Any:
        if "/derived/adjacency/" in str(path):
            selected.add(path)
        return resolve(path)

    with patch.object(filesystem, "resolve", side_effect=observe):
        call()
    return {
        "adjacency_objects": len(selected),
        "adjacency_object_bytes": sum(filesystem.file_size(path) or 0 for path in selected),
    }


def fingerprint(result: Any) -> str:
    if isinstance(result, pa.Table):
        result = result.sort_by("edge_id").to_pydict()
    return hashlib.sha256(json.dumps(result, sort_keys=True).encode()).hexdigest()


def measure(
    app: GraphArrowApplication, call: Callable[[], Any], *, repeats: int, waves: int
) -> dict[str, Any]:
    def timed() -> tuple[float, Any]:
        start = perf_counter_ns()
        result = call()
        return (perf_counter_ns() - start) / 1e6, result

    first, result = timed()
    digest = fingerprint(result)
    io = observe_io(app, call)

    def checked(sample: tuple[float, Any]) -> float:
        elapsed, value = sample
        assert fingerprint(value) == digest
        return elapsed

    samples = [checked(timed()) for _ in range(repeats)]
    parallel = []
    with ThreadPoolExecutor(max_workers=10) as pool:
        for _ in range(waves):
            barrier = Barrier(10)

            def simultaneous(_: int, barrier: Barrier = barrier) -> tuple[float, Any]:
                barrier.wait()
                return timed()

            parallel.extend(checked(sample) for sample in pool.map(simultaneous, range(10)))
    return {
        "first_ms": first,
        "one_client": _timings(samples),
        "ten_clients": _timings(parallel),
        "result_sha256": digest,
        "rows": result.num_rows if isinstance(result, pa.Table) else len(result),
        **io,
    }


def _timings(samples: list[float]) -> dict[str, Any]:
    return {
        "p50_ms": median(samples),
        "p95_ms": quantiles(samples, n=20, method="inclusive")[18],
        "samples_ms": samples,
    }


def select_nodes(
    app: GraphArrowApplication, owners: tuple[int, ...], *, incoming: bool = False, hops: int = 1
) -> pa.Table:
    store = app.repositories.graph
    manifest = app.use_cases.graph.capture_snapshot()
    column = "dst_id" if incoming else "src_id"
    files = store.adjacency_files(
        manifest.adjacency_by_dest if incoming else manifest.adjacency_by_source, rel_type="LINK"
    )
    load = store.load_adjacency_by_dest_table if incoming else store.load_adjacency_by_source_table
    for _ in range(hops):
        table = load(files, predicates=(ScanPredicate(column, "in", owners),))
        table = table.filter(pc.is_in(table[column], value_set=pa.array(owners, type=pa.int64())))
        owners = tuple(sorted(pc.unique(table["src_id" if incoming else "dst_id"]).to_pylist()))
    return table


def ana_workflow(
    app: GraphArrowApplication,
    serial: int,
    *,
    direction: str = "out",
    hops: int = 1,
    limit: int = 1024,
) -> Any:
    with GraphArrowAgentBackend(app) as backend:
        handle = backend.call(
            "node_search", {"label": "Probe", "property": "serial", "value": serial, "as": "n0"}
        )["handle"]
        for step in range(hops):
            handle = backend.call(
                "expand",
                {
                    "from": handle,
                    "source": f"n{step}",
                    "relationship_type": "LINK",
                    "target_label": "Probe",
                    "direction": direction,
                    "as": f"n{step + 1}",
                    "limit": limit,
                },
            )["handle"]
        selected = backend.call(
            "project", {"from": handle, "select": [{"var": f"n{hops}", "property": "serial"}]}
        )
        return backend.call("fetch", {"from": selected["handle"], "limit": limit})["rows"]


def measure_reads(args: argparse.Namespace) -> dict[str, Any]:
    cases = {}
    serial = 0 if args.hub else args.nodes // 2
    anchor = serial + 1

    def run(group: str, name: str, call: Callable[[GraphArrowApplication], Any]) -> None:
        if args.groups and group not in args.groups:
            return
        selective = group in {"reader", "cypher_selective", "cypher_disk", "ana_selective"}
        app = application(
            args.database,
            args.mode,
            args.segment_nodes,
            selective=selective,
            adaptive=args.adaptive,
            read_cache_bytes=args.read_cache_bytes,
        )
        record = measure(app, lambda: call(app), repeats=args.repeats, waves=args.waves)
        assert record["rows"] > 0, (group, name)
        cases[f"{group}/{name}"] = record
        print(
            f"{group}/{name} p50={record['one_client']['p50_ms']:.2f} ms",
            flush=True,
        )

    run("reader", "out", lambda app: select_nodes(app, (anchor,)))
    run("reader", "in", lambda app: select_nodes(app, (anchor,), incoming=True))
    if not args.hub:
        run("reader", "three_hops", lambda app: select_nodes(app, (anchor,), hops=3))
    for count in (64, 4096, 40_000):
        if count <= args.nodes:
            owners = tuple(range(1, args.nodes + 1, args.nodes // count))[:count]
            run("reader", f"frontier_{count}", lambda app, ids=owners: select_nodes(app, ids))

    for group in ("cypher_default", "cypher_selective"):
        for case, query in QUERIES.items():
            if args.hub and case in {"two_hops", "three_hops"}:
                continue
            run(
                group,
                case,
                lambda app, source=query: list(
                    app.use_cases.cypher.execute(source, {"serial": serial}).rows
                ),
            )
    for case, query in WITH_QUERIES.items():
        if args.hub and case == "two_hops":
            continue
        run(
            "cypher_disk",
            case,
            lambda app, source=query: sorted(
                row["serial"]
                for row in app.use_cases.cypher.execute(source, {"serial": serial}).rows
            ),
        )
    # Compare the optional storage reader on fresh workflows with the default ANA path.
    for group in ("ana_default", "ana_selective"):
        run(group, "out", lambda app: ana_workflow(app, serial))
        run(group, "in", lambda app: ana_workflow(app, serial, direction="in"))
        if not args.hub:
            run(group, "two_hops", lambda app: ana_workflow(app, serial, hops=2))
    return cases


def _measure_write(
    app: GraphArrowApplication, operation: Callable[..., Any], **arguments: Any
) -> tuple[Any, dict[str, int | float]]:
    graph = app.use_cases.graph
    before = graph.capture_snapshot()
    start = perf_counter_ns()
    result = operation(**arguments)
    elapsed = (perf_counter_ns() - start) / 1e6
    after = graph.capture_snapshot()
    assert after.parent_snapshot_id == before.snapshot_id
    old = set(before.adjacency_by_source + before.adjacency_by_dest)
    new = set(after.adjacency_by_source + after.adjacency_by_dest) - old
    return result, {
        "ms": elapsed,
        "adjacency_objects_written": len(new),
        "adjacency_bytes_written": sum(
            app.adapters.filesystem.file_size(Path(app.layout.root) / file.path) or 0
            for file in new
        ),
    }


def measure_writes(app: GraphArrowApplication, nodes: int, repeats: int) -> Any:
    graph = app.use_cases.graph
    observations: dict[str, list[Any]] = {"append": [], "set": [], "delete": []}
    for trial in range(repeats):
        source = 1 if trial % 2 == 0 else nodes // 2
        target = nodes - trial
        (_, edge), appended = _measure_write(
            app, graph.create_edge, src_id=source, dst_id=target, rel_type="LINK", properties={}
        )
        _, updated = _measure_write(
            app,
            graph.update_properties_batch,
            node_updates=(),
            edge_updates=((edge.edge_id, "weight", 1),),
        )
        _, deleted = _measure_write(
            app, graph.delete_entities_batch, node_ids=(), edge_ids=(edge.edge_id,)
        )
        for name, measurement in (("append", appended), ("set", updated), ("delete", deleted)):
            observations[name].append({**measurement, "source": source})
    return observations


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("build", "read", "write"))
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--mode", choices=("current", "segmented-parquet", "csr"), required=True)
    parser.add_argument("--segment-nodes", type=int, default=8192)
    parser.add_argument("--nodes", type=int, default=200_000)
    parser.add_argument("--hub", action="store_true")
    parser.add_argument("--adaptive", action="store_true")
    parser.add_argument("--read-cache-bytes", type=int, default=0)
    parser.add_argument("--incremental", action="store_true")
    parser.add_argument("--repeats", type=int, default=9)
    parser.add_argument("--waves", type=int, default=3)
    parser.add_argument(
        "--groups",
        nargs="+",
        choices=(
            "reader",
            "cypher_default",
            "cypher_selective",
            "cypher_disk",
            "ana_default",
            "ana_selective",
        ),
    )
    args = parser.parse_args()
    if args.nodes < 100 or args.repeats < 2 or args.waves < 1:
        parser.error("Use at least 100 nodes, two repetitions and one wave.")
    if args.read_cache_bytes < 0:
        parser.error("The read cache budget must be nonnegative.")
    pa.set_cpu_count(4)
    pa.set_io_thread_count(4)
    config = {name: getattr(args, name) for name in ("mode", "segment_nodes", "nodes", "hub")}
    marker = args.database / MARKER
    if args.action == "build":
        args.database.mkdir(parents=True, exist_ok=True)
        if any(args.database.iterdir()):
            parser.error("Build requires an empty database directory.")
    elif not marker.is_file() or json.loads(marker.read_text()) != config:
        parser.error("The benchmark fixture does not match the requested configuration.")
    app = application(
        args.database, args.mode, args.segment_nodes, selective=False, incremental=args.incremental
    )
    if args.action == "build":
        start = perf_counter_ns()
        build_fixture(app, args.nodes, args.hub)
        elapsed_ms = (perf_counter_ns() - start) / 1e6
        marker.write_text(json.dumps(config) + "\n")
        snapshot = app.use_cases.graph.capture_snapshot()
        files = snapshot.adjacency_by_source + snapshot.adjacency_by_dest
        results = {
            "elapsed_ms": elapsed_ms,
            "edges": sum(file.row_count for file in snapshot.edges),
            "adjacency_objects": len(files),
            "adjacency_bytes": sum((args.database / file.path).stat().st_size for file in files),
        }
    elif args.action == "read":
        results = measure_reads(args)
    else:
        results = measure_writes(app, args.nodes, args.repeats)
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    report = {
        **config,
        "adaptive": args.adaptive,
        "read_cache_bytes": args.read_cache_bytes,
        "incremental": args.incremental,
        "python": platform.python_version(),
        "pyarrow": pa.__version__,
        "peak_rss_bytes": peak if platform.system() == "Darwin" else peak * 1024,
        "results": results,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
