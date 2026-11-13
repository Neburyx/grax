"""The shared client-side timing harness.

Both networked clients (Bolt to Neo4j, HTTP to Grax) drive their workloads through THIS loop, so the
only difference between the two measurements is the client library and the protocol -- not the
concurrency model, the key sequence, the warm-up policy, or the percentile arithmetic.

Concurrency uses threads sharing an index into a pre-computed key list, which mirrors the embedded
Rust runner's shared-atomic-cursor design: the engine sees the same total probe set at every
concurrency level, and only the number in flight changes.
"""
import json
import os
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graxbench_spec as spec
import producer_rows
import report_artifact


def run_workload(execute, workload, dialect, keys, threads):
    """`execute(stmt, params) -> row_count`. Returns a latency/throughput summary."""
    fn = spec.WORKLOADS[workload]

    # Warm-up: the first probes pay for connection setup, plan-cache population and cold pages in
    # whichever engine is under test; excluding them measures steady state on both sides equally.
    for k in keys[: min(20, len(keys))]:
        stmt, params = fn(dialect, k)
        execute(stmt, params)

    samples_ms = []
    rows_total = [0]
    lock = threading.Lock()
    cursor = [0]
    failures = []
    failed = threading.Event()

    def worker():
        local, local_rows = [], 0
        try:
            while not failed.is_set():
                with lock:
                    if failed.is_set():
                        break
                    i = cursor[0]
                    cursor[0] += 1
                if i >= len(keys):
                    break
                stmt, params = fn(dialect, keys[i])
                t = time.perf_counter()
                local_rows += execute(stmt, params)
                local.append((time.perf_counter() - t) * 1000.0)
        except BaseException as error:
            with lock:
                failures.append(error)
                failed.set()
        with lock:
            samples_ms.extend(local)
            rows_total[0] += local_rows

    t0 = time.perf_counter()
    ts = [threading.Thread(target=worker) for _ in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    if failures:
        raise RuntimeError("measured workload worker failed") from failures[0]
    wall = time.perf_counter() - t0

    out = spec.percentiles(samples_ms)
    out["wall_secs"] = wall
    out["ops_per_sec"] = len(samples_ms) / wall
    out["rows_total"] = rows_total[0]
    return out


def main(engine, transport, make_execute, argv):
    """Shared CLI: --ops --threads --workloads --dialect --nodes --out (+ engine-specific extras)."""
    args = {"ops": 2000, "threads": 1, "dialect": None, "nodes": spec.NODES, "out": None,
            "workloads": "point_lookup,one_hop,two_hop,var_len_1_3,degree",
            "provenance": None, "resource_facts": None, "cache_state": None,
            "ceiling_mib": None, "cache_mib": None}
    extra = {}
    explicit = set()
    it = iter(argv)
    for k in it:
        v = next(it)
        key = k.lstrip("-").replace("-", "_")
        explicit.add(key)
        if key in args:
            args[key] = int(v) if key in (
                "ops", "threads", "nodes", "ceiling_mib", "cache_mib") else v
        else:
            extra[key] = v
    structured_requested = bool(args["provenance"] or args["resource_facts"])
    if structured_requested and args["out"]:
        try:
            os.remove(args["out"])
        except FileNotFoundError:
            pass
    if bool(args["provenance"]) != bool(args["resource_facts"]):
        raise ValueError("structured read provenance inputs must be supplied together")
    structured = structured_requested
    if structured and "dialect" not in explicit:
        raise ValueError("structured read output requires explicit --dialect")
    if structured and args["cache_state"] not in ("warm", "cold"):
        raise ValueError("structured read output requires an exact --cache-state")
    if args["dialect"] is None:
        args["dialect"] = "neo4j_param" if engine == "neo4j" else "grax_literal"
    base_provenance = None
    if structured:
        base_provenance = producer_rows.load_provenance(
            args["provenance"], args["resource_facts"], engine,
            args["ceiling_mib"], args["cache_mib"])
        for workload in args["workloads"].split(","):
            sample_ops = min(args["ops"], 20) if workload in spec.SCAN_WORKLOADS else args["ops"]
            producer_rows.validate_request(
                engine=engine, transport=transport, leg=None, workload=workload,
                dialect=args["dialect"], concurrency=args["threads"], batch_size=None,
                cache_state=args["cache_state"], sample_ops=sample_ops)

    execute, close = make_execute(extra)
    results = {}
    rows = []
    try:
        for w in args["workloads"].split(","):
            ops = min(args["ops"], 20) if w in spec.SCAN_WORKLOADS else args["ops"]
            keys = spec.query_keys(1, ops, nodes=args["nodes"])
            r = run_workload(execute, w, args["dialect"], keys, args["threads"])
            print(f"{w:<14} {args['dialect']:<13} t={args['threads']} ops={r['ops']} "
                  f"{r['p50_ms']:.3f} ms p50 / {r['p99_ms']:.3f} p99 / {r['ops_per_sec']:.0f} ops/s",
                  file=sys.stderr)
            results[w] = r
            if structured:
                rows.extend(producer_rows.rows_from_stats(
                    r, engine=engine, transport=transport, leg=None, workload=w,
                    dialect=args["dialect"], concurrency=args["threads"], batch_size=None,
                    cache_state=args["cache_state"], base_provenance=base_provenance))
    finally:
        close()

    report = {"engine": engine, "transport": transport, "dialect": args["dialect"],
              "threads": args["threads"], "spec": {"nodes": args["nodes"]},
              "workloads": results}
    if structured:
        report_artifact.validate_rows(rows)
        report["rows"] = rows
    text = json.dumps(report, indent=2)
    print(text)
    if args["out"]:
        if structured:
            report_artifact.atomic_write(Path(args["out"]), report)
        else:
            open(args["out"], "w").write(text)
