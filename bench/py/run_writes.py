"""Write workloads over a network transport: Neo4j/Bolt or Grax/HTTP.

The output names no storage engine and is not for comparisons or published figures.

Mirrors `grax-write.rs` leg for leg, so each engine is measured on the same three shapes:

  * `autocommit` -- one `CREATE` per durable commit (write LATENCY).
  * `batch_txn`  -- `batch` single-row `CREATE` statements inside ONE explicit transaction
                    (insert THROUGHPUT), distinct from `cap.a4.unwind.subset`.
  * `unwind`     -- `cap.a4.unwind.subset`: one `UNWIND $rows AS r CREATE (...)` statement per
                    transaction, tracked by `cell.write.unwind_bolt`/`unwind_http`.
  * `update`     -- indexed `MATCH ... SET`, auto-committed.
  * `update_unwind` -- R15's parameterized bulk indexed-update shape
                       (`cap.a4.write.indexed_update_throughput`).
  * `relationship_create` -- R16's frozen two-correlated-anchor relationship create, tracked by
                              `cap.a1.relationship_create.two_anchor`.

Transport exclusions are reported by `cap.a4.capability_matrix`; this runner does not author status.
"""
import base64
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graxbench_spec as spec
import producer_rows
import report_artifact

KEY_BASE = 100_000_000
UPDATE_UNWIND_STATEMENT = "UNWIND $rows AS r MATCH (n:Person {key: r.key}) SET n.age = r.age"
UPDATE_UNWIND_ID = "r15.update_unwind.v1"
R16_ANCHOR_STATEMENT = (
    "UNWIND $rows AS r CREATE "
    "(:Person {key: r.key, name: r.name, age: r.age, country: r.country})"
)
R16_STATEMENT = (
    "UNWIND $rows AS r MATCH (a:Person {key: r.s}) MATCH (b:Person {key: r.d}) "
    "CREATE (a)-[:KNOWS {weight: r.w}]->(b)"
)
R16_STATEMENT_ID = "r16.relationship_create.v1"


def bounded_json(path, limit):
    with open(path, "rb") as handle:
        raw = handle.read(limit + 1)
    if not raw or len(raw) > limit:
        raise ValueError("R15 provenance input is empty or oversized")
    return json.loads(raw)


def pct(samples_ms, wall, rows):
    out = spec.percentiles(samples_ms)
    out["wall_secs"] = wall
    out["ops_per_sec"] = len(samples_ms) / wall
    out["rows_total"] = rows
    return out


def bolt_backend(extra):
    from neo4j import GraphDatabase
    driver = GraphDatabase.driver(extra.get("uri", "bolt://127.0.0.1:7687"),
                                  auth=("neo4j", extra.get("password", "graxbench123")))
    driver.verify_connectivity()
    sess = driver.session(database="neo4j")

    def autocommit(stmt, params):
        return len(list(sess.run(stmt, **params)))

    def batch(stmts):
        with sess.begin_transaction() as tx:
            for s, p in stmts:
                tx.run(s, **p).consume()
            tx.commit()

    def unwind(rows):
        sess.run("UNWIND $rows AS r CREATE (:Bench {key: r.key, name: r.name})",
                 rows=rows).consume()

    def close():
        sess.close()
        driver.close()

    return autocommit, batch, unwind, close


def http_backend(extra):
    import http.client
    host, port = extra.get("host", "127.0.0.1"), int(extra.get("port", "7999"))
    c = http.client.HTTPConnection(host, port, timeout=600)

    def autocommit(stmt, params):
        query_handle = base64.urlsafe_b64encode(os.urandom(16)).decode("ascii").rstrip("=")
        body = json.dumps({"query_handle": query_handle, "requested_deadline": None,
                           "statement": stmt, "params": params, "mode": "write",
                           "framing": "json", "format_version": 3})
        c.request("POST", "/query", body=body,
                  headers={"Content-Type": "application/json",
                           "Content-Length": str(len(body))})
        r = c.getresponse()
        raw = r.read()
        if r.status != 200:
            raise RuntimeError(f"HTTP {r.status}: {raw[:300]!r}")
        doc = json.loads(raw)
        if not isinstance(doc, dict) or set(doc) != {
                "format_version", "handle", "effective_deadline", "body"}:
            raise RuntimeError("malformed Grax success envelope")
        if doc["format_version"] != 3 or doc["handle"] != query_handle:
            raise RuntimeError("mismatched Grax success identity")
        deadline = doc["effective_deadline"]
        if (not isinstance(deadline, dict) or set(deadline) != {"timeout_ms", "clamped"}
                or type(deadline["timeout_ms"]) is not int or deadline["timeout_ms"] <= 0
                or type(deadline["clamped"]) is not bool):
            raise RuntimeError("malformed Grax effective deadline")
        body = doc["body"]
        if not isinstance(body, dict) or body.get("kind") not in ("write", "committed"):
            raise RuntimeError("unexpected Grax success body")
        if body["kind"] == "committed":
            if set(body) != {"kind"}:
                raise RuntimeError("malformed committed acknowledgement")
            return 0
        if set(body) != {"kind", "columns", "rows", "stats"}:
            raise RuntimeError("malformed Grax write body")
        if not isinstance(body["columns"], list) or not isinstance(body["rows"], list):
            raise RuntimeError("malformed Grax write rows")
        stats = body["stats"]
        if (not isinstance(stats, dict) or set(stats) != {"rows_returned"}
                or type(stats["rows_returned"]) is not int
                or stats["rows_returned"] != len(body["rows"])):
            raise RuntimeError("mismatched Grax write statistics")
        return len(body["rows"])

    def unsupported(*_a, **_k):
        raise NotImplementedError("excluded by cap.a4.capability_matrix")

    def unwind(rows):
        return autocommit(
            "UNWIND $rows AS r CREATE (:Bench {key: r.key, name: r.name})", {"rows": rows})

    return autocommit, unsupported, unwind, c.close


def main(argv):
    args = {"engine": "bolt", "ops": 1000, "batch": 1000, "nodes": spec.NODES,
            "legs": "autocommit,batch_txn,unwind,update", "out": None,
            "provenance": None, "resource_facts": None, "ceiling_mib": None, "cache_mib": None,
            "r16_setup_only": False, "r16_measure_only": False}
    extra = {}
    it = iter(argv)
    for k in it:
        if k in ("--r16-setup-only", "--r16-measure-only"):
            args[k.lstrip("-").replace("-", "_")] = True
            continue
        v = next(it)
        key = k.lstrip("-").replace("-", "_")
        if key in args:
            args[key] = int(v) if key in ("ops", "batch", "nodes", "ceiling_mib", "cache_mib") else v
        else:
            extra[key] = v

    engine = args["engine"]
    legs = args["legs"].split(",")
    has_update_unwind = "update_unwind" in legs
    structured_requested = bool(args["provenance"] or args["resource_facts"])
    has_r16 = "relationship_create" in legs
    has_r15 = any(leg in ("update", "update_unwind") for leg in legs) and engine == "http"
    # R16's evidence report has its own validated schema; it is not a 4g report-row producer until
    # the readiness/candidate handoff admits it.
    structured = structured_requested and not has_r16
    if (structured_requested or has_update_unwind or has_r15 or has_r16) and args["out"]:
        try:
            os.remove(args["out"])
        except FileNotFoundError:
            pass
    if bool(args["provenance"]) != bool(args["resource_facts"]):
        raise ValueError("structured provenance inputs must be supplied together")
    if has_update_unwind and engine == "bolt":
        raise ValueError(
            "update_unwind is scoped by cap.a4.write.indexed_update_throughput; "
            "transport exclusions come from cap.a4.capability_matrix"
        )
    if has_r16:
        if engine == "bolt":
            raise ValueError("the dedicated R16 Bolt producer belongs to Pass C")
        if legs != ["relationship_create"]:
            raise ValueError("R16 must run as its own leg")
        if args["ops"] != spec.R16_ROWS or args["batch"] != spec.R16_ROWS:
            raise ValueError("R16 requires --ops 1000 --batch 1000")
        if args["r16_setup_only"] and args["r16_measure_only"]:
            raise ValueError("R16 modes conflict")
    elif args["r16_setup_only"] or args["r16_measure_only"]:
        raise ValueError("R16 mode requires its leg")
    if engine not in ("bolt", "http"):
        raise ValueError(f"unknown engine {engine}")
    provenance = None
    base_provenance = None
    report_engine = "neo4j" if engine == "bolt" else "grax"
    if structured:
        if engine == "http" and (not args["ceiling_mib"] or not args["cache_mib"]):
            raise ValueError("structured HTTP provenance requires application limits")
        base_provenance = producer_rows.load_provenance(
            args["provenance"], args["resource_facts"], report_engine,
            args["ceiling_mib"], args["cache_mib"])
        for leg in legs:
            if leg == "update_unwind":
                # R15 remains a qualified diagnostic descriptor. P8 consumes its accepted
                # evidence separately; an unclaimed numeric row is never publishable here.
                continue
            producer_rows.validate_request(
                engine=report_engine, transport=engine, leg=leg, workload=None, dialect=None,
                concurrency=None,
                batch_size=(args["batch"] if leg in ("batch_txn", "unwind") else None),
                cache_state=None,
                sample_ops=(max(args["ops"] // args["batch"], 1)
                            if leg in ("batch_txn", "unwind") else args["ops"]))
    if has_r15 or has_r16:
        if args["provenance"]:
            if not args["ceiling_mib"] or not args["cache_mib"]:
                raise ValueError("Grax evidence provenance requires application limits")
            common = bounded_json(args["provenance"], 16 * 1024)
            resource = bounded_json(args["resource_facts"], 1024)
            provenance = {
                "common": common,
                "resource_envelope": {"os": resource, "application": {
                    "ceiling_mib": args["ceiling_mib"], "cache_mib": args["cache_mib"]}},
                "write_caps": {"max_mutations": 1_000_000, "max_write_mib": 256},
                "http_byte_caps": {
                    "max_request_bytes": 4 * 1024 * 1024,
                    "max_response_bytes": 64 * 1024 * 1024,
                },
            }
    autocommit, batch, unwind, close = (bolt_backend if engine == "bolt" else http_backend)(extra)
    if args["r16_setup_only"]:
        try:
            autocommit(R16_ANCHOR_STATEMENT, {"rows": spec.r16_anchors()})
        finally:
            close()
        return
    results = {}
    rows = []
    ops = args["ops"]

    try:
        for leg in legs:
            try:
                if leg == "autocommit":
                    samples, t0 = [], time.perf_counter()
                    for i in range(ops):
                        k = KEY_BASE + 200_000_000 + i
                        t = time.perf_counter()
                        autocommit(f"CREATE (:Bench {{key: {k}, name: 'w{k}'}})", {})
                        samples.append((time.perf_counter() - t) * 1000)
                    results[leg] = pct(samples, time.perf_counter() - t0, ops)

                elif leg == "batch_txn":
                    n, b = max(ops // args["batch"], 1), args["batch"]
                    base = KEY_BASE + 300_000_000
                    samples, t0 = [], time.perf_counter()
                    for i in range(n):
                        stmts = [(f"CREATE (:Bench {{key: {base + i*b + j}, "
                                  f"name: 'b{base + i*b + j}'}})", {}) for j in range(b)]
                        t = time.perf_counter()
                        batch(stmts)
                        samples.append((time.perf_counter() - t) * 1000)
                    results[leg] = pct(samples, time.perf_counter() - t0, n * b)

                elif leg == "unwind":
                    n, b = max(ops // args["batch"], 1), args["batch"]
                    base = KEY_BASE + 400_000_000
                    samples, t0 = [], time.perf_counter()
                    for i in range(n):
                        request_rows = [{"key": base + i*b + j, "name": f"u{base + i*b + j}"}
                                        for j in range(b)]
                        t = time.perf_counter()
                        unwind(request_rows)
                        samples.append((time.perf_counter() - t) * 1000)
                    results[leg] = pct(samples, time.perf_counter() - t0, n * b)

                elif leg == "update":
                    keys = spec.query_keys(3, ops, nodes=args["nodes"])
                    samples, t0 = [], time.perf_counter()
                    for i, k in enumerate(keys):
                        t = time.perf_counter()
                        autocommit(f"MATCH (n:Person {{key: {k}}}) SET n.age = {20 + i % 60}", {})
                        samples.append((time.perf_counter() - t) * 1000)
                    results[leg] = pct(samples, time.perf_counter() - t0, ops)

                elif leg == "update_unwind":
                    n, b = max(ops // args["batch"], 1), args["batch"]
                    keys = spec.query_keys(3, n * b, nodes=args["nodes"])
                    samples, t0 = [], time.perf_counter()
                    for statement_index in range(n):
                        start = statement_index * b
                        request_rows = [{"key": keys[start + j], "age": 20 + (start + j) % 60}
                                        for j in range(b)]
                        t = time.perf_counter()
                        autocommit(UPDATE_UNWIND_STATEMENT, {"rows": request_rows})
                        samples.append((time.perf_counter() - t) * 1000)
                    results[leg] = pct(samples, time.perf_counter() - t0, n * b)
                    results[leg]["producer"] = {
                        "schema_version": 1,
                        "statement_id": UPDATE_UNWIND_ID,
                        "row_stream": 3,
                        "age_base": 20,
                        "age_modulus": 60,
                        "rows_per_statement": b,
                        "statements": n,
                    }

                elif leg == "relationship_create":
                    if not args["r16_measure_only"]:
                        autocommit(R16_ANCHOR_STATEMENT, {"rows": spec.r16_anchors()})
                    request_rows = spec.r16_relationship_rows()
                    t = time.perf_counter()
                    autocommit(R16_STATEMENT, {"rows": request_rows})
                    elapsed = time.perf_counter() - t
                    results[leg] = pct([elapsed * 1000], elapsed, spec.R16_ROWS)
                    results[leg]["producer"] = {
                        "schema_version": 1,
                        "statement_id": R16_STATEMENT_ID,
                        "seed": f"0x{spec.R16_SEED:016X}",
                        "source_start": spec.R16_SOURCE_START,
                        "destination_start": spec.R16_DESTINATION_START,
                        "anchors": 2 * spec.R16_ROWS,
                        "rows_per_statement": spec.R16_ROWS,
                        "statements": 1,
                    }

                else:
                    raise ValueError(f"unknown leg {leg}")

                if provenance is not None and leg in (
                        "update", "update_unwind", "relationship_create"):
                    cell_provenance = dict(provenance)
                    cell_provenance["sample_ops"] = results[leg]["ops"]
                    if leg in ("update_unwind", "relationship_create"):
                        cell_provenance["unwind_caps"] = {
                            "max_unwind_list_len": 1_000_000,
                            "max_rows": 1_000_000,
                        }
                    results[leg]["provenance"] = cell_provenance

                if structured and leg != "update_unwind":
                    rows.extend(producer_rows.rows_from_stats(
                        results[leg], engine=report_engine, transport=engine,
                        leg=leg, workload=None, dialect=None, concurrency=None,
                        batch_size=(args["batch"] if leg in ("batch_txn", "unwind", "update_unwind")
                                    else None), cache_state=None,
                        base_provenance=base_provenance))

                r = results[leg]
                print(f"{leg:<12} ops={r['ops']} {r['p50_ms']:.3f} ms p50 / "
                      f"{r['p99_ms']:.3f} p99 / {r['ops_per_sec']:.0f} ops/s", file=sys.stderr)
            except NotImplementedError as e:
                if structured:
                    raise ValueError(
                        "structured output cannot contain an unsupported report family") from e
                results[leg] = {"unsupported": str(e)}
                print(f"{leg:<12} UNSUPPORTED: {e}", file=sys.stderr)
    finally:
        close()

    if structured:
        report_artifact.validate_rows(rows)
    report = {"engine": report_engine,
              "transport": engine, "phase": "write", "batch": args["batch"], "legs": results}
    if structured:
        report["rows"] = rows
    text = json.dumps(report, indent=2)
    print(text)
    if args["out"]:
        if structured:
            report_artifact.atomic_write(Path(args["out"]), report)
        elif has_update_unwind or has_r15 or has_r16:
            temporary = f"{args['out']}.{os.getpid()}.tmp"
            try:
                with open(temporary, "w", encoding="utf-8") as handle:
                    handle.write(text)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temporary, args["out"])
            finally:
                try:
                    os.remove(temporary)
                except FileNotFoundError:
                    pass
        else:
            open(args["out"], "w").write(text)


if __name__ == "__main__":
    main(sys.argv[1:])
