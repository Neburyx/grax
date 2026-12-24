"""Neo4j workload client over Bolt.

The output names no storage engine and is not for comparisons or published figures.

Uses ONE session per worker thread (the driver's own recommended shape) and consumes every result
fully, so a lazily-streamed result cannot make Neo4j look faster by leaving work undone on the
server -- the same completeness the Grax runs are held to, where `Session::run` materialises.
"""
import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graxbench_spec as spec
import runner
from neo4j import GraphDatabase

R16_ANCHOR_STATEMENT = (
    "UNWIND $rows AS r CREATE "
    "(:Person {key: r.key, name: r.name, age: r.age, country: r.country})"
)
R16_STATEMENT = (
    "UNWIND $rows AS r MATCH (a:Person {key: r.s}) MATCH (b:Person {key: r.d}) "
    "CREATE (a)-[:KNOWS {weight: r.w}]->(b)"
)
R16_STATEMENT_ID = "r16.relationship_create.v1"


def _write_atomic(path, text):
    temporary = f"{path}.{os.getpid()}.tmp"
    try:
        with open(temporary, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        try:
            os.remove(temporary)
        except FileNotFoundError:
            pass


def run_r16(argv):
    args = {"ops": spec.R16_ROWS, "batch": spec.R16_ROWS, "out": None,
            "uri": "bolt://127.0.0.1:7687", "user": "neo4j", "password": "graxbench123",
            "provenance": None, "r16_setup_only": False, "r16_measure_only": False}
    it = iter(argv)
    for token in it:
        if token == "--r16-write":
            continue
        if token in ("--r16-setup-only", "--r16-measure-only"):
            args[token.lstrip("-").replace("-", "_")] = True
            continue
        key = token.lstrip("-").replace("-", "_")
        if key not in args:
            raise ValueError(f"unknown R16 argument {token}")
        value = next(it)
        args[key] = int(value) if key in ("ops", "batch") else value

    if args["out"]:
        try:
            os.remove(args["out"])
        except FileNotFoundError:
            pass
    if args["ops"] != spec.R16_ROWS or args["batch"] != spec.R16_ROWS:
        raise ValueError("R16 requires --ops 1000 --batch 1000")
    if args["r16_setup_only"] and args["r16_measure_only"]:
        raise ValueError("R16 modes conflict")

    driver = None
    session = None
    try:
        driver = GraphDatabase.driver(
            args["uri"], auth=(args["user"], args["password"]),
            max_connection_pool_size=64, connection_acquisition_timeout=120,
        )
        driver.verify_connectivity()
        server = driver.get_server_info().agent
        session = driver.session(database="neo4j")
        if not args["r16_measure_only"]:
            session.run(R16_ANCHOR_STATEMENT, rows=spec.r16_anchors()).consume()
        if args["r16_setup_only"]:
            return
        rows = spec.r16_relationship_rows()
        started = time.perf_counter()
        session.run(R16_STATEMENT, rows=rows).consume()
        elapsed = time.perf_counter() - started
    finally:
        try:
            if session is not None:
                session.close()
        finally:
            if driver is not None:
                driver.close()

    measurement = spec.percentiles([elapsed * 1000])
    measurement.update({
        "wall_secs": elapsed,
        "ops_per_sec": 1 / elapsed,
        "rows_total": spec.R16_ROWS,
        "producer": {
            "schema_version": 1,
            "statement_id": R16_STATEMENT_ID,
            "seed": f"0x{spec.R16_SEED:016X}",
            "source_start": spec.R16_SOURCE_START,
            "destination_start": spec.R16_DESTINATION_START,
            "anchors": 2 * spec.R16_ROWS,
            "rows_per_statement": spec.R16_ROWS,
            "statements": 1,
        },
    })
    if args["provenance"]:
        with open(args["provenance"], "rb") as stream:
            raw = stream.read(256 * 1024 + 1)
        if not raw or len(raw) > 256 * 1024:
            raise ValueError("R16 Bolt provenance is empty or oversized")
        provenance = json.loads(raw)
        if (not isinstance(provenance, dict) or provenance.get("run_id") is None
                or provenance.get("engine") != "neo4j" or provenance.get("transport") != "bolt"):
            raise ValueError("R16 Bolt provenance is malformed")
        measurement["provenance"] = {"common_run_id": provenance["run_id"],
                                     "neo4j": provenance, "sample_ops": 1}
    report = {
        "engine": "neo4j",
        "transport": "bolt",
        "phase": "write",
        "batch": args["batch"],
        "meta": {"server": server},
        "legs": {"relationship_create": measurement},
    }
    text = json.dumps(report, indent=2)
    if args["out"]:
        _write_atomic(args["out"], text)
    print(text)


def make_execute(extra):
    uri = extra.get("uri", "bolt://127.0.0.1:7687")
    user = extra.get("user", "neo4j")
    password = extra.get("password", "graxbench123")
    driver = GraphDatabase.driver(uri, auth=(user, password),
                                 max_connection_pool_size=64,
                                 connection_acquisition_timeout=120)
    driver.verify_connectivity()
    local = threading.local()

    def execute(stmt, params):
        if not hasattr(local, "session"):
            local.session = driver.session(database="neo4j")
        # `len(list(result))` forces full consumption of every record.
        return len(list(local.session.run(stmt, **params)))

    def close():
        driver.close()

    return execute, close


if __name__ == "__main__":
    if "--r16-write" in sys.argv[1:]:
        run_r16(sys.argv[1:])
    else:
        runner.main("neo4j", "bolt", make_execute, sys.argv[1:])
