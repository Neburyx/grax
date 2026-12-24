"""Single-writer batch-size (rows-per-UNWIND-transaction) sweep over Neo4j via Bolt -- the
Neo4j-side counterpart of `imdb-incremental-unwind.rs`'s `--arms` sweep, same statement, same
methodology, one connection throughout (this measures batch size, not concurrency -- see
`write_concurrency_neo4j.py` for the concurrency sweep).

The output names no storage engine and is not for comparisons or published figures.

Statement, byte-identical to the Grax side:
    UNWIND $rows AS r MATCH (a:Person {nconst: r.a}) MATCH (b:Person {nconst: r.b})
    CREATE (a)-[:KNOWS]->(b)
"""
import json
import random
import sys
import time

from neo4j import GraphDatabase

SEED = 0x1CA5_EED0_0000_0001
STMT = ("UNWIND $rows AS r "
        "MATCH (a:Person {nconst: r.a}) MATCH (b:Person {nconst: r.b}) "
        "CREATE (a)-[:KNOWS]->(b)")


def log(msg):
    print(msg, file=sys.stderr, flush=True)


def first_column(path):
    with open(path, newline="") as f:
        lines = f.read().splitlines()
    return [line.split("\t", 1)[0] for line in lines[1:]]


def run_arm(sess, endpoints, rows_per_txn):
    samples = []
    written = 0
    t0 = time.perf_counter()
    i = 0
    while i < len(endpoints):
        chunk = endpoints[i:i + rows_per_txn]
        rows = [{"a": a, "b": b} for a, b in chunk]
        t = time.perf_counter()
        sess.run(STMT, rows=rows).consume()
        samples.append(time.perf_counter() - t)
        written += len(chunk)
        i += rows_per_txn
    wall = time.perf_counter() - t0
    samples.sort()
    n = len(samples)
    p50 = samples[n // 2] * 1000.0
    p99 = samples[min(n - 1, round(n * 0.99))] * 1000.0
    return wall, written, len(samples), p50, p99


def main(argv):
    args = {
        "persons": None, "arms": "1,10,100,1000,10000", "edges-per-arm": "20000", "out": None,
        "uri": "bolt://127.0.0.1:7687", "password": "graxbench123",
    }
    it = iter(argv)
    for k in it:
        key = k.lstrip("-")
        if key not in args:
            raise SystemExit(f"unknown arg {k}")
        args[key] = next(it)
    if not args["persons"]:
        raise SystemExit("--persons is required")

    persons = first_column(args["persons"])
    log(f"person pool: {len(persons):,}")
    rng = random.Random(SEED)
    edges_per_arm = int(args["edges-per-arm"])
    arms = [int(x) for x in args["arms"].split(",")]

    driver = GraphDatabase.driver(args["uri"], auth=("neo4j", args["password"]))
    driver.verify_connectivity()

    results = {}
    with driver.session(database="neo4j") as sess:
        # Warm-up, NOT timed: the first query in a fresh session pays JVM JIT/query-plan-cache
        # warm-up that has nothing to do with batch size, and previously contaminated the arm=1
        # measurement with a cold-start penalty large enough to be mistaken for a real effect
        # (a page-cache-size test wrongly showed ~-27% before this was found and fixed).
        warm = [
            (persons[rng.randrange(len(persons))], persons[rng.randrange(len(persons))])
            for _ in range(200)
        ]
        for i in range(0, len(warm), 10):
            rows = [{"a": a, "b": b} for a, b in warm[i:i + 10]]
            sess.run(STMT, rows=rows).consume()

        for rows_per_txn in arms:
            endpoints = [
                (persons[rng.randrange(len(persons))], persons[rng.randrange(len(persons))])
                for _ in range(edges_per_arm)
            ]
            wall, written, commits, p50, p99 = run_arm(sess, endpoints, rows_per_txn)
            rate = written / wall
            log(f"arm={rows_per_txn:<6} {rate:>8.0f} edges/s  commit p50 {p50:>8.3f} ms / "
                f"p99 {p99:>8.3f} ms  ({commits} commits)")
            results[str(rows_per_txn)] = {
                "rows_per_txn": rows_per_txn, "edges_written": written, "wall_secs": wall,
                "edges_per_sec": rate, "commits": commits,
                "commit_p50_ms": p50, "commit_p99_ms": p99,
            }

    driver.close()

    report = {
        "dataset": "imdb-rich", "engine": "neo4j", "transport": "bolt",
        "measurement": "single-writer batch-size sweep", "statement": STMT,
        "edges_per_arm": edges_per_arm, "arms": arms,
        "results": results,
    }
    text = json.dumps(report, indent=2)
    print(text)
    if args["out"]:
        with open(args["out"], "w") as f:
            f.write(text)


if __name__ == "__main__":
    main(sys.argv[1:])
