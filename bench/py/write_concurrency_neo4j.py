"""Concurrent-writer measurement over Neo4j via Bolt -- the counterpart of
`write_concurrency_http.py`, same statement, same dataset shape, so the two engines' numbers are
comparable rather than merely similar-looking.

The output names no storage engine and is not for comparisons or published figures.

**One methodology difference from the Grax side, deliberate:** `write_concurrency_http.py` copies
the whole database file fresh before each concurrency level, because Grax's copy-on-write B-tree
write cost is sensitive to the tree's accumulated size/shape -- an earlier level's writes could
otherwise bias a later level's result. Neo4j's
storage (mutable in-place records + index-free adjacency) has no equivalent per-commit
size-sensitivity, and a per-level container reload here would cost ~9 minutes each (the rich load's
own measured time) for a change of at most 100,000 edges against 12M+ already loaded -- under 1%
growth, run once continuously across all levels rather than reset per level.

One Bolt session per worker thread (the driver is thread-safe but sessions are not, matching this
repo's other Neo4j benchmarks).

Statement (Person-Person, byte-identical to `imdb-incremental-unwind.rs` /
`write_concurrency_http.py`'s Grax statement, module the Cypher dialect's identical syntax here):
    UNWIND $rows AS r MATCH (a:Person {nconst: r.a}) MATCH (b:Person {nconst: r.b})
    CREATE (a)-[:KNOWS]->(b)
"""
import json
import random
import sys
import threading
import time

from neo4j import GraphDatabase

SEED = 0xC0FF_EE00_1234_5678
STMT = ("UNWIND $rows AS r "
        "MATCH (a:Person {nconst: r.a}) MATCH (b:Person {nconst: r.b}) "
        "CREATE (a)-[:KNOWS]->(b)")


def log(msg):
    print(msg, file=sys.stderr, flush=True)


def first_column(path):
    with open(path, newline="") as f:
        lines = f.read().splitlines()
    return [line.split("\t", 1)[0] for line in lines[1:]]


def run_one_level(driver, endpoints, threads, rows_per_request):
    per_thread = [endpoints[i::threads] for i in range(threads)]
    errors = []
    written = [0] * threads

    def worker(idx, my_endpoints):
        with driver.session(database="neo4j") as sess:
            try:
                i = 0
                while i < len(my_endpoints):
                    chunk = my_endpoints[i:i + rows_per_request]
                    rows = [{"a": a, "b": b} for a, b in chunk]
                    sess.run(STMT, rows=rows).consume()
                    written[idx] += len(chunk)
                    i += rows_per_request
            except Exception as e:  # noqa: BLE001 -- surfaced to the main thread below
                errors.append(e)

    pool = [threading.Thread(target=worker, args=(i, e)) for i, e in enumerate(per_thread)]
    t0 = time.perf_counter()
    for t in pool:
        t.start()
    for t in pool:
        t.join()
    wall = time.perf_counter() - t0
    if errors:
        raise errors[0]
    return wall, sum(written)


def main(argv):
    args = {
        "persons": None, "levels": "1,2,4,8,16", "edges-per-level": "20000",
        "rows-per-request": "1", "out": None,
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
    edges_per_level = int(args["edges-per-level"])
    endpoints_master = [
        (persons[rng.randrange(len(persons))], persons[rng.randrange(len(persons))])
        for _ in range(edges_per_level)
    ]

    levels = [int(x) for x in args["levels"].split(",")]
    rows_per_request = int(args["rows-per-request"])

    driver = GraphDatabase.driver(
        args["uri"], auth=("neo4j", args["password"]),
        max_connection_pool_size=max(64, max(levels) * 2),
    )
    driver.verify_connectivity()

    results = {}
    for threads in levels:
        wall, written = run_one_level(driver, endpoints_master, threads, rows_per_request)
        rate = written / wall
        log(f"threads={threads:<3} {rate:>8.0f} edges/s  wall {wall:>7.2f}s  "
            f"({rows_per_request} rows/request)")
        results[str(threads)] = {
            "threads": threads, "edges_written": written, "wall_secs": wall,
            "edges_per_sec": rate, "rows_per_request": rows_per_request,
        }

    driver.close()

    baseline = results.get("1", {}).get("edges_per_sec")
    report = {
        "dataset": "imdb-rich", "engine": "neo4j", "transport": "bolt",
        "measurement": "concurrent writers", "statement": STMT,
        "edges_per_level": edges_per_level, "levels": levels,
        "results": results,
        "speedup_over_1_writer": (
            {k: v["edges_per_sec"] / baseline for k, v in results.items()} if baseline else None
        ),
    }
    text = json.dumps(report, indent=2)
    print(text)
    if args["out"]:
        with open(args["out"], "w") as f:
            f.write(text)


if __name__ == "__main__":
    main(sys.argv[1:])
