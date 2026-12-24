"""Read-workload timing over a Neo4j database holding the real IMDB-derived dataset, over Bolt.
The Neo4j-side counterpart of `bench/graxbench/src/bin/imdb-read.rs`, same workload shapes so the
two engines' read costs on identical data are comparable -- not a parity check (each engine samples
its own probe keys independently), a load-profile comparison.

The output names no storage engine and is not for comparisons or published figures.
"""
import csv
import json
import random
import sys
import threading
import time

from neo4j import GraphDatabase

SEED = 0xA17B_1234_5678_9ABC

# Same non-indexed low-cardinality domain as the Grax-side `unindexed_scan` workload.
TITLE_TYPES = ["movie", "tvSeries", "tvMovie", "tvMiniSeries", "video"]

SCAN_WORKLOADS = {"unindexed_scan", "count_titles", "count_persons", "count_edges"}


def first_column(path):
    with open(path, newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        next(r)  # header
        return [row[0] for row in r]


def sample_keys(pool, rng, count):
    return [pool[rng.randrange(len(pool))] for _ in range(count)]


def statement(workload, title, person, i):
    if workload == "point_lookup_title":
        return "MATCH (t:Title {tconst: $title}) RETURN t.primaryTitle AS name, t.startYear AS year", {"title": title}
    if workload == "point_lookup_person":
        return "MATCH (p:Person {nconst: $person}) RETURN p.primaryName AS name", {"person": person}
    if workload == "cast_of_title":
        return "MATCH (t:Title {tconst: $title})<-[:ACTED_IN]-(p:Person) RETURN p.nconst AS id", {"title": title}
    if workload == "filmography_of_person":
        return "MATCH (p:Person {nconst: $person})-[:ACTED_IN]->(t:Title) RETURN t.tconst AS id", {"person": person}
    if workload == "co_stars":
        return (
            "MATCH (p:Person {nconst: $person})-[:ACTED_IN]->(:Title)<-[:ACTED_IN]-(co:Person) "
            "RETURN count(*) AS n",
            {"person": person},
        )
    if workload == "three_hop":
        return (
            "MATCH (p:Person {nconst: $person})-[:ACTED_IN]->(:Title)<-[:ACTED_IN]-"
            "(:Person)-[:ACTED_IN]->(t:Title) RETURN count(*) AS n",
            {"person": person},
        )
    if workload == "degree":
        return "MATCH (p:Person {nconst: $person})-[]-(x) RETURN count(*) AS n", {"person": person}
    if workload == "unindexed_scan":
        tt = TITLE_TYPES[i % len(TITLE_TYPES)]
        return "MATCH (t:Title) WHERE t.titleType = $tt RETURN count(*) AS n", {"tt": tt}
    if workload == "count_titles":
        return "MATCH (t:Title) RETURN count(*) AS n", {}
    if workload == "count_persons":
        return "MATCH (p:Person) RETURN count(*) AS n", {}
    if workload == "count_edges":
        return "MATCH ()-[]->() RETURN count(*) AS n", {}
    raise SystemExit(f"no statement for workload {workload!r}")


def stats_from_samples(samples, wall_secs, rows_total):
    assert samples, "no samples"
    samples = sorted(samples)
    n = len(samples)

    def nth(q):
        return samples[round((n - 1) * q)] * 1000.0

    return {
        "ops": n,
        "wall_secs": wall_secs,
        "ops_per_sec": n / wall_secs,
        "mean_ms": sum(samples) / n * 1000.0,
        "p50_ms": nth(0.50),
        "p90_ms": nth(0.90),
        "p99_ms": nth(0.99),
        "max_ms": max(samples) * 1000.0,
        "rows_total": rows_total,
    }


def run_workload(driver, titles, persons, workload, ops, threads):
    """One session per worker thread -- the neo4j driver is thread-safe but sessions are not, so
    this mirrors `read_imdb_http.py`'s connection-per-worker shape. Workers pull from one shared
    cursor, so the engine sees the same total probe set regardless of concurrency and the only
    thing that varies is how many are in flight."""
    rng_t = random.Random(SEED ^ 0x1)
    rng_p = random.Random(SEED ^ 0x2)
    title_keys = sample_keys(titles, rng_t, ops)
    person_keys = sample_keys(persons, rng_p, ops)

    with driver.session(database="neo4j") as warm:
        for i in range(min(3, ops)):
            q, params = statement(workload, title_keys[i], person_keys[i], i)
            list(warm.run(q, **params))

    cursor = [0]
    lock = threading.Lock()
    results = []
    results_lock = threading.Lock()

    def worker():
        samples = []
        rows = 0
        with driver.session(database="neo4j") as sess:
            while True:
                with lock:
                    i = cursor[0]
                    cursor[0] += 1
                if i >= ops:
                    break
                q, params = statement(workload, title_keys[i], person_keys[i], i)
                t = time.perf_counter()
                n = len(list(sess.run(q, **params)))
                samples.append(time.perf_counter() - t)
                rows += n
        with results_lock:
            results.append((samples, rows))

    t0 = time.perf_counter()
    pool = [threading.Thread(target=worker) for _ in range(threads)]
    for t in pool:
        t.start()
    for t in pool:
        t.join()
    wall = time.perf_counter() - t0

    samples = [s for ss, _ in results for s in ss]
    rows_total = sum(r for _, r in results)
    return stats_from_samples(samples, wall, rows_total)


def main(argv):
    args = {
        "titles": None, "persons": None, "ops": 2000, "workloads": None, "out": None,
        "threads": 1,
        "uri": "bolt://127.0.0.1:7687", "password": "graxbench123",
    }
    it = iter(argv)
    for k in it:
        v = next(it)
        key = k.lstrip("-").replace("-", "_")
        if key not in args:
            raise SystemExit(f"unknown arg {k}")
        args[key] = int(v) if key in ("ops", "threads") else v
    for required in ("titles", "persons"):
        if not args[required]:
            raise SystemExit(f"--{required} is required")

    workloads = (args["workloads"] or "point_lookup_title,point_lookup_person,cast_of_title,"
                 "filmography_of_person,co_stars,three_hop,degree,unindexed_scan,count_titles,"
                 "count_persons,count_edges").split(",")

    titles = first_column(args["titles"])
    persons = first_column(args["persons"])
    print(f"probe pools: {len(titles)} titles, {len(persons)} persons", file=sys.stderr)

    # A pool at least as large as the worker count, or workers serialize on connection checkout.
    driver = GraphDatabase.driver(
        args["uri"],
        auth=("neo4j", args["password"]),
        max_connection_pool_size=max(64, args["threads"] * 2),
    )
    driver.verify_connectivity()

    results = {}
    for w in workloads:
        n_ops = min(args["ops"], 20) if w in SCAN_WORKLOADS else args["ops"]
        stats = run_workload(driver, titles, persons, w, n_ops, args["threads"])
        print(
            f"{w:<24} t={args['threads']} ops={stats['ops']} {stats['p50_ms']:.3f} ms p50 / "
            f"{stats['p99_ms']:.3f} p99 / {stats['ops_per_sec']:.0f} ops/s",
            file=sys.stderr,
        )
        results[w] = stats

    driver.close()

    report = {
        "dataset": "imdb", "engine": "neo4j", "transport": "bolt",
        "threads": args["threads"],
        "probe_pool": {"titles": len(titles), "persons": len(persons)},
        "workloads": results,
    }
    text = json.dumps(report, indent=2)
    print(text)
    if args["out"]:
        open(args["out"], "w").write(text)


if __name__ == "__main__":
    main(sys.argv[1:])
