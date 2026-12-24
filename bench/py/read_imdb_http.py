"""Read-workload timing over the real IMDB-derived dataset via Grax's HTTP transport
(`grax-serve`'s `POST /query`), NOT the embedded in-process API `imdb-read.rs` uses. Same statement
set as `imdb-read.rs` (literal-interpolated, no `$params`) and `read_imdb_neo4j.py`, so this is a
transport-only comparison against the embedded run on identical data -- start `grax-serve` over the
same database first (`bench/run-imdb.sh`'s HTTP read leg does this via `grax_serve_start`, or launch
it directly, see `bench/run-imdb-http.sh`).

The output names no storage engine and is not for comparisons or published figures.
"""
import http.client
import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import grax_http_v2

TITLE_TYPES = ["movie", "tvSeries", "tvMovie", "tvMiniSeries", "video"]
SCAN_WORKLOADS = {"unindexed_scan", "count_titles", "count_persons", "count_edges"}
SEED = 0xB0B0_1234_5678_9ABC


def first_column(path):
    with open(path, newline="") as f:
        lines = f.read().splitlines()
    return [line.split("\t", 1)[0] for line in lines[1:]]


def lcg_indices(seed, n):
    """A small deterministic index stream -- no external RNG dependency, just enough spread to
    avoid hammering one key while staying reproducible run to run."""
    state = seed & 0xFFFFFFFFFFFFFFFF
    out = []
    for _ in range(n):
        state = (state * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
        out.append(state)
    return out


def sample_keys(pool, stream, count):
    return [pool[i % len(pool)] for i in lcg_indices(SEED ^ stream, count)]


def statement(workload, title, person, i):
    if workload == "point_lookup_title":
        return f"MATCH (t:Title {{tconst: '{title}'}}) RETURN t.primaryTitle AS name, t.startYear AS year"
    if workload == "point_lookup_person":
        return f"MATCH (p:Person {{nconst: '{person}'}}) RETURN p.primaryName AS name"
    if workload == "cast_of_title":
        return f"MATCH (t:Title {{tconst: '{title}'}})<-[:ACTED_IN]-(p:Person) RETURN p.nconst AS id"
    if workload == "filmography_of_person":
        return f"MATCH (p:Person {{nconst: '{person}'}})-[:ACTED_IN]->(t:Title) RETURN t.tconst AS id"
    if workload == "co_stars":
        return (f"MATCH (p:Person {{nconst: '{person}'}})-[:ACTED_IN]->(:Title)<-[:ACTED_IN]-(co:Person) "
                "RETURN count(*) AS n")
    if workload == "three_hop":
        return (f"MATCH (p:Person {{nconst: '{person}'}})-[:ACTED_IN]->(:Title)<-[:ACTED_IN]-"
                "(:Person)-[:ACTED_IN]->(t:Title) RETURN count(*) AS n")
    if workload == "degree":
        return f"MATCH (p:Person {{nconst: '{person}'}})-[]-(x) RETURN count(*) AS n"
    if workload == "unindexed_scan":
        tt = TITLE_TYPES[i % len(TITLE_TYPES)]
        return f"MATCH (t:Title) WHERE t.titleType = '{tt}' RETURN count(*) AS n"
    if workload == "count_titles":
        return "MATCH (t:Title) RETURN count(*) AS n"
    if workload == "count_persons":
        return "MATCH (p:Person) RETURN count(*) AS n"
    if workload == "count_edges":
        return "MATCH ()-[]->() RETURN count(*) AS n"
    raise SystemExit(f"no statement for workload {workload!r}")


def stats_from_samples(samples, wall_secs, rows_total):
    assert samples, "no samples"
    samples = sorted(samples)
    n = len(samples)

    def nth(q):
        return samples[round((n - 1) * q)] * 1000.0

    return {
        "ops": n, "wall_secs": wall_secs, "ops_per_sec": n / wall_secs,
        "mean_ms": sum(samples) / n * 1000.0,
        "p50_ms": nth(0.50), "p90_ms": nth(0.90), "p99_ms": nth(0.99),
        "max_ms": max(samples) * 1000.0, "rows_total": rows_total,
    }


def run_workload(host, port, titles, persons, workload, ops, threads):
    title_keys = sample_keys(titles, 1, ops)
    person_keys = sample_keys(persons, 2, ops)

    warm = http.client.HTTPConnection(host, port, timeout=600)
    for i in range(min(3, ops)):
        grax_http_v2.read(warm, statement(workload, title_keys[i], person_keys[i], i), {})

    cursor = [0]
    lock = threading.Lock()
    results = []
    results_lock = threading.Lock()

    def worker():
        conn = http.client.HTTPConnection(host, port, timeout=600)
        samples = []
        rows = 0
        while True:
            with lock:
                i = cursor[0]
                cursor[0] += 1
            if i >= ops:
                break
            stmt = statement(workload, title_keys[i], person_keys[i], i)
            t = time.perf_counter()
            n = len(grax_http_v2.read(conn, stmt, {})["body"]["rows"])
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

    all_samples = [s for samples, _ in results for s in samples]
    rows_total = sum(r for _, r in results)
    return stats_from_samples(all_samples, wall, rows_total)


def main(argv):
    args = {
        "host": "127.0.0.1", "port": 7999, "titles": None, "persons": None,
        "ops": 2000, "threads": 1, "workloads": None, "out": None,
    }
    it = iter(argv)
    for k in it:
        v = next(it)
        key = k.lstrip("-").replace("-", "_")
        if key not in args:
            raise SystemExit(f"unknown arg {k}")
        args[key] = int(v) if key in ("port", "ops", "threads") else v
    for required in ("titles", "persons"):
        if not args[required]:
            raise SystemExit(f"--{required} is required")

    workloads = (args["workloads"] or "point_lookup_title,point_lookup_person,cast_of_title,"
                 "filmography_of_person,co_stars,three_hop,degree,unindexed_scan,count_titles,"
                 "count_persons,count_edges").split(",")

    titles = first_column(args["titles"])
    persons = first_column(args["persons"])
    print(f"probe pools: {len(titles)} titles, {len(persons)} persons", file=sys.stderr)

    results = {}
    for w in workloads:
        n_ops = min(args["ops"], 20) if w in SCAN_WORKLOADS else args["ops"]
        stats = run_workload(args["host"], args["port"], titles, persons, w, n_ops, args["threads"])
        print(
            f"{w:<24} t={args['threads']} ops={stats['ops']} {stats['p50_ms']:.3f} ms p50 / "
            f"{stats['p99_ms']:.3f} p99 / {stats['ops_per_sec']:.0f} ops/s",
            file=sys.stderr,
        )
        results[w] = stats

    report = {
        "dataset": "imdb", "engine": "grax", "transport": "http", "threads": args["threads"],
        "probe_pool": {"titles": len(titles), "persons": len(persons)},
        "workloads": results,
    }
    text = json.dumps(report, indent=2)
    print(text)
    if args["out"]:
        open(args["out"], "w").write(text)


if __name__ == "__main__":
    main(sys.argv[1:])
