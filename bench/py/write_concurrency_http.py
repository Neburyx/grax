"""Concurrent-writer measurement over Grax's HTTP transport (`grax-serve`'s `POST /query`).

The output names no storage engine and is not for comparisons or published figures.

Every incremental-write number published so far in this investigation
(`imdb-incremental[-unwind].rs`) came from ONE thread
issuing writes one at a time, in-process, with zero network latency between commits. Grax's write
path is architecturally single-writer regardless (`crates/grax-server/src/writer.rs`: one dedicated
`grax-writer` OS thread draining a bounded FIFO queue through the shared storage `WriteGate`), so
two physical commits never run at the same time no matter how many clients there are.

Serialized does not mean one-write-per-commit, though. The writer lane drains opportunistically:
`drain_coalescible_batch` pulls up to `max_write_batch_size` queued plain writes (shipped default
32, `crates/grax-server/src/config.rs`) into ONE shared physical commit, so a deeper queue means
fewer, larger commits rather than the same commits arriving sooner.

So concurrency has two distinct routes to a higher rate, and this measurement does not separate
them. (1) Idle-gap filling: an embedded single-threaded caller has no gap between one commit
finishing and the next starting, while a real HTTP client does -- request marshalling, the network
round trip, JSON parse -- and a single client's idle gap leaves the writer lane idle too, whereas
several connections keep its queue non-empty. (2) Commit coalescing: a non-empty queue is also what
lets the drain batch, amortizing one fsync over up to 32 writes. Both effects grow with N, so read
the result as their combined effect, not as evidence for either alone; separately, comparing level
1 against the embedded numbers shows how much overhead HTTP itself adds.

Each concurrency level uses a FRESH copy of the base database (copied before the server starts, so
its own write is not measured) and writes the same total edge count, split evenly across N
connections, matching `imdb-incremental.rs`'s per-arm methodology: same tree size and volume at
every N, so N is the only thing that varies.

Statement (Person-Person, matches `imdb-incremental-unwind.rs`'s shape):
    UNWIND $rows AS r MATCH (a:Person {nconst: r.a}) MATCH (b:Person {nconst: r.b})
    CREATE (a)-[:KNOWS]->(b)
"""
import http.client
import json
import os
import random
import subprocess
import sys
import threading
import time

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


def query_handle():
    import base64
    return base64.urlsafe_b64encode(os.urandom(16)).decode("ascii").rstrip("=")


def run_write(connection, statement, rows, max_retries=20):
    """A well-behaved client retries on `BUSY` (429) with backoff -- it is the writer lane's
    documented backpressure signal (a full bounded FIFO submission queue), not a fault, so a
    benchmark client that gives up on the first one would be measuring its own impatience rather
    than server throughput."""
    request = json.dumps({
        "query_handle": query_handle(),
        "requested_deadline": None,
        "statement": statement,
        "params": {"rows": rows},
        "mode": "write",
        "framing": "json",
        "format_version": 2,
    })
    body_bytes = request.encode("utf-8")
    for attempt in range(max_retries + 1):
        connection.request(
            "POST", "/query", body=body_bytes,
            headers={"Content-Type": "application/json", "Content-Length": str(len(body_bytes))},
        )
        response = connection.getresponse()
        raw = response.read()
        if response.status == 429:
            if attempt == max_retries:
                raise RuntimeError(f"HTTP 429 after {max_retries} retries: {raw[:400]!r}")
            time.sleep(min(0.5, 0.01 * (2 ** attempt)))
            continue
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}: {raw[:400]!r}")
        doc = json.loads(raw)
        body = doc["body"]
        if isinstance(body, dict) and body.get("kind") == "error":
            raise RuntimeError(f"grax error: {body}")
        if body.get("kind") != "write":
            raise RuntimeError(f"unexpected body kind: {body.get('kind')}")
        return doc
    raise AssertionError("unreachable")


def wait_for_server(host, port, timeout_s=30):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            conn = http.client.HTTPConnection(host, port, timeout=2)
            conn.request("GET", "/health")
            conn.getresponse().read()
            conn.close()
            return
        except (ConnectionRefusedError, OSError):
            time.sleep(0.2)
    raise RuntimeError("server did not come up in time")


def copy_closed_database(lifecycle_bin, source, destination):
    subprocess.run(
        [lifecycle_bin, "copy", "--source", source, "--destination", destination],
        check=True,
    )


def destroy_database(lifecycle_bin, target):
    subprocess.run([lifecycle_bin, "destroy", "--db", target], check=True)


def run_one_level(host, port, endpoints, threads, rows_per_request):
    """Split `endpoints` evenly across `threads` HTTP connections, each issuing one write per
    `rows_per_request`-sized chunk, and return (wall_secs, edges_written)."""
    per_thread = [endpoints[i::threads] for i in range(threads)]
    errors = []
    written = [0] * threads

    def worker(idx, my_endpoints):
        conn = http.client.HTTPConnection(host, port, timeout=60)
        try:
            i = 0
            while i < len(my_endpoints):
                chunk = my_endpoints[i:i + rows_per_request]
                rows = [{"a": a, "b": b} for a, b in chunk]
                run_write(conn, STMT, rows)
                written[idx] += len(chunk)
                i += rows_per_request
        except Exception as e:  # noqa: BLE001 -- surfaced to the main thread below
            errors.append(e)
        finally:
            conn.close()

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
        "base-db": None, "work-db": None, "persons": None, "grax-serve-bin": None,
        "lifecycle-bin": None,
        "port": "8010", "edges-per-level": "20000", "rows-per-request": "1",
        "levels": "1,2,4,8,16", "ceiling-mib": "11264", "cache-mib": "4096",
        "out": None,
    }
    it = iter(argv)
    for k in it:
        key = k.lstrip("-")
        if key not in args:
            raise SystemExit(f"unknown arg {k}")
        args[key] = next(it)
    for required in ("base-db", "work-db", "persons", "grax-serve-bin", "lifecycle-bin"):
        if not args[required]:
            raise SystemExit(f"--{required} is required")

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
    host, port = "127.0.0.1", int(args["port"])
    results = {}

    for threads in levels:
        copy_closed_database(args["lifecycle-bin"], args["base-db"], args["work-db"])
        proc = None
        try:
            proc = subprocess.Popen(
                [args["grax-serve-bin"], "--db", args["work-db"], "--port", str(port),
                 "--ceiling-mib", args["ceiling-mib"], "--cache-mib", args["cache-mib"],
                 "--read-concurrency", str(max(16, threads)),
                 "--max-inflight-reads", "256"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            wait_for_server(host, port)
            wall, written = run_one_level(host, port, endpoints_master, threads, rows_per_request)
            rate = written / wall
            log(f"threads={threads:<3} {rate:>8.0f} edges/s  wall {wall:>7.2f}s  "
                f"({rows_per_request} rows/request)")
            results[str(threads)] = {
                "threads": threads, "edges_written": written, "wall_secs": wall,
                "edges_per_sec": rate, "rows_per_request": rows_per_request,
            }
        finally:
            if proc is not None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            destroy_database(args["lifecycle-bin"], args["work-db"])

    baseline = results.get("1", {}).get("edges_per_sec")
    report = {
        "dataset": "imdb-rich", "transport": "http", "measurement": "concurrent writers",
        "statement": STMT, "edges_per_level": edges_per_level, "levels": levels,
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
