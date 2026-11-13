"""One-shot cold-read latency probe: A5-#3 (plan/write-read-perf-findings.md) sort-by-dst
locality experiment. Unlike bench/py/runner.py's workload registry (which only has OUTGOING
`-[:KNOWS]->` queries -- OUT_ADJ, src-keyed, already locality-friendly regardless of load order per
the finding's own reasoning), this probes BOTH directions so the IN_ADJ (dst-keyed) hypothesis
that sort-by-dst is actually supposed to affect can be measured directly, with an outgoing-query
control expected to show ~no difference.

Deterministic key selection (seeded) so the SAME logical keys are probed against every dataset
under comparison -- the physical storage layout differs, the query set does not.
"""
import http.client
import json
import random
import sys
import time

sys.path.insert(0, "/bench/py")
import grax_http_v2  # noqa: E402


def probe(host, port, direction, keys, deadline_ms=None):
    conn = http.client.HTTPConnection(host, port, timeout=30)
    samples_ms = []
    for k in keys:
        stmt = (
            f"MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person) RETURN b.key AS key"
            if direction == "out"
            else f"MATCH (a:Person {{key: {k}}})<-[:KNOWS]-(b:Person) RETURN b.key AS key"
        )
        t0 = time.perf_counter()
        grax_http_v2.read(conn, stmt, requested_deadline_ms=deadline_ms)
        samples_ms.append((time.perf_counter() - t0) * 1000.0)
    samples_ms.sort()
    n = len(samples_ms)

    def pct(p):
        idx = min(n - 1, int(p * n))
        return samples_ms[idx]

    return {
        "direction": direction,
        "n": n,
        "mean_ms": sum(samples_ms) / n,
        "p50_ms": pct(0.50),
        "p90_ms": pct(0.90),
        "p99_ms": pct(0.99),
        "min_ms": samples_ms[0],
        "max_ms": samples_ms[-1],
        "samples_ms": samples_ms,
    }


def main():
    args = {}
    it = iter(sys.argv[1:])
    for k in it:
        args[k.lstrip("-")] = next(it)
    host = args.get("host", "127.0.0.1")
    port = int(args.get("port", "7999"))
    nodes = int(args["nodes"])
    n_keys = int(args.get("keys", "40"))
    seed = int(args.get("seed", "1"))
    out_path = args["out"]

    rng = random.Random(seed)
    keys = [rng.randrange(nodes) for _ in range(n_keys)]

    result = {
        "seed": seed,
        "n_keys": n_keys,
        "keys": keys,
        "out": probe(host, port, "out", keys),
        "in": probe(host, port, "in", keys),
    }
    text = json.dumps(result, indent=2)
    print(text)
    with open(out_path, "w") as f:
        f.write(text)


if __name__ == "__main__":
    main()
