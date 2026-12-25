"""Cross-engine answer parity: prove both engines hold the same graph and answer alike.

The output names no storage engine and is not for comparisons or published figures.

A benchmark comparing two engines is meaningless if they are answering different questions or
holding different data, so this runs BEFORE the timed comparison and checks three things:

  1. **Generator parity** -- the Python spec in `graxbench_spec.py` reproduces the property values
     that the Rust generator actually stored, for a sample of keys, in BOTH engines. This is what
     proves the two loads came from one dataset definition.
  2. **Answer parity** -- for every workload, both engines return the same answer for the same probe
     key (sorted neighbour key lists, or the same aggregate count).
  3. **Global counts** -- both engines agree on total node and relationship counts.

Any mismatch is reported with the offending key rather than tolerated: a semantic difference between
the two query languages (for example a different pattern-uniqueness rule on multi-hop patterns) is a
finding to publish, not noise to average away.
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graxbench_spec as spec
import grax_http_v2
import run_bolt
import run_http

PARITY_DEADLINE_MS = 300_000


def cell(v):
    """Normalise one result cell: Grax tags non-native values as {"$grax": t, "v": ...}."""
    if isinstance(v, dict) and "$grax" in v:
        t, raw = v["$grax"], v.get("v")
        if t == "int":
            return int(raw)
        if t == "f64":
            return float(raw)
        return raw
    return v


def rows_http(execute_raw, stmt):
    doc = execute_raw(stmt)
    body = doc.get("body", {})
    if body.get("kind") == "error":
        raise RuntimeError(f"grax error {body} for {stmt[:160]}")
    return [[cell(c) for c in r] for r in body.get("rows", [])]


def main():
    nodes = int(sys.argv[1]) if len(sys.argv) > 1 else spec.NODES
    port = sys.argv[2] if len(sys.argv) > 2 else "7999"

    # Raw single-statement accessors for both engines (the timing harness is deliberately not used
    # here -- parity wants the VALUES, not the latency).
    import http.client
    hc = http.client.HTTPConnection("127.0.0.1", int(port), timeout=1200)

    def grax_raw(stmt):
        return grax_http_v2.read(
            hc, stmt, requested_deadline_ms=PARITY_DEADLINE_MS)

    def grax(stmt):
        return rows_http(grax_raw, stmt)

    from neo4j import GraphDatabase
    driver = GraphDatabase.driver("bolt://127.0.0.1:7687", auth=("neo4j", "graxbench123"))
    sess = driver.session(database="neo4j")

    def neo(stmt):
        return [list(r.values()) for r in sess.run(stmt)]

    failures = []
    checks = 0

    def check(name, a, b, ctx=""):
        nonlocal checks
        checks += 1
        if a != b:
            failures.append(f"{name} {ctx}: grax={a!r} neo4j={b!r}")

    # --- 1. generator parity -------------------------------------------------------------------
    for k in spec.query_keys(7, 25, nodes=nodes):
        want = [f"p{k}", spec.node_age(k), spec.node_country(k)]
        g = grax(f"MATCH (n:Person {{key: {k}}}) RETURN n.name AS name, n.age AS age, "
                 f"n.country AS country")
        n = neo(f"MATCH (n:Person {{key: {k}}}) RETURN n.name AS name, n.age AS age, "
                f"n.country AS country")
        check("generator/grax", g, [want], f"key={k}")
        check("generator/neo4j", n, [want], f"key={k}")

    # --- 2. global counts ----------------------------------------------------------------------
    gn = grax("MATCH (n:Person) RETURN count(*) AS n")[0][0]
    nn = neo("MATCH (n:Person) RETURN count(*) AS n")[0][0]
    check("node_count", gn, nn)
    ge = grax("MATCH (:Person)-[:KNOWS]->(:Person) RETURN count(*) AS n")[0][0]
    ne = neo("MATCH (:Person)-[:KNOWS]->(:Person) RETURN count(*) AS n")[0][0]
    check("edge_count", ge, ne)
    print(f"node_count grax={gn} neo4j={nn} | edge_count grax={ge} neo4j={ne}")

    # --- 3. per-workload answer parity ---------------------------------------------------------
    for k in spec.query_keys(9, 15, nodes=nodes):
        # one_hop: compare the multiset of neighbour keys.
        g = sorted(r[0] for r in grax(
            f"MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person) RETURN b.key AS key"))
        n = sorted(r[0] for r in neo(
            f"MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person) RETURN b.key AS key"))
        check("one_hop", g, n, f"key={k}")
        # the generator's own prediction of that same neighbour list
        want = sorted(spec.edge_dst(k, j, nodes=nodes) for j in range(spec.EDGES_PER_NODE))
        check("one_hop/generator", g, want, f"key={k}")

        for name, stmt in [
            ("two_hop", f"MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) "
                        "RETURN count(*) AS n"),
            ("var_len_1_3", f"MATCH (a:Person {{key: {k}}})-[:KNOWS*1..3]->(b:Person) "
                            "RETURN count(*) AS n"),
            ("degree", f"MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person) RETURN count(*) AS n"),
        ]:
            check(name, grax(stmt), neo(stmt), f"key={k}")

    # --- 4. scan workloads ---------------------------------------------------------------------
    for c in ["JP", "US"]:
        stmt = f"MATCH (n:Person) WHERE n.country = '{c}' RETURN count(*) AS n"
        check("country_count", grax(stmt), neo(stmt), c)
    stmt = "MATCH (n:Person) WHERE n.key >= 1000 AND n.key < 2000 RETURN count(*) AS n"
    check("range_scan", grax(stmt), neo(stmt))

    sess.close()
    driver.close()

    print(f"\n{checks} checks, {len(failures)} failures")
    for f in failures:
        print("  MISMATCH", f)
    out = {"checks": checks, "failures": failures}
    here = os.path.dirname(os.path.abspath(__file__))
    open(os.path.join(os.path.dirname(here), "results", "parity.json"), "w") \
        .write(json.dumps(out, indent=2))
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
