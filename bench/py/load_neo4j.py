"""Load the shared dataset into Neo4j over Bolt, in phases shaped to match the Grax loader.

The output names no storage engine and is not for comparisons or published figures.

Node phase (`--node-mode`):
  * `stmt`   -- one single-row `CREATE` per node, `--batch` statements per EXPLICIT transaction.
                The direct counterpart of Grax's `--node-mode stmt`.
  * `unwind` -- one `UNWIND $rows AS r CREATE (...)` per transaction carrying `--batch` nodes. The
                counterpart of Grax's `--node-mode batch` (`WriteTxn::ingest`): one client call, one
                transaction, `batch` elements.

Edge phase (`--edge-mode`):
  * `unwind-key` -- `UNWIND $rows AS r MATCH (a:Person {key:r.s}), (b:Person {key:r.d}) CREATE ...`.
                    The idiomatic form: endpoints resolved through the index by business key.
  * `unwind-id`  -- endpoints resolved by internal element id, which the client captured during the
                    node phase. This is the closer analogue of Grax's `ingest` path, which already
                    holds the `NodeId` and performs no lookup at all -- included so the comparison
                    is not silently charging Neo4j for a key resolution Grax never pays.
  * `stmt`       -- one `MATCH (a),(b) CREATE` statement per edge in an explicit transaction. No
                    matching Grax statement shape is measured; this row shows what the shape costs
                    on Neo4j.

The index is created between the node and edge phases, exactly as the Grax loader does it.
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import graxbench_spec as spec
from neo4j import GraphDatabase


def main(argv):
    args = {"nodes": spec.NODES, "epn": spec.EDGES_PER_NODE, "node_mode": "unwind",
            "edge_mode": "unwind-key", "batch": 10000, "out": None, "phases": "all",
            "uri": "bolt://127.0.0.1:7687", "password": "graxbench123"}
    it = iter(argv)
    for k in it:
        v = next(it)
        key = k.lstrip("-").replace("-", "_")
        if key not in args:
            raise SystemExit(f"unknown arg {k}")
        args[key] = int(v) if key in ("nodes", "epn", "batch") else v

    nodes, epn, batch = args["nodes"], args["epn"], args["batch"]
    driver = GraphDatabase.driver(args["uri"], auth=("neo4j", args["password"]))
    driver.verify_connectivity()
    sess = driver.session(database="neo4j")

    # A clean database, so a re-run measures a load rather than an append. The driver normally wipes
    # the data volume and restarts the container (deterministic and instant), in which case this is a
    # no-op guarded by GRAXBENCH_WIPE=0. When it IS needed, the delete is batched with
    # `IN TRANSACTIONS OF` -- a single `DETACH DELETE` over a million nodes would be one enormous
    # transaction and would exhaust the container's heap.
    if os.environ.get("GRAXBENCH_WIPE", "0") == "1":
        sess.run("CALL { MATCH (n) DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS").consume()
    for rec in list(sess.run("SHOW INDEXES YIELD name RETURN name")):
        sess.run(f"DROP INDEX {rec['name']} IF EXISTS").consume()
    remaining = list(sess.run("MATCH (n) RETURN count(*) AS n"))[0]["n"]
    assert remaining == 0, f"database is not empty ({remaining} nodes) - wipe it before loading"

    def node_rows(lo, hi):
        return [{"key": k, "name": f"p{k}", "age": spec.node_age(k),
                 "country": spec.node_country(k)} for k in range(lo, hi)]

    def edge_rows(lo, hi):
        return [{"s": k, "d": spec.edge_dst(k, j, nodes=nodes, epn=epn),
                 "w": spec.edge_weight(k, j)}
                for k in range(lo, hi) for j in range(epn)]

    # ---------------- node phase ----------------
    id_by_key = {}
    t0 = time.perf_counter()
    for lo in range(0, nodes, batch):
        hi = min(lo + batch, nodes)
        if args["node_mode"] == "stmt":
            with sess.begin_transaction() as tx:
                for r in node_rows(lo, hi):
                    tx.run(f"CREATE (:Person {{key: {r['key']}, name: '{r['name']}', "
                           f"age: {r['age']}, country: '{r['country']}'}})").consume()
                tx.commit()
        elif args["node_mode"] == "unwind":
            q = ("UNWIND $rows AS r CREATE (n:Person {key: r.key, name: r.name, age: r.age, "
                 "country: r.country})")
            if args["edge_mode"] == "unwind-id":
                # Capture internal ids for the id-based edge phase. Returning them is extra work, so
                # it is only done when the edge phase will actually use them.
                res = sess.run(q + " RETURN r.key AS k, elementId(n) AS eid", rows=node_rows(lo, hi))
                for rec in res:
                    id_by_key[rec["k"]] = rec["eid"]
            else:
                sess.run(q, rows=node_rows(lo, hi)).consume()
        else:
            raise SystemExit(f"unknown --node-mode {args['node_mode']}")
        if (hi // batch) % 20 == 0:
            print(f"nodes {hi}/{nodes} {hi/(time.perf_counter()-t0):.0f}/s", file=sys.stderr)
    node_secs = time.perf_counter() - t0

    if args["phases"] == "nodes":
        n_nodes = list(sess.run("MATCH (n:Person) RETURN count(*) AS n"))[0]["n"]
        assert n_nodes == nodes, f"loaded {n_nodes} nodes, expected {nodes}"
        report = {"engine": "neo4j", "phase": "load", "phases": "nodes",
                  "node_mode": args["node_mode"], "batch": batch,
                  "spec": {"nodes": nodes, "edges": 0, "edges_per_node": epn},
                  "node_secs": node_secs, "index_secs": None, "edge_secs": None,
                  "total_secs": node_secs, "node_rate_per_sec": nodes / node_secs,
                  "verified": {"nodes": n_nodes}}
        text = json.dumps(report, indent=2)
        print(text)
        if args["out"]:
            open(args["out"], "w").write(text)
        sess.close(); driver.close()
        return

    # ---------------- index phase ----------------
    t0 = time.perf_counter()
    sess.run("CREATE INDEX person_key IF NOT EXISTS FOR (p:Person) ON (p.key)").consume()
    sess.run("CALL db.awaitIndexes(7200)").consume()
    index_secs = time.perf_counter() - t0

    # ---------------- edge phase ----------------
    espan = max(batch // epn, 1)
    t0 = time.perf_counter()
    for lo in range(0, nodes, espan):
        hi = min(lo + espan, nodes)
        rows = edge_rows(lo, hi)
        if args["edge_mode"] == "unwind-key":
            sess.run("UNWIND $rows AS r "
                     "MATCH (a:Person {key: r.s}) MATCH (b:Person {key: r.d}) "
                     "CREATE (a)-[:KNOWS {weight: r.w}]->(b)", rows=rows).consume()
        elif args["edge_mode"] == "unwind-id":
            rows = [{"a": id_by_key[r["s"]], "b": id_by_key[r["d"]], "w": r["w"]} for r in rows]
            sess.run("UNWIND $rows AS r "
                     "MATCH (a) WHERE elementId(a) = r.a "
                     "MATCH (b) WHERE elementId(b) = r.b "
                     "CREATE (a)-[:KNOWS {weight: r.w}]->(b)", rows=rows).consume()
        elif args["edge_mode"] == "stmt":
            with sess.begin_transaction() as tx:
                for r in rows:
                    tx.run(f"MATCH (a:Person {{key: {r['s']}}}), (b:Person {{key: {r['d']}}}) "
                           f"CREATE (a)-[:KNOWS {{weight: {r['w']}}}]->(b)").consume()
                tx.commit()
        else:
            raise SystemExit(f"unknown --edge-mode {args['edge_mode']}")
        done = hi * epn
        if (hi // espan) % 20 == 0:
            print(f"edges {done}/{nodes*epn} {done/(time.perf_counter()-t0):.0f}/s", file=sys.stderr)
    edge_secs = time.perf_counter() - t0

    n_nodes = list(sess.run("MATCH (n:Person) RETURN count(*) AS n"))[0]["n"]
    n_edges = list(sess.run("MATCH (:Person)-[:KNOWS]->(:Person) RETURN count(*) AS n"))[0]["n"]
    assert n_nodes == nodes, f"loaded {n_nodes} nodes, expected {nodes}"
    assert n_edges == nodes * epn, f"loaded {n_edges} edges, expected {nodes*epn}"
    sess.close()
    driver.close()

    here = os.path.dirname(os.path.abspath(__file__))
    repo_root = os.path.dirname(os.path.dirname(here))
    data = os.environ.get("NEO4J_DATA", os.path.join(repo_root, "data", "neo4j"))
    def du(p):
        total = 0
        for root, _, files in os.walk(p):
            for f in files:
                try:
                    total += os.path.getsize(os.path.join(root, f))
                except OSError:
                    pass
        return total

    report = {
        "engine": "neo4j", "phase": "load",
        "node_mode": args["node_mode"], "edge_mode": args["edge_mode"], "phases": args["phases"],
        "spec": {"nodes": nodes, "edges": nodes * epn, "edges_per_node": epn},
        "batch": batch,
        "node_secs": node_secs, "index_secs": index_secs, "edge_secs": edge_secs,
        "total_secs": node_secs + index_secs + edge_secs,
        "node_rate_per_sec": nodes / node_secs,
        "edge_rate_per_sec": (nodes * epn) / edge_secs,
        "store_bytes": du(f"{data}/data/databases/neo4j"),
        "tx_log_bytes": du(f"{data}/data/transactions/neo4j"),
        "verified": {"nodes": n_nodes, "edges": n_edges},
    }
    text = json.dumps(report, indent=2)
    print(text)
    if args["out"]:
        open(args["out"], "w").write(text)


if __name__ == "__main__":
    main(sys.argv[1:])
