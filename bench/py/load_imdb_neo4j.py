"""Load the real IMDB-derived dataset (`bench/py/imdb_prepare.py`'s TSV output) into Neo4j over
Bolt, entirely through `UNWIND` writes -- the Neo4j-side counterpart of
`bench/graxbench/src/bin/imdb-load-unwind.rs`, so the two engines' UNWIND write costs on the SAME
real data are comparable. Schema matches the Grax side exactly:

    (:Title {tconst, primaryTitle, titleType, startYear, runtimeMinutes, genres, numVotes,
              averageRating})
    (:Person {nconst, primaryName, birthYear, primaryProfession})
    (:Person)-[:ACTED_IN|DIRECTED|WROTE|PRODUCED|COMPOSED|SHOT|EDITED|DESIGNED
              {category, ordering, characters}]->(:Title)

Relationship type is a pattern token in Cypher too (not a bindable value), so edges are bucketed by
reltype as the file streams past and each bucket's own `UNWIND ... CREATE (p)-[:<TYPE> {...}]->(t)`
statement flushes once it reaches `--batch` -- the same shape the Rust loader uses.

The output names no storage engine and is not for comparisons or published figures.
"""
import csv
import json
import os
import sys
import time

from neo4j import GraphDatabase

RELTYPES = [
    "ACTED_IN", "DIRECTED", "WROTE", "PRODUCED", "COMPOSED", "SHOT", "EDITED", "DESIGNED",
]

TITLE_CREATE = (
    "UNWIND $rows AS r CREATE (:Title {tconst: r.tconst, primaryTitle: r.primaryTitle, "
    "titleType: r.titleType, startYear: r.startYear, runtimeMinutes: r.runtimeMinutes, "
    "genres: r.genres, numVotes: r.numVotes, averageRating: r.averageRating})"
)
PERSON_CREATE = (
    "UNWIND $rows AS r CREATE (:Person {nconst: r.nconst, primaryName: r.primaryName, "
    "birthYear: r.birthYear, primaryProfession: r.primaryProfession})"
)


def edge_create_statement(reltype):
    return (
        "UNWIND $rows AS r "
        "MATCH (p:Person {nconst: r.n}) "
        "MATCH (t:Title {tconst: r.t}) "
        f"CREATE (p)-[:{reltype} {{category: r.category, ordering: r.ordering, "
        "characters: r.characters}]->(t)"
    )


def opt_int(s):
    return int(s) if s else None


def opt_float(s):
    return float(s) if s else None


def tsv_rows(path):
    with open(path, newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        next(r)  # header
        yield from r


def du(path):
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total


def main(argv):
    args = {
        "titles": None, "persons": None, "edges": None, "batch": 10000, "out": None,
        "uri": "bolt://127.0.0.1:7687", "password": "graxbench123",
    }
    it = iter(argv)
    for k in it:
        v = next(it)
        key = k.lstrip("-").replace("-", "_")
        if key not in args:
            raise SystemExit(f"unknown arg {k}")
        args[key] = int(v) if key == "batch" else v
    for required in ("titles", "persons", "edges"):
        if not args[required]:
            raise SystemExit(f"--{required} is required")

    batch = args["batch"]
    driver = GraphDatabase.driver(args["uri"], auth=("neo4j", args["password"]))
    driver.verify_connectivity()
    sess = driver.session(database="neo4j")

    if os.environ.get("GRAXBENCH_WIPE", "0") == "1":
        sess.run("CALL { MATCH (n) DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS").consume()
    for rec in list(sess.run("SHOW INDEXES YIELD name RETURN name")):
        sess.run(f"DROP INDEX {rec['name']} IF EXISTS").consume()
    remaining = list(sess.run("MATCH (n) RETURN count(*) AS n"))[0]["n"]
    assert remaining == 0, f"database is not empty ({remaining} nodes) - wipe it before loading"

    # ---------------- title nodes ----------------
    t0 = time.perf_counter()
    n_titles = 0
    buf = []
    for r in tsv_rows(args["titles"]):
        buf.append({
            "tconst": r[0], "primaryTitle": r[1], "titleType": r[2],
            "startYear": opt_int(r[3]), "runtimeMinutes": opt_int(r[4]),
            "genres": r[5], "numVotes": opt_int(r[6]), "averageRating": opt_float(r[7]),
        })
        if len(buf) == batch:
            sess.run(TITLE_CREATE, rows=buf).consume()
            n_titles += len(buf)
            buf = []
            if n_titles % (batch * 10) == 0:
                print(f"titles {n_titles} {n_titles/(time.perf_counter()-t0):.0f}/s", file=sys.stderr)
    if buf:
        sess.run(TITLE_CREATE, rows=buf).consume()
        n_titles += len(buf)
    title_secs = time.perf_counter() - t0
    print(f"titles done: {n_titles} in {title_secs:.1f}s", file=sys.stderr)

    # ---------------- person nodes ----------------
    t0 = time.perf_counter()
    n_persons = 0
    buf = []
    for r in tsv_rows(args["persons"]):
        buf.append({
            "nconst": r[0], "primaryName": r[1], "birthYear": opt_int(r[2]),
            "primaryProfession": r[3],
        })
        if len(buf) == batch:
            sess.run(PERSON_CREATE, rows=buf).consume()
            n_persons += len(buf)
            buf = []
            if n_persons % (batch * 10) == 0:
                print(f"persons {n_persons} {n_persons/(time.perf_counter()-t0):.0f}/s", file=sys.stderr)
    if buf:
        sess.run(PERSON_CREATE, rows=buf).consume()
        n_persons += len(buf)
    person_secs = time.perf_counter() - t0
    print(f"persons done: {n_persons} in {person_secs:.1f}s", file=sys.stderr)

    # ---------------- indexes (between node and edge phases, same shape as the Grax side) --------
    t0 = time.perf_counter()
    sess.run("CREATE INDEX title_tconst IF NOT EXISTS FOR (t:Title) ON (t.tconst)").consume()
    sess.run("CREATE INDEX person_nconst IF NOT EXISTS FOR (p:Person) ON (p.nconst)").consume()
    sess.run("CALL db.awaitIndexes(7200)").consume()
    index_secs = time.perf_counter() - t0
    print(f"indexes done in {index_secs:.1f}s", file=sys.stderr)

    # ---------------- edges, bucketed by reltype ----------------
    t0 = time.perf_counter()
    buckets = {rt: [] for rt in RELTYPES}
    n_edges = 0
    for r in tsv_rows(args["edges"]):
        tconst, nconst, reltype, category, ordering, characters = r
        buckets[reltype].append({
            "t": tconst, "n": nconst, "category": category,
            "ordering": opt_int(ordering), "characters": characters,
        })
        if len(buckets[reltype]) == batch:
            sess.run(edge_create_statement(reltype), rows=buckets[reltype]).consume()
            n_edges += len(buckets[reltype])
            buckets[reltype] = []
            if n_edges % (batch * 10) == 0:
                print(f"edges {n_edges} {n_edges/(time.perf_counter()-t0):.0f}/s", file=sys.stderr)
    for reltype, rows in buckets.items():
        if rows:
            sess.run(edge_create_statement(reltype), rows=rows).consume()
            n_edges += len(rows)
    edge_secs = time.perf_counter() - t0
    print(f"edges done: {n_edges} in {edge_secs:.1f}s", file=sys.stderr)

    n_title_nodes = list(sess.run("MATCH (t:Title) RETURN count(*) AS n"))[0]["n"]
    n_person_nodes = list(sess.run("MATCH (p:Person) RETURN count(*) AS n"))[0]["n"]
    n_rel = list(sess.run("MATCH ()-[r]->() RETURN count(r) AS n"))[0]["n"]
    assert n_title_nodes == n_titles, f"verified {n_title_nodes} Title nodes, expected {n_titles}"
    assert n_person_nodes == n_persons, f"verified {n_person_nodes} Person nodes, expected {n_persons}"
    assert n_rel == n_edges, f"verified {n_rel} relationships, expected {n_edges}"
    sess.close()
    driver.close()

    here = os.path.dirname(os.path.abspath(__file__))
    repo_root = os.path.dirname(os.path.dirname(here))
    data = os.environ.get("NEO4J_DATA", os.path.join(repo_root, "data", "imdb-neo4j"))
    report = {
        "dataset": "imdb", "engine": "neo4j", "mode": "unwind",
        "titles": n_titles, "persons": n_persons, "edges": n_edges,
        "batch": batch,
        "title_secs": title_secs, "title_rate_per_sec": n_titles / title_secs,
        "person_secs": person_secs, "person_rate_per_sec": n_persons / person_secs,
        "index_secs": index_secs,
        "edge_secs": edge_secs, "edge_rate_per_sec": n_edges / edge_secs,
        "total_secs": title_secs + person_secs + index_secs + edge_secs,
        "store_bytes": du(f"{data}/data/databases/neo4j"),
        "tx_log_bytes": du(f"{data}/data/transactions/neo4j"),
        "verified": {"titles": n_title_nodes, "persons": n_person_nodes, "edges": n_rel},
    }
    text = json.dumps(report, indent=2)
    print(text)
    if args["out"]:
        open(args["out"], "w").write(text)


if __name__ == "__main__":
    main(sys.argv[1:])
