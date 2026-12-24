"""Load the **rich** IMDB dataset (`bench/py/imdb_prepare_rich.py`'s TSV output: 7 labels, 16
relationship types) into Neo4j over Bolt, entirely through `UNWIND` writes -- the Neo4j-side
counterpart of `bench/graxbench/src/bin/imdb-load-rich-unwind.rs`, so the two engines' UNWIND write
costs on the SAME real, structurally identical data (including the dimension-node supernodes) are
comparable. Schema matches the Grax side exactly -- see that file's own doc comment for the full
picture; this script mirrors its phases 1:1 (titles, persons, dims, indexes, credit edges, dim
edges).

The output names no storage engine and is not for comparisons or published figures.
"""
import csv
import json
import os
import sys
import time

from neo4j import GraphDatabase

CREDIT_RELTYPES = [
    "ACTED_IN", "DIRECTED", "WROTE", "PRODUCED", "COMPOSED", "SHOT", "EDITED", "DESIGNED",
]
DIM_KINDS = ["TitleType", "Genre", "Year", "Profession", "Character"]

TITLE_CREATE = (
    "UNWIND $rows AS r CREATE (:Title {tconst: r.tconst, primaryTitle: r.primaryTitle, "
    "titleType: r.titleType, startYear: r.startYear, runtimeMinutes: r.runtimeMinutes, "
    "genres: r.genres, numVotes: r.numVotes, averageRating: r.averageRating})"
)
PERSON_CREATE = (
    "UNWIND $rows AS r CREATE (:Person {nconst: r.nconst, primaryName: r.primaryName, "
    "birthYear: r.birthYear, primaryProfession: r.primaryProfession})"
)


def dim_create_statement(kind):
    return f"UNWIND $rows AS r CREATE (:{kind} {{name: r.name}})"


def key_prop(kind):
    return {"Title": "tconst", "Person": "nconst"}.get(kind, "name")


def credit_edge_statement(reltype):
    return (
        "UNWIND $rows AS r "
        "MATCH (p:Person {nconst: r.n}) "
        "MATCH (t:Title {tconst: r.t}) "
        f"CREATE (p)-[:{reltype} {{category: r.category, ordering: r.ordering, "
        "characters: r.characters}]->(t)"
    )


def dim_edge_statement(src_kind, dst_kind, reltype):
    return (
        "UNWIND $rows AS r "
        f"MATCH (a:{src_kind} {{{key_prop(src_kind)}: r.s}}) "
        f"MATCH (b:{dst_kind} {{{key_prop(dst_kind)}: r.d}}) "
        f"CREATE (a)-[:{reltype}]->(b)"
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
        "titles": None, "persons": None, "dims": None, "edges": None, "edges_extra": None,
        "batch": 10000, "out": None,
        "uri": "bolt://127.0.0.1:7687", "password": "graxbench123",
    }
    it = iter(argv)
    for k in it:
        v = next(it)
        key = k.lstrip("-").replace("-", "_")
        if key not in args:
            raise SystemExit(f"unknown arg {k}")
        args[key] = int(v) if key == "batch" else v
    for required in ("titles", "persons", "dims", "edges", "edges_extra"):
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
    if buf:
        sess.run(PERSON_CREATE, rows=buf).consume()
        n_persons += len(buf)
    person_secs = time.perf_counter() - t0
    print(f"persons done: {n_persons} in {person_secs:.1f}s", file=sys.stderr)

    # ---------------- dimension nodes, bucketed by kind ----------------
    t0 = time.perf_counter()
    n_dims = 0
    dim_buckets = {k: [] for k in DIM_KINDS}
    for r in tsv_rows(args["dims"]):
        kind, name = r[0], r[2]
        dim_buckets[kind].append({"name": name})
        if len(dim_buckets[kind]) == batch:
            sess.run(dim_create_statement(kind), rows=dim_buckets[kind]).consume()
            n_dims += len(dim_buckets[kind])
            dim_buckets[kind] = []
    for kind, rows in dim_buckets.items():
        if rows:
            sess.run(dim_create_statement(kind), rows=rows).consume()
            n_dims += len(rows)
    dim_secs = time.perf_counter() - t0
    print(f"dims done: {n_dims} in {dim_secs:.1f}s", file=sys.stderr)

    # ---------------- indexes: every label an edge phase MATCHes on ----------------
    t0 = time.perf_counter()
    sess.run("CREATE INDEX title_tconst IF NOT EXISTS FOR (t:Title) ON (t.tconst)").consume()
    sess.run("CREATE INDEX person_nconst IF NOT EXISTS FOR (p:Person) ON (p.nconst)").consume()
    for kind in DIM_KINDS:
        sess.run(
            f"CREATE INDEX {kind.lower()}_name IF NOT EXISTS FOR (n:{kind}) ON (n.name)"
        ).consume()
    sess.run("CALL db.awaitIndexes(7200)").consume()
    index_secs = time.perf_counter() - t0
    print(f"indexes done ({2 + len(DIM_KINDS)} indexes) in {index_secs:.1f}s", file=sys.stderr)

    # ---------------- credit edges, bucketed by reltype ----------------
    t0 = time.perf_counter()
    buckets = {rt: [] for rt in CREDIT_RELTYPES}
    n_edges = 0
    for r in tsv_rows(args["edges"]):
        tconst, nconst, reltype, category, ordering, characters = r
        buckets[reltype].append({
            "t": tconst, "n": nconst, "category": category,
            "ordering": opt_int(ordering), "characters": characters,
        })
        if len(buckets[reltype]) == batch:
            sess.run(credit_edge_statement(reltype), rows=buckets[reltype]).consume()
            n_edges += len(buckets[reltype])
            buckets[reltype] = []
    for reltype, rows in buckets.items():
        if rows:
            sess.run(credit_edge_statement(reltype), rows=rows).consume()
            n_edges += len(rows)
    edge_secs = time.perf_counter() - t0
    print(f"credit edges done: {n_edges} in {edge_secs:.1f}s", file=sys.stderr)

    # ---------------- dimensional edges, bucketed by reltype ----------------
    t0 = time.perf_counter()
    xbuckets = {}  # reltype -> (src_kind, dst_kind, rows)
    n_extra = 0
    for r in tsv_rows(args["edges_extra"]):
        src_kind, src_key, dst_kind, dst_key, reltype = r
        entry = xbuckets.setdefault(reltype, (src_kind, dst_kind, []))
        assert (entry[0], entry[1]) == (src_kind, dst_kind), f"{reltype} has mixed endpoint kinds"
        entry[2].append({"s": src_key, "d": dst_key})
        if len(entry[2]) == batch:
            sess.run(dim_edge_statement(src_kind, dst_kind, reltype), rows=entry[2]).consume()
            n_extra += len(entry[2])
            xbuckets[reltype] = (src_kind, dst_kind, [])
    for reltype, (src_kind, dst_kind, rows) in xbuckets.items():
        if rows:
            sess.run(dim_edge_statement(src_kind, dst_kind, reltype), rows=rows).consume()
            n_extra += len(rows)
    extra_secs = time.perf_counter() - t0
    print(f"dim edges done: {n_extra} in {extra_secs:.1f}s", file=sys.stderr)

    n_title_nodes = list(sess.run("MATCH (t:Title) RETURN count(*) AS n"))[0]["n"]
    n_person_nodes = list(sess.run("MATCH (p:Person) RETURN count(*) AS n"))[0]["n"]
    n_rel = list(sess.run("MATCH ()-[r]->() RETURN count(r) AS n"))[0]["n"]
    assert n_title_nodes == n_titles, f"verified {n_title_nodes} Title nodes, expected {n_titles}"
    assert n_person_nodes == n_persons, f"verified {n_person_nodes} Person nodes, expected {n_persons}"
    total_edges = n_edges + n_extra
    assert n_rel == total_edges, f"verified {n_rel} relationships, expected {total_edges}"
    sess.close()
    driver.close()

    here = os.path.dirname(os.path.abspath(__file__))
    repo_root = os.path.dirname(os.path.dirname(here))
    data = os.environ.get("NEO4J_DATA", os.path.join(repo_root, "data", "imdb-neo4j"))
    all_edge_secs = edge_secs + extra_secs
    report = {
        "dataset": "imdb-rich", "engine": "neo4j", "mode": "unwind",
        "titles": n_titles, "persons": n_persons, "dims": n_dims,
        "nodes_total": n_titles + n_persons + n_dims,
        "credit_edges": n_edges, "dim_edges": n_extra, "edges_total": total_edges,
        "batch": batch,
        "title_secs": title_secs, "title_rate_per_sec": n_titles / title_secs,
        "person_secs": person_secs, "person_rate_per_sec": n_persons / person_secs,
        "dim_secs": dim_secs,
        "index_secs": index_secs,
        "credit_edge_secs": edge_secs, "credit_edge_rate_per_sec": n_edges / edge_secs,
        "dim_edge_secs": extra_secs, "dim_edge_rate_per_sec": n_extra / extra_secs,
        "edge_secs": all_edge_secs, "edge_rate_per_sec": total_edges / all_edge_secs,
        "total_secs": title_secs + person_secs + dim_secs + index_secs + all_edge_secs,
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
