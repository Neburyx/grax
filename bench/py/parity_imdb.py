"""Cross-engine answer parity for the IMDB dataset: run the SAME statements against Grax (HTTP)
and Neo4j (Bolt) and require identical answers.

The output names no storage engine and is not for comparisons or published figures.

The synthetic harness (`bench/py/parity.py`) does this for `run-all.sh`; the IMDB path had no
equivalent, so cross-engine read numbers could not be trusted to be answering the same questions.
This closes that gap. Probe keys are read from the source TSVs, so both engines are asked about the
same titles/persons in the same order -- unlike the read benchmarks themselves, which sample their
probe pools independently per engine.

Exit code is non-zero on the first divergence: a semantic difference is a finding, not a warning.
"""
import csv
import http.client
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import grax_http_v2
from neo4j import GraphDatabase

TITLE_TYPES = ["movie", "tvSeries", "tvMovie", "tvMiniSeries", "video"]


def first_column(path, limit=None):
    with open(path, newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        next(r)
        out = []
        for row in r:
            out.append(row[0])
            if limit and len(out) >= limit:
                break
        return out


def main(argv):
    args = {"titles": None, "persons": None, "probes": 25,
            "host": "127.0.0.1", "port": 7999,
            "uri": "bolt://127.0.0.1:7687", "password": "graxbench123"}
    it = iter(argv)
    for k in it:
        v = next(it)
        key = k.lstrip("-").replace("-", "_")
        if key not in args:
            raise SystemExit(f"unknown arg {k}")
        args[key] = int(v) if key in ("port", "probes") else v

    titles = first_column(args["titles"])
    persons = first_column(args["persons"])
    # Spread probes across the whole file rather than taking a contiguous head, so the sample is
    # not biased toward the most-popular titles (titles.tsv is ordered by popularity).
    n = args["probes"]
    probe_titles = [titles[i * len(titles) // n] for i in range(n)]
    probe_persons = [persons[i * len(persons) // n] for i in range(n)]

    conn = http.client.HTTPConnection(args["host"], args["port"], timeout=600)
    driver = GraphDatabase.driver(args["uri"], auth=("neo4j", args["password"]))
    driver.verify_connectivity()
    sess = driver.session(database="neo4j")

    def grax(stmt):
        return grax_http_v2.read(conn, stmt, {})["body"]["rows"]

    def neo(stmt):
        return [list(r.values()) for r in sess.run(stmt)]

    checks = 0
    failures = 0

    def compare(label, stmt, sort_rows=False):
        nonlocal checks, failures
        g, b = grax(stmt), neo(stmt)
        if sort_rows:
            g, b = sorted(map(str, g)), sorted(map(str, b))
        else:
            g, b = [str(r) for r in g], [str(r) for r in b]
        checks += 1
        if g != b:
            failures += 1
            print(f"DIVERGENCE {label}\n  stmt : {stmt}\n  grax : {g[:5]}{'...' if len(g)>5 else ''} ({len(g)} rows)"
                  f"\n  neo4j: {b[:5]}{'...' if len(b)>5 else ''} ({len(b)} rows)", file=sys.stderr)

    # --- whole-graph counts -------------------------------------------------------------------
    compare("count_titles", "MATCH (t:Title) RETURN count(*) AS n")
    compare("count_persons", "MATCH (p:Person) RETURN count(*) AS n")
    compare("count_edges", "MATCH ()-[]->() RETURN count(*) AS n")

    # --- unindexed scan, every value in the domain ---------------------------------------------
    for tt in TITLE_TYPES:
        compare(f"unindexed_scan[{tt}]",
                f"MATCH (t:Title) WHERE t.titleType = '{tt}' RETURN count(*) AS n")

    # --- per-key traversals --------------------------------------------------------------------
    for tconst in probe_titles:
        compare(f"cast_of_title[{tconst}]",
                f"MATCH (t:Title {{tconst: '{tconst}'}})<-[:ACTED_IN]-(p:Person) RETURN p.nconst AS id",
                sort_rows=True)
    for nconst in probe_persons:
        compare(f"co_stars[{nconst}]",
                f"MATCH (p:Person {{nconst: '{nconst}'}})-[:ACTED_IN]->(:Title)<-[:ACTED_IN]-(co:Person) "
                "RETURN count(*) AS n")
        compare(f"three_hop[{nconst}]",
                f"MATCH (p:Person {{nconst: '{nconst}'}})-[:ACTED_IN]->(:Title)<-[:ACTED_IN]-"
                "(:Person)-[:ACTED_IN]->(t:Title) RETURN count(*) AS n")
        compare(f"degree[{nconst}]",
                f"MATCH (p:Person {{nconst: '{nconst}'}})-[]-(x) RETURN count(*) AS n")

    sess.close()
    driver.close()
    print(f"\n{checks - failures}/{checks} checks agree")
    if failures:
        print(f"PARITY FAILED: {failures} divergence(s)", file=sys.stderr)
        return 1
    print("PARITY OK")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
