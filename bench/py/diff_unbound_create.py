#!/usr/bin/env python3
"""Real-Neo4j observer for Core-P6B-R06's unbound-CREATE differential
(bench/graxbench/tests/phase6b_diff.rs). Reads one JSON request from stdin (the exact statement
texts -- this script never hardcodes them, so the fixture has exactly one source of truth, the
Rust test), runs them in order against a real Neo4j over Bolt using the same session/driver-close
discipline bench/py/parity.py already establishes, and writes one JSON response to stdout.

The output names no storage engine and is not for comparisons or published figures.

Performs no disposition classification -- that happens once, in Rust
(bench/graxbench/src/diff.rs), so Grax's and Neo4j's raw observations run through the identical
decision tree rather than two independently-maintained copies.
"""
import json
import sys

from neo4j import GraphDatabase
from neo4j.exceptions import Neo4jError

BOLT_URI = "bolt://127.0.0.1:7687"
AUTH = ("neo4j", "graxbench123")
DATABASE = "neo4j"


def main() -> int:
    request = json.load(sys.stdin)
    response = {
        "engine_name": "neo4j",
        "engine_version": None,
        "engine_edition": None,
        "seed_key1_id": None,
        "seed_key2_id": None,
        "hazard_ok": False,
        "hazard_returned_id": None,
        "hazard_error": None,
        "key2_ids_after": [],
        "total_person_after": None,
    }

    driver = GraphDatabase.driver(
        BOLT_URI, auth=AUTH, connection_acquisition_timeout=60
    )
    try:
        driver.verify_connectivity()
        with driver.session(database=DATABASE) as sess:
            components = list(
                sess.run(
                    "CALL dbms.components() YIELD versions, edition "
                    "RETURN versions[0] AS version, edition"
                )
            )
            response["engine_version"] = components[0]["version"]
            response["engine_edition"] = components[0]["edition"]

            response["seed_key1_id"] = sess.run(request["seed_key1_stmt"]).single()["id"]
            response["seed_key2_id"] = sess.run(request["seed_key2_stmt"]).single()["id"]

            try:
                sess.run(request["hazard_stmt"]).consume()
                response["hazard_ok"] = True
                endpoint = sess.run(request["hazard_endpoint_stmt"]).single()
                response["hazard_returned_id"] = (
                    endpoint["id"] if endpoint is not None else None
                )
            except Neo4jError as exc:
                # A genuine server-reported rejection of the statement itself (a real Cypher
                # ClientError/DatabaseError/TransientError) -- never an infrastructure failure.
                # Round-1 review finding: catching bare `Exception` here would also swallow
                # connectivity drops, timeouts, and driver-level errors, misreporting them as a
                # statement rejection instead of letting them propagate to a nonzero exit (which
                # Rust correctly classifies as `Incomplete`).
                response["hazard_error"] = str(exc)

            response["key2_ids_after"] = [
                r["id"] for r in sess.run(request["key2_ids_stmt"])
            ]
            total = sess.run(request["total_count_stmt"]).single()
            response["total_person_after"] = total["c"] if total is not None else None
    finally:
        driver.close()

    json.dump(response, sys.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
