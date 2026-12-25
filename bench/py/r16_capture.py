#!/usr/bin/env python3
"""Capture the exact post-reopen R16 relationship multiset through HTTP or Bolt.

The output names no storage engine and is not for comparisons or published figures.
"""

import argparse
import http.client
import json
import os
import tempfile
from pathlib import Path

import grax_http_v2

CAPTURE_QUERY = (
    "MATCH (a:Person)-[e:KNOWS]->(b:Person) "
    "WHERE a.key >= 101000000 AND a.key < 101001000 "
    "RETURN a.key AS src, b.key AS dst, e.weight AS weight "
    "ORDER BY a.key, b.key, weight"
)
COUNT_QUERY = (
    "MATCH (a:Person)-[e:KNOWS]->(b:Person) "
    "WHERE a.key >= 101000000 AND a.key < 101001000 "
    "RETURN count(*) AS n"
)


def atomic(path, document):
    payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > 128 * 1024 or not path.parent.is_dir():
        raise ValueError("capture output is invalid")
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload); stream.flush(); os.fsync(stream.fileno())
        os.replace(temporary, path); temporary = None
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def http_capture(host, port):
    connection = http.client.HTTPConnection(host, port, timeout=600)
    try:
        body = grax_http_v2.read(connection, CAPTURE_QUERY)["body"]
        triples = [list(row) for row in body["rows"]]
        count_rows = grax_http_v2.read(connection, COUNT_QUERY)["body"]["rows"]
        if len(count_rows) != 1 or len(count_rows[0]) != 1 or type(count_rows[0][0]) is not int:
            raise ValueError("R16 HTTP count query returned an invalid result")
        count = count_rows[0][0]
    finally:
        connection.close()
    return triples, count


def bolt_capture(uri, user, password):
    from neo4j import GraphDatabase
    driver = GraphDatabase.driver(uri, auth=(user, password))
    session = None
    try:
        driver.verify_connectivity()
        session = driver.session(database="neo4j")
        result = session.run(CAPTURE_QUERY)
        triples = [[row["src"], row["dst"], row["weight"]] for row in result]
        count_rows = list(session.run(COUNT_QUERY))
        if len(count_rows) != 1 or type(count_rows[0]["n"]) is not int:
            raise ValueError("R16 Bolt count query returned an invalid result")
        count = count_rows[0]["n"]
    finally:
        try:
            if session is not None:
                session.close()
        finally:
            driver.close()
    return triples, count


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=("http", "bolt"), required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--cell", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=7999)
    parser.add_argument("--uri", default="bolt://127.0.0.1:7687")
    parser.add_argument("--user", default="neo4j")
    parser.add_argument("--password", default="graxbench123")
    args = parser.parse_args()
    args.out.unlink(missing_ok=True)
    triples, count = (http_capture(args.host, args.port) if args.engine == "http" else
                      bolt_capture(args.uri, args.user, args.password))
    triples.sort()
    atomic(args.out, {"schema_version": 1, "run_id": args.run_id, "cell": args.cell,
                      "rows": len(triples), "count": count, "triples": triples})


if __name__ == "__main__":
    main()
