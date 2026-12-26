#!/usr/bin/env python3
"""Capture the frozen R16 EXPLAIN document through the real HTTP surface.

The output names no storage engine and is not for comparisons or published figures.
"""

import argparse
import base64
import http.client
import json
import os
import tempfile
from pathlib import Path

import graxbench_spec as spec

STATEMENT = ("EXPLAIN UNWIND $rows AS r MATCH (a:Person {key: r.s}) "
             "MATCH (b:Person {key: r.d}) CREATE (a)-[:KNOWS {weight: r.w}]->(b)")
MAX_RESPONSE = 128 * 1024


def atomic(path, document):
    payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > 128 * 1024 or not path.parent.is_dir():
        raise ValueError("plan output is invalid")
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload); stream.flush(); os.fsync(stream.fileno())
        os.replace(temporary, path); temporary = None
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def capture(host, port):
    handle = base64.urlsafe_b64encode(os.urandom(16)).decode().rstrip("=")
    request = json.dumps({"query_handle": handle, "requested_deadline": None,
                          "statement": STATEMENT, "params": {"rows": spec.r16_relationship_rows()},
                          "mode": "read", "framing": "json", "format_version": 3})
    connection = http.client.HTTPConnection(host, port, timeout=600)
    try:
        connection.request("POST", "/query", body=request,
                           headers={"Content-Type": "application/json",
                                    "Content-Length": str(len(request))})
        response = connection.getresponse(); raw = response.read(MAX_RESPONSE + 1)
    finally:
        connection.close()
    if response.status != 200:
        raise RuntimeError(f"HTTP plan capture failed with status {response.status}")
    if len(raw) > MAX_RESPONSE:
        raise ValueError("HTTP plan response is oversized")
    document = json.loads(raw)
    if (not isinstance(document, dict)
            or set(document) != {"format_version", "handle", "effective_deadline", "body"}
            or document["format_version"] != 3 or document["handle"] != handle):
        raise ValueError("malformed plan response envelope")
    body = document["body"]
    if not isinstance(body, dict) or set(body) != {"kind", "plan"} or body["kind"] != "plan":
        raise ValueError("HTTP EXPLAIN did not return exactly one plan")
    return body["plan"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=7999)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if not args.run_id or len(args.run_id) > 128:
        raise ValueError("invalid run identity")
    args.out.unlink(missing_ok=True)
    atomic(args.out, {"schema_version": 1, "run_id": args.run_id, "cell": "http",
                      "transport": "http", "plan": capture(args.host, args.port)})


if __name__ == "__main__":
    main()
