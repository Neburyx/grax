"""Strict Phase-5 v2 buffered-JSON read exchange for benchmark clients."""

import base64
import json
import os


def _query_handle():
    return base64.urlsafe_b64encode(os.urandom(16)).decode("ascii").rstrip("=")


def read(connection, statement, params=None, requested_deadline_ms=None):
    """Execute one v2 read and return its validated response document."""
    if requested_deadline_ms is not None \
            and (type(requested_deadline_ms) is not int or requested_deadline_ms <= 0):
        raise ValueError("requested deadline must be a positive integer")
    query_handle = _query_handle()
    request = json.dumps({
        "query_handle": query_handle,
        "requested_deadline": None if requested_deadline_ms is None else {
            "timeout_ms": requested_deadline_ms,
        },
        "statement": statement,
        "params": {} if params is None else params,
        "mode": "read",
        "framing": "json",
        "format_version": 2,
    })
    connection.request(
        "POST",
        "/query",
        body=request,
        headers={"Content-Type": "application/json", "Content-Length": str(len(request))},
    )
    response = connection.getresponse()
    raw = response.read()
    if response.status != 200:
        raise RuntimeError(f"HTTP {response.status}: {raw[:400]!r} for {statement[:120]!r}")

    document = json.loads(raw)
    if not isinstance(document, dict) or set(document) != {
            "format_version", "handle", "effective_deadline", "body"}:
        raise RuntimeError("malformed Grax success envelope")
    if document["format_version"] != 2 or document["handle"] != query_handle:
        raise RuntimeError("mismatched Grax success identity")

    deadline = document["effective_deadline"]
    if (not isinstance(deadline, dict) or set(deadline) != {"timeout_ms", "clamped"}
            or type(deadline["timeout_ms"]) is not int or deadline["timeout_ms"] <= 0
            or type(deadline["clamped"]) is not bool):
        raise RuntimeError("malformed Grax effective deadline")
    if requested_deadline_ms is not None and deadline != {
            "timeout_ms": requested_deadline_ms, "clamped": False}:
        raise RuntimeError("mismatched Grax effective deadline")

    body = document["body"]
    if isinstance(body, dict) and body.get("kind") == "error":
        raise RuntimeError(f"grax error: {body} for {statement[:120]!r}")
    if not isinstance(body, dict) or set(body) != {"kind", "columns", "rows", "stats"}:
        raise RuntimeError("malformed Grax read body")
    if body["kind"] != "rows" or not isinstance(body["columns"], list) \
            or not all(isinstance(column, str) for column in body["columns"]) \
            or not isinstance(body["rows"], list) \
            or not all(isinstance(row, list) and len(row) == len(body["columns"])
                       for row in body["rows"]):
        raise RuntimeError("unexpected Grax read body")
    stats = body["stats"]
    if (not isinstance(stats, dict) or set(stats) != {"rows_returned"}
            or type(stats["rows_returned"]) is not int
            or stats["rows_returned"] != len(body["rows"])):
        raise RuntimeError("mismatched Grax read statistics")
    return document
