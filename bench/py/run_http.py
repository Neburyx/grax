"""Grax workload client over the Phase-5 HTTP transport (`POST /query`, buffered JSON framing).

The output names no storage engine and is not for comparisons or published figures.

One persistent keep-alive connection per worker thread, mirroring run_bolt.py's session-per-thread
shape, so neither side pays a per-operation connection setup the other avoids.

The response is parsed as JSON and its rows counted, matching the Bolt client's full consumption.
A non-200, or a 200 carrying a `kind: "error"` body, aborts rather than being silently counted as a
fast success.
"""
import http.client
import os
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import grax_http_v2
import runner


def make_execute(extra):
    host = extra.get("host", "127.0.0.1")
    port = int(extra.get("port", "7999"))
    deadline = extra.get("deadline_ms")
    deadline_ms = None if deadline is None else int(deadline)
    local = threading.local()

    def conn():
        if not hasattr(local, "c"):
            local.c = http.client.HTTPConnection(host, port, timeout=600)
        return local.c

    def execute(stmt, params):
        c = conn()
        return len(grax_http_v2.read(
            c, stmt, params, requested_deadline_ms=deadline_ms)["body"]["rows"])

    def close():
        pass

    return execute, close


if __name__ == "__main__":
    runner.main("grax", "http", make_execute, sys.argv[1:])
