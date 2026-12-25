#!/usr/bin/env python3
"""What grax-load.py's `send` does with a failed answer. Run from the repository root:

    python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import http.server
import importlib.util
import json
import os
import threading
import unittest

_spec = importlib.util.spec_from_file_location(
    "grax_load", os.path.join(os.path.dirname(os.path.abspath(__file__)), "grax-load.py"))
grax_load = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(grax_load)


def turned_away(code):
    """The error document of a request that was not admitted."""
    return {"format_version": 3, "code": code, "message": "m"}


def terminal(code):
    """The terminal of an admitted statement that failed."""
    return {"format_version": 3, "handle": None, "effective_deadline": None,
            "body": {"kind": "error", "code": code, "message": "m"}}


class Server:
    """Answers each POST with the next of `answers`, repeating the last. `None` drops the
    connection, as a lost response does."""

    def __init__(self, *answers):
        self.handles = []
        remaining = list(answers)
        handles = self.handles

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers["content-length"])))
                handles.append(request["query_handle"])
                answer = remaining.pop(0) if len(remaining) > 1 else remaining[0]
                if answer is None:
                    self.close_connection = True
                    return
                status, document = answer
                data = json.dumps(document).encode()
                self.send_response(status)
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        grax_load._drop_conn()
        self.server.shutdown()
        self.server.server_close()

    def send(self):
        return grax_load.send("127.0.0.1", self.server.server_address[1], "CREATE (:L)")


class RefusedWrite(unittest.TestCase):
    def test_is_sent_once_in_either_shape(self):
        for shape in (turned_away, terminal):
            with Server((503, shape("STORAGE_UNAVAILABLE"))) as server:
                with self.assertRaises(RuntimeError) as raised:
                    server.send()
                self.assertNotIsInstance(raised.exception, grax_load.UnknownOutcome, shape)
                self.assertEqual(len(server.handles), 1, shape)

    def test_after_a_lost_response_leaves_the_outcome_unknown(self):
        for shape in (turned_away, terminal):
            with Server(None, (503, shape("STORAGE_UNAVAILABLE"))) as server:
                with self.assertRaises(grax_load.UnknownOutcome):
                    server.send()
                self.assertEqual(len(server.handles), 2, shape)
                self.assertEqual(server.handles[0], server.handles[1], shape)


class UnknownCommit(unittest.TestCase):
    def test_is_sent_once_and_left_unknown_in_either_shape(self):
        for shape in (turned_away, terminal):
            with Server((500, shape("OUTCOME_UNKNOWN"))) as server:
                with self.assertRaises(grax_load.UnknownOutcome):
                    server.send()
                self.assertEqual(len(server.handles), 1, shape)


class OtherRefusal(unittest.TestCase):
    def test_a_busy_server_is_asked_again_under_a_new_handle(self):
        for shape in (turned_away, terminal):
            with Server((503, shape("BUSY")), (200, {"ok": True})) as server:
                self.assertEqual(server.send(), {"ok": True})
                self.assertEqual(len(set(server.handles)), 2, shape)


if __name__ == "__main__":
    unittest.main()
