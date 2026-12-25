#!/usr/bin/env python3
"""grax-load.py — load a random labeled-property graph over the grax HTTP API and benchmark it.

Builds a graph with 8 node labels and 14 edge types in two phases:

  * Phase 1 (bulk)     — anonymous *connected pairs* created with many patterns batched into one
                         `CREATE` statement (one request == one commit == one fsync), so throughput
                         is bounded by commits, not by node count.
  * Phase 2 (anchored) — `MATCH (a:Label {id: N}) CREATE (a)-[:R]->(:new), <extra new pairs>`: each
                         request does ONE indexed-or-scanned equality MATCH against an existing node
                         and attaches new nodes/edges. This is the only part of a bulk load a scalar
                         index can actually accelerate (the anchor lookup); pure `CREATE` is only ever
                         *slowed* by index maintenance. Running with `--index` vs `--no-index` shows
                         the net of those two effects.

The grax query language is connected-patterns-only (no joins), so two *existing* arbitrary nodes can
never be joined in one statement — every edge is created either inside a fresh connected pattern or
off a single matched anchor. That constraint is why the loader looks the way it does.

Deterministic given --seed. Stdlib only (no pip installs). Either targets an existing server via
--url, or (default) spawns a fresh release server on a throwaway database so an A/B is apples-to-apples.
"""

import argparse
import http.client
import json
import os
import random
import secrets
import shutil
import socket
import string
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

# NB: label/edge names must avoid query keywords (e.g. `Order` collides with `ORDER`).
LABELS = ["Person", "Company", "Product", "Purchase", "City", "Category", "Supplier", "Review"]
EDGES = [
    "KNOWS", "WORKS_AT", "LOCATED_IN", "FOUNDED", "PURCHASED", "HAS_ITEM", "SUPPLIES",
    "REVIEWS", "BELONGS_TO", "MANAGES", "SHIPPED_TO", "RELATED_TO", "FOLLOWS", "RATED",
]


def label_of(node_id):
    return LABELS[node_id % len(LABELS)]


# ---------------------------------------------------------------------------- HTTP (keep-alive/thread)

_tls = threading.local()


def _conn(host, port):
    c = getattr(_tls, "conn", None)
    if c is None:
        c = http.client.HTTPConnection(host, port, timeout=300)
        _tls.conn = c
    return c


def _drop_conn():
    c = getattr(_tls, "conn", None)
    if c is not None:
        try:
            c.close()
        except Exception:
            pass
        _tls.conn = None


class UnknownOutcome(RuntimeError):
    """A response was lost, so the statement may or may not have run."""


def _error_code(text):
    """The `code` of a failed answer, or None where it has none. A request turned away carries it at
    the top; an admitted statement that failed carries it in the `body` of its terminal."""
    try:
        document = json.loads(text)
        return document.get("code") or document["body"]["code"]
    except (ValueError, AttributeError, KeyError, TypeError):
        return None


def send(host, port, statement, mode="auto", retries=6):
    """POST one statement. Returns the decoded JSON body dict. Retries transient failures.

    Each request carries a query_handle, which the server remembers for a few minutes after the
    request finishes and refuses to accept twice. So:
      * no response (the statement may have run): resend the same handle, so it cannot run twice.
        A refusal of that resend, or running out of retries, raises UnknownOutcome.
      * 429/503 (the statement was not applied): send it again under a new handle, because the
        refused one is already used up. Not after a lost response: the earlier attempt may be the
        one still running.
      * STORAGE_UNAVAILABLE, a 503: the store takes no writes until a restart, so never send it
        again. After a lost response it raises UnknownOutcome.
      * OUTCOME_UNKNOWN: the server cannot say whether it was applied, so it raises
        UnknownOutcome and is not sent again.
    """
    def new_body():
        return json.dumps({
            "query_handle": secrets.token_urlsafe(16),  # 16 random bytes, unpadded base64url
            "statement": statement, "params": {}, "mode": mode,
            "framing": "json", "format_version": 3,
        })

    body = new_body()
    lost = False  # some attempt may have reached the server without us seeing its answer
    last = None
    for attempt in range(retries):
        sent = False
        try:
            c = _conn(host, port)
            if c.sock is None:
                c.connect()
            sent = True
            c.request("POST", "/query", body=body, headers={"content-type": "application/json"})
            resp = c.getresponse()
            data = resp.read()
        except (http.client.HTTPException, OSError) as exc:
            lost = lost or sent
            last = repr(exc)
            _drop_conn()
            time.sleep(0.02 * (attempt + 1))
            continue
        if resp.status == 200:
            return json.loads(data)
        text = data.decode("utf-8", "replace")
        if resp.status == 503 and _error_code(text) == "STORAGE_UNAVAILABLE":
            if lost:
                raise UnknownOutcome(f"response lost and the store takes no writes; check before repeating\n  stmt: {statement[:200]}")
            raise RuntimeError(f"HTTP 503: {text}\n  stmt: {statement[:200]}")
        if _error_code(text) == "OUTCOME_UNKNOWN":
            raise UnknownOutcome(f"HTTP {resp.status}: {text}\n  stmt: {statement[:200]}")
        if resp.status in (429, 503):  # writer lane momentarily saturated — back off and retry
            last = f"HTTP {resp.status}: {text}"
            if not lost:
                body = new_body()
            _drop_conn()
            time.sleep(0.02 * (attempt + 1))
            continue
        if lost and resp.status == 400 and _error_code(text) == "INVALID_ARGUMENT":
            raise UnknownOutcome(f"response lost and the resend was refused; not sent again\n  stmt: {statement[:200]}")
        raise RuntimeError(f"HTTP {resp.status}: {text}\n  stmt: {statement[:200]}")
    if lost:
        raise UnknownOutcome(f"response lost, retries exhausted: {last}\n  stmt: {statement[:200]}")
    raise RuntimeError(f"retries exhausted: {last}")


# ---------------------------------------------------------------------------- statement generation

def node_props(rng, node_id):
    name = "".join(rng.choices(string.ascii_lowercase, k=8))
    return (f'{{id: {node_id}, name: "{name}", score: {rng.randint(0, 1000)}, '
            f'ratio: {rng.random():.4f}, active: {"true" if rng.random() < 0.5 else "false"}}}')


def edge_props(rng):
    return f'{{w: {rng.randint(1, 100)}, ts: {rng.randint(1_000_000_000, 2_000_000_000)}}}'


def gen_phase1(rng, first_id, n_nodes, patterns_per_req):
    """Yield (statement, nodes_in_stmt, edges_in_stmt) for connected-pair bulk CREATEs."""
    nid = first_id
    end = first_id + n_nodes
    pair_ix = 0
    batch = []
    b_nodes = b_edges = 0
    while nid + 1 < end:
        a, b = nid, nid + 1
        et = EDGES[pair_ix % len(EDGES)]
        batch.append(f'(:{label_of(a)} {node_props(rng, a)})-[:{et} {edge_props(rng)}]->'
                     f'(:{label_of(b)} {node_props(rng, b)})')
        b_nodes += 2
        b_edges += 1
        nid += 2
        pair_ix += 1
        if len(batch) >= patterns_per_req:
            yield ("CREATE " + ", ".join(batch), b_nodes, b_edges)
            batch, b_nodes, b_edges = [], 0, 0
    if batch:
        yield ("CREATE " + ", ".join(batch), b_nodes, b_edges)


def gen_phase2(rng, first_id, n_nodes, anchor_hi, extra_pairs):
    """Yield anchored MATCH..CREATE statements. Each does one equality MATCH on an existing anchor."""
    nid = first_id
    end = first_id + n_nodes
    ec = 0
    while nid < end:
        src = rng.randrange(anchor_hi)  # an existing phase-1 node id
        et = EDGES[ec % len(EDGES)]
        ec += 1
        parts = [f'(a)-[:{et} {edge_props(rng)}]->(:{label_of(nid)} {node_props(rng, nid)})']
        n_nodes_stmt = 1
        n_edges_stmt = 1
        nid += 1
        for _ in range(extra_pairs):
            if nid + 1 >= end:
                break
            p, qn = nid, nid + 1
            et2 = EDGES[ec % len(EDGES)]
            ec += 1
            parts.append(f'(:{label_of(p)} {node_props(rng, p)})-[:{et2} {edge_props(rng)}]->'
                         f'(:{label_of(qn)} {node_props(rng, qn)})')
            n_nodes_stmt += 2
            n_edges_stmt += 1
            nid += 2
        stmt = f'MATCH (a:{label_of(src)} {{id: {src}}}) CREATE ' + ", ".join(parts)
        yield (stmt, n_nodes_stmt, n_edges_stmt)


# ---------------------------------------------------------------------------- run one phase

def pct(xs, p):
    if not xs:
        return 0.0
    s = sorted(xs)
    k = (len(s) - 1) * p
    f = int(k)
    return s[f] if f + 1 >= len(s) else s[f] + (s[f + 1] - s[f]) * (k - f)


def run_phase(host, port, statements, concurrency):
    """Dispatch pre-built statements across a thread pool. Returns metrics dict."""
    lat_ms = []
    errors = 0
    unknown = 0
    lock = threading.Lock()

    def task(stmt):
        t0 = time.perf_counter()
        try:
            send(host, port, stmt)
            dt = (time.perf_counter() - t0) * 1000.0
            with lock:
                lat_ms.append(dt)
        except UnknownOutcome as exc:  # not a failure: it may well have been applied
            with lock:
                nonlocal unknown
                unknown += 1
            sys.stderr.write(f"  ? {exc}\n")
        except Exception as exc:  # noqa: BLE001 — tally, keep going
            with lock:
                nonlocal errors
                errors += 1
            sys.stderr.write(f"  ! {exc}\n")

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as ex:
        list(ex.map(task, statements))
    wall = time.perf_counter() - t0
    return {
        "requests": len(statements), "errors": errors, "unknown": unknown, "wall_s": wall,
        "p50_ms": pct(lat_ms, 0.50), "p95_ms": pct(lat_ms, 0.95),
        "p99_ms": pct(lat_ms, 0.99), "max_ms": max(lat_ms) if lat_ms else 0.0,
    }


# ---------------------------------------------------------------------------- server lifecycle

def wait_health(host, port, timeout_s=30):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            c = http.client.HTTPConnection(host, port, timeout=2)
            c.request("GET", "/health")
            r = c.getresponse()
            r.read()
            c.close()
            if r.status == 200:
                return True
        except OSError:
            time.sleep(0.1)
    return False


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def is_listening(port):
    with socket.socket() as sock:
        sock.settimeout(2)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def stop_server(proc):
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def spawn_server(binary, dbpath, port):
    proc = subprocess.Popen([binary, dbpath, f"127.0.0.1:{port}"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    try:
        healthy = wait_health("127.0.0.1", port)
        # /health cannot say who answered. A server that lost the port to another process exits after
        # opening its store, so give it time to do that before trusting the answer.
        time.sleep(0.5)
        if proc.poll() is not None:
            raise RuntimeError(f"spawned server exited (status {proc.returncode}); is port {port} taken?")
        if not healthy:
            raise RuntimeError("spawned server did not become healthy")
    except BaseException:  # the caller never gets proc, so a Ctrl-C here must stop the server
        stop_server(proc)
        raise
    return proc


# ---------------------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description="Load a random LPG over grax HTTP and benchmark it.")
    ap.add_argument("--url", default=None, help="target an existing server, e.g. http://127.0.0.1:8080")
    ap.add_argument("--nodes", type=int, default=5000, help="total node target (default 5000)")
    ap.add_argument("--index", dest="index", action="store_true", default=True)
    ap.add_argument("--no-index", dest="index", action="store_false")
    ap.add_argument("--concurrency", type=int, default=8)
    ap.add_argument("--pattern-batch", type=int, default=150, help="connected pairs per phase-1 request")
    ap.add_argument("--phase2-frac", type=float, default=0.15, help="fraction of nodes via anchored MATCH..CREATE")
    ap.add_argument("--attach-extra", type=int, default=2, help="extra all-new pairs per anchored request")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--binary", default="target/release/examples/serve")
    ap.add_argument("--port", type=int, default=None, help="port when spawning a server (default: a free one)")
    ap.add_argument("--keep-db", action="store_true", help="keep the spawned server's database folder")
    ap.add_argument("--out", default=None, help="write the JSON result to this path")
    args = ap.parse_args()

    rng = random.Random(args.seed)

    proc = None
    own_dir = None
    if args.url:
        u = args.url.replace("http://", "").replace("https://", "")
        host, _, port_s = u.partition(":")
        port = int(port_s or "80")
    else:
        host, port = "127.0.0.1", free_port() if args.port is None else args.port
        if is_listening(port):
            sys.exit(f"something is already listening on 127.0.0.1:{port}; "
                     "stop it, pass another --port, or target it with --url")
        if not os.path.exists(args.binary):
            sys.exit(f"release binary not found: {args.binary}\n  build it: cargo build --release -p grax-server --example serve")
        # A fresh folder per run: nothing from an earlier or concurrent run is reused or deleted.
        own_dir = tempfile.mkdtemp(prefix=f"grax-load-{'idx' if args.index else 'noidx'}-{args.nodes}-")
        dbpath = os.path.join(own_dir, "store.db")

    try:
        if own_dir:
            print(f"spawning release server on 127.0.0.1:{port} (db={dbpath}) ...")
            proc = spawn_server(args.binary, dbpath, port)

        phase2_nodes = int(args.nodes * args.phase2_frac)
        phase1_nodes = args.nodes - phase2_nodes
        phase1_nodes -= phase1_nodes % 2  # pairs

        result = {"config": {
            "nodes": args.nodes, "index": args.index, "concurrency": args.concurrency,
            "pattern_batch": args.pattern_batch, "phase2_frac": args.phase2_frac,
            "attach_extra": args.attach_extra, "seed": args.seed, "labels": len(LABELS), "edge_types": len(EDGES),
        }}

        # ---- indexes (created on empty tables so the async build settles immediately) ----
        idx_wall = 0.0
        if args.index:
            t0 = time.perf_counter()
            for lbl in LABELS:
                send(host, port, f"CREATE INDEX ON :{lbl}(id)", mode="write")
            time.sleep(0.15)  # brief settle so the async DDL build flips active on the empty tables
            idx_wall = time.perf_counter() - t0
        result["index_setup_s"] = idx_wall

        # ---- phase 1: bulk connected-pair CREATE ----
        p1 = list(gen_phase1(rng, 0, phase1_nodes, args.pattern_batch))
        p1_stmts = [s for s, _, _ in p1]
        p1_nodes = sum(n for _, n, _ in p1)
        p1_edges = sum(e for _, _, e in p1)
        print(f"phase 1: {len(p1_stmts)} requests, {p1_nodes} nodes, {p1_edges} edges (index={args.index}) ...")
        m1 = run_phase(host, port, p1_stmts, args.concurrency)
        m1.update(nodes=p1_nodes, edges=p1_edges)
        result["phase1"] = m1

        # ---- phase 2: anchored MATCH..CREATE ----
        p2 = list(gen_phase2(rng, phase1_nodes, phase2_nodes, phase1_nodes, args.attach_extra))
        p2_stmts = [s for s, _, _ in p2]
        p2_nodes = sum(n for _, n, _ in p2)
        p2_edges = sum(e for _, _, e in p2)
        print(f"phase 2: {len(p2_stmts)} anchored requests, {p2_nodes} nodes, {p2_edges} edges ...")
        m2 = run_phase(host, port, p2_stmts, args.concurrency)
        m2.update(nodes=p2_nodes, edges=p2_edges)
        result["phase2"] = m2

        # ---- totals ----
        tot_nodes = p1_nodes + p2_nodes
        tot_edges = p1_edges + p2_edges
        tot_wall = idx_wall + m1["wall_s"] + m2["wall_s"]
        result["total"] = {
            "nodes": tot_nodes, "edges": tot_edges, "wall_s": tot_wall,
            "errors": m1["errors"] + m2["errors"],
            "unknown": m1["unknown"] + m2["unknown"],
            "nodes_per_s": tot_nodes / tot_wall if tot_wall else 0,
            "edges_per_s": tot_edges / tot_wall if tot_wall else 0,
        }

        # ---- verify node counts per label ----
        verified = 0
        for lbl in LABELS:
            query = f"MATCH (n:{lbl}) RETURN count(*) AS c"
            try:
                r = send(host, port, query)
            except UnknownOutcome:  # a read is safe to ask again, as a new request
                r = send(host, port, query)
            verified += r["body"]["rows"][0][0]
        result["verified_nodes"] = verified

        # ---- report ----
        print_report(result)
        if args.out:
            with open(args.out, "w") as fh:
                json.dump(result, fh, indent=2)
            print(f"\n(json written to {args.out})")
    finally:
        if proc is not None:
            stop_server(proc)
        if own_dir:
            if args.keep_db:
                print(f"database kept in {own_dir}")
            else:
                shutil.rmtree(own_dir)


def print_report(r):
    c = r["config"]
    print("\n" + "=" * 74)
    print(f"  grax load benchmark   nodes={c['nodes']}  index={c['index']}  "
          f"concurrency={c['concurrency']}  labels={c['labels']}  edge_types={c['edge_types']}")
    print("=" * 74)
    hdr = f"  {'phase':<10}{'reqs':>7}{'nodes':>9}{'edges':>8}{'wall(s)':>10}{'nodes/s':>11}{'p50':>8}{'p95':>8}{'p99':>9}"
    print(hdr)
    print("  " + "-" * (len(hdr) - 2))
    for name in ("phase1", "phase2"):
        p = r[name]
        nps = p["nodes"] / p["wall_s"] if p["wall_s"] else 0
        print(f"  {name:<10}{p['requests']:>7}{p['nodes']:>9}{p['edges']:>8}{p['wall_s']:>10.3f}"
              f"{nps:>11.0f}{p['p50_ms']:>8.1f}{p['p95_ms']:>8.1f}{p['p99_ms']:>9.1f}")
    if r["index_setup_s"]:
        print(f"  {'index':<10}{'':>7}{'':>9}{'':>8}{r['index_setup_s']:>10.3f}")
    t = r["total"]
    print("  " + "-" * (len(hdr) - 2))
    print(f"  {'TOTAL':<10}{'':>7}{t['nodes']:>9}{t['edges']:>8}{t['wall_s']:>10.3f}{t['nodes_per_s']:>11.0f}")
    print(f"\n  edges/s: {t['edges_per_s']:.0f}   errors: {t['errors']}   "
          f"unknown outcome: {t['unknown']}   "
          f"verified nodes (count(*) per label): {r['verified_nodes']}")


if __name__ == "__main__":
    main()
