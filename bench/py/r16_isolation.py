"""Fail-closed validator for the canonical R16 reload/reopen lifecycle.

The output names no storage engine and is not for comparisons or published figures.
"""

import argparse
import json
import re
import sys

MAX_LEDGER_BYTES = 8192
CELLS = ("embedded", "http", "bolt")
SHA256 = re.compile(r"^[0-9a-f]{64}$")


def expected_events():
    out = ["reads_and_parity_complete"]
    for cell in CELLS:
        out += [f"fresh_reload_{cell}", f"anchors_created_{cell}", f"mutation_{cell}",
                f"closed_{cell}", f"reopened_{cell}", f"captured_{cell}"]
    return out + ["run_sealed"]


def validate_ledger(document):
    if not isinstance(document, dict) or set(document) != {"schema_version", "run_id", "events"}:
        raise ValueError("ledger has an invalid shape")
    if type(document["schema_version"]) is not int or document["schema_version"] != 1:
        raise ValueError("unsupported schema version")
    run_id = document["run_id"]
    if not isinstance(run_id, str) or not run_id or len(run_id) > 128:
        raise ValueError("invalid run identity")
    events = document["events"]
    if not isinstance(events, list) or len(events) != len(expected_events()):
        raise ValueError("incomplete lifecycle")
    kinds = []
    reload_sha256 = {}
    for event in events:
        if not isinstance(event, dict):
            raise ValueError("invalid event shape")
        kind = event.get("kind")
        reload_cell = next((cell for cell in CELLS if kind == f"fresh_reload_{cell}"), None)
        expected = {"kind", "run_id", "ok", "artifact_sha256"} if reload_cell else {
            "kind", "run_id", "ok"}
        if set(event) != expected:
            raise ValueError("invalid event shape")
        if event["run_id"] != run_id or event["ok"] is not True or not isinstance(event["kind"], str):
            raise ValueError("failed, spliced, or invalid event")
        if reload_cell:
            digest = event["artifact_sha256"]
            if not isinstance(digest, str) or SHA256.fullmatch(digest) is None:
                raise ValueError("reload artifact digest is invalid")
            reload_sha256[reload_cell] = digest
        kinds.append(event["kind"])
    if kinds != expected_events():
        raise ValueError("events are missing, duplicated, or reordered")
    if set(reload_sha256) != set(CELLS):
        raise ValueError("reload artifact bindings are incomplete")
    return reload_sha256


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--validate")
    parser.add_argument("--preflight", action="store_true")
    parser.add_argument("--nodes", type=int)
    parser.add_argument("--edges-per-node", type=int)
    args = parser.parse_args()
    if args.preflight:
        if args.nodes != 10_000_000 or args.edges_per_node != 4:
            print("R16 requires the frozen Spec::FULL dataset", file=sys.stderr); return 1
        expected_events(); return 0
    try:
        with open(args.validate, "rb") as stream:
            raw = stream.read(MAX_LEDGER_BYTES + 1)
        if len(raw) > MAX_LEDGER_BYTES:
            raise ValueError("ledger is oversized")
        validate_ledger(json.loads(raw))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        print(f"R16 isolation rejected: {error}", file=sys.stderr); return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
