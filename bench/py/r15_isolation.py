"""Fail-closed structural validator for Core-P6B-R15 orchestration ledgers.

The output names no storage engine and is not for comparisons or published figures.
"""

import argparse
import json
import sys


SCHEMA_VERSION = 1
MAX_LEDGER_BYTES = 4096
PREFLIGHT = "reads_and_parity_complete"
RELOAD = "fresh_grax_reload"
SEALED = "run_sealed"
PAIR_EVENTS = {
    "embedded": ("update_embedded", "update_unwind_embedded"),
    "http": ("update_http", "update_unwind_http"),
}
ALLOWED_KINDS = {
    PREFLIGHT,
    RELOAD,
    SEALED,
    *(event for pair in PAIR_EVENTS.values() for event in pair),
}


class IsolationError(ValueError):
    """The ledger cannot establish the frozen R15 isolation order."""


def expected_events(pair_order):
    """Return the one exact event sequence for a whole-pair permutation."""
    if tuple(pair_order) not in (("embedded", "http"), ("http", "embedded")):
        raise IsolationError("pair order must contain embedded and http exactly once")
    events = [PREFLIGHT]
    for transport in pair_order:
        baseline, bulk = PAIR_EVENTS[transport]
        events.extend((RELOAD, baseline, RELOAD, bulk))
    events.append(SEALED)
    return events


def validate_ledger(document):
    """Validate a bounded, versioned, single-run R15 event ledger."""
    if not isinstance(document, dict) or set(document) != {
        "schema_version",
        "run_id",
        "events",
    }:
        raise IsolationError("ledger must contain exactly schema_version, run_id, and events")
    if type(document["schema_version"]) is not int or document["schema_version"] != SCHEMA_VERSION:
        raise IsolationError("unsupported isolation-ledger schema version")
    run_id = document["run_id"]
    if not isinstance(run_id, str) or not run_id or len(run_id) > 128:
        raise IsolationError("run_id must be a non-empty string of at most 128 characters")
    events = document["events"]
    if not isinstance(events, list) or len(events) != 10:
        raise IsolationError("a complete R15 ledger has exactly ten events")

    kinds = []
    for event in events:
        if not isinstance(event, dict) or set(event) != {"kind", "run_id", "ok"}:
            raise IsolationError("each event has exactly kind, run_id, and ok")
        if event["run_id"] != run_id:
            raise IsolationError("all events must share the ledger run_id")
        if event["ok"] is not True:
            raise IsolationError("failed or indeterminate events cannot establish isolation")
        kind = event["kind"]
        if not isinstance(kind, str):
            raise IsolationError("event kind must be a string")
        if kind not in ALLOWED_KINDS:
            raise IsolationError("unknown isolation event")
        kinds.append(kind)

    allowed = (
        expected_events(("embedded", "http")),
        expected_events(("http", "embedded")),
    )
    if kinds not in allowed:
        raise IsolationError("events do not match either complete whole-pair order")
    return tuple(kinds)


def _main(argv):
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--validate", metavar="LEDGER_JSON")
    modes.add_argument("--preflight", action="store_true")
    args = parser.parse_args(argv)
    if args.preflight:
        for order in (("embedded", "http"), ("http", "embedded")):
            expected_events(order)
        return 0
    try:
        with open(args.validate, "rb") as handle:
            encoded = handle.read(MAX_LEDGER_BYTES + 1)
        if len(encoded) > MAX_LEDGER_BYTES:
            raise IsolationError(f"ledger exceeds {MAX_LEDGER_BYTES} bytes")
        validate_ledger(json.loads(encoded.decode("utf-8")))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, IsolationError) as error:
        print(f"R15 isolation rejected: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(_main(sys.argv[1:]))
