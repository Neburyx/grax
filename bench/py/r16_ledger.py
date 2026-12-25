#!/usr/bin/env python3
"""Atomically append successful canonical R16 lifecycle events.

The output names no storage engine and is not for comparisons or published figures.
"""

import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path

from r16_isolation import MAX_LEDGER_BYTES, validate_ledger


def write(path, document):
    payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_LEDGER_BYTES or not path.parent.is_dir():
        raise ValueError("invalid ledger output")
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload); stream.flush(); os.fsync(stream.fileno())
        os.replace(temporary, path); temporary = None
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--event", required=True)
    parser.add_argument("--artifact", type=Path)
    args = parser.parse_args()
    if args.event == "reads_and_parity_complete":
        document = {"schema_version": 1, "run_id": args.run_id, "events": []}
    else:
        document = json.loads(args.ledger.read_text())
        if document["run_id"] != args.run_id:
            raise ValueError("run identity mismatch")
    reload_event = args.event.startswith("fresh_reload_")
    if reload_event != (args.artifact is not None):
        raise ValueError("only fresh reload events require an artifact")
    event = {"kind": args.event, "run_id": args.run_id, "ok": True}
    if args.artifact is not None:
        raw = args.artifact.read_bytes()
        if not raw or len(raw) > 4 * 1024 * 1024:
            raise ValueError("reload artifact is empty or oversized")
        event["artifact_sha256"] = hashlib.sha256(raw).hexdigest()
    document["events"].append(event)
    if args.event == "run_sealed":
        validate_ledger(document)
    write(args.ledger, document)


if __name__ == "__main__":
    main()
