#!/usr/bin/env python3
"""Atomically construct the canonical R15 isolation ledger from successful shell steps.

The output names no storage engine and is not for comparisons or published figures.
"""

import argparse
import json
import os
import tempfile
from pathlib import Path

from r15_isolation import MAX_LEDGER_BYTES, validate_ledger


def write(path: Path, document: object) -> None:
    payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_LEDGER_BYTES or not path.parent.is_dir():
        raise ValueError("ledger output is invalid")
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload); stream.flush(); os.fsync(stream.fileno())
        os.replace(temporary, path); temporary = None
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--event", required=True)
    args = parser.parse_args()
    if args.event == "reads_and_parity_complete":
        document = {"schema_version": 1, "run_id": args.run_id, "events": []}
    else:
        document = json.loads(args.ledger.read_text(encoding="utf-8"))
        if document.get("run_id") != args.run_id:
            raise ValueError("ledger run identity mismatch")
    document["events"].append({"kind": args.event, "run_id": args.run_id, "ok": True})
    if args.event == "run_sealed":
        validate_ledger(document)
    write(args.ledger, document)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
