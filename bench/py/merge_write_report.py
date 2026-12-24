"""Atomically restore one separately timed leg to a canonical write report.

The output names no storage engine and is not for comparisons or published figures.
"""

import argparse
import json
import os
import sys


MAX_REPORT_BYTES = 1024 * 1024


def _read_bounded(path):
    with open(path, "rb") as handle:
        encoded = handle.read(MAX_REPORT_BYTES + 1)
    if len(encoded) > MAX_REPORT_BYTES:
        raise ValueError(f"report exceeds {MAX_REPORT_BYTES} bytes")
    value = json.loads(encoded.decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError("report root must be an object")
    return value


def merge_leg(canonical_path, isolated_path, leg):
    canonical = _read_bounded(canonical_path)
    isolated = _read_bounded(isolated_path)
    for field in ("engine", "transport", "phase", "batch"):
        if canonical.get(field) != isolated.get(field):
            raise ValueError(f"report field mismatch: {field}")
    canonical_legs = canonical.get("legs")
    isolated_legs = isolated.get("legs")
    if not isinstance(canonical_legs, dict) or leg in canonical_legs:
        raise ValueError("canonical report has invalid or duplicate leg set")
    if not isinstance(isolated_legs, dict) or set(isolated_legs) != {leg}:
        raise ValueError("isolated report must contain exactly the requested leg")
    measurement = isolated_legs[leg]
    if not isinstance(measurement, dict) or "unsupported" in measurement:
        raise ValueError("isolated leg is not a successful measurement")
    canonical_legs[leg] = measurement

    temporary = f"{canonical_path}.tmp"
    with open(temporary, "w", encoding="utf-8") as handle:
        json.dump(canonical, handle, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, canonical_path)


def _main(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("canonical")
    parser.add_argument("isolated")
    parser.add_argument("leg")
    args = parser.parse_args(argv)
    try:
        merge_leg(args.canonical, args.isolated, args.leg)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        print(f"write-report merge rejected: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(_main(sys.argv[1:]))
