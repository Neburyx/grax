#!/usr/bin/env python3
"""Produce R15's percentile-observation and same-transport 5x acceptance handoff.

The output names no storage engine and is not for comparisons or published figures.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import tempfile
from pathlib import Path

from r15_evidence import CAPABILITIES, EvidenceError, MAX_OUTPUT, METRICS, assemble, read_json

CELLS = {
    "embedded": ("cell.write.update_embedded", "cell.write.update_unwind_embedded"),
    "http": ("cell.write.update_http", "cell.write.update_unwind_http"),
}
PERCENTILES = ("p50_ms", "p90_ms", "p99_ms", "max_ms")


class AcceptanceError(ValueError):
    pass


def indexed_metrics(document: object) -> dict[str, dict[str, float]]:
    if not isinstance(document, dict) or set(document) != {
        "schema_version", "kind", "capability_refs", "rows", "excluded_cells",
    } or document["schema_version"] != 1 or document["kind"] != "r15_validated_cells" \
            or document["capability_refs"] != list(CAPABILITIES) \
            or document["excluded_cells"] != [{"cell_id": "cell.write.update_unwind_bolt",
                                                "classification": "excluded",
                                                "exclusion_reason": "dimension-inapplicable"}]:
        raise AcceptanceError("input is not the exact validated R15 cell set")
    rows = document["rows"]
    if not isinstance(rows, list) or len(rows) != 32:
        raise AcceptanceError("validated R15 input must have exactly 32 rows")
    expected_cells = {cell for pair in CELLS.values() for cell in pair}
    result = {cell: {} for cell in expected_cells}
    identities: set[tuple[str, str]] = set()
    common = None
    for row in rows:
        if not isinstance(row, dict) or set(row) != {
            "cell_id", "tuple", "qualifiers", "metric_id", "value", "provenance",
        } or row["cell_id"] not in expected_cells or row["qualifiers"] != {}:
            raise AcceptanceError("R15 row identity is malformed")
        metric_id = row["metric_id"]
        if not isinstance(metric_id, str) or not metric_id.startswith("metric.") \
                or metric_id[7:] not in METRICS:
            raise AcceptanceError("unknown R15 metric identity")
        key = (row["cell_id"], metric_id)
        if key in identities:
            raise AcceptanceError("duplicate R15 metric identity")
        identities.add(key)
        expected_transport = "embedded" if row["cell_id"].endswith("_embedded") else "http"
        bulk = ".update_unwind_" in row["cell_id"]
        if row["tuple"] != {"engine": "grax", "transport": expected_transport,
                            "leg": "update_unwind" if bulk else "update", "workload": None,
                            "dialect": None, "concurrency": None,
                            "batch_size": 1000 if bulk else None}:
            raise AcceptanceError("R15 tuple does not match its cell identity")
        value = row["value"]
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise AcceptanceError("R15 metric is non-finite or non-positive")
        provenance = row["provenance"]
        if not isinstance(provenance, dict) or not isinstance(provenance.get("common"), dict):
            raise AcceptanceError("R15 row provenance is malformed")
        if common is None:
            common = provenance["common"]
        elif provenance["common"] != common:
            raise AcceptanceError("R15 rows are spliced")
        result[row["cell_id"]][metric_id[7:]] = float(value)
    if identities != {(cell, f"metric.{metric}") for cell in expected_cells for metric in METRICS}:
        raise AcceptanceError("R15 metric set is incomplete")
    return result


def evaluate(document: object) -> dict[str, object]:
    metrics = indexed_metrics(document)
    observations = []
    ratios = []
    for transport, (baseline_id, bulk_id) in CELLS.items():
        for cell_id in (baseline_id, bulk_id):
            observations.append({"cell_id": cell_id, **{
                metric: metrics[cell_id][metric] for metric in PERCENTILES
            }})
        baseline_rate = metrics[baseline_id]["rows_total"] / metrics[baseline_id]["wall_secs"]
        bulk_rate = metrics[bulk_id]["rows_total"] / metrics[bulk_id]["wall_secs"]
        ratio = bulk_rate / baseline_rate
        if not math.isfinite(ratio) or ratio < 5.0:
            raise AcceptanceError(f"{transport} R15 row-throughput ratio is below 5x")
        ratios.append({"transport": transport, "baseline_cell_id": baseline_id,
                       "bulk_cell_id": bulk_id, "baseline_rows_per_sec": baseline_rate,
                       "bulk_rows_per_sec": bulk_rate, "ratio": ratio})
    return {"schema_version": 1, "kind": "r15_acceptance_handoff",
            "capability_refs": list(CAPABILITIES), "validated_cells": document,
            "percentile_observations": observations,
            "performance_gate": {"formula": "(bulk.rows_total/bulk.wall_secs)/(baseline.rows_total/baseline.wall_secs)",
                                 "minimum_ratio": 5.0, "passed": True, "ratios": ratios}}


def atomic_write(path: Path, value: object) -> None:
    payload = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_OUTPUT or not path.parent.is_dir():
        raise AcceptanceError("R15 acceptance handoff is oversized or has no parent")
    temporary = None
    try:
        descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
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
    parser.add_argument("--embedded-baseline", type=Path, required=True)
    parser.add_argument("--embedded-bulk", type=Path, required=True)
    parser.add_argument("--http-baseline", type=Path, required=True)
    parser.add_argument("--http-bulk", type=Path, required=True)
    parser.add_argument("--isolation", type=Path, required=True)
    parser.add_argument("--health", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    try:
        reports = [read_json(args.embedded_baseline), read_json(args.embedded_bulk),
                   read_json(args.http_baseline), read_json(args.http_bulk)]
        validated = assemble(reports, read_json(args.isolation), read_json(args.health))
        atomic_write(args.out, evaluate(validated))
    except (AcceptanceError, EvidenceError, OSError, ValueError) as error:
        args.out.unlink(missing_ok=True)
        print(f"R15 acceptance rejected: {error}", file=os.sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
