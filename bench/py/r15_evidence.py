#!/usr/bin/env python3
"""Validate and assemble the bounded R15-specific cell/provenance handoff.

The output names no storage engine and is not for comparisons or published figures.
"""

from __future__ import annotations

import argparse
import math
import os
from pathlib import Path

from r15_isolation import IsolationError, validate_ledger
from r15_provenance import ProvenanceError, validate as validate_common
# The bounded I/O, metric vocabulary, and row identity live in the shared report seam, so R15 and the
# structured report artifact cannot drift apart. Re-exported below for this module's own consumers.
from report_artifact import MAX_OUTPUT, atomic_write, read_json, validate_rows
from report_surface import STATS_METRICS as METRICS
CAPABILITIES = (
    "cap.a3.index_seek.correlated",
    "cap.a3.plan_shape.value_anchored_seeding",
    "cap.a4.unwind.subset",
    "cap.a4.unwind.limits",
    "cap.a4.plan_shape.unwind_generator",
)
MATRIX_CAPABILITIES = CAPABILITIES[2:]
CELLS = (
    ("cell.write.update_embedded", "embedded", "update", False),
    ("cell.write.update_unwind_embedded", "embedded", "update_unwind", True),
    ("cell.write.update_http", "http", "update", False),
    ("cell.write.update_unwind_http", "http", "update_unwind", True),
)


class EvidenceError(ValueError):
    pass


def supported_ids(health: object) -> set[str]:
    if not isinstance(health, dict) or health.get("format_version") != 3 \
            or not isinstance(health.get("capabilities"), dict) \
            or health["capabilities"].get("format_version") != 3:
        raise EvidenceError("missing live capability advertisement")
    entries = health["capabilities"].get("entries")
    if not isinstance(entries, list):
        raise EvidenceError("malformed live capability advertisement")
    found: set[str] = set()
    seen: set[str] = set()
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {"id", "metadata"}:
            raise EvidenceError("malformed capability entry")
        identifier, metadata = entry["id"], entry["metadata"]
        if not isinstance(identifier, str) or identifier in seen or not isinstance(metadata, dict) \
                or set(metadata) != {"reserved"} or not isinstance(metadata["reserved"], dict):
            raise EvidenceError("duplicate or malformed capability entry")
        seen.add(identifier)
        if metadata["reserved"].get("status") == "supported":
            found.add(identifier)
    if not set(MATRIX_CAPABILITIES).issubset(found):
        raise EvidenceError("R15 capability reference lacks a required producer-ready id")
    return found


def validate_cell(report: object, cell_id: str, transport: str, leg_name: str, bulk: bool) -> dict[str, object]:
    if not isinstance(report, dict) or report.get("engine") != "grax" \
            or report.get("transport") != transport or report.get("phase") != "write" \
            or report.get("batch") != 1000 or set(report.get("legs", {})) != {leg_name}:
        raise EvidenceError("producer coordinates do not match frozen cell")
    leg = report["legs"][leg_name]
    if not isinstance(leg, dict) or not isinstance(leg.get("provenance"), dict):
        raise EvidenceError("producer leg has no provenance")
    expected = set(METRICS) | {"ops", "provenance"} | ({"producer"} if bulk else set())
    if set(leg) != expected:
        raise EvidenceError("producer leg fields are not exact")
    for metric in METRICS:
        value = leg[metric]
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise EvidenceError("metric is missing, non-finite, or non-positive")
    if leg["rows_total"] != 1000 or leg["ops"] != (1 if bulk else 1000):
        raise EvidenceError("sample shape does not match frozen cell")
    if bulk and leg["producer"] != {
        "schema_version": 1, "statement_id": "r15.update_unwind.v1", "row_stream": 3,
        "age_base": 20, "age_modulus": 60, "rows_per_statement": 1000, "statements": 1,
    }:
        raise EvidenceError("bulk producer identity does not match")
    provenance = leg["provenance"]
    common = provenance.get("common")
    try:
        validate_common(common)
    except ProvenanceError as error:
        raise EvidenceError("invalid common provenance") from error
    expected_provenance = {"common", "resource_envelope", "write_caps", "sample_ops"}
    if transport == "http":
        expected_provenance.add("http_byte_caps")
    if bulk:
        expected_provenance.add("unwind_caps")
    if set(provenance) != expected_provenance:
        raise EvidenceError("provenance applicability is not exact")
    if provenance["write_caps"] != {"max_mutations": 1_000_000, "max_write_mib": 256}:
        raise EvidenceError("write cap defaults do not match")
    if provenance["sample_ops"] != leg["ops"]:
        raise EvidenceError("sample provenance does not match")
    if bulk and provenance["unwind_caps"] != {"max_unwind_list_len": 1_000_000, "max_rows": 1_000_000}:
        raise EvidenceError("unwind cap defaults do not match")
    if transport == "http" and provenance["http_byte_caps"] != {
        "max_request_bytes": 4 * 1024 * 1024, "max_response_bytes": 64 * 1024 * 1024,
    }:
        raise EvidenceError("HTTP byte caps do not match")
    resource = provenance["resource_envelope"]
    if not isinstance(resource, dict) or set(resource) != {"os", "application"} \
            or resource["application"] != {"ceiling_mib": 11_264, "cache_mib": 4_096}:
        raise EvidenceError("application resource envelope is not frozen")
    os_resource = resource["os"]
    if not isinstance(os_resource, dict) or set(os_resource) != {
        "schema_version", "platform", "architecture", "memory_max_bytes", "memory_swap_max_bytes",
        "memory_accounting", "cpu_quota_micros_per_sec", "cpu_quota_cores", "cpu_accounting",
    } or os_resource["schema_version"] != 1 or os_resource["platform"] != "linux" \
            or not isinstance(os_resource["architecture"], str) \
            or os_resource["memory_max_bytes"] != 12 * 1024**3 \
            or os_resource["memory_swap_max_bytes"] != 0 or os_resource["memory_accounting"] is not True \
            or os_resource["cpu_quota_micros_per_sec"] != 16_000_000 \
            or os_resource["cpu_quota_cores"] != 16 or os_resource["cpu_accounting"] is not True:
        raise EvidenceError("resource envelope is not the frozen verified envelope")
    if os_resource["architecture"] != common["cpu_ram_spec"]["architecture"]:
        raise EvidenceError("resource architecture does not match common provenance")
    rows = []
    tuple_value = {"engine": "grax", "transport": transport, "leg": leg_name,
                   "workload": None, "dialect": None, "concurrency": None,
                   "batch_size": 1000 if bulk else None}
    for metric in METRICS:
        rows.append({"cell_id": cell_id, "tuple": tuple_value, "qualifiers": {},
                     "metric_id": f"metric.{metric}", "value": leg[metric],
                     "provenance": provenance})
    # The same seam that validates every other report row also validates R15's four cells, so an
    # identity, qualifier, metric, or provenance shape valid here is valid in the structured artifact.
    validate_rows(rows)
    return {"common": common, "rows": rows}


def assemble(reports: list[object], isolation: object, health: object) -> dict[str, object]:
    try:
        validate_ledger(isolation)
    except IsolationError as error:
        raise EvidenceError("isolation ledger is invalid") from error
    supported_ids(health)
    if len(reports) != len(CELLS):
        raise EvidenceError("exactly four R15 producer reports are required")
    rows: list[dict[str, object]] = []
    common = None
    # Index only after the exact-cardinality guard above. This preserves `zip(..., strict=True)`'s
    # fail-closed behavior on the benchmark host's Python 3.9, where that keyword is unavailable.
    for index, (cell_id, transport, leg, bulk) in enumerate(CELLS):
        report = reports[index]
        accepted = validate_cell(report, cell_id, transport, leg, bulk)
        if common is None:
            common = accepted["common"]
        elif accepted["common"] != common:
            raise EvidenceError("R15 producer identities are spliced")
        rows.extend(accepted["rows"])
    if isolation["run_id"] != common["run_id"]:
        raise EvidenceError("isolation and producer run identities differ")
    keys = {(row["cell_id"], row["metric_id"]) for row in rows}
    if len(keys) != 32:
        raise EvidenceError("duplicate or incomplete R15 metric rows")
    return {"schema_version": 1, "kind": "r15_validated_cells", "capability_refs": list(CAPABILITIES),
            "rows": rows, "excluded_cells": [{"cell_id": "cell.write.update_unwind_bolt",
                                                "classification": "excluded",
                                                "exclusion_reason": "dimension-inapplicable"}]}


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
        output = assemble(reports, read_json(args.isolation), read_json(args.health))
        atomic_write(args.out, output)
    except (EvidenceError, OSError, ValueError) as error:
        args.out.unlink(missing_ok=True)
        print(f"R15 evidence rejected: {error}", file=os.sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
