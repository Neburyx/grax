#!/usr/bin/env python3
"""Validate and assemble the three frozen R16 metric-cell handoffs.

The output names no storage engine and is not for comparisons or published figures.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import tempfile
from pathlib import Path

from r15_provenance import ProvenanceError, validate as validate_common
from r16_isolation import validate_ledger
from r16_neo4j_provenance import validate as validate_neo4j

MAX_INPUT = 512 * 1024
MAX_OUTPUT = 4 * 1024 * 1024
METRICS = ("ops_per_sec", "mean_ms", "p50_ms", "p90_ms", "p99_ms", "max_ms",
           "rows_total", "wall_secs")
REQUIRES = (
    "cap.a1.relationship_create.two_anchor", "cap.a3.index_seek.correlated",
    "cap.a3.plan_shape.value_anchored_seeding", "cap.a4.unwind.subset",
    "cap.a4.unwind.limits", "cap.a4.plan_shape.unwind_generator",
    "cap.a1.relationship_create.grammar",
)
SEMANTIC = ("cap.a1.relationship_create.bounded_product",
            "cap.a1.relationship_create.multiplicity")
MATRIX_REQUIRES = REQUIRES[3:6]
CELLS = (
    ("cell.write.r16_grax_embedded", "grax", "embedded"),
    ("cell.write.r16_grax_http", "grax", "http"),
    ("cell.write.r16_neo4j_bolt", "neo4j", "bolt"),
)
PRODUCER = {
    "schema_version": 1, "statement_id": "r16.relationship_create.v1",
    "seed": "0x5EED000000000016", "source_start": 101_000_000,
    "destination_start": 101_001_000, "anchors": 2_000,
    "rows_per_statement": 1_000, "statements": 1,
}


class EvidenceError(ValueError):
    pass


def read_json(path: Path) -> tuple[object, str]:
    try:
        raw = path.read_bytes()
    except OSError as error:
        raise EvidenceError("required R16 evidence input is unreadable") from error
    if not raw or len(raw) > MAX_INPUT:
        raise EvidenceError("required R16 evidence input is empty or oversized")
    try:
        return json.loads(raw), hashlib.sha256(raw).hexdigest()
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise EvidenceError("required R16 evidence input is not valid JSON") from error


def supported_ids(health: object) -> None:
    if not isinstance(health, dict) or health.get("format_version") != 3 \
            or not isinstance(health.get("capabilities"), dict) \
            or health["capabilities"].get("format_version") != 3 \
            or not isinstance(health["capabilities"].get("entries"), list):
        raise EvidenceError("missing live capability advertisement")
    seen, supported = set(), set()
    for entry in health["capabilities"]["entries"]:
        if not isinstance(entry, dict) or set(entry) != {"id", "metadata"} \
                or not isinstance(entry["id"], str) or entry["id"] in seen \
                or not isinstance(entry["metadata"], dict) \
                or set(entry["metadata"]) != {"reserved"} \
                or not isinstance(entry["metadata"]["reserved"], dict):
            raise EvidenceError("malformed live capability advertisement")
        seen.add(entry["id"])
        if entry["metadata"]["reserved"].get("status") == "supported":
            supported.add(entry["id"])
    if not set(MATRIX_REQUIRES).issubset(supported):
        raise EvidenceError("R16 live execution-shape matrix requirements do not match")


def validate_resource(value: object, common: dict[str, object]) -> None:
    if not isinstance(value, dict) or set(value) != {"os", "application"} \
            or value["application"] != {"ceiling_mib": 11_264, "cache_mib": 4_096}:
        raise EvidenceError("Grax application resource envelope is not frozen")
    os_value = value["os"]
    expected = {"schema_version", "platform", "architecture", "memory_max_bytes",
                "memory_swap_max_bytes", "memory_accounting", "cpu_quota_micros_per_sec",
                "cpu_quota_cores", "cpu_accounting"}
    if not isinstance(os_value, dict) or set(os_value) != expected \
            or os_value["schema_version"] != 1 or os_value["platform"] != "linux" \
            or os_value["architecture"] != common["cpu_ram_spec"]["architecture"] \
            or os_value["memory_max_bytes"] != 12 * 1024**3 \
            or os_value["memory_swap_max_bytes"] != 0 \
            or os_value["memory_accounting"] is not True \
            or os_value["cpu_quota_micros_per_sec"] != 16_000_000 \
            or os_value["cpu_quota_cores"] != 16 or os_value["cpu_accounting"] is not True:
        raise EvidenceError("Grax OS resource envelope is not frozen")


def validate_parity(value: object, run_id: str, isolation_digest: str) -> None:
    if not isinstance(value, dict) or set(value) != {"schema_version", "kind", "run_id", "oracle",
            "plans", "comparisons", "count_comparisons", "input_sha256"} \
            or value["schema_version"] != 1 or value["kind"] != "r16_plan_and_parity" \
            or value["run_id"] != run_id or value["oracle"] != {
                "source": "frozen_generator", "rows": 1000}:
        raise EvidenceError("R16 plan/parity artifact identity is invalid")
    plans = value["plans"]
    if not isinstance(plans, list) or len(plans) != 2 \
            or {p.get("cell") for p in plans if isinstance(p, dict)} != {"embedded", "http"} \
            or any(set(p) != {"cell", "apply_unwind", "apply_seek", "applied_kinds", "accepted"}
                   or p["apply_unwind"] != 1 or p["apply_seek"] != 2
                   or p["applied_kinds"] != ["IndexSeekScan", "IndexSeekScan"]
                   or p["accepted"] is not True for p in plans):
        raise EvidenceError("R16 plan acceptance is incomplete")
    comparisons, counts = value["comparisons"], value["count_comparisons"]
    expected_comparisons = [{"name": f"r16_edges/generator/{cell}", "left": cell,
        "right": "generator_oracle", "rows_left": 1000, "rows_right": 1000, "equal": True}
        for cell in ("embedded", "http", "bolt")]
    expected_comparisons += [{"name": f"r16_edges/{cell}/bolt", "left": cell, "right": "bolt",
        "rows_left": 1000, "rows_right": 1000, "equal": True} for cell in ("embedded", "http")]
    expected_counts = [{"name": f"r16_count/expected/{cell}", "left": cell,
        "right": "literal_expected", "left_count": 1000, "right_count": 1000, "equal": True}
        for cell in ("embedded", "http", "bolt")]
    expected_counts += [{"name": f"r16_count/{cell}/bolt", "left": cell, "right": "bolt",
        "left_count": 1000, "right_count": 1000, "equal": True} for cell in ("embedded", "http")]
    if comparisons != expected_comparisons or counts != expected_counts:
        raise EvidenceError("R16 multiset/property parity is incomplete")
    digests = value["input_sha256"]
    if not isinstance(digests, dict) or set(digests) != {"embedded_capture", "http_capture",
            "bolt_capture", "embedded_plan", "http_plan", "isolation"} \
            or any(not isinstance(item, str) or len(item) != 64
                   or any(character not in "0123456789abcdef" for character in item)
                   for item in digests.values()) \
            or digests["isolation"] != isolation_digest:
        raise EvidenceError("R16 parity inputs are unbound or spliced")


def validate_cell(report: object, cell_id: str, engine: str, transport: str,
                  common: dict[str, object], neo4j: object) -> list[dict[str, object]]:
    if not isinstance(report, dict) or report.get("engine") != engine \
            or report.get("transport") != transport or report.get("phase") != "write" \
            or report.get("batch") != 1000 or set(report.get("legs", {})) != {"relationship_create"}:
        raise EvidenceError("R16 producer coordinates do not match the frozen cell")
    leg = report["legs"]["relationship_create"]
    if not isinstance(leg, dict) or set(leg) != set(METRICS) | {"ops", "producer", "provenance"} \
            or leg["ops"] != 1 or leg["rows_total"] != 1000 or leg["producer"] != PRODUCER:
        raise EvidenceError("R16 producer sample structure is not exact")
    for metric in METRICS:
        item = leg[metric]
        if type(item) not in (int, float) or not math.isfinite(item) or item <= 0:
            raise EvidenceError("R16 metric is missing, non-finite, or non-positive")
    if not math.isclose(leg["ops_per_sec"], 1.0 / leg["wall_secs"], rel_tol=1e-9):
        raise EvidenceError("R16 statement throughput is inconsistent with one timed operation")
    provenance = leg["provenance"]
    if engine == "grax":
        expected = {"common", "resource_envelope", "write_caps", "unwind_caps", "sample_ops"}
        if transport == "http":
            expected.add("http_byte_caps")
        if not isinstance(provenance, dict) or set(provenance) != expected \
                or provenance["common"] != common or provenance["sample_ops"] != 1 \
                or provenance["write_caps"] != {"max_mutations": 1_000_000,
                                                 "max_write_mib": 256} \
                or provenance["unwind_caps"] != {"max_unwind_list_len": 1_000_000,
                                                  "max_rows": 1_000_000}:
            raise EvidenceError("R16 Grax provenance or required caps are not exact")
        validate_resource(provenance["resource_envelope"], common)
        if transport == "http" and provenance["http_byte_caps"] != {
                "max_request_bytes": 4 * 1024 * 1024,
                "max_response_bytes": 64 * 1024 * 1024}:
            raise EvidenceError("R16 HTTP byte caps are not exact")
        requires, semantic = list(REQUIRES), list(SEMANTIC)
    else:
        if not isinstance(provenance, dict) or set(provenance) != {
                "common_run_id", "neo4j", "sample_ops"} \
                or provenance["common_run_id"] != common["run_id"] \
                or provenance["neo4j"] != neo4j or provenance["sample_ops"] != 1:
            raise EvidenceError("R16 Bolt provenance is not exact")
        requires, semantic = [], []
    tuple_value = {"engine": engine, "transport": transport, "leg": "relationship_create",
                   "workload": None, "dialect": None, "concurrency": None, "batch_size": 1000}
    return [{"cell_id": cell_id, "tuple": tuple_value, "qualifiers": {},
             "metric_id": f"metric.{metric}", "value": leg[metric],
             "requires_capabilities": requires, "semantic_dependencies": semantic,
             "provenance": provenance} for metric in METRICS]


def assemble(reports: list[object], common: object, neo4j: object, isolation: object,
             parity: object, health: object, isolation_digest: str,
             reload_sha256: dict[str, str]) -> dict[str, object]:
    try:
        common = validate_common(common)
        neo4j = validate_neo4j(neo4j, common)
        ledger_reload_sha256 = validate_ledger(isolation)
    except (ProvenanceError, ValueError) as error:
        raise EvidenceError("R16 provenance or isolation is invalid") from error
    if isolation["run_id"] != common["run_id"]:
        raise EvidenceError("R16 isolation and provenance identities differ")
    if reload_sha256 != ledger_reload_sha256:
        raise EvidenceError("R16 reload artifacts are unbound or spliced")
    supported_ids(health)
    validate_parity(parity, common["run_id"], isolation_digest)
    if len(reports) != 3:
        raise EvidenceError("exactly three R16 producer reports are required")
    rows = []
    for report, (cell_id, engine, transport) in zip(reports, CELLS):
        rows.extend(validate_cell(report, cell_id, engine, transport, common, neo4j))
    if len({(row["cell_id"], row["metric_id"]) for row in rows}) != 24:
        raise EvidenceError("R16 metric-cell rows are duplicate or incomplete")
    return {"schema_version": 1, "kind": "r16_validated_cells", "run_id": common["run_id"],
            "capability_refs": {"requires_capabilities": list(REQUIRES),
                                "semantic_dependencies": list(SEMANTIC)},
            "reload_sha256": reload_sha256, "rows": rows}


def atomic_write(path: Path, value: object) -> None:
    payload = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_OUTPUT or not path.parent.is_dir():
        raise EvidenceError("R16 validated-cell handoff is oversized or has no parent")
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
    for name in ("embedded-report", "http-report", "bolt-report", "common",
                 "neo4j-provenance", "isolation", "parity", "health",
                 "embedded-reload", "http-reload", "bolt-reload"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(); args.out.unlink(missing_ok=True)
    try:
        embedded, _ = read_json(args.embedded_report)
        http, _ = read_json(args.http_report)
        bolt, _ = read_json(args.bolt_report)
        common, _ = read_json(args.common)
        neo4j, _ = read_json(args.neo4j_provenance)
        isolation, isolation_digest = read_json(args.isolation)
        parity, _ = read_json(args.parity)
        health, _ = read_json(args.health)
        embedded_reload, embedded_reload_digest = read_json(args.embedded_reload)
        http_reload, http_reload_digest = read_json(args.http_reload)
        bolt_reload, bolt_reload_digest = read_json(args.bolt_reload)
        if not all(isinstance(value, dict) for value in
                   (embedded_reload, http_reload, bolt_reload)):
            raise EvidenceError("R16 reload artifact is malformed")
        atomic_write(args.out, assemble([embedded, http, bolt], common, neo4j, isolation,
                                        parity, health, isolation_digest, {
                                            "embedded": embedded_reload_digest,
                                            "http": http_reload_digest,
                                            "bolt": bolt_reload_digest,
                                        }))
    except (EvidenceError, OSError, ValueError) as error:
        args.out.unlink(missing_ok=True)
        print(f"R16 evidence rejected: {error}", file=os.sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
