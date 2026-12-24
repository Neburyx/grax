#!/usr/bin/env python3
"""Seal R16's real three-cell C4 acceptance handoff.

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
from r16_evidence import (CELLS, METRICS, REQUIRES, SEMANTIC, EvidenceError,
                          validate_parity, validate_resource)
from r16_isolation import validate_ledger
from r16_neo4j_provenance import validate as validate_neo4j

MAX_INPUT = 4 * 1024 * 1024
MAX_OUTPUT = 8 * 1024 * 1024


class AcceptanceError(ValueError):
    pass


def read_json(path: Path) -> tuple[object, str]:
    try:
        with path.open("rb") as stream:
            raw = stream.read(MAX_INPUT + 1)
    except OSError as error:
        raise AcceptanceError("required R16 acceptance input is unreadable") from error
    if not raw or len(raw) > MAX_INPUT:
        raise AcceptanceError("required R16 acceptance input is empty or oversized")
    try:
        return json.loads(raw), hashlib.sha256(raw).hexdigest()
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise AcceptanceError("required R16 acceptance input is not valid JSON") from error


def canonical_digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def validate_cells(document: object) -> tuple[str, str, list[dict[str, object]], list[dict[str, str]], dict[str, str]]:
    if not isinstance(document, dict) or set(document) != {
            "schema_version", "kind", "run_id", "capability_refs", "reload_sha256", "rows"} \
            or document["schema_version"] != 1 or document["kind"] != "r16_validated_cells" \
            or document["capability_refs"] != {
                "requires_capabilities": list(REQUIRES),
                "semantic_dependencies": list(SEMANTIC)}:
        raise AcceptanceError("input is not the exact validated R16 cell set")
    rows = document["rows"]
    if not isinstance(rows, list) or len(rows) != 24:
        raise AcceptanceError("validated R16 input must contain exactly 24 rows")
    coordinates = {cell_id: (engine, transport) for cell_id, engine, transport in CELLS}
    identities, metrics_by_cell, provenance_by_cell = set(), {}, {}
    for row in rows:
        if not isinstance(row, dict) or set(row) != {"cell_id", "tuple", "qualifiers", "metric_id",
                "value", "requires_capabilities", "semantic_dependencies", "provenance"} \
                or row["cell_id"] not in coordinates or row["qualifiers"] != {}:
            raise AcceptanceError("R16 validated row identity is malformed")
        cell_id = row["cell_id"]
        engine, transport = coordinates[cell_id]
        if row["tuple"] != {"engine": engine, "transport": transport,
                "leg": "relationship_create", "workload": None, "dialect": None,
                "concurrency": None, "batch_size": 1000}:
            raise AcceptanceError("R16 tuple does not match its cell identity")
        metric_id = row["metric_id"]
        if not isinstance(metric_id, str) or not metric_id.startswith("metric.") \
                or metric_id[7:] not in METRICS or (cell_id, metric_id) in identities:
            raise AcceptanceError("R16 metric identity is unknown or duplicated")
        identities.add((cell_id, metric_id))
        value = row["value"]
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise AcceptanceError("R16 accepted metric must be finite and positive")
        expected_requires = list(REQUIRES) if engine == "grax" else []
        expected_semantic = list(SEMANTIC) if engine == "grax" else []
        if row["requires_capabilities"] != expected_requires \
                or row["semantic_dependencies"] != expected_semantic:
            raise AcceptanceError("R16 dependency fields are flattened, missing, or inapplicable")
        metrics_by_cell.setdefault(cell_id, {})[metric_id[7:]] = value
        if cell_id in provenance_by_cell and provenance_by_cell[cell_id] != row["provenance"]:
            raise AcceptanceError("R16 cell metric rows carry spliced provenance")
        provenance_by_cell[cell_id] = row["provenance"]
    expected = {(cell_id, f"metric.{metric}") for cell_id in coordinates for metric in METRICS}
    if identities != expected:
        raise AcceptanceError("R16 metric-cell set is incomplete")
    run_id = document["run_id"]
    common = None
    refs = []
    for cell_id, engine, _ in CELLS:
        metrics = metrics_by_cell[cell_id]
        if metrics["rows_total"] != 1000 \
                or not math.isclose(metrics["ops_per_sec"], 1.0 / metrics["wall_secs"], rel_tol=1e-9):
            raise AcceptanceError("R16 numeric rows do not preserve one-statement sample semantics")
        provenance = provenance_by_cell[cell_id]
        if engine == "grax":
            expected_fields = {"common", "resource_envelope", "write_caps", "unwind_caps",
                               "sample_ops"}
            if cell_id.endswith("_http"):
                expected_fields.add("http_byte_caps")
            try:
                if not isinstance(provenance, dict) or set(provenance) != expected_fields:
                    raise AcceptanceError("R16 Grax provenance fields are not exact")
                candidate = validate_common(provenance["common"])
            except (KeyError, ProvenanceError) as error:
                raise AcceptanceError("R16 Grax common provenance is invalid") from error
            if common is None:
                common = candidate
            elif common != candidate:
                raise AcceptanceError("R16 Grax cells are spliced")
            if provenance["sample_ops"] != 1 \
                    or provenance["write_caps"] != {"max_mutations": 1_000_000,
                                                     "max_write_mib": 256} \
                    or provenance["unwind_caps"] != {"max_unwind_list_len": 1_000_000,
                                                      "max_rows": 1_000_000}:
                raise AcceptanceError("R16 Grax sample or cap provenance is not exact")
            validate_resource(provenance["resource_envelope"], candidate)
            if cell_id.endswith("_http") and provenance["http_byte_caps"] != {
                    "max_request_bytes": 4 * 1024 * 1024,
                    "max_response_bytes": 64 * 1024 * 1024}:
                raise AcceptanceError("R16 HTTP byte caps are not exact")
        refs.append({"cell_id": cell_id, "run_id": run_id,
                     "sha256": canonical_digest(provenance)})
    if common is None or run_id != common["run_id"]:
        raise AcceptanceError("R16 validated set and common run identities differ")
    bolt = provenance_by_cell["cell.write.r16_neo4j_bolt"]
    try:
        if not isinstance(bolt, dict) or set(bolt) != {"common_run_id", "neo4j", "sample_ops"} \
                or bolt["common_run_id"] != run_id or bolt["sample_ops"] != 1:
            raise AcceptanceError("R16 Bolt sample provenance is not exact")
        validate_neo4j(bolt["neo4j"], common)
    except (KeyError, ProvenanceError) as error:
        raise AcceptanceError("R16 Bolt provenance is invalid") from error
    reload_sha256 = document["reload_sha256"]
    if not isinstance(reload_sha256, dict) or set(reload_sha256) != {"embedded", "http", "bolt"} \
            or any(not isinstance(value, str) or len(value) != 64
                   or any(character not in "0123456789abcdef" for character in value)
                   for value in reload_sha256.values()):
        raise AcceptanceError("R16 reload bindings are malformed")
    return run_id, common["commit_id"], rows, refs, reload_sha256


def seal(cells: object, parity: object, isolation: object, isolation_digest: str,
         cells_digest: str, parity_digest: str) -> dict[str, object]:
    run_id, commit_id, rows, refs, reload_sha256 = validate_cells(cells)
    try:
        ledger_reload_sha256 = validate_ledger(isolation)
        validate_parity(parity, run_id, isolation_digest)
    except (EvidenceError, ValueError) as error:
        raise AcceptanceError("R16 lifecycle or plan/parity evidence is invalid") from error
    if isolation["run_id"] != run_id:
        raise AcceptanceError("R16 acceptance inputs have different run identities")
    if reload_sha256 != ledger_reload_sha256:
        raise AcceptanceError("R16 reload bindings are spliced")
    return {"schema_version": 1, "kind": "r16_acceptance_handoff", "run_id": run_id,
            "producer_commit": commit_id,
            "sample": {"cli_ops": 1000, "batch": 1000, "timed_statements_per_cell": 1,
                       "rows_per_statement": 1000},
            "numeric_rows": rows, "accepted_plans": parity["plans"],
            "multiset_findings": parity["comparisons"],
            "count_findings": parity["count_comparisons"], "provenance_refs": refs,
            "reload_sha256": reload_sha256,
            "input_sha256": {"validated_cells": cells_digest, "plan_and_parity": parity_digest,
                             "isolation": isolation_digest}}


def atomic_write(path: Path, value: object) -> None:
    payload = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_OUTPUT or not path.parent.is_dir():
        raise AcceptanceError("R16 acceptance handoff is oversized or has no parent")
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
    parser.add_argument("--validated-cells", type=Path, required=True)
    parser.add_argument("--parity", type=Path, required=True)
    parser.add_argument("--isolation", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(); args.out.unlink(missing_ok=True)
    try:
        cells, cells_digest = read_json(args.validated_cells)
        parity, parity_digest = read_json(args.parity)
        isolation, isolation_digest = read_json(args.isolation)
        atomic_write(args.out, seal(cells, parity, isolation, isolation_digest,
                                    cells_digest, parity_digest))
    except (AcceptanceError, EvidenceError, OSError, ValueError) as error:
        args.out.unlink(missing_ok=True)
        print(f"R16 acceptance rejected: {error}", file=os.sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
