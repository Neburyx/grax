#!/usr/bin/env python3
"""Build and verify the bounded, reviewer-attributed 4g claim-surface audit."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import claim_sweep
from report_artifact import (
    ArtifactError,
    CLAIM_TEMPLATES,
    SUPPLEMENTAL_FACTS,
    atomic_write,
    validate_capability_matrix,
)
from report_surface import SCHEMA_VERSION

AUDIT_KIND = "claim_surface_audit"
MAX_AUDIT_BYTES = 1024 * 1024
MAX_EVIDENCE_BYTES = 4 * 1024 * 1024
REVIEWER = "Codex P6c plan-and-code reviewer"
SUBJECTS = (
    "r14_matrix",
    "report_claim_templates",
    "supplemental_fact_templates",
    "standing_claim_surface",
)
REVIEWERS = {
    "r14_matrix": REVIEWER,
    "report_claim_templates": REVIEWER,
    "supplemental_fact_templates": (
        REVIEWER + "; Codex gate-clean claim-governance reconciliation reviewer"
    ),
    "standing_claim_surface": (
        "Codex P6c plan-and-code reviewer; Codex P7 plan-and-code reviewer; "
        "Codex P8 plan-and-code reviewer; Codex 4g holistic corrective plan-and-code reviewer; "
        "Codex master-integration reviewer; Codex 4h plan-and-code reviewer; "
        "Codex Slice 1d C3 plan-and-code reviewer; "
        "Codex claim-governance reconciliation reviewer; "
        "Codex Phase R Cluster B claim-governance reconciliation reviewer; "
        "Codex Phase R 1b Cluster A claim-governance reconciliation reviewer; "
        "Codex Phase R 1b Cluster B claim-governance reconciliation reviewer; "
        "Codex Phase R 1c Cluster A claim-governance reconciliation reviewer; "
        "Codex Phase R 1c Cluster B claim-governance reconciliation reviewer; "
        "Codex gate-clean claim-governance reconciliation reviewer; "
        "Codex doc-drift claim-governance reconciliation reviewer"
    ),
}
EVIDENCE = {
    "r14_matrix": (
        "crates/grax-query/src/capability.rs",
        "plan/v1/6b/benchmark-manifest.md",
        "plan/v1/6b/benchmark-surface-schema.md",
    ),
    "report_claim_templates": (
        "crates/grax-query/src/capability.rs",
        "plan/v1/6b/benchmark-surface-schema.md",
        "plan/v1/6b/phase-6b-slice-4-sub-slices.md",
    ),
    "supplemental_fact_templates": (
        "bench/README.md",
        "plan/v1/6b/benchmark-manifest.md",
        "plan/v1/6b/phase-6b-slice-4-sub-slices.md",
        "plan/rocksdb/phases/R/stories/8j-p1-reader-compatibility-and-report-ids.md",
    ),
    "standing_claim_surface": (
        "crates/grax-query/src/capability.rs",
        "docs/neo4j-comparison-findings.md",
        "plan/02-design-decisions.md",
        "plan/v1/6b/benchmark-manifest.md",
        "plan/v1/6b/benchmark-surface-schema.md",
        "plan/v1/6b/evidence/4e-r15/R15_diagnostic_partial_run-554a80d.md",
        "plan/v1/6b/stories/4f-division.md",
        "plan/v1/6b/stories/4d-holistic-r19-closure.md",
        "plan/v1/6b/stories/4d-s03-ordinary-semantic-durable-parity.md",
        "plan/v1/6b/stories/4d-s04-controlled-terminal-and-rollback-parity.md",
        "plan/v1/6b/stories/4e-pF-owner-directed-closeout.md",
        "plan/v2/01/stories/s3c-a-division.md",
        "plan/v2/01/stories/s3c-b-division.md",
        "plan/v1/6b/stories/4h-division.md",
        "plan/v1/6b/stories/4h-p1-claim-surface-closure.md",
        "plan/rocksdb/phases/0/stories/1d-c3-slice1-provenance-parity-validator.md",
        "plan/rocksdb/phases/0/evidence/1d-slice1-provenance-parity-validator.md",
        "plan/rocksdb/MIGRATION.md",
        "plan/rocksdb/phases/R/stories/1a-cB-redb-read-adapter.md",
        "plan/rocksdb/phases/R/stories/1b-cA-owned-snapshot-traversal.md",
        "plan/rocksdb/phases/R/stories/1b-cB-bounded-adjacency-traversal.md",
        "plan/rocksdb/phases/R/stories/1c-cA-selected-write-session-terminals.md",
        "plan/rocksdb/phases/R/stories/1c-cB-nodes-point-mutation.md",
    ),
}


class AuditError(ValueError):
    pass


def canonical_bytes(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            + "\n").encode("ascii")


def digest(value):
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def bounded_json(path, maximum):
    try:
        with path.open("rb") as handle:
            raw = handle.read(maximum + 1)
    except OSError as error:
        raise AuditError("required audit authority is unreadable") from error
    if not raw or len(raw) > maximum:
        raise AuditError("required audit authority is empty or oversized")
    try:
        return json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise AuditError("required audit authority is not valid JSON") from error


def bounded_canonical_audit(path):
    try:
        with path.open("rb") as handle:
            raw = handle.read(MAX_AUDIT_BYTES + 1)
    except OSError as error:
        raise AuditError("claim-surface audit is unreadable") from error
    if not raw or len(raw) > MAX_AUDIT_BYTES:
        raise AuditError("claim-surface audit is empty or oversized")
    try:
        document = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise AuditError("claim-surface audit is not valid JSON") from error
    if canonical_bytes(document) != raw:
        raise AuditError("claim-surface audit is not canonical")
    return document


def _validate_evidence_files(root):
    for relative in sorted({path for paths in EVIDENCE.values() for path in paths}):
        path = root / relative
        try:
            with path.open("rb") as handle:
                raw = handle.read(MAX_EVIDENCE_BYTES + 1)
        except OSError as error:
            raise AuditError("registered audit evidence is unreadable") from error
        if not raw or len(raw) > MAX_EVIDENCE_BYTES:
            raise AuditError("registered audit evidence is empty or oversized")
        try:
            raw.decode("utf-8")
        except UnicodeDecodeError as error:
            raise AuditError("registered audit evidence is not UTF-8") from error


def _matrix_statuses(matrix):
    return {
        entry["id"]: dict((pair["key"], pair["value"]) for pair in entry["metadata"])["status"]
        for entry in matrix
    }


def subject_payloads(root, matrix, inventory, decisions):
    _validate_evidence_files(root)
    validate_capability_matrix(matrix)
    if inventory.get("reviewer") != decisions.get("reviewer"):
        raise AuditError("standing claim reviewer attribution disagrees")
    claim_sweep.validate_standing_gate(
        root, inventory, decisions, _matrix_statuses(matrix))
    return {
        "r14_matrix": matrix,
        "report_claim_templates": {
            key: CLAIM_TEMPLATES[key] for key in sorted(CLAIM_TEMPLATES)
        },
        "supplemental_fact_templates": {
            key: SUPPLEMENTAL_FACTS[key] for key in sorted(SUPPLEMENTAL_FACTS)
        },
        "standing_claim_surface": {
            "decisions": decisions,
            "inventory": inventory,
        },
    }


def _attestation(subject, content_sha256, reviewer, evidence):
    return digest({
        "subject": subject,
        "content_sha256": content_sha256,
        "reviewer": reviewer,
        "evidence": evidence,
    })


def build_audit(payloads):
    if set(payloads) != set(SUBJECTS):
        raise AuditError("audit subject payloads are incomplete")
    subjects = []
    for subject in SUBJECTS:
        content_sha256 = digest(payloads[subject])
        evidence = list(EVIDENCE[subject])
        subjects.append({
            "subject": subject,
            "content_sha256": content_sha256,
            "reviewer": REVIEWERS[subject],
            "evidence": evidence,
            "attestation_sha256": _attestation(
                subject, content_sha256, REVIEWERS[subject], evidence),
        })
    return {"schema_version": SCHEMA_VERSION, "kind": AUDIT_KIND, "subjects": subjects}


def validate_audit(document, payloads):
    if not isinstance(document, dict) or set(document) != {
            "schema_version", "kind", "subjects"} \
            or type(document["schema_version"]) is not int \
            or document["schema_version"] != SCHEMA_VERSION \
            or document["kind"] != AUDIT_KIND \
            or not isinstance(document["subjects"], list):
        raise AuditError("claim-surface audit envelope is malformed")
    if [entry.get("subject") if isinstance(entry, dict) else None
            for entry in document["subjects"]] != list(SUBJECTS):
        raise AuditError("claim-surface audit subjects are missing, duplicate, or unordered")
    expected = build_audit(payloads)
    for actual, wanted in zip(document["subjects"], expected["subjects"]):
        if not isinstance(actual, dict) or set(actual) != set(wanted):
            raise AuditError("claim-surface audit subject fields are not exact")
        if actual["reviewer"] != REVIEWERS[actual["subject"]] \
                or not actual["reviewer"].strip():
            raise AuditError("claim-surface audit reviewer is missing or unrecognized")
        if actual["evidence"] != list(EVIDENCE[actual["subject"]]):
            raise AuditError("claim-surface audit evidence is missing or unrecognized")
        if actual["content_sha256"] != wanted["content_sha256"]:
            raise AuditError("claim-surface audit content hash is stale")
        if actual["attestation_sha256"] != wanted["attestation_sha256"]:
            raise AuditError("claim-surface audit attestation is stale")
    return document


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--matrix", type=Path, required=True)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--decisions", type=Path, required=True)
    parser.add_argument("--audit", type=Path, required=True)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    try:
        root = args.root.resolve()
        payloads = subject_payloads(
            root,
            bounded_json(args.matrix, 64 * 1024),
            bounded_json(args.inventory, claim_sweep.MAX_STANDING_BYTES),
            bounded_json(args.decisions, claim_sweep.MAX_DECISIONS_BYTES),
        )
        expected = build_audit(payloads)
        if args.check:
            validate_audit(bounded_canonical_audit(args.audit), payloads)
        else:
            if len(canonical_bytes(expected)) > MAX_AUDIT_BYTES:
                raise AuditError("claim-surface audit output is oversized")
            atomic_write(args.audit, expected)
            validate_audit(bounded_canonical_audit(args.audit), payloads)
    except (ArtifactError, AuditError, claim_sweep.SweepError, OSError, ValueError) as error:
        print(f"claim-surface audit failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
