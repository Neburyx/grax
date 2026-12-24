#!/usr/bin/env python3
"""Render and seal one validated benchmark artifact.

This module deliberately performs no benchmark-result aggregation. JSON is the canonical model;
Markdown is a deterministic projection of it, and the seal binds the exact bytes of both.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sys
import tempfile
from pathlib import Path

from report_artifact import (
    ArtifactError,
    atomic_write,
    read_bytes,
    read_json,
    validate_publication,
)
from report_surface import METRIC_UNITS, SCHEMA_VERSION

SEAL_KIND = "benchmark_report_seal"


def canonical_json(document):
    return (json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            + "\n").encode("ascii")


def _cell(value):
    return str(value).replace("\\", "\\\\").replace("|", "\\|").replace("\n", " ")


def _number(value):
    if type(value) is int:
        return str(value)
    if not math.isfinite(value):
        raise ArtifactError("a non-finite number reached the Markdown projection")
    return format(value, ".12g")


def render_markdown(document):
    lines = [
        "# Grax benchmark report",
        "",
        "The output names no storage engine and is not for comparisons or published figures.",
        "",
        "Generated from the sealed structured artifact. Measurement placeholders are forbidden.",
        "",
        "## Measurements",
        "",
        "| cell | tuple | qualifiers | metric | value | unit |",
        "|---|---|---|---|---:|---|",
    ]
    for row in document["rows"]:
        lines.append("| {} | `{}` | `{}` | {} | {} | {} |".format(
            _cell(row["cell_id"]),
            _cell(json.dumps(row["tuple"], sort_keys=True, separators=(",", ":"))),
            _cell(json.dumps(row["qualifiers"], sort_keys=True, separators=(",", ":"))),
            _cell(row["metric_id"]),
            _number(row["value"]),
            _cell(METRIC_UNITS[row["metric_id"]]),
        ))

    lines.extend([
        "",
        "## Adjacency evidence",
        "",
        "| cell | candidate | metric | reported value | unit | valid repetitions |",
        "|---|---|---|---:|---|---:|",
    ])
    for candidate in document["adjacency_candidates"]:
        valid = sum(1 for repetition in candidate["repetitions"] if repetition["valid"])
        lines.append("| {} | {} | {} | {} | {} | {} |".format(
            _cell(candidate["cell_id"]),
            _cell(candidate["candidate_kind"]),
            _cell(candidate["metric_id"]),
            _number(candidate["reported_value"]),
            _cell(METRIC_UNITS[candidate["metric_id"]]),
            valid,
        ))

    lines.extend([
        "",
        "## Unclaimed publishable cells",
        "",
        "| cell | qualifiers | readiness | qualification |",
        "|---|---|---|---|",
    ])
    for entry in document["producer_readiness"]:
        if entry["state"] == "ready":
            continue
        qualification = entry["qualification"] or "producer not ready; no value published"
        lines.append("| {} | `{}` | {} | {} |".format(
            _cell(entry["cell_id"]),
            _cell(json.dumps(entry["qualifiers"], sort_keys=True, separators=(",", ":"))),
            _cell(entry["state"]),
            _cell(qualification),
        ))

    lines.extend([
        "",
        "## Typed complement",
        "",
        "| cell | reason |",
        "|---|---|",
    ])
    for entry in document["excluded_cells"]:
        lines.append("| {} | {} |".format(
            _cell(entry["cell_id"]), _cell(entry["exclusion_reason"])))

    lines.extend([
        "",
        "## Matrix-derived capability claims",
        "",
        "| capability | status | claim |",
        "|---|---|---|",
    ])
    for claim in document["claims"]:
        lines.append("| {} | {} | {} |".format(
            _cell(claim["capability_id"]), _cell(claim["status"]), _cell(claim["text"])))

    guidance = document["guidance"]
    lines.extend([
        "",
        "## Compatibility and chunking guidance",
        "",
        f"- `{guidance['limits_capability_id']}`: `max_unwind_list_len = "
        f"{guidance['max_unwind_list_len']:,}`, `max_rows = {guidance['max_rows']:,}`.",
        f"- Byte admission: {_cell(guidance['byte_admission'])}.",
        f"- Input cardinality: {_cell(guidance['empty_and_scalar'])}.",
        f"- HTTP caps: {guidance['http_request_bytes'] // 2**20} MiB request / "
        f"{guidance['http_response_bytes'] // 2**20} MiB response.",
        f"- Chunking: {_cell(guidance['chunking'])}.",
        "- Explicitly not promised: {}.".format(
            ", ".join(_cell(value) for value in guidance["explicit_exclusions"])),
    ])

    for section in ("load", "storage", "parity"):
        lines.extend([
            "",
            f"## {section.title()} inventory",
            "",
            "| fact | value | unit | note |",
            "|---|---:|---|---|",
        ])
        for entry in document["supplemental"]:
            if entry["section"] != section:
                continue
            if entry["render_template"] != "number_or_dash":
                raise ArtifactError("supplemental rendering template is not registered")
            value = "-" if entry["value"] is None else _number(entry["value"])
            lines.append("| {} | {} | {} | {} |".format(
                _cell(entry["label"]), value, _cell(entry["unit"] or ""),
                _cell(entry["note"] or "")))
    return "\n".join(lines) + "\n"


def _digest(payload):
    return hashlib.sha256(payload).hexdigest()


def build_seal(json_bytes, markdown_bytes):
    return {
        "schema_version": SCHEMA_VERSION,
        "kind": SEAL_KIND,
        "json_sha256": _digest(json_bytes),
        "markdown_sha256": _digest(markdown_bytes),
    }


def validate_seal(json_path, markdown_path, seal_path):
    json_bytes = read_bytes(json_path)
    markdown_bytes = read_bytes(markdown_path)
    canonical = validate_publication(json.loads(json_bytes))
    if canonical_json(canonical) != json_bytes:
        raise ArtifactError("sealed JSON is not canonical")
    if render_markdown(canonical).encode("utf-8") != markdown_bytes:
        raise ArtifactError("Markdown is not the exact artifact projection")
    seal = read_json(seal_path)
    expected = build_seal(json_bytes, markdown_bytes)
    if not isinstance(seal, dict) or set(seal) != set(expected) \
            or type(seal["schema_version"]) is not int \
            or seal["schema_version"] != SCHEMA_VERSION \
            or seal["kind"] != SEAL_KIND \
            or not isinstance(seal["json_sha256"], str) \
            or not isinstance(seal["markdown_sha256"], str) \
            or seal != expected:
        raise ArtifactError("report seal is stale or malformed")
    return canonical


def _stage(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        return Path(name)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise


def publish(artifact_path, json_path, markdown_path, seal_path):
    finals = (json_path, markdown_path, seal_path)
    if artifact_path in finals or len(set(finals)) != len(finals):
        raise ArtifactError("artifact and publication output paths must be distinct")
    # Remove the previous publication marker and both bound outputs before touching untrusted input:
    # invalid input must never leave a stale prior report looking current.
    for path in finals:
        path.unlink(missing_ok=True)
    canonical = validate_publication(read_json(artifact_path))
    json_bytes = canonical_json(canonical)
    markdown_bytes = render_markdown(canonical).encode("utf-8")
    seal_bytes = canonical_json(build_seal(json_bytes, markdown_bytes))
    staged = []
    try:
        for path, payload in (
            (json_path, json_bytes),
            (markdown_path, markdown_bytes),
            (seal_path, seal_bytes),
        ):
            staged.append(_stage(path, payload))
        if json.loads(staged[0].read_bytes()) != canonical:
            raise ArtifactError("staged JSON changed before publication")
        if staged[1].read_bytes() != markdown_bytes:
            raise ArtifactError("staged Markdown changed before publication")
        if json.loads(staged[2].read_bytes()) != build_seal(json_bytes, markdown_bytes):
            raise ArtifactError("staged seal changed before publication")
        os.replace(staged[0], json_path)
        os.replace(staged[1], markdown_path)
        # The seal is the publication marker and is always installed last.
        os.replace(staged[2], seal_path)
        validate_seal(json_path, markdown_path, seal_path)
    except BaseException:
        for path in staged:
            path.unlink(missing_ok=True)
        for path in finals:
            path.unlink(missing_ok=True)
        raise
    return canonical


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--artifact", type=Path)
    parser.add_argument("--json-out", type=Path, required=True)
    parser.add_argument("--markdown-out", type=Path, required=True)
    parser.add_argument("--seal-out", type=Path, required=True)
    parser.add_argument("--validate-seal", action="store_true")
    args = parser.parse_args()
    try:
        if args.validate_seal:
            validate_seal(args.json_out, args.markdown_out, args.seal_out)
        elif args.artifact is None:
            raise ArtifactError("--artifact is required when publishing")
        else:
            publish(args.artifact, args.json_out, args.markdown_out, args.seal_out)
    except (ArtifactError, OSError, ValueError, json.JSONDecodeError) as error:
        print(f"benchmark report rejected: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
