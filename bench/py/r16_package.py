#!/usr/bin/env python3
"""Verify and package one authoritative dedicated-host R16 run.

The output names no storage engine and is not for comparisons or published figures.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import math
from pathlib import Path

import r16_accept
import r16_evidence
import r16_parity
import r16_worktree

MAX_JSON = 4 * 1024 * 1024
MAX_HANDOFF = 8 * 1024 * 1024
MAX_TRANSCRIPT = 4 * 1024 * 1024
MAX_PACKAGE = 32 * 1024 * 1024
FORBIDDEN = (b"graxbench123", b"NEO4J_AUTH", b"authorization:", b"--password")
RECOVERY_UNCHANGED_SOURCES = {
    "bench/py/graxbench_spec.py", "bench/py/run_bolt.py", "bench/py/r16_capture.py",
    "bench/py/r16_ledger.py", "bench/py/r16_isolation.py", "bench/py/r16_parity.py",
    "bench/py/r16_evidence.py", "bench/py/r16_accept.py",
}
RECOVERY_CHANGED_ALLOWLIST = {
    "bench/py/r16_neo4j_provenance.py", "bench/py/r16_resume.py",
    "bench/py/r16_package.py", "bench/resume-r16-authoritative.sh",
    "bench/graxbench/tests/phase6b_r16_evidence.rs",
    "bench/graxbench/tests/phase6b_r16_resume.rs",
    "bench/graxbench/tests/phase6b_r16_package.rs",
    "crates/grax-cli/tests/terminal_shell.rs",
    "plan/v1/6b/stories/4f-pO-r16-bolt-resume.md",
    "plan/v1/6b/stories/4f-pP-r16-state-attested-resume.md",
    "plan/v1/6b/stories/4f-division.md",
}
RECOVERY_BOUNDARY_PROOF = {
    "ledger_prefix_events": 14,
    "post_boundary_outputs_absent": True,
    "preserved_artifact_count": 14,
    "release_binaries_verified": ["grax-serve", "grax-write"],
    "unchanged_source_count": 8,
    "live_store_verified": True,
    "provenance_preview_verified": True,
}
JSON_INPUTS = {
    "R16_grax_embedded.json", "R16_grax_http.json", "R16_neo4j_bolt.json",
    "R16_grax_embedded_capture.json", "R16_grax_http_capture.json",
    "R16_neo4j_bolt_capture.json", "R16_grax_embedded_plan.json", "R16_grax_http_plan.json",
    "R16_isolation.json", "R16_plan_and_parity.json",
    "R16_neo4j_provenance.json", "R16_embedded_resource.json", "R16_http_resource.json",
    "R16_health.json", "R16_validated_cells.json", "R16_acceptance_handoff.json",
    "R16_embedded_reload.json", "R16_http_reload.json", "R16_bolt_reload.json",
}
SOURCE_ALIASES = {"R16_common_provenance.json": "R15_common_provenance.json",
                  "R16_health.json": "R15_health.json"}
JSON_INPUTS |= set(SOURCE_ALIASES)


class PackageError(ValueError):
    pass


def checked_path(path: Path, *, missing_final: bool = False) -> Path:
    """Return an absolute lexical path after rejecting every symlink component."""
    absolute = Path(os.path.abspath(path))
    current = Path(absolute.anchor)
    for index, part in enumerate(absolute.parts[1:]):
        current /= part
        final = index == len(absolute.parts) - 2
        if current.is_symlink():
            raise PackageError("R16 package paths must not contain symlink components")
        if not current.exists() and not (missing_final and final):
            raise PackageError("R16 package path component does not exist")
    return absolute


def read_bytes(path: Path, limit: int) -> bytes:
    path = checked_path(path)
    if not path.is_file():
        raise PackageError("R16 package input must be a regular non-symlink file")
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if not raw or len(raw) > limit:
        raise PackageError("R16 package input is empty or oversized")
    lowered = raw.lower()
    if any(secret.lower() in lowered for secret in FORBIDDEN):
        raise PackageError("R16 package input contains forbidden credential material")
    return raw


def document(raw: bytes) -> object:
    try:
        return json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PackageError("R16 package JSON input is malformed") from error


def canonical(value: object) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def finite_number(value: object, *, positive: bool = True) -> bool:
    return type(value) in (int, float) and math.isfinite(value) \
        and (value > 0 if positive else value >= 0)


# RD-014 one-release result-field aliases, canonical name first (Phase R Slice 8j).
RESULT_FIELD_ALIASES = (("store_logical_bytes", "redb_stored_bytes"),
                        ("store_physical_bytes", "store_file_bytes"))
MEMORY_CACHE_ALIAS = ("store_cache_mib", "redb_cache_mib")


def resolve_alias(document: dict, canonical: str, legacy: str, context: str) -> object:
    """One fact under its canonical name, its legacy name, or both with the identical value."""
    present = [document[name] for name in (canonical, legacy) if name in document]
    if not present:
        raise PackageError(f"{context} lacks {canonical}")
    # Type identity too: 1 == 1.0 == True in Python.
    if len(present) == 2 and (type(present[0]) is not type(present[1])
                              or present[0] != present[1]):
        raise PackageError(f"{context} {canonical} and {legacy} disagree")
    return present[0]


def validate_reload(value: object, engine: str) -> None:
    frozen_spec = {"nodes": 10_000_000, "edges": 40_000_000, "edges_per_node": 4}
    if not isinstance(value, dict) or value.get("engine") != engine \
            or value.get("phase") != "load" or value.get("phases") != "all" \
            or value.get("batch") != 10_000 or value.get("verified") != {
                "nodes": 10_000_000, "edges": 40_000_000}:
        raise PackageError("R16 reload identity or verified counts are not frozen")
    spec = value.get("spec")
    if engine == "grax":
        expected = {"engine", "phase", "node_mode", "phases", "edge_mode", "spec",
                    "batch", "edge_batch", "write_caps", "memory", "node_secs",
                    "index_secs", "edge_secs", "id_recovery_secs", "total_secs",
                    "node_rate_per_sec", "edge_rate_per_sec", "stored_bytes_per_element",
                    "verified"}
        aliased = {name for pair in RESULT_FIELD_ALIASES for name in pair}
        if not expected <= set(value) <= expected | aliased:
            raise PackageError("R16 Grax reload mode, caps, or Spec::FULL shape is not exact")
        resolved = {canonical: resolve_alias(value, canonical, legacy, "R16 Grax reload")
                    for canonical, legacy in RESULT_FIELD_ALIASES}
        memory = value["memory"]
        if not isinstance(memory, dict) or memory.get("ceiling_mib") != 11_264 \
                or not set(memory) - {"ceiling_mib"} \
                or not set(memory) - {"ceiling_mib"} <= set(MEMORY_CACHE_ALIAS) \
                or resolve_alias(memory, *MEMORY_CACHE_ALIAS, "R16 Grax reload memory") != 4_096:
            raise PackageError("R16 Grax reload mode, caps, or Spec::FULL shape is not exact")
        if value["node_mode"] != "batch" \
                or value["edge_mode"] != "ingest-batch (no query-language path exists)" \
                or value["edge_batch"] != 10_000 \
                or value["write_caps"] != {"max_mutations": 16_000_000,
                                           "max_write_mib": 2_048} \
                or spec != {**frozen_spec, "seed": "0x5eed123456789abc"}:
            raise PackageError("R16 Grax reload mode, caps, or Spec::FULL shape is not exact")
        positive = ("node_secs", "index_secs", "edge_secs", "total_secs",
                    "node_rate_per_sec", "edge_rate_per_sec", "stored_bytes_per_element")
        if any(not finite_number(value[name]) for name in positive) \
                or any(not finite_number(fact) for fact in resolved.values()) \
                or not finite_number(value["id_recovery_secs"], positive=False):
            raise PackageError("R16 Grax reload measurements are invalid")
    else:
        expected = {"engine", "phase", "node_mode", "edge_mode", "phases", "spec",
                    "batch", "node_secs", "index_secs", "edge_secs", "total_secs",
                    "node_rate_per_sec", "edge_rate_per_sec", "store_bytes", "tx_log_bytes",
                    "verified"}
        if set(value) != expected or value["node_mode"] != "unwind" \
                or value["edge_mode"] != "unwind-key" or spec != frozen_spec:
            raise PackageError("R16 Neo4j reload mode or frozen dataset shape is not exact")
        positive = ("node_secs", "index_secs", "edge_secs", "total_secs",
                    "node_rate_per_sec", "edge_rate_per_sec", "store_bytes")
        if any(not finite_number(value[name]) for name in positive) \
                or not finite_number(value["tx_log_bytes"], positive=False):
            raise PackageError("R16 Neo4j reload measurements are invalid")


def current_commit(repo: Path) -> str:
    repo = checked_path(repo)
    if not repo.is_dir():
        raise PackageError("repository root is not a directory")
    try:
        return r16_worktree.validate(repo)
    except r16_worktree.WorktreeError as error:
        raise PackageError(str(error)) from error


def validate_recovery_checkouts(producer_root: Path, recovery_root: Path,
                                lineage: dict[str, object]) -> None:
    unchanged = lineage["unchanged_source_sha256"]
    for name in RECOVERY_UNCHANGED_SOURCES:
        paths = [checked_path(root / name) for root in (producer_root, recovery_root)]
        if any(not path.is_file() for path in paths):
            raise PackageError("R16 recovery source is not a regular file")
        producer, recovery = (path.read_bytes() for path in paths)
        if not producer or len(producer) > MAX_JSON or not recovery or len(recovery) > MAX_JSON:
            raise PackageError("R16 recovery source is empty or oversized")
        if producer != recovery or sha(producer) != unchanged[name]:
            raise PackageError("R16 recovery source changed after preflight")
    try:
        ancestor = subprocess.run(
            ["git", "-C", str(recovery_root), "merge-base", "--is-ancestor",
             str(lineage["producer_commit"]), str(lineage["recovery_commit"])],
            capture_output=True, timeout=30)
        result = subprocess.run(
            ["git", "-C", str(recovery_root), "diff", "--name-only",
             f"{lineage['producer_commit']}..{lineage['recovery_commit']}"],
            capture_output=True, check=True, timeout=30)
    except (OSError, subprocess.SubprocessError) as error:
        raise PackageError("cannot replay R16 recovery source lineage") from error
    if ancestor.returncode != 0 or ancestor.stdout or ancestor.stderr \
            or result.stderr or len(result.stdout) > 128 * 1024:
        raise PackageError("R16 recovery source lineage output is invalid")
    try:
        changed = set(filter(None, result.stdout.decode().splitlines()))
    except UnicodeDecodeError as error:
        raise PackageError("R16 recovery source lineage is not UTF-8") from error
    if not changed or not changed.issubset(RECOVERY_CHANGED_ALLOWLIST):
        raise PackageError("R16 recovery source lineage escapes its allowlist")


def validate_transcript(raw: bytes, commit: str) -> None:
    try:
        lines = raw.decode().splitlines()
    except UnicodeDecodeError as error:
        raise PackageError("R16 transcript is not UTF-8") from error
    markers = [
        f"R16_AUTHORITATIVE_BEGIN commit={commit}",
        f"R16_GATE_OK commit={commit}",
        f"R16_HARNESS_OK commit={commit}",
        f"R16_AUTHORITATIVE_COMPLETE commit={commit}",
    ]
    positions = []
    for marker in markers:
        found = [index for index, line in enumerate(lines) if line == marker]
        if len(found) != 1:
            raise PackageError("R16 transcript completion markers are missing or duplicated")
        positions.append(found[0])
    if positions != sorted(positions):
        raise PackageError("R16 transcript completion markers are reordered")


def validate_recovery_transcript(raw: bytes, producer_commit: str,
                                 recovery_commit: str) -> None:
    try:
        lines = raw.decode().splitlines()
    except UnicodeDecodeError as error:
        raise PackageError("R16 recovery transcript is not UTF-8") from error
    markers = [
        f"R16_RECOVERY_BEGIN producer_commit={producer_commit} recovery_commit={recovery_commit}",
        f"R16_RECOVERY_GATE_OK recovery_commit={recovery_commit}",
        f"R16_RECOVERY_PREFLIGHT_OK producer_commit={producer_commit}",
        f"R16_RECOVERY_HARNESS_OK producer_commit={producer_commit}",
        f"R16_RECOVERY_COMPLETE producer_commit={producer_commit} recovery_commit={recovery_commit}",
    ]
    positions = []
    for marker in markers:
        found = [index for index, line in enumerate(lines) if line == marker]
        if len(found) != 1:
            raise PackageError("R16 recovery transcript markers are missing or duplicated")
        positions.append(found[0])
    if positions != sorted(positions):
        raise PackageError("R16 recovery transcript markers are reordered")
    if any(line.startswith("R16_AUTHORITATIVE_") or line.startswith("R16_GATE_OK ")
           or line.startswith("R16_HARNESS_OK ") for line in lines):
        raise PackageError("R16 recovery transcript fabricates original-run markers")


def validate_lineage(lineage: object, raws: dict[str, bytes],
                     producer_commit: str, recovery_commit: str,
                     final_isolation: object) -> None:
    expected = {"schema_version", "kind", "run_id", "producer_commit", "recovery_commit",
                "resume_after", "boundary_proof", "preserved_sha256",
                "ledger_prefix", "unchanged_source_sha256", "live_neo4j",
                "neo4j_provenance_preview_sha256"}
    if not isinstance(lineage, dict) or set(lineage) != expected \
            or lineage["schema_version"] != 2 \
            or lineage["kind"] != "r16_bolt_resume_lineage" \
            or lineage["producer_commit"] != producer_commit \
            or lineage["recovery_commit"] != recovery_commit \
            or lineage["resume_after"] != "fresh_reload_bolt" \
            or lineage["boundary_proof"] != RECOVERY_BOUNDARY_PROOF:
        raise PackageError("R16 recovery lineage identity is invalid")
    prefix = lineage["ledger_prefix"]
    if not isinstance(prefix, dict) or not isinstance(prefix.get("events"), list) \
            or len(prefix["events"]) != 14 \
            or prefix.get("run_id") != lineage["run_id"] \
            or prefix["events"][-1].get("kind") != "fresh_reload_bolt" \
            or not isinstance(final_isolation, dict) \
            or final_isolation.get("events", [])[:14] != prefix["events"]:
        raise PackageError("R16 recovery ledger prefix is invalid or was not preserved")
    preserved = lineage["preserved_sha256"]
    if not isinstance(preserved, dict) or set(preserved) != {
            "R15_common_provenance.json", "R15_health.json", "R16_isolation.json",
            "R16_grax_embedded.json", "R16_grax_http.json",
            "R16_grax_embedded_capture.json", "R16_grax_http_capture.json",
            "R16_grax_embedded_plan.json", "R16_grax_http_plan.json",
            "R16_embedded_resource.json", "R16_http_resource.json",
            "R16_embedded_reload.json", "R16_http_reload.json", "R16_bolt_reload.json"}:
        raise PackageError("R16 recovery preserved-artifact set is not exact")
    aliases = {"R15_common_provenance.json": "R16_common_provenance.json",
               "R15_health.json": "R16_health.json"}
    for name, expected_digest in preserved.items():
        if not isinstance(expected_digest, str) or len(expected_digest) != 64 \
                or any(character not in "0123456789abcdef" for character in expected_digest):
            raise PackageError("R16 recovery preserved-artifact digest is malformed")
        if name == "R16_isolation.json":
            if expected_digest != sha(canonical(prefix)):
                raise PackageError("R16 recovery prefix digest is inconsistent")
        elif expected_digest != sha(raws[aliases.get(name, name)]):
            raise PackageError("R16 recovery reused artifact changed after preflight")
    unchanged = lineage["unchanged_source_sha256"]
    if not isinstance(unchanged, dict) or set(unchanged) != RECOVERY_UNCHANGED_SOURCES \
            or any(not isinstance(name, str) or not isinstance(value, str) or len(value) != 64
                   or any(character not in "0123456789abcdef" for character in value)
                   for name, value in unchanged.items()):
        raise PackageError("R16 recovery unchanged-source binding is malformed")
    live = lineage["live_neo4j"]
    if live != {"nodes": 10_000_000, "edges": 40_000_000, "reserved_anchors": 0,
                "reserved_relationships": 0, "person_key_online": True,
                "sampled_nodes": 3, "sampled_relationships": 8,
                "container_mounts_verified": True}:
        raise PackageError("R16 recovery live-store preflight is not exact")
    if lineage["neo4j_provenance_preview_sha256"] != sha(
            raws["R16_neo4j_provenance.json"]):
        raise PackageError("R16 recovery Neo4j provenance changed after preflight")


def verify(results: Path, transcript_path: Path, commit: str, *,
           lineage_path: Path | None = None,
           recovery_commit: str | None = None) -> tuple[dict[str, bytes], bytes, str]:
    results = checked_path(results)
    if not results.is_dir():
        raise PackageError("R16 results path is not a directory")
    raws = {name: read_bytes(results / SOURCE_ALIASES.get(name, name),
                             MAX_HANDOFF if name == "R16_acceptance_handoff.json" else MAX_JSON)
            for name in JSON_INPUTS}
    docs = {name: document(raw) for name, raw in raws.items()}
    transcript = read_bytes(transcript_path, MAX_TRANSCRIPT)
    recovery = lineage_path is not None or recovery_commit is not None
    if recovery != all((lineage_path is not None, recovery_commit is not None)):
        raise PackageError("R16 recovery packaging arguments must be supplied together")
    if recovery:
        validate_recovery_transcript(transcript, commit, recovery_commit)
    else:
        validate_transcript(transcript, commit)
    common = docs["R16_common_provenance.json"]
    if not isinstance(common, dict) or common.get("commit_id") != commit:
        raise PackageError("R16 provenance is not bound to the reviewed commit")
    isolation = docs["R16_isolation.json"]
    if recovery:
        lineage_raw = read_bytes(lineage_path, MAX_JSON)
        validate_lineage(document(lineage_raw), raws, commit, recovery_commit,
                         isolation)
        raws["R16_resume_lineage.json"] = lineage_raw
    validate_reload(docs["R16_embedded_reload.json"], "grax")
    validate_reload(docs["R16_http_reload.json"], "grax")
    validate_reload(docs["R16_bolt_reload.json"], "neo4j")
    captures = {cell: docs[f"R16_{name}_capture.json"] for cell, name in (
        ("embedded", "grax_embedded"), ("http", "grax_http"), ("bolt", "neo4j_bolt"))}
    plans = {cell: docs[f"R16_grax_{cell}_plan.json"] for cell in ("embedded", "http")}
    parity_digests = {"embedded_capture": sha(raws["R16_grax_embedded_capture.json"]),
                      "http_capture": sha(raws["R16_grax_http_capture.json"]),
                      "bolt_capture": sha(raws["R16_neo4j_bolt_capture.json"]),
                      "embedded_plan": sha(raws["R16_grax_embedded_plan.json"]),
                      "http_plan": sha(raws["R16_grax_http_plan.json"]),
                      "isolation": sha(raws["R16_isolation.json"])}
    regenerated_parity = r16_parity.assemble(captures, plans, isolation, parity_digests)
    if canonical(regenerated_parity) != raws["R16_plan_and_parity.json"]:
        raise PackageError("R16 parity does not regenerate byte-for-byte from packaged operands")
    reports = [docs[name] for name in (
        "R16_grax_embedded.json", "R16_grax_http.json", "R16_neo4j_bolt.json")]
    regenerated_cells = r16_evidence.assemble(
        reports, common, docs["R16_neo4j_provenance.json"], isolation, regenerated_parity,
        docs["R16_health.json"], parity_digests["isolation"], {
            "embedded": sha(raws["R16_embedded_reload.json"]),
            "http": sha(raws["R16_http_reload.json"]),
            "bolt": sha(raws["R16_bolt_reload.json"]),
        })
    if canonical(regenerated_cells) != raws["R16_validated_cells.json"]:
        raise PackageError("R16 validated cells do not regenerate from packaged producers")
    for report, resource_name in zip(reports[:2],
            ("R16_embedded_resource.json", "R16_http_resource.json")):
        envelope = report["legs"]["relationship_create"]["provenance"]["resource_envelope"]
        if docs[resource_name] != envelope["os"]:
            raise PackageError("R16 standalone resource facts are spliced from their report")
    regenerated_handoff = r16_accept.seal(
        regenerated_cells, regenerated_parity, isolation, parity_digests["isolation"],
        sha(raws["R16_validated_cells.json"]), sha(raws["R16_plan_and_parity.json"]))
    if canonical(regenerated_handoff) != raws["R16_acceptance_handoff.json"]:
        raise PackageError("R16 acceptance handoff is not a byte-for-byte validator product")
    if regenerated_handoff["producer_commit"] != commit:
        raise PackageError("R16 handoff producer commit does not match the reviewed commit")
    return raws, transcript, regenerated_handoff["run_id"]


def publish(destination: Path, raws: dict[str, bytes], transcript: bytes,
            commit: str, run_id: str, recovery_commit: str | None = None) -> None:
    destination = checked_path(destination, missing_final=True)
    if destination.exists() or not destination.parent.is_dir():
        raise PackageError("R16 package destination must be a new path under an existing parent")
    temporary = Path(tempfile.mkdtemp(prefix=f".{destination.name}.", dir=destination.parent))
    try:
        def durable_write(path: Path, raw: bytes) -> None:
            with path.open("wb") as stream:
                stream.write(raw); stream.flush(); os.fsync(stream.fileno())
        entries = []
        for source_name, raw in sorted(raws.items()):
            stem, suffix = os.path.splitext(source_name)
            target_name = f"{stem}-{commit}{suffix}"
            target = temporary / target_name
            durable_write(target, raw)
            if target.read_bytes() != raw:
                raise PackageError("R16 package copy failed byte-for-byte verification")
            entries.append((target_name, sha(raw)))
        transcript_name = f"R16_transcript-{commit}.log"
        durable_write(temporary / transcript_name, transcript)
        entries.append((transcript_name, sha(transcript)))
        manifest = {"schema_version": 2 if recovery_commit else 1,
                    "kind": "r16_recovered_authoritative_evidence_package" if recovery_commit
                    else "r16_authoritative_evidence_package",
                    "producer_commit": commit, "run_id": run_id,
                    "files": [{"name": name, "sha256": digest} for name, digest in sorted(entries)]}
        if recovery_commit:
            manifest["recovery_commit"] = recovery_commit
            manifest["recovery_basis"] = "state_attested_post_load_boundary"
        manifest_name = f"R16_package_manifest-{commit}.json"
        manifest_raw = canonical(manifest)
        durable_write(temporary / manifest_name, manifest_raw)
        entries.append((manifest_name, sha(manifest_raw)))
        sums_name = f"SHA256SUMS-{commit}.txt"
        sums = "".join(f"{digest}  {name}\n" for name, digest in sorted(entries)).encode()
        durable_write(temporary / sums_name, sums)
        if sum(path.stat().st_size for path in temporary.iterdir()) > MAX_PACKAGE:
            raise PackageError("R16 evidence package exceeds its total byte bound")
        for name, digest in entries:
            if sha((temporary / name).read_bytes()) != digest:
                raise PackageError("R16 evidence package checksum verification failed")
        temp_directory = os.open(temporary, os.O_RDONLY)
        try:
            os.fsync(temp_directory)
        finally:
            os.close(temp_directory)
        os.replace(temporary, destination)
        temporary = None
        directory = os.open(destination.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary is not None:
            shutil.rmtree(temporary)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--transcript", type=Path, required=True)
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument("--destination", type=Path, required=True)
    parser.add_argument("--resume-lineage", type=Path)
    parser.add_argument("--recovery-repo-root", type=Path)
    args = parser.parse_args()
    try:
        repo_root = checked_path(args.repo_root)
        destination = checked_path(args.destination, missing_final=True)
        required_destination = repo_root / "plan/v1/6b/evidence/4f-r16"
        if destination != required_destination:
            raise PackageError("R16 package destination is not the canonical repository path")
        commit = current_commit(repo_root)
        recovery_commit = None
        if any((args.resume_lineage, args.recovery_repo_root)):
            if not all((args.resume_lineage, args.recovery_repo_root)):
                raise PackageError("R16 recovery packaging arguments must be supplied together")
            recovery_commit = current_commit(checked_path(args.recovery_repo_root))
        raws, transcript, run_id = verify(
            args.results, args.transcript, commit, lineage_path=args.resume_lineage,
            recovery_commit=recovery_commit)
        r16_worktree.validate(repo_root, commit)
        if args.recovery_repo_root:
            recovery_root = checked_path(args.recovery_repo_root)
            r16_worktree.validate(recovery_root, recovery_commit)
            lineage = document(read_bytes(args.resume_lineage, MAX_JSON))
            validate_recovery_checkouts(repo_root, recovery_root, lineage)
        publish(destination, raws, transcript, commit, run_id, recovery_commit)
    except (OSError, UnicodeDecodeError, PackageError, ValueError) as error:
        print(f"R16 evidence packaging rejected: {error}", file=os.sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
