#!/usr/bin/env python3
"""Collect the bounded, fail-closed common provenance identity for an R15 run.

The output names no storage engine and is not for comparisons or published figures.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import secrets
import socket
import subprocess
import tempfile
from pathlib import Path

from report_artifact import ArtifactError, validate_common_identity
from r16_worktree import WorktreeError, validate as validate_worktree

MAX_BYTES = 16 * 1024
SAFE = re.compile(r"^[ -~]{1,512}$")
TOKEN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:/+@=,-]{0,511}$")


class ProvenanceError(ValueError):
    pass


def bounded_command(command: list[str], limit: int = 4096) -> str:
    try:
        result = subprocess.run(command, capture_output=True, check=True, timeout=10)
    except (OSError, subprocess.SubprocessError) as error:
        raise ProvenanceError("required provenance command failed") from error
    if result.stderr or len(result.stdout) > limit:
        raise ProvenanceError("required provenance command produced invalid output")
    try:
        value = result.stdout.decode("utf-8").strip()
    except UnicodeDecodeError as error:
        raise ProvenanceError("required provenance command output is not UTF-8") from error
    if SAFE.fullmatch(value) is None:
        raise ProvenanceError("required provenance value is empty or unsafe")
    return value


def mount_facts(storage_path: Path) -> tuple[str, str]:
    """Return facts for the filesystem containing a possibly nested storage path."""
    options = bounded_command(
        ["findmnt", "--noheadings", "--output", "OPTIONS", "--target", str(storage_path)]
    )
    fs_type = bounded_command(
        ["findmnt", "--noheadings", "--output", "FSTYPE", "--target", str(storage_path)]
    )
    return options, fs_type


def bounded_text(path: Path, limit: int = 64 * 1024) -> str:
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ProvenanceError("required host fact exceeds its bound")
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise ProvenanceError("required host fact is not UTF-8") from error


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        while chunk := stream.read(64 * 1024):
            size += len(chunk)
            digest.update(chunk)
    if size == 0:
        raise ProvenanceError("Grax artifact is empty")
    return digest.hexdigest()


def new_run_id() -> str:
    return "r15-" + secrets.token_hex(16)


def validate(identity: object) -> dict[str, object]:
    # Section 5.2's common identity is a whole-surface contract, so the shared report seam owns it;
    # only R15's own narrower run-id namespace and binary set stay here.
    try:
        validate_common_identity(identity, "grax")
    except ArtifactError as error:
        raise ProvenanceError(str(error)) from error
    if re.fullmatch(r"r15-[0-9a-f]{32}", identity["run_id"]) is None:
        raise ProvenanceError("invalid R15 run identity")
    binaries = identity["grax_artifact"]["binaries"]
    if set(binaries) != {"grax_serve_sha256", "grax_write_sha256"}:
        raise ProvenanceError("invalid Grax binary identities")
    return identity


def atomic_write(path: Path, value: dict[str, object]) -> None:
    payload = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_BYTES or not path.parent.is_dir():
        raise ProvenanceError("provenance output is unbounded or has no parent")
    temporary = None
    try:
        descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        temporary = None
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def collect(args: argparse.Namespace) -> dict[str, object]:
    if args.nodes != 10_000_000 or args.edges_per_node != 4:
        raise ProvenanceError("R15 evidence requires the exact Spec::FULL dataset")
    if os.environ.get("GRAX_BENCH_DEDICATED_HOST") != "1":
        raise ProvenanceError("dedicated host is not acknowledged")
    medium = os.environ.get("GRAX_BENCH_STORAGE_MEDIUM", "")
    instance = os.environ.get("GRAX_BENCH_INSTANCE_TYPE", "")
    if TOKEN.fullmatch(medium) is None or TOKEN.fullmatch(instance) is None:
        raise ProvenanceError("storage medium or instance type is absent/unsafe")
    mount_options, fs_type = mount_facts(args.storage_path)
    if fs_type == "tmpfs" or medium.lower() in {"tmpfs", "unknown", "placeholder"}:
        raise ProvenanceError("storage medium is not admissible")
    try:
        commit = validate_worktree(args.repo_root)
    except WorktreeError as error:
        raise ProvenanceError("benchmark producer worktree is not clean and reviewed") from error
    cpu_info = bounded_text(Path("/proc/cpuinfo"))
    model = next((line.split(":", 1)[1].strip() for line in cpu_info.splitlines()
                  if line.startswith("model name")), platform.machine())
    model = model[:512]
    mem_info = bounded_text(Path("/proc/meminfo"))
    memory_kib = next(int(line.split()[1]) for line in mem_info.splitlines()
                      if line.startswith("MemTotal:"))
    identity = {
        "schema_version": 1,
        "commit_id": commit,
        "hostname": socket.gethostname(),
        "cpu_ram_spec": {
            "architecture": platform.machine(),
            "cpu_model": model,
            "logical_cpus": os.cpu_count(),
            "ram_bytes": memory_kib * 1024,
        },
        "toolchain": {
            "rustc": bounded_command(["rustc", "--version"]),
            "cargo": bounded_command(["cargo", "--version"]),
            "python": platform.python_version(),
        },
        "storage_medium": medium,
        "dedicated_host_ack": True,
        "storage_medium_verified": True,
        "host_equivalence": {
            "instance_type": instance,
            "kernel_version": platform.release(),
            "mount_options": mount_options,
        },
        "durability": {"grax_mode": "Immediate"},
        "dataset_config": {"nodes": 10_000_000, "edges_per_node": 4, "seed": 0x5EED_1234_5678_9ABC},
        "grax_artifact": {"commit_id": commit, "binaries": {
            "grax_write_sha256": sha256_file(args.write_artifact),
            "grax_serve_sha256": sha256_file(args.serve_artifact),
        }},
    }
    identity["run_id"] = new_run_id()
    return validate(identity)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--write-artifact", type=Path, required=True)
    parser.add_argument("--serve-artifact", type=Path, required=True)
    parser.add_argument("--storage-path", type=Path, required=True)
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument("--nodes", type=int, required=True)
    parser.add_argument("--edges-per-node", type=int, required=True)
    args = parser.parse_args()
    try:
        atomic_write(args.out, collect(args))
    except (OSError, ProvenanceError, ValueError) as error:
        args.out.unlink(missing_ok=True)
        print(f"R15 provenance rejected: {error}", file=os.sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
