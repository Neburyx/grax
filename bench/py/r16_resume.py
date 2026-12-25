#!/usr/bin/env python3
"""Attest the one safe R16 recovery point without mutating either database.

The output names no storage engine and is not for comparisons or published figures.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path
from types import SimpleNamespace

import graxbench_spec as spec
import r16_evidence
import r16_neo4j_provenance
import r16_package
import r16_parity
import r16_worktree
from r15_provenance import validate as validate_common

MAX_INPUT = 4 * 1024 * 1024
MAX_OUTPUT = 64 * 1024
RESUME_AFTER = "fresh_reload_bolt"
PRESERVED = (
    "R15_common_provenance.json", "R15_health.json", "R16_isolation.json",
    "R16_grax_embedded.json", "R16_grax_http.json",
    "R16_grax_embedded_capture.json", "R16_grax_http_capture.json",
    "R16_grax_embedded_plan.json", "R16_grax_http_plan.json",
    "R16_embedded_resource.json", "R16_http_resource.json",
    "R16_embedded_reload.json", "R16_http_reload.json", "R16_bolt_reload.json",
)
FORBIDDEN_OUTPUTS = (
    "R16_neo4j_provenance.json", "R16_neo4j_bolt.json",
    "R16_neo4j_bolt_capture.json", "R16_plan_and_parity.json",
    "R16_validated_cells.json", "R16_acceptance_handoff.json",
)
UNCHANGED_PRODUCER_FILES = (
    "bench/py/graxbench_spec.py", "bench/py/run_bolt.py", "bench/py/r16_capture.py",
    "bench/py/r16_ledger.py", "bench/py/r16_isolation.py", "bench/py/r16_parity.py",
    "bench/py/r16_evidence.py", "bench/py/r16_accept.py",
)
RECOVERY_ALLOWLIST = {
    "bench/py/r16_neo4j_provenance.py", "bench/py/r16_resume.py",
    "bench/py/r16_package.py", "bench/resume-r16-authoritative.sh",
    "bench/graxbench/tests/phase6b_r16_evidence.rs",
    "bench/graxbench/tests/phase6b_r16_resume.rs",
    "bench/graxbench/tests/phase6b_r16_package.rs",
    "crates/grax-cli/tests/terminal_shell.rs",
    "plan/v1/6b/stories/4f-pO-r16-bolt-resume.md",
    "plan/v1/6b/stories/4f-division.md",
    "plan/v1/6b/stories/4f-pP-r16-state-attested-resume.md",
}
BOUNDARY_PROOF = {
    "ledger_prefix_events": 14,
    "post_boundary_outputs_absent": True,
    "preserved_artifact_count": 14,
    "release_binaries_verified": ["grax-serve", "grax-write"],
    "unchanged_source_count": 8,
    "live_store_verified": True,
    "provenance_preview_verified": True,
}


class ResumeError(ValueError):
    pass


def raw_file(path: Path, limit: int = MAX_INPUT) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ResumeError(f"required recovery input is not a regular file: {path.name}")
    raw = path.read_bytes()
    if not raw or len(raw) > limit:
        raise ResumeError(f"required recovery input is empty or oversized: {path.name}")
    return raw


def json_file(path: Path):
    try:
        raw = raw_file(path)
        return json.loads(raw), raw
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ResumeError(f"required recovery input is malformed: {path.name}") from error


def digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def file_digest(path: Path, limit: int = 1024 * 1024 * 1024) -> str:
    if path.is_symlink() or not path.is_file():
        raise ResumeError(f"required recovery file is not regular: {path.name}")
    hasher = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        while chunk := stream.read(64 * 1024):
            size += len(chunk)
            if size > limit:
                raise ResumeError(f"required recovery file is oversized: {path.name}")
            hasher.update(chunk)
    if size == 0:
        raise ResumeError(f"required recovery file is empty: {path.name}")
    return hasher.hexdigest()


def git(repo: Path, *args: str) -> str:
    try:
        result = subprocess.run(["git", "-C", str(repo), *args], capture_output=True,
                                check=True, timeout=30)
    except (OSError, subprocess.SubprocessError) as error:
        raise ResumeError("cannot validate recovery commit lineage") from error
    if result.stderr or len(result.stdout) > 128 * 1024:
        raise ResumeError("recovery commit lineage output is invalid")
    return result.stdout.decode("utf-8")


def expected_prefix() -> list[str]:
    kinds = ["reads_and_parity_complete"]
    for cell in ("embedded", "http"):
        kinds += [f"fresh_reload_{cell}", f"anchors_created_{cell}", f"mutation_{cell}",
                  f"closed_{cell}", f"reopened_{cell}", f"captured_{cell}"]
    return kinds + [RESUME_AFTER]


def validate_prefix(ledger, run_id: str, reload_digests: dict[str, str]) -> None:
    if not isinstance(ledger, dict) or set(ledger) != {"schema_version", "run_id", "events"} \
            or ledger["schema_version"] != 1 or ledger["run_id"] != run_id \
            or not isinstance(ledger["events"], list) \
            or len(ledger["events"]) != len(expected_prefix()):
        raise ResumeError("R16 recovery ledger is not the exact post-load prefix")
    for event, kind in zip(ledger["events"], expected_prefix()):
        cell = kind.removeprefix("fresh_reload_") if kind.startswith("fresh_reload_") else None
        fields = {"kind", "run_id", "ok", "artifact_sha256"} if cell else {
            "kind", "run_id", "ok"}
        if not isinstance(event, dict) or set(event) != fields or event.get("kind") != kind \
                or event.get("run_id") != run_id or event.get("ok") is not True \
                or (cell and event.get("artifact_sha256") != reload_digests[cell]):
            raise ResumeError("R16 recovery ledger is spliced, failed, or reordered")


def validate_commits(producer_root: Path, recovery_root: Path,
                     producer_commit: str, recovery_commit: str) -> dict[str, str]:
    if producer_root == recovery_root:
        raise ResumeError("recovery requires separate producer and recovery checkouts")
    try:
        r16_worktree.validate(producer_root, producer_commit)
        r16_worktree.validate(recovery_root, recovery_commit)
    except r16_worktree.WorktreeError as error:
        raise ResumeError(str(error)) from error
    try:
        subprocess.run(["git", "-C", str(recovery_root), "merge-base", "--is-ancestor",
                        producer_commit, recovery_commit], check=True, capture_output=True, timeout=30)
    except (OSError, subprocess.SubprocessError) as error:
        raise ResumeError("producer commit is not an ancestor of the recovery commit") from error
    changed = set(filter(None, git(recovery_root, "diff", "--name-only",
                                   f"{producer_commit}..{recovery_commit}").splitlines()))
    if not changed or not changed.issubset(RECOVERY_ALLOWLIST):
        raise ResumeError("recovery commit changes files outside the recovery allowlist")
    unchanged = {}
    for name in UNCHANGED_PRODUCER_FILES:
        old = raw_file(producer_root / name)
        new = raw_file(recovery_root / name)
        if old != new:
            raise ResumeError(f"R16 producer/finalizer changed across recovery: {name}")
        unchanged[name] = digest(old)
    return unchanged


def validate_preserved(results: Path, producer_root: Path, producer_commit: str):
    documents, raws = {}, {}
    for name in PRESERVED:
        documents[name], raws[name] = json_file(results / name)
    common = validate_common(documents["R15_common_provenance.json"])
    if common["commit_id"] != producer_commit:
        raise ResumeError("preserved common provenance has the wrong producer commit")
    binaries = common["grax_artifact"]["binaries"]
    for name, key in (("grax-write", "grax_write_sha256"),
                      ("grax-serve", "grax_serve_sha256")):
        if file_digest(producer_root / "target/release" / name) != binaries[key]:
            raise ResumeError(f"preserved {name} binary does not match common provenance")
    reloads = {"embedded": "R16_embedded_reload.json", "http": "R16_http_reload.json",
               "bolt": "R16_bolt_reload.json"}
    reload_digests = {cell: digest(raws[name]) for cell, name in reloads.items()}
    r16_package.validate_reload(documents[reloads["embedded"]], "grax")
    r16_package.validate_reload(documents[reloads["http"]], "grax")
    r16_package.validate_reload(documents[reloads["bolt"]], "neo4j")
    validate_prefix(documents["R16_isolation.json"], common["run_id"], reload_digests)
    r16_evidence.supported_ids(documents["R15_health.json"])
    for cell in ("embedded", "http"):
        report = documents[f"R16_grax_{cell}.json"]
        r16_evidence.validate_cell(report, f"cell.write.r16_grax_{cell}", "grax", cell,
                                   common, None)
        if documents[f"R16_{cell}_resource.json"] != \
                report["legs"]["relationship_create"]["provenance"]["resource_envelope"]["os"]:
            raise ResumeError(f"preserved {cell} resource facts are spliced")
        r16_parity.capture(documents[f"R16_grax_{cell}_capture.json"], common["run_id"], cell)
        r16_parity.plan(documents[f"R16_grax_{cell}_plan.json"], common["run_id"], cell, cell)
    for name in FORBIDDEN_OUTPUTS:
        if (results / name).exists():
            raise ResumeError(f"post-boundary output already exists: {name}")
    return common, documents, raws, reload_digests


def validate_container_mounts(producer_root: Path, container: str) -> None:
    try:
        result = subprocess.run(
            ["docker", "inspect", container, "--format", "{{json .Mounts}}"],
            capture_output=True, check=True, timeout=30)
        state = subprocess.run(
            ["docker", "inspect", container, "--format", "{{.State.Running}}"],
            capture_output=True, check=True, timeout=30)
        mounts = json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, UnicodeDecodeError,
            json.JSONDecodeError) as error:
        raise ResumeError("cannot validate the preserved Neo4j container") from error
    if result.stderr or state.stderr or state.stdout.strip() != b"true" \
            or not isinstance(mounts, list):
        raise ResumeError("preserved Neo4j container is absent or stopped")
    expected = {"/data": producer_root / "data/neo4j/data",
                "/logs": producer_root / "data/neo4j/logs",
                "/import": producer_root / "data/neo4j/import"}
    actual = {}
    for mount in mounts:
        if isinstance(mount, dict) and mount.get("Destination") in expected \
                and mount.get("Type") == "bind" and isinstance(mount.get("Source"), str):
            actual[mount["Destination"]] = Path(mount["Source"]).resolve(strict=True)
    if actual != {destination: source.resolve(strict=True)
                  for destination, source in expected.items()}:
        raise ResumeError("Neo4j container is not mounted on the preserved producer store")


def validate_live_store(uri: str, user: str, password: str) -> dict[str, object]:
    from neo4j import GraphDatabase
    driver = GraphDatabase.driver(uri, auth=(user, password))
    session = None
    try:
        driver.verify_connectivity()
        session = driver.session(database="neo4j")
        def scalar(query, **params):
            rows = list(session.run(query, **params))
            if len(rows) != 1 or type(rows[0]["n"]) is not int:
                raise ResumeError("live Neo4j preflight returned an invalid scalar")
            return rows[0]["n"]
        nodes = scalar("MATCH (n:Person) RETURN count(n) AS n")
        all_nodes = scalar("MATCH (n) RETURN count(n) AS n")
        edges = scalar("MATCH (:Person)-[e:KNOWS]->(:Person) RETURN count(e) AS n")
        all_edges = scalar("MATCH ()-[e]->() RETURN count(e) AS n")
        anchors = scalar("MATCH (n:Person) WHERE n.key >= $lo AND n.key < $hi "
                         "RETURN count(n) AS n", lo=spec.R16_SOURCE_START,
                         hi=spec.R16_DESTINATION_START + spec.R16_ROWS)
        reserved_edges = scalar(
            "MATCH (a:Person)-[e:KNOWS]->(:Person) WHERE a.key >= $lo AND a.key < $hi "
            "RETURN count(e) AS n", lo=spec.R16_SOURCE_START,
            hi=spec.R16_SOURCE_START + spec.R16_ROWS)
        online_index = scalar(
            "SHOW INDEXES YIELD name, state, labelsOrTypes, properties "
            "WHERE name = 'person_key' AND state = 'ONLINE' "
            "AND labelsOrTypes = ['Person'] AND properties = ['key'] RETURN count(*) AS n")
        keys = [0, 1, spec.NODES - 1]
        actual_nodes = [dict(row) for row in session.run(
            "UNWIND $keys AS k MATCH (n:Person {key:k}) "
            "RETURN n.key AS key,n.name AS name,n.age AS age,n.country AS country ORDER BY key",
            keys=keys)]
        expected_nodes = [{"key": key, "name": f"p{key}", "age": spec.node_age(key),
                           "country": spec.node_country(key)} for key in keys]
        source_keys = [0, 1]
        actual_edges = [dict(row) for row in session.run(
            "UNWIND $keys AS k MATCH (a:Person {key:k})-[e:KNOWS]->(b:Person) "
            "RETURN a.key AS s,b.key AS d,e.weight AS w ORDER BY s,d,w", keys=source_keys)]
        expected_edges = sorted(
            ({"s": key, "d": spec.edge_dst(key, offset),
              "w": spec.edge_weight(key, offset)}
             for key in source_keys for offset in range(spec.EDGES_PER_NODE)),
            key=lambda row: (row["s"], row["d"], row["w"]))
        if (nodes, all_nodes, edges, all_edges, anchors, reserved_edges, online_index) != \
                (10_000_000, 10_000_000, 40_000_000, 40_000_000, 0, 0, 1) \
                or actual_nodes != expected_nodes or actual_edges != expected_edges:
            raise ResumeError("live Neo4j store is not the untouched frozen Bolt reload")
        return {"nodes": nodes, "edges": edges, "reserved_anchors": anchors,
                "reserved_relationships": reserved_edges, "person_key_online": True,
                "sampled_nodes": len(actual_nodes), "sampled_relationships": len(actual_edges),
                "container_mounts_verified": True}
    finally:
        try:
            if session is not None:
                session.close()
        finally:
            driver.close()


def atomic(path: Path, document) -> None:
    payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_OUTPUT or not path.parent.is_dir():
        raise ResumeError("R16 recovery lineage output is invalid")
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload); stream.flush(); os.fsync(stream.fileno())
        os.replace(temporary, path); temporary = None
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def preflight(args):
    producer_root = args.producer_root.resolve(strict=True)
    recovery_root = args.recovery_root.resolve(strict=True)
    results = r16_package.checked_path(producer_root / "bench/results")
    if not results.is_dir():
        raise ResumeError("preserved R16 results path is not a directory")
    unchanged = validate_commits(producer_root, recovery_root,
                                 args.producer_commit, args.recovery_commit)
    common, documents, raws, _ = validate_preserved(
        results, producer_root, args.producer_commit)
    if common["storage_medium"] != args.storage_medium \
            or common["host_equivalence"]["instance_type"] != args.instance_type:
        raise ResumeError("recovery host labels differ from the original qualified run")
    preview = r16_neo4j_provenance.collect(SimpleNamespace(
        common=results / "R15_common_provenance.json", container=args.container,
        uri=args.uri, user=args.user, password=args.password))
    validate_container_mounts(producer_root, args.container)
    live = validate_live_store(args.uri, args.user, args.password)
    return {
        "schema_version": 2, "kind": "r16_bolt_resume_lineage",
        "run_id": common["run_id"], "producer_commit": args.producer_commit,
        "recovery_commit": args.recovery_commit, "resume_after": RESUME_AFTER,
        "boundary_proof": BOUNDARY_PROOF,
        "preserved_sha256": {name: digest(raw) for name, raw in sorted(raws.items())},
        "ledger_prefix": documents["R16_isolation.json"],
        "unchanged_source_sha256": unchanged, "live_neo4j": live,
        "neo4j_provenance_preview_sha256": digest(
            (json.dumps(preview, sort_keys=True, separators=(",", ":")) + "\n").encode()),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--producer-root", type=Path, required=True)
    parser.add_argument("--recovery-root", type=Path, required=True)
    parser.add_argument("--producer-commit", required=True)
    parser.add_argument("--recovery-commit", required=True)
    parser.add_argument("--storage-medium", required=True)
    parser.add_argument("--instance-type", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--container", default="graxbench-neo4j")
    parser.add_argument("--uri", default="bolt://127.0.0.1:7687")
    parser.add_argument("--user", default="neo4j")
    parser.add_argument("--password", default="graxbench123")
    args = parser.parse_args()
    try:
        document = preflight(args)
        atomic(args.out, document)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ResumeError, ValueError) as error:
        print(f"R16 recovery rejected: {error}", file=__import__("sys").stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
