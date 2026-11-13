#!/usr/bin/env python3
"""Assemble the final bounded report input from producer rows and accepted R15/R16 evidence.

This is intentionally an assembly seam, not a benchmark-result calculator: values arrive only in
producer rows or in the already-validated R15/R16 handoffs.  It neither derives numbers nor fills
gaps.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import r16_accept
import r16_evidence
from r15_accept import AcceptanceError, evaluate, indexed_metrics
from r15_provenance import ProvenanceError, validate as validate_r15_common
from producer_rows import MAX_COMMON_PROVENANCE_BYTES
from report_artifact import (
    ArtifactError,
    NEO4J_APPLICATION_ENVELOPE,
    SCHEMA_VERSION,
    SUPPLEMENTAL_FACTS,
    atomic_write,
    derive_complement,
    read_json,
    validate_artifact,
    validate_capability_matrix,
    validate_common_identity,
    validate_rows,
)


class AssemblyError(ValueError):
    pass


MAX_ADJACENCY_CANDIDATES = 4
R18_CANDIDATE_FIELDS = {
    "candidate_kind", "cell_id", "tuple", "qualifiers", "metric_id", "repetitions",
    "reported_value", "provenance",
}


def _bounded_document(path: Path, label: str) -> object:
    try:
        return read_json(path)
    except ArtifactError as error:
        raise AssemblyError(f"{label} is unreadable, malformed, or oversized") from error


# All four R15-adapted write cells -- both baseline update legs and both bulk update_unwind legs
# -- are `ready` (a frozen, static schema fact) but must still only ever publish a numeric row
# once R15's own validated-cell/handoff acceptance has run; an ordinary producer report supplying
# any of these cell ids directly would bypass that acceptance path entirely.
R15_GATED_CELLS = {
    "cell.write.update_embedded", "cell.write.update_http",
    "cell.write.update_unwind_embedded", "cell.write.update_unwind_http",
}
#: Same rule, for R16's three relationship_create cells and R16's own accepted-evidence handoff.
R16_GATED_CELLS = {
    "cell.write.r16_grax_embedded", "cell.write.r16_grax_http", "cell.write.r16_neo4j_bolt",
}
GATED_CELLS = R15_GATED_CELLS | R16_GATED_CELLS


def _producer_rows(document: object) -> list[object]:
    if not isinstance(document, dict) or "rows" not in document \
            or not isinstance(document["rows"], list):
        raise AssemblyError("producer report has no structured row list")
    if any(isinstance(row, dict) and row.get("cell_id") in GATED_CELLS
           for row in document["rows"]):
        raise AssemblyError(
            "R15/R16-gated cells may only enter through their own accepted evidence handoff, "
            "never through an ordinary producer report")
    # P7 keeps the legacy diagnostic fields beside rows; this seam reads no other producer field.
    return document["rows"]


def _adjacency_candidates(paths: list[Path]) -> list[object]:
    if len(paths) > MAX_ADJACENCY_CANDIDATES:
        raise AssemblyError("too many adjacency candidate documents")
    candidates = []
    for path in paths:
        candidate = _bounded_document(path, "adjacency candidate")
        if not isinstance(candidate, dict) or set(candidate) != R18_CANDIDATE_FIELDS:
            raise AssemblyError("adjacency candidate document is not one exact R18Candidate object")
        candidates.append(candidate)
    return candidates


def _require_r15_report_extension(accepted_common: object,
                                  current_grax: list[object]) -> None:
    accepted_artifact = accepted_common["grax_artifact"]
    accepted_binaries = accepted_artifact["binaries"]
    if set(accepted_binaries) != {"grax_write_sha256", "grax_serve_sha256"}:
        raise AssemblyError("accepted R15 Grax artifact identity is not exact")
    expected_names = set(accepted_binaries) | {"grax_read_sha256"}
    for common in current_grax:
        try:
            validate_common_identity(common, "grax")
        except ArtifactError as error:
            raise AssemblyError("current Grax report identity is invalid") from error
        artifact = common["grax_artifact"]
        binaries = artifact["binaries"]
        if artifact["commit_id"] != accepted_artifact["commit_id"] \
                or set(binaries) != expected_names \
                or any(binaries[name] != digest for name, digest in accepted_binaries.items()):
            raise AssemblyError("current Grax artifact is not the exact R15 report extension")


def _accepted_r15_rows(validated: object, handoff: object,
                       producer_rows: list[object]) -> list[object]:
    if not isinstance(validated, dict) or not isinstance(validated.get("rows"), list):
        raise AssemblyError("validated R15 cells have no row list")
    try:
        validate_rows(validated["rows"])
        indexed_metrics(validated)
        validate_r15_common(validated["rows"][0]["provenance"]["common"])
        sealed = evaluate(validated)
    except (AcceptanceError, ProvenanceError, ValueError) as error:
        raise AssemblyError("R15 evidence is incomplete, stale, or not accepted") from error
    if sealed != handoff:
        raise AssemblyError("R15 acceptance handoff does not exactly bind validated cells")
    accepted_common = validated["rows"][0]["provenance"]["common"]
    current_grax = [row.get("provenance", {}).get("common") for row in producer_rows
                    if isinstance(row, dict) and row.get("tuple", {}).get("engine") == "grax"]
    if not current_grax:
        raise AssemblyError("R15 handoff has no current Grax producer identity to bind")
    _require_r15_report_extension(accepted_common, current_grax)
    shared_fields = set(accepted_common) - {"grax_artifact", "neo4j_image"}
    if any(not isinstance(common, dict)
           or {key: common.get(key) for key in shared_fields}
           != {key: accepted_common[key] for key in shared_fields}
           for common in current_grax):
        raise AssemblyError("R15 handoff does not bind the current producer run")
    rows = [copy.deepcopy(row) for row in validated["rows"] if row["cell_id"] in R15_GATED_CELLS]
    # R15's frozen identity names only its write/server binaries. The current-run report identity
    # additionally names grax-read; after the shared identity match above, retain that strict
    # superset so every Grax row carries the same complete build identity.
    for row in rows:
        row["provenance"]["common"] = copy.deepcopy(current_grax[0])
    return rows


def _require_r16_report_extension(accepted_common: object,
                                   current_grax: list[object]) -> None:
    accepted_artifact = accepted_common["grax_artifact"]
    accepted_binaries = accepted_artifact["binaries"]
    if set(accepted_binaries) != {"grax_write_sha256", "grax_serve_sha256"}:
        raise AssemblyError("accepted R16 Grax artifact identity is not exact")
    expected_names = set(accepted_binaries) | {"grax_read_sha256"}
    for common in current_grax:
        try:
            validate_common_identity(common, "grax")
        except ArtifactError as error:
            raise AssemblyError("current Grax report identity is invalid") from error
        artifact = common["grax_artifact"]
        binaries = artifact["binaries"]
        if artifact["commit_id"] != accepted_artifact["commit_id"] \
                or set(binaries) != expected_names \
                or any(binaries[name] != digest for name, digest in accepted_binaries.items()):
            raise AssemblyError("current Grax artifact is not the exact R16 report extension")


def _convert_r16_bolt_provenance(bolt_provenance: object, current_common: object) -> dict[str, object]:
    """Reshape R16's own Bolt provenance package into the report's Neo4j provenance shape.

    R16's accepted evidence records `{"common_run_id", "neo4j", "sample_ops"}`, where `"neo4j"` is
    a standalone `r16_neo4j_provenance` document; the report row schema instead expects
    `{"common", "resource_envelope", "sample_ops"}`, matching every other Neo4j write row. Both
    sides name exactly the same underlying facts -- this is a pure reshaping, not a value change.
    """
    document = bolt_provenance["neo4j"]
    host = document["host_identity"]
    # R16's own provenance records the registry digest in Docker's own "name@sha256:..." form;
    # the report schema's `_validate_neo4j_image` expects the bare "sha256:..." digest, exactly
    # like `prepare_neo4j()`'s own live-capture path already strips this same prefix.
    image = copy.deepcopy(document["neo4j_image"])
    image["registry_digest"] = image["registry_digest"].split("@", 1)[1]
    common = {
        "schema_version": 1, "run_id": document["run_id"], "commit_id": document["commit_id"],
        **copy.deepcopy(host),
        "durability": {"grax_mode": "Immediate",
                       "neo4j_settings": copy.deepcopy(document["durability"]["neo4j_settings"])},
        "dataset_config": copy.deepcopy(document["dataset_config"]),
        "neo4j_image": image,
    }
    resource_envelope = {
        "os": {"schema_version": 1, "platform": "linux",
               "architecture": current_common["cpu_ram_spec"]["architecture"],
               **copy.deepcopy(document["resource_envelope"]["docker"])},
        "application": copy.deepcopy(NEO4J_APPLICATION_ENVELOPE),
    }
    return {"common": common, "resource_envelope": resource_envelope,
            "sample_ops": bolt_provenance["sample_ops"]}


def _accepted_r16_rows(cells_path: Path, parity_path: Path, isolation_path: Path,
                       handoff: object, producer_rows: list[object]) -> list[object]:
    try:
        cells, cells_digest = r16_accept.read_json(cells_path)
        parity, parity_digest = r16_accept.read_json(parity_path)
        isolation, isolation_digest = r16_accept.read_json(isolation_path)
        sealed = r16_accept.seal(cells, parity, isolation, isolation_digest,
                                 cells_digest, parity_digest)
    except (r16_accept.AcceptanceError, r16_evidence.EvidenceError, ValueError) as error:
        raise AssemblyError("R16 evidence is incomplete, stale, or not accepted") from error
    if sealed != handoff:
        raise AssemblyError("R16 acceptance handoff does not exactly bind validated cells")
    grax_rows = [row for row in cells["rows"] if row["cell_id"] != "cell.write.r16_neo4j_bolt"]
    accepted_common = grax_rows[0]["provenance"]["common"]
    current_grax = [row.get("provenance", {}).get("common") for row in producer_rows
                    if isinstance(row, dict) and row.get("tuple", {}).get("engine") == "grax"]
    if not current_grax:
        raise AssemblyError("R16 handoff has no current Grax producer identity to bind")
    _require_r16_report_extension(accepted_common, current_grax)
    shared_fields = set(accepted_common) - {"grax_artifact", "neo4j_image"}
    if any(not isinstance(common, dict)
           or {key: common.get(key) for key in shared_fields}
           != {key: accepted_common[key] for key in shared_fields}
           for common in current_grax):
        raise AssemblyError("R16 handoff does not bind the current producer run")
    rows = []
    for row in cells["rows"]:
        cell_id = row["cell_id"]
        if cell_id == "cell.write.r16_neo4j_bolt":
            provenance = _convert_r16_bolt_provenance(row["provenance"], current_grax[0])
        else:
            provenance = copy.deepcopy(row["provenance"])
            provenance["common"] = copy.deepcopy(current_grax[0])
        rows.append({"cell_id": cell_id, "tuple": copy.deepcopy(row["tuple"]),
                     "qualifiers": copy.deepcopy(row["qualifiers"]), "metric_id": row["metric_id"],
                     "value": row["value"], "provenance": provenance})
    validate_rows(rows)
    return rows


def capability_projection(health: object) -> list[dict[str, object]]:
    """Project only the four report-authoring matrix facts from the live health response."""
    if not isinstance(health, dict) or health.get("format_version") != 2 \
            or not isinstance(health.get("capabilities"), dict) \
            or health["capabilities"].get("format_version") != 2 \
            or not isinstance(health["capabilities"].get("entries"), list):
        raise AssemblyError("live capability advertisement is malformed")
    wanted = set(SUPPORTED_MATRIX_IDS)
    found = {}
    for entry in health["capabilities"]["entries"]:
        if not isinstance(entry, dict) or set(entry) != {"id", "metadata"}:
            raise AssemblyError("live capability entry is malformed")
        identifier = entry["id"]
        if identifier not in wanted:
            continue
        metadata = entry["metadata"]
        if identifier in found or not isinstance(metadata, dict) \
                or set(metadata) != {"reserved"} or not isinstance(metadata["reserved"], dict):
            raise AssemblyError("live report capability entry is duplicate or malformed")
        found[identifier] = [{"key": key, "value": value}
                             for key, value in sorted(metadata["reserved"].items())]
    projection = [{"id": identifier, "metadata": found.get(identifier)}
                  for identifier in SUPPORTED_MATRIX_IDS]
    try:
        validate_capability_matrix(projection)
    except ArtifactError as error:
        raise AssemblyError("live capability projection is incomplete or stale") from error
    return projection


SUPPORTED_MATRIX_IDS = (
    "cap.a4.capability_matrix",
    "cap.a4.plan_shape.unwind_generator",
    "cap.a4.unwind.limits",
    "cap.a4.unwind.subset",
)


SUPPLEMENTAL_SOURCES = {
    "load.l1.grax.node_rate_per_sec": ("L1_grax_nodes_stmt.json", "node_rate_per_sec"),
    "load.l1.grax.node_secs": ("L1_grax_nodes_stmt.json", "node_secs"),
    "load.l1.neo4j.node_rate_per_sec": ("L1_neo4j_nodes_stmt.json", "node_rate_per_sec"),
    "load.l1.neo4j.node_secs": ("L1_neo4j_nodes_stmt.json", "node_secs"),
    "load.l2.grax.node_rate_per_sec": ("L2_grax_full.json", "node_rate_per_sec"),
    "load.l2.grax.node_secs": ("L2_grax_full.json", "node_secs"),
    "load.l2.neo4j.node_rate_per_sec": ("L2_neo4j_full.json", "node_rate_per_sec"),
    "load.l2.neo4j.node_secs": ("L2_neo4j_full.json", "node_secs"),
    "load.l3.grax.index_secs": ("L2_grax_full.json", "index_secs"),
    "load.l3.neo4j.index_secs": ("L2_neo4j_full.json", "index_secs"),
    "load.l4.grax.edge_rate_per_sec": ("L2_grax_full.json", "edge_rate_per_sec"),
    "load.l4.grax.edge_secs": ("L2_grax_full.json", "edge_secs"),
    "load.l4.neo4j.edge_rate_per_sec": ("L2_neo4j_full.json", "edge_rate_per_sec"),
    "load.l4.neo4j.edge_secs": ("L2_neo4j_full.json", "edge_secs"),
    "load.l5.neo4j.edge_rate_per_sec": ("L5_neo4j_edges_by_id.json", "edge_rate_per_sec"),
    "load.l5.neo4j.edge_secs": ("L5_neo4j_edges_by_id.json", "edge_secs"),
    "load.l6.grax.edge_rate_per_sec": ("L6_grax_tuned.json", "edge_rate_per_sec"),
    "load.l6.grax.edge_secs": ("L6_grax_tuned.json", "edge_secs"),
    "load.l7.neo4j.import_secs": ("L7_neo4j_offline_import.json", "import_secs"),
    "load.l7.neo4j.index_secs": ("L7_neo4j_offline_import.json", "index_secs"),
    "load.total.grax_secs": ("L2_grax_full.json", "total_secs"),
    "load.total.neo4j_secs": ("L2_neo4j_full.json", "total_secs"),
    "storage.grax.bytes_per_element": ("L2_grax_full.json", "stored_bytes_per_element"),
    "storage.grax.logical_bytes": ("L2_grax_full.json", "store_logical_bytes"),
    "storage.grax.physical_bytes": ("L2_grax_full.json", "store_physical_bytes"),
    "storage.neo4j.live_bytes": ("L2_neo4j_full.json", "store_bytes"),
    "storage.neo4j.tx_log_bytes": ("L2_neo4j_full.json", "tx_log_bytes"),
}
# RD-014 one-release legacy names of canonical result fields (Phase R Slice 8j).
L2_FIELD_ALIASES = {
    "store_logical_bytes": "redb_stored_bytes",
    "store_physical_bytes": "store_file_bytes",
}


def _result_field(document: object, filename: str, field: str) -> object:
    """The field under its canonical name, its legacy name, or both with the identical value."""
    names = (field, L2_FIELD_ALIASES[field]) if field in L2_FIELD_ALIASES else (field,)
    if not isinstance(document, dict) or not any(name in document for name in names):
        raise AssemblyError(f"{filename} lacks registered field {field}")
    present = [document[name] for name in names if name in document]
    # Type identity too: 1 == 1.0 == True in Python.
    if len(present) == 2 and (type(present[0]) is not type(present[1])
                              or present[0] != present[1]):
        raise AssemblyError(f"{filename} {field} and {names[1]} disagree")
    return present[0]


def supplemental_facts(results_dir: Path) -> list[dict[str, object]]:
    """Copy the closed supplemental fields; never carry arbitrary source prose into the report."""
    documents = {}
    values = {}
    for fact_id, (filename, field) in SUPPLEMENTAL_SOURCES.items():
        path = results_dir / filename
        template = SUPPLEMENTAL_FACTS[fact_id]
        if not path.is_file() and template["nullable"]:
            values[fact_id] = None
            continue
        if filename not in documents:
            documents[filename] = _bounded_document(path, filename)
        values[fact_id] = _result_field(documents[filename], filename, field)
    parity = _bounded_document(results_dir / "parity.json", "parity.json")
    if not isinstance(parity, dict) or set(parity) != {"checks", "failures"} \
            or type(parity["checks"]) is not int or not isinstance(parity["failures"], list):
        raise AssemblyError("parity result is malformed")
    values["parity.checks"] = parity["checks"]
    values["parity.failures"] = len(parity["failures"])
    return [{"fact_id": fact_id, "value": values[fact_id]}
            for fact_id in sorted(SUPPLEMENTAL_FACTS)]


def _docker_json(arguments: list[str]) -> object:
    try:
        result = subprocess.run(["docker", *arguments], check=True, capture_output=True,
                                timeout=30)
    except (OSError, subprocess.SubprocessError) as error:
        raise AssemblyError("bounded Docker provenance inspection failed") from error
    if not result.stdout or len(result.stdout) > 1024 * 1024:
        raise AssemblyError("Docker provenance inspection is empty or oversized")
    try:
        return json.loads(result.stdout)
    except (UnicodeDecodeError, ValueError) as error:
        raise AssemblyError("Docker provenance inspection is malformed") from error


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    total = 0
    try:
        metadata = path.stat()
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size == 0:
            raise AssemblyError("Grax report producer artifact is empty or not a regular file")
        with path.open("rb") as handle:
            for block in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(block)
                total += len(block)
    except OSError as error:
        raise AssemblyError("Grax report producer artifact is unreadable") from error
    if total == 0:
        raise AssemblyError("Grax report producer artifact became empty while hashing")
    return digest.hexdigest()


def prepare_grax(r15_common: object, read_artifact: Path) -> dict[str, object]:
    try:
        validate_r15_common(r15_common)
    except ProvenanceError as error:
        raise AssemblyError("R15 Grax common identity is invalid") from error
    common = copy.deepcopy(r15_common)
    common["grax_artifact"]["binaries"]["grax_read_sha256"] = _sha256_file(read_artifact)
    try:
        validate_common_identity(common, "grax")
    except ArtifactError as error:
        raise AssemblyError("Grax report common identity is invalid") from error
    return common


def prepare_neo4j(grax_common: object, container: str) -> tuple[dict[str, object], dict[str, object]]:
    """Capture the engine-scoped Neo4j identity and Docker envelope for structured producers."""
    try:
        validate_common_identity(grax_common, "grax")
    except ArtifactError as error:
        raise AssemblyError("Grax common identity is invalid") from error
    containers = _docker_json(["inspect", container])
    images = _docker_json(["image", "inspect", "neo4j:5.26-community"])
    if not isinstance(containers, list) or len(containers) != 1 \
            or not isinstance(images, list) or len(images) != 1:
        raise AssemblyError("Docker provenance inspection cardinality is not exact")
    container_doc, image_doc = containers[0], images[0]
    try:
        host_config = container_doc["HostConfig"]
        image_id = container_doc["Image"]
        local_id = image_doc["Id"]
        digests = image_doc["RepoDigests"]
        registry = [item.split("@", 1)[1] for item in digests
                    if isinstance(item, str) and item.startswith("neo4j@sha256:")]
        nano_cpus = host_config["NanoCpus"]
        if type(nano_cpus) is not int or nano_cpus % 1_000_000_000:
            raise KeyError("NanoCpus")
        resource = {
            "schema_version": 1, "platform": "linux",
            "architecture": grax_common["cpu_ram_spec"]["architecture"],
            "memory_bytes": host_config["Memory"],
            "memory_swap_bytes": host_config["MemorySwap"],
            "cpus": nano_cpus // 1_000_000_000,
        }
        if len(registry) != 1:
            raise KeyError("RepoDigests")
    except (KeyError, TypeError) as error:
        raise AssemblyError("Docker image or resource facts are incomplete") from error
    try:
        from neo4j import GraphDatabase, Query
        driver = GraphDatabase.driver("bolt://127.0.0.1:7687", auth=(
            os.environ.get("NEO4J_USER", "neo4j"),
            os.environ.get("NEO4J_PASSWORD", "graxbench123")),
            connection_timeout=30, connection_acquisition_timeout=30)
        with driver:
            with driver.session(database="neo4j") as session:
                settings_query = Query(
                    "SHOW SETTINGS YIELD name, value, startupValue, isExplicitlySet "
                    "RETURN name, value, startupValue, isExplicitlySet ORDER BY name",
                    timeout=30.0)
                settings = [record.data() for record in session.run(settings_query)]
    except Exception as error:
        raise AssemblyError("Neo4j settings capture failed") from error
    common = copy.deepcopy(grax_common)
    common.pop("grax_artifact")
    common["durability"] = {"grax_mode": "Immediate", "neo4j_settings": settings}
    common["neo4j_image"] = {
        "tag": "neo4j:5.26-community", "registry_digest": registry[0],
        "pulled_local_image_id": local_id, "container_image_id": image_id,
    }
    try:
        validate_common_identity(common, "neo4j")
        # Exercise the same resource validation by binding it to a minimal base provenance later;
        # exact constants are also checked here before either output becomes visible.
        if resource != {"schema_version": 1, "platform": "linux",
                         "architecture": grax_common["cpu_ram_spec"]["architecture"],
                         "memory_bytes": 12 * 1024 ** 3,
                         "memory_swap_bytes": 12 * 1024 ** 3, "cpus": 16}:
            raise AssemblyError("Docker resource envelope is not the frozen comparison envelope")
        if len(json.dumps(common, separators=(",", ":")).encode()) \
                > MAX_COMMON_PROVENANCE_BYTES:
            raise AssemblyError("Neo4j common identity exceeds the producer input bound")
    except ArtifactError as error:
        raise AssemblyError("Neo4j common identity is invalid") from error
    return common, resource


def assemble(producer_documents: list[object], supplemental: object, matrix: object,
             validated_r15: object | None = None,
             r15_handoff: object | None = None,
             adjacency_candidates: list[object] | None = None,
             r16_validated_cells_path: Path | None = None,
             r16_parity_path: Path | None = None,
             r16_isolation_path: Path | None = None,
             r16_handoff: object | None = None) -> dict[str, object]:
    if not producer_documents:
        raise AssemblyError("at least one structured producer report is required")
    if (validated_r15 is None) != (r15_handoff is None):
        raise AssemblyError("R15 validated cells and acceptance handoff are paired inputs")
    r16_paths = (r16_validated_cells_path, r16_parity_path, r16_isolation_path, r16_handoff)
    if any(value is None for value in r16_paths) and not all(value is None for value in r16_paths):
        raise AssemblyError("R16 evidence inputs and acceptance handoff are paired inputs")
    validate_capability_matrix(matrix)
    rows: list[object] = []
    for document in producer_documents:
        rows.extend(_producer_rows(document))
    if validated_r15 is not None:
        # All four cells (both baseline update legs and both bulk update_unwind legs) are ready
        # and enter the union together, subject to the same identity-binding checks -- there is no
        # longer a qualified-unclaimed tier here (sub-slice 4h, Story 6).
        rows.extend(_accepted_r15_rows(validated_r15, r15_handoff, rows))
    if r16_handoff is not None:
        # All three R16 relationship_create cells are ready and enter the union together, subject
        # to the same identity-binding checks as R15's own cells (sub-slice 4h, Story 8).
        rows.extend(_accepted_r16_rows(r16_validated_cells_path, r16_parity_path,
                                       r16_isolation_path, r16_handoff, rows))
    return validate_artifact({
        "schema_version": SCHEMA_VERSION,
        "kind": "benchmark_report_artifact",
        "rows": rows,
        "adjacency_candidates": [] if adjacency_candidates is None else adjacency_candidates,
        "excluded_cells": derive_complement(),
        "supplemental": supplemental,
        "capability_matrix": matrix,
    })


def main() -> int:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare-identities")
    prepare.add_argument("--r15-common", type=Path, required=True)
    prepare.add_argument("--read-artifact", type=Path, required=True)
    prepare.add_argument("--container", default="graxbench-neo4j")
    prepare.add_argument("--grax-common-out", type=Path, required=True)
    prepare.add_argument("--neo4j-common-out", type=Path, required=True)
    prepare.add_argument("--neo4j-resource-out", type=Path, required=True)
    final = commands.add_parser("assemble")
    final.add_argument("--producer", type=Path, action="append", required=True)
    final.add_argument("--results-dir", type=Path, required=True)
    final.add_argument("--health", type=Path, required=True)
    final.add_argument("--r15-validated", type=Path)
    final.add_argument("--r15-handoff", type=Path)
    final.add_argument("--r16-validated-cells", type=Path)
    final.add_argument("--r16-parity", type=Path)
    final.add_argument("--r16-isolation", type=Path)
    final.add_argument("--r16-handoff", type=Path)
    final.add_argument("--adjacency-candidate", type=Path, action="append", default=[])
    final.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    outputs = [args.out] if args.command == "assemble" else [
        args.grax_common_out, args.neo4j_common_out, args.neo4j_resource_out]
    try:
        for output in outputs:
            output.unlink(missing_ok=True)
        if args.command == "prepare-identities":
            report_common = prepare_grax(
                _bounded_document(args.r15_common, "R15 Grax common identity"),
                args.read_artifact)
            common, resource = prepare_neo4j(report_common, args.container)
            atomic_write(args.neo4j_resource_out, resource)
            atomic_write(args.neo4j_common_out, common)
            atomic_write(args.grax_common_out, report_common)
        else:
            if len(args.adjacency_candidate) > MAX_ADJACENCY_CANDIDATES:
                raise AssemblyError("too many adjacency candidate documents")
            artifact = assemble(
                [_bounded_document(path, "producer report") for path in args.producer],
                supplemental_facts(args.results_dir),
                capability_projection(_bounded_document(args.health, "live health response")),
                (_bounded_document(args.r15_validated, "R15 validated cells")
                 if args.r15_validated else None),
                (_bounded_document(args.r15_handoff, "R15 acceptance handoff")
                 if args.r15_handoff else None),
                _adjacency_candidates(args.adjacency_candidate),
                args.r16_validated_cells,
                args.r16_parity,
                args.r16_isolation,
                (_bounded_document(args.r16_handoff, "R16 acceptance handoff")
                 if args.r16_handoff else None),
            )
            atomic_write(args.out, artifact)
    except (AssemblyError, ArtifactError, OSError, ValueError) as error:
        for output in outputs:
            output.unlink(missing_ok=True)
        print(f"final report assembly failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
