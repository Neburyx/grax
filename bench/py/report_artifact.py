#!/usr/bin/env python3
"""The shared, fail-closed validator for the structured benchmark report artifact.

One seam: every emitted row binds one frozen cell identity, its exact resolved tuple, its qualifiers,
one metric id, and its producer-reported provenance. Rejected or interrupted runs leave no output.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import statistics
import sys
import tempfile
from pathlib import Path

import report_surface
from report_surface import (
    ADJACENCY_LEGS,
    CACHE_STATES,
    EXCLUSION_REASONS,
    FORBIDDEN_EXCLUSION_REASONS,
    METRIC_UNITS,
    SCHEMA_VERSION,
    TUPLE_FIELDS,
    UNWIND_LEGS,
    coordinates,
    excluded_by_rule,
)

# A complete report repeats Neo4j's required all-settings durability capture on every applicable
# row. Keep the boundary finite, but large enough for the frozen surface and a realistic capture.
MAX_INPUT = 64 * 1024 * 1024
MAX_OUTPUT = 64 * 1024 * 1024
ARTIFACT_KIND = "benchmark_report_artifact"

SAFE = re.compile(r"^[ -~]{1,512}$")
COMMIT = re.compile(r"^[0-9a-f]{40}$")
DIGEST = re.compile(r"^[0-9a-f]{64}$")
RUN_ID = re.compile(r"^[a-z][a-z0-9]{0,7}-[0-9a-f]{32}$")
#: Manifest section 10's one matched outer envelope: 12 GiB and 16 cores on both paths. Section 5.2
#: records it in each path's *own* terms rather than one normalized shape, so the two are kept
#: distinct here: systemd's `MemoryMax`/`MemorySwapMax`/`CPUQuota` for a Grax process, and Docker's
#: `--memory`/`--memory-swap`/`--cpus` for Neo4j. The two spell "no additional swap" differently —
#: systemd with `MemorySwapMax=0`, Docker by setting `--memory-swap` *equal* to `--memory` — and
#: collapsing them would record a fact neither runtime reported.
SYSTEMD_ENVELOPE_FIELDS = {
    "schema_version", "platform", "architecture", "memory_max_bytes", "memory_swap_max_bytes",
    "memory_accounting", "cpu_quota_micros_per_sec", "cpu_quota_cores", "cpu_accounting",
}
#: The section 5.2 fields a Grax HTTP run may record as an explicit `null` when its own per-run
#: accounting finds no OS-level ceiling — present in the record, never omitted, and never a
#: wholly-null record.
NULLABLE_OS_FIELDS = {
    "memory_max_bytes", "memory_swap_max_bytes", "memory_accounting",
    "cpu_quota_micros_per_sec", "cpu_quota_cores", "cpu_accounting",
}
DOCKER_ENVELOPE_FIELDS = {
    "schema_version", "platform", "architecture", "memory_bytes", "memory_swap_bytes", "cpus",
}
ENVELOPE_MEMORY_BYTES = 12 * 1024 ** 3
ENVELOPE_CPU_MICROS = 16_000_000
ENVELOPE_CPU_CORES = 16
#: The application-level allocation inside that ceiling, per engine (section 10): Grax's own
#: `--ceiling-mib`/`--cache-mib`, and Neo4j's JVM page cache plus heap.
GRAX_APPLICATION_ENVELOPE = {"ceiling_mib": 11_264, "cache_mib": 4_096}
NEO4J_APPLICATION_ENVELOPE = {"page_cache_gib": 8, "heap_gib": 3}
#: The frozen statement- and transport-level caps a producer must report (section 10, ADR-084).
WRITE_CAPS = {"max_mutations": 1_000_000, "max_write_mib": 256}
ADJACENCY_LARGE_WRITE_CAPS = {"max_mutations": 1_200_000, "max_write_mib": 256}
UNWIND_CAPS = {"max_unwind_list_len": 1_000_000, "max_rows": 1_000_000}
HTTP_BYTE_CAPS = {"max_request_bytes": 4 * 1024 ** 2, "max_response_bytes": 64 * 1024 ** 2}
#: Section 7's `RunMode::NamedBaseline` string for R18's adjacency evidence.
ADJACENCY_BASELINE_ID = "adjacency-decision-v1"
#: Section 5.2 pins the comparison image by tag *alongside* its digest, so both are checked.
NEO4J_TAG = "neo4j:5.26-community"
IMAGE_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
R18_INVALIDITY_REASONS = {
    "dedicated_host_not_acknowledged",
    "storage_medium_invalid",
    "tmpfs_backed_path",
    "banner_mismatch",
    "incomplete_run",
    "calibration_failure",
    "commit_count_not_positive_multiple_of_10",
    "non_uniform_commit_edge_count",
    "aggregate_n_ne_c_times_b",
}
SUPPLEMENTAL_SECTIONS = ("load", "storage", "parity")
SUPPLEMENTAL_FACTS = {
    "load.l1.grax.node_rate_per_sec": {
        "section": "load", "label": "L1 Grax node throughput", "unit": "nodes/sec",
        "note": "statement-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l1.grax.node_secs": {
        "section": "load", "label": "L1 Grax node duration", "unit": "sec",
        "note": "statement-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l1.neo4j.node_rate_per_sec": {
        "section": "load", "label": "L1 Neo4j node throughput", "unit": "nodes/sec",
        "note": "statement-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l1.neo4j.node_secs": {
        "section": "load", "label": "L1 Neo4j node duration", "unit": "sec",
        "note": "statement-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l2.grax.node_rate_per_sec": {
        "section": "load", "label": "L2 Grax node throughput", "unit": "nodes/sec",
        "note": "transaction-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l2.grax.node_secs": {
        "section": "load", "label": "L2 Grax node duration", "unit": "sec",
        "note": "transaction-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l2.neo4j.node_rate_per_sec": {
        "section": "load", "label": "L2 Neo4j node throughput", "unit": "nodes/sec",
        "note": "transaction-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l2.neo4j.node_secs": {
        "section": "load", "label": "L2 Neo4j node duration", "unit": "sec",
        "note": "transaction-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l3.grax.index_secs": {
        "section": "load", "label": "L3 Grax index-build duration", "unit": "sec",
        "note": "index-build leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l3.neo4j.index_secs": {
        "section": "load", "label": "L3 Neo4j index-build duration", "unit": "sec",
        "note": "index-build leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l4.grax.edge_rate_per_sec": {
        "section": "load", "label": "L4 Grax edge throughput", "unit": "edges/sec",
        "note": "transaction-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l4.grax.edge_secs": {
        "section": "load", "label": "L4 Grax edge duration", "unit": "sec",
        "note": "transaction-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l4.neo4j.edge_rate_per_sec": {
        "section": "load", "label": "L4 Neo4j edge throughput", "unit": "edges/sec",
        "note": "transaction-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l4.neo4j.edge_secs": {
        "section": "load", "label": "L4 Neo4j edge duration", "unit": "sec",
        "note": "transaction-parity leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l5.neo4j.edge_rate_per_sec": {
        "section": "load", "label": "L5 Neo4j edge throughput", "unit": "edges/sec",
        "note": "internal-id leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l5.neo4j.edge_secs": {
        "section": "load", "label": "L5 Neo4j edge duration", "unit": "sec",
        "note": "internal-id leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l6.grax.edge_rate_per_sec": {
        "section": "load", "label": "L6 Grax edge throughput", "unit": "edges/sec",
        "note": "engine-local tuned leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l6.grax.edge_secs": {
        "section": "load", "label": "L6 Grax edge duration", "unit": "sec",
        "note": "engine-local tuned leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l7.neo4j.import_secs": {
        "section": "load", "label": "L7 Neo4j offline-import duration", "unit": "sec",
        "note": "offline-import leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.l7.neo4j.index_secs": {
        "section": "load", "label": "L7 Neo4j offline index-build duration", "unit": "sec",
        "note": "offline-import leg", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.total.grax_secs": {
        "section": "load", "label": "Grax total pipeline duration", "unit": "sec",
        "note": "nodes plus index plus edges", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "load.total.neo4j_secs": {
        "section": "load", "label": "Neo4j total pipeline duration", "unit": "sec",
        "note": "nodes plus index plus edges", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "parity.checks": {
        "section": "parity", "label": "Cross-engine checks", "unit": "checks",
        "note": "bounded parity count", "value_kind": "integer", "nullable": False,
        "render_template": "number_or_dash",
    },
    "parity.failures": {
        "section": "parity", "label": "Cross-engine failures", "unit": "failures",
        "note": "bounded parity count", "value_kind": "integer", "nullable": False,
        "render_template": "number_or_dash",
    },
    "storage.grax.bytes_per_element": {
        "section": "storage", "label": "Grax live bytes per element", "unit": "bytes/element",
        "note": "live-data footprint", "value_kind": "number", "nullable": True,
        "render_template": "number_or_dash",
    },
    "storage.grax.logical_bytes": {
        "section": "storage", "label": "Grax logical bytes", "unit": "bytes",
        "note": "backend-accounted logical stored bytes", "value_kind": "integer",
        "nullable": True, "render_template": "number_or_dash",
    },
    "storage.grax.physical_bytes": {
        "section": "storage", "label": "Grax physical bytes", "unit": "bytes",
        "note": "aggregate physical bytes of the database target", "value_kind": "integer",
        "nullable": True, "render_template": "number_or_dash",
    },
    "storage.neo4j.live_bytes": {
        "section": "storage", "label": "Neo4j live bytes", "unit": "bytes",
        "note": "live-data footprint", "value_kind": "integer", "nullable": True,
        "render_template": "number_or_dash",
    },
    "storage.neo4j.tx_log_bytes": {
        "section": "storage", "label": "Neo4j transaction-log bytes", "unit": "bytes",
        "note": "transaction-log footprint", "value_kind": "integer", "nullable": True,
        "render_template": "number_or_dash",
    },
}
CAPABILITY_MATRIX_ID = "cap.a4.capability_matrix"
CLAIM_SURFACE_ID = "cap.a4.claim_surface.completeness"
CLAIM_TEMPLATES = {
    "cap.a4.capability_matrix": "The bounded R14 capability matrix is the capability oracle.",
    "cap.a4.plan_shape.unwind_generator": "The admitted UNWIND subset uses the ApplyUnwind plan shape.",
    "cap.a4.unwind.limits": "UNWIND execution follows the matrix-declared list, row, and memory policies.",
    "cap.a4.unwind.subset": "The UNWIND subset follows its matrix-declared syntax and semantics.",
}
EXPECTED_MATRIX_METADATA = {
    CAPABILITY_MATRIX_ID: {
        "exclusions": "merge,bolt,general_batching,cross_request_transactions",
        "oracle": "r22", "schema_version": "1",
    },
    "cap.a4.plan_shape.unwind_generator": {
        "capability_refs": (
            "cap.a4.unwind.subset,cap.a4.unwind.limits,cap.a4.plan_shape.unwind_generator"
        ),
        "operator": "ApplyUnwind", "source_rendering": "allowlisted_shape_only",
    },
    "cap.a4.unwind.limits": {
        "byte_policy": "shared_governor_reserve_before_clone", "max_rows": "1000000",
        "max_unwind_list_len": "1000000",
        "work_policy": "cumulative_applyunwind_output_rows",
    },
    "cap.a4.unwind.subset": {
        "clause_positions": "leading,after_with",
        "consumer_positions": (
            "match_inline,match_where,create_properties,set_values,return,with,delete_target,"
            "set_target,remove_target"
        ),
        "empty_input": "null_or_empty_list_zero_rows,other_value_singleton",
        "ordering": "grax_source_list_order",
        "public_errors": (
            "UnsupportedStatement,InvalidQuery,UnknownParameter,TypeError,ResourceLimit,Cancelled,"
            "DeadlineExceeded"
        ),
        "scoping": "other_slot,no_shadowing,unwind_origin_through_bare_with",
        "source_shapes": "parameter,nested_unwind_map_field",
    },
}

COMMON_BASE_FIELDS = {
    "schema_version", "run_id", "commit_id", "hostname", "cpu_ram_spec", "toolchain",
    "storage_medium", "dedicated_host_ack", "storage_medium_verified", "host_equivalence",
    "durability", "dataset_config",
}
#: Section 5.2's engine-conditional identity fields, compared *within* an engine rather than across
#: engines: a Grax row and a Neo4j row of the same run necessarily carry a different artifact/image
#: identity, and only the Neo4j rows carry the `SHOW SETTINGS` durability capture.
ENGINE_SCOPED_FIELDS = ("grax_artifact", "neo4j_image", "durability")


class ArtifactError(ValueError):
    pass


def _exact_frozen(actual, expected):
    """Equality for frozen JSON values without Python's bool/int or int/float coercions."""
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return set(actual) == set(expected) and all(
            _exact_frozen(actual[key], value) for key, value in expected.items())
    return actual == expected


def read_json(path):
    try:
        with path.open("rb") as handle:
            raw = handle.read(MAX_INPUT + 1)
    except OSError as error:
        raise ArtifactError("required artifact input is unreadable") from error
    if not raw or len(raw) > MAX_INPUT:
        raise ArtifactError("required artifact input is empty or oversized")
    try:
        return json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ArtifactError("required artifact input is not valid JSON") from error


def read_bytes(path):
    try:
        with path.open("rb") as handle:
            raw = handle.read(MAX_INPUT + 1)
    except OSError as error:
        raise ArtifactError("required report input is unreadable") from error
    if not raw or len(raw) > MAX_INPUT:
        raise ArtifactError("required report input is empty or oversized")
    return raw


def atomic_write(path, value):
    payload = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_OUTPUT or not path.parent.is_dir():
        raise ArtifactError("artifact output is oversized or has no parent")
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


def validate_common_identity(common, engine):
    """Validate section 5.2's common provenance identity for a cell produced by `engine`."""
    if engine not in ("grax", "neo4j"):
        raise ArtifactError("unknown provenance engine")
    identity_field = "grax_artifact" if engine == "grax" else "neo4j_image"
    if not isinstance(common, dict) or set(common) != COMMON_BASE_FIELDS | {identity_field}:
        raise ArtifactError("common provenance fields are not exact for this engine")
    if type(common["schema_version"]) is not int or common["schema_version"] != 1 \
            or not isinstance(common["commit_id"], str) \
            or COMMIT.fullmatch(common["commit_id"]) is None:
        raise ArtifactError("invalid provenance schema or commit")
    if not isinstance(common["run_id"], str) or RUN_ID.fullmatch(common["run_id"]) is None:
        raise ArtifactError("invalid run identity")
    for field in ("hostname", "storage_medium"):
        if not isinstance(common[field], str) or SAFE.fullmatch(common[field]) is None:
            raise ArtifactError(f"invalid {field}")
    if common["dedicated_host_ack"] is not True or common["storage_medium_verified"] is not True:
        raise ArtifactError("host/storage qualification is not verified")
    cpu = common["cpu_ram_spec"]
    if not isinstance(cpu, dict) \
            or set(cpu) != {"architecture", "cpu_model", "logical_cpus", "ram_bytes"}:
        raise ArtifactError("invalid CPU/RAM identity")
    if type(cpu["logical_cpus"]) is not int or cpu["logical_cpus"] <= 0 \
            or type(cpu["ram_bytes"]) is not int or cpu["ram_bytes"] <= 0:
        raise ArtifactError("invalid CPU/RAM quantities")
    for field in ("architecture", "cpu_model"):
        if not isinstance(cpu[field], str) or SAFE.fullmatch(cpu[field]) is None:
            raise ArtifactError("invalid CPU/RAM token")
    toolchain = common["toolchain"]
    if not isinstance(toolchain, dict) or set(toolchain) != {"rustc", "cargo", "python"} \
            or any(not isinstance(value, str) or SAFE.fullmatch(value) is None
                   for value in toolchain.values()):
        raise ArtifactError("invalid toolchain identity")
    host = common["host_equivalence"]
    if not isinstance(host, dict) \
            or set(host) != {"instance_type", "kernel_version", "mount_options"} \
            or any(not isinstance(value, str) or SAFE.fullmatch(value) is None
                   for value in host.values()):
        raise ArtifactError("invalid host-equivalence identity")
    _validate_durability(common["durability"], engine)
    if not _exact_frozen(common["dataset_config"], {
        "nodes": 10_000_000, "edges_per_node": 4, "seed": 0x5EED_1234_5678_9ABC,
    }):
        raise ArtifactError("comparison evidence requires exact Spec::FULL")
    if engine == "grax":
        _validate_grax_artifact(common["grax_artifact"], common["commit_id"])
    else:
        _validate_neo4j_image(common["neo4j_image"])
    return common


def _validate_systemd_envelope(record, architecture, nullable):
    """The systemd-scope envelope every Grax process runs inside (manifest section 10).

    On the Grax HTTP path section 5.2 allows each OS-level memory/CPU field to be recorded as an
    explicit `null` when no ceiling was configured for that run; the fields stay present, and the
    record as a whole is never null. Any field that *is* reported must still be the frozen value.
    """
    if not isinstance(record, dict) or set(record) != SYSTEMD_ENVELOPE_FIELDS:
        raise ArtifactError("resource envelope is not the frozen verified envelope")
    expected = {
        "memory_max_bytes": ENVELOPE_MEMORY_BYTES, "memory_swap_max_bytes": 0,
        "memory_accounting": True, "cpu_quota_micros_per_sec": ENVELOPE_CPU_MICROS,
        "cpu_quota_cores": ENVELOPE_CPU_CORES, "cpu_accounting": True,
    }
    for field, value in expected.items():
        reported = record[field]
        if reported is None:
            if not nullable:
                raise ArtifactError("this path may not record an absent OS-level ceiling")
            continue
        if reported != value or type(reported) is not type(value):
            raise ArtifactError("resource envelope is not the frozen verified envelope")
    _validate_envelope_identity(record, architecture)


def _validate_docker_envelope(record, architecture):
    """Neo4j's own Docker envelope, in Docker's terms (`--memory`, `--memory-swap`, `--cpus`).

    `--memory-swap` equal to `--memory` is how Docker disables additional swap, so the two byte
    values are required equal rather than rewritten as a zero swap ceiling.
    """
    if not isinstance(record, dict) or set(record) != DOCKER_ENVELOPE_FIELDS \
            or not _exact_frozen(record["memory_bytes"], ENVELOPE_MEMORY_BYTES) \
            or not _exact_frozen(record["memory_swap_bytes"], ENVELOPE_MEMORY_BYTES) \
            or not _exact_frozen(record["cpus"], ENVELOPE_CPU_CORES):
        raise ArtifactError("resource envelope is not the frozen verified envelope")
    _validate_envelope_identity(record, architecture)


def _validate_envelope_identity(record, architecture):
    if type(record["schema_version"]) is not int or record["schema_version"] != 1 \
            or record["platform"] != "linux":
        raise ArtifactError("resource envelope is not the frozen verified envelope")
    if record["architecture"] != architecture:
        raise ArtifactError("resource architecture does not match common provenance")


def _validate_resource_envelope(envelope, family, architecture):
    """Section 5.2's per-path accounting, checked here rather than trusted from the producer.

    A published cell's envelope is part of the claim, so the artifact validator owns it: exact key
    sets leave no room for free-form producer content, and each path is held to the shape its own
    runtime actually reports.
    """
    if not isinstance(envelope, dict) or set(envelope) != {"os", "application"}:
        raise ArtifactError("resource envelope fields are not exact")
    expected_application = GRAX_APPLICATION_ENVELOPE if family.engine == "grax" \
        else NEO4J_APPLICATION_ENVELOPE
    if not _exact_frozen(envelope["application"], expected_application):
        raise ArtifactError("application resource envelope is not frozen")
    if family.engine == "neo4j":
        _validate_docker_envelope(envelope["os"], architecture)
    else:
        _validate_systemd_envelope(envelope["os"], architecture,
                                   nullable=family.transport == "http")


def _validate_caps(provenance, family):
    write_caps = ADJACENCY_LARGE_WRITE_CAPS \
        if family.leg == "adjacency_ingest_large_batch" else WRITE_CAPS
    for key, expected in (("write_caps", write_caps), ("unwind_caps", UNWIND_CAPS),
                          ("http_byte_caps", HTTP_BYTE_CAPS)):
        if key in provenance and not _exact_frozen(provenance[key], expected):
            raise ArtifactError(f"{key} are not the frozen comparison caps")


def _validate_durability(durability, engine):
    """Section 5.2's durability record: Grax's chosen mode, plus Neo4j's own settings capture.

    The `SHOW SETTINGS YIELD name, value, startupValue, isExplicitlySet ORDER BY name` projection is
    pinned by the manifest as an executable selection rule, so the capture is checked for that exact
    four-column shape and its name ordering — a resorted or re-projected capture is not the evidence
    the manifest requires. It rides on Neo4j cells only, like `neo4j_image`.
    """
    expected = {"grax_mode"} if engine == "grax" else {"grax_mode", "neo4j_settings"}
    if not isinstance(durability, dict) or set(durability) != expected \
            or durability["grax_mode"] != "Immediate":
        raise ArtifactError("invalid durability")
    if engine == "grax":
        return
    settings = durability["neo4j_settings"]
    if not isinstance(settings, list) or not settings:
        raise ArtifactError("the Neo4j durability capture is empty or malformed")
    names = []
    for setting in settings:
        if not isinstance(setting, dict) or set(setting) != {
            "name", "value", "startupValue", "isExplicitlySet",
        }:
            raise ArtifactError("the Neo4j durability capture is not the pinned four-column projection")
        if not isinstance(setting["name"], str) or SAFE.fullmatch(setting["name"]) is None:
            raise ArtifactError("invalid Neo4j setting name")
        for field in ("value", "startupValue"):
            if not isinstance(setting[field], str) or SAFE.fullmatch(setting[field]) is None:
                raise ArtifactError(f"invalid Neo4j setting {field}")
        if setting["isExplicitlySet"] is not True and setting["isExplicitlySet"] is not False:
            raise ArtifactError("invalid Neo4j setting explicitness")
        names.append(setting["name"])
    if names != sorted(names) or len(set(names)) != len(names):
        raise ArtifactError("the Neo4j durability capture is not the pinned name-ordered projection")


def _validate_grax_artifact(artifact, commit_id):
    if not isinstance(artifact, dict) or set(artifact) != {"binaries", "commit_id"} \
            or artifact["commit_id"] != commit_id:
        raise ArtifactError("invalid Grax artifact identity")
    binaries = artifact["binaries"]
    if not isinstance(binaries, dict) or not binaries \
            or any(not isinstance(name, str) or SAFE.fullmatch(name) is None
                   or not isinstance(value, str) or DIGEST.fullmatch(value) is None
                   for name, value in binaries.items()):
        raise ArtifactError("invalid Grax binary identities")


def _validate_neo4j_image(image):
    if not isinstance(image, dict) or set(image) != {
        "tag", "registry_digest", "pulled_local_image_id", "container_image_id",
    } or any(not isinstance(value, str) or SAFE.fullmatch(value) is None
             for value in image.values()):
        raise ArtifactError("invalid Neo4j image identity")
    if image["tag"] != NEO4J_TAG:
        raise ArtifactError("Neo4j image tag is not the pinned comparison image")
    for field in ("registry_digest", "pulled_local_image_id", "container_image_id"):
        if IMAGE_DIGEST.fullmatch(image[field]) is None:
            raise ArtifactError(f"invalid Neo4j {field}")
    if image["pulled_local_image_id"] != image["container_image_id"]:
        raise ArtifactError("pulled and running Neo4j image identities differ")


def expected_provenance_keys(family):
    """Section 5.2's provenance applicability for one family, stated per field, never assumed."""
    keys = {"common", "resource_envelope"}
    if family.leg in ADJACENCY_LEGS:
        keys.add("baseline_id")
    else:
        keys.add("sample_ops")
    if family.engine == "grax":
        if family.transport == "http":
            keys.add("http_byte_caps")
        if family.kind == "write":
            keys.add("write_caps")
        if family.leg in UNWIND_LEGS:
            keys.add("unwind_caps")
    return keys


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _resolve_family(row):
    qualifiers = row["qualifiers"]
    if qualifiers == {}:
        cache_state = None
    elif isinstance(qualifiers, dict) and set(qualifiers) == {"cache_state"} \
            and qualifiers["cache_state"] in CACHE_STATES:
        cache_state = qualifiers["cache_state"]
    else:
        raise ArtifactError("row qualifiers are not a frozen cache-state instance")
    family = report_surface.family_for(row["cell_id"], cache_state)
    if family is None:
        raise ArtifactError("unknown cell identity or qualifier instance")
    return family


def _tuple_matches(reported, expected):
    for field in TUPLE_FIELDS:
        actual = reported[field]
        wanted = expected[field]
        if wanted is None:
            if actual is not None:
                return False
        elif type(wanted) is int:
            if type(actual) is not int or actual != wanted:
                return False
        elif type(actual) is not str or actual != wanted:
            return False
    return True


def validate_row(row, seen):
    """Validate one `EmittedRow` against its frozen cell, tuple, qualifiers, metric, and provenance."""
    if not isinstance(row, dict) or set(row) != {
        "cell_id", "tuple", "qualifiers", "metric_id", "value", "provenance",
    }:
        raise ArtifactError("row fields are not exact")
    if not isinstance(row["cell_id"], str):
        raise ArtifactError("row cell identity is malformed")
    family = _resolve_family(row)
    if family.classification == "excluded":
        raise ArtifactError("an excluded cell cannot publish a measurement")
    # Section 5.3 gives R18's adjacency cells their own `R18Candidate`/`R18Repetition` shape rather
    # than `EmittedRow`, and their evidence-arrival contract is not defined until story 4. Until then
    # an adjacency row is refused outright rather than admitted under the wrong shape.
    if family.leg in ADJACENCY_LEGS:
        raise ArtifactError("adjacency evidence does not arrive as a measurement row")
    resolved = row["tuple"]
    if not isinstance(resolved, dict) or set(resolved) != set(TUPLE_FIELDS):
        raise ArtifactError("row tuple does not carry the seven named dimensions")
    if not any(_tuple_matches(resolved, expected) for expected in coordinates(family)):
        raise ArtifactError("producer-reported tuple is outside its cell's declared coordinates")
    metric_id = row["metric_id"]
    if metric_id not in family.metrics or metric_id not in METRIC_UNITS:
        raise ArtifactError("metric identity does not belong to this cell")
    value = row["value"]
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise ArtifactError("metric value is missing, sentinel, non-finite, or non-positive")
    provenance = row["provenance"]
    if not isinstance(provenance, dict) or set(provenance) != expected_provenance_keys(family):
        raise ArtifactError("provenance applicability is not exact for this cell")
    if "sample_ops" in provenance:
        expected_ops = report_surface.expected_sample_ops(family, resolved)
        if type(provenance["sample_ops"]) is not int \
                or provenance["sample_ops"] != expected_ops:
            raise ArtifactError("sample size is not this coordinate's pinned canonical sample")
    if "baseline_id" in provenance and provenance["baseline_id"] != ADJACENCY_BASELINE_ID:
        raise ArtifactError("baseline identity is not the pinned adjacency baseline")
    common = validate_common_identity(provenance["common"], family.engine)
    _validate_resource_envelope(provenance["resource_envelope"], family,
                                common["cpu_ram_spec"]["architecture"])
    _validate_caps(provenance, family)
    instance = (row["cell_id"], _canonical(resolved), _canonical(row["qualifiers"]))
    if instance + (metric_id,) in seen:
        raise ArtifactError("duplicate measurement-row identity")
    seen.add(instance + (metric_id,))
    return family.engine, common, instance, provenance


def validate_rows(rows):
    """Validate every row and reject spliced producer identities across them.

    The engine-conditional fields cannot be compared across engines, so they are compared within
    their own engine instead of dropped, leaving no unchecked field (deviation D1).
    """
    if not isinstance(rows, list):
        raise ArtifactError("artifact rows are not a list")
    seen = set()
    shared = None
    per_engine = {}
    per_instance = {}
    for row in rows:
        engine, common, instance, provenance = validate_row(row, seen)
        # Every metric of one measurement instance comes from a single sampled run, so they must
        # agree on that run's whole provenance, not merely on the shared common identity.
        if per_instance.setdefault(instance, _canonical(provenance)) != _canonical(provenance):
            raise ArtifactError("one measurement instance reports conflicting provenance")
        comparable = {
            field: value for field, value in common.items()
            if field not in ENGINE_SCOPED_FIELDS
        }
        if shared is None:
            shared = comparable
        elif comparable != shared:
            raise ArtifactError("producer identities are spliced across rows")
        scoped = {field: common[field] for field in ENGINE_SCOPED_FIELDS if field in common}
        if per_engine.setdefault(engine, scoped) != scoped:
            raise ArtifactError("producer identities are spliced across rows")
    return rows


def _positive_number(value, field):
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise ArtifactError(f"{field} is not a finite positive number")
    return value


def validate_adjacency_candidates(candidates):
    """Validate R18's aggregate evidence shape without pretending a producer exists today."""
    if not isinstance(candidates, list):
        raise ArtifactError("adjacency candidates are not a list")
    seen = set()
    per_kind_provenance = {}
    cells_by_kind = {}
    validated = []
    for candidate in candidates:
        if not isinstance(candidate, dict) or set(candidate) != {
            "candidate_kind", "cell_id", "tuple", "qualifiers", "metric_id", "repetitions",
            "reported_value", "provenance",
        }:
            raise ArtifactError("R18 candidate fields are not exact")
        if candidate["candidate_kind"] not in ("baseline", "prototype"):
            raise ArtifactError("R18 candidate kind is outside the closed set")
        if candidate["qualifiers"] != {}:
            raise ArtifactError("R18 qualifiers must be empty")
        family = report_surface.family_for(candidate["cell_id"], None)
        if family is None or family.classification != "publishable" \
                or family.leg not in ADJACENCY_LEGS:
            raise ArtifactError("R18 candidate does not name a publishable adjacency cell")
        if not isinstance(candidate["tuple"], dict) \
                or set(candidate["tuple"]) != set(TUPLE_FIELDS) \
                or not any(_tuple_matches(candidate["tuple"], expected)
                           for expected in coordinates(family)):
            raise ArtifactError("R18 candidate tuple does not match its cell")
        if candidate["metric_id"] not in family.metrics or len(family.metrics) != 1:
            raise ArtifactError("R18 candidate metric does not match its cell")
        if family.producer_readiness != "ready":
            raise ArtifactError("R18 candidate arrived before its producer became ready")

        provenance = candidate["provenance"]
        if not isinstance(provenance, dict) or set(provenance) != expected_provenance_keys(family):
            raise ArtifactError("R18 candidate provenance applicability is not exact")
        common = validate_common_identity(provenance["common"], family.engine)
        _validate_resource_envelope(provenance["resource_envelope"], family,
                                    common["cpu_ram_spec"]["architecture"])
        _validate_caps(provenance, family)
        if provenance["baseline_id"] != ADJACENCY_BASELINE_ID:
            raise ArtifactError("baseline identity is not the pinned adjacency baseline")

        repetitions = candidate["repetitions"]
        if not isinstance(repetitions, list) or not 1 <= len(repetitions) <= 5:
            raise ArtifactError("R18 candidate must contain one through five attempts")
        valid_values = []
        for expected_index, repetition in enumerate(repetitions, 1):
            if not isinstance(repetition, dict) or set(repetition) != {
                "attempt_index", "valid", "invalidity_reason", "decile_10_value", "provenance",
            }:
                raise ArtifactError("R18 repetition fields are not exact")
            if type(repetition["attempt_index"]) is not int \
                    or repetition["attempt_index"] != expected_index:
                raise ArtifactError("R18 attempt ordinals are not consecutive")
            if type(repetition["valid"]) is not bool:
                raise ArtifactError("R18 repetition validity is not boolean")
            if _canonical(repetition["provenance"]) != _canonical(provenance):
                raise ArtifactError("R18 repetition provenance differs from its candidate")
            if repetition["valid"]:
                if repetition["invalidity_reason"] is not None:
                    raise ArtifactError("a valid R18 repetition has an invalidity reason")
                valid_values.append(_positive_number(
                    repetition["decile_10_value"], "R18 decile-10 value"))
            elif repetition["invalidity_reason"] not in R18_INVALIDITY_REASONS \
                    or repetition["decile_10_value"] is not None:
                raise ArtifactError("an invalid R18 repetition is not fail-closed")
        if len(valid_values) != 3:
            raise ArtifactError("R18 publication requires exactly three valid repetitions")
        reported = _positive_number(candidate["reported_value"], "R18 reported value")
        if reported != statistics.median(valid_values):
            raise ArtifactError("R18 reported value is not the median of its valid repetitions")
        key = (candidate["candidate_kind"], candidate["cell_id"], _canonical(candidate["tuple"]),
               candidate["metric_id"])
        if key in seen:
            raise ArtifactError("duplicate R18 aggregate-row identity")
        seen.add(key)
        comparable_provenance = {
            name: value for name, value in provenance.items() if name != "write_caps"
        }
        kind = candidate["candidate_kind"]
        cells_by_kind.setdefault(kind, set()).add(candidate["cell_id"])
        if per_kind_provenance.setdefault(kind, _canonical(comparable_provenance)) \
                != _canonical(comparable_provenance):
            raise ArtifactError("R18 candidate provenance is spliced across adjacency legs")
        validated.append(candidate)
    if candidates:
        expected_cells = {
            "cell.write.adjacency_small_batch_grax_embedded",
            "cell.write.adjacency_large_batch_grax_embedded",
        }
        if "baseline" not in cells_by_kind:
            raise ArtifactError("R18 publication requires a complete baseline bundle")
        if any(cells != expected_cells for cells in cells_by_kind.values()):
            raise ArtifactError("each R18 candidate kind requires both adjacency legs")
    return validated


# RD-014 one-release legacy supplemental IDs (Phase R Slice 8j): each maps to its canonical fact and
# keeps the presentation it was published with, so historical artifacts still validate exactly.
LEGACY_SUPPLEMENTAL_FACTS = {
    "storage.grax.file_bytes": ("storage.grax.physical_bytes", {
        "label": "Grax on-disk file bytes", "note": "allocated file footprint"}),
    "storage.grax.live_bytes": ("storage.grax.logical_bytes", {
        "label": "Grax live bytes", "note": "live-data footprint"}),
}


def validate_supplemental(entries):
    """Validate R22 facts that are intentionally outside R28's measurement tuple."""
    if not isinstance(entries, list) or not len(SUPPLEMENTAL_FACTS) <= len(entries) \
            <= len(SUPPLEMENTAL_FACTS) + len(LEGACY_SUPPLEMENTAL_FACTS):
        raise ArtifactError("supplemental inventory is not the complete registered set")
    supplied = {}
    seen = set()
    for entry in entries:
        if not isinstance(entry, dict):
            raise ArtifactError("supplemental fact fields are not exact")
        raw_fields = {"fact_id", "value"}
        canonical_fields = raw_fields | {
            "section", "label", "unit", "note", "value_kind", "nullable", "render_template",
        }
        if set(entry) not in (raw_fields, canonical_fields):
            raise ArtifactError("supplemental fact fields are not exact")
        fact_id = entry["fact_id"]
        if fact_id in LEGACY_SUPPLEMENTAL_FACTS:
            canonical_id, presentation = LEGACY_SUPPLEMENTAL_FACTS[fact_id]
            template = {**SUPPLEMENTAL_FACTS[canonical_id], **presentation}
        elif fact_id in SUPPLEMENTAL_FACTS:
            canonical_id, template = fact_id, SUPPLEMENTAL_FACTS[fact_id]
        else:
            raise ArtifactError("supplemental fact identity is not registered")
        if fact_id in seen:
            raise ArtifactError("duplicate supplemental fact identity")
        seen.add(fact_id)
        if set(entry) == canonical_fields \
                and any(entry[field] != expected for field, expected in template.items()):
            raise ArtifactError("supplemental presentation metadata differs from its registry")
        value = entry["value"]
        if value is None:
            if not template["nullable"]:
                raise ArtifactError("required supplemental fact value is null")
        elif template["value_kind"] == "integer":
            if type(value) is not int or value < 0:
                raise ArtifactError("supplemental fact value is not a non-negative integer")
        elif type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise ArtifactError("supplemental fact value is not a non-negative finite number")
        if canonical_id in supplied:
            # Type identity too: 1 == 1.0 == True in Python.
            if type(supplied[canonical_id]) is not type(value) or supplied[canonical_id] != value:
                raise ArtifactError("legacy and canonical supplemental facts disagree")
            continue
        supplied[canonical_id] = value
    if set(supplied) != set(SUPPLEMENTAL_FACTS):
        raise ArtifactError("supplemental fact registry coverage is incomplete")
    return [
        {"fact_id": fact_id, "value": supplied[fact_id], **SUPPLEMENTAL_FACTS[fact_id]}
        for fact_id in sorted(SUPPLEMENTAL_FACTS)
    ]


def validate_capability_matrix(entries):
    if not isinstance(entries, list) or not entries:
        raise ArtifactError("capability matrix projection is empty or malformed")
    seen = set()
    validated = []
    expected_ids = sorted(EXPECTED_MATRIX_METADATA)
    if [entry.get("id") if isinstance(entry, dict) else None for entry in entries] != expected_ids:
        raise ArtifactError("capability matrix ids are not in canonical exact order")
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {"id", "metadata"} \
                or entry["id"] not in CLAIM_TEMPLATES or entry["id"] in seen:
            raise ArtifactError("capability matrix identity is missing, duplicate, or extra")
        seen.add(entry["id"])
        metadata = entry["metadata"]
        if not isinstance(metadata, list) or not metadata:
            raise ArtifactError("capability matrix metadata is empty")
        previous = None
        decoded = {}
        for pair in metadata:
            if not isinstance(pair, dict) or set(pair) != {"key", "value"} \
                    or not isinstance(pair["key"], str) or not isinstance(pair["value"], str) \
                    or SAFE.fullmatch(pair["key"]) is None or SAFE.fullmatch(pair["value"]) is None \
                    or pair["key"] in decoded or (previous is not None and pair["key"] <= previous):
                raise ArtifactError("capability matrix metadata is not canonical")
            decoded[pair["key"]] = pair["value"]
            previous = pair["key"]
        status = decoded.pop("status", None)
        if not isinstance(status, str) or SAFE.fullmatch(status) is None:
            raise ArtifactError("capability matrix status is malformed")
        if decoded != EXPECTED_MATRIX_METADATA[entry["id"]]:
            raise ArtifactError("capability matrix metadata is stale or contradictory")
        decoded["status"] = status
        validated.append((entry, decoded))
    if seen != set(CLAIM_TEMPLATES) or validated[0][0]["id"] != CAPABILITY_MATRIX_ID:
        raise ArtifactError("capability matrix is not the exact R14 shipped subset")
    return validated


def derive_claims_and_guidance(entries):
    validated = validate_capability_matrix(entries)
    metadata = {entry["id"]: decoded for entry, decoded in validated}
    matrix = metadata[CAPABILITY_MATRIX_ID]
    limits = metadata["cap.a4.unwind.limits"]
    subset = metadata["cap.a4.unwind.subset"]
    if matrix.get("schema_version") != "1" or matrix.get("oracle") != "r22":
        raise ArtifactError("capability matrix heading is not frozen")
    exclusions = matrix.get("exclusions", "").split(",")
    if exclusions != ["merge", "bolt", "general_batching", "cross_request_transactions"]:
        raise ArtifactError("capability matrix exclusions are not frozen")
    if limits.get("max_rows") != "1000000" \
            or limits.get("max_unwind_list_len") != "1000000" \
            or limits.get("byte_policy") != "shared_governor_reserve_before_clone":
        raise ArtifactError("matrix limits do not match the shipped bounds")
    if subset.get("empty_input") != "null_or_empty_list_zero_rows,other_value_singleton":
        raise ArtifactError("matrix empty/singleton semantics are stale")
    claims = [
        {"capability_id": entry["id"], "status": decoded["status"],
         "text": CLAIM_TEMPLATES[entry["id"]]}
        for entry, decoded in validated
    ]
    guidance = {
        "claim_surface_id": CLAIM_SURFACE_ID,
        "limits_capability_id": "cap.a4.unwind.limits",
        "subset_capability_id": "cap.a4.unwind.subset",
        "max_unwind_list_len": 1_000_000,
        "max_rows": 1_000_000,
        "byte_admission": (
            "shared MemoryGovernor policy shared_governor_reserve_before_clone; no separate "
            "numeric statement-byte cap"
        ),
        "empty_and_scalar": "null or empty list yields zero rows; another admitted scalar is a singleton",
        "http_request_bytes": HTTP_BYTE_CAPS["max_request_bytes"],
        "http_response_bytes": HTTP_BYTE_CAPS["max_response_bytes"],
        "chunking": (
            "each chunk is one independent ordinary auto-commit statement/request; cancellation and "
            "durable-commit truth remain per request"
        ),
        "explicit_exclusions": [
            "cross-request transactions", "MERGE", "Bolt support for R15", "group commit",
            "general batching language",
        ],
    }
    return claims, guidance


def _measurement_key(cell_id, resolved, qualifiers, metric_id):
    return (cell_id, _canonical(resolved), _canonical(qualifiers), metric_id)


def validate_completeness(rows, candidates):
    """R28 check (1): every producer-ready publishable coordinate has every applicable metric."""
    actual_rows = {
        _measurement_key(row["cell_id"], row["tuple"], row["qualifiers"], row["metric_id"])
        for row in rows
    }
    actual_adjacency = {
        _measurement_key(candidate["cell_id"], candidate["tuple"], candidate["qualifiers"],
                         candidate["metric_id"])
        for candidate in candidates
    }
    for row in rows:
        family = _resolve_family(row)
        if family.producer_readiness != "ready":
            raise ArtifactError("a non-ready cell cannot publish measurement evidence")
    required_rows = set()
    required_adjacency = set()
    for family in report_surface.FAMILIES.values():
        if family.classification != "publishable" or family.producer_readiness != "ready":
            continue
        qualifiers = {} if family.cache_state is None else {"cache_state": family.cache_state}
        target = required_adjacency if family.leg in ADJACENCY_LEGS else required_rows
        for resolved in coordinates(family):
            for metric_id in family.metrics:
                target.add(_measurement_key(family.cell_id, resolved, qualifiers, metric_id))
    missing_rows = required_rows - actual_rows
    missing_adjacency = required_adjacency - actual_adjacency
    if missing_rows:
        raise ArtifactError("a producer-ready cell is missing a required measurement row")
    if missing_adjacency:
        raise ArtifactError("a producer-ready adjacency cell is missing valid candidate evidence")
    return True


def _sort_artifact(rows, candidates, supplemental):
    return (
        sorted(rows, key=lambda row: _measurement_key(
            row["cell_id"], row["tuple"], row["qualifiers"], row["metric_id"])),
        sorted(candidates, key=lambda candidate: (
            candidate["cell_id"], candidate["candidate_kind"], candidate["metric_id"],
        )),
        sorted(supplemental, key=lambda entry: entry["fact_id"]),
    )


def derive_complement():
    """The complement, derived by evaluating rules W1-W3 over *every* registered family.

    Evaluating only the families already marked excluded would be circular: a W1/W2 coordinate
    mis-marked publishable would silently vanish from the complement. So each family is checked in
    both directions — an admissible coordinate must be publishable, an inadmissible one must be
    excluded under exactly its derived rule and reason — and a W3 coordinate is a defect rather than
    an exclusion, because rule W3 mints no cell id at all.
    """
    derived = []
    seen = set()
    for family in report_surface.FAMILIES.values():
        rule = excluded_by_rule(family.engine, family.transport, family.leg)
        if rule is not None and rule[0] == "W3":
            raise ArtifactError("rule W3 mints no cell id for this coordinate")
        if rule is None:
            if family.classification != "publishable" or family.exclusion_reason is not None \
                    or family.exclusion_rule is not None:
                raise ArtifactError("an admissible coordinate is classified excluded")
            continue
        if family.classification != "excluded":
            raise ArtifactError("an inadmissible coordinate is not classified excluded")
        if rule[0] != family.exclusion_rule or rule[1] != family.exclusion_reason:
            raise ArtifactError("declared exclusion is not derivable from the applicability relation")
        if rule[1] in FORBIDDEN_EXCLUSION_REASONS or rule[1] not in EXCLUSION_REASONS:
            raise ArtifactError("derived exclusion reason is outside the closed set")
        if family.cell_id in seen:
            continue
        seen.add(family.cell_id)
        derived.append({"cell_id": family.cell_id, "classification": "excluded",
                        "exclusion_reason": rule[1]})
    return sorted(derived, key=lambda entry: entry["cell_id"])


def validate_complement(entries):
    """Require the artifact's complement to equal the rule-derived one, exactly."""
    if not isinstance(entries, list):
        raise ArtifactError("artifact complement is not a list")
    seen = set()
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {
            "cell_id", "classification", "exclusion_reason",
        } or entry["classification"] != "excluded":
            raise ArtifactError("complement entry fields are not exact")
        reason = entry["exclusion_reason"]
        if reason in FORBIDDEN_EXCLUSION_REASONS:
            raise ArtifactError("forbidden exclusion reason")
        if reason not in EXCLUSION_REASONS:
            raise ArtifactError("exclusion reason is outside the closed set")
        cell_id = entry["cell_id"]
        if not isinstance(cell_id, str) or report_surface.family_for(cell_id, None) is None:
            raise ArtifactError("complement names a cell outside the typed surface")
        if cell_id in seen:
            raise ArtifactError("duplicate complement entry")
        seen.add(cell_id)
    derived = derive_complement()
    if sorted(entries, key=lambda entry: entry["cell_id"]) != derived:
        raise ArtifactError("complement does not match the derived applicability relation")
    return derived


def validate_minimum(entries):
    """Require section 8's floor to be non-empty, publishable, warm, and outside the complement."""
    floor = report_surface.MINIMUM_PUBLISHABLE_SET
    if not floor:
        raise ArtifactError("the minimum publishable set is empty")
    excluded = {entry["cell_id"] for entry in entries}
    covered = 0
    for cell_id, cache_state in floor:
        family = report_surface.family_for(cell_id, cache_state)
        if family is None:
            raise ArtifactError("a floor member is absent from the typed surface")
        if family.classification != "publishable":
            raise ArtifactError("a floor member is not publishable")
        if cell_id in excluded:
            raise ArtifactError("a floor member is classified excluded")
        if family.kind == "read":
            if cache_state != "warm":
                raise ArtifactError("a read floor member is not its warm instance")
            if tuple(family.workloads) != report_surface.WORKLOADS \
                    or tuple(family.concurrencies) != report_surface.CONCURRENCIES:
                raise ArtifactError("a read floor member is not the full canonical sweep")
        covered += len(coordinates(family))
    if covered != len(report_surface.minimum_coordinates()):
        raise ArtifactError("floor expansion does not match its declared coordinates")
    return floor


def validate_artifact(document):
    input_fields = {
        "schema_version", "kind", "rows", "adjacency_candidates", "excluded_cells", "supplemental",
        "capability_matrix",
    }
    canonical_fields = input_fields | {"producer_readiness", "claims", "guidance"}
    if not isinstance(document, dict) or set(document) not in (input_fields, canonical_fields) \
            or type(document["schema_version"]) is not int \
            or document["schema_version"] != SCHEMA_VERSION \
            or document["kind"] != ARTIFACT_KIND:
        raise ArtifactError("input is not a structured benchmark report artifact")
    readiness = report_surface.readiness_entries()
    if "producer_readiness" in document and document["producer_readiness"] != readiness:
        raise ArtifactError("producer readiness does not match the frozen typed surface")
    complement = validate_complement(document["excluded_cells"])
    validate_minimum(complement)
    rows = validate_rows(document["rows"])
    candidates = validate_adjacency_candidates(document["adjacency_candidates"])
    supplemental = validate_supplemental(document["supplemental"])
    claims, guidance = derive_claims_and_guidance(document["capability_matrix"])
    if "claims" in document and document["claims"] != claims:
        raise ArtifactError("supplied report claims contradict their matrix derivation")
    if "guidance" in document and document["guidance"] != guidance:
        raise ArtifactError("supplied guidance contradicts its matrix derivation")
    rows, candidates, supplemental = _sort_artifact(rows, candidates, supplemental)
    return {
        "schema_version": SCHEMA_VERSION,
        "kind": ARTIFACT_KIND,
        "rows": rows,
        "adjacency_candidates": candidates,
        "excluded_cells": complement,
        "producer_readiness": readiness,
        "supplemental": supplemental,
        "capability_matrix": document["capability_matrix"],
        "claims": claims,
        "guidance": guidance,
    }


def validate_publication(document):
    """Validate and canonicalize a publishable artifact, including all four R28 checks."""
    canonical = validate_artifact(document)
    validate_completeness(canonical["rows"], canonical["adjacency_candidates"])
    return canonical


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    try:
        args.out.unlink(missing_ok=True)
        atomic_write(args.out, validate_artifact(read_json(args.artifact)))
    except (ArtifactError, OSError, ValueError) as error:
        args.out.unlink(missing_ok=True)
        print(f"benchmark report artifact rejected: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
