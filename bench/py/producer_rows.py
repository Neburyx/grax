#!/usr/bin/env python3
"""Bind measured Stats dictionaries to the closed Phase 6B report-row contract."""

from __future__ import annotations

import json
from pathlib import Path

import report_artifact
import report_surface

STATS_FIELDS = {"ops", *report_surface.STATS_METRICS}
MAX_COMMON_PROVENANCE_BYTES = 256 * 1024


class ProducerRowError(ValueError):
    pass


def bounded_json(path: str, limit: int) -> object:
    try:
        with Path(path).open("rb") as handle:
            raw = handle.read(limit + 1)
    except OSError as error:
        raise ProducerRowError("structured provenance input is unreadable") from error
    if not raw or len(raw) > limit:
        raise ProducerRowError("structured provenance input is empty or oversized")
    try:
        return json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ProducerRowError("structured provenance input is not valid JSON") from error


def load_provenance(common_path: str, resource_path: str, engine: str,
                    ceiling_mib: int | None = None,
                    cache_mib: int | None = None) -> dict[str, object]:
    # Neo4j's mandated ordered SHOW SETTINGS projection is variable-sized and legitimately larger
    # than the small Grax-only identity. Keep it bounded independently of the full report artifact.
    common = bounded_json(common_path, MAX_COMMON_PROVENANCE_BYTES)
    resource = bounded_json(resource_path, 1024)
    if engine == "grax":
        application = {"ceiling_mib": ceiling_mib, "cache_mib": cache_mib}
    elif engine == "neo4j":
        if ceiling_mib is not None or cache_mib is not None:
            raise ProducerRowError("Neo4j provenance does not accept Grax application limits")
        application = dict(report_artifact.NEO4J_APPLICATION_ENVELOPE)
    else:
        raise ProducerRowError("unknown producer engine")
    return {"common": common, "resource_envelope": {
        "os": resource, "application": application,
    }}


def _resolve_family(coordinate: dict[str, object], cache_state: str | None):
    matches = []
    for family in report_surface.FAMILIES.values():
        if family.cache_state != cache_state or family.classification == "excluded" \
                or family.producer_readiness != "ready":
            continue
        if coordinate in report_surface.coordinates(family):
            matches.append(family)
    if len(matches) != 1:
        raise ProducerRowError("coordinate is not one producer-ready report family")
    return matches[0]


def validate_request(*, engine: str, transport: str, leg: str | None,
                     workload: str | None, dialect: str | None,
                     concurrency: int | None, batch_size: int | None,
                     cache_state: str | None, sample_ops: int) -> None:
    """Reject a non-canonical structured measurement before its transport is opened."""
    coordinate = {
        "engine": engine, "transport": transport, "leg": leg, "workload": workload,
        "dialect": dialect, "concurrency": concurrency, "batch_size": batch_size,
    }
    family = _resolve_family(coordinate, cache_state)
    if type(sample_ops) is not int \
            or sample_ops != report_surface.expected_sample_ops(family, coordinate):
        raise ProducerRowError("structured request is not a canonical sample coordinate")


def rows_from_stats(stats: object, *, engine: str, transport: str,
                    leg: str | None, workload: str | None, dialect: str | None,
                    concurrency: int | None, batch_size: int | None,
                    cache_state: str | None,
                    base_provenance: object) -> list[dict[str, object]]:
    if not isinstance(stats, dict) or set(stats) != STATS_FIELDS:
        raise ProducerRowError("Stats fields are incomplete or contain metadata")
    coordinate = {
        "engine": engine, "transport": transport, "leg": leg, "workload": workload,
        "dialect": dialect, "concurrency": concurrency, "batch_size": batch_size,
    }
    family = _resolve_family(coordinate, cache_state)
    validate_request(**coordinate, cache_state=cache_state, sample_ops=stats["ops"])
    if not isinstance(base_provenance, dict) or set(base_provenance) != {
            "common", "resource_envelope"}:
        raise ProducerRowError("base provenance fields are not exact")
    provenance = dict(base_provenance)
    provenance["sample_ops"] = stats["ops"]
    if family.engine == "grax" and family.transport == "http":
        provenance["http_byte_caps"] = dict(report_artifact.HTTP_BYTE_CAPS)
    if family.engine == "grax" and family.kind == "write":
        provenance["write_caps"] = dict(report_artifact.WRITE_CAPS)
    if family.engine == "grax" and family.leg in report_surface.UNWIND_LEGS:
        provenance["unwind_caps"] = dict(report_artifact.UNWIND_CAPS)
    qualifiers = {} if cache_state is None else {"cache_state": cache_state}
    rows = [{
        "cell_id": family.cell_id,
        "tuple": dict(coordinate),
        "qualifiers": dict(qualifiers),
        "metric_id": f"metric.{metric}",
        "value": stats[metric],
        "provenance": provenance,
    } for metric in report_surface.STATS_METRICS]
    try:
        report_artifact.validate_rows(rows)
    except report_artifact.ArtifactError as error:
        raise ProducerRowError(str(error)) from error
    return rows
