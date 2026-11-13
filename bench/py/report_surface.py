#!/usr/bin/env python3
"""The frozen benchmark-surface type system: metrics, cell families, applicability, and the floor.

Pure data and pure functions. Every value here restates `plan/v1/6b/benchmark-surface-schema.md`
(itself a restatement of `plan/v1/6b/benchmark-manifest.md` section 8) rather than deriving a new one,
so the R28 predicate iterates a declared finite surface instead of a seven-way Cartesian product.
"""

from __future__ import annotations

from collections import namedtuple

SCHEMA_VERSION = 1

#: Schema section 5.1's eight `Stats` fields, in its own order. `metric.<name>` is the published id.
STATS_METRICS = (
    "ops_per_sec", "mean_ms", "p50_ms", "p90_ms", "p99_ms", "max_ms", "rows_total", "wall_secs",
)
STATS_METRIC_IDS = tuple(f"metric.{name}" for name in STATS_METRICS)
MARGINAL_ADJACENCY_METRIC = "metric.marginal_edge_ingest_throughput"
SUSTAINED_ADJACENCY_METRIC = "metric.sustained_edge_ingest_throughput"

METRIC_UNITS = {
    "metric.ops_per_sec": "ops/sec",
    "metric.mean_ms": "ms",
    "metric.p50_ms": "ms",
    "metric.p90_ms": "ms",
    "metric.p99_ms": "ms",
    "metric.max_ms": "ms",
    "metric.rows_total": "count",
    "metric.wall_secs": "sec",
    MARGINAL_ADJACENCY_METRIC: "edges/sec",
    SUSTAINED_ADJACENCY_METRIC: "edges/sec",
}

WORKLOADS = (
    "point_lookup", "one_hop", "two_hop", "var_len_1_3", "degree", "country_count", "range_scan",
)
COLD_WORKLOADS = ("point_lookup", "one_hop", "two_hop")
#: Manifest section 5 caps these two workloads at 20 timed operations in both runners, at every
#: dialect and concurrency.
SCAN_WORKLOADS = ("country_count", "range_scan")
#: Manifest section 5's canonical `run-all.sh` sample sizes, pinned per family rather than left as
#: "whatever the run reported": a short run is incomplete evidence, not a smaller publishable cell.
FULL_SWEEP_OPS = 2000
SCAN_OPS = 20
EMBEDDED_PARAM_OPS = 20
COLD_OPS = 200
WRITE_OPS = 1000
CONCURRENCIES = (1, 4, 16)
SINGLE = (1,)
CACHE_STATES = ("warm", "cold")

TUPLE_FIELDS = (
    "engine", "transport", "leg", "workload", "dialect", "concurrency", "batch_size",
)

#: Core-P6B-R28's own three values. Never a fourth.
EXCLUSION_REASONS = ("out-of-scope-capability", "engine-asymmetry", "dimension-inapplicable")
#: R28 forbids these two as exclusion reasons: a producer-ready cell without a number is red.
FORBIDDEN_EXCLUSION_REASONS = ("harness-gap", "producer-not-implemented")
READINESS_STATES = ("ready", "not-ready", "qualified-unclaimed")

ADJACENCY_LEGS = ("adjacency_ingest_small_batch", "adjacency_ingest_large_batch")
#: Legs whose statement contains `UNWIND`, and therefore carry `provenance.unwind_caps` (section 5.2).
UNWIND_LEGS = ("unwind", "update_unwind", "relationship_create")

UNWIND_CAPABILITIES = (
    "cap.a4.unwind.subset", "cap.a4.unwind.limits", "cap.a4.plan_shape.unwind_generator",
)
CORRELATED_SEEK_CAPABILITIES = (
    "cap.a3.index_seek.correlated", "cap.a3.plan_shape.value_anchored_seeding",
)
R16_EXECUTION_CAPABILITIES = (
    "cap.a1.relationship_create.two_anchor",
    "cap.a3.index_seek.correlated",
    "cap.a3.plan_shape.value_anchored_seeding",
    "cap.a4.unwind.subset",
    "cap.a4.unwind.limits",
    "cap.a4.plan_shape.unwind_generator",
    "cap.a1.relationship_create.grammar",
)
R16_SEMANTIC_DEPENDENCIES = (
    "cap.a1.relationship_create.bounded_product", "cap.a1.relationship_create.multiplicity",
)

Family = namedtuple("Family", (
    "cell_id", "kind", "engine", "transport", "dialect", "leg", "batch_size", "workloads",
    "concurrencies", "cache_state", "classification", "exclusion_reason", "exclusion_rule",
    "requires_capabilities", "semantic_dependencies", "metrics", "cells", "producer_readiness",
    "readiness_qualification",
))


def _read(cell_id, engine, transport, dialect, workloads, concurrencies, cache_state, cells,
          readiness="ready"):
    return Family(
        cell_id=cell_id, kind="read", engine=engine, transport=transport, dialect=dialect, leg=None,
        batch_size=None, workloads=workloads, concurrencies=concurrencies, cache_state=cache_state,
        classification="publishable", exclusion_reason=None, exclusion_rule=None,
        requires_capabilities=(), semantic_dependencies=(), metrics=STATS_METRIC_IDS, cells=cells,
        producer_readiness=readiness, readiness_qualification=None,
    )


def _write(cell_id, engine, transport, leg, batch_size, capabilities=(), semantic=(),
           metrics=STATS_METRIC_IDS, classification="publishable", exclusion_reason=None,
           exclusion_rule=None, readiness="ready", qualification=None):
    return Family(
        cell_id=cell_id, kind="write", engine=engine, transport=transport, dialect=None, leg=leg,
        batch_size=batch_size, workloads=None, concurrencies=None, cache_state=None,
        classification=classification, exclusion_reason=exclusion_reason,
        exclusion_rule=exclusion_rule, requires_capabilities=capabilities,
        semantic_dependencies=semantic, metrics=metrics, cells=1,
        producer_readiness=None if classification == "excluded" else readiness,
        readiness_qualification=qualification,
    )


_READ_FAMILIES = (
    # Section 7.1's warm read families.
    _read("cell.read.grax_embedded_literal", "grax", "embedded", "literal",
          WORKLOADS, CONCURRENCIES, "warm", 21),
    _read("cell.read.grax_embedded_param_pair", "grax", "embedded", "param",
          ("point_lookup", "one_hop"), SINGLE, "warm", 2),
    _read("cell.read.grax_embedded_param_gap", "grax", "embedded", "param",
          ("two_hop", "var_len_1_3", "degree", "country_count", "range_scan"), SINGLE, "warm", 5,
          readiness="not-ready"),
    _read("cell.read.grax_http_literal", "grax", "http", "grax_literal",
          WORKLOADS, CONCURRENCIES, "warm", 21),
    _read("cell.read.grax_http_param", "grax", "http", "grax_param",
          WORKLOADS, CONCURRENCIES, "warm", 21, readiness="not-ready"),
    _read("cell.read.neo4j_bolt_param", "neo4j", "bolt", "neo4j_param",
          WORKLOADS, CONCURRENCIES, "warm", 21),
    _read("cell.read.neo4j_bolt_literal_pair", "neo4j", "bolt", "neo4j_literal",
          ("point_lookup", "one_hop", "two_hop", "var_len_1_3", "degree"), SINGLE, "warm", 5),
    _read("cell.read.neo4j_bolt_literal_scan", "neo4j", "bolt", "neo4j_literal",
          ("country_count", "range_scan"), SINGLE, "warm", 2),
    # Section 7.4: the cold instances reuse their warm counterpart's id and differ only by qualifier.
    _read("cell.read.grax_embedded_literal", "grax", "embedded", "literal",
          COLD_WORKLOADS, SINGLE, "cold", 3),
    _read("cell.read.neo4j_bolt_param", "neo4j", "bolt", "neo4j_param",
          COLD_WORKLOADS, SINGLE, "cold", 3),
    _read("cell.read.grax_http_literal", "grax", "http", "grax_literal",
          COLD_WORKLOADS, SINGLE, "cold", 3, readiness="not-ready"),
)

_WRITE_FAMILIES = (
    # Section 7.2's pre-existing legs.
    _write("cell.write.autocommit_embedded", "grax", "embedded", "autocommit", None),
    _write("cell.write.batch_txn_embedded", "grax", "embedded", "batch_txn", 1000),
    _write("cell.write.update_embedded", "grax", "embedded", "update", None),
    _write("cell.write.unwind_embedded", "grax", "embedded", "unwind", 1000,
           capabilities=UNWIND_CAPABILITIES),
    _write("cell.write.autocommit_http", "grax", "http", "autocommit", None),
    _write("cell.write.update_http", "grax", "http", "update", None),
    _write("cell.write.batch_txn_http", "grax", "http", "batch_txn", 1000,
           classification="excluded", exclusion_reason="out-of-scope-capability",
           exclusion_rule="W1", metrics=()),
    _write("cell.write.unwind_http", "grax", "http", "unwind", 1000,
           capabilities=UNWIND_CAPABILITIES),
    _write("cell.write.autocommit_bolt", "neo4j", "bolt", "autocommit", None),
    _write("cell.write.batch_txn_bolt", "neo4j", "bolt", "batch_txn", 1000),
    _write("cell.write.unwind_bolt", "neo4j", "bolt", "unwind", 1000),
    _write("cell.write.update_bolt", "neo4j", "bolt", "update", None),
    # Section 7.3: R15, R16, and R18.
    _write("cell.write.update_unwind_embedded", "grax", "embedded", "update_unwind", 1000,
           capabilities=CORRELATED_SEEK_CAPABILITIES + UNWIND_CAPABILITIES),
    _write("cell.write.update_unwind_http", "grax", "http", "update_unwind", 1000,
           capabilities=CORRELATED_SEEK_CAPABILITIES + UNWIND_CAPABILITIES),
    _write("cell.write.update_unwind_bolt", "neo4j", "bolt", "update_unwind", 1000,
           classification="excluded", exclusion_reason="dimension-inapplicable",
           exclusion_rule="W2", metrics=()),
    _write("cell.write.r16_grax_embedded", "grax", "embedded", "relationship_create", 1000,
           capabilities=R16_EXECUTION_CAPABILITIES, semantic=R16_SEMANTIC_DEPENDENCIES),
    _write("cell.write.r16_grax_http", "grax", "http", "relationship_create", 1000,
           capabilities=R16_EXECUTION_CAPABILITIES, semantic=R16_SEMANTIC_DEPENDENCIES),
    _write("cell.write.r16_neo4j_bolt", "neo4j", "bolt", "relationship_create", 1000),
    _write("cell.write.adjacency_small_batch_grax_embedded", "grax", "embedded",
           "adjacency_ingest_small_batch", 1, metrics=(MARGINAL_ADJACENCY_METRIC,),
           readiness="not-ready"),
    _write("cell.write.adjacency_large_batch_grax_embedded", "grax", "embedded",
           "adjacency_ingest_large_batch", 100_000, metrics=(SUSTAINED_ADJACENCY_METRIC,),
           readiness="not-ready"),
    _write("cell.write.adjacency_small_batch_neo4j", "neo4j", "bolt",
           "adjacency_ingest_small_batch", 1, classification="excluded",
           exclusion_reason="dimension-inapplicable", exclusion_rule="W2", metrics=()),
    _write("cell.write.adjacency_large_batch_neo4j", "neo4j", "bolt",
           "adjacency_ingest_large_batch", 100_000, classification="excluded",
           exclusion_reason="dimension-inapplicable", exclusion_rule="W2", metrics=()),
)

#: Keyed by `(cell_id, cache_state)`, so section 7.4's cold instances share their warm id.
FAMILIES = {
    (family.cell_id, family.cache_state): family
    for family in _READ_FAMILIES + _WRITE_FAMILIES
}

#: Section 8's floor: the three canonical full-sweep read families, warm, plus every R16 write cell.
MINIMUM_PUBLISHABLE_SET = (
    ("cell.read.grax_embedded_literal", "warm"),
    ("cell.read.grax_http_literal", "warm"),
    ("cell.read.neo4j_bolt_param", "warm"),
    ("cell.write.r16_grax_embedded", None),
    ("cell.write.r16_grax_http", None),
    ("cell.write.r16_neo4j_bolt", None),
)


def excluded_by_rule(engine, transport, leg):
    """Derive an exclusion from section 3's rules W1-W3, or `None` when the coordinate is admissible.

    Section 3 requires every exclusion be derived from a stated rule rather than hand-declared per
    cell, so this function — not the family table — is the authority the table is checked against.
    """
    if leg == "batch_txn" and transport == "http":
        return ("W1", "out-of-scope-capability")
    if engine == "neo4j" and leg in ADJACENCY_LEGS + ("update_unwind",):
        return ("W2", "dimension-inapplicable")
    if engine == "grax" and leg in ADJACENCY_LEGS and transport != "embedded":
        return ("W3", "dimension-inapplicable")
    return None


def family_for(cell_id, cache_state):
    return FAMILIES.get((cell_id, cache_state))


def coordinates(family):
    """Expand a family into its declared coordinate tuples, `None` for every `N/A` dimension."""
    if family.kind == "read":
        return tuple(
            {"engine": family.engine, "transport": family.transport, "leg": None,
             "workload": workload, "dialect": family.dialect, "concurrency": concurrency,
             "batch_size": None}
            for workload in family.workloads for concurrency in family.concurrencies
        )
    return (
        {"engine": family.engine, "transport": family.transport, "leg": family.leg,
         "workload": None, "dialect": None, "concurrency": None, "batch_size": family.batch_size},
    )


def minimum_coordinates():
    """Every coordinate the section 8 floor covers, as `(cell_id, cache_state, tuple)` triples."""
    expanded = []
    for cell_id, cache_state in MINIMUM_PUBLISHABLE_SET:
        family = FAMILIES[(cell_id, cache_state)]
        for coordinate in coordinates(family):
            expanded.append((cell_id, cache_state, coordinate))
    return tuple(expanded)


def excluded_families():
    return tuple(
        family for family in FAMILIES.values() if family.classification == "excluded"
    )


def readiness_entries():
    """The manifest §8 producer-readiness projection, separate from publishability."""
    entries = []
    for family in FAMILIES.values():
        if family.classification == "excluded":
            if family.producer_readiness is not None or family.readiness_qualification is not None:
                raise ValueError("an excluded family cannot carry producer readiness")
            continue
        if family.producer_readiness not in READINESS_STATES:
            raise ValueError("a publishable family has no frozen producer-readiness state")
        if (family.producer_readiness == "qualified-unclaimed") \
                != (family.readiness_qualification is not None):
            raise ValueError("only qualified-unclaimed families carry a qualification")
        entries.append({
            "cell_id": family.cell_id,
            "qualifiers": {} if family.cache_state is None
            else {"cache_state": family.cache_state},
            "state": family.producer_readiness,
            "qualification": family.readiness_qualification,
        })
    return sorted(entries, key=lambda entry: (
        entry["cell_id"], entry["qualifiers"].get("cache_state", ""),
    ))


def expected_sample_ops(family, resolved):
    """Manifest section 5's pinned timed sample size for one coordinate, or `None` where none applies.

    Section 5 enumerates the read counts completely (2,000 full-sweep, 20 for scans at any dialect,
    20 for the embedded `param` companion leg, 200 cold) and pins `run-all.sh`'s 1,000-op write
    sample. A batched write leg takes one timed sample per statement rather than per row (manifest
    section 2), so its sample size is the statement count that 1,000 ops at its declared batch size
    produces — which is exactly what R15's merged evidence reports.
    """
    if family.leg in ADJACENCY_LEGS:
        return None
    if family.kind == "read":
        if family.cache_state == "cold":
            return COLD_OPS
        if resolved["workload"] in SCAN_WORKLOADS:
            return SCAN_OPS
        if family.engine == "grax" and family.transport == "embedded" \
                and family.dialect == "param":
            return EMBEDDED_PARAM_OPS
        return FULL_SWEEP_OPS
    batch = family.batch_size or 1
    if WRITE_OPS % batch:
        raise ValueError("a write family's batch size does not divide its canonical sample")
    return WRITE_OPS // batch
