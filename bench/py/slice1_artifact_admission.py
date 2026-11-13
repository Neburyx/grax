#!/usr/bin/env python3
"""Fail-closed admission for Phase 0 Slice 1 comparable evidence only."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import re
import stat
import statistics
import sys
from pathlib import Path

MAX_INPUT_BYTES = 1 << 20
MAX_ARTIFACTS = 128
MAX_ARMS = 8
MAX_REPETITIONS = 16
MANIFEST_ID = "grax-phase0-host-i-058588946d24536b7-20260912T163136Z"
FILESYSTEM_UUID = "4145614c-9ada-4bd6-99be-44a51636f317"
KIND = "phase0_slice1_comparison"
# Applicability is trusted code, never an artifact-authored list that could waive a control.
PROFILES = {
    "physical_io_counter": "0xC0FF_EE00_1234_5678",
    "throwaway_spike": "0xC0FF_EE00_1234_5678",
}
NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}\Z")


class AdmissionError(ValueError):
    """The candidate is not admissible Slice 1 comparison evidence."""


def _exact_object(value: object, keys: set[str], label: str) -> dict[str, object]:
    if not isinstance(value, dict) or set(value) != keys:
        raise AdmissionError(f"{label} fields are not exact")
    return value


def _name(value: object, label: str) -> str:
    if not isinstance(value, str) or NAME.fullmatch(value) is None:
        raise AdmissionError(f"{label} is invalid")
    return value


def _integer(value: object, label: str) -> int:
    if type(value) is not int:
        raise AdmissionError(f"{label} is not an integer")
    return value


def _number(value: object, label: str) -> int | float:
    if type(value) not in (int, float) or not math.isfinite(value):
        raise AdmissionError(f"{label} is not a finite number")
    return value


def _utc_day(value: object, expected_day: str) -> None:
    if not isinstance(value, str) or not value.endswith("Z"):
        raise AdmissionError("artifact started_at is not UTC RFC3339")
    try:
        instant = dt.datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as error:
        raise AdmissionError("artifact started_at is not UTC RFC3339") from error
    if instant.tzinfo != dt.timezone.utc or instant.date().isoformat() != expected_day:
        raise AdmissionError("artifacts were not produced on the declared same UTC day")


def admit(document: object) -> dict[str, str]:
    root = _exact_object(
        document,
        {"schema_version", "kind", "profile", "comparison_id", "run_day", "artifacts", "summaries"},
        "comparison",
    )
    if _integer(root["schema_version"], "schema_version") != 1 or root["kind"] != KIND:
        raise AdmissionError("document is not a Phase 0 Slice 1 comparison")
    profile = root["profile"]
    if not isinstance(profile, str) or profile not in PROFILES:
        raise AdmissionError("comparison profile is not in the Slice 1 registry")
    comparison_id = _name(root["comparison_id"], "comparison_id")
    run_day = root["run_day"]
    if not isinstance(run_day, str):
        raise AdmissionError("run_day is invalid")
    try:
        if dt.date.fromisoformat(run_day).isoformat() != run_day:
            raise ValueError
    except ValueError as error:
        raise AdmissionError("run_day is invalid") from error

    artifacts = root["artifacts"]
    if not isinstance(artifacts, list) or not 1 <= len(artifacts) <= MAX_ARTIFACTS:
        raise AdmissionError("artifacts cardinality is invalid")
    expected_seed = PROFILES[profile]
    by_repetition: dict[int, list[dict[str, object]]] = {}
    engine_by_arm: dict[str, str] = {}
    values_by_arm: dict[str, list[int | float]] = {}
    seen: set[tuple[int, str]] = set()
    artifact_keys = {
        "arm_id", "storage_engine", "environment_id", "filesystem_uuid", "started_at",
        "repetition", "order", "cold_cache", "fixed_seed", "value",
    }
    for index, raw in enumerate(artifacts):
        artifact = _exact_object(raw, artifact_keys, f"artifact[{index}]")
        arm = _name(artifact["arm_id"], f"artifact[{index}].arm_id")
        engine = artifact["storage_engine"]
        if engine not in ("redb", "rocksdb"):
            raise AdmissionError(f"artifact[{index}] has invalid storage_engine")
        if artifact["environment_id"] != MANIFEST_ID:
            raise AdmissionError(f"artifact[{index}] does not reference the frozen environment")
        if artifact["filesystem_uuid"] != FILESYSTEM_UUID:
            raise AdmissionError(f"artifact[{index}] was not produced on the frozen filesystem")
        _utc_day(artifact["started_at"], run_day)
        repetition = _integer(artifact["repetition"], f"artifact[{index}].repetition")
        order = _integer(artifact["order"], f"artifact[{index}].order")
        if repetition < 1 or order < 1:
            raise AdmissionError("repetition and order must be positive")
        if artifact["cold_cache"] is not True:
            raise AdmissionError(f"artifact[{index}] is not a cold-cache arm")
        if artifact["fixed_seed"] != expected_seed:
            raise AdmissionError(f"artifact[{index}] does not use the profile's fixed seed")
        value = _number(artifact["value"], f"artifact[{index}].value")
        if (repetition, arm) in seen:
            raise AdmissionError("an arm is duplicated within a repetition")
        seen.add((repetition, arm))
        if arm in engine_by_arm and engine_by_arm[arm] != engine:
            raise AdmissionError("an arm changes storage_engine between repetitions")
        engine_by_arm[arm] = engine
        values_by_arm.setdefault(arm, []).append(value)
        by_repetition.setdefault(repetition, []).append(artifact)

    arms = set(engine_by_arm)
    if not 2 <= len(arms) <= MAX_ARMS:
        raise AdmissionError("comparison must contain between two and eight stable arms")
    repetitions = sorted(by_repetition)
    if repetitions != list(range(1, len(repetitions) + 1)) \
            or not 3 <= len(repetitions) <= MAX_REPETITIONS:
        raise AdmissionError("comparison requires three to sixteen contiguous repetitions")
    prior_order: list[str] | None = None
    for repetition in repetitions:
        rows = by_repetition[repetition]
        if {row["arm_id"] for row in rows} != arms or len(rows) != len(arms):
            raise AdmissionError("every repetition must contain every arm exactly once")
        if {row["order"] for row in rows} != set(range(1, len(arms) + 1)):
            raise AdmissionError("arm order is not contiguous within a repetition")
        order = [row["arm_id"] for row in sorted(rows, key=lambda row: row["order"])]
        if prior_order is not None and order != list(reversed(prior_order)):
            raise AdmissionError("arm order does not alternate by exact reversal")
        prior_order = order

    summaries = root["summaries"]
    if not isinstance(summaries, list) or len(summaries) != len(arms):
        raise AdmissionError("summaries must contain every arm exactly once")
    seen_summaries: set[str] = set()
    for index, raw in enumerate(summaries):
        summary = _exact_object(raw, {"arm_id", "median", "spread_min", "spread_max"},
                                f"summary[{index}]")
        arm = _name(summary["arm_id"], f"summary[{index}].arm_id")
        if arm not in arms or arm in seen_summaries:
            raise AdmissionError("summary arm is missing, unknown, or duplicated")
        seen_summaries.add(arm)
        observed = values_by_arm[arm]
        reported = (
            _number(summary["median"], f"summary[{index}].median"),
            _number(summary["spread_min"], f"summary[{index}].spread_min"),
            _number(summary["spread_max"], f"summary[{index}].spread_max"),
        )
        expected = (statistics.median(observed), min(observed), max(observed))
        if reported != expected:
            raise AdmissionError("summary is not the exact median and spread of its repetitions")
    return {"kind": "phase0_slice1_admission", "profile": profile,
            "comparison_id": comparison_id, "status": "accepted"}


def _object_without_duplicates(pairs: list[tuple[str, object]]) -> dict[str, object]:
    value: dict[str, object] = {}
    for key, member in pairs:
        if key in value:
            raise AdmissionError(f"duplicate JSON member {key!r}")
        value[key] = member
    return value


def read_document(path: Path) -> object:
    if not hasattr(os, "O_NOFOLLOW"):
        raise AdmissionError("this platform cannot safely reject symlink candidates")
    descriptor = -1
    try:
        # One no-follow descriptor binds type/size validation to the bytes we actually parse.
        descriptor = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW)
        with os.fdopen(descriptor, "rb") as stream:
            descriptor = -1
            metadata = os.fstat(stream.fileno())
            if not stat.S_ISREG(metadata.st_mode):
                raise AdmissionError("candidate must be a bounded regular file")
            encoded = stream.read(MAX_INPUT_BYTES + 1)
        if not 1 <= len(encoded) <= MAX_INPUT_BYTES:
            raise AdmissionError("candidate must be a nonempty bounded regular file")
        return json.loads(encoded, object_pairs_hook=_object_without_duplicates)
    except AdmissionError:
        raise
    except (OSError, UnicodeError, json.JSONDecodeError, MemoryError, RecursionError) as error:
        raise AdmissionError("candidate is unreadable or malformed JSON") from error
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    args = parser.parse_args()
    try:
        decision = admit(read_document(args.artifact))
    except AdmissionError as error:
        print(f"Slice 1 artifact rejected: {error}", file=sys.stderr)
        return 2
    print(json.dumps(decision, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
