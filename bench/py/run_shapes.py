"""The shapes admission reads, their identifiers, and the reasons it gives.

A shape is a type, a predicate, a one-item list (a list of that shape), or a dictionary (an object with those fields).
The files made for admission have exactly their fields. A record may have more than the fields named here.

An identity record says which attempts files a go-ahead's runs are recorded in. Whoever issues the go-ahead writes it
before the run, never the runner, with the identities `run_attempts.create` returned:

    {"go_ahead_sha256": ..., "identities": {"<machine>": "<identity>", ...}}

Its machines are exactly the run plan's."""

import datetime
import hashlib
import json
import re

from run_attempts import IDENTITY, SHA256, Refused
from run_plan import ENGINES, unique_keys

# The one record version admission reads, and the driver's fixed warm-up.
RECORD_VERSION = 1
WARM_UP = {"seed": 0x5741524D55500003, "count": 10_000}


def text(found):
    return isinstance(found, str) and found != ""


# The driver counts in 64 bits.
def number(found):
    return type(found) is int and 0 <= found < 1 << 64


def integer(found):
    return type(found) is int and -(1 << 64) < found < 1 << 64


def flag(found):
    return type(found) is bool


def anything(found):
    return True


def positive(found):
    return number(found) and found > 0


def filled(shape):
    """A list of the shape with something in it."""
    return lambda found: fits(found, [shape]) and bool(found)


def said(found):
    return text(found) and found.strip() != ""


def sha256(found):
    return isinstance(found, str) and SHA256.fullmatch(found) is not None


def commit(found):
    return isinstance(found, str) and re.fullmatch(r"[0-9a-f]{40}", found) is not None


def time(found):
    """A UTC time in whole seconds, which sorts as text."""
    if not isinstance(found, str) or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", found):
        return False
    try:
        datetime.datetime.strptime(found, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return False
    return True


class optional:
    """The shape, or null."""

    def __init__(self, shape):
        self.shape = shape


class absent_ok(optional):
    """The shape, null, or a key that is not there."""


def engine_name(found):
    return found in ENGINES


def fits(found, shape, exact=True):
    if isinstance(shape, optional):
        return found is None or fits(found, shape.shape, exact)
    if isinstance(shape, dict):
        return (isinstance(found, dict) and (not exact or set(found) <= set(shape))
                and all(fits(found[key], inner, exact) if key in found else isinstance(inner, absent_ok)
                        for key, inner in shape.items()))
    if isinstance(shape, list):
        return isinstance(found, list) and all(fits(item, shape[0], exact) for item in found)
    if isinstance(shape, type):
        return isinstance(found, shape)
    return shape(found)


SETTINGS = {"store_cache_bytes": number, "total_ceiling_bytes": number, "write_buffer_percent": number,
            "log_flush_trigger_bytes": number}
COMMITS = {"redb": commit, "rocksdb": commit}
ARTIFACT = {
    "program": text, "engine": engine_name, "commit": commit, "commits": COMMITS, "build_command": text,
    "features": [text], "build_flags": str, "debug": flag, "fault_injection": flag, "cargo_lock_sha256": sha256,
    "binary_sha256": sha256, "driver_source_sha256": optional(sha256), "adapter_sha256": optional(sha256),
    "toolchain": anything, "native": anything, "tests": anything,
}
# `machine` is the record's hashed machine id. It is not part of the identifier: a replacement machine of the same
# kind, with the same name in the run plan, is the same environment.
ENVIRONMENT_IDENTIFIED = {
    "name": text, "instance_type": text, "processor": text, "kernel": text, "os": text, "arch": text,
    "drive_model": text, "controls": dict, "binaries": [sha256],
}
ENVIRONMENT = {**ENVIRONMENT_IDENTIFIED, "machine": sha256}
LOCK = {"locked_at": time, "environments": [sha256], "settings": SETTINGS, "commits": COMMITS}
# `attempt` is an attempt identifier; one stamp per attempt.
STAMP = {"attempt": text, "environment": sha256, "lock": optional(sha256), "started_at": time,
         "memory_max_bytes": number, "swap_max_bytes": number}
# The paired driver's go-ahead and filter proofs.
GO_AHEAD = {"scope": text, "cells": filled(dict), "repetitions": positive, "binary_sha256": dict,
            "expected_minutes": positive, "disk_bytes": positive, "stop_conditions": filled(said)}
AGREED = ("repetitions", "expected_minutes", "disk_bytes", "stop_conditions")
PROOFS = [{"arm": engine_name, "binary_sha256": sha256, "launcher_sha256": sha256, "machine": text}]
IDENTITY_RECORD = {"go_ahead_sha256": sha256,
                   "identities": lambda found: isinstance(found, dict) and all(
                       isinstance(value, str) and IDENTITY.fullmatch(value) for value in found.values())}
# What the runner saw of one attempt. `resident_bytes` is what stayed cached after eviction, null if not checked;
# `end_dump_step_sha256` is the hash of the compaction record that was there when the end dump was taken.
# `step_started` is whether the runner started the step's command. `close_checked` is whether a redb store's close was
# checked: nothing checks it yet, so no run of redb is admitted.
OBSERVATION = {
    "attempt": text, "exit_code": optional(integer), "record_published": flag, "resident_bytes": optional(number),
    "disturbances": [said], "device": optional({"read_bytes": integer, "written_bytes": integer}),
    "base_dump_sha256": optional(sha256), "end_dump_sha256": optional(sha256),
    "end_dump_step_sha256": optional(sha256), "step_started": flag, "close_checked": absent_ok(flag),
}
# One run of the row comparison, over the two arms' records and dumps.
ARMS_SHA256 = {engine: sha256 for engine in ENGINES}
PARITY = {"records": ARMS_SHA256, "base": ARMS_SHA256, "end": ARMS_SHA256, "exit_code": integer}
# What admission reads of a compaction record.
COMPACTION = {
    "mode": text, "run_record_sha256": sha256, "scope": str, "repetition": number, "session": str, "cell": dict,
    "build": {"engine": anything}, "binary_sha256": str, "driver_source_sha256": optional(str),
    "host": optional(dict), "end": {"state": str}, "figures": dict,
}
# Paths are relative to the set file's folder.
SET = {"plan": text, "attempts": lambda found: isinstance(found, dict) and all(map(text, found.values())),
       "lists": text, "go_aheads": [text], "identities": [text], "artifacts": [text], "environments": [text],
       "filter_proofs": [text], "lock": optional(text), "records": text, "stamps": text, "observations": text,
       "parity": text, "compactions": text, "sides": text}
# What admission reads of a record. A null is missing provenance, which is a reason and not damage.
RECORD = {
    "version": number, "mode": text, "scope": str, "repetition": number, "binary_sha256": str,
    "build": {"engine": anything, "commit": optional(str), "debug": flag},
    "commits": optional({"redb": str, "rocksdb": str}),
    "driver_source_sha256": optional(str), "build_flags": optional(str),
    "cell": {"name": str, "warm": flag, "disk_waits": flag, "settings": SETTINGS, "phases": [{"kind": str}]},
    "host": optional({"machine": str, "boot": str, "session": str}),
    "environment": {"os": str, "arch": str, "kernel": optional(str)},
    "filter": optional({"installed": flag, "launcher_sha256": optional(str)}),
    "agreed": optional(dict), "settings": [{"name": str, "value": dict}],
    "warm_up": optional({"seed": number, "count": number}), "persist": optional(str),
    "phases": [{"kind": str, "details": anything, "figures": dict}],
    "figures": dict, "quiescence": optional(str), "base_commits": number, "base_check": optional(dict),
}

# Every reason a disposition can give. An exclusion's reason ends with the decision's cause.
NO_RECORD = "no record"
NO_ATTEMPT = "no attempt"
EXCLUDED = "excluded: "
UNREADABLE = "record unreadable"
CLAIMED_TWICE = "one record for two attempts"
NOT_MEASURING = "not a measuring record"
OTHER_VERSION = "another record version"
MISSING = {key: f"missing provenance: {key}" for key in (
    "host", "commits", "build commit", "driver hash", "build flags", "agreed terms", "filter state", "kernel")}
DEBUG = "debug build"
NO_ENGINE = "no known engine"
OTHER_ENGINE = "engine unlike the attempt's"
NO_ARTIFACT = "binary not a qualified one"
BUILD_COMMIT = "build commit unlike the artifact's"
COMMITS_UNLIKE = "commits unlike the artifact's"
BUILD_FLAGS = "build flags unlike the artifact's"
DRIVER_HASH = "driver hash unlike the artifact's"
NO_ADAPTER = "redb artifact states no adapter"
DRIVERS_DIFFER = "the arms' artifacts have different drivers"
NO_STAMP = "no stamp"
ENVIRONMENT_UNKNOWN = "not a qualified environment of this machine"
BINARY_UNLISTED = "environment does not list the binary"
OTHER_MACHINE = "machine unlike the environment"
OTHER_SYSTEM = "kernel, system or architecture unlike the environment"
OTHER_SESSION = "session unlike the attempt's"
NO_GO_AHEAD = "no go-ahead"
SCOPE = "scope not the go-ahead's"
CELL_UNLISTED = "cell not listed in the go-ahead"
REPETITION = "repetition not covered by the go-ahead"
BINARY_UNAUTHORISED = "binary not the go-ahead's"
TERMS = "agreed terms unlike the go-ahead's"
NOT_THE_RUN = "cell, engine or repetition unlike the attempt's"
FILTER_STATE = "filter state unlike the cell's disk waits"
NO_PROOF = "no filter proof"
SETTINGS_UNLIKE = "settings unlike the cell's"
NO_PERSIST = "durability not stated"
MEMORY_LIMIT = "memory limit unlike the cell's total ceiling"
SWAP = "swap allowed"
WARM_UP_UNLIKE = "warm-up unlike the driver's"
LOOKUP_UNLIKE = "lookup observation, seed or count unlike the cell's"
PAIR = {key: f"the arms differ in {key}" for key in (
    "driver source", "commits", "cell", "disk waits", "filter state", "total ceiling", "memory limit",
    "expected state", "machine, boot or session")}
NO_LOCK = "no lock"
OTHER_LOCK = "not run under the committed lock"
BEFORE_LOCK = "started before the lock"
LOCKED_SETTINGS = "settings unlike the lock's"
LOCKED_COMMITS = "commits unlike the lock's"
LOCKED_ENVIRONMENT = "environment not named by the lock"
BAD_FIGURE = "a figure failed or is not one"
NO_COUNTER = "a byte counter is absent"
RECOVERED = "bytes of an earlier run were flushed at the open"
NOT_QUIET = "the engine was not shown quiet where the run says"
NO_BURST_READINGS = "a read after a burst lacks its gap or backlog readings"
NO_BASE_CHECK = "no base check"
BASE_ARM = "base check of another arm"
BASE_INPUT = "base check of another input"
BASE_OTHER = "base check of another base"
BASE_RUN = "base check made for another run"
NO_SIDE_FILE = "the record's side file is not in the set"
NOT_COMPLETE = "the run did not complete"
NOT_OBSERVED = "no observation of the run"
EXIT = "exit not 0"
UNPUBLISHED = "no final record name"
RESIDENT = "residency not verified"
DISTURBED = "disturbed session"
NO_BASE_DUMP = "no base dump"
NO_END_DUMP = "no end dump"
DUMP_BEFORE_STEP = "end dump taken before the compaction step"
NO_DEVICE = "no device readings from the runner"
NEGATIVE_DEVICE = "a negative device reading"
NO_PARITY = "no parity observation"
PARITY_FAILED = "parity failed"
PARITY_OTHER_RUNS = "parity observation is not of this pair"
PARITY_OTHER_DUMPS = "parity observation is not of the pair's dumps"
PHASES_UNLIKE = "phases unlike the cell's"
UNKNOWN_OBSERVATION = "an observation the phase cannot be taken at"
NOT_BASE = "a compacted base read after a write or maintain"
GATED_NOT_FIRST = "an out-adjacency read is not the first after its burst"
BASE_UNSTATED = "base check states no expected state"
BASE_PROOF = "base check is not of the record's proof"
NO_SIDE_NAMED = "no side file named where one is due"
STEP_NOT_IN_SET = "the end dump names a compaction record that is not in the set"
STEP_NOT_STARTED = "evidence of a compaction step the runner did not start"
NO_STEP_TO_START = "a compaction step is claimed to have started on a cell that has none"
CLOSE_UNCHECKED = "the redb store's close was not checked"
CAP_LIFTED = "the record states a lifted memory cap"
BAD_APPLY_END = "an apply phase does not state its end"
BAD_INPUT = "the cell's input is not an object of numbers"
NO_FIXTURE_END = "a fixture's run did not end as its base and bursts say"
NO_OTHER_ARM = "no run of the other arm to compare with"
ONE_ARM_EXPRESSED = "a phase one arm cannot express and the other can"
READ_UNSTATED = "a read phase does not state what it returned, or why nothing"
READ_OTHER = "a read phase is not the one the cell asks"
BURST_OTHER = "an apply or a memory phase is not the one the cell asks"
BAD_GROUPING = "an apply phase's grouping is not 16 hex digits"
READS_UNLIKE = "the arms' read phases returned different things"
# How the result of the set differs from its plan. Each is given with the run, pair or machine it is of.
PLAN = {
    "missing": "a planned run is missing", "unplanned": "a run the plan does not have",
    "twice": "a planned run made twice", "stopped": "a case stopped after two excluded runs",
    "machine": "a run on another machine than planned", "split": "a pair split across sessions or machines",
    "arm order": "the arms of a pair ran out of the planned order", "order": "runs out of the planned order",
    "third": "a third run made before the runs that call for it",
    "stamps": "the stamps' times run against the attempt log",
}

REASONS = tuple(sorted(
    [value for key, value in list(globals().items()) if key.isupper() and isinstance(value, str) and key != "EXCLUDED"]
    + list(MISSING.values()) + list(PAIR.values())))


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def environment_id(manifest):
    identified = {key: manifest[key] for key in ENVIRONMENT_IDENTIFIED}
    identified["binaries"] = sorted(identified["binaries"])
    return digest(canonical(identified))


def lock_id(lock):
    return digest(canonical({**lock, "environments": sorted(lock["environments"])}))


def load(data):
    """The value in `data`. A doubled field or text that is not Unicode, a lone surrogate, is a `ValueError`."""
    found = json.loads(data, object_pairs_hook=unique_keys)
    canonical(found)
    return found


def parse(data, shape, what, exact=True):
    """The value in `data`, or `Refused` if it is not of the shape."""
    try:
        found = load(data)
    except (ValueError, RecursionError) as error:
        raise Refused(f"{what} is damaged: {error}") from None
    if not fits(found, shape, exact):
        raise Refused(f"{what} has a missing, unknown or wrong field")
    return found


def record(data):
    """What admission reads of a record, or None if it cannot be read."""
    try:
        found = load(data)
    except (ValueError, RecursionError):
        return None
    return found if fits(found, RECORD, exact=False) else None


def identities(records, go_ahead_hashes, machines):
    """`{machine: identity}` from the identity records, or `Refused`: each of the go-ahead hashes needs a record, every
    record names exactly `machines`, and no two disagree. A runner asks this before it begins an attempt."""
    named = {found["go_ahead_sha256"] for found in records}
    lacking = sorted(set(go_ahead_hashes) - named)
    if lacking or not records:
        raise Refused(f"there is no identity record for the go-ahead {', '.join(lacking)}".rstrip())
    stated = records[0]["identities"]
    for found in records:
        if set(found["identities"]) != set(machines):
            raise Refused(f"an identity record does not name exactly the machines {sorted(machines)}")
        if found["identities"] != stated:
            raise Refused("the identity records disagree")
    return stated
