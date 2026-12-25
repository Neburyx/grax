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


def number(found):
    return type(found) is int and found >= 0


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


def engine_name(found):
    return found in ENGINES


def fits(found, shape, exact=True):
    if isinstance(shape, optional):
        return found is None or fits(found, shape.shape, exact)
    if isinstance(shape, dict):
        return (isinstance(found, dict) and (set(found) == set(shape) if exact else set(shape) <= set(found))
                and all(fits(found[key], inner, exact) for key, inner in shape.items()))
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
# Paths are relative to the set file's folder.
SET = {"plan": text, "attempts": lambda found: isinstance(found, dict) and all(map(text, found.values())),
       "lists": text, "go_aheads": [text], "identities": [text], "artifacts": [text], "environments": [text],
       "filter_proofs": [text], "lock": optional(text), "records": text, "stamps": text}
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
    "phases": [{"kind": str, "details": anything}],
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
LOOKUP_UNLIKE = "lookup seed or count unlike the cell's"
PAIR = {key: f"the arms differ in {key}" for key in (
    "driver source", "commits", "cell", "disk waits", "filter state", "total ceiling", "memory limit")}
NO_LOCK = "no lock"
OTHER_LOCK = "not run under the committed lock"
BEFORE_LOCK = "started before the lock"
LOCKED_SETTINGS = "settings unlike the lock's"
LOCKED_COMMITS = "commits unlike the lock's"
LOCKED_ENVIRONMENT = "environment not named by the lock"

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


def parse(data, shape, what):
    """The value in `data`, or `Refused` if it is not of the shape."""
    try:
        found = load(data)
    except (ValueError, RecursionError) as error:
        raise Refused(f"{what} is damaged: {error}") from None
    if not fits(found, shape):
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
