"""Builds a made-up set of runs for admission: nothing in it was run or measured.

    python3 run_stub.py <new folder>

`FAULTS` plants one fault each and states the reasons its attempt must then give; `build` puts them all in one gated
set, which shows every reason but the one for a set with no lock."""

import json
import os
import sys

import run_attempts
import run_shapes as shapes

MACHINE, SESSION = "m1", "s1"
IDENTITY = "0" * 32
ROCKS, REDB, ROCKS_2, REDB_NO_ADAPTER, REDB_OTHER_DRIVER, UNQUALIFIED, UNLISTED = (digit * 64 for digit in "abc4569")
COMMITS = {"redb": "1" * 40, "rocksdb": "2" * 40}
DRIVER, LAUNCHER, HOST = "d" * 64, "e" * 64, "f" * 64
SETTINGS = {"store_cache_bytes": 1 << 25, "total_ceiling_bytes": 1 << 30, "write_buffer_percent": 25,
            "log_flush_trigger_bytes": 1 << 29}
LOOKUP = {"observation": "settled", "seed": 7, "count": 100}
TERMS = {"repetitions": 3, "expected_minutes": 5, "disk_bytes": 1000, "stop_conditions": ["disk full"]}


def artifact(engine, binary, **changes):
    return {
        "program": "paired-driver", "engine": engine, "commit": COMMITS[engine], "commits": dict(COMMITS),
        "build_command": "stub", "features": [], "build_flags": "", "debug": False, "fault_injection": False,
        "cargo_lock_sha256": "0" * 64, "binary_sha256": binary, "driver_source_sha256": DRIVER,
        "adapter_sha256": "3" * 64 if engine == "redb" else None, "toolchain": "stub", "native": {}, "tests": {},
        **changes,
    }


def environment(**changes):
    return {
        "name": MACHINE, "instance_type": "stub", "processor": "stub", "kernel": "6.1", "os": "linux",
        "arch": "x86_64", "drive_model": "stub", "controls": {},
        "binaries": [ROCKS, REDB, ROCKS_2, REDB_NO_ADAPTER, REDB_OTHER_DRIVER, UNQUALIFIED], "machine": HOST,
        **changes,
    }


def cell(name, disk_waits=True, **settings):
    return {"name": name, "warm": True, "disk_waits": disk_waits, "settings": {**SETTINGS, **settings},
            "input": {"edges": 300}, "phases": [{"kind": "lookup", **LOOKUP}]}


def record(stated, engine, repetition):
    """A record of the cell as the qualified program of the engine would write it, with the fields admission reads."""
    asked = stated["settings"]
    settings = [{"name": name, "value": {"observed": asked[name]}}
                for name in ("store_cache_bytes", "total_ceiling_bytes")]
    settings += [{"name": name, "value": {"inapplicable": "none"} if engine == "redb" else {"configured": asked[name]}}
                 for name in ("write_buffer_percent", "log_flush_trigger_bytes")]
    filtered = not stated["disk_waits"]
    return {
        "version": 1, "mode": "measure", "scope": "stub", "repetition": repetition,
        "binary_sha256": REDB if engine == "redb" else ROCKS,
        "build": {"engine": engine, "commit": COMMITS.get(engine), "debug": False}, "commits": dict(COMMITS),
        "driver_source_sha256": DRIVER, "build_flags": "", "cell": json.loads(json.dumps(stated)),
        "host": {"machine": HOST, "boot": "boot", "session": SESSION},
        "environment": {"os": "linux", "arch": "x86_64", "kernel": "6.1"},
        "filter": {"installed": filtered, "launcher_sha256": LAUNCHER if filtered else None},
        "agreed": dict(TERMS), "settings": settings,
        "warm_up": {**shapes.WARM_UP, "distribution": "stub"}, "persist": "stub",
        "phases": [{"kind": "lookup", "details": dict(LOOKUP)}],
    }


class World:
    """A set in the making. A test or `FAULTS` changes its parts, and `write` puts it in a folder."""

    def __init__(self, profile="gated"):
        self.profile = profile
        self.artifacts = [artifact("rocksdb", ROCKS), artifact("redb", REDB), artifact("rocksdb", ROCKS_2),
                          artifact("redb", REDB_NO_ADAPTER, adapter_sha256=None),
                          artifact("redb", REDB_OTHER_DRIVER, driver_source_sha256="8" * 64),
                          artifact("rocksdb", UNLISTED)]
        self.environments = [environment(), environment(drive_model="outside the lock")]
        self.proofs = [{"arm": engine, "binary_sha256": binary, "launcher_sha256": LAUNCHER, "machine": HOST}
                       for engine, binary in (("rocksdb", ROCKS), ("redb", REDB))]
        self.lock = {"locked_at": "2026-01-01T00:00:00Z",
                     "environments": [shapes.environment_id(self.environments[0])],
                     "settings": dict(SETTINGS), "commits": dict(COMMITS)}
        self.go_aheads, self.runs, self.orphans = {}, [], []

    def run(self, name, engine="rocksdb", repetition=0, stated=None):
        """A finished run that admission accepts. Both arms of a cell share its go-ahead."""
        stated = stated or cell(name)
        go = self.go_aheads.setdefault(name, {
            "scope": "stub", "cells": [], "binary_sha256": {"rocksdb": ROCKS, "redb": REDB}, **TERMS})
        if stated not in go["cells"]:
            go["cells"].append(stated)
        stamp = {"environment": shapes.environment_id(self.environments[0]), "lock": shapes.lock_id(self.lock),
                 "started_at": "2026-01-02T00:00:00Z",
                 "memory_max_bytes": stated["settings"]["total_ceiling_bytes"], "swap_max_bytes": 0}
        made = {"cell": name, "engine": engine, "repetition": repetition, "go": go,
                "record": record(stated, engine, repetition), "stamp": stamp, "end_state": "finished",
                "decision": None}
        self.runs.append(made)
        return made

    def write(self, folder):
        """Writes the set and returns the path of its set file."""
        for part in ("lists", "records", "stamps", "inputs"):
            os.makedirs(os.path.join(folder, part))

        def put(name, value):
            with open(os.path.join(folder, name), "wb") as out:
                out.write(value if isinstance(value, bytes) else (json.dumps(value) + "\n").encode())
            return name

        def numbered(kind, values):
            return [put(f"inputs/{kind}-{number:03}.json", value) for number, value in enumerate(values)]

        def stored(value):
            data = value if isinstance(value, bytes) else (json.dumps(value) + "\n").encode()
            put(f"records/{shapes.digest(data)}", data)
            return shapes.digest(data)

        go_aheads, lines, lists = {}, [{"identity": IDENTITY, "machine": MACHINE}], {}
        for made in self.runs:
            name, engine = made["cell"], made["engine"]
            go_ahead_sha256 = "7" * 64
            if made["go"] is not None:
                data = json.dumps(made["go"]).encode()
                go_ahead_sha256 = shapes.digest(data)
                go_aheads[go_ahead_sha256] = data
            identifier = run_attempts.attempt_id(go_ahead_sha256, name, engine, made["repetition"])
            sha = None if made["record"] is None else stored(made["record"])
            line = dict(zip(run_attempts.FIELDS, (identifier, name, engine, MACHINE, SESSION, None, None, None)))
            lines += [line, {**line, "end_state": made["end_state"], "record_sha256": sha}]
            lists.setdefault((name, engine), []).append(
                {"id": identifier, "end_state": made["end_state"], "decision": made["decision"]})
            if made["stamp"] is not None:
                put(f"stamps/{len(lines)}.json", {"attempt": identifier, **made["stamp"]})
        for orphan in self.orphans:
            stored(orphan)
        for (name, engine), attempts in lists.items():
            put(f"lists/{name}.{engine}.json", {"cell": name, "engine": engine, "attempts": attempts})
        plan = {"profile": self.profile, "cells": list(dict.fromkeys(made["cell"] for made in self.runs)),
                "machines": {MACHINE: {"first_arm": self.runs[0]["engine"]}},
                "runs": [{"machine": MACHINE, "cell": name, "engine": engine, "repetition": repetition}
                         for name, engine, repetition in
                         dict.fromkeys((made["cell"], made["engine"], made["repetition"]) for made in self.runs)]}
        identity_records = [{"go_ahead_sha256": sha, "identities": {MACHINE: IDENTITY}}
                            for sha in go_aheads or ["7" * 64]]
        return os.path.join(folder, put("set.json", {
            "plan": put("plan.json", plan),
            "attempts": {MACHINE: put("attempts.jsonl",
                                      "".join(json.dumps(line) + "\n" for line in lines).encode())},
            "lists": "lists", "records": "records", "stamps": "stamps",
            "go_aheads": numbered("go-ahead", go_aheads.values()),
            "identities": numbered("identity", identity_records),
            "artifacts": numbered("artifact", self.artifacts),
            "environments": numbered("environment", self.environments),
            "filter_proofs": numbered("proofs", [self.proofs]),
            "lock": None if self.lock is None else put("lock.json", self.lock),
        }))


def plant(path, value, *reasons):
    """A fault that sets one part of the run, which `path` names with dots."""
    def fault(_, made):
        *above, last = path.split(".")
        for key in above:
            made = made[int(key)] if isinstance(made, list) else made[key]
        made[last] = value

    return fault, reasons


def listed(reasons, **changes):
    """A fault in the go-ahead's cell and the record's alike."""
    def fault(_, made):
        stated = made["go"]["cells"][0]
        stated["settings"].update(changes)
        made["record"] = record(stated, made["engine"], made["repetition"])

    return fault, reasons


def as_redb(world, made, binary=REDB):
    made["record"] = record(made["go"]["cells"][0], "redb", made["repetition"])
    made["record"]["binary_sha256"] = made["go"]["binary_sha256"]["redb"] = binary


def no_adapter(world, made):
    made["engine"] = "redb"
    as_redb(world, made, REDB_NO_ADAPTER)


def binary(found, *reasons, listed_too=True):
    def fault(_, made):
        made["record"]["binary_sha256"] = found
        if listed_too:
            made["go"]["binary_sha256"]["rocksdb"] = found

    return fault, reasons


def other_go_ahead(field, engine, value, reason):
    def fault(_, made):
        made["go"][field][engine] = value

    return fault, (reason,)


def filtered(disk_waits, launcher, reason):
    def fault(_, made):
        stated = made["go"]["cells"][0]
        stated["disk_waits"] = made["record"]["cell"]["disk_waits"] = disk_waits
        made["record"]["filter"] = {"installed": True, "launcher_sha256": launcher}

    return fault, (reason,)


def uncovered(_, made):
    made["repetition"] = made["record"]["repetition"] = 1
    made["go"]["repetitions"] = made["record"]["agreed"]["repetitions"] = 1


def other_arm(world, made, stated=None):
    """The redb run of the same cell and repetition, under a go-ahead of its own."""
    other = world.run(made["cell"], "redb", stated=stated)
    other["go"] = {**other["go"], "cells": [other["record"]["cell"]], "binary_sha256": {"redb": REDB}}
    return other


def other_driver(world, made):
    other = other_arm(world, made)
    other["record"].update(binary_sha256=REDB_OTHER_DRIVER, driver_source_sha256="8" * 64)
    other["go"]["binary_sha256"]["redb"] = REDB_OTHER_DRIVER


def other_commits(world, made):
    other_arm(world, made)["record"]["commits"]["rocksdb"] = "c" * 40


def other_input(world, made):
    other_arm(world, made, {**cell(made["cell"]), "input": {"edges": 1}})


def pair(*reasons, **changes):
    """A redb run of the same cell and repetition, whose cell differs in `changes`."""
    def fault(world, made):
        world.run(made["cell"], "redb", stated=cell(made["cell"], **changes))

    return fault, reasons


def excluded(_, made):
    made.update(end_state="killed", record=None,
                decision={"cause": "harness fault", "evidence": "stub", "figures_seen": "none"})


def claimed_twice(world, made):
    world.run(made["cell"], repetition=1)["record"] = made["record"]


def orphan(world, made):
    other = record(made["go"]["cells"][0], "rocksdb", 2)
    world.orphans.append(other)


# By cell name: how the run is made wrong, and every reason its first attempt then gives.
FAULTS = {
    "good": (lambda world, made: None, ()),
    "check-mode": plant("record.mode", "check", shapes.NOT_MEASURING),
    "version": plant("record.version", 2, shapes.OTHER_VERSION),
    **{f"no-{key.replace(' ', '-')}": plant(f"record.{path}", None, shapes.MISSING[key]) for key, path in (
        ("host", "host"), ("commits", "commits"), ("build commit", "build.commit"),
        ("driver hash", "driver_source_sha256"), ("build flags", "build_flags"), ("agreed terms", "agreed"),
        ("filter state", "filter"), ("kernel", "environment.kernel"))},
    "debug": plant("record.build.debug", True, shapes.DEBUG),
    "no-engine": plant("record.build.engine", "other", shapes.NO_ENGINE, shapes.NOT_THE_RUN, shapes.NO_ARTIFACT),
    "other-engine": (as_redb, (shapes.OTHER_ENGINE, shapes.NOT_THE_RUN, shapes.BINARY_UNAUTHORISED)),
    "unqualified": binary(UNQUALIFIED, shapes.NO_ARTIFACT),
    "build-commit": plant("record.build.commit", "c" * 40, shapes.BUILD_COMMIT),
    "commits": plant("record.commits.redb", "c" * 40, shapes.COMMITS_UNLIKE, shapes.LOCKED_COMMITS),
    "build-flags": plant("record.build_flags", "-x", shapes.BUILD_FLAGS),
    "driver-hash": plant("record.driver_source_sha256", "8" * 64, shapes.DRIVER_HASH),
    "no-adapter": (no_adapter, (shapes.NO_ADAPTER,)),
    "drivers-differ": other_go_ahead("binary_sha256", "redb", REDB_OTHER_DRIVER, shapes.DRIVERS_DIFFER),
    "no-stamp": plant("stamp", None, shapes.NO_STAMP),
    "environment": plant("stamp.environment", "8" * 64, shapes.ENVIRONMENT_UNKNOWN, shapes.LOCKED_ENVIRONMENT),
    "unlisted": binary(UNLISTED, shapes.BINARY_UNLISTED),
    "machine": plant("record.host.machine", "8" * 64, shapes.OTHER_MACHINE),
    "kernel": plant("record.environment.kernel", "5.0", shapes.OTHER_SYSTEM),
    "session": plant("record.host.session", "s9", shapes.OTHER_SESSION),
    "no-go-ahead": plant("go", None, shapes.NO_GO_AHEAD),
    "scope": plant("record.scope", "other", shapes.SCOPE),
    "cell": plant("record.cell.input", {"edges": 1}, shapes.CELL_UNLISTED),
    "repetition": (uncovered, (shapes.REPETITION,)),
    "go-ahead-binary": other_go_ahead("binary_sha256", "rocksdb", ROCKS_2, shapes.BINARY_UNAUTHORISED),
    "terms": plant("record.agreed.disk_bytes", 1, shapes.TERMS),
    "not-the-run": plant("record.repetition", 1, shapes.NOT_THE_RUN),
    "filter-state": filtered(True, LAUNCHER, shapes.FILTER_STATE),
    "no-proof": filtered(False, "8" * 64, shapes.NO_PROOF),
    "settings": plant("record.settings.2.value", {"configured": 50}, shapes.SETTINGS_UNLIKE),
    "no-persist": plant("record.persist", "", shapes.NO_PERSIST),
    "memory": plant("stamp.memory_max_bytes", 1 << 31, shapes.MEMORY_LIMIT),
    "swap": plant("stamp.swap_max_bytes", 1, shapes.SWAP),
    "warm-up": plant("record.warm_up.seed", 1, shapes.WARM_UP_UNLIKE),
    "lookup": plant("record.phases.0.details.seed", 8, shapes.LOOKUP_UNLIKE),
    "pair-driver": (other_driver, (shapes.PAIR["driver source"],)),
    "pair-commits": (other_commits, (shapes.PAIR["commits"],)),
    "pair-input": (other_input, (shapes.PAIR["cell"],)),
    "pair-waits": pair(shapes.PAIR["cell"], shapes.PAIR["disk waits"], shapes.PAIR["filter state"], disk_waits=False),
    "pair-memory": pair(shapes.PAIR["cell"], shapes.PAIR["total ceiling"], shapes.PAIR["memory limit"],
                        total_ceiling_bytes=1 << 31),
    "other-lock": plant("stamp.lock", "6" * 64, shapes.OTHER_LOCK),
    "before-lock": plant("stamp.started_at", "2025-12-31T23:59:59Z", shapes.BEFORE_LOCK),
    "locked-settings": listed((shapes.LOCKED_SETTINGS,), store_cache_bytes=1 << 24),
    "excluded": (excluded, (shapes.EXCLUDED + "harness fault", shapes.NO_RECORD)),
    "no-record": (lambda world, made: made.update(end_state="crashed", record=None), (shapes.NO_RECORD,)),
    "unreadable": plant("record", b"{", shapes.UNREADABLE),
    "claimed-twice": (claimed_twice, (shapes.CLAIMED_TWICE,)),
    "orphan": (orphan, ()),
}


def plant_in(world, name):
    """One run of the cell `name` with its fault."""
    made = world.run(name)
    FAULTS[name][0](world, made)
    return made


def build(folder):
    """One gated set with every fault; returns the path of its set file."""
    world = World()
    for name in FAULTS:
        plant_in(world, name)
    return world.write(folder)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: run_stub.py <new folder>")
    print(build(sys.argv[1]))
