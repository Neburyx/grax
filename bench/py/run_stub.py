"""Builds a made-up set of runs for admission: nothing in it was run or measured.

    python3 run_stub.py <new folder>

`FAULTS` plants one fault each and states the reasons its attempt must then give; `build` puts them all in one gated
set, which shows every reason but the one for a set with no lock."""

import json
import os
import sys

import run_attempts
import run_conditions
import run_shapes as shapes
import write_steps

MACHINE, SESSION = "m1", "s1"
IDENTITY = "0" * 32
ROCKS, REDB, ROCKS_2, REDB_NO_ADAPTER, REDB_OTHER_DRIVER, UNQUALIFIED, UNLISTED = (digit * 64 for digit in "abc4569")
COMMITS = {"redb": "1" * 40, "rocksdb": "2" * 40}
DRIVER, LAUNCHER, HOST = "d" * 64, "e" * 64, "f" * 64
SETTINGS = {"store_cache_bytes": 1 << 25, "total_ceiling_bytes": 1 << 30, "write_buffer_percent": 25,
            "log_flush_trigger_bytes": 1 << 29}
LOOKUP = {"observation": "naturally_quiescent", "seed": 7, "count": 100}
EXPECTED = "5" * 64
COUNTED = {"state": "measured", "value": 1}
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
            "input": {"edges": 300}, "phases": [{"kind": "quiesce"}, {"kind": "lookup", **LOOKUP}]}


def fixture_cell(name, *reads):
    """A cell over a prepared input, which reads the named cells of its table from the compacted base."""
    return {**cell(name), "input": {"fixture": "tiny", "base": "complete", "loaded": 90, "edges_per_commit": 16},
            "phases": [{"kind": "read", "observation": "compacted_base", "cell": read, "seed": 7, "count": 10}
                       for read in reads]}


def phase(stated):
    said = {key: value for key, value in stated.items() if key != "kind"}
    if stated["kind"] == "read":
        said.update(starts="3" * 64, rows=5, digest="0" * 16)
    if stated["kind"] == "apply":
        said.update(grouping="0" * 16)
    return {"kind": stated["kind"], "details": said, "figures": {}}


def fixture_parts(stated, engine):
    """What a record of a fixture cell holds in place of a stream's base and end."""
    held = stated["input"]["loaded"]
    proof = {"engine": engine, "kind": "compacted", "commits": 0, "edges": held,
             "edges_per_commit": stated["input"]["edges_per_commit"], "settings": dict(stated["settings"])}
    copy = {"commits": 0, "edges": held, "files": [{"name": "f", "bytes": 1}],
            "proof_sha256": shapes.digest(json.dumps(proof, separators=(",", ":")).encode())}
    # The tiny input's nodes, written out here so that a wrong table in admission shows.
    end = {"edges": held, "nodes": 60, "commits": 0, "checked": "counts"}
    return {"base_proof": proof, "fixture_end": end}, {"base": None, "loaded_with": None, "fixture": copy}


STORE_MARK = "5" * 64


def record(stated, engine, repetition):
    """A record of the cell as the qualified program of the engine would write it, with the fields admission reads."""
    asked = stated["settings"]
    settings = [{"name": name, "value": {"observed": asked[name]}}
                for name in ("store_cache_bytes", "total_ceiling_bytes")]
    settings += [{"name": name, "value": {"inapplicable": "none"} if engine == "redb" else {"configured": asked[name]}}
                 for name in ("write_buffer_percent", "log_flush_trigger_bytes")]
    filtered = not stated["disk_waits"]
    made = {
        "version": 1, "mode": "measure", "scope": "stub", "repetition": repetition,
        "binary_sha256": REDB if engine == "redb" else ROCKS, "store_mark": STORE_MARK,
        "build": {"engine": engine, "commit": COMMITS.get(engine), "debug": False}, "commits": dict(COMMITS),
        "driver_source_sha256": DRIVER, "build_flags": "", "cell": json.loads(json.dumps(stated)),
        "host": {"machine": HOST, "boot": "boot", "session": SESSION},
        "environment": {"os": "linux", "arch": "x86_64", "kernel": "6.1"},
        "filter": {"installed": filtered, "launcher_sha256": LAUNCHER if filtered else None},
        "agreed": dict(TERMS), "settings": settings,
        "warm_up": {**shapes.WARM_UP, "distribution": "stub"}, "persist": "stub",
        "phases": [phase(found) for found in stated["phases"]],
        "figures": {**{name: dict(COUNTED) for name in (*run_conditions.PROCESS, *run_conditions.DEVICE)},
                    "engine_recovery_flushed_bytes": (
                        {"state": "inapplicable", "reason": "none"} if engine == "redb"
                        else {"state": "measured", "value": 0})},
        "quiescence": "stub", "base_commits": 0,
        "base_check": {"arm": engine, "session": SESSION, "repetition": repetition, "expected_sha256": EXPECTED,
                       "base": {"commits": 0},
                       "loaded_with": {"input": stated.get("input"), "settings": dict(stated["settings"])}},
    }
    if "fixture" in run_conditions.input_of(stated):
        parts, check = fixture_parts(stated, engine)
        made.update(parts)
        made["base_check"].update(check)
    return made


def partner(made):
    """The other arm's run beside `made`, alike in whatever the two arms are compared in."""
    engine = "redb" if made["engine"] == "rocksdb" else "rocksdb"
    other = json.loads(json.dumps({key: made[key] for key in ("record", "stamp")}))
    found = other["record"]
    found["partner"] = True
    found["binary_sha256"] = REDB if engine == "redb" else ROCKS
    found["build"].update(engine=engine, commit=COMMITS[engine])
    own = record(found["cell"], engine, made["repetition"])
    found["settings"] = own["settings"]
    found["figures"]["engine_recovery_flushed_bytes"] = own["figures"]["engine_recovery_flushed_bytes"]
    if found["base_check"] is not None:
        found["base_check"]["arm"] = engine
    if "base_proof" in found:
        found["base_proof"] = own["base_proof"]
        found["base_check"]["fixture"] = own["base_check"]["fixture"]
    return {**made, **other, "engine": engine, "end_state": "finished", "observed": {}, "compaction": {}}


def readable(found):
    return isinstance(found, dict) and shapes.record(json.dumps(found).encode()) is not None


def compaction(found, sha256):
    """The record of the compaction step after the run."""
    redb = found["build"]["engine"] == "redb"
    figures = {name: ({"state": "inapplicable", "reason": "none"} if redb and name not in write_steps.ALWAYS
                      else dict(COUNTED)) for name in write_steps.FIGURES}
    # The sizes of the store, the readings of a quiet engine and the parts of its bytes agree with each other.
    for name in ("store_grown_bytes", "store_shrunk_bytes"):
        figures[name] = {"state": "measured", "value": 0}
    if not redb:
        stated = {"quiescence_running_flushes": 0, "quiescence_running_compactions": 0,
                  "quiescence_samples": write_steps.SAMPLES, "process_wchar_bytes": 4 * COUNTED["value"]}
        figures.update({name: {"state": "measured", "value": value} for name, value in stated.items()})
    return {
        "version": 1, "mode": "measure", "run_record_sha256": sha256, "session": SESSION,
        "quiescence": "stub", "byte_window": "stub", "engine_log_sha256": None if redb else "6" * 64,
        "end": {"state": "completed"}, "figures": figures,
        **{key: found[key] for key in (
            "scope", "repetition", "cell", "build", "binary_sha256", "driver_source_sha256", "host", "settings",
            "store_mark")},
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
        # By `(cell, repetition)`: what to change in the pair's row comparison, or None to leave it out. And the
        # side files the set holds.
        self.compare, self.sides = {}, []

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
                "decision": None, "observed": {}, "compaction": {}}
        self.runs.append(made)
        return made

    def write(self, folder):
        """Writes the set and returns the path of its set file."""
        for part in ("lists", "records", "stamps", "inputs", "observations", "parity", "compactions", "sides"):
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
        runs, pairs = list(self.runs), {}
        arms = {(made["cell"], made["repetition"], made["engine"]) for made in runs}
        if self.profile != "tuning":
            runs += [partner(made) for made in self.runs
                     if readable(made["record"]) and made["decision"] is None
                     and len({engine for cell, repetition, engine in arms
                              if (cell, repetition) == (made["cell"], made["repetition"])}) == 1]
        for made in runs:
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
            if not readable(made["record"]):
                continue
            step_sha256 = None
            if run_conditions.has_step(made["record"]["cell"]) and made["compaction"] is not None:
                data = json.dumps({**compaction(made["record"], sha), **made["compaction"]}).encode()
                step_sha256 = shapes.digest(data)
                put(f"compactions/{sha}.json", data)
            dumps = {point: shapes.digest(f"{identifier}:{point}".encode()) for point in ("base", "end")}
            if made["observed"] is not None:
                put(f"observations/{len(lines)}.json", {
                    "attempt": identifier, "exit_code": 0, "record_published": True, "resident_bytes": 0,
                    "disturbances": [], "device": {"read_bytes": 1, "written_bytes": 1},
                    "base_dump_sha256": dumps["base"], "end_dump_sha256": dumps["end"],
                    "end_dump_step_sha256": step_sha256, "step_started": step_sha256 is not None,
                    **({"close_checked": True} if engine == "redb" else {}), **made["observed"]})
            if made["decision"] is None:
                pairs.setdefault((name, made["repetition"]), {})[engine] = sha, dumps
        for orphan in self.orphans:
            stored(orphan)
        for number, (key, found) in enumerate(pairs.items()):
            change = self.compare.get(key, {})
            if len(found) == 2 and change is not None:
                seen = {"records": {engine: sha for engine, (sha, _) in found.items()}, "exit_code": 0,
                        **{point: {engine: dumps[point] for engine, (_, dumps) in found.items()}
                           for point in ("base", "end")}}
                put(f"parity/{number}.json", {**seen, **{
                    key: {**seen[key], **value} if isinstance(value, dict) else value
                    for key, value in change.items()}})
        for number, data in enumerate(self.sides):
            put(f"sides/{number}", data)
        for (name, engine), attempts in lists.items():
            put(f"lists/{name}.{engine}.json", {"cell": name, "engine": engine, "attempts": attempts})
        plan = {"profile": self.profile, "cells": list(dict.fromkeys(made["cell"] for made in self.runs)),
                "machines": {MACHINE: {"first_arm": self.runs[0]["engine"]}},
                "runs": [{"machine": MACHINE, "cell": name, "engine": engine, "repetition": repetition}
                         for name, engine, repetition in
                         dict.fromkeys((made["cell"], made["engine"], made["repetition"]) for made in runs)]}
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
            "observations": "observations", "parity": "parity", "compactions": "compactions", "sides": "sides",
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


def step_of_none(_, made):
    """A run without disk waits, of which the runner claims that a step started."""
    filtered(False, LAUNCHER, shapes.NO_STEP_TO_START)[0](None, made)
    made["observed"]["step_started"] = True


def uncovered(_, made):
    made["repetition"] = made["record"]["repetition"] = made["record"]["base_check"]["repetition"] = 1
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


def observed(*reasons, **changes):
    """A fault in what the runner saw."""
    return (lambda world, made: made["observed"].update(changes)), reasons


def compared(*reasons, **changes):
    """A fault in the row comparison of the pair."""
    return (lambda world, made: world.compare.update({(made["cell"], 0): changes})), reasons


def uncompared(world, made):
    world.compare[made["cell"], 0] = None


def unobserved(_, made):
    made["observed"] = None


def uncounted(_, made):
    del made["record"]["figures"]["process_read_bytes"]


def also(*phases, reasons):
    """A fault of phases the record has beside the cell's."""
    def fault(_, made):
        made["record"]["phases"] += [{"kind": kind, "details": details, "figures": {}} for kind, details in phases]

    return fault, (shapes.PHASES_UNLIKE, *reasons)


def unnamed_step(_, made):
    made["compaction"] = None
    made["observed"]["end_dump_step_sha256"] = "1" * 64


def unproven(_, made):
    stated = made["go"]["cells"][0]
    stated["input"] = {"fixture": "tiny", "base": "complete", "loaded": 90, "edges_per_commit": 16}
    made["record"] = record(stated, made["engine"], made["repetition"])
    made["record"]["base_check"]["fixture"] = None


def fixture(*reasons, reads=("in-1",), change=None, other=None):
    """A fixture cell in place of the stream's, with `change` in its record, or `other` in the other arm's."""
    def fault(world, made):
        stated = made["go"]["cells"][0] = fixture_cell(made["cell"], *reads)
        made["record"] = record(stated, made["engine"], made["repetition"])
        if change:
            change(made["record"])
        if other:
            other(other_arm(world, made, stated))

    return fault, reasons


def other_burst(_, made):
    stated = made["go"]["cells"][0]
    stated["phases"].insert(0, {"kind": "apply", "write_path": "ingest", "edges_per_commit": 10, "end": 400})
    made["record"] = record(stated, made["engine"], made["repetition"])
    made["record"]["phases"][0]["details"]["end"] = 401


def one_arm_cannot(run):
    said = run["record"]["phases"][0]["details"]
    for key in run_conditions.RESULT:
        del said[key]
    said["not_expressible"] = "stub"


def other_boot(world, made):
    other_arm(world, made)["record"]["host"]["boot"] = "another"


def other_expected(world, made):
    other_arm(world, made)["record"]["base_check"]["expected_sha256"] = "6" * 64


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
    "no-engine": plant("record.build.engine", "other", shapes.NO_ENGINE, shapes.NOT_THE_RUN, shapes.NO_ARTIFACT,
                       shapes.BASE_ARM),
    "other-engine": (as_redb, (shapes.OTHER_ENGINE, shapes.NOT_THE_RUN, shapes.BINARY_UNAUTHORISED,
                                  shapes.CLOSE_UNCHECKED)),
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
    "cell": plant("record.cell.input", {"edges": 1}, shapes.CELL_UNLISTED, shapes.BASE_INPUT),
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
    "lookup": plant("record.phases.1.details.seed", 8, shapes.LOOKUP_UNLIKE),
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
    "claimed-twice": (claimed_twice, (shapes.CLAIMED_TWICE, shapes.PARITY_OTHER_RUNS)),
    "orphan": (orphan, ()),
    "bad-figure": plant("record.figures.process_read_bytes", {"state": "failed", "reason": "x"}, shapes.BAD_FIGURE,
                        shapes.NO_COUNTER),
    "no-counter": (uncounted, (shapes.NO_COUNTER,)),
    "recovered": plant("record.figures.engine_recovery_flushed_bytes", dict(COUNTED), shapes.RECOVERED),
    "not-quiet": plant("record.quiescence", None, shapes.NOT_QUIET),
    "no-gap": plant("record.phases.1.details.observation", "post_burst", shapes.NO_BURST_READINGS, shapes.LOOKUP_UNLIKE),
    "no-base-check": plant("record.base_check", None, shapes.NO_BASE_CHECK),
    "base-arm": plant("record.base_check.arm", "redb", shapes.BASE_ARM),
    "base-input": plant("record.base_check.loaded_with.input", {"edges": 2}, shapes.BASE_INPUT),
    "base-other": plant("record.base_check.base.commits", 1, shapes.BASE_OTHER),
    "base-run": plant("record.base_check.session", "s9", shapes.BASE_RUN),
    "pair-expected": (other_expected, (shapes.PAIR["expected state"],)),
    "side-file": also(("memory", {"report": {"side_sha256": "9" * 64}}), reasons=(shapes.NO_SIDE_FILE,)),
    "not-complete": (lambda world, made: made.update(end_state="check failed"), (shapes.NOT_COMPLETE,)),
    "unobserved": (unobserved, (shapes.NOT_OBSERVED, shapes.PARITY_OTHER_DUMPS)),
    "exit": observed(shapes.EXIT, exit_code=1),
    "unpublished": observed(shapes.UNPUBLISHED, record_published=False),
    "residency": observed(shapes.RESIDENT, resident_bytes=4096),
    "disturbed": observed(shapes.DISTURBED, disturbances=["another process"]),
    "no-base-dump": observed(shapes.NO_BASE_DUMP, shapes.PARITY_OTHER_DUMPS, base_dump_sha256=None),
    "no-end-dump": observed(shapes.NO_END_DUMP, shapes.PARITY_OTHER_DUMPS, end_dump_sha256=None),
    "early-dump": observed(shapes.DUMP_BEFORE_STEP, end_dump_step_sha256=None),
    "no-device": observed(shapes.NO_DEVICE, device=None),
    "negative-device": observed(shapes.NEGATIVE_DEVICE, device={"read_bytes": -1, "written_bytes": 1}),
    "no-parity": (uncompared, (shapes.NO_PARITY,)),
    "parity-failed": compared(shapes.PARITY_FAILED, exit_code=1),
    "parity-runs": compared(shapes.PARITY_OTHER_RUNS, records={"redb": "1" * 64}),
    "phases": also(("maintain", {}), reasons=()),
    "observation-name": plant("record.phases.1.details.observation", "settled", shapes.UNKNOWN_OBSERVATION, shapes.LOOKUP_UNLIKE),
    "not-base": also(("apply", {"end": 9, "grouping": "0" * 16}), ("read", {"observation": "compacted_base"}), reasons=(shapes.NOT_BASE,)),
    "gated-read": also(("read", {"observation": "post_burst", "cell": "in-1", "skipped": "stub"}),
                       ("read", {"observation": "post_burst", "cell": "out-1", "skipped": "stub"}),
                       reasons=(shapes.GATED_NOT_FIRST, shapes.NO_SIDE_NAMED)),
    "unstated-base": plant("record.base_check.expected_sha256", None, shapes.BASE_UNSTATED),
    "unproven": (unproven, (shapes.BASE_PROOF, shapes.BASE_OTHER)),
    "unnamed-step": (unnamed_step, (shapes.STEP_NOT_IN_SET,)),
    "step-not-started": observed(shapes.STEP_NOT_STARTED, step_started=False),
    "step-impossible": (step_of_none, (shapes.NO_STEP_TO_START,)),
    "cap-lifted": plant("record.cap_lifted", True, shapes.CAP_LIFTED),
    "parity-dumps": compared(shapes.PARITY_OTHER_DUMPS, base={"redb": "1" * 64}),
    "apply-end": also(("apply", {"end": "9", "grouping": "0" * 16}), reasons=(shapes.BAD_APPLY_END,)),
    "burst-other": (other_burst, (shapes.BURST_OTHER,)),
    "bad-grouping": also(("apply", {"end": 9, "grouping": "none"}), reasons=(shapes.BAD_GROUPING,)),
    "bad-input": plant("record.cell.input", None, shapes.BAD_INPUT, shapes.CELL_UNLISTED, shapes.BASE_INPUT),
    "fixture-reads": fixture(),
    "no-fixture-end": fixture(shapes.NO_FIXTURE_END, change=lambda found: found.pop("fixture_end")),
    "one-arm": fixture(shapes.ONE_ARM_EXPRESSED, other=one_arm_cannot),
    "read-unstated": fixture(shapes.READ_UNSTATED, change=lambda found: found["phases"][0]["details"].pop("rows")),
    "read-other": fixture(shapes.READ_OTHER, change=lambda found: found["phases"][0]["details"].update(seed=8)),
    "pair-boot": (other_boot, (shapes.PAIR["machine, boot or session"],)),
    "reads-unlike": fixture(shapes.READS_UNLIKE,
                            other=lambda run: run["record"]["phases"][0]["details"].update(rows=6)),
    "no-other-arm": fixture(shapes.NO_OTHER_ARM, other=lambda run: run.update(
        end_state="killed", decision={"cause": "harness fault", "evidence": "stub", "figures_seen": "none"})),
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
