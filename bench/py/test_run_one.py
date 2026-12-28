"""One attempt, with a stub driver and a stub machine: the order of its controls, and how it ends when one of them
fails. Nothing is measured and nothing is timed."""

import glob
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import types
import unittest

import run_attempts
import run_conditions
import run_machine
import run_one
import run_shapes as shapes
import write_conform
import write_steps
from run_attempts import Refused

MACHINE = "stub"
LIMIT = 1 << 30
SETTINGS = {"store_cache_bytes": 1, "total_ceiling_bytes": LIMIT, "write_buffer_percent": 25,
            "log_flush_trigger_bytes": 1}
SYSTEM = {"machine": "1" * 64, "boot": "b", "os": "linux", "arch": "a", "kernel": "k"}

# As the driver does: it takes an unwarmed copy only once it is told the cache was dropped, and publishes on
# `continue`.
DRIVER = """#!%s
import hashlib, json, os, shutil, signal, subprocess, sys, time
what, args = sys.argv[1], sys.argv[2:]
mode = os.environ.get("STUB_MODE", "")
with open(os.environ["STUB_LOG"], "a") as log:
    log.write(what + "\\n")
if mode == "fail " + what:
    sys.exit("planted failure")
if mode == "hang " + what:
    time.sleep(60)
if what == "restore":
    shutil.copytree(args[0], args[1])
    print(json.dumps({"bytes": 1, "nanos": 1}))
elif what == "compact":
    supplied = json.load(open(args[1]))["supplied"]
    made, run = supplied["compaction_record"], open(args[2], "rb").read()
    if mode == "step refused":
        sys.exit("planted refusal")
    with open(made + ".started", "w") as out:
        out.write(hashlib.sha256(run).hexdigest())
    if mode == "step published then killed":
        with open(made, "w") as out:
            out.write("{\\"run_record_sha256\\": \\"the driver's own\\"}")
        os.kill(os.getpid(), signal.SIGKILL)
    if mode == "step killed":
        os.kill(os.getpid(), signal.SIGKILL)
    if mode == "step hangs":
        with open(os.environ["STUB_LOG"], "a") as log:
            log.write("step marked\\n")  # what a test acts on once the marker is there
        time.sleep(60)
    if mode != "step unrecorded":
        failed = mode == "step failed"
        end = {"state": "failed", "stage": "maintain", "cause": "other", "error": "planted"} if failed else {
            "state": "completed"}
        with open(made, "w") as out:
            json.dump({"mode": "measure", "run_record_sha256": hashlib.sha256(run).hexdigest(), "end": end}, out)
    if mode in ("step failed", "step unrecorded"):
        sys.exit(1)
elif what != "measure":
    print("{}")
else:
    run = json.load(open(args[1]))
    supplied, cell = run["supplied"], run["cell"]
    if "restore" in supplied and not cell["warm"] and not supplied["restore"].get("cache_dropped"):
        sys.exit("an unwarmed run's page cache was not dropped")
    if mode == "silent":
        sys.exit(0)
    if mode == "crash":
        sys.exit(1)
    if mode == "killed":
        os.kill(os.getpid(), signal.SIGKILL)
    if mode == "hang":
        time.sleep(60)
    if mode == "lingers":
        time.sleep(0.3)
    print("ended", flush=True)
    if sys.stdin.readline() != "continue\\n":
        sys.exit("not told to go on")
    go = json.load(open(args[3]))
    launched = supplied.get("launcher")
    record = {"version": 1, "mode": "measure", "scope": run["scope"], "repetition": run["repetition"],
              "runs": run.get("runs", 1), "store_mark": "5" * 64,
              "binary_sha256": run["binary_sha256"],
              "build": {"engine": "rocksdb", "commit": supplied["commits"]["rocksdb"], "debug": False},
              "commits": supplied["commits"], "driver_source_sha256": supplied["driver_source_sha256"],
              "build_flags": supplied["build_flags"], "cell": cell,
              "host": {"machine": "1" * 64, "boot": "b", "session": run["session"]},
              "environment": {"os": "linux", "arch": "a", "kernel": "k"},
              "filter": {"installed": bool(launched), "launcher_sha256": launched and launched["sha256"]},
              "agreed": {key: go[key] for key in ("repetitions", "expected_minutes", "disk_bytes", "stop_conditions")},
              "settings": [], "warm_up": None, "persist": None, "phases": [], "figures": {}, "quiescence": None,
              "base_commits": 0, "base_check": json.load(open(supplied["base_check"]))}
    if "restore" in supplied:
        record["restore"] = supplied["restore"]
    if mode.startswith("lie "):
        _, key, value = mode.split(" ", 2)
        *above, last = key.split(".")
        found = record
        for part in above:
            found = found.setdefault(part, {})
        found[last] = json.loads(value)
    if mode == "other run":
        record["repetition"] += 1
    text = {"empty": "", "truncated": "{\\"version\\"", "braces": "{}"}.get(mode, json.dumps(record))
    if mode != "unpublished":
        with open(supplied["record"], "w") as out:
            out.write(text)
    if mode == "part left":
        open(supplied["record"] + ".part", "w").close()
    if mode.startswith("takes "):
        folder = os.path.dirname(supplied["record"])
        name = os.path.basename(folder) + ".json"
        taken = {"takes observation": os.path.join(os.environ["STUB_ROOT"], "observations", name),
                 "takes outcome": os.path.join(folder, "outcome.json"),
                 "takes figures": os.path.join(folder, "cgroup.json")}[mode]
        open(taken, "w").close()
    if mode == "leaves a child":
        subprocess.Popen(["sleep", "60"])
    if mode == "fails after":
        sys.exit(1)
"""

# Stands for the launcher of the sync filter: notes itself and runs what follows `--`.
LAUNCHER = """#!%s
import os, sys
with open(os.environ["STUB_LOG"], "a") as log:
    log.write("launcher " + sys.argv[1] + "\\n")
os.execv(sys.argv[4], sys.argv[4:])
"""


class Machine(run_machine.Host):
    """The machine, with the cgroup tree in a folder. `planted` names what goes wrong; `late in x`, `full in x`,
    `stop in x` and `end in x` take effect once `x` is in the log."""

    def __init__(self, folder, log):
        self.log_file, self.planted, self.removed = log, set(), []
        self.cgroup_root = os.path.join(folder, "cgroup")
        self.own_cgroup = os.path.join(folder, "own-cgroup")
        os.makedirs(os.path.join(self.cgroup_root, "service"))
        run_machine.put(self.own_cgroup, "0::/service\n")
        run_machine.put(os.path.join(self.cgroup_root, "service", "cgroup.procs"), "")
        self.read, self.facts, self.group, self.late, self.emptied = 0, dict(SYSTEM), None, False, []

    def log(self, what):
        with open(self.log_file, "a") as out:
            out.write(what + "\n")

    def calls(self):
        if not os.path.exists(self.log_file):
            return []
        with open(self.log_file) as found:
            return found.read().splitlines()

    def reached(self, what):
        calls = self.calls()
        return any(name.startswith(what + " in ") and name[len(what) + 4:] in calls for name in self.planted)

    def system(self):
        return self.facts

    def now(self):
        return time.monotonic() + (61 if self.late or self.reached("late") else 0)

    def sync(self):
        self.log("sync")

    def drop_caches(self):
        self.log("drop_caches")
        if "no rights" in self.planted:
            raise OSError("not allowed to drop the caches")

    def resident(self, paths):
        self.log("resident " + " ".join(sorted(os.path.basename(path) for path in paths)))
        if "unchecked" in self.planted:
            raise OSError("no fincore")
        return 4096 if "cached" in self.planted else 0

    def device(self, path):
        self.log("device")
        self.read += 512
        return {"read_bytes": self.read, "written_bytes": 2 * self.read}

    def drain(self, path, guard):
        self.log("drain")
        if "no drain" in self.planted:
            raise run_one.Stop("the device did not fall still")
        guard()

    def same_device(self, one, other):
        return "one device" in self.planted

    def free_disk(self, path):
        if self.reached("stop"):
            self.ask("operator")
        if self.reached("end"):
            self.ask("terminated")
        if "little" in self.planted:
            return 1 << 30
        return 1 if self.reached("full") else 1 << 40

    def processes(self, own):
        """The other processes. `beside...` plants one that takes four seconds of a core: from the start of the
        driver on, only while it lives, or only once it is gone."""
        if "unread" in self.planted and "measure" not in self.calls():
            return None
        started = bool(self.group) and os.path.getsize(os.path.join(self.group, "cgroup.procs")) > 0
        alive = started and bool(self.members(self.group))
        found = {(9, 1): ("other", 1, 4.0 if "beside" in self.planted and started else 0.0)}
        if "beside at the end" in self.planted and started and not alive:
            found[9, 1] = ("other", 1, 4.0)
        if "beside meanwhile" in self.planted and alive:
            found[10, 2] = ("brief", 1, 4.0)
        return found

    def make_group(self, name):
        self.log("cgroup")
        group = self.group = super().make_group(name)
        for file, value in (("memory.peak", str(LIMIT) if "used" in self.planted else "0"),
                            ("memory.events", "oom_kill 0"), ("cgroup.procs", "")):
            run_machine.put(os.path.join(group, file), value)
        return group

    def limit_group(self, group, limit):
        if "limit fails" in self.planted:
            raise OSError("no such controller")
        super().limit_group(group, limit + ("other limit" in self.planted))

    def group_figures(self, group):
        if "no figures" in self.planted and "measure" in self.calls():
            raise OSError("unreadable")
        found = super().group_figures(group)
        if "measure" in self.calls():
            # The run's own limit, or only the machine's shortage.
            if "oom" in self.planted:
                found["events"].update(oom=1, oom_kill=1)
            if "shortage" in self.planted:
                found["events"]["oom_kill"] = 1
        return found

    # A process group stands for the cgroup.
    def enter(self, group):
        os.setsid()
        run_machine.put(os.path.join(group, "cgroup.procs"), str(os.getpid()))

    def members(self, group):
        with open(os.path.join(group, "cgroup.procs")) as found:
            pids = [int(pid) for pid in found.read().split()]
        alive = []
        for pid in pids:
            try:
                os.killpg(pid, 0)
                alive.append(pid)
            except (ProcessLookupError, PermissionError):
                pass
        return alive

    def kill_group(self, group):
        for pid in self.members(group):
            try:
                os.killpg(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass

    def empty_group(self, group):
        if "never empties" in self.planted and os.path.basename(group).startswith("step."):
            raise run_one.Stop("processes of the cgroup did not end")
        super().empty_group(group)
        self.emptied.append(group)

    def delete_group(self, group):
        if "not removable" in self.planted:
            raise OSError("busy")
        self.removed.append(group)
        self.group = None
        shutil.rmtree(group)


class Dumps(run_one.NoDumps):
    def __init__(self, machine):
        self.machine = machine

    def copy(self, store, child):
        self.machine.log("copy")

    def base(self, child):
        self.machine.log("base dump")
        return "b" * 64

    def end(self, store, child):
        self.machine.log("end dump")
        return "e" * 64


class OneTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = os.path.realpath(scratch.name)
        self.log = self.path("log")
        environ = dict(os.environ)
        self.addCleanup(lambda: (os.environ.clear(), os.environ.update(environ)))
        os.environ["STUB_LOG"], os.environ["STUB_ROOT"] = self.log, self.root
        self.patch(run_machine, "TICK", 0.01)
        self.machine = Machine(self.root, self.log)
        self.world()

    def patch(self, owner, name, value):
        self.addCleanup(setattr, owner, name, getattr(owner, name))
        setattr(owner, name, value)

    def path(self, *parts):
        return os.path.join(self.root, *parts)

    def put(self, name, value, executable=False):
        with open(self.path(name), "w") as out:
            out.write(value if isinstance(value, str) else json.dumps(value))
        if executable:
            os.chmod(self.path(name), 0o755)
        return self.path(name)

    def world(self, fixture=False, disk_waits=True, **stated):
        """A job whose attempt succeeds. `stated` replaces fields of the go-ahead, or of the job as `job_...`."""
        for part in ("lists", "results", "records", "stamps", "observations", "compactions", "base"):
            os.makedirs(self.path(part), exist_ok=True)
        self.put("base/data", "x" * 100)
        self.put("base.loaded", "{}")
        driver = self.put("driver", DRIVER % sys.executable, executable=True)
        launcher = self.put("launcher", LAUNCHER % sys.executable, executable=True)
        binary = run_one.file_sha256(driver)
        self.cell = {"name": "c", "warm": False, "disk_waits": disk_waits, "settings": SETTINGS, "phases": [],
                     "input": {"fixture": "tiny"} if fixture else {"stream": 1}}
        go = {"scope": "stub", "cells": [self.cell], "repetitions": 2, "binary_sha256": {"rocksdb": binary},
              "expected_minutes": 1, "disk_bytes": 1 << 20, "stop_conditions": ["any"]}
        go.update({key: value for key, value in stated.items() if not key.startswith("job_")})
        go_file = self.put("go.json", go)
        go_sha256 = run_one.file_sha256(go_file)
        if not os.path.exists(self.path("attempts")):
            self.identity = run_attempts.create(self.path("attempts"), MACHINE)
        self.put("identity.json", {"go_ahead_sha256": go_sha256, "identities": {MACHINE: self.identity}})
        self.environment = {"name": MACHINE, "instance_type": "t", "processor": "p", "drive_model": "d",
                            "controls": {}, "binaries": [binary],
                            **{key: value for key, value in SYSTEM.items() if key != "boot"}}
        self.put("environment.json", self.environment)
        self.supplied = {"build_flags": "none", "driver_source_sha256": "2" * 64,
                         "commits": {"redb": "3" * 40, "rocksdb": "4" * 40}}
        # What the runner says itself is not taken from the run file.
        self.run_file = {"scope": "stub", "cell": self.cell, "repetition": 0, "session": "s", "binary_sha256": binary,
                         "supplied": dict(self.supplied, record="/elsewhere", launcher={"report": "r", "sha256": "0"})}
        self.put("run.json", self.run_file)
        self.job = {"engine": "rocksdb", "driver": driver, "launcher": None if disk_waits else launcher,
                    "run": "run.json", "go_ahead": "go.json", "proofs": None, "identity": "identity.json",
                    "base": "base", "base_proof": "proof" if fixture else None, "machine": MACHINE,
                    "attempts": {MACHINE: "attempts"}, "lists": "lists", "environment": "environment.json",
                    "lock": None, "work": "work", "results": "results", "records": "records", "stamps": "stamps",
                    "observations": "observations", "compactions": "compactions"}
        if fixture:
            self.put("proof", {})
        if not disk_waits:
            self.proof = {"arm": "rocksdb", "binary_sha256": binary, "machine": SYSTEM["machine"],
                          "launcher_sha256": run_one.file_sha256(launcher)}
            self.job["proofs"] = self.put("proofs.json", [self.proof])
        self.job.update({key[4:]: value for key, value in stated.items() if key.startswith("job_")})

    def fresh(self, **world):
        for name in os.listdir(self.root):
            path = self.path(name)
            shutil.rmtree(path) if os.path.isdir(path) and not os.path.islink(path) else os.remove(path)
        self.machine = Machine(self.root, self.log)
        self.world(**world)

    def load(self):
        return run_one.load(self.put("job.json", self.job))

    def attempt(self):
        return run_one.run(self.load(), self.machine, Dumps(self.machine))

    def left(self, part):
        """The one file of a folder of the results."""
        names = os.listdir(self.path(part))
        self.assertEqual(len(names), 1, names)
        with open(self.path(part, names[0]), "rb") as found:
            return found.read()

    def folder(self):
        [name] = os.listdir(self.path("results"))
        return self.path("results", name)

    def read(self, name):
        with open(os.path.join(self.folder(), name)) as found:
            return json.load(found)

    def observed(self):
        return shapes.parse(self.left("observations"), shapes.OBSERVATION, "the observation")

    def compactions(self):
        return os.listdir(self.path("compactions"))

    def stated_errors(self):
        with open(os.path.join(self.folder(), "step-stderr")) as found:
            return found.read()

    def stepped(self):
        """The one step record of the compactions folder."""
        [name] = [name for name in self.compactions() if name.endswith(".json")]
        with open(self.path("compactions", name), "rb") as found:
            return found.read()

    def ended(self):
        return list(run_attempts.read({MACHINE: self.path("attempts")}).values())

    def check(self, state, mode="", planted=(), **world):
        """A fresh world in which one thing fails: the attempt ends in `state` and is recorded as such."""
        self.fresh(**world)
        self.machine.planted = set(planted)
        os.environ["STUB_MODE"] = mode
        outcome = self.attempt()
        self.assertEqual(outcome["end_state"], state, outcome["cause"])
        self.assertEqual([line["end_state"] for line in self.ended()], [state])
        return outcome

    def test_the_controls_run_in_order_and_nothing_copies_or_writes_after_the_check(self):
        outcome = self.attempt()
        self.assertEqual((outcome["end_state"], outcome["cause"], outcome["unwritten"]), ("finished", None, []))
        # A stream's store is copied by the runner itself. Its cell is followed by a step, then by the end dump.
        self.assertEqual(self.machine.calls(), [
            "expect", "copy", "verify", "base dump", "sync", "drop_caches", "resident store store.loaded", "cgroup",
            "device", "measure", "drain", "device", "sync", "drain", "cgroup", "compact", "end dump"])
        self.assertTrue(os.path.isfile(self.path("work", "store.loaded")))
        record = self.left("records")
        self.assertEqual(os.listdir(self.path("records")), [shapes.digest(record)])
        [line] = self.ended()
        self.assertEqual((line["end_state"], line["record_sha256"]), ("finished", shapes.digest(record)))
        stamp = shapes.parse(self.left("stamps"), shapes.STAMP, "the stamp")
        self.assertEqual((stamp["attempt"], stamp["memory_max_bytes"], stamp["swap_max_bytes"], stamp["lock"]),
                         (line["id"], LIMIT, 0, None))
        self.assertEqual(stamp["environment"], shapes.environment_id(self.environment))
        self.assertEqual(self.observed(), {
            "attempt": line["id"], "exit_code": 0, "record_published": True, "resident_bytes": 0, "disturbances": [],
            "device": {"read_bytes": 512, "written_bytes": 1024}, "base_dump_sha256": "b" * 64,
            "end_dump_sha256": "e" * 64, "end_dump_step_sha256": shapes.digest(self.stepped()), "step_started": True})
        figures = self.read("cgroup.json")
        self.assertEqual((figures["memory_max"], figures["swap_max"]), (LIMIT, 0))
        supplied = self.read("run.json")["supplied"]
        for key, name in (("base_check", "base-check"), ("record", "record.json"), ("engine_log", "engine-log"),
                          ("series", "series"), ("compaction_record", "compaction-record"),
                          ("compaction_engine_log", "compaction-engine-log")):
            self.assertEqual(supplied.pop(key), os.path.join(self.folder(), name))
        self.assertEqual(supplied, self.supplied)
        self.assertEqual(len(self.machine.removed), 2)
        self.assertEqual(sorted(self.compactions()), [shapes.digest(record) + ".json",
                                                      shapes.digest(record) + ".json.started"])
        self.assertEqual(self.read("step.json"), {"exit_code": 0, "page_cache": "warm, not dropped"})
        self.assertEqual(self.read("step-cgroup.json")["memory_max"], LIMIT)
        cost = self.read("runner.json")
        self.assertEqual(sorted(cost), ["cpu_seconds", "wall_seconds"])
        self.assertGreater(cost["wall_seconds"], 0)
        self.assertGreaterEqual(cost["cpu_seconds"], 0)

    def test_a_fixture_run_under_the_filter_is_told_the_cache_was_dropped(self):
        self.fresh(fixture=True, disk_waits=False)
        self.assertEqual(self.attempt()["end_state"], "finished")
        self.assertEqual(self.machine.calls(), [
            "restore", "expect", "copy", "verify", "base dump", "sync", "drop_caches", "resident store", "cgroup",
            "device", "launcher --report", "measure", "drain", "device", "end dump"])
        self.assertEqual(self.observed()["end_dump_sha256"], "e" * 64)
        supplied = self.read("run.json")["supplied"]
        self.assertEqual(supplied["restore"], {"bytes": 1, "nanos": 1, "cache_dropped": True})
        self.assertEqual(supplied["base_proof"], os.path.join(self.folder(), "base-proof.json"))
        self.assertEqual(supplied["launcher"]["sha256"], run_one.file_sha256(self.path("launcher")))
        # Nothing is said of the cache while it has not been seen to be empty.
        self.check("before measuring", planted=["cached"], fixture=True)
        self.assertNotIn("cache_dropped", self.read("run.json")["supplied"]["restore"])

    def test_a_control_that_fails_before_the_run_stops_the_attempt(self):
        for mode, planted in (("fail expect", ()), ("fail verify", ()), ("", ["no rights"]), ("", ["unchecked"]),
                              ("", ["cached"]), ("", ["used"]), ("", ["other limit"]), ("", ["limit fails"])):
            with self.subTest(mode=mode, planted=planted):
                self.check("before measuring", mode, planted)
                self.assertNotIn("measure", self.machine.calls())
                observed = self.observed()
                self.assertEqual((observed["exit_code"], observed["record_published"]), (None, False))
                self.assertEqual(observed["resident_bytes"], 4096 if planted == ["cached"] else
                                 0 if planted in (["used"], ["other limit"], ["limit fails"]) else None)
                # A group that was made is removed, however little of it was set up.
                self.assertEqual(len(self.machine.removed), self.machine.calls().count("cgroup"))
        self.check("before measuring", "fail restore", fixture=True)
        self.assertEqual(self.machine.calls(), ["restore"])

    def test_how_a_run_that_goes_wrong_ends(self):
        cases = (
            ("record damaged", "silent", (), False),
            ("crashed", "crash", (), False),
            ("killed", "killed", (), False),
            ("limit breach", "killed", ["oom"], False),
            # A kill the run's own limit did not make is never the engine's.
            ("interrupted", "killed", ["shortage"], False),
            ("interrupted", "", ["shortage"], True),
            ("timed out", "hang", ["late in measure"], False),
            ("operator stop", "hang", ["stop in measure"], False),
            ("interrupted", "hang", ["end in measure"], False),
            ("disk stop", "hang", ["full in measure"], False),
            ("interrupted", "", ["no drain"], False),
            ("interrupted", "", ["no figures"], True),
            ("interrupted", "takes figures", (), True),
            ("interrupted", "", ["not removable"], True),
            ("record damaged", "unpublished", (), False),
            ("record damaged", "part left", (), False),
            # What is missing stands before what ran beside it.
            ("record damaged", "unpublished", ["beside"], False),
            ("crashed", "fails after", (), True),
            ("interference", "", ["beside"], True),
            ("evidence incomplete", "", ["unread"], True),
        )
        for state, mode, planted, published in cases:
            with self.subTest(state=state, mode=mode, planted=planted):
                outcome = self.check(state, mode, planted)
                self.assertEqual(self.observed()["record_published"], published)
                self.assertEqual(outcome["record_sha256"] is not None, published)
                # A stream's end dump is taken only after its step, which only a run with figures has.
                stepped = state == "evidence incomplete"
                self.assertEqual("end dump" in self.machine.calls(), stepped)
                self.assertEqual(len(self.machine.removed), 0 if planted == ["not removable"] else 1 + stepped)

    def test_a_record_that_cannot_be_read_or_is_of_another_run_is_no_result(self):
        for mode in ("empty", "truncated", "braces"):
            with self.subTest(mode=mode):
                outcome = self.check("record damaged", mode)
                self.assertFalse(self.observed()["record_published"])
                # The evidence is kept, under its own hash.
                self.assertEqual(outcome["record_sha256"], shapes.digest(self.left("records")))
        outcome = self.check("wrong run", "other run")
        self.assertEqual(outcome["cause"], "repetition")
        good = self.check("finished")["record_sha256"]
        self.fresh()
        os.environ["STUB_MODE"] = ""
        self.put(os.path.join("records", good), "cut short")
        outcome = self.attempt()
        self.assertEqual((outcome["end_state"], outcome["record_sha256"]), ("record damaged", None))
        self.assertEqual(self.left("records"), b"cut short")

    def test_the_one_time_limit_holds_every_step_from_the_beginning_to_the_end(self):
        for state, mode, planted, fixture, last in (
                ("before measuring", "hang restore", "late in restore", True, "restore"),
                ("before measuring", "hang expect", "late in expect", False, "expect"),
                ("before measuring", "hang verify", "late in verify", False, "verify"),
                # One that ends between two ticks: nothing follows it either.
                ("before measuring", "", "late in verify", False, "verify"),
                ("before measuring", "", "late in base dump", False, "base dump"),
                ("before measuring", "", "late in cgroup", False, "cgroup"),
                # Ended after its time: it is not told to go on.
                ("timed out", "", "late in drain", False, "drain"),
                ("timed out", "", "late in end dump", True, "end dump")):
            with self.subTest(planted=planted):
                outcome = self.check(state, mode, [planted], fixture=fixture)
                self.assertIn("run_time", outcome["cause"])
                calls = self.machine.calls()
                self.assertEqual([call for call in calls if call != "device"][-1], last)
                self.assertEqual(outcome["record_sha256"] is not None, planted == "late in end dump")

    def test_a_publication_that_ends_after_the_limit_is_timed_out(self):
        watch = run_one.Attempt.watch

        def late(attempt, *args):
            watch(attempt, *args)
            self.machine.planted.add("late in sync")

        self.patch(run_one.Attempt, "watch", late)
        self.assertEqual(self.attempt()["end_state"], "timed out")

    def test_other_processes_are_seen_at_the_start_all_through_and_at_the_end(self):
        for planted, mode, tick in (("beside", "", 10.0), ("beside at the end", "", 10.0),
                                    ("beside meanwhile", "lingers", 0.01)):
            with self.subTest(planted=planted):
                self.patch(run_machine, "TICK", tick)
                self.check("interference", mode, [planted])
                self.assertEqual(len(self.observed()["disturbances"]), 1)
                self.assertTrue(self.read("disturbances.json"))

    def test_the_disk_and_the_operator_are_heard_while_the_store_is_made(self):
        for state, mode, planted, said, world in (
                ("before measuring", "hang verify", "full in verify", "free_disk", {}),
                ("before measuring", "", "full in cgroup", "free_disk", {}),
                ("before measuring", "hang verify", None, "store_size", {"disk_bytes": 50}),
                ("operator stop", "hang verify", "stop in verify", "operator", {}),
                ("before measuring", "hang verify", "end in verify", "terminated", {})):
            with self.subTest(planted=planted, said=said):
                outcome = self.check(state, mode, [planted] if planted else (), **world)
                self.assertIn(said, outcome["cause"])
                self.assertNotIn("measure", self.machine.calls())

    def test_a_copy_of_a_store_is_stopped_part_way(self):
        self.patch(run_one, "CHUNK", 10)
        data, asked = self.path("work", "store", "data"), self.machine.free_disk

        def free_disk(path):
            if os.path.exists(data):
                self.machine.ask("operator")
            return asked(path)

        self.machine.free_disk = free_disk
        self.assertEqual(self.attempt()["end_state"], "operator stop")
        self.assertLess(os.path.getsize(data), 100)
        self.assertEqual(self.machine.calls(), [])

    def test_a_store_that_outgrows_the_go_ahead_or_fills_the_disk_is_its_own_result(self):
        real, grown = run_one.size_of, []

        def size_of(path):
            return 1 << 40 if "measure" in self.machine.calls() and grown else real(path)

        self.patch(run_one, "size_of", size_of)
        grown.append(True)
        self.check("killed", "hang")
        self.check("disk filled by store", "hang", ["full in measure"])

    def test_an_operator_stop_before_the_run_starts_nothing_and_holds_over_a_later_signal(self):
        self.check("operator stop", "hang expect", ["stop in expect", "end in expect"])
        self.assertNotIn("measure", self.machine.calls())
        # During the drain: the driver is not told to go on.
        outcome = self.check("operator stop", planted=["stop in drain", "end in drain"])
        self.assertIsNone(outcome["record_sha256"])

    def test_nothing_the_driver_leaves_behind_outlives_the_attempt(self):
        self.check("finished", "leaves a child")
        self.assertEqual(len(self.machine.removed), 2)

    def test_what_is_not_written_after_the_attempt_began_does_not_leave_it_open(self):
        for mode, state, gone in (("takes observation", "evidence incomplete", "observations"),
                                  ("takes outcome", "finished", "outcome.json")):
            with self.subTest(mode=mode):
                outcome = self.check(state, mode)
                [unwritten] = outcome["unwritten"]
                self.assertIn(gone, unwritten)
        self.fresh()
        real = run_one.write_new

        def write_new(path, data):
            # The probe before the attempt passes: the disk fills after it.
            if os.path.dirname(path) == self.path("stamps") and not path.endswith(".part"):
                raise OSError("no space left")
            real(path, data)

        self.patch(run_one, "write_new", write_new)
        os.environ["STUB_MODE"] = ""
        self.assertEqual(self.attempt()["end_state"], "before measuring")
        self.assertEqual([line["end_state"] for line in self.ended()], ["before measuring"])
        self.fresh()

        def end(*args):
            raise OSError("no space left")

        self.patch(run_attempts, "end", end)
        with self.assertRaisesRegex(run_one.Stranded, "has begun and its end, before measuring, is not recorded"):
            self.attempt()

    def test_a_write_that_fails_leaves_no_file(self):
        def fsync(handle):
            raise OSError("no space left")

        self.patch(os, "fsync", fsync)
        with self.assertRaises(OSError):
            run_one.write_new(self.path("records", "half"), b"text")
        self.assertEqual(os.listdir(self.path("records")), [])

    def refused(self, said, planted=None, **world):
        self.fresh(**world)
        if planted:
            planted()
        with self.assertRaisesRegex(Refused, said):
            self.attempt()
        self.assertEqual(self.ended(), [])
        self.assertFalse(os.path.exists(self.path("work")) and self.job["work"] == "work")
        self.assertEqual(os.listdir(self.path("results")), [])

    def test_what_refuses_leaves_no_attempt_and_no_store(self):
        for said, world in (
                ("does not cover", {"scope": "other"}),
                ("does not cover", {"cells": [{"name": "c"}]}),
                ("not the binary", {"binary_sha256": {"rocksdb": "0" * 64}}),
                ("launcher and proofs", {"disk_waits": False, "job_launcher": None}),
                ("launcher and proofs", {"disk_waits": False, "job_proofs": None}),
                ("file the job names", {"disk_waits": False, "job_launcher": "nothing"}),
                ("base proof goes with", {"job_base_proof": "run.json"}),
                ("base proof goes with", {"fixture": True, "job_base_proof": None}),
                ("file the job names", {"fixture": True, "job_base_proof": "nothing"}),
                ("no base store", {"job_base": "nothing"}),
                ("work folder exists", {"job_work": "driver-less"}),
                ("hold the work folder is missing", {"job_work": "nothing/work"}),
                ("folder of the results is missing", {"job_records": "nothing"}),
                ("are one", {"job_observations": "stamps"}),
                ("not this machine's", {"job_machine": "another"}),
                ("less free disk", {"disk_bytes": 1 << 41})):
            with self.subTest(said=said, world=world):
                planted = (lambda: os.mkdir(self.path("driver-less"))) if world.get("job_work") == "driver-less" else None
                self.refused(said, planted, **world)
        # More than the go-ahead states, and less than a run is stopped at.
        self.refused("less free disk", lambda: self.machine.planted.add("little"))

    def test_what_the_driver_would_refuse_is_refused_before_the_go_ahead_is_used(self):
        def fact(key):
            return lambda: self.machine.facts.update({key: "other"})

        def proofs(found):
            return lambda: self.put("proofs.json", found())

        def run_file(**supplied):
            return lambda: self.put("run.json", dict(self.run_file, **supplied))

        def linked(name, inside):
            def plant():
                os.symlink(self.path("nothing"), self.path(name, "link") if inside else self.path(name))
                self.job["base"] = name

            return plant

        def environment():
            self.put("environment.json", dict(self.environment, binaries=["0" * 64]))

        for said, planted, world in (
                ("not the machine", fact("machine"), {}),
                ("not the machine", fact("kernel"), {}),
                ("not the machine", fact("arch"), {}),
                ("no filter proof", proofs(lambda: []), {"disk_waits": False}),
                ("no filter proof", proofs(lambda: [dict(self.proof, arm="redb")]), {"disk_waits": False}),
                ("no filter proof", proofs(lambda: [dict(self.proof, machine="m")]), {"disk_waits": False}),
                ("damaged", proofs(lambda: "{"), {"disk_waits": False}),
                ("holds a link", linked("dangling", False), {}),
                ("holds a link", linked("base", True), {}),
                ("does not list the driver", environment, {}),
                ("lacks the commits", run_file(supplied={"build_flags": ""}), {}),
                ("cap is lifted", run_file(supplied=dict({}, cap_lifted=True)), {}),
                ("does not cover", run_file(repetition=2), {}),
                ("cannot be read", lambda: self.put("run.json", "{}"), {}),
                ("no load record", lambda: os.remove(self.path("base.loaded")), {}),
                ("is there already", lambda: self.put(os.path.join("observations", self.name()), "{}"), {}),
                ("is there already", lambda: self.put(os.path.join("stamps", self.name()), "{}"), {})):
            with self.subTest(said=said):
                self.refused(said, planted, **world)

    def name(self):
        return f"c.rocksdb.0.{run_one.file_sha256(self.path('go.json'))[:12]}.json"

    def test_no_success_is_recorded_after_a_stop_or_past_the_limit_wherever_it_comes(self):
        real = run_one.write_new
        said = (("timed out", lambda: setattr(self.machine, "late", True)),
                ("operator stop", lambda: self.machine.ask("operator")),
                ("interrupted", lambda: self.machine.ask("terminated")))
        written = []

        def all_written(path, data):
            real(path, data)
            written.append(os.path.relpath(path, self.root))

        self.patch(run_one, "write_new", all_written)
        self.attempt()
        # Every file written from the end of the run to the end line.
        at = [os.path.basename(name) for name in written]
        after = written[at.index("cgroup.json"):at.index("outcome.json")]
        # The run's cgroup, disturbances and record, four of the step, the observation and the runner's own use.
        self.assertEqual(len(after), 9, after)
        for name in after:
            for state, happens in said:
                with self.subTest(after=name, state=state):

                    def write_new(path, data):
                        real(path, data)
                        if os.path.relpath(path, self.root) == name:
                            happens()

                    run_one.write_new = write_new
                    self.check(state)

    def test_a_stop_that_is_pending_uses_nothing_up(self):
        for asked in ("operator", "terminated"):
            with self.subTest(asked=asked):
                self.refused("a stop is pending", lambda: self.machine.ask(asked))
                # One that comes while the last checks are made.
                self.fresh()
                real = self.machine.free_disk

                def free_disk(path):
                    self.machine.ask(asked)
                    return real(path)

                self.machine.free_disk = free_disk
                with self.assertRaisesRegex(Refused, "a stop is pending"):
                    self.attempt()
                self.assertEqual((self.ended(), os.listdir(self.path("results"))), ([], []))

    def test_a_record_that_does_not_state_what_the_attempt_was_given_is_no_result(self):
        other = json.dumps("9" * 64)
        for key, value, named in (
                ("version", "2", "version"), ("mode", '"check"', "mode"), ("scope", '"s"', "scope"),
                ("binary_sha256", other, "binary"), ("build.engine", '"redb"', "engine"),
                ("build.debug", "true", "debug build"), ("build.commit", "null", "build commit"),
                ("build.commit", other, "build commit"), ("commits", "null", "commits"),
                ("commits.redb", other, "commits"), ("driver_source_sha256", "null", "driver source"),
                ("driver_source_sha256", other, "driver source"), ("build_flags", "null", "build flags"),
                ("build_flags", '"-g"', "build flags"), ("cell.warm", "true", "cell"), ("host", "null", "host"),
                ("host.machine", other, "host"), ("host.boot", '"c"', "host"), ("host.session", '"t"', "host"),
                ("environment.os", '"o"', "system"), ("environment.arch", '"o"', "system"),
                ("environment.kernel", "null", "system"), ("agreed", "null", "agreed terms"),
                ("agreed.expected_minutes", "2", "agreed terms"), ("agreed.disk_bytes", "2", "agreed terms"),
                ("agreed.repetitions", "3", "agreed terms"),
                ("agreed.stop_conditions", '["none"]', "agreed terms"), ("filter", "null", "filter state"),
                ("base_check", "null", "base check"), ("base_check", '{"arm": "x"}', "base check"),
                ("restore", '{"bytes": 1, "nanos": 1, "cache_dropped": true}', "restore"),
                ("cap_lifted", "true", "lifted cap"), ("runs", "7", "runs"), ("runs", "0", "runs"),
                ("runs", "null", "runs"), ("store_mark", "null", "store mark"), ("store_mark", '"x"', "store mark"), ("filter.installed", "true", "filter state"), ("filter.launcher_sha256", other, "filter state")):
            with self.subTest(key=key, value=value):
                outcome = self.check("wrong run", f"lie {key} {value}")
                self.assertEqual(outcome["cause"], named)
        for value in ("null", '{"bytes": 1, "nanos": 1, "cache_dropped": false}'):
            outcome = self.check("wrong run", f"lie restore {value}", fixture=True)
            self.assertEqual(outcome["cause"], "restore")

    def test_the_attempt_runs_from_what_was_checked_and_not_from_what_the_job_names_now(self):
        self.fresh(disk_waits=False)

        def swap(dumps, store, child):
            for name in ("go.json", "proofs.json", "driver", "launcher"):
                os.remove(self.path(name))
                self.put(name, "#!/bin/false\n", executable=True)

        self.patch(Dumps, "copy", swap)
        outcome = self.attempt()
        self.assertEqual(outcome["end_state"], "finished", outcome["cause"])

    def test_a_kept_copy_that_changed_is_not_used(self):
        for name, at in (("driver", "base dump"), ("driver", "copy"), ("go-ahead.json", "base dump"),
                         ("proofs.json", "base dump"), ("launcher", "base dump"), ("run.json", "base dump"),
                         ("run.json", "copy"), ("expected.json", "copy"), ("expected.json", "base dump"),
                         ("base-check", "base dump"), ("base-proof.json", "base dump"),
                         ("base-proof.json", "copy")):
            with self.subTest(name=name, at=at):
                self.fresh(disk_waits=False, fixture=name == "base-proof.json")

                def swap(*args, name=name):
                    path = os.path.join(self.folder(), name)
                    os.remove(path)
                    self.put(path, "#!/bin/false\n", executable=True)
                    return "b" * 64

                dumps = Dumps(self.machine)
                setattr(dumps, "base" if at == "base dump" else "copy", swap)
                outcome = run_one.run(self.load(), self.machine, dumps)
                self.assertEqual(outcome["end_state"], "before measuring")
                self.assertIn(f"{name} is no longer what was checked", outcome["cause"])
                self.assertNotIn("measure", self.machine.calls())

    def tree(self):
        return sorted(os.path.join(top, name) for top, folders, files in os.walk(self.root)
                      for name in folders + files if name not in ("job.json", "log"))

    def test_paths_that_meet_are_refused_before_anything_is_made(self):
        def alias(name, target):
            return lambda: os.symlink(self.path(target), self.path(name))

        def moved(key, to):
            def plant():
                os.makedirs(os.path.dirname(self.path(to)), exist_ok=True)
                os.rename(self.path(self.job[key]), self.path(to))
                self.job[key] = to

            return plant

        for said, planted, world in (
                ("hold", None, {"job_work": "base/try"}),
                ("hold", alias("alias", "base"), {"job_work": "alias/try"}),
                ("hold", None, {"job_work": "base/../base/try"}),
                ("hold", None, {"job_work": "results/try"}),
                ("hold", None, {"job_work": "results/" + "c.rocksdb.0.x"}),
                ("hold", None, {"job_work": "results"}),
                ("hold", None, {"job_work": "records/try"}),
                ("hold", moved("results", "base/results"), {}),
                ("hold", moved("records", "stamps/records"), {}),
                ("hold", moved("observations", "lists/observations"), {}),
                ("hold", moved("run", "records/run.json"), {}),
                ("hold", moved("go_ahead", "results/go.json"), {}),
                ("hold", moved("base", "lists/base"), {}),
                ("hold", lambda: (os.rename(self.path("attempts"), self.path("base", "attempts")),
                                  self.job.update(attempts={MACHINE: "base/attempts"})), {})):
            with self.subTest(world=world, said=said):
                self.fresh(**world)
                if planted:
                    planted()
                before = self.tree()
                with self.assertRaisesRegex(Refused, said):
                    self.attempt()
                self.assertEqual(self.tree(), before)

    def test_a_cell_name_that_is_a_path_makes_nothing(self):
        self.fresh()
        cell = dict(self.cell, name="../out")
        self.world(cells=[cell])
        self.put("run.json", dict(self.run_file, cell=cell))
        before = self.tree()
        with self.assertRaisesRegex(Refused, "not a cell name"):
            self.attempt()
        self.assertEqual(self.tree(), before)

    def fails_after(self, real, part=False):
        """Plants a failure of the start line: `real` bytes of it reach the file."""
        write, sync, attempts = os.write, os.fsync, os.stat(self.path("attempts")).st_ino

        def fails(call, handle, *args):
            if os.fstat(handle).st_ino != attempts:
                return call(handle, *args)
            os.write, os.fsync = write, sync  # the end line is written as ever
            if part:
                write(handle, args[0][:real])
            raise OSError("input/output error")

        if real is None:
            self.patch(os, "fsync", lambda handle: fails(sync, handle))
        else:
            self.patch(os, "write", lambda handle, data: fails(write, handle, data))

    def test_a_start_line_that_may_stand_keeps_its_evidence(self):
        # The whole line, not made sure of: the attempt has begun, so it is closed and nothing is run.
        self.fails_after(None)
        outcome = self.attempt()
        self.assertEqual(outcome["end_state"], "before measuring")
        self.assertIn("could not be made sure of", outcome["cause"])
        self.assertEqual([line["end_state"] for line in self.ended()], ["before measuring"])
        self.assertEqual(self.machine.calls(), [])
        self.assertTrue(self.left("stamps"))
        # Part of the line: it cannot be told, and the folder stays.
        self.fresh()
        self.fails_after(10, part=True)
        with self.assertRaisesRegex(run_one.Stranded, "could not be made sure of"):
            self.attempt()
        self.assertTrue(os.path.isdir(self.folder()))
        # None of it: nothing has begun.
        self.fresh()
        self.fails_after(0)
        with self.assertRaisesRegex(Refused, "was not written"):
            self.attempt()
        self.assertEqual((self.ended(), os.listdir(self.path("results"))), ([], []))

    def test_whatever_goes_wrong_after_the_start_is_not_a_refusal(self):
        def broken(*args):
            raise KeyError("x")

        self.patch(run_one.Attempt, "observation", broken)
        with self.assertRaisesRegex(run_one.Stranded, "has begun"):
            self.attempt()

    def test_a_base_named_with_a_trailing_slash_is_the_same_base(self):
        for base in ("base/", "base//", "base/.", "base/./"):
            with self.subTest(base=base):
                self.fresh(job_base=base)
                self.assertEqual(self.attempt()["end_state"], "finished")
        os.symlink(self.path("base"), self.path("link"))
        self.job.update(base="link/", work="work-again")
        with self.assertRaisesRegex(Refused, "holds a link"):
            self.attempt()

    def test_the_record_states_the_number_of_runs_the_run_file_does(self):
        self.put("run.json", dict(self.run_file, runs=3))
        self.assertEqual(self.attempt()["end_state"], "finished")
        for runs in (0, "3", True):
            self.refused("no number of runs", lambda: self.put("run.json", dict(self.run_file, runs=runs)))

    def test_a_folder_that_starts_no_program_is_refused(self):
        real = subprocess.Popen
        for disk_waits, barred in ((True, "driver"), (False, "launcher")):
            with self.subTest(barred=barred):
                self.fresh(disk_waits=disk_waits)
                with open(self.path(barred), "rb") as found:
                    data = found.read()

                def popen(args, **kwargs):
                    with open(args[0], "rb") as found:
                        if found.read() == data:
                            raise PermissionError(13, "Permission denied", args[0])
                    return real(args, **kwargs)

                subprocess.Popen = popen
                try:
                    with self.assertRaisesRegex(Refused, "cannot be started from the results folder"):
                        self.attempt()
                finally:
                    subprocess.Popen = real
                self.assertEqual((self.ended(), os.listdir(self.path("results"))), ([], []))

    def test_a_session_the_driver_would_state_otherwise_is_refused(self):
        for session in ("night-1\n", " night-1", "", "000-0", "uninitialized"):
            with self.subTest(session=session):
                self.refused("session name", lambda: self.put("run.json", dict(self.run_file, session=session)))

    def test_a_load_record_that_cannot_be_read_is_refused(self):
        os.chmod(self.path("base.loaded"), 0)
        self.addCleanup(lambda: os.path.exists(self.path("base.loaded")) and os.chmod(self.path("base.loaded"), 0o600))
        with self.assertRaisesRegex(Refused, "no load record that is a readable file"):
            self.attempt()
        self.assertEqual((self.ended(), os.listdir(self.path("results"))), ([], []))

    def test_a_fixture_leaves_the_name_of_a_load_record_free(self):
        self.fresh(fixture=True, job_work="base.loaded")
        os.remove(self.path("base.loaded"))
        self.assertEqual(self.attempt()["end_state"], "finished")

    def test_the_files_of_the_command_are_read_before_the_device_counters_are(self):
        self.fresh(fixture=True)  # no step, whose command reads them again
        seen = []
        device, checked = self.machine.device, run_one.Attempt.checked

        def read(attempt, name):
            seen.append(name)
            return checked(attempt, name)

        self.machine.device = lambda path: seen.append("counters") or device(path)
        run_one.Attempt.checked = read
        try:
            self.assertEqual(self.attempt()["end_state"], "finished")
        finally:
            run_one.Attempt.checked = checked
        last = len(seen) - 1 - seen[::-1].index("go-ahead.json")
        self.assertLess(last, seen.index("counters"), seen)

    def test_a_base_that_cannot_be_read_is_refused(self):
        for name in ("data", "."):
            with self.subTest(name=name):
                self.fresh()
                path = os.path.normpath(self.path("base", name))
                os.chmod(path, 0)
                self.addCleanup(lambda path=path: os.path.exists(path) and os.chmod(path, 0o700))
                with self.assertRaisesRegex(Refused, "cannot be read"):
                    self.attempt()
                self.assertEqual(self.ended(), [])
                os.chmod(path, 0o700)

    def test_what_is_no_regular_file_is_refused_and_never_waited_for(self):
        def pipe(*parts):
            def plant():
                if os.path.lexists(self.path(*parts)):
                    os.remove(self.path(*parts))
                os.mkfifo(self.path(*parts))

            return plant

        def file_base():
            shutil.rmtree(self.path("base"))
            os.mkfifo(self.path("base"))

        def link_record():
            os.rename(self.path("base.loaded"), self.path("kept"))
            os.symlink(self.path("kept"), self.path("base.loaded"))

        def folder_record():
            os.remove(self.path("base.loaded"))
            os.mkdir(self.path("base.loaded"))

        signal.alarm(60)  # a wait here is the failure
        self.addCleanup(signal.alarm, 0)
        for said, planted, world in (
                ("special file", pipe("base", "pipe"), {}),
                ("special file", file_base, {}),
                ("special file", pipe("base", "pipe"), {"fixture": True}),
                ("no load record", pipe("base.loaded"), {}),
                ("no load record", link_record, {}),
                ("no load record", folder_record, {}),
                ("not a regular file", pipe("go.json"), {}),
                ("not a regular file", pipe("driver"), {}),
                ("not a regular file", pipe("run.json"), {}),
                ("file the job names", pipe("proofs.json"), {"disk_waits": False}),
                ("not a file", pipe("lists", "c.rocksdb.json"), {})):
            with self.subTest(said=said, world=world):
                self.refused(said, planted, **world)
        # One that takes a file's place after the checks is not opened for reading either.
        with self.assertRaisesRegex(OSError, "not a regular file"):
            pipe("late")()
            run_one.regular(self.path("late"))

    def test_a_go_ahead_starts_its_run_once_and_the_refusal_leaves_no_folder(self):
        self.attempt()
        self.job["work"] = "work-again"
        for part in ("stamps", "observations"):
            os.rename(self.path(part), self.path("first-" + part))
            os.mkdir(self.path(part))
        with self.assertRaisesRegex(Refused, "folder of results already"):
            self.attempt()
        os.rename(self.path("results"), self.path("first-results"))
        os.mkdir(self.path("results"))
        with self.assertRaisesRegex(Refused, "list"):
            self.attempt()
        self.assertEqual(os.listdir(self.path("results")), [])
        self.assertFalse(os.path.exists(self.path("work-again")))

    def test_the_command_refuses_while_there_is_no_dump_step(self):
        self.load()
        self.assertIsNone(run_one.DUMPS)
        self.assertEqual(run_one.main([self.path("job.json")]), 1)
        self.assertEqual(self.ended(), [])
        self.assertEqual(os.listdir(self.path("results")), [])


    def stated(self):
        """The observation, read by admission's shape and as the report reads it."""
        observed = self.observed()
        attempts = [types.SimpleNamespace(id=line["id"], record_sha256=line["record_sha256"]) for line in self.ended()]
        said = write_steps.started(pathlib.Path(self.path("observations")), attempts)
        self.assertEqual(said, {observed["attempt"]: observed["step_started"]})
        return observed

    def test_a_step_that_fails_leaves_the_run_as_it_ended(self):
        for mode, exit_code, recorded in (("step failed", 1, True), ("step unrecorded", 1, False),
                                          ("step refused", 1, False)):
            with self.subTest(mode=mode):
                self.check("finished", mode)
                observed = self.stated()
                self.assertEqual((observed["step_started"], observed["end_dump_sha256"]), (True, "e" * 64))
                self.assertEqual(self.read("step.json")["exit_code"], exit_code)
                self.assertEqual(observed["end_dump_step_sha256"],
                                 shapes.digest(self.stepped()) if recorded else None)
                # A driver that refuses leaves no marker either.
                self.assertEqual(len(self.compactions()), {"step failed": 2, "step unrecorded": 1}.get(mode, 0))

    def count_in_the_step(self, **events):
        """The memory events the step's cgroup counts, all there once nothing is left in it."""
        figures = self.machine.group_figures

        def counted(group):
            found = figures(group)
            if os.path.basename(group).startswith("step.") and group in self.machine.emptied:
                found["events"].update(events)
            return found

        self.machine.group_figures = counted

    def test_a_step_the_memory_limit_kills_is_a_failed_step_of_the_engine(self):
        self.count_in_the_step(oom=1, oom_kill=1)
        os.environ["STUB_MODE"] = "step killed"
        outcome = self.attempt()
        self.assertEqual(outcome["end_state"], "finished", outcome["cause"])
        data = self.stepped()
        made, run = json.loads(data), json.loads(self.left("records"))
        self.assertEqual(set(made), set(write_conform.STEP))
        self.assertEqual((made["run_record_sha256"], made["session"], made["host"]),
                         (shapes.digest(self.left("records")), "s", run["host"]))
        # As the report reads it.
        reads = types.SimpleNamespace(
            engine="rocksdb", build_commit=run["build"]["commit"], machine=run["host"]["machine"],
            boot=run["host"]["boot"], session="s", base_session="s", scope=run["scope"], repetition=run["repetition"],
            binary_sha256=run["binary_sha256"], driver_source=run["driver_source_sha256"],
            stated_cell=json.dumps(run["cell"], sort_keys=True), sha256=made["run_record_sha256"],
            store_mark=run["store_mark"], cell=types.SimpleNamespace(disk_waits=True))
        self.assertEqual(write_steps.read_step(made, reads).failure, "out_of_memory")
        # And as admission does.
        self.assertEqual(run_conditions.step(run, {"session": "s"}, made), "failed")
        observed = self.stated()
        self.assertEqual(observed["end_dump_step_sha256"], shapes.digest(data))

    def test_the_runner_writes_no_record_for_a_kill_that_is_not_shown_to_be_the_limits(self):
        for mode, events in (
                # The machine's own shortage kills here too, and counts no more than that.
                ("step killed", {"oom_kill": 1, "oom": 0, "max": 0}),
                ("step unrecorded", {"oom_kill": 1, "oom": 0, "max": 0}),
                # The limit was reached and something was killed, but the step ended by itself.
                ("step unrecorded", {"oom_kill": 1, "oom": 1}),
                ("step killed", {"oom": 1}),
                ("step killed", {})):
            with self.subTest(mode=mode, events=events):
                self.fresh()
                self.count_in_the_step(**events)
                os.environ["STUB_MODE"] = mode
                outcome = self.attempt()
                self.assertEqual(outcome["end_state"], "finished", outcome["cause"])
                self.assertEqual(len(self.compactions()), 1)  # the marker alone
                self.assertIsNone(self.stated()["end_dump_step_sha256"])

    def test_a_record_the_driver_published_is_never_written_over(self):
        self.count_in_the_step(oom=1, oom_kill=1)
        os.environ["STUB_MODE"] = "step published then killed"
        outcome = self.attempt()
        self.assertEqual(outcome["end_state"], "finished", outcome["cause"])
        self.assertEqual(json.loads(self.stepped()), {"run_record_sha256": "the driver's own"})

    def test_a_step_the_runner_stopped_is_not_written_as_killed_by_its_limit(self):
        self.count_in_the_step(oom=1)
        self.machine.planted = {"stop in step marked"}
        os.environ["STUB_MODE"] = "step hangs"
        self.assertEqual(self.attempt()["end_state"], "operator stop")
        self.assertEqual(len(self.compactions()), 1)

    def test_a_cgroup_that_does_not_empty_shows_no_kill_and_stays(self):
        figures = self.machine.group_figures

        def counted(group):
            found = figures(group)
            if os.path.basename(group).startswith("step.") and "compact" in self.machine.calls():
                found["events"].update(oom=1, oom_kill=1)
            return found

        self.machine.group_figures = counted
        self.machine.planted = {"never empties"}
        os.environ["STUB_MODE"] = "step killed"
        outcome = self.attempt()
        self.assertEqual(len(self.compactions()), 1, outcome)
        self.assertEqual(len(self.machine.removed), 1)

    def test_a_kill_by_the_limit_stands_beside_a_stop_seen_first(self):
        # The step still runs when the stop is seen; the counts show that its limit killed before the runner did.
        self.count_in_the_step(oom=1, oom_kill=1)
        self.machine.planted = {"stop in step marked"}
        os.environ["STUB_MODE"] = "step hangs"
        self.assertEqual(self.attempt()["end_state"], "operator stop")
        self.assertEqual(json.loads(self.stepped())["end"]["cause"], "out_of_memory")

    def test_a_stop_or_the_time_limit_while_a_program_is_made_ready_launches_nothing(self):
        for what, happens, state in (
                ("step.", lambda: self.machine.ask("operator"), "operator stop"),
                ("step.", lambda: setattr(self.machine, "late", True), "timed out"),
                ("attempt.", lambda: self.machine.ask("operator"), "operator stop")):
            with self.subTest(what=what, state=state):
                self.fresh()
                limit_group = self.machine.limit_group

                def limited(group, limit, real=limit_group, what=what, happens=happens):
                    real(group, limit)
                    if os.path.basename(group).startswith(what):
                        happens()

                self.machine.limit_group = limited
                outcome = self.attempt()
                self.assertEqual(outcome["end_state"], state, outcome["cause"])
                self.assertNotIn("compact", self.machine.calls())
                self.assertEqual(len(self.machine.removed), self.machine.calls().count("cgroup"))
                self.assertFalse(self.stated()["step_started"])
        # While the disk is read for the last time before the program starts.
        free_disk = self.machine.free_disk
        for errors, program, happens, state in (
                ("step-stderr", "compact", lambda: self.machine.ask("operator"), "operator stop"),
                ("step-stderr", "compact", lambda: setattr(self.machine, "late", True), "timed out"),
                ("stderr", "measure", lambda: self.machine.ask("operator"), "operator stop"),
                ("stderr", "measure", lambda: setattr(self.machine, "late", True), "before measuring")):
            with self.subTest(program=program, state=state):
                self.fresh()

                def read(path, errors=errors, happens=happens):
                    if glob.glob(os.path.join(self.path("results"), "*", errors)):
                        happens()
                    return free_disk(path)

                self.machine.free_disk = read
                outcome = self.attempt()
                self.assertEqual(outcome["end_state"], state, outcome["cause"])
                self.assertNotIn(program, self.machine.calls())
        self.machine.free_disk = free_disk
        # After the counters are read, the last thing before the driver is started.
        self.check("operator stop", planted=["stop in device"])
        self.assertIsNone(self.observed()["exit_code"])  # it was never started

    def test_a_folder_that_takes_no_file_is_refused_before_the_go_ahead_is_used(self):
        for part in ("compactions", "records", "stamps", "observations"):
            with self.subTest(part=part):
                self.fresh()
                os.chmod(self.path(part), 0o500)
                self.addCleanup(lambda path=self.path(part): os.path.exists(path) and os.chmod(path, 0o700))
                with self.assertRaisesRegex(Refused, "a file cannot be written"):
                    self.attempt()
                self.assertEqual((self.ended(), os.listdir(self.path("results"))), ([], []))
                os.chmod(self.path(part), 0o700)
        # A file can be made and not linked: some file systems have no links.
        link, without = os.link, []

        def refused(source, target):
            if os.path.dirname(target) in without:
                raise OSError("no links here")
            link(source, target)

        self.patch(os, "link", refused)
        for part in ("results", "records", "stamps", "observations", "compactions"):
            with self.subTest(links=part):
                self.fresh()
                without[:] = [self.path(part).rstrip(os.sep)]
                with self.assertRaisesRegex(Refused, "no links here"):
                    self.attempt()
                self.assertEqual((self.ended(), os.listdir(self.path("results"))), ([], []))
        # Nothing is linked where the work folder is made, the test's own folder here.
        self.fresh()
        without[:] = [self.root]
        self.assertEqual(self.attempt()["end_state"], "finished")
        without.clear()
        # A run with no step leaves nothing there.
        self.fresh(fixture=True)
        os.chmod(self.path("compactions"), 0o500)
        self.addCleanup(os.chmod, self.path("compactions"), 0o700)
        self.assertEqual(self.attempt()["end_state"], "finished")

    def test_a_work_folder_that_cannot_be_made_and_written_is_refused(self):
        mkdir = os.mkdir
        for what in ("no folder", "no file in it"):
            with self.subTest(what):
                self.fresh()

                def made(path, mode=0o777, what=what):
                    probe = os.path.dirname(path) == self.root and path.endswith(".probe")
                    if probe and what == "no folder":
                        raise PermissionError("no folders here")
                    mkdir(path, 0o500 if probe else mode)

                self.patch(os, "mkdir", made)
                with self.assertRaisesRegex(Refused, "the work folder cannot be made and written"):
                    self.attempt()
                self.assertEqual((self.ended(), os.listdir(self.path("results"))), ([], []))
                self.assertEqual([name for name in os.listdir(self.root) if name.endswith(".probe")], [])

    def test_a_kill_by_the_limit_stands_beside_a_stop_seen_after_it(self):
        self.count_in_the_step(oom=1, oom_kill=1)
        os.environ["STUB_MODE"] = "step killed"
        start = subprocess.Popen

        def started(args, **how):
            child = start(args, **how)
            if "compact" in args:
                poll, first = child.poll, [True]

                def polled():
                    if not first:
                        return poll()
                    # It runs at this look and dies before the next, while the operator's stop comes.
                    first.clear()
                    child.wait()
                    self.machine.ask("operator")
                    return None

                child.poll = polled
            return child

        self.patch(subprocess, "Popen", started)
        self.assertEqual(self.attempt()["end_state"], "operator stop")
        self.assertEqual(json.loads(self.stepped())["end"]["cause"], "out_of_memory")

    def test_a_stop_or_the_time_limit_during_the_step_ends_the_attempt(self):
        for planted, state in (("stop in step marked", "operator stop"), ("late in step marked", "timed out")):
            with self.subTest(planted=planted):
                self.check(state, "step hangs", [planted])
                observed = self.stated()
                self.assertEqual((observed["step_started"], observed["end_dump_sha256"]), (True, None))
                self.assertEqual(len(self.compactions()), 1)  # the marker alone
                self.assertEqual(len(self.machine.removed), 2)

    def test_no_step_after_a_run_that_has_none_or_did_not_finish(self):
        for state, mode, world in (("finished", "", {"fixture": True}), ("finished", "", {"disk_waits": False}),
                                   ("crashed", "fails after", {}), ("before measuring", "fail verify", {})):
            with self.subTest(mode=mode, world=world):
                self.check(state, mode, **world)
                observed = self.stated()
                self.assertEqual((observed["step_started"], observed["end_dump_step_sha256"]), (False, None))
                self.assertNotIn("compact", self.machine.calls())
                self.assertEqual(self.compactions(), [])

    def test_a_step_is_not_run_on_a_record_that_has_changed(self):
        drain = self.machine.drain

        def changed(path, guard):
            drain(path, guard)
            if self.machine.calls().count("drain") == 2:
                with open(os.path.join(self.folder(), "record.json"), "a") as out:
                    out.write(" ")

        self.machine.drain = changed
        outcome = self.attempt()
        self.assertIn("no longer what was published", outcome["cause"])
        self.assertNotIn("compact", self.machine.calls())
        self.assertFalse(self.stated()["step_started"])

    def test_the_step_is_not_left_on_the_stores_device(self):
        self.machine.planted = {"one device"}
        self.refused("on the store's device", lambda: self.machine.planted.add("one device"))
        # A run with no step leaves nothing there.
        self.fresh(fixture=True)
        self.machine.planted = {"one device"}
        self.assertEqual(self.attempt()["end_state"], "finished")


@unittest.skipUnless(os.environ.get("PAIRED_DRIVER"), "the driver's own test names the built program in PAIRED_DRIVER")
class AgainstTheDriver(unittest.TestCase):
    """The same steps with the real driver on a tiny stream. It checks where it would measure, so nothing is measured;
    the machine is still the stub."""

    def test_what_the_driver_makes_of_the_runners_files_is_what_the_runner_expects(self):
        test = OneTest()
        test.setUp()
        self.addCleanup(test.doCleanups)
        self.addCleanup(test.tearDown)
        driver = test.path("driver")
        shutil.copy(os.environ["PAIRED_DRIVER"], driver)
        cell = {"name": "c", "warm": False, "disk_waits": True,
                "settings": {"store_cache_bytes": 32 << 20, "total_ceiling_bytes": LIMIT, "write_buffer_percent": 25,
                             "log_flush_trigger_bytes": 512 << 20},
                "input": {"profile": "tuning", "payload": "three_property", "edges": 40, "nodes_per_commit": 2,
                          "edges_per_commit": 7, "loaded": 11},
                "phases": [{"kind": "apply", "write_path": "ordinary", "edges_per_commit": 4, "end": 40}]}
        binary = run_one.file_sha256(driver)
        go = {"scope": "stub", "cells": [cell], "repetitions": 2, "binary_sha256": {"rocksdb": binary},
              "expected_minutes": 1, "disk_bytes": 1 << 30, "stop_conditions": ["any"]}
        go_sha256 = run_one.file_sha256(test.put("go.json", go))
        test.put("identity.json", {"go_ahead_sha256": go_sha256, "identities": {MACHINE: test.identity}})
        test.put("environment.json", dict(test.environment, binaries=[binary]))
        test.put("run.json", dict(test.run_file, cell=cell, runs=3, binary_sha256=binary, supplied=test.supplied))
        shutil.rmtree(test.path("base"))
        os.remove(test.path("base.loaded"))
        subprocess.run([driver, "load", test.path("base"), test.path("run.json")], check=True, capture_output=True)

        def check(attempt):
            args = [attempt.checked("driver"), "check", attempt.store, attempt.at("run.json")]
            return args + [attempt.at("expected.json")]

        command, run_one.Attempt.command = run_one.Attempt.command, check
        self.addCleanup(setattr, run_one.Attempt, "command", command)
        # The step, likewise checked where it would measure.
        def compact_check(attempt):
            args = [attempt.checked("driver"), "compact-check", attempt.store, attempt.checked("run.json")]
            return args + [attempt.at("record.json")]

        step, run_one.Attempt.step_command = run_one.Attempt.step_command, compact_check
        self.addCleanup(setattr, run_one.Attempt, "step_command", step)
        # The runner is not told of them, so that the step follows.
        seen = []
        differences = run_one.differences
        run_one.differences = lambda *args: seen.append(differences(*args)) or []
        self.addCleanup(setattr, run_one, "differences", differences)
        outcome = test.attempt()
        self.assertEqual(test.observed()["exit_code"], 0, outcome)
        # What only a measuring run states. Everything else the record states is what the runner expects of it.
        self.assertEqual(seen, [["mode", "debug build", "build commit", "host", "system", "agreed terms",
                                 "filter state"]], outcome)
        self.assertEqual(outcome["end_state"], "finished", outcome)
        self.assertEqual(test.read("step.json")["exit_code"], 0, test.stated_errors())
        made = json.loads(test.stepped())
        self.assertEqual((made["mode"], made["end"], made["run_record_sha256"]),
                         ("check", {"state": "completed"}, outcome["record_sha256"]))
        self.assertEqual(len(test.compactions()), 2)  # the record and the marker of the start
        self.assertEqual((test.observed()["step_started"], test.observed()["end_dump_step_sha256"]),
                         (True, shapes.digest(test.stepped())))

if __name__ == "__main__":
    unittest.main()
