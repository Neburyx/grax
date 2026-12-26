"""`python3 -B -m unittest discover -s bench/py -t bench/py -p 'test_run_*.py'`"""

import json
import os
import unittest

import run_admit
import run_conditions
import run_shapes as shapes
import run_stub
from test_run_admit import Case

GAP = {"gap_nanos": {"state": "measured", "value": 1}}
BACKLOG = {name: {"state": "inapplicable", "reason": "none"} for name in (
    "backlog_running_flushes", "backlog_running_compactions", "backlog_pending_compaction_bytes",
    "backlog_level0_files", "backlog_write_stopped", "backlog_delayed_write_rate")}


def phase(kind, figures=None, **details):
    return {"kind": kind, "details": details, "figures": figures or {}}


class Observations(Case):
    """Each observation is taken only of a run that shows its point."""

    def reasons_of(self, *phases):
        world = run_stub.World()
        made = world.run("c")
        world.sides.append(b"lines\n")
        made["record"]["series"] = {"side_sha256": shapes.digest(b"lines\n")}
        made["record"]["phases"] = list(phases)
        stated = [{"kind": found["kind"]} for found in phases]
        made["go"]["cells"][0]["phases"] = made["record"]["cell"]["phases"] = stated
        return set(self.reasons(world, "c")) - {shapes.LOOKUP_UNLIKE}

    def test_a_read_after_a_burst_needs_its_gap_and_the_burst_s_backlog(self):
        read, lookup = (phase(kind, GAP, observation="post_burst") for kind in ("read", "lookup"))
        apply = phase("apply", BACKLOG)
        for phases in ([apply, read], [apply, lookup]):
            self.assertEqual(self.reasons_of(*phases), set())
        lacking = {key: value for key, value in BACKLOG.items() if key != "backlog_level0_files"}
        for phases in ([phase("apply", lacking), read], [apply, phase("quiesce"), read], [read],
                       [apply, phase("read", observation="post_burst")], [apply, phase("maintain"), read],
                       # A lookup ends the burst, also one that was skipped.
                       [apply, lookup, read], [apply, phase("lookup", observation="post_burst", skipped="s"), read],
                       # An apply that wrote nothing is no burst.
                       [phase("apply", BACKLOG, end=0), read]):
            with self.subTest(phases=phases):
                self.assertEqual(self.reasons_of(*phases), {shapes.NO_BURST_READINGS})

    def test_a_read_leaves_the_burst_and_an_out_adjacency_read_is_its_first(self):
        apply = phase("apply", BACKLOG, end=4)

        def read(cell):
            return phase("read", GAP, observation="post_burst", cell=cell)

        for phases in ([apply, read("in-1"), read("label-scan")], [apply, read("out-1"), read("in-1")],
                       [apply, read("out-1"), phase("apply", BACKLOG, end=8), read("out-10")]):
            with self.subTest(phases=phases):
                self.assertEqual(self.reasons_of(*phases), set())
        for phases in ([apply, read("in-1"), read("out-1")], [apply, read("out-1"), read("out-10")],
                       # An apply that wrote nothing starts no new burst to be first after.
                       [apply, read("in-1"), phase("apply", BACKLOG, end=8), read("in-1"), read("out-1")]):
            with self.subTest(phases=phases):
                self.assertEqual(self.reasons_of(*phases), {shapes.GATED_NOT_FIRST})

    def test_a_quiet_or_compacted_read_needs_what_makes_it_so(self):
        quiet, compacted = (phase("lookup", observation=name)
                            for name in ("naturally_quiescent", "after_compaction"))
        apply, maintain, wait = phase("apply", BACKLOG), phase("maintain"), phase("quiesce")
        for phases in ([apply, wait, quiet], [apply, maintain, wait, compacted]):
            self.assertEqual(self.reasons_of(*phases), set())
        for phases in ([quiet], [wait, apply, quiet], [maintain, wait, quiet], [wait, compacted],
                       [maintain, compacted], [maintain, wait, apply, wait, compacted],
                       [wait, maintain, compacted]):
            with self.subTest(phases=phases):
                self.assertEqual(self.reasons_of(*phases), {shapes.NOT_QUIET})

    def test_a_compacted_base_is_read_before_any_write_or_maintain(self):
        read, idle = phase("read", observation="compacted_base"), phase("apply", BACKLOG, end=0)
        for phases in ([read], [idle, read], [phase("quiesce"), read, read]):
            self.assertEqual(self.reasons_of(*phases), set())
        for phases in ([phase("apply", BACKLOG), read], [phase("apply", BACKLOG), phase("quiesce"), read],
                       [phase("maintain"), read], [phase("maintain"), phase("quiesce"), read]):
            with self.subTest(phases=phases):
                self.assertEqual(self.reasons_of(*phases), {shapes.NOT_BASE})

    def test_a_reading_names_a_point_its_kind_can_be_taken_at(self):
        for kind, names in (("lookup", ("compacted_base", "settled", None)),
                            ("read", ("naturally_quiescent", "after_compaction", "settled", None))):
            for name in names:
                for more in ({}, {"skipped": "s"}):
                    with self.subTest(kind=kind, name=name, more=more):
                        found = phase(kind, observation=name, **more)
                        self.assertEqual(self.reasons_of(found), {shapes.UNKNOWN_OBSERVATION})

    def test_a_lookup_that_was_skipped_needs_nothing(self):
        self.assertEqual(self.reasons_of(phase("lookup", observation="post_burst", skipped="warm")), set())

    def test_the_phases_are_the_cell_s_in_their_order(self):
        for change in (lambda phases: phases + [phase("maintain")], lambda phases: phases[:1],
                       lambda phases: phases[::-1]):
            world = run_stub.World()
            record = world.run("c")["record"]
            record["phases"] = change(record["phases"])
            self.assertIn(shapes.PHASES_UNLIKE, self.reasons(world, "c"))


class Sides(Case):
    def test_a_read_after_a_burst_and_each_memory_phase_name_a_side_file(self):
        held = {"side_sha256": shapes.digest(b"lines\n")}
        read = phase("read", GAP, observation="post_burst", cell="in-1")
        for phases, series, expected in (
                ([read], None, [shapes.NO_SIDE_NAMED]), ([read], {}, [shapes.NO_SIDE_NAMED]), ([read], held, []),
                ([phase("memory")], held, [shapes.NO_SIDE_NAMED]),
                ([phase("memory", report={})], None, [shapes.NO_SIDE_NAMED]),
                ([phase("memory", report=held), phase("memory")], None, [shapes.NO_SIDE_NAMED]),
                ([phase("memory", report=held)], None, [])):
            with self.subTest(phases=phases, series=series):
                world = run_stub.World("tuning")
                made = world.run("c")
                world.sides.append(b"lines\n")
                made["record"]["series"] = series
                made["record"]["phases"] = [phase("apply", BACKLOG), *phases]
                stated = [{"kind": found["kind"]} for found in made["record"]["phases"]]
                made["go"]["cells"][0]["phases"] = made["record"]["cell"]["phases"] = stated
                self.assertEqual(sorted(set(self.reasons(world, "c")) - {shapes.LOOKUP_UNLIKE}), expected)


class Figures(Case):
    def found(self, change, engine="rocksdb", disk_waits=True):
        world = run_stub.World("tuning")
        made = world.run("c", engine, stated=run_stub.cell("c", disk_waits))
        if not disk_waits:
            made["record"]["filter"].update(installed=True, launcher_sha256=run_stub.LAUNCHER)
        change(made["record"]["figures"])
        return self.reasons(world, "c", engine)

    def test_the_counters_a_run_must_have_measured(self):
        none = {"state": "inapplicable", "reason": "none"}
        recovery = "engine_recovery_flushed_bytes"
        process = [f"process_{what}_bytes" for what in ("read", "written", "cancelled_write", "wchar")]
        device = ["device_read_bytes", "device_written_bytes"]
        for names, engine, disk_waits, drop, replace in (
                (process, "rocksdb", True, True, True), (process, "rocksdb", False, True, True),
                (device, "rocksdb", True, True, True), (device, "rocksdb", False, True, False),
                ([recovery], "rocksdb", True, True, True), ([recovery], "redb", True, True, False)):
            for name in names:
                with self.subTest(name, engine=engine, disk_waits=disk_waits):
                    self.assertEqual(self.found(lambda found: found.pop(name), engine, disk_waits),
                                     [shapes.NO_COUNTER] if drop else [])
                    self.assertEqual(self.found(lambda found: found.update({name: none}), engine, disk_waits),
                                     [shapes.NO_COUNTER] if replace else [])
        self.assertEqual(self.found(lambda found: None, "redb"), [])

    def test_only_an_accounting_row_may_be_partial_and_it_says_why(self):
        partial = {"state": "partial", "value": 1, "reason": "part"}
        for name, figure, expected in (
                ("accounting_x", partial, []), ("other", partial, [shapes.BAD_FIGURE]),
                ("accounting_x", {**partial, "reason": " "}, [shapes.BAD_FIGURE])):
            with self.subTest(name, figure=figure):
                self.assertEqual(self.found(lambda found: found.update({name: figure})), expected)

    def test_a_figure_is_read_or_says_why_not_wherever_it_stands(self):
        for bad in ({"state": "inapplicable", "reason": " "}, {"state": "measured", "value": -1},
                    {"state": "measured"}, {"state": "partial", "value": True}, {"state": "failed", "value": 1}, 1):
            for where in ("run", "phase"):
                with self.subTest(bad=bad, where=where):
                    world = run_stub.World()
                    record = world.run("c")["record"]
                    held = record["figures"] if where == "run" else record["phases"][0]["figures"]
                    held["other"] = bad
                    self.assertEqual(self.reasons(world, "c"), [shapes.BAD_FIGURE])


class Fixtures(Case):
    def fixture_run(self, change=lambda record, proof, copy: None):
        world = run_stub.World("tuning")
        stated = {**run_stub.cell("c"),
                  "input": {"fixture": "tiny", "base": "complete", "loaded": 9, "edges_per_commit": 3}}
        made = world.run("c", stated=stated)
        proof = {"engine": "rocksdb", "kind": "compacted", "commits": 0, "edges": 9, "edges_per_commit": 3,
                 "settings": dict(run_stub.SETTINGS), "files_say": "what \u2014 they show"}
        copy = {"commits": 0, "edges": 9, "files": [{"name": "f", "bytes": 1}]}
        made["record"].update(base_proof=proof)
        made["record"]["base_check"].update(base=None, loaded_with=None, fixture=copy)
        # As the driver hashes it: compact, in its own order, text unescaped.
        copy["proof_sha256"] = shapes.digest(json.dumps(proof, separators=(",", ":"), ensure_ascii=False).encode())
        change(made["record"], proof, copy)
        return world, made

    def test_its_base_is_the_checked_copy_and_it_has_no_step(self):
        world, _ = self.fixture_run()
        entry, = self.admit(world)
        self.assertEqual((entry["reasons"], entry["step"]), ([], "none"))
        world, _ = self.fixture_run(lambda record, proof, copy: record["base_check"].update(fixture=None))
        self.assertEqual(self.reasons(world, "c"), sorted([shapes.BASE_PROOF, shapes.BASE_OTHER]))

    def test_the_checked_copy_is_held_to_the_proof_and_the_proof_to_the_run(self):
        def rehashed(key, value):
            def change(record, proof, copy):
                proof[key] = value
                copy["proof_sha256"] = shapes.digest(
                    json.dumps(proof, separators=(",", ":"), ensure_ascii=False).encode())
                if key in copy:
                    copy[key] = value
            return change

        changes = [rehashed(key, value) for key, value in (
            ("engine", "redb"), ("kind", "loaded"), ("edges", 8), ("edges_per_commit", 4), ("settings", {}))]
        changes += [lambda record, proof, copy, key=key, value=value: copy.update({key: value}) for key, value in (
            ("proof_sha256", "0" * 64), ("commits", 1), ("edges", 8), ("files", []))]
        changes += [lambda record, proof, copy: record.update(base_proof=None)]
        for number, change in enumerate(changes):
            with self.subTest(number):
                world, _ = self.fixture_run(change)
                self.assertIn(shapes.BASE_PROOF, self.reasons(world, "c"))


class Bases(Case):
    def test_the_base_was_loaded_with_the_cell_s_settings_and_states_an_expected_state(self):
        for change, expected in (
                (lambda check: check["loaded_with"].pop("settings"), shapes.BASE_INPUT),
                (lambda check: check["loaded_with"]["settings"].update(store_cache_bytes=1), shapes.BASE_INPUT),
                (lambda check: check.pop("expected_sha256"), shapes.BASE_UNSTATED),
                (lambda check: check.update(expected_sha256="x"), shapes.BASE_UNSTATED)):
            world = run_stub.World("gated")
            change(world.run("c")["record"]["base_check"])
            other = world.run("c", "redb")
            change(other["record"]["base_check"])
            for engine in ("rocksdb", "redb"):
                with self.subTest(expected, engine=engine):
                    self.assertEqual(self.reasons(world, "c", engine), [expected])


class Steps(Case):
    def entry(self, change, profile="tuning", disk_waits=True):
        world = run_stub.World(profile)
        made = world.run("c", stated=run_stub.cell("c", disk_waits))
        change(world, made)
        return next(entry for entry in self.admit(world) if entry["engine"] == "rocksdb")

    def test_a_step_that_failed_or_is_missing_leaves_the_run_valid(self):
        for state, change in (
                ("completed", {}),
                ("failed", {"end": {"state": "failed"}}),
                ("failed", {"figures": {}}),
                ("missing", None),
                *(("not this run's", {key: value}) for key, value in (
                    ("mode", "check"), ("binary_sha256", "0" * 64), ("driver_source_sha256", None),
                    ("scope", "other"), ("repetition", 1), ("session", "s9"), ("cell", {}), ("host", None),
                    ("build", {"engine": "redb"})))):
            with self.subTest(change=change):
                entry = self.entry(lambda world, made: made.update(compaction=change))
                self.assertEqual((entry["step"], entry["reasons"]), (state, []))

    def test_a_run_without_disk_waits_has_no_step(self):
        world = run_stub.World("tuning")
        world.run("c", stated=run_stub.cell("c", False))["record"]["filter"].update(
            installed=True, launcher_sha256=run_stub.LAUNCHER)
        entry, = self.admit(world)
        self.assertEqual((entry["step"], entry["reasons"]), ("none", []))

    def test_tuning_asks_for_no_parity_and_the_others_do(self):
        for profile, expected in (("tuning", []), ("holdout", [shapes.NO_PARITY]), ("gated", [shapes.NO_PARITY])):
            with self.subTest(profile):
                entry = self.entry(lambda world, made: world.compare.update({("c", 0): None}), profile)
                self.assertEqual(entry["reasons"], expected)

    def test_a_side_file_the_set_holds_satisfies_the_record(self):
        for named in ("series", "report"):
            with self.subTest(named):
                def change(world, made):
                    world.sides.append(b"lines\n")
                    held = {"side_sha256": shapes.digest(b"lines\n")}
                    if named == "series":
                        made["record"]["series"] = held
                    else:
                        made["record"]["phases"].insert(0, phase("memory", report=held))
                        for stated in (made["go"]["cells"][0], made["record"]["cell"]):
                            stated["phases"].insert(0, {"kind": "memory"})

                self.assertEqual(self.entry(change)["reasons"], [])


    def test_a_completed_step_states_its_bytes(self):
        none = {"state": "inapplicable", "reason": "none"}
        for engine in ("rocksdb", "redb"):
            for name in run_conditions.STEP_FIGURES:
                for how, change in (("dropped", lambda found: found.pop(name)),
                                    ("inapplicable", lambda found: found.update({name: none})),
                                    ("failed", lambda found: found.update({name: {"state": "failed", "value": 1}}))):
                    world = run_stub.World("tuning")
                    made = world.run("c", engine)
                    found = run_stub.compaction(made["record"], "0" * 64)["figures"]
                    change(found)
                    made["compaction"] = {"figures": found}
                    logged = name in run_conditions.ENGINE or name == "unsampled_reopen_table_bytes"
                    allowed = how == "inapplicable" and engine == "redb" and logged
                    with self.subTest(name, engine=engine, how=how):
                        entry, = self.admit(world)
                        self.assertEqual(entry["step"], "completed" if allowed else "failed")

    def test_an_end_dump_that_names_a_step_the_set_lacks_is_refused(self):
        for disk_waits in (True, False):
            def change(world, made):
                made["compaction"] = None
                made["observed"]["end_dump_step_sha256"] = "1" * 64
                if not disk_waits:
                    made["record"]["filter"].update(installed=True, launcher_sha256=run_stub.LAUNCHER)

            entry = self.entry(change, disk_waits=disk_waits)
            self.assertEqual(entry["reasons"], [shapes.STEP_NOT_IN_SET])

    def test_the_runner_s_device_readings_are_required_with_disk_waits_too(self):
        for disk_waits in (True, False):
            def change(world, made):
                made["observed"]["device"] = None
                if not disk_waits:
                    made["record"]["filter"].update(installed=True, launcher_sha256=run_stub.LAUNCHER)

            self.assertEqual(self.entry(change, disk_waits=disk_waits)["reasons"], [shapes.NO_DEVICE])


class Stopped(Case):
    def refused(self, part, name, data):
        world = run_stub.World()
        world.run("c")
        folder = self.folder()
        set_file = world.write(folder)
        with open(os.path.join(folder, part, name), "wb") as out:
            out.write(data(os.path.join(folder, part)))
        with self.assertRaises(run_admit.Refused) as caught:
            run_admit.load(set_file)
        return str(caught.exception)

    def test_a_step_or_an_observation_of_nothing_and_two_of_one(self):
        def first(change):
            def data(folder):
                with open(os.path.join(folder, sorted(os.listdir(folder))[0]), encoding="utf-8") as found:
                    return change(found.read()).encode()

            return data

        for part, change, said in (
                ("compactions", lambda text: text.replace('"run_record_sha256": "', '"run_record_sha256": "0', 1),
                 "wrong field"),
                ("compactions", lambda text: text.replace('"completed"', '"failed"'), "two compaction records"),
                ("observations", lambda text: text.replace('"attempt": "', '"attempt": "x'), "of no attempt"),
                ("observations", lambda text: text.replace('"exit_code": 0', '"exit_code": 1'), "two observations")):
            with self.subTest(said):
                self.assertIn(said, self.refused(part, "extra.json", first(change)))
        orphan = json.dumps(run_stub.compaction(run_stub.record(run_stub.cell("c"), "rocksdb", 0), "0" * 64))
        self.assertIn("of no record", self.refused("compactions", "extra.json", lambda _: orphan.encode()))


if __name__ == "__main__":
    unittest.main()
