"""`python3 -B -m unittest discover -s bench/py -t bench/py -p 'test_run_*.py'`"""

import itertools
import json
import os
import re
import unittest

import run_admit
import run_conditions
import run_shapes as shapes
import run_stub
import write_steps
from test_run_admit import Case

GAP = {"gap_nanos": {"state": "measured", "value": 1}}
BACKLOG = {name: {"state": "inapplicable", "reason": "none"} for name in (
    "backlog_running_flushes", "backlog_running_compactions", "backlog_pending_compaction_bytes",
    "backlog_level0_files", "backlog_write_stopped", "backlog_delayed_write_rate")}


# Each `apply` that states no end of its own writes past the one before.
ENDS = itertools.count(1_000)


def phase(kind, figures=None, **details):
    if kind == "apply":
        details.setdefault("end", next(ENDS))
        details.setdefault("grouping", "0" * 16)
    return {"kind": kind, "details": details, "figures": figures or {}}


def asked(found):
    """The cell phase that asks for what a record's phase states."""
    keys = run_conditions.ASKED.get(found["details"].get("scenario", found["kind"]), ())
    return {"kind": found["kind"], **{key: found["details"][key] for key in keys if key in found["details"]}}


class Observations(Case):
    """Each observation is taken only of a run that shows its point."""

    def reasons_of(self, *phases):
        world = run_stub.World()
        made = world.run("c")
        world.sides.append(b"lines\n")
        made["record"]["series"] = {"side_sha256": shapes.digest(b"lines\n")}
        made["record"]["phases"] = list(phases)
        stated = [asked(found) for found in phases]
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
        idle = phase("apply", BACKLOG, end=0)
        for phases in ([apply, wait, quiet], [apply, maintain, wait, compacted], [wait, idle, quiet],
                       [maintain, wait, idle, compacted]):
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


class Malformed(Case):
    """A value of another kind gives an invalid entry that names it, and never stops the command."""

    def entry_reasons(self, change):
        world = run_stub.World("tuning")
        change(world.run("c")["record"])
        return self.reasons(world, "c")

    def test_an_apply_end_that_is_not_a_number(self):
        for details in ({}, {"end": None}, {"end": "9"}, {"end": [9]}, {"end": -1}, {"end": True}, {"end": 1 << 64}):
            with self.subTest(details=details):
                def change(record):
                    said = {**details, "grouping": "0" * 16}
                    record["phases"].insert(0, {"kind": "apply", "details": said, "figures": BACKLOG})
                    record["phases"].insert(1, phase("read", GAP, observation="post_burst"))
                    record["cell"]["phases"][:0] = [{"kind": "apply"}, {"kind": "read"}]

                # It is no write either, so no burst is made of it.
                reasons = self.entry_reasons(change)
                self.assertIn(shapes.BAD_APPLY_END, reasons)
                self.assertIn(shapes.NO_BURST_READINGS, reasons)

    def test_a_cell_input_that_is_not_an_object_of_numbers(self):
        for held in (None, [1], "tiny", {"loaded": "9"}):
            with self.subTest(held=held):
                def change(record):
                    record["cell"].update(input=held)
                    record["phases"].insert(0, phase("apply", BACKLOG, end=4))
                    record["cell"]["phases"].insert(0, {"kind": "apply"})

                self.assertIn(shapes.BAD_INPUT, self.entry_reasons(change))

    def test_a_prepared_input_s_base_that_is_not_a_name(self):
        world = run_stub.World("tuning")
        record = world.run("c", stated=run_stub.fixture_cell("c"))["record"]
        record["cell"]["input"]["base"] = ["complete"]
        self.assertIn(shapes.BASE_PROOF, self.reasons(world, "c"))

    def test_a_side_hash_that_is_not_a_hash(self):
        for held in (["9" * 64], {"sha": 1}, 5, "x"):
            with self.subTest(held=held):
                def change(record):
                    record["phases"].insert(0, phase("memory", report={"side_sha256": held}))
                    record["cell"]["phases"].insert(0, {"kind": "memory"})

                self.assertIn(shapes.NO_SIDE_NAMED, self.entry_reasons(change))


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
                stated = [asked(found) for found in made["record"]["phases"]]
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
                  "input": {"fixture": "tiny", "base": "complete", "loaded": 90, "edges_per_commit": 16}}
        made = world.run("c", stated=stated)
        proof = {"engine": "rocksdb", "kind": "compacted", "commits": 0, "edges": 90, "edges_per_commit": 16,
                 "settings": dict(run_stub.SETTINGS), "files_say": "what \u2014 they show"}
        copy = {"commits": 0, "edges": 90, "files": [{"name": "f", "bytes": 1}]}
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


class Reads(Case):
    """A fixture's read phase is the one asked, and says what came of it in the driver's form."""

    def found(self, change):
        world = run_stub.World("tuning")
        record = world.run("c", stated=run_stub.fixture_cell("c", "in-1"))["record"]
        change(record["phases"][0]["details"])
        return self.reasons(world, "c")

    def test_the_read_is_the_cell_s(self):
        for key, other in (("cell", "in-2"), ("observation", "post_burst"), ("seed", 8), ("count", 11)):
            for change in (lambda said, key=key: said.pop(key), lambda said, key=key, other=other:
                           said.update({key: other})):
                with self.subTest(key):
                    self.assertIn(shapes.READ_OTHER, self.found(change))

    def test_the_result_is_in_the_driver_s_form_or_a_reason_stands_in_its_place(self):
        def cannot(reason, keep=()):
            def change(said):
                for key in set(run_conditions.RESULT) - set(keep):
                    said.pop(key)
                said["not_expressible"] = reason

            return change

        self.assertEqual(self.found(cannot("no such read")), [])
        changes = [cannot(None), cannot(""), cannot(" "), cannot(1), cannot("why", keep=("rows",)),
                   lambda said: said.update(not_expressible=None)]
        changes += [lambda said, key=key, bad=bad: said.update({key: bad}) for key, bad in (
            ("starts", "A" * 64), ("rows", -1), ("rows", 1 << 64), ("digest", "garbage"), ("digest", "0" * 15),
            ("digest", None), ("more", 1))]
        changes.append(lambda said: (cannot("why")(said), said.update(warm_up=None)))
        for number, change in enumerate(changes):
            with self.subTest(number):
                self.assertEqual(self.found(change), [shapes.READ_UNSTATED])


    def test_a_read_that_could_not_be_made_has_no_figure(self):
        world = run_stub.World("tuning")
        record = world.run("c", stated=run_stub.fixture_cell("c", "in-1"))["record"]
        said = record["phases"][0]["details"]
        for key in run_conditions.RESULT:
            del said[key]
        said["not_expressible"] = "no such read"
        record["phases"][0]["figures"] = {"read_p99_nanos": {"state": "measured", "value": 1}}
        self.assertEqual(self.reasons(world, "c"), [shapes.READ_UNSTATED])

    def test_a_counter_is_one_of_64_bits(self):
        self.assertTrue(shapes.number((1 << 64) - 1) and shapes.integer(1 - (1 << 64)))
        for found in (shapes.number(1 << 64), shapes.integer(1 << 64), shapes.integer(-(1 << 64))):
            self.assertFalse(found)


class Ends(unittest.TestCase):
    """What a fixture's store must hold at the end, from its base and bursts."""

    # Each input's nodes, complete base, burst base and burst, written out apart from admission's table.
    SHAPES = {"five_million": (1_700_000, 5_000_000, 4_931_900, 1_000_000),
              "ten_million": (3_400_000, 10_000_000, 9_890_000, 1_000_000),
              "tiny": (60, 90, 63, 40), "tiny_flush": (1_000, 90, 63, 20_000)}

    def record(self, base, phases=(), fixture="tiny", loaded=None, **end):
        nodes, complete, core, burst = self.SHAPES[fixture]
        loaded = loaded or (core if base == "burst" else complete)
        held = core + burst if base == "burst" else complete
        said = {"edges": held, "nodes": nodes, "commits": 5 + (base == "burst") * -(-burst // 10_000),
                "checked": "counts", **end}
        return {"cell": {"input": {"fixture": fixture, "base": base, "loaded": loaded}}, "base_commits": 5,
                "base_proof": {"edges": loaded, "commits": 5}, "fixture_end": said, "phases": list(phases)}

    def burst(self, fixture="tiny", **change):
        _, _, core, burst = self.SHAPES[fixture]
        details = {"write_path": "ingest", "edges_per_commit": 10_000, "end": core + burst,
                   "commits": 5 + -(-burst // 10_000), **change}
        return phase("apply", **details)

    def test_each_input_ends_as_its_shape_says(self):
        for fixture, (nodes, complete, core, burst) in self.SHAPES.items():
            with self.subTest(fixture):
                self.assertTrue(run_conditions.ended(self.record("complete", fixture=fixture)))
                found = self.record("burst", [self.burst(fixture)], fixture=fixture)
                self.assertTrue(run_conditions.ended(found))
                for base, loaded in (("complete", complete - 1), ("complete", core), ("burst", complete),
                                     ("burst", core + 1)):
                    phases = [self.burst(fixture)] if base == "burst" else []
                    wrong = self.record(base, phases, fixture=fixture, loaded=loaded)
                    if base == "complete":
                        wrong["fixture_end"]["edges"] = loaded
                    self.assertFalse(run_conditions.ended(wrong))
                # A burst base of another size is wrong though its burst and end add up.
                for loaded in (complete, core + 1):
                    apply = self.burst(fixture, end=loaded + burst)
                    wrong = self.record("burst", [apply], fixture=fixture, loaded=loaded, edges=loaded + burst)
                    self.assertFalse(run_conditions.ended(wrong))
                self.assertFalse(run_conditions.ended(self.record("complete", fixture=fixture, nodes=nodes - 1)))

    def test_a_base_that_is_only_read_ends_as_it_was(self):
        self.assertTrue(run_conditions.ended(self.record("complete", [phase("read")])))
        for change in ({"checked": "failed"}, {"checked": "rows"}, {"edges": 0}, {"commits": 6}, {"edges": 90.0}):
            with self.subTest(change=change):
                self.assertFalse(run_conditions.ended(self.record("complete", **change)))
        self.assertFalse(run_conditions.ended(self.record("complete", [self.burst()])))
        for change in (lambda found: found.update(base_commits=4), lambda found: found.update(base_proof=None),
                       lambda found: found["cell"]["input"].update(fixture="other"),
                       lambda found: found["cell"]["input"].update(base="other"),
                       lambda found: found["base_proof"].update(edges=89)):
            found = self.record("complete")
            change(found)
            self.assertFalse(run_conditions.ended(found))

    def test_a_burst_is_a_measuring_one_and_states_the_commits_its_edges_make(self):
        for change in ({"commits": 987}, {"commits": None}, {"commits": 6.0}, {"write_path": "ordinary"},
                       {"edges_per_commit": 1, "commits": 45}, {"edges_per_commit": 0}, {"end": 102}):
            with self.subTest(change=change):
                self.assertFalse(run_conditions.ended(self.record("burst", [self.burst(**change)])))
        # The end agrees with the other batch size, which no measuring run writes.
        self.assertFalse(run_conditions.ended(self.record("burst", [self.burst(edges_per_commit=1, commits=45)],
                                                          commits=45)))
        memory = phase("memory", edges_per_commit=10_000)
        self.assertTrue(run_conditions.ended(self.record("burst", [memory])))
        self.assertFalse(run_conditions.ended(self.record("burst", [phase("memory", edges_per_commit=16)], commits=8)))
        for phases in ([], [self.burst(), self.burst()]):
            self.assertFalse(run_conditions.ended(self.record("burst", phases)))


class Lookups(Case):
    """A lookup states the point, the seed and the count its cell asks."""

    def test_a_lookup_of_another_point_seed_or_count_on_one_arm_is_refused(self):
        for key, other in (("observation", "after_compaction"), ("seed", 8), ("count", 101)):
            with self.subTest(key):
                world = run_stub.World("holdout")
                made = {engine: world.run("c", engine) for engine in ("rocksdb", "redb")}
                made["redb"]["record"]["phases"][1]["details"][key] = other
                self.assertIn(shapes.LOOKUP_UNLIKE, self.reasons(world, "c", "redb"))
                self.assertNotIn(shapes.LOOKUP_UNLIKE, self.reasons(world, "c", "rocksdb"))


class Writes(Case):
    """An `apply` or a memory phase states back every field its cell asks."""

    APPLY = {"write_path": "ingest", "edges_per_commit": 10_000, "end": 400}

    def arms(self, kind, asked, said):
        """The reasons of the two arms of a pair whose cell asks `asked`, where only redb's record states `said`."""
        world = run_stub.World("holdout")
        made = {engine: world.run("c", engine) for engine in ("rocksdb", "redb")}
        made["rocksdb"]["go"]["cells"][0]["phases"].insert(0, {"kind": kind, **asked})
        for engine, run in made.items():
            details = dict(said if engine == "redb" else asked)
            if kind == "apply":
                details.setdefault("grouping", "0" * 16)
            run["record"]["cell"]["phases"].insert(0, {"kind": kind, **asked})
            run["record"]["phases"].insert(0, {"kind": kind, "details": details, "figures": BACKLOG})
        return {engine: self.reasons(world, "c", engine) for engine in made}

    def test_a_stale_value_of_any_asked_field_on_one_arm_is_refused(self):
        for kind, asked, stale in (
                ("apply", self.APPLY, {"write_path": "ordinary", "edges_per_commit": 1, "end": 401}),
                ("memory", {"scenario": "held_burst", "edges_per_commit": 10_000},
                 {"scenario": "release_compaction", "edges_per_commit": 1}),
                ("memory", {"scenario": "release_compaction", "edges_per_commit": 10_000},
                 {"scenario": "held_burst", "edges_per_commit": 1}),
                ("memory", {"scenario": "largest_reads", "seed": 7, "count": 100},
                 {"scenario": "held_burst", "seed": 8, "count": 101})):
            self.assertNotIn(shapes.BURST_OTHER, sum(self.arms(kind, asked, asked).values(), []))
            self.assertEqual(set(stale), set(asked))
            for key, value in stale.items():
                for said in ({**asked, key: value}, {name: found for name, found in asked.items() if name != key}):
                    with self.subTest(scenario=asked.get("scenario", kind), key=key, said=said.get(key)):
                        found = self.arms(kind, asked, said)
                        self.assertIn(shapes.BURST_OTHER, found["redb"])
                        self.assertNotIn(shapes.BURST_OTHER, found["rocksdb"])

    def test_a_field_the_cell_lacks_is_not_stated_and_one_it_adds_is(self):
        for kind, asked in (("apply", self.APPLY), ("memory", {"scenario": "largest_reads", "seed": 7, "count": 1})):
            for key in set(asked) - {"scenario"}:
                lacking = {name: found for name, found in asked.items() if name != key}
                # Null is a value too: a record that states it says more than the cell.
                for value in (asked[key], None):
                    with self.subTest(kind=kind, key=key, value=value):
                        found = self.arms(kind, lacking, {**lacking, key: value})
                        self.assertIn(shapes.BURST_OTHER, found["redb"])
        more = {**self.APPLY, "more": None}
        self.assertIn(shapes.BURST_OTHER, self.arms("apply", more, self.APPLY)["redb"])

    def test_an_apply_states_its_grouping_in_the_driver_s_form(self):
        for grouping in (None, "0" * 15, "A" * 16, 7):
            with self.subTest(grouping=grouping):
                found = self.arms("apply", self.APPLY, {**self.APPLY, "grouping": grouping})
                self.assertIn(shapes.BAD_GROUPING, found["redb"])
                self.assertNotIn(shapes.BAD_GROUPING, found["rocksdb"])


class Drift(unittest.TestCase):
    """The table of the prepared inputs is the driver's."""

    def test_the_shapes_are_the_ones_the_driver_makes(self):
        paired = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "graxbench", "src", "paired")

        def source(name):
            with open(os.path.join(paired, name), encoding="utf-8") as text:
                return text.read()

        def number(found):
            return int(found.replace("_", ""))

        def part(text, start, end):
            return text[text.index(start):].split(end, 1)[0]

        fixture, run = source("fixture.rs"), source("fixture_run.rs")
        tiny = part(fixture, "pub fn tiny()", "fn sized(")
        nodes, edges, burst = (number(re.search(rf"\b{key}: ([\d_]+),", tiny)[1])
                               for key in ("nodes", "edges", "burst"))
        completing = 0
        for appended, out, apart in re.findall(
                r"group\(\d+, (\d+), (\d+), InSide::\w+(?:\((\d+)\))?\)", tiny):
            completing += int(appended) * (int(out) + int(apart or 0))
        large_burst = number(re.search(r"\bburst: ([\d_]+),", part(fixture, "fn sized(", "pub enum Order"))[1])
        found = {"tiny": (nodes, edges, completing, burst)}
        flush = part(run, "Named::TinyFlush => Shape {", "..Shape::tiny()")
        found["tiny_flush"] = (number(re.search(r"nodes: ([\d_]+),", flush)[1]), edges, completing,
                               number(re.search(r"burst: ([\d_]+),", flush)[1]))
        for name, written in (("five_million", "five"), ("ten_million", "ten")):
            sized = re.search(rf"fn {name}\(\) -> Self \{{\s*Self::sized\(([\d_]+), ([\d_]+),", fixture)
            # The completing edges of a sized shape, as the driver's own test writes them out.
            counts = re.search(rf"let {written} = \(Shape::{name}\(\), [\d_]+, ([\d_]+),", fixture)
            found[name] = (number(sized[2]), number(sized[1]), number(counts[1]), large_burst)
        self.assertEqual(found, run_conditions.FIXTURES)
        self.assertEqual(re.search(r"const BURST: [^=]*= \(WritePath::(\w+), ([\d_]+)\);", run).groups(),
                         ("Ingest", "10_000"))
        self.assertEqual(run_conditions.BURST, {"write_path": "ingest", "edges_per_commit": 10_000})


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
                    ("build", {"engine": "redb"}), ("build", {"engine": "rocksdb"}), ("store_mark", "0" * 64),
                    ("store_mark", None),
                    ("build", {"engine": "rocksdb", "commit": "c" * 40, "debug": False}),
                    ("build", {"engine": "rocksdb", "commit": run_stub.COMMITS["rocksdb"], "debug": True})))):
            with self.subTest(change=change):
                entry = self.entry(lambda world, made: made.update(compaction=change))
                self.assertEqual((entry["step"], entry["reasons"]), (state, []))

    def test_a_completed_step_is_one_only_as_the_whole_record_the_report_takes(self):
        for engine in ("rocksdb", "redb"):
            world = run_stub.World("tuning")
            found = run_stub.compaction(world.run("c", engine)["record"], "0" * 64)
            figures = found["figures"]
            changes = {
                "settings": {"settings": []}, "version": {"version": 2}, "version as a flag": {"version": True},
                "a cause beside completed": {"end": {"state": "completed", "cause": "out_of_memory"}},
                "no quiescence": {"quiescence": ""}, "no byte window": {"byte_window": None},
                "a name too many": {"other": 1},
                "sizes": {"figures": {**figures, "store_grown_bytes": {"state": "measured", "value": 1}}},
                "a figure too many": {"figures": {**figures, "other": {"state": "measured", "value": 1}}},
                "a negative figure": {"figures": {**figures, "device_read_bytes": {"state": "measured", "value": -1}}},
                **{f"a log: {log!r}": {"engine_log_sha256": log} for log in
                   (("no hash", "6" * 63) if engine == "redb" else (None, "6" * 63))}}
            for what, change in changes.items():
                world = run_stub.World("tuning")
                world.run("c", engine)["compaction"] = change
                with self.subTest(what, engine=engine):
                    entry, = self.admit(world)
                    # The run's own figures stand.
                    self.assertEqual((entry["step"], entry["reasons"]), ("failed", []))

    def test_a_step_claimed_to_have_started_on_a_cell_with_none_is_refused(self):
        def claimed(world, made):
            made["record"]["filter"].update(installed=True, launcher_sha256=run_stub.LAUNCHER)
            made["observed"]["step_started"] = True

        entry = self.entry(claimed, disk_waits=False)
        self.assertEqual((entry["step"], entry["reasons"]), ("none", [shapes.NO_STEP_TO_START]))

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
            for name in write_steps.FIGURES:
                for how, change in (("dropped", lambda found: found.pop(name)),
                                    ("inapplicable", lambda found: found.update({name: none})),
                                    ("failed", lambda found: found.update({name: {"state": "failed", "value": 1}}))):
                    world = run_stub.World("tuning")
                    made = world.run("c", engine)
                    found = run_stub.compaction(made["record"], "0" * 64)["figures"]
                    change(found)
                    made["compaction"] = {"figures": found}
                    allowed = how == "inapplicable" and engine == "redb" and name not in write_steps.ALWAYS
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
