"""`python3 -B -m unittest discover -s bench/py -t bench/py -p 'test_run_*.py'`"""

import functools
import unittest

import run_admit
import run_conditions
import run_sets
import run_shapes as shapes
import run_stub
from test_run_admit import Case

DECIDED = {"cause": "harness fault", "evidence": "e", "figures_seen": "none"}


class Fixtures(Case):
    def pair(self, *reads, profile="holdout", change=lambda rocks, redb: None, whole=False):
        world = run_stub.World(profile)
        stated = run_stub.fixture_cell("c", *reads)
        arms = [world.run("c", engine, stated=stated) for engine in ("rocksdb", "redb")]
        change(*(arm["record"] for arm in arms))
        if whole:
            return run_admit.admit(run_admit.load(world.write(self.folder())))
        return [(entry["parity"], entry["reasons"]) for entry in self.admit(world)]

    def test_arms_on_another_boot_machine_or_session_are_no_pair(self):
        for key in ("boot", "machine", "session"):
            with self.subTest(key):
                result = self.pair("in-1", profile="gated", whole=True,
                                   change=lambda rocks, redb, key=key: redb["host"].update({key: "9" * 64}))
                differs = shapes.PAIR["machine, boot or session"]
                self.assertTrue(all(differs in entry["reasons"] for entry in result["attempts"]))
                self.assertEqual(result["set"]["reasons"], [f"{shapes.PLAN['split']}: c:0"])

    def test_the_read_phases_of_the_arms_stand_for_their_rows(self):
        for profile in ("holdout", "gated"):
            with self.subTest(profile):
                self.assertEqual(self.pair("in-1", "out-1", profile=profile), [(run_sets.READS, [])] * 2)

    def test_a_run_with_no_read_it_can_compare_rests_on_its_own_end_check_and_says_so(self):
        def cannot(*records):
            for record in records:
                details = record["phases"][0]["details"]
                record["phases"][0]["details"] = {
                    **{key: details[key] for key in run_conditions.REQUESTED}, "not_expressible": "s"}

        self.assertEqual(self.pair(), [(run_sets.ENDS, [])] * 2)
        self.assertEqual(self.pair("in-1", change=cannot), [(run_sets.ENDS, [])] * 2)

    def test_each_field_of_a_read_is_compared_and_must_be_stated(self):
        for key, other, bad in (("starts", "4" * 64, "x"), ("rows", 6, True), ("digest", "1" * 16, " "),
                                ("cell", "in-2", None)):
            with self.subTest(key):
                found = self.pair("in-1", "out-1", change=lambda rocks, redb, key=key, other=other:
                                  redb["phases"][1]["details"].update({key: other}))
                expected = [[shapes.READS_UNLIKE]] * 2
                if key == "cell":
                    # The redb arm, listed last or first, also reads what was not asked.
                    expected = sorted([expected[0], sorted([shapes.READ_OTHER, shapes.READS_UNLIKE])], key=len)
                self.assertEqual(sorted((reasons for _, reasons in found), key=len), expected)
            if bad is None:
                continue
            for how in ("both lack it", "malformed"):
                def change(rocks, redb, key=key, bad=bad, how=how):
                    for record in (rocks, redb):
                        record["phases"][0]["details"].pop(key)
                        if how == "malformed":
                            record["phases"][0]["details"][key] = bad

                with self.subTest(key, how=how):
                    found = self.pair("in-1", change=change)
                    self.assertEqual([reasons for _, reasons in found], [[shapes.READ_UNSTATED]] * 2)

    def test_a_null_reason_does_not_take_a_read_out_of_the_comparison(self):
        def change(rocks, redb):
            for record in (rocks, redb):
                record["phases"][0]["details"]["not_expressible"] = None
            redb["phases"][0]["details"]["rows"] = 6

        for parity, reasons in self.pair("in-1", change=change):
            self.assertEqual(parity, run_sets.READS)
            self.assertIn(shapes.READS_UNLIKE, reasons)

    def test_arms_with_another_number_of_reads_are_unlike(self):
        found = self.pair("in-1", "out-1", change=lambda rocks, redb: redb["phases"].pop())
        self.assertTrue(all(shapes.READS_UNLIKE in reasons for _, reasons in found), found)

    def test_both_arms_need_the_check_of_their_end(self):
        for bad in (None, {}, {"edges": 9, "nodes": 1, "commits": 0}, {"edges": 9, "nodes": 1, "commits": -1,
                                                                       "checked": "counts"}):
            with self.subTest(bad=bad):
                found = self.pair(change=lambda rocks, redb, bad=bad: redb.update(fixture_end=bad))
                self.assertEqual([reasons for _, reasons in found], [[shapes.NO_FIXTURE_END]] * 2)

    def test_the_end_check_is_required_in_tuning_which_compares_nothing(self):
        world = run_stub.World("tuning")
        del world.run("c", stated=run_stub.fixture_cell("c"))["record"]["fixture_end"]
        entry, = self.admit(world)
        self.assertEqual((entry["parity"], entry["reasons"]), (None, [shapes.NO_FIXTURE_END]))

    def test_a_phase_only_one_arm_can_express_is_refused_of_a_stream_too(self):
        world = run_stub.World()
        world.run("c")
        world.run("c", "redb")["record"]["phases"][1]["details"]["not_expressible"] = "s"
        self.assertEqual([(entry["parity"], entry["reasons"]) for entry in self.admit(world)],
                         [(run_sets.DUMPS, [shapes.ONE_ARM_EXPRESSED])] * 2)


class Planned(Case):
    """The runs that count, held to the plan."""

    def found(self, profile="gated", change=lambda plan, attempts, log: None, cells=("c", "d"),
              repetitions=(0,), clocks=lambda stamps: None):
        """The set's verdict. `change` may reorder `log`, the keys of the attempts in the order they started, and
        `clocks` then changes the stamps, which otherwise follow the log."""
        world = run_stub.World(profile)
        for cell in cells:
            for repetition in repetitions:
                for engine in ("rocksdb", "redb"):
                    world.run(cell, engine, repetition)
        inputs = run_admit.load(world.write(self.folder()))
        attempts = {tuple(line["id"].split(":")[1:]): line for line in inputs["attempts"]}
        log = [(run["cell"], run["engine"], str(run["repetition"])) for run in inputs["plan"]["runs"]]
        change(inputs["plan"], attempts, log)
        log = [key for key in log if key in attempts] + [key for key in attempts if key not in log]
        inputs["sequence"] = {attempts[key]["id"]: number for number, key in enumerate(log)}
        stamps = {}
        for minute, key in enumerate(log):
            stamp = inputs["stamps"].get(attempts[key]["id"])
            if stamp:
                stamps[key] = {**stamp, "started_at": f"2026-01-02T00:{minute:02}:00Z"}
        clocks(stamps)
        inputs["stamps"] = {attempts[key]["id"]: stamp for key, stamp in stamps.items()}
        inputs["attempts"] = list(attempts.values())
        return run_admit.admit(inputs)["set"]

    def reasons(self, *args, **more):
        return self.found(*args, **more)["reasons"]

    def said(self, kind, what):
        return f"{shapes.PLAN[kind]}: {what}"

    def test_a_set_made_as_planned_is_valid(self):
        for profile in ("tuning", "holdout", "gated"):
            with self.subTest(profile):
                self.assertEqual(self.found(profile), {"disposition": "valid", "reasons": [],
                                                       "third_runs_not_taken": []})

    def test_a_planned_run_that_is_not_there_is_missing_and_a_breach_is_there(self):
        def lose(plan, attempts, log):
            del attempts["d", "redb", "0"]

        for profile in ("tuning", "holdout", "gated"):
            with self.subTest(profile):
                found = self.found(profile, lose)
                self.assertEqual((found["disposition"], found["reasons"]),
                                 ("invalid", [self.said("missing", "d:redb:0")]))
        self.assertEqual(self.reasons(change=lambda plan, attempts, log: attempts["d", "redb", "0"].update(
            end_state="limit breach")), [])

    def test_an_excluded_attempt_is_no_run_and_two_stop_the_case(self):
        def exclude(plan, attempts, log):
            attempts["d", "redb", "0"]["decision"] = DECIDED

        self.assertEqual(self.reasons(change=exclude), [self.said("missing", "d:redb:0")])

        def twice(plan, attempts, log):
            exclude(plan, attempts, log)
            line = attempts["d", "redb", "0"]
            attempts["again"] = {**line, "id": "0" * 64 + ":d:redb:1", "decision": DECIDED}

        self.assertIn(self.said("stopped", "d:redb"), self.reasons(change=twice))

    def test_a_run_the_plan_lacks_and_one_made_twice(self):
        def drop(plan, attempts, log):
            del plan["runs"][-1]

        self.assertEqual(self.reasons(change=drop), [self.said("unplanned", "d:redb:0")])

        def again(plan, attempts, log):
            line = attempts["d", "redb", "0"]
            attempts["again"] = {**line, "id": "0" * 64 + ":d:redb:0"}

        self.assertEqual(self.reasons(change=again), [self.said("twice", "d:redb:0")])

    def test_the_machine_is_the_planned_one_and_gated_pairs_are_not_split(self):
        def moved(plan, attempts, log):
            attempts["d", "redb", "0"]["machine"] = "m2"

        split = [self.said("machine", "d:redb:0"), self.said("split", "d:0")]
        self.assertEqual(self.reasons(change=moved), sorted(split))
        self.assertEqual(self.reasons("holdout", moved), split[:1])

        def session(plan, attempts, log):
            attempts["d", "redb", "0"]["session"] = "s2"

        self.assertEqual(self.reasons(change=session), [self.said("split", "d:0")])
        self.assertEqual(self.reasons("holdout", session), [])

    def swapped(self, first, second):
        def change(plan, attempts, log):
            a, b = log.index((*first, "0")), log.index((*second, "0"))
            log[a], log[b] = log[b], log[a]

        return change

    def test_only_the_clocks_let_another_machine_s_exclusion_excuse_a_run_s_place(self):
        # m1 was to run c, then d, and ran d, then c. m2 holds an excluded attempt of c's pair.
        def change(plan, attempts, log, first):
            log[:] = log[2:] + log[:2]
            plan["machines"]["m2"] = {"first_arm": "rocksdb"}
            key = ("c", "rocksdb", "0")
            attempts["gone"] = {**attempts[key], "id": "0" * 64 + ":" + ":".join(key), "decision": DECIDED,
                                "machine": "m2"}
            log.insert(0 if first else len(log), "gone")

        def at(time):
            key = ("c", "rocksdb", "0")
            return lambda stamps: stamps.update(gone={**stamps[key], "started_at": time})

        for first in (True, False):
            with self.subTest(listed_first=first):
                changed = functools.partial(change, first=first)
                for clocks in (at("2026-01-02T23:00:00Z"), lambda stamps: None):
                    self.assertEqual(self.reasons(change=changed, clocks=clocks), [self.said("order", "m1")])
                self.assertEqual(self.reasons(change=changed, clocks=at("2026-01-01T00:00:00Z")), [])

    def test_the_verdict_is_the_same_whichever_machine_s_log_is_listed_first(self):
        # m1's arms of c ran in reversed order. m0, which the plan gives no run of c, holds another counted attempt.
        def change(plan, attempts, log, first, again=False):
            plan["machines"]["m0"] = {"first_arm": "rocksdb"}
            if again:
                # Both arms of c were lost and made again, and the second time the other way round.
                for place, engine in enumerate(("rocksdb", "redb")):
                    attempts[engine] = {**attempts["c", engine, "0"], "id": "0" * 64 + f":c:{engine}:0",
                                        "decision": DECIDED}
                    log.insert(place, engine)
            self.swapped(("c", "rocksdb"), ("c", "redb"))(plan, attempts, log)
            key = ("c", "rocksdb", "0")
            attempts["elsewhere"] = {**attempts[key], "id": "1" * 64 + ":" + ":".join(key), "machine": "m0"}
            log.insert(0 if first else len(log), "elsewhere")

        for again in (False, True):
            with self.subTest(again=again):
                found = [self.reasons(change=functools.partial(change, first=first, again=again))
                         for first in (True, False)]
                self.assertEqual(found[0], found[1])
                self.assertIn(self.said("arm order", "c:0"), found[0])
                self.assertEqual(self.said("order", "m1") in found[0], not again)

    def test_runs_start_in_the_plan_s_order_as_the_attempt_log_has_it(self):
        arms = self.swapped(("c", "rocksdb"), ("c", "redb"))
        expected = sorted([self.said("arm order", "c:0"), self.said("order", "m1")])
        self.assertEqual(self.reasons(change=arms), expected)

        def cells(plan, attempts, log):
            log[:] = log[2:] + log[:2]

        self.assertEqual(self.reasons(change=cells), [self.said("order", "m1")])

        def one_time(stamps):
            for stamp in stamps.values():
                stamp["started_at"] = "2026-01-02T00:00:00Z"

        # Equal times do not hide the order, and no stamp at all does not.
        self.assertEqual(self.reasons(change=arms, clocks=one_time), expected)
        self.assertEqual(self.reasons(change=arms, clocks=lambda stamps: stamps.clear()), expected)
        self.assertEqual(self.reasons(clocks=one_time), [])

    def test_a_stamp_that_runs_against_the_log_is_stale(self):
        def stale(stamps):
            stamps["d", "redb", "0"]["started_at"] = "2026-01-01T00:00:00Z"

        self.assertEqual(self.reasons(clocks=stale), [self.said("stamps", "m1")])

    def excluded_copy(self, attempts, key, log, at):
        attempts["gone"] = {**attempts[key], "id": "0" * 64 + ":" + ":".join(key), "decision": DECIDED}
        log.insert(at, "gone")

    def test_a_replacement_follows_the_run_it_replaces(self):
        key = ("c", "rocksdb", "0")

        def rotate(log):
            log[:] = log[2:] + log[:2]

        def excused_later(plan, attempts, log):
            rotate(log)
            self.excluded_copy(attempts, key, log, len(log))

        self.assertIn(self.said("order", "m1"), self.reasons(change=excused_later))

        def made_again(plan, attempts, log):
            # The pair of c was lost whole, and made again after d's.
            rotate(log)
            self.excluded_copy(attempts, key, log, 0)

        self.assertEqual(self.reasons(change=made_again), [])

    def test_a_repeated_pair_keeps_its_arm_order(self):
        def again(plan, attempts, log, swap=False):
            for place, engine in enumerate(("rocksdb", "redb")):
                attempts[engine] = {**attempts["c", engine, "0"], "id": "0" * 64 + f":c:{engine}:0",
                                    "decision": DECIDED}
                log.insert(place, engine)
            if swap:
                self.swapped(("c", "rocksdb"), ("c", "redb"))(plan, attempts, log)

        self.assertEqual(self.reasons(change=again), [])
        self.assertEqual(self.reasons(change=lambda *found: again(*found, swap=True)),
                         [self.said("arm order", "c:0")])

    def test_the_first_starts_of_a_pair_keep_the_arm_order_even_when_both_were_made_again(self):
        def change(plan, attempts, log):
            for place, engine in enumerate(("redb", "rocksdb")):
                attempts[engine] = {**attempts["c", engine, "0"], "id": "0" * 64 + f":c:{engine}:0",
                                    "decision": DECIDED}
                log.insert(place, engine)

        self.assertIn(self.said("arm order", "c:0"), self.reasons(change=change))

    def test_one_arm_made_again_may_follow_the_other(self):
        def one(plan, attempts, log):
            key = ("c", "rocksdb", "0")
            log.remove(key)
            log.insert(1, key)
            self.excluded_copy(attempts, key, log, 0)

        self.assertEqual(self.reasons(change=one), [])

    def test_a_third_run_is_listed_when_not_taken_and_needed_by_both_arms_when_one_took_it(self):
        def untaken(plan, attempts, log):
            del attempts["c", "rocksdb", "2"], attempts["c", "redb", "2"]

        def one(plan, attempts, log):
            del attempts["c", "redb", "2"]

        found = self.found(change=untaken, cells=("c",), repetitions=(0, 1, 2))
        self.assertEqual(found, {"disposition": "valid", "reasons": [],
                                 "third_runs_not_taken": ["c:redb:2", "c:rocksdb:2"]})
        self.assertEqual(self.reasons(change=one, cells=("c",), repetitions=(0, 1, 2)),
                         [self.said("missing", "c:redb:2")])

        def last(plan, attempts, log):
            thirds = [key for key in log if key[2] == "2"]
            log[:] = [key for key in log if key[2] != "2"] + thirds

        # A third run taken after another cell's runs is in order.
        self.assertEqual(self.reasons(change=last, repetitions=(0, 1, 2)), [])

    def test_a_third_run_follows_the_runs_that_call_for_it(self):
        expected = [self.said("third", "c:redb"), self.said("third", "c:rocksdb")]

        def early(plan, attempts, log):
            log[:] = sorted(log, key=lambda key: key[2] != "2")

        self.assertEqual(self.reasons(change=early, cells=("c",), repetitions=(0, 1, 2)), expected)

        def elsewhere(plan, attempts, log):
            for run in plan["runs"]:
                if run["repetition"] == 2:
                    run["machine"] = attempts["c", run["engine"], "2"]["machine"] = "m2"
            plan["machines"]["m2"] = {"first_arm": "rocksdb"}

        self.assertEqual(self.reasons("holdout", elsewhere, cells=("c",), repetitions=(0, 1, 2)), [])

        # Across machines only the clocks order them, and no clock shows nothing.
        def unstamped(stamps):
            del stamps["c", "rocksdb", "2"], stamps["c", "redb", "2"]

        self.assertEqual(self.reasons("holdout", elsewhere, cells=("c",), repetitions=(0, 1, 2), clocks=unstamped),
                         expected)

if __name__ == "__main__":
    unittest.main()
