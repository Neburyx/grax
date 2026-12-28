#!/usr/bin/env python3
"""The attempts, the physical bytes, the cross-check and the run count, on planted records."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import unittest
from fractions import Fraction

import test_write_rows as planting
import write_attempts as wa
import write_bytes as wb
import write_records as wr
import write_rows as rows
import write_runs as runs

CELL = planting.BULK_CELL
PASS, FAIL, UNSURE = rows.PASS, rows.FAIL, runs.INCONCLUSIVE
SECOND = planting.SECOND
# RocksDB's factor over redb where nothing calls for a third run.
CLEAR = Fraction(4)
REDB_BYTES = 1_000_000
NAMES = {
    f"cell-{index}-{int(warm)}": (cell, warm)
    for index, cell in enumerate(planting.bulk_cells())
    for warm in (False, True)
}
# Each machine's name in the plan and the identity its records state.
MACHINES = {"one": "1" * 64, "two": "2" * 64}


def attempt_id(seed, name, engine, repetition):
    go_ahead = hashlib.sha256(str(seed).encode()).hexdigest()
    return f"{go_ahead}:{name}:{engine}:{repetition}"


NAME = next(name for name, stated in NAMES.items() if stated == (CELL, False))


class Planted:
    """The attempts, records and steps of one cell and warm state."""

    def __init__(self, name=NAME):
        self.name = name
        self.records, self.attempts, self.steps, self.started = [], [], {}, {}

    def run(
        self,
        repetition,
        clocks=(CLEAR, CLEAR),
        written="0.25",
        device=None,
        machine=None,
        step=True,
        states=None,
        session="s",
    ):
        """A pair of one repetition. `clocks` and `written` are RocksDB's factors over redb;
        `states` are the ends of the engines that did not finish."""
        cell, warm = NAMES[self.name]
        machine = machine or ("one", "two", "one")[repetition]
        states = states or {}
        for engine in wr.ENGINES:
            state = states.get(engine, wa.FINISHED)
            identifier = attempt_id(len(self.attempts), self.name, engine, repetition)
            sha256 = None
            if state in (wa.FINISHED, "evidence incomplete", "slow step"):
                sha256 = self._record(
                    engine, cell, warm, repetition, machine, clocks, written, device, step, session
                )
                if step:
                    self.started[identifier] = True
            else:
                self.started[identifier] = False
            self.attempts.append(
                wa.Attempt(
                    identifier, self.name, engine, machine, session, repetition, state, sha256
                )
            )
        return self

    def _record(
        self, engine, cell, warm, repetition, machine, clocks, written, device, step, session
    ):
        # A clock is the factor's numerator for redb and its denominator for RocksDB, so the factor
        # is exact.
        parts = [Fraction(factor) for factor in clocks]
        nanos = tuple(part.numerator * SECOND for part in parts)
        total = REDB_BYTES
        device_total = REDB_BYTES
        if engine == "rocksdb":
            nanos = tuple(part.denominator * SECOND for part in parts)
            total = int(REDB_BYTES * Fraction(written))
            device_total = int(REDB_BYTES * Fraction(device or written))
        record = planting.planted(
            engine,
            cell,
            warm,
            clocks=nanos,
            machine=MACHINES[machine],
            boot=f"boot-{repetition}-{len(self.attempts) // 2}",
        )
        record["host"]["session"] = record["base_check"]["session"] = session
        record["cell"]["name"] = self.name
        record["repetition"] = repetition
        # Half the bytes are the run's and half the step's.
        half = total // 2
        record["figures"]["process_written_bytes"] = planting.measured(half)
        record["figures"]["device_written_bytes"] = planting.measured(device_total // 2)
        text = json.dumps(record)
        run = wr.read_run(text, planting.FROZEN)
        self.records.append(run)
        if step:
            self.steps[run.sha256] = wb.Step(total - half, device_total - device_total // 2)
        return run.sha256

    def evidence(self, **changes):
        stated = {
            "runs": tuple(self.records),
            "attempts": tuple(self.attempts),
            "names": NAMES,
            "third_machine": "one",
            "machines": MACHINES,
            "steps": self.steps,
            "started": self.started,
        }
        return runs.Evidence(**{**stated, **changes})

    def judged(self, **changes):
        cells = runs.judge(self.evidence(**changes))
        return next(c for c in cells if (c.cell, c.warm) == NAMES[self.name])


def two(**second):
    return Planted().run(0).run(1, **second)


def clocks(both):
    return {"clocks": (both, both)}


class Attempts(unittest.TestCase):
    HEAD = json.dumps({"identity": "0" * 32, "machine": "one"})

    def line(self, state, **changes):
        line = {
            "id": attempt_id(0, NAME, "redb", 1),
            "cell": NAME,
            "engine": "redb",
            "machine": "one",
            "session": "s",
            "end_state": state,
            "decision": None,
            "record_sha256": "a" * 64 if state in wa.WITH_FIGURES else None,
        }
        return json.dumps({**line, **changes})

    def read(self, *lines, head=HEAD):
        return wa.read_attempts(["".join(f"{line}\n" for line in (head, *lines))])

    def test_the_first_line_is_no_attempt_and_an_end_replaces_its_start(self):
        self.assertEqual(self.read(), ())
        (begun,) = self.read(self.line(None))
        self.assertEqual((begun.state, begun.repetition), (wa.OPEN, 1))
        (ended,) = self.read(self.line(None), self.line(wa.FINISHED))
        self.assertEqual((ended.state, ended.record_sha256), (wa.FINISHED, "a" * 64))

    def test_a_damaged_file_is_refused(self):
        other = attempt_id(0, "other", "redb", 1)
        broken = {
            "starts twice": (self.line(None), self.line(None)),
            "no open start": (self.line(wa.FINISHED),),
            "unlike its start": (self.line(None), self.line("crashed", session="t")),
            "unknown end": (self.line(None), self.line("fine")),
            "empty field": (self.line(None, session=""),),
            "exactly its fields": (self.line(None, extra=1),),
            "another machine": (self.line(None, machine="two"),),
            "a decision": (self.line(None, decision={"cause": "x"}),),
            "id is not of": (self.line(None, id=other),),
            "of this cell, engine and repetition": (
                self.line(None, id=attempt_id(0, NAME, "redb", 3)),
            ),
            "not of this cell": (self.line(None, id=f"x:{NAME}:redb:1"),),
            "no cell and engine": (self.line(None, engine="other"),),
            "stated twice": (self.line(None)[:-1] + ', "engine": "redb"}',),
            "and the record disagree": (
                self.line(None),
                self.line(wa.INCOMPLETE, record_sha256=None),
            ),
            "end and the record": (self.line(None, record_sha256="a" * 64),),
            "no record hash": (self.line(None), self.line(wa.FINISHED, record_sha256="a")),
            "not a line": ("{",),
        }
        for why, lines in broken.items():
            with self.subTest(why), self.assertRaisesRegex(wr.Refused, why):
                self.read(*lines)
        for text in ("", self.HEAD):
            with self.assertRaisesRegex(wr.Refused, "cut short"):
                wa.read_attempts([text])

    def test_the_first_line_must_name_the_file(self):
        for head in (
            self.line(None),
            json.dumps({"machine": "one"}),
            json.dumps({"identity": "0", "machine": "one"}),
            json.dumps({"identity": "0" * 32, "machine": ""}),
        ):
            with self.subTest(head), self.assertRaisesRegex(wr.Refused, "name the file"):
                self.read(head=head)
        with self.assertRaisesRegex(wr.Refused, "two attempts files"):
            wa.read_attempts([self.HEAD + "\n"] * 2)


class Written(unittest.TestCase):
    def bytes_of(self, **pair):
        return two(**pair).run(2, **pair).judged()

    def test_half_passes_and_a_byte_more_fails(self):
        def judged(written):
            planted = Planted().run(0, written=written).run(1, written=written)
            return planted.run(2, written=written).judged()

        self.assertEqual(judged("0.5").written.verdict, PASS)
        self.assertEqual(judged("0.500002").written.verdict, FAIL)
        self.assertEqual(judged("0.25").bytes[0].factor, Fraction(1, 4))

    def test_the_step_is_judged_and_the_figure_without_it_is_shown(self):
        planted = two()
        rocksdb = next(r for r in planted.records if r.engine == "rocksdb" and r.repetition == 0)
        planted.steps[rocksdb.sha256] = wb.Step(875_000, 875_000)
        written = planted.judged().bytes[0]
        self.assertEqual((written.factor, written.without_step), (1, Fraction(1, 4)))

    def test_the_counters_may_differ_by_a_tenth_and_no_more(self):
        def judged(device, written="0.25"):
            return two(written=written, device=device).judged().written.verdict

        self.assertEqual(judged("0.275"), PASS)
        self.assertEqual(judged("0.2751"), UNSURE)
        self.assertEqual(judged("0.2272"), UNSURE)
        # Within a tenth of each other, on two sides of the mark.
        planted = Planted()
        for repetition in range(3):
            planted.run(repetition, written="0.49", device="0.51")
        self.assertEqual(planted.judged().written.verdict, UNSURE)

    def test_a_step_that_is_not_given_judges_nothing(self):
        planted = two(step=False)
        with self.assertRaisesRegex(wr.Refused, "a step is due and none is there"):
            planted.judged()
        without = (a.id for a in planted.attempts if a.record_sha256 not in planted.steps)
        judged = planted.judged(started=dict.fromkeys(without, False))
        self.assertEqual((judged.throughput.verdict, judged.written.verdict), (None, None))
        self.assertIn("step is not given", judged.written.reasons[0])

    def failed_step(self, failure, engine, third=None):
        planted = two()
        run = next(r for r in planted.records if r.engine == engine and r.repetition == 1)
        planted.steps[run.sha256] = wb.Step(failure=failure)
        if third is not None:
            planted.run(2, written=third)
        return planted.judged()

    def test_a_failed_step_is_never_a_pass_alone(self):
        for failure in wb.FAILURES:
            for engine in wr.ENGINES:
                judged = self.failed_step(failure, engine)
                self.assertEqual((judged.written.verdict, judged.third_needed), (UNSURE, True))
        # Not the store's own doing, so no failing run either.
        judged = self.failed_step(wb.OTHER_FAILURE, "rocksdb", third="0.75")
        self.assertEqual(judged.written.verdict, UNSURE)
        judged = self.failed_step(wb.OTHER_FAILURE, "redb", third="0.25")
        self.assertEqual((judged.written.verdict, judged.throughput.verdict), (PASS, PASS))

    def test_a_step_the_judged_store_broke_is_a_failing_run(self):
        for failure in wb.STORE_FAILURES:
            judged = self.failed_step(failure, "rocksdb", third="0.75")
            self.assertEqual(judged.written.verdict, FAIL)
            judged = self.failed_step(failure, "rocksdb", third="0.25")
            self.assertEqual(judged.written.verdict, PASS)
            # redb's store broke: the cell cannot pass, and two failing runs would stand.
            judged = self.failed_step(failure, "redb", third="0.25")
            self.assertEqual(
                (judged.written.verdict, judged.throughput.verdict), (UNSURE, UNSURE)
            )

    def test_a_zero_in_any_byte_counter_gives_no_verdict(self):
        for name in ("process_written_bytes", "device_written_bytes"):
            for engine in wr.ENGINES:
                planted = two()
                index = next(i for i, r in enumerate(planted.records) if r.engine == engine)
                run = planted.records[index]
                zeroed = {**run.figures, name: planting.measured(0)}
                planted.records[index] = dataclasses.replace(run, figures=zeroed)
                self.assertIsNone(planted.judged().written.verdict, (name, engine, "run"))
                planted = two()
                sha256 = planted.records[index].sha256
                changed = dataclasses.replace(planted.steps[sha256], **{name: 0})
                planted.steps[sha256] = changed
                self.assertIsNone(planted.judged().written.verdict, (name, engine, "step"))

    def test_an_unknown_end_of_a_step_is_refused(self):
        planted = two()
        planted.steps[planted.records[-1].sha256] = wb.Step(failure="memory")
        with self.assertRaisesRegex(wr.Refused, "unknown end of a step"):
            planted.judged()

    def test_bytes_that_cannot_be_compared(self):
        planted = two()
        planted.steps[planted.records[-1].sha256] = wb.Step(1, None)
        self.assertIsNone(planted.judged().written.verdict)


class RunCount(unittest.TestCase):
    def assert_third(self, expected, **second):
        judged = two(**second).judged()
        self.assertEqual(judged.third_needed, expected, second)

    def test_two_runs_that_agree_settle_it(self):
        judged = two().judged()
        self.assertEqual(
            (judged.throughput.verdict, judged.written.verdict, judged.third_needed),
            (PASS, PASS, False),
        )
        self.assertEqual((sorted(judged.pairs), len(judged.attempts)), ([0, 1], 4))
        failing = Planted().run(0, **clocks(2)).run(1, **clocks(2)).judged()
        self.assertEqual((failing.throughput.verdict, failing.third_needed), (FAIL, False))

    def test_the_two_differ_by_more_than_a_tenth_of_the_smaller(self):
        self.assert_third(False, **clocks(Fraction("4.4")))
        self.assert_third(True, **clocks(Fraction("4.401")))

    def test_within_a_tenth_of_the_mark(self):
        def third(value, **figure):
            planted = Planted().run(0, **{**figure}).run(1, **figure)
            self.assertEqual(planted.judged().third_needed, value, figure)

        third(True, **clocks(Fraction("3.3")))
        third(False, **clocks(Fraction("3.301")))
        third(True, **clocks(Fraction("2.7")))
        third(False, **clocks(Fraction("2.69")))
        third(True, written="0.45")
        third(False, written="0.449")
        third(True, written="0.55")
        third(False, written="0.551")

    def test_one_figure_alone_calls_for_it(self):
        self.assert_third(True, clocks=(CLEAR, 2))
        self.assert_third(True, clocks=(2, CLEAR))
        self.assert_third(True, written="0.3")

    def test_two_of_three_on_each_figure(self):
        cases = ((CLEAR, PASS), (2, FAIL))
        for value, verdict in cases:
            judged = two(**clocks(2)).run(2, **clocks(value)).judged()
            self.assertEqual(judged.throughput.verdict, verdict)
        judged = two(written="0.75").run(2, written="0.75").judged()
        self.assertEqual((judged.written.verdict, judged.throughput.verdict), (FAIL, PASS))

    def test_the_third_pair_counts_for_every_figure(self):
        # The bytes call for it; its clocks then fail a clock the first two passed only once.
        judged = two(written="0.75", clocks=(2, CLEAR)).run(2, clocks=(2, CLEAR)).judged()
        self.assertEqual((judged.throughput.verdict, judged.written.verdict), (FAIL, PASS))

    def test_without_the_third_it_is_inconclusive(self):
        judged = two(**clocks(2)).judged()
        self.assertEqual((judged.throughput.verdict, judged.written.verdict), (UNSURE, UNSURE))
        half = two(**clocks(2)).run(2)
        half.attempts.pop()
        half.records.pop()
        del half.steps[list(half.steps)[-1]]
        self.assertEqual(half.judged().throughput.verdict, UNSURE)
        stopped = two(**clocks(Fraction("3.1"))).run(2, states={"redb": "operator stop"})
        self.assertEqual(stopped.judged().throughput.verdict, UNSURE)

    def test_a_third_that_may_not_be_there(self):
        for planted, why in (
            (two().run(2), "nothing called for"),
            (two(**clocks(2)).run(2, machine="two"), "not on the machine named"),
            (two(machine="one"), "on one machine"),
        ):
            judged = planted.judged()
            self.assertIsNone(judged.throughput.verdict)
            self.assertIn(why, judged.throughput.reasons[0])

    def test_a_fourth_counted_run_is_refused(self):
        planted = two(**clocks(2)).run(2).run(2)
        with self.assertRaisesRegex(wr.Refused, "two counted attempts"):
            planted.judged()

    def test_an_operator_stop_has_no_vote_and_never_passes(self):
        stopped = {"states": {"rocksdb": "operator stop"}}
        judged = Planted().run(0).run(1, **stopped).judged()
        self.assertEqual((judged.throughput.verdict, judged.third_needed), (UNSURE, True))
        judged = Planted().run(0).run(1, **stopped).run(2).judged()
        self.assertEqual((judged.throughput.verdict, judged.written.verdict), (UNSURE, UNSURE))
        judged = Planted().run(0).run(1, **stopped).run(2, **clocks(2)).judged()
        self.assertEqual(judged.throughput.verdict, UNSURE)

    def test_a_step_the_judged_store_broke_counts_whatever_happened_to_its_pair(self):
        def broken(third=True, **pair):
            """Two pairs whose RocksDB step ran out of disk, the first one as `pair` says, and a
            third that passes."""
            planted = Planted().run(0, **pair).run(1)
            if third:
                planted.run(2)
            for run in planted.records:
                if run.engine == "rocksdb" and run.repetition < 2:
                    planted.steps[run.sha256] = wb.Step(failure=wb.DISK_FULL)
            return planted

        def first(planted, engine):
            return next(a for a in planted.attempts if a.engine == engine and a.repetition == 0)

        def written(planted, **changes):
            return planted.judged(**changes).written.verdict

        # Both first pairs whole: two failing runs, and no third is called for.
        self.assertEqual(written(broken(third=False)), FAIL)
        # The other arm did not finish, or neither did.
        for state in ("operator stop", wa.DISK_FILLED, wa.INCOMPLETE):
            self.assertEqual(written(broken(states={"redb": state})), FAIL, state)
        planted = broken()
        stopped = first(planted, "rocksdb")
        planted.attempts[planted.attempts.index(stopped)] = dataclasses.replace(
            stopped, state="operator stop")
        self.assertEqual(written(planted), FAIL)
        # The other arm was never attempted, or ran on another machine.
        planted = broken()
        del planted.steps[first(planted, "redb").record_sha256]
        planted.attempts.remove(first(planted, "redb"))
        planted.records = [
            run for run in planted.records if (run.engine, run.repetition) != ("redb", 0)]
        self.assertEqual(written(planted), FAIL)
        planted = broken()
        redb = first(planted, "redb")
        at = next(i for i, run in enumerate(planted.records) if run.sha256 == redb.record_sha256)
        planted.records[at] = dataclasses.replace(planted.records[at], machine=MACHINES["two"])
        planted.attempts[planted.attempts.index(redb)] = dataclasses.replace(redb, machine="two")
        self.assertEqual(written(planted), FAIL)
        # An arm is invalid by admission, or the other step is not given.
        planted = broken()
        self.assertEqual(
            written(planted, invalid=frozenset({first(planted, "redb").id})), FAIL)
        planted = broken()
        redb = first(planted, "redb")
        del planted.steps[redb.record_sha256]
        self.assertEqual(written(planted, started={redb.id: False}), FAIL)

    def test_a_store_failure_is_settled_whatever_end_is_unsettled(self):
        def judged(state, failures=2, rep0=None, third=True, **pair):
            planted = Planted().run(0, states={"redb": state}).run(1, **pair)
            if third:
                planted.run(2)
            broken = [run for run in planted.records if run.engine == "rocksdb"][:failures]
            for run in broken:
                planted.steps[run.sha256] = wb.Step(failure=wb.DISK_FULL, tied=False)
            return planted.judged()

        for state in (*wa.EXCUSABLE, wa.OPEN):
            found = judged(state)
            with self.subTest(state):
                self.assertEqual((found.throughput.verdict, found.written.verdict), (None, FAIL))
                self.assertIsNone(judged(state, failures=1).written.verdict)
        # The pair still waited on is the one whose own step broke, or one failing run is measured.
        for state in ("timed out", "killed"):
            planted = Planted().run(0, states={"rocksdb": state}).run(1)
            step = wb.Step(failure=wb.DISK_FULL, tied=False)
            stopped = planted.attempts[1]
            planted.attempts[1] = dataclasses.replace(stopped, record_sha256="a" * 64)
            planted.steps["a" * 64] = step
            del planted.started[stopped.id]
            planted.steps[planted.records[-1].sha256] = step
            self.assertEqual(planted.judged().written.verdict, FAIL, state)
        self.assertEqual(judged("crashed", failures=1, written="0.75").written.verdict, FAIL)
        # A third pair that cannot be read does not unsettle the two that fail.
        planted = Planted().run(0, states={"redb": "crashed"}).run(1).run(2)
        for run in planted.records:
            if run.engine == "rocksdb" and run.repetition < 2:
                planted.steps[run.sha256] = wb.Step(failure=wb.DISK_FULL)
        planted.attempts[-1] = dataclasses.replace(planted.attempts[-1], machine="two")
        planted.records[-1] = dataclasses.replace(planted.records[-1], machine=MACHINES["two"])
        self.assertEqual(planted.judged().written.verdict, FAIL)
        # A third pair off the machine named for it gives no failing run, nor do two first pairs
        # on one machine, whatever is still waited for.
        def waiting(written, machine=None, third=True):
            planted = Planted().run(0).run(1, machine=machine, written=written[1])
            if third:
                planted.run(2)
            for run in planted.records:
                if run.engine == "rocksdb" and run.repetition in written[0]:
                    planted.steps[run.sha256] = wb.Step(failure=wb.DISK_FULL)
            # The other engine's arm of the last pair is still waited on.
            at = max(i for i, a in enumerate(planted.attempts) if a.engine == "redb")
            last = planted.attempts[at]
            planted.attempts[at] = dataclasses.replace(last, state="timed out", record_sha256=None)
            planted.records = [r for r in planted.records if r.sha256 != last.record_sha256]
            planted.steps.pop(last.record_sha256, None)
            planted.started[last.id] = False
            return planted

        self.assertEqual(waiting(((0, 2), "0.25")).judged().written.verdict, FAIL)
        self.assertIsNone(waiting(((0, 2), "0.25")).judged(third_machine="two").written.verdict)
        self.assertIsNone(
            waiting(((0, 1), "0.25"), machine="one", third=False).judged().written.verdict)
        # Nor does a third pair before the second is there to call for it.
        planted = Planted().run(0, states={"redb": "timed out"}).run(2)
        for run in planted.records:
            if run.engine == "rocksdb":
                planted.steps[run.sha256] = wb.Step(failure=wb.DISK_FULL)
        self.assertIsNone(planted.judged().written.verdict)
        # Counters that disagree leave a measured failure unsettled.
        self.assertIsNone(
            judged("crashed", failures=1, written="0.75", device="0.25").written.verdict)
        # A store failure of the other engine beside it does not turn "nothing said" into a verdict.
        planted = Planted().run(0, states={"redb": "crashed"}).run(1).run(2)
        for run in planted.records:
            if run.engine == "rocksdb" and run.repetition:
                planted.steps[run.sha256] = wb.Step(failure=wb.DISK_FULL)
        planted.attempts[-1] = dataclasses.replace(planted.attempts[-1], state="operator stop")
        redb = next(a for a in planted.attempts if a.engine == "redb" and a.repetition == 1)
        planted.steps[redb.record_sha256] = wb.Step(failure=wb.DISK_FULL)
        found = planted.judged()
        self.assertEqual((found.throughput.verdict, found.written.verdict), (None, FAIL))

    def test_a_completed_step_that_nothing_ties_to_its_run_gives_no_figure(self):
        planted = two(states={"redb": wa.INCOMPLETE})
        rocksdb = next(
            run for run in planted.records if (run.engine, run.repetition) == ("rocksdb", 1))
        planted.steps[rocksdb.sha256] = dataclasses.replace(
            planted.steps[rocksdb.sha256], tied=False)
        self.assertEqual(sorted(planted.judged().bytes), [0])
        self.assertIn("ties", wb.unavailable(planted.steps[rocksdb.sha256]))

    def test_an_unsettled_end_gives_no_verdict(self):
        for state in wa.EXCUSABLE:
            for planted in (
                Planted().run(0).run(1, states={"redb": state}),
                Planted().run(0).run(1, states={"redb": state}).run(2),
            ):
                judged = planted.judged()
                with self.subTest(state):
                    self.assertEqual(
                        (judged.throughput.verdict, judged.written.verdict), (None, None)
                    )
                    self.assertIn("gets no pass", judged.written.reasons[0])

    def test_incomplete_evidence_is_listed_and_has_no_vote(self):
        planted = two(states={"redb": wa.INCOMPLETE})
        judged = planted.judged()
        self.assertEqual(judged.throughput.verdict, UNSURE)
        self.assertEqual((sorted(judged.pairs), sorted(judged.bytes)), ([0, 1], [0, 1]))
        self.assertEqual(planted.run(2).judged().throughput.verdict, PASS)
        with self.assertRaisesRegex(wr.Refused, "figures and no record"):
            planted.judged(runs=tuple(planted.records[:2] + planted.records[3:]))

    def test_two_failing_runs_stand_without_a_third_vote(self):
        failing = {**clocks(Fraction("2.8")), "written": "0.52"}
        for planted in (
            Planted().run(0, **failing).run(1, **failing),
            Planted().run(0, **failing).run(1, **failing).run(2, states={"redb": "operator stop"}),
        ):
            judged = planted.judged()
            self.assertEqual(
                (judged.throughput.verdict, judged.written.verdict, judged.third_needed),
                (FAIL, FAIL, True),
            )

    def test_a_full_disk_on_the_judged_arm_is_a_failing_run(self):
        full = {"states": {"rocksdb": wa.DISK_FILLED}}
        judged = Planted().run(0).run(1, **full).run(2).judged()
        self.assertEqual(judged.throughput.verdict, PASS)
        judged = Planted().run(0).run(1, **full).run(2, **clocks(2)).judged()
        self.assertEqual(judged.throughput.verdict, FAIL)

    def test_a_full_disk_on_redb_leaves_no_pass(self):
        full = {"states": {"redb": wa.DISK_FILLED}}
        judged = Planted().run(0).run(1, **full).run(2).judged()
        self.assertEqual((judged.throughput.verdict, judged.written.verdict), (UNSURE, UNSURE))
        failing = {**clocks(2), "written": "0.75"}
        judged = Planted().run(0, **failing).run(1, **full).run(2, **failing).judged()
        self.assertEqual((judged.throughput.verdict, judged.written.verdict), (FAIL, FAIL))

    def test_a_broken_limit_of_the_judged_engine_fails_the_cell_alone(self):
        for state in wa.BREACHES:
            judged = Planted().run(0, states={"rocksdb": state}).judged()
            self.assertEqual((judged.throughput.verdict, judged.written.verdict), (FAIL, FAIL))
            judged = Planted().run(0, states={"redb": state}).judged()
            self.assertEqual(
                (judged.throughput.verdict, judged.written.verdict), (UNSURE, UNSURE)
            )
            judged = Planted().run(0, states=dict.fromkeys(wr.ENGINES, state)).judged()
            self.assertEqual(judged.throughput.verdict, FAIL)
        judged = two().run(2, states={"redb": "limit breach"}).judged()
        self.assertEqual(judged.throughput.verdict, UNSURE)

    def test_a_step_named_by_an_attempt_that_names_no_record_is_missing(self):
        planted = two(states={"redb": "killed"})
        lost = next(a for a in planted.attempts if a.record_sha256 is None)
        evidence = planted.evidence(started={**planted.started, lost.id: True})
        self.assertEqual(runs.step_of(evidence, lost).failure, wb.OTHER_FAILURE)
        observed = {lost.id: {"end_dump_step_sha256": "d" * 64}}
        evidence = dataclasses.replace(evidence, observed=observed)
        with self.assertRaisesRegex(wr.Refused, "a step is due and none is there"):
            runs.step_of(evidence, lost)

    def test_an_attempt_with_no_end_gives_no_verdict(self):
        judged = two(states={"redb": wa.OPEN}).judged()
        self.assertIsNone(judged.throughput.verdict)

    def test_evidence_that_does_not_hold_up_is_refused(self):
        def refused(why, planted, **changes):
            with self.subTest(why), self.assertRaisesRegex(wr.Refused, why):
                planted.judged(**changes)

        planted = two()
        refused("figures and no record", planted, runs=tuple(planted.records[1:]))
        first, second, *rest = planted.attempts
        again = dataclasses.replace(second, record_sha256=first.record_sha256)
        refused("two attempts name one record", planted, attempts=(first, again, *rest))
        swapped_hashes = (
            dataclasses.replace(first, record_sha256=second.record_sha256),
            dataclasses.replace(second, record_sha256=first.record_sha256),
        )
        refused("unlike its attempt", planted, attempts=(*swapped_hashes, *rest))
        refused("another machine than", planted, machines={"one": "2" * 64, "two": "1" * 64})
        refused("two names for one machine", planted, machines=dict.fromkeys(MACHINES, "1" * 64))
        refused("no stated identity", planted, machines={"one": "1" * 64})
        refused("not one of the machines", planted, third_machine="three")
        refused("no attempt", planted, attempts=tuple(planted.attempts[1:]))
        refused("given twice", planted, runs=tuple(planted.records) * 2)
        refused("record that is not given", planted, steps={"x": wb.Step(1, 1)})
        refused("no stated name", planted, names={})
        other = dataclasses.replace(first, engine="other")
        refused("unknown engine", planted, attempts=(other, second, *rest))
        refused("attempt is given twice", planted, attempts=tuple(planted.attempts) * 2)
        for change in ({"commits": ("x", "y")}, {"driver_source": "e"}):
            later = [dataclasses.replace(r, **change) for r in planted.records[2:]]
            refused("different comparisons", planted, runs=(*planted.records[:2], *later))
        refused("two names", planted, names={**NAMES, "again": NAMES[NAME]})
        swapped = {**NAMES, NAME: (CELL, True)}
        del swapped[next(n for n, s in NAMES.items() if s == (CELL, True))]
        refused("unlike its cell's name", planted, names=swapped)


    def test_the_engines_of_a_pair_run_on_one_machine(self):
        planted = two()
        planted.attempts[-1] = dataclasses.replace(planted.attempts[-1], machine="one")
        planted.records[-1] = dataclasses.replace(planted.records[-1], machine=MACHINES["one"])
        judged = planted.judged()
        self.assertIn("engines ran on different machines", judged.throughput.reasons[0])

    def test_incomplete_evidence_that_cannot_be_paired_has_no_vote(self):
        planted = two(states={"redb": wa.INCOMPLETE})
        planted.records[-1] = dataclasses.replace(planted.records[-1], boot="another")
        self.assertEqual(planted.judged().throughput.verdict, UNSURE)


class Row(unittest.TestCase):
    def test_every_cell_and_warm_state_on_its_own(self):
        def judged(change=lambda name: {}):
            planted = Planted()
            for name in NAMES:
                one = Planted(name).run(0, **change(name)).run(1, **change(name))
                planted.records += one.records
                planted.attempts += one.attempts
                planted.steps.update(one.steps)
            cells = runs.judge(planted.evidence())
            self.assertEqual(len(cells), 24)
            return runs.row(c.throughput for c in cells), runs.row(c.written for c in cells)

        self.assertEqual(judged(), (PASS, PASS))
        self.assertEqual(judged(lambda n: clocks(2) if n == NAME else {}), (FAIL, PASS))
        near = {"written": "0.5"}
        self.assertEqual(judged(lambda n: near if n == NAME else {}), (UNSURE, UNSURE))

    def test_a_missing_verdict_comes_before_a_failure(self):
        judged = (runs.Judged(FAIL), runs.Judged(None), runs.Judged(PASS))
        self.assertIsNone(runs.row(judged))
        self.assertIsNone(runs.row(()))

    def test_a_cell_that_was_not_run_leaves_no_verdict(self):
        cells = runs.judge(two().evidence())
        self.assertIsNone(runs.row(c.throughput for c in cells))


if __name__ == "__main__":
    unittest.main()
