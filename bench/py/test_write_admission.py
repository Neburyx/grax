"""Admission's result, through the report, on planted records."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import run_conditions
import test_write_report as planting
import write_admission as wadm
import write_report as report
from write_records import Refused

key, NAMES, result = planting.key, planting.NAMES, planting.admission
STUB = Path(__file__).parent / "fixtures" / "admission.json"


def read(found):
    return wadm.read(json.dumps(found))


def entry_of(found, made, at):
    return next(e for e in found["attempts"] if e["id"] == made.attempts[at].id)


# Any reason of the writer's.
REASON = wadm.shapes.DEBUG


def single(made, waits, engine):
    """The key of an unwarmed single-commit attempt."""
    return next(
        k for k, a in made.attempts.items()
        if (NAMES[a.cell][0].disk_waits, a.engine) == (waits, engine)
        and NAMES[a.cell][0].kind.startswith("single") and not NAMES[a.cell][1]
    )


def unreadable(made, inputs, sha256, found, **changes):
    """The inputs where one record is there and the report cannot read it."""
    evidence = dataclasses.replace(
        inputs.evidence, runs=tuple(r for r in inputs.evidence.runs if r.sha256 != sha256))
    changes = {"unread": (("x.json", sha256, "a debug build"),), **changes}
    return dataclasses.replace(
        inputs, evidence=evidence, admission=read(found),
        written={k: v for k, v in made.written.items() if k != sha256}, **changes)


def invalidated(made, at):
    """The inputs where admission found one attempt invalid."""
    found = result(made)
    entry_of(found, made, at).update(disposition="invalid", reasons=[REASON])
    return dataclasses.replace(made.inputs(), admission=read(found))


class Admission(unittest.TestCase):
    def setUp(self):
        self.made = planting.Set()

    def refused(self, found, why):
        inputs = dataclasses.replace(self.made.inputs(), admission=read(found))
        assessed = report.assess(inputs)
        self.assertIn(why, str(assessed.refusal))
        self.assertIsNone(assessed.hypothesis)
        self.assertEqual({c.throughput.verdict for c in assessed.cells}, {None})
        self.assertEqual({c.written.verdict for c in assessed.cells}, {None})

    def test_a_valid_entry_states_what_the_writer_cannot_call_valid_without(self):
        for name, value in (
            ("environment", None), ("lock", None), ("lock", "d" * 64), ("step", None),
            ("parity", None), ("parity", "read phases; end rows not compared"),
        ):
            found = result(self.made)
            entry_of(found, self.made, key())[name] = value
            with self.subTest(f"{name} {value}"):
                if name == "parity":
                    self.refused(found, "did not compare the dumps")
                else:
                    with self.assertRaises(Refused):
                        read(found)
            # An invalid entry may state less, or another lock.
            entry_of(found, self.made, key()).update(disposition="invalid", reasons=[REASON])
            read(found)
        found = result(self.made)
        for entry in found["attempts"]:
            entry["lock"] = None
        with self.assertRaises(Refused):
            read(found)

    def test_a_third_run_listed_as_not_taken_has_no_counted_attempt(self):
        def listing(*listed):
            of_set = {"disposition": "valid", "reasons": [], "third_runs_not_taken": list(listed)}
            return result(self.made, set=of_set)

        cell = self.made.attempts[key()].cell
        for listed in ("a:third:run", f"{cell}:redb:1", f"{cell}:other:2", cell):
            with self.subTest(listed):
                self.refused(listing(listed), "lists as a third run not taken")
        self.made.pair(planting.BULK_CELL, False, 2, 4, planting.planted_engine.UNDER)
        for engine in ("redb", "rocksdb"):
            with self.subTest(engine):
                self.refused(listing(f"{cell}:{engine}:2"), "has a counted run")
    def test_an_invalid_run_of_another_comparison_does_not_refuse_the_evidence(self):
        twin = dataclasses.replace(planting.BULK_CELL, disk_waits=False)
        self.made.pair(twin, False, 0, 4, planting.planted_engine.UNDER)
        ats = [k for k, a in self.made.attempts.items() if NAMES[a.cell] == (twin, False)]
        for at in ats:
            self.made.records[at] = dataclasses.replace(
                self.made.records[at], driver_source="0" * 64)
        refused = report.assess(self.made.inputs())
        self.assertIn("different comparisons", refused.refusal)
        found = result(self.made)
        for at in ats:
            entry_of(found, self.made, at).update(disposition="invalid", reasons=[wadm.shapes.DRIVER_HASH])
        assessed = report.assess(dataclasses.replace(self.made.inputs(), admission=read(found)))
        self.assertIsNone(assessed.refusal)
        self.assertEqual(
            planting.cell_of(assessed, planting.BULK_CELL).written.verdict, report.write_rows.PASS)

    def test_identifiers_and_reasons_are_of_the_writer_s_form(self):
        for name in ("environment", "lock", "record_sha256", "plan_sha256"):
            for value in ("", "a" * 63, "a" * 65, "A" * 64, "g" * 64, "a" * 64 + "\n"):
                found = result(self.made)
                # In every entry, so that no other rule is what refuses it.
                # An environment in one machine's only, which shares it with no other.
                entries = [e for e in found["attempts"] if name == "lock" or e["machine"] == "one"]
                for where in [found] if name == "plan_sha256" else entries:
                    where[name] = value
                with self.subTest(f"{name} {value!r}"), self.assertRaises(Refused):
                    read(found)
        found = result(self.made)
        found["attempts"][0].update(disposition="invalid", reasons=["a reason of its own"])
        with self.assertRaises(Refused):
            read(found)

    def test_valid_entries_of_two_machines_are_not_of_one_environment(self):
        found = result(self.made)
        other = planting.environment("two")
        for entry in found["attempts"]:
            if entry["machine"] == "one":
                entry["environment"] = other
        with self.assertRaisesRegex(Refused, "one environment for two machines"):
            read(found)
        # One machine may have two, and an invalid entry is not held to it.
        found = result(self.made)
        first = next(e for e in found["attempts"] if e["machine"] == "one")
        first["environment"] = "e" * 64
        read(found)
        first.update(environment=other, disposition="invalid", reasons=[REASON])
        read(found)
        found = result(self.made)
        for entry in found["attempts"]:
            entry["machine"] = None
        with self.assertRaises(Refused):
            read(found)

    def test_admission_that_excludes_an_attempt_is_refused(self):
        found = result(self.made)
        found["attempts"][0].update(disposition="invalid", reasons=["excluded: a cause"])
        self.refused(found, "disagree on the exclusion")

    def unread(self, at, reasons=(REASON,), step=None, **changes):
        """The report where one attempt's record is there and is not read."""
        made = planting.Set(unwaited=(planting.SINGLE,))
        key_of = single(made, *at)
        attempt = made.attempts[key_of]
        found = result(made)
        entry = entry_of(found, made, key_of)
        if reasons:
            entry.update(disposition="invalid", reasons=list(reasons))
        if step:
            entry["step"] = step
        inputs = unreadable(made, made.inputs(), attempt.record_sha256, found, **changes)
        return report.assess(inputs), attempt

    def test_a_record_that_is_there_and_turned_down_counts_with_no_vote(self):
        for at in ((False, "redb"), (False, "rocksdb"), (True, "redb"), (True, "rocksdb")):
            assessed, attempt = self.unread(at)
            with self.subTest(at):
                self.assertIsNone(assessed.refusal)
                self.assertNotIn(attempt.record_sha256, [run.sha256 for run in assessed.admitted])
                bulk = planting.cell_of(assessed, planting.BULK_CELL)
                self.assertEqual(bulk.written.verdict, report.write_rows.PASS)
                reasons = " ".join(assessed.hypothesis_reasons)
                self.assertNotIn("has no record", reasons)
                # Only a run with the waits is one the hypothesis is judged on.
                if at == (True, "rocksdb"):
                    self.assertEqual(assessed.hypothesis, "not_decided")
                    self.assertIn(f"{attempt.id} ended finished, invalid by admission", reasons)

    def test_a_record_that_is_lost_or_damaged_refuses(self):
        other = (("x.json", "f" * 64, "not JSON"),)
        for why, at, stated in (
            ("no record", (False, "redb"), {"unread": ()}),
            ("no attempt names it", (False, "redb"), {"unread": other}),
            ("no record", (False, "redb"), {"reasons": ()}),
            ("no record", (False, "redb"), {"reasons": (wadm.shapes.UNREADABLE,)}),
            ("files disagree", (True, "rocksdb"), {"step": "failed"}),
            ("files disagree", (True, "rocksdb"), {"step": "missing"}),
            ("files disagree", (False, "redb"), {"step": "completed"}),
        ):
            with self.subTest(f"{why} {stated}"):
                self.assertIn(why, self.unread(at, **stated)[0].refusal or "")

    def checked_step(self, column, engine, step, state=None, reason=REASON):
        """The report where one waited attempt's record is admitted, turned down but still naming
        its run, or unreadable, and its step files are as `step` says, read from a folder."""
        made = planting.Set()
        at_key = key(engine=engine)
        failed = step in ("failed", "vanished", "vanished stated")
        if failed:
            # The other pair's too, so that the judged engine's two failures are a failing cell.
            other = made.records[key(engine=engine, repetition=1)].sha256
            made.steps[other] = planting.wb.Step(failure=planting.wb.DISK_FULL)
        record = json.loads(made.texts[at_key])
        if column != "admitted":
            record["build"]["debug"] = True
        if step == "another run":
            record["repetition"] = 1
            made.records[at_key] = dataclasses.replace(made.records[at_key], repetition=1)
        if state:
            made.attempts[at_key] = dataclasses.replace(made.attempts[at_key], state=state)
        made.texts[at_key] = "{" if column == "unreadable" else json.dumps(record)
        old = made.records[at_key].sha256
        new = hashlib.sha256(made.texts[at_key].encode()).hexdigest()
        made.records[at_key] = dataclasses.replace(made.records[at_key], sha256=new)
        made.attempts[at_key] = dataclasses.replace(made.attempts[at_key], record_sha256=new)
        made.steps[new] = made.steps.pop(old)
        if failed:
            made.steps[new] = planting.wb.Step(failure=planting.wb.DISK_FULL)
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            planting.Command().folder(at, made)
            found = json.loads((at / "admission.json").read_text())
            entry = entry_of(found, made, at_key)
            if column != "admitted":
                entry.update(disposition="invalid", reasons=[reason])
            if reason == wadm.shapes.UNREADABLE:
                entry.update(step=None, parity=None)
            if step == "none":
                entry["step"] = "missing"
            (at / "admission.json").write_text(json.dumps(found))
            saved = at / "compactions" / f"{new}.json"
            if step in ("none", "denied"):
                if step == "none":
                    saved.unlink()
                    (at / "compactions" / f"{new}.json.started").unlink(missing_ok=True)
                said = {"step_started": False}
                if step == "denied":
                    # A runner that says no step started states no hash of one.
                    said["end_dump_step_sha256"] = None
                planting.observe(at, made.attempts[at_key], **said)
            elif step == "twice":
                (at / "compactions" / "second.json").write_text(
                    json.dumps(json.loads(saved.read_text()), indent=1))
            elif step in ("repetition", "figures", "debug"):
                changed = json.loads(saved.read_text())
                if step == "repetition":
                    changed["repetition"] += 1
                elif step == "figures":
                    changed["figures"] = {}
                else:
                    changed["build"]["debug"] = True
                saved.write_text(json.dumps(changed))
                planting.observe(at, made.attempts[at_key])
            elif step in ("vanished", "vanished stated"):
                # The runner started the step and neither of its files is there.
                saved.unlink()
                (at / "compactions" / f"{new}.json.started").unlink()
                planting.observe(
                    at, made.attempts[at_key], step_started=True,
                    end_dump_step_sha256=None if step == "vanished" else "a" * 64)
                if entry["step"] is not None:
                    entry["step"] = run_conditions.step(record, None, None, True)
                    (at / "admission.json").write_text(json.dumps(found))
            elif step in ("marker", "marker started"):
                saved.unlink()
                (at / "compactions" / f"{new}.json.started").write_text(new)
                said = {"step_started": True} if step == "marker started" else {}
                planting.observe(at, made.attempts[at_key], **said)
                if entry["step"] is not None:
                    # What admission states of a lone marker, by its own reading.
                    entry["step"] = run_conditions.step(record, None, None, True)
                    (at / "admission.json").write_text(json.dumps(found))
            code, text, why = planting.Command().run_in(at)
            self.assertEqual(code, 0, why)
            return text, made.attempts[at_key].id

    def test_every_named_record_s_step_has_one_of_four_outcomes(self):
        columns = ("admitted", "turned down", "unreadable")
        for engine in ("redb", "rocksdb"):
            failed = "inconclusive" if engine == "redb" else "fail"
            for column, step, verdict, why in (
                ("admitted", "none", "no verdict", None),
                ("turned down", "none", "inconclusive", None),
                ("unreadable", "none", "inconclusive", None),
                ("admitted", "completed", "pass", None),
                ("turned down", "completed", "inconclusive", None),
                ("unreadable", "completed", None, "cannot be read"),
                ("admitted", "failed", failed, None),
                ("turned down", "failed", failed, None),
                ("unreadable", "failed", None, "cannot be read"),
                *((column, "twice", None, "contradicts itself") for column in columns),
                *((column, "marker", None, "left no record") for column in columns),
                # With the runner's word, a failed step of unknown cause: never a pass.
                *((column, "marker started", "inconclusive", None) for column in columns),
                *((column, "vanished", "inconclusive", None) for column in columns),
                *((column, "vanished stated", None, "not the one there") for column in columns),
                ("admitted", "repetition", None, ""),
                ("turned down", "repetition", None, ""),
                ("admitted", "figures", None, ""),
                ("turned down", "figures", None, ""),
                ("admitted", "denied", None, "the runner says no step started"),
                ("turned down", "denied", None, "the runner says no step started"),
                ("turned down", "another run", None, "not of the attempt"),
                # A record turned down as a debug build has a step that says so too.
                ("admitted", "debug", None, ""),
                ("turned down", "debug", "inconclusive", None),
            ):
                with self.subTest(f"{engine} {column} {step}"):
                    text, identifier = self.checked_step(column, engine, step)
                    if why is not None:
                        self.assertIn(f"refused: the step of the attempt {identifier}: ", text)
                        self.assertIn(why, text)
                        self.assertIn("Bytes per edge: no verdict", text)
                    else:
                        self.assertNotIn("refused:", text)
                        self.assertIn(f"Bytes per edge: {verdict}", text)

    def test_losing_both_files_of_a_step_that_failed_never_gives_a_pass(self):
        for state in (None, "operator stop"):
            for column in ("admitted", "turned down", "unreadable"):
                with self.subTest(f"{column} {state}"):
                    text, _ = self.checked_step(column, "redb", "vanished", state)
                    self.assertNotIn("Bytes per edge: pass", text)
                    self.assertNotIn("refused:", text)

    def test_a_redb_store_failure_of_a_stopped_run_is_never_passed_over(self):
        text, identifier = self.checked_step(
            "unreadable", "redb", "failed", "operator stop", wadm.shapes.UNREADABLE)
        self.assertIn(f"refused: the step of the attempt {identifier}: its run's record", text)
        text, _ = self.checked_step("turned down", "redb", "failed", "operator stop")
        self.assertNotIn("refused:", text)
        self.assertNotIn("Bytes per edge: pass", text)

    def test_a_step_admission_could_not_state_is_still_read(self):
        for reason in (wadm.shapes.UNREADABLE, wadm.shapes.NO_RECORD):
            found = result(self.made)
            entry_of(found, self.made, key()).update(
                disposition="invalid", reasons=[reason], step=None, parity=None)
            inputs = dataclasses.replace(self.made.inputs(), admission=read(found))
            with self.subTest(reason):
                self.assertIsNone(report.assess(inputs).refusal)

    def test_a_turned_down_record_keeps_its_completed_step(self):
        made = self.made
        at = key(engine="rocksdb")
        inputs = made.inputs()
        sha256 = made.records[at].sha256
        found = result(made)
        entry = entry_of(found, made, at)
        entry.update(disposition="invalid", reasons=[REASON], parity=None)
        kept = unreadable(made, inputs, sha256, found)
        self.assertIsNone(report.assess(kept).refusal)
        del made.steps[sha256]
        entry["step"] = "missing"
        lost = unreadable(made, inputs, sha256, found)
        self.assertIn("a step is due and none is there", report.assess(lost).refusal)

    def test_no_result_gives_no_verdict(self):
        inputs = dataclasses.replace(self.made.inputs(), admission=None)
        self.assertEqual(report.assess(inputs).refusal, "there is no admission result")
        self.assertIn("no admission result", report.render(inputs))

    def test_an_invalid_set_of_valid_entries_gives_no_result(self):
        of_set = {"disposition": "invalid", "reasons": ["order not as planned"],
                  "third_runs_not_taken": []}
        self.refused(result(self.made, set=of_set), "set is invalid: order not as planned")

    def test_a_result_that_is_not_of_these_attempts_is_refused(self):
        whole = result(self.made)
        first, rest = whole["attempts"][0], whole["attempts"][1:]
        more = {**first, "id": "another"}
        unnamed = dict.fromkeys(wadm.ENTRY_FIELDS) | {
            "record_sha256": "d" * 64, "reasons": ["no attempt"], "disposition": "invalid"}
        for attempts, why in (
            (rest, "not of these attempts"),
            ([*whole["attempts"], more], "not of these attempts"),
            ([*whole["attempts"], first], "two entries"),
            ([*whole["attempts"], unnamed], "no attempt names"),
            *(([{**first, name: "other"}, *rest], f"another {name}")
              for name in ("cell", "engine", "session", "end_state")),
            ([{**first, "machine": "other", "environment": "f" * 64}, *rest], "another machine"),
            ([{**first, "record_sha256": "d" * 64}, *rest], "another record_sha256"),
        ):
            with self.subTest(why):
                self.refused({**whole, "attempts": attempts}, why)

    def test_a_result_and_the_compaction_files_agree_on_each_step(self):
        sha256 = self.made.records[key()].sha256
        for step in ("failed", "missing", "none", "not this run's", None):
            found = result(self.made)
            entry_of(found, self.made, key()).update(
                step=step, disposition="invalid", reasons=[REASON])
            with self.subTest(step):
                self.refused(found, "compaction files disagree")
        completed = result(self.made)
        del self.made.steps[sha256]
        self.refused(completed, "a step is due and none is there")
        # Even where the runner says that none started.
        inputs = planting.none_ran(self.made.inputs(), self.made.attempts[key()])
        inputs = dataclasses.replace(inputs, admission=read(completed))
        self.assertIn("compaction files disagree", report.assess(inputs).refusal)
        self.made.steps[sha256] = planting.wb.Step(failure="other")
        self.refused(completed, "compaction files disagree")
        # A run without disk waits has none.
        self.made = planting.Set(unwaited=(planting.SINGLE,))
        at = single(self.made, False, "redb")
        for step in ("completed", "failed", "missing", "not this run's", None):
            found = result(self.made)
            entry_of(found, self.made, at).update(
                step=step, disposition="invalid", reasons=[REASON])
            with self.subTest(f"without waits {step}"):
                self.refused(found, "compaction files disagree")

    def test_an_invalid_run_counts_and_gives_no_figure(self):
        for engine in ("redb", "rocksdb"):
            made = planting.Set()
            at = key(engine=engine)
            inputs = invalidated(made, at)
            found = report.assess(inputs)
            with self.subTest(engine):
                self.assertIsNone(found.refusal)
                cell = planting.cell_of(found, planting.BULK_CELL)
                self.assertEqual(cell.throughput.verdict, report.write_runs.INCONCLUSIVE)
                self.assertEqual(cell.written.verdict, report.write_runs.INCONCLUSIVE)
                self.assertNotIn(made.records[at].sha256, [run.sha256 for run in found.admitted])
                self.assertNotEqual(found.hypothesis, "validated")
                text = report.render(inputs)
                self.assertIn("(not admitted: invalid by admission)", text)
                self.assertIn(f"- invalid: {made.attempts[at].id}", text)

    def test_a_flag_that_misses_an_invalid_run_is_not_said_not_to_be_raised(self):
        # A third pair on the first pair's machine: the comparison is of the first pair alone, and
        # no third run is left open to hold it back.
        twin = dataclasses.replace(planting.BULK_CELL, disk_waits=False)
        self.made.pair(twin, False, 0, 4, planting.planted_engine.UNDER)
        self.made.pair(planting.BULK_CELL, False, 2, 4, planting.planted_engine.UNDER)

        def states(inputs):
            return {
                state for flag in report.assess(inputs).flags
                if (flag.cell, flag.warm) == (planting.BULK_CELL, False)
                and flag.machine == planting.MACHINES["one"]
                for state in flag.states.values()
            }

        self.assertEqual(states(self.made.inputs()), {report.write_flags.NOT_RAISED})
        # Both halves of the third pair, as admission marks what the arms differ in.
        found = result(self.made)
        for engine in ("redb", "rocksdb"):
            entry = entry_of(found, self.made, key(engine=engine, repetition=2))
            entry.update(disposition="invalid", reasons=[wadm.shapes.PAIR["cell"]])
        held = states(dataclasses.replace(self.made.inputs(), admission=read(found)))
        self.assertEqual(held, {report.write_flags.NOT_EVALUATED})

    def test_an_invalid_run_holds_back_its_flags_and_the_hypothesis(self):
        # A cell that no third run is called for, so that nothing else holds either back.
        for engine in ("redb", "rocksdb"):
            made = planting.Set()
            at = single(made, True, engine)
            inputs = invalidated(made, at)
            found = report.assess(inputs)
            with self.subTest(engine):
                self.assertIsNone(found.refusal)
                cell, warm = NAMES[made.attempts[at].cell]
                states = {
                    state for flag in found.flags
                    if (flag.cell, flag.warm) == (cell, warm)
                    and flag.machine == planting.MACHINES[made.attempts[at].machine]
                    for state in flag.states.values()
                }
                self.assertEqual(states, {report.write_flags.NOT_EVALUATED})
                reasons = " ".join(found.hypothesis_reasons)
                ended = f"the attempt {made.attempts[at].id} ended finished, invalid by admission"
                (self.assertIn if engine == "rocksdb" else self.assertNotIn)(ended, reasons)
                self.assertEqual(found.hypothesis == "validated", engine == "redb")

    def test_a_store_that_failed_its_step_fails_whatever_admission_says(self):
        for repetition in (0, 1):
            at = key(repetition=repetition)
            self.made.steps[self.made.records[at].sha256] = planting.wb.Step(
                failure=planting.wb.DISK_FULL)
        found = report.assess(invalidated(self.made, key()))
        self.assertIsNone(found.refusal)
        self.assertEqual(planting.cell_of(found, planting.BULK_CELL).written.verdict, report.write_rows.FAIL)

    def test_the_stub_set_of_admission_lists_every_reason_and_gives_no_verdict(self):
        stub = json.loads(STUB.read_text())
        inputs = dataclasses.replace(self.made.inputs(), admission=wadm.read(STUB.read_text()))
        self.assertIn("set is invalid", report.assess(inputs).refusal)
        text = report.render(inputs)
        listed = planting.section(text, "Admission")
        reasons = [*stub["set"]["reasons"]]
        for entry in stub["attempts"]:
            reasons += entry["reasons"]
        self.assertTrue(reasons)
        for reason in reasons:
            self.assertIn(" ".join(reason.split()), listed)
        self.assertIn("Bulk write throughput: no verdict", text)

    def test_what_admission_states_of_the_set_is_listed(self):
        listed_run = f"{self.made.attempts[key()].cell}:redb:2"
        of_set = {"disposition": "valid", "reasons": [], "third_runs_not_taken": [listed_run]}
        inputs = dataclasses.replace(
            self.made.inputs(), admission=read(result(self.made, set=of_set)))
        listed = planting.section(report.render(inputs), "Admission")
        self.assertIn(f"not checked: {'c' * 64}", listed)
        self.assertIn(f"third run not taken: {listed_run}", listed)
        for machine in ("one", "two"):
            count = sum(a.machine == machine for a in self.made.attempts.values())
            self.assertIn(f"environment {planting.environment(machine)}: {count} entries", listed)
        self.assertIn(f"lock {'b' * 64}: {len(self.made.attempts)} entries", listed)

    def test_a_result_of_another_shape_is_refused(self):
        whole = result(self.made)
        first, rest = whole["attempts"][0], whole["attempts"][1:]
        for changes in (
            {"version": 2}, {"version": True}, {"profile": "tuning"}, {"plan_sha256": None},
            {"extra": 1}, {"set": {**whole["set"], "disposition": "invalid"}},
            {"set": {**whole["set"], "reasons": ["a reason"]}},
            *({"attempts": [{**first, **entry}, *rest]} for entry in (
                {"disposition": "valid", "reasons": ["a reason"]}, {"disposition": "other"},
                {"record_sha256": None}, {"step": "done"}, {"extra": 1}, {"cell": 1})),
        ):
            with self.subTest(str(changes)[:80]), self.assertRaises(Refused):
                read({**whole, **changes})
        for text in ("{", "[]", json.dumps(whole)[:-1] + ', "version": 1}'):
            with self.subTest(text[:40]), self.assertRaises(Refused):
                wadm.read(text)

    def test_a_folder_without_a_result_gives_no_report(self):
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            planting.Command().folder(at, self.made)
            (at / "admission.json").unlink()
            code, text, why = planting.Command().run_in(at)
            self.assertEqual((code, text), (1, ""))
            self.assertIn("cannot be read: FileNotFoundError", why)


if __name__ == "__main__":
    unittest.main()
