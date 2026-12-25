#!/usr/bin/env python3
"""The report of the write benchmark, on planted records."""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import tempfile
import unittest
from pathlib import Path

import test_write_hypothesis as planted_engine
import test_write_runs as planted_runs
import write_attempts as wa
import write_bytes as wb
import write_cells as wc
import write_lists
import write_records as wr
import write_report as report
from test_write_rows import BULK_CELL, FROZEN, SECOND, measured, planted

MACHINES = planted_runs.MACHINES
KINDS = (wc.BULK, wc.SINGLE_COMMIT)
SINGLE = planted_engine.SINGLE
OTHER = next(c for c in wc.cells() if c.kind == wc.BULK and c != BULK_CELL)
NAMES = {
    f"cell-{index}-{int(warm)}": (cell, warm)
    for index, cell in enumerate(wc.cells())
    for warm in cell.warm_states
}
NAMED = {stated: name for name, stated in NAMES.items()}
HEADINGS = (
    "Evidence",
    "Verdicts",
    "Cells with a pass mark",
    "Red flag warning",
    "Hypothesis",
    "Flush and compaction",
    "Edges per second against base size",
    "Figures of each cell",
    "Attempts",
)


class Set:
    """The planted evidence of every synced bulk and single-commit cell."""

    def __init__(self, factors=None, flushed=planted_engine.UNDER, unwaited=()):
        self.records, self.attempts, self.steps, self.written = {}, {}, {}, {}
        self.texts = {}
        for cell in wc.cells():
            if cell.kind not in KINDS:
                continue
            for warm in cell.warm_states:
                for repetition in range(cell.machines):
                    factor = (factors or {}).get((cell, warm, repetition), 4)
                    self.pair(cell, warm, repetition, factor, flushed)
        for cell in unwaited:
            # As slow without the waits as with them: the gain is the waits' alone.
            self.pair(dataclasses.replace(cell, disk_waits=False), False, 0, 1, flushed)

    def pair(self, cell, warm, repetition, factor, flushed):
        machine = ("one", "two", "one")[repetition]
        name = NAMED[cell, warm]
        for engine in wr.ENGINES:
            nanos = (100 * factor if engine == "redb" else 100) * SECOND
            made = planted(
                engine, cell, warm, (nanos, nanos), MACHINES[machine], f"boot-{repetition}"
            )
            made["cell"]["name"], made["repetition"] = name, repetition
            total = 1_000_000 if engine == "redb" else 250_000
            for figure in ("process_written_bytes", "device_written_bytes"):
                made["figures"][figure] = measured(total // 2)
            if engine == "rocksdb":
                of_engine = planted_engine.record(cell, warm, "one", repetition, flushed)
                made["engine_records"] = of_engine["engine_records"]
                made["engine_log_sha256"] = wr.hashlib.sha256(
                    f"{name}{repetition}".encode()
                ).hexdigest()
                for figure in (*report.hyp.FILE_BYTES, report.hyp.OTHER_BYTES):
                    made["figures"][figure] = of_engine["figures"][figure]
            text = json.dumps(made)
            run = wr.read_run(text, FROZEN)
            key = (name, engine, repetition)
            self.records[key], self.texts[key] = run, text
            self.attempts[key] = wa.Attempt(
                planted_runs.attempt_id(key, name, engine, repetition),
                name,
                engine,
                machine,
                "s",
                repetition,
                wa.FINISHED,
                run.sha256,
            )
            self.steps[run.sha256] = wb.Step(total // 2, total // 2)
            if engine == "rocksdb" and cell.disk_waits:
                self.written[run.sha256] = planted_engine.WRITTEN

    def end(self, key, state):
        """Ends an attempt otherwise, with no record."""
        self.attempts[key] = dataclasses.replace(
            self.attempts[key], state=state, record_sha256=None
        )
        run = self.records.pop(key)
        self.steps.pop(run.sha256, None)
        self.written.pop(run.sha256, None)

    def lists(self, excluded=()):
        """The hand-kept lists as they should be, with a decision on each excluded key."""
        cases = {}
        for at, attempt in self.attempts.items():
            decision = None
            if at in excluded:
                cause = write_lists.CAUSES.get(attempt.state, ("machine lost",))[0]
                seen = "none"
                if attempt.state in (wa.FINISHED, wa.INCOMPLETE):
                    seen = "4 times redb's rate, on both clocks"
                decision = {"cause": cause, "evidence": "a log", "figures_seen": seen}
            entry = {"id": attempt.id, "end_state": attempt.state, "decision": decision}
            cases.setdefault((attempt.cell, attempt.engine), []).append(entry)
        return {
            f"{cell}.{engine}.json": json.dumps(
                {"cell": cell, "engine": engine, "attempts": entries}
            )
            for (cell, engine), entries in cases.items()
        }

    def inputs(self, excluded=(), **changes):
        evidence = report.write_runs.Evidence(
            tuple(self.records.values()),
            tuple(self.attempts.values()),
            NAMES,
            "one",
            MACHINES,
            self.steps,
        )
        proof = {identity: True for identity in MACHINES.values()}
        inputs = report.Inputs(evidence, proof, self.written, lists=self.lists(excluded))
        return dataclasses.replace(inputs, **changes)


def cell_of(found, cell, warm=False):
    return next(c for c in found.cells if (c.cell, c.warm) == (cell, warm))


def flag_of(found, cell, machine, warm=False):
    return next(
        f
        for f in found.flags
        if (f.cell, f.warm, f.machine) == (cell, warm, MACHINES[machine])
    )


def section(text, title):
    return text.split(f"\n## {title}")[1].split("\n## ")[0]


def key(cell=BULK_CELL, engine="rocksdb", repetition=0, warm=False):
    return NAMED[cell, warm], engine, repetition


class Report(unittest.TestCase):
    def test_one_set_shows_every_outcome_and_section(self):
        factors = {(OTHER, False, 0): 2, (OTHER, False, 1): 2, (BULK_CELL, False, 1): 2}
        inputs = Set(factors, unwaited=(SINGLE,)).inputs()
        found, text = report.assess(inputs), report.render(inputs)
        self.assertIsNone(found.refusal)
        self.assertEqual(cell_of(found, OTHER, True).throughput.verdict, "pass")
        self.assertEqual(cell_of(found, OTHER).throughput.verdict, "fail")
        self.assertEqual(cell_of(found, BULK_CELL).throughput.verdict, "inconclusive")
        for title in HEADINGS:
            self.assertIn(f"\n## {title}", text)
        for expected in (
            "Bulk write throughput: fail",
            "foreground raised",
            "foreground not_evaluated",
            "a third run is due",
            wb.STEP_NOTE,
            "log and everything else, by subtraction 100",
            "bytes written per byte of input: not yet available",
            "growth per edge: ",
            "commit latency: commit_p50_nanos missing",
            "rate over the tenths: not yet available",
        ):
            self.assertIn(expected, text)
        self.assertNotIn("log bytes", text)

    def test_the_hypothesis_outcomes(self):
        for flushed, outcome in (
            (planted_engine.UNDER, "validated"),
            (planted_engine.OVER, "falsified"),
            ((100, 9_000), "not_decided"),
        ):
            text = report.render(Set(flushed=flushed).inputs())
            self.assertIn(f"outcome: {outcome}; runs read: 56", section(text, "Hypothesis"))
            self.assertIn("Bulk write throughput: pass", text)
            self.assertIn("Bytes per edge: pass", text)

    def test_the_same_input_gives_the_same_bytes_in_any_order(self):
        made = Set()
        first = report.render(made.inputs())
        made.records = dict(reversed(made.records.items()))
        made.attempts = dict(reversed(made.attempts.items()))
        self.assertEqual(report.render(made.inputs()), first)

    def nothing_clear(self, inputs):
        found = report.assess(inputs)
        text = report.render(inputs)
        for title in HEADINGS:
            self.assertIn(f"\n## {title}", text)
        self.assertIsNone(found.hypothesis)
        self.assertIn("outcome: not shown", text)
        for title in ("Bulk write throughput", "Bytes per edge"):
            self.assertIn(f"{title}: no verdict", text)
        return found, text

    def test_an_empty_set_has_no_verdict(self):
        made = Set()
        made.records, made.attempts, made.steps, made.written = {}, {}, {}, {}
        found, text = self.nothing_clear(made.inputs())
        self.assertNotIn("not_raised", text)
        self.assertIn("the two first runs are not both attempted", text)
        # Twelve cells, two warm states and two machines.
        self.assertEqual(text.count("first machine:"), 24)
        self.assertEqual(text.count("second machine:"), 24)
        self.assertIn("totals not available", text)

    def test_a_missing_record_or_step_is_never_a_pass(self):
        made = Set()
        del made.records[key()]
        found, text = self.nothing_clear(made.inputs(written={}))
        self.assertIn("refused: an attempt with figures and no record", text)
        self.assertNotIn("not_raised", text)
        made = Set()
        del made.steps[made.records[key()].sha256]
        found = report.assess(made.inputs())
        self.assertIsNone(cell_of(found, BULK_CELL).written.verdict)
        self.assertIsNone(found.hypothesis)
        text = report.render(made.inputs())
        self.assertIn("Bytes per edge: no verdict", text)
        self.assertIn("a compaction step is not given", text)
        self.assertIn("through full compaction: not yet available", text)

    def test_no_outcome_while_a_third_run_is_due_or_an_attempt_has_no_record(self):
        made = Set({(BULK_CELL, False, 1): 2}, unwaited=())
        found = report.assess(made.inputs())
        self.assertIsNone(found.hypothesis)
        self.assertRegex(found.hypothesis_reasons[0], "a third run is due")
        # The third machine is the first one, where a third pair could still raise the warning.
        made.pair(dataclasses.replace(BULK_CELL, disk_waits=False), False, 0, 4, (100, 1_000))
        found = report.assess(made.inputs())
        states = flag_of(found, BULK_CELL, "one").states
        self.assertEqual(set(states.values()), {"not_evaluated"})
        made.pair(BULK_CELL, False, 2, 4, planted_engine.UNDER)
        found = report.assess(made.inputs())
        self.assertEqual(found.hypothesis, "validated")
        self.assertEqual(set(flag_of(found, BULK_CELL, "one").states.values()), {"not_raised"})

        made = Set()
        made.end(key(SINGLE), "operator stop")
        found = report.assess(made.inputs())
        self.assertIsNone(found.hypothesis)
        self.assertRegex("; ".join(found.hypothesis_reasons), "has no record")
        self.assertIn("ended operator stop", report.render(made.inputs()))

    def test_an_unsettled_cell_holds_the_warning_on_the_third_machine(self):
        twin = dataclasses.replace(BULK_CELL, disk_waits=False)
        # The other machine's run, so that only the third machine could still add a pair.
        other = key(repetition=1)

        def crashed(made):
            made.end(other, "crashed")

        def left_open(made):
            made.end(other, wa.OPEN)

        def never_attempted(made):
            for engine in wr.ENGINES:
                made.end(key(engine=engine, repetition=1), wa.OPEN)
                del made.attempts[key(engine=engine, repetition=1)]

        def no_step(made):
            del made.steps[made.records[other].sha256]

        for change in (None, crashed, left_open, never_attempted, no_step):
            made = Set()
            made.pair(twin, False, 0, 4, planted_engine.UNDER)
            if change:
                change(made)
            flag = flag_of(report.assess(made.inputs()), BULK_CELL, "one")
            expected = "not_evaluated" if change else "not_raised"
            self.assertEqual(set(flag.states.values()), {expected}, change)
            if change:
                self.assertIn("is unknown", flag.reasons[-1])

    def stopped(self, made, engines=("rocksdb", "rocksdb"), factor=4):
        """Two excluded attempts beside the counted runs of one cell."""
        excluded = []
        for index, engine in enumerate(engines):
            counted = made.attempts[key(engine=engine)]
            excluded.append(f"excluded-{index}")
            made.attempts[excluded[-1]] = dataclasses.replace(
                counted,
                id=str(index) * 64 + counted.id[64:],
                state="crashed",
                record_sha256=None,
            )
        return made.inputs(excluded)

    def test_a_stopped_case_keeps_a_failure_and_nothing_else_clear(self):
        made = Set({(BULK_CELL, False, 0): 2, (BULK_CELL, False, 1): 2})
        made.pair(dataclasses.replace(BULK_CELL, disk_waits=False), False, 0, 4, (100, 1_000))
        found = report.assess(self.stopped(made))
        self.assertEqual(cell_of(found, BULK_CELL).throughput.verdict, "fail")
        self.assertIsNone(cell_of(found, BULK_CELL).written.verdict)
        flag = flag_of(found, BULK_CELL, "one")
        self.assertEqual(set(flag.states.values()), {"not_evaluated"})
        self.assertIsNone(found.hypothesis)
        self.assertRegex(found.hypothesis_reasons[-1], "the case is stopped")

    def test_one_excluded_run_of_each_engine_stops_nothing(self):
        found = report.assess(self.stopped(Set(), wr.ENGINES))
        self.assertEqual(cell_of(found, BULK_CELL).written.verdict, "pass")
        self.assertEqual(found.hypothesis, "validated")

    def test_each_figure_is_the_one_its_line_names(self):
        made = Set()
        at = key()
        run = made.records[at]
        apply = {
            name: measured(value)
            for value, name in enumerate((*report.LATENCY, *report.BACKLOG), start=101)
        }
        classes = {name: measured(n) for n, name in enumerate(report.CLASSES, start=201)}
        figures = {
            **run.figures,
            **classes,
            "peak_resident_bytes": measured(301),
            "store_grown_bytes": measured(20_000_000),
            "process_written_bytes": measured(15_000_000),
            "foreground_nanos": measured(100 * SECOND),
            "end_to_end_nanos": measured(200 * SECOND),
        }
        apply["commit_max_nanos"] = {"state": "partial", "value": 104, "reason": "one missed"}
        made.records[at] = dataclasses.replace(
            run, figures=figures, phases=[{"kind": "apply", "figures": apply}]
        )
        made.steps[run.sha256] = wb.Step(35_000_000, 1)
        text = report.render(made.inputs())
        block = (
            "- one, run 0, rocksdb\n"
            "  - commit latency: commit_p50_nanos 101, commit_p95_nanos 102, "
            "commit_p99_nanos 103, commit_max_nanos 104 (partial: one missed)\n"
            "  - peak resident bytes: peak_resident_bytes 301\n"
            "  - work: engine_flushed_bytes 201, engine_recovery_flushed_bytes 202, "
            "engine_compacted_bytes 203, log and everything else, by subtraction 204\n"
            "  - allocated growth: store_grown_bytes 20000000\n"
            "  - backlog at the last commit: backlog_running_flushes 105, "
            "backlog_running_compactions 106, backlog_pending_compaction_bytes 107, "
            "backlog_level0_files 108, backlog_write_stopped 109, "
            "backlog_delayed_write_rate 110\n"
            "  - bytes written per edge: 3.0000\n"
            "  - bytes written per byte of input: not yet available\n"
            "  - growth per edge: 4.0000\n"
            "  - bytes written per edge through full compaction: 10.0000\n"
        )
        self.assertEqual(run.cell.edges, 5_000_000)
        self.assertIn(block, section(text, "Figures of each cell"))
        self.assertIn(
            "rocksdb: foreground 50000.0, end to end 25000.0", section(text, "Edges per second")
        )
        made.steps[run.sha256] = wb.Step(0, 1)
        self.assertIn("the compaction step states no bytes", report.render(made.inputs()))

    def test_a_stray_statement_or_unread_record_refuses_the_evidence(self):
        for changes, why in (
            ({"tenths": {"f" * 64: [1] * 10}}, "tenths for a record that is not given"),
            ({"unread": (("x.json", "f" * 64, "not JSON"),)}, "no attempt names it: x.json"),
        ):
            found = report.assess(Set().inputs(**changes))
            self.assertIn(why, found.refusal)

    def test_incomplete_evidence_is_not_admitted(self):
        made = Set(unwaited=(SINGLE,))
        made.pair(dataclasses.replace(BULK_CELL, disk_waits=False), False, 0, 4, (100, 1_000))
        broken = key(BULK_CELL)
        made.attempts[broken] = dataclasses.replace(made.attempts[broken], state=wa.INCOMPLETE)
        found = report.assess(made.inputs())
        self.assertNotIn(made.records[broken].sha256, [run.sha256 for run in found.admitted])
        self.assertIn("rocksdb (not admitted: evidence incomplete)", report.render(made.inputs()))
        self.assertEqual(found.hypothesis, None)
        states = flag_of(found, BULK_CELL, "one").states
        self.assertEqual(set(states.values()), {"not_evaluated"})
        broken = key(SINGLE)
        made = Set()
        made.attempts[broken] = dataclasses.replace(made.attempts[broken], state=wa.INCOMPLETE)
        self.assertEqual(report.assess(made.inputs()).hypothesis, "not_decided")

    def test_a_case_stops_after_two_excluded_runs(self):
        made = Set()
        made.end(key(), "crashed")
        first = made.attempts.pop(key())
        made.pair(BULK_CELL, False, 0, 4, planted_engine.UNDER)
        made.attempts["first"] = dataclasses.replace(first, id="0" * 64 + first.id[64:])
        self.assertEqual(
            cell_of(report.assess(made.inputs(("first",))), BULK_CELL).throughput.verdict, "pass"
        )
        made.attempts["second"] = dataclasses.replace(first, id="1" * 64 + first.id[64:])
        found = report.assess(made.inputs(("first", "second")))
        self.assertIsNone(cell_of(found, BULK_CELL).throughput.verdict)
        self.assertIsNone(found.hypothesis)
        text = report.render(made.inputs(("first", "second")))
        self.assertIn("the case is stopped", text)
        self.assertEqual(section(text, "Attempts").count("excluded; record none"), 2)

    def test_the_dominating_side_is_told_only_of_the_whole_set(self):
        made = Set()
        rest = section(report.render(made.inputs()), "Flush and compaction")
        self.assertIn("flush and compaction bytes: 1680", rest)
        self.assertIn("the model's conclusion inverts", rest)
        made.end(key(), "crashed")
        rest = section(report.render(made.inputs()), "Flush and compaction")
        self.assertIn("not the whole set", rest)
        self.assertNotIn("inverts", rest)

    def test_the_last_tenth_at_and_past_a_tenth_of_the_median(self):
        for last, mark in ((110, "stable"), (90, "stable"), (111, "not stable"), (89, "not stable")):
            self.assertEqual(report.stability([100] * 9 + [last]), mark, last)
        self.assertEqual(report.stability(None), report.NOT_YET)
        for bad in ([100] * 9, [100] * 9 + [0], [100] * 9 + [True]):
            self.assertIn("unknown", report.stability(bad))
        made = Set()
        rates = {made.records[key()].sha256: [100] * 9 + [50]}
        self.assertIn("tenths: not stable", report.render(made.inputs(tenths=rates)))


class Command(unittest.TestCase):
    def folder(self, at, made, **plan):
        stated = {
            "names": {
                name: {**dataclasses.asdict(cell), "warm": warm}
                for name, (cell, warm) in NAMES.items()
            },
            "machines": MACHINES,
            "third_machine": "one",
            "filter_proof": {identity: True for identity in MACHINES.values()},
            "steps": {sha: dataclasses.asdict(step) for sha, step in made.steps.items()},
        }
        (at / "records").mkdir()
        (at / "attempts").mkdir()
        (at / "lists").mkdir()
        for name, text in made.lists(plan.pop("excluding", ())).items():
            (at / "lists" / name).write_text(text)
        (at / "plan.json").write_text(json.dumps({**stated, **plan}))
        for index, text in enumerate(made.texts.values()):
            (at / "records" / f"{index}.json").write_text(text)
        for machine in MACHINES:
            lines = [{"identity": "0" * 32, "machine": machine}]
            for attempt in made.attempts.values():
                if attempt.machine != machine:
                    continue
                line = dataclasses.asdict(attempt)
                del line["repetition"]
                line["end_state"] = line.pop("state")
                line["decision"] = None
                lines.append({**line, "end_state": None, "record_sha256": None})
                lines.append(line)
            text = "".join(f"{json.dumps(line)}\n" for line in lines)
            (at / "attempts" / machine).write_text(text)

    def run_in(self, at):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = report.main([str(at), "--frozen-profile", FROZEN])
        return code, out.getvalue(), err.getvalue()

    def test_a_folder_gives_the_report(self):
        made = Set()
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            self.folder(at, made)
            code, text, _ = self.run_in(at)
            self.assertEqual(code, 0)
            self.assertIn("Bulk write throughput: pass", text)
            # What was written is not read from records yet.
            self.assertIn("outcome: not_decided", text)
            (at / "records" / "broken.json").write_text("{")
            text = self.run_in(at)[1]
            self.assertIn("refused: a record that cannot be read, and no attempt names it", text)
            self.assertIn("record not read, broken.json, of no attempt by its hash: not JSON", text)
            self.assertIn("Bulk write throughput: no verdict", text)

    def test_an_unread_record_names_its_attempt_and_a_machine_without_a_file_is_named(self):
        made = Set()
        made.texts[key()] = "{"
        attempt = dataclasses.replace(
            made.attempts[key()], record_sha256=wr.hashlib.sha256(b"{").hexdigest()
        )
        made.attempts[key()] = attempt
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            self.folder(at, made, machines={**MACHINES, "spare": "3" * 64})
            text = self.run_in(at)[1]
            self.assertIn(f"of the attempt {attempt.id}: not JSON", text)
            self.assertIn("no attempts file of the machine spare", text)

    def test_a_key_stated_twice_in_the_plan_is_refused(self):
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            self.folder(at, Set())
            plan = (at / "plan.json").read_text()
            (at / "plan.json").write_text('{"third_machine": "two", ' + plan[1:])
            code, _, why = self.run_in(at)
            self.assertEqual(code, 1)
            self.assertIn("stated twice", why)

    def test_the_command_takes_no_exclusions(self):
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            self.folder(at, Set(), excluded=[])
            code, text, why = self.run_in(at)
            self.assertEqual((code, text), (1, ""))
            self.assertIn("no report: the plan holds", why)


if __name__ == "__main__":
    unittest.main()
