#!/usr/bin/env python3
"""The attempt lists and their decisions, through the report, on planted records."""

from __future__ import annotations

import dataclasses
import itertools
import json
import tempfile
import unittest
from pathlib import Path

import test_write_report as planting
import write_attempts as wa
import write_records as wr
import write_report as report

SINGLE = planting.SINGLE
BULK = planting.BULK_CELL
key = planting.key
HASH = "f" * 64


def listed(made, at, excluded=()):
    """The planted lists and the file name and content of the one that holds the attempt `at`."""
    lists = made.lists(excluded)
    attempt = made.attempts[at]
    name = f"{attempt.cell}.{attempt.engine}.json"
    return lists, name, json.loads(lists[name])


class Lists(unittest.TestCase):
    def refused(self, inputs, why):
        found = report.assess(inputs)
        self.assertRegex(found.refusal or "accepted", why)
        self.assertIn("Bulk write throughput: no verdict", report.render(inputs))
        self.assertIsNone(found.hypothesis)

    def test_a_list_that_is_missing_short_or_long_is_refused(self):
        made = planting.Set()
        lists, name, content = listed(made, key())
        self.assertIsNone(report.assess(made.inputs()).refusal)
        entry = content["attempts"][0]
        changed = {
            "short": content["attempts"][1:],
            "long": [*content["attempts"], {**entry, "id": "x"}],
            "twice": [*content["attempts"], entry],
            "another end": [{**entry, "end_state": "crashed"}, *content["attempts"][1:]],
        }
        for how, entries in changed.items():
            with self.subTest(how):
                text = json.dumps({**content, "attempts": entries})
                self.refused(made.inputs(lists={**lists, name: text}), "differ")
        without = {file: text for file, text in lists.items() if file != name}
        self.refused(made.inputs(lists=without), f"no list: {name}")
        stray = json.dumps({"cell": "other", "engine": "redb", "attempts": [entry]})
        self.refused(made.inputs(lists={**lists, "other.redb.json": stray}), "differ")
        empty = json.dumps({"cell": "other", "engine": "redb", "attempts": []})
        inputs = made.inputs(lists={**lists, "other.redb.json": empty})
        self.assertIsNone(report.assess(inputs).refusal)

    def test_a_damaged_list_is_refused(self):
        made = planting.Set()
        lists, name, content = listed(made, key())
        entry = content["attempts"][0]
        damaged = (
            "{",
            '{"cell": 1, ' + lists[name][1:],
            json.dumps({**content, "cell": "other"}),
            json.dumps({**content, "more": 1}),
            json.dumps({**content, "attempts": {}}),
            json.dumps({**content, "attempts": [{**entry, "more": 1}]}),
            json.dumps({**content, "attempts": [{**entry, "id": 1}]}),
        )
        for text in damaged:
            with self.subTest(text[:60]):
                self.refused(made.inputs(lists={**lists, name: text}), "list is damaged")

    def test_a_decision_with_any_cause_once_accepted_refuses(self):
        for cause in ("harness fault", "interruption", "interference", "machine lost", "disk stop"):
            for state in ("crashed", wa.MACHINE_LOST, wa.FINISHED):
                made = planting.Set()
                if state != wa.FINISHED:
                    made.end(key(), state)
                lists, name, content = listed(made, key(), (key(),))
                for entry in content["attempts"]:
                    if entry["decision"]:
                        entry["decision"]["cause"] = cause
                lists[name] = json.dumps(content)
                with self.subTest(cause=cause, state=state):
                    identifier = made.attempts[key()].id
                    self.refused(made.inputs(lists=lists), f"no decision excludes .*{identifier}")

    def test_every_end_is_listed_and_none_dropped(self):
        made = planting.Set()
        singles = [c for c in planting.wc.cells() if c.kind == planting.wc.SINGLE_COMMIT]
        places = [key(cell, engine) for cell in (BULK, *singles) for engine in wr.ENGINES]
        states = (*wa.ENDS, wa.OPEN)
        self.assertGreaterEqual(len(places), len(states))
        for at, state in zip(places, states):
            if state in wa.WITH_FIGURES:
                made.attempts[at] = dataclasses.replace(made.attempts[at], state=state)
            else:
                made.end(at, state)
        inputs = made.inputs()
        self.assertIsNone(report.assess(inputs).refusal)
        attempts = planting.section(report.render(inputs), "Attempts")
        for at, state in zip(places, states):
            line = f"- {made.attempts[at].id}: "
            self.assertEqual(line in attempts, state != wa.FINISHED, state)
            if state != wa.FINISHED:
                self.assertIn(f"ended {state};", attempts.split(line)[1].split("\n")[0])

    def test_a_damaged_record_with_no_hash_allows_one_unnamed_file(self):
        made = planting.Set()
        made.end(key(SINGLE), "record damaged")
        one = (("torn.json", HASH, "not JSON"),)
        inputs = made.inputs(unread=one)
        self.assertIsNone(report.assess(inputs).refusal)
        text = report.render(inputs)
        identifier = made.attempts[key(SINGLE)].id
        self.assertIn(f"perhaps of one that ended record damaged: {identifier}", text)
        attempts = planting.section(text, "Attempts")
        self.assertIn("damaged, with no hash (may be among: torn.json)", attempts)
        none = planting.section(report.render(made.inputs()), "Attempts")
        self.assertIn("damaged, with no hash (no unread file can be it)", none)
        two = (*one, ("more.json", "e" * 64, "not JSON"))
        self.refused(made.inputs(unread=two), "no attempt names it")
        self.refused(planting.Set().inputs(unread=one), "no attempt names it")


class Ends(unittest.TestCase):
    def left(self, state, engine):
        """The bulk cell with its first run of `engine` ended `state`, and a third pair."""
        made = planting.Set()
        at = key(engine=engine)
        if state in wa.WITH_FIGURES:
            made.attempts[at] = dataclasses.replace(made.attempts[at], state=state)
        else:
            made.end(at, state)
        made.pair(BULK, False, 2, 4, planting.planted_engine.UNDER)
        inputs = made.inputs()
        found = report.assess(inputs)
        self.assertIsNone(found.refusal)
        return planting.cell_of(found, BULK), report.render(inputs)

    def test_after_any_other_end_a_third_run_gives_no_pass(self):
        # A third run decides only after these, and after a failing vote of the RocksDB store.
        decides = (wa.FINISHED, wa.INCOMPLETE)
        store = (wa.DISK_FILLED, "rocksdb")
        for state, engine in itertools.product((*wa.ENDS, wa.OPEN), wr.ENGINES):
            if state in decides or (state, engine) == store:
                continue
            with self.subTest(state, engine=engine):
                cell, text = self.left(state, engine)
                for verdict in (cell.throughput.verdict, cell.written.verdict):
                    self.assertIn(verdict, (None, "inconclusive", "fail"))
                self.assertNotIn("Bulk write throughput: pass", text)
                self.assertNotIn("Bytes per edge: pass", text)
        for state, engine in ((wa.INCOMPLETE, "redb"), (wa.INCOMPLETE, "rocksdb"), store):
            with self.subTest(state, engine=engine):
                cell, _ = self.left(state, engine)
                self.assertEqual(cell.throughput.verdict, "pass")


class Counted(unittest.TestCase):
    def stopped(self, state, record=False, step=None, said=None):
        """RocksDB's first run on the bulk cell ends `state`, and no list excludes it."""
        made = planting.Set()
        run = made.records[key()]
        made.end(key(), state)
        identifier = made.attempts[key()].id
        del made.started[identifier]
        if record:
            made.records[key()] = run
            made.attempts[key()] = dataclasses.replace(
                made.attempts[key()], record_sha256=run.sha256)
        if step:
            made.steps[run.sha256] = step
        if said is not None:
            made.started[identifier] = said
        return made, run

    def test_an_end_is_counted_and_reported(self):
        step = planting.wb.Step
        unanswered = step(failure="other", unanswered=True)
        for how, case in {
            "stopped in the step, marker only": ("killed", True, unanswered, True),
            "stopped in the step, record of it": ("killed", True, step(failure="disk_full"), True),
            "no end dump after the step": ("interrupted", True, step(1, 1, tied=False), True),
            "machine lost after the step": ("machine lost", True, step(1, 1), True),
            "lost, its observation says no step": ("machine lost", True, None, False),
            "lost before its observation": ("machine lost",),
            "crashed": ("crashed",),
            "timed out": ("timed out",),
            "no observation": ("killed",),
            "published, no hash on the end line": ("machine lost", False, None, True),
            "check failed": ("check failed",),
        }.items():
            with self.subTest(how):
                made, _ = self.stopped(*case)
                found = report.assess(made.inputs())
                self.assertIsNone(found.refusal)
                self.assertIn(
                    planting.cell_of(found, BULK).throughput.verdict, (None, "inconclusive"))
                self.assertNotEqual(found.hypothesis, "validated")

    def test_what_blocks_the_report(self):
        for why, case in (
            ("a step is due and none is there", ("machine lost", True)),
            ("left no record",
             ("machine lost", True, planting.wb.Step(failure="other", unanswered=True))),
        ):
            made, _ = self.stopped(*case)
            with self.subTest(why):
                self.assertIn(why, report.assess(made.inputs()).refusal)
        # A record that is kept and that no end line names.
        made, run = self.stopped("machine lost")
        made.records["unnamed"] = run
        self.assertIsNotNone(report.assess(made.inputs()).refusal)


class Folder(unittest.TestCase):
    def test_the_command_reads_the_lists(self):
        command = planting.Command()
        made = planting.Set()
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            command.folder(at, made)
            text = command.run_in(at)[1]
            self.assertIn("accepted", planting.section(text, "Evidence"))
            for path in (at / "lists").iterdir():
                path.unlink()
            (at / "lists").rmdir()
            self.assertIn("refused: a case with attempts and no list", command.run_in(at)[1])


if __name__ == "__main__":
    unittest.main()
