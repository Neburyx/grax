#!/usr/bin/env python3
"""The attempt lists and their decisions, through the report, on planted records."""

from __future__ import annotations

import dataclasses
import json
import tempfile
import unittest
from pathlib import Path

import test_write_report as planting
import write_attempts as wa
import write_lists as wl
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


def made_again(made, at, state, record=None):
    """The attempt at `at` ends `state`, and a new attempt takes its place and finishes."""
    first, run = made.attempts[at], made.records[at]
    cell = run.cell
    made.end(at, state)
    made.pair(cell, run.warm, run.repetition, 4, planting.planted_engine.UNDER)
    old = (*at, "old")
    made.attempts[old] = dataclasses.replace(
        first, id="0" * 64 + first.id[64:], state=state, record_sha256=record
    )
    return old


def lost_pair():
    """A set with one pair made again after a lost machine, and the two old halves."""
    # The machine is lost under redb's run, RocksDB's had finished, and both are made again
    # after the restart, in a new session.
    made = planting.Set()
    halves = {engine: key(engine=engine) for engine in wr.ENGINES}
    first = {engine: made.attempts[at] for engine, at in halves.items()}
    record = made.records[halves["rocksdb"]]
    made.pair(BULK, False, 0, 4, planting.planted_engine.UNDER)
    for at in halves.values():
        made.attempts[at] = dataclasses.replace(made.attempts[at], session="t")
    again = wr.read_run(made.texts[halves["rocksdb"]] + " ", planting.FROZEN)
    made.records[halves["rocksdb"]] = again
    made.attempts[halves["rocksdb"]] = dataclasses.replace(
        made.attempts[halves["rocksdb"]], record_sha256=again.sha256
    )
    made.written[again.sha256] = made.written.pop(record.sha256)
    made.steps[again.sha256] = made.steps[record.sha256]
    half, other = (*halves["redb"], "old"), (*halves["rocksdb"], "old")
    for old, engine in ((half, "redb"), (other, "rocksdb")):
        made.attempts[old] = dataclasses.replace(
            first[engine], id="0" * 64 + first[engine].id[64:]
        )
    made.attempts[half] = dataclasses.replace(
        made.attempts[half], state=wa.MACHINE_LOST, record_sha256=None
    )
    made.records[other] = record
    return made, half, other, record, again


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

    def test_a_decision_states_all_and_excuses_its_end(self):
        made = planting.Set()
        made.end(key(SINGLE), "crashed")
        lists, name, content = listed(made, key(SINGLE), (key(SINGLE),))
        good = content["attempts"][0]["decision"]
        self.assertIsNone(report.assess(made.inputs(lists=lists)).refusal)
        for decision, why in (
            ({**good, "figures_seen": " "}, "does not state"),
            ({**good, "evidence": 1}, "does not state"),
            ({"cause": good["cause"], "evidence": "x"}, "does not state"),
            ({**good, "cause": "interference"}, "does not exclude"),
        ):
            content["attempts"][0]["decision"] = decision
            self.refused(made.inputs(lists={**lists, name: json.dumps(content)}), why)
        for state in ("operator stop", "limit breach", "disk filled by store"):
            made = planting.Set()
            made.end(key(SINGLE), state)
            for cause in ("harness fault", "machine lost"):
                lists, name, content = listed(made, key(SINGLE))
                content["attempts"][0]["decision"] = {**good, "cause": cause}
                lists[name] = json.dumps(content)
                self.refused(made.inputs(lists=lists), "does not exclude")
        self.assertEqual(set(wl.CAUSES), set(wa.EXCUSABLE))

    def test_a_run_with_figures_is_excluded_only_beside_its_lost_partner(self):
        made = planting.Set()
        self.refused(made.inputs((key(),)), "no decision can exclude")

        made, half, other, record, again = lost_pair()
        inputs = made.inputs((half, other))
        found = report.assess(inputs)
        self.assertIsNone(found.refusal)
        self.assertEqual(planting.cell_of(found, BULK).throughput.verdict, "pass")
        admitted = [run.sha256 for run in found.admitted]
        self.assertNotIn(record.sha256, admitted)
        self.assertIn(again.sha256, admitted)
        attempts = planting.section(report.render(inputs), "Attempts")
        self.assertIn(f"record {record.sha256}", attempts)
        self.assertEqual(attempts.count('decision: cause "machine lost"'), 2)
        self.assertIn('figures seen "4 times redb\'s rate, on both clocks"', attempts)
        del made.records[other]
        self.refused(made.inputs((half, other)), "record of an excluded attempt is not kept")

    def test_a_store_that_failed_its_step_cannot_be_excluded(self):
        made, half, other, record, _ = lost_pair()
        for failure in (planting.wb.DISK_FULL, planting.wb.OUT_OF_MEMORY):
            made.steps[record.sha256] = planting.wb.Step(failure=failure)
            self.refused(made.inputs((half, other)), f"the step failed {failure}")
            text = report.render(made.inputs((half, other)))
            attempts = planting.section(text, "Attempts")
            self.assertIn(made.attempts[other].id, attempts)
            self.assertIn("a list states a decision", attempts)
        made.steps[record.sha256] = planting.wb.Step(failure=planting.wb.OTHER_FAILURE)
        self.assertIsNone(report.assess(made.inputs((half, other))).refusal)

    def test_a_partner_excluded_for_another_cause_releases_nothing(self):
        made, half, other, _, _ = lost_pair()
        lists, name, content = listed(made, half, (half, other))
        for cause in ("harness fault", "interruption"):
            content["attempts"] = [
                {**entry, "decision": {**entry["decision"], "cause": cause}}
                if entry["id"] == made.attempts[half].id
                else entry
                for entry in content["attempts"]
            ]
            changed = {**lists, name: json.dumps(content)}
            self.refused(made.inputs(lists=changed), f"excluded for {cause}")

    def test_the_causes_are_these(self):
        lost = ("machine lost", "harness fault", "interruption")
        stopped = ("harness fault", "interruption", "interference")
        self.assertEqual(
            wl.CAUSES,
            {
                "check failed": ("harness fault",),
                "crashed": ("harness fault",),
                "killed": stopped,
                "timed out": stopped,
                "disk stop": ("disk stop",),
                "interrupted": ("interruption", "harness fault"),
                "machine lost": lost,
                "record damaged": ("harness fault", "machine lost", "interruption", "disk stop"),
                "interference": ("interference",),
                "wrong run": ("harness fault",),
                "before measuring": (
                    "harness fault",
                    "interruption",
                    "machine lost",
                    "disk stop",
                    "interference",
                ),
            },
        )
        self.assertEqual(
            wl.PARTNER,
            {"finished": ("machine lost",), "evidence incomplete": ("machine lost",)},
        )

    def test_an_excluded_run_is_shown_with_its_decision_and_never_judged(self):
        made = planting.Set()
        run = made.records[key()]
        old = made_again(made, key(), "check failed", run.sha256)
        made.records[old] = run
        made.records[key()] = wr.read_run(made.texts[key()] + " ", planting.FROZEN)
        made.attempts[key()] = dataclasses.replace(
            made.attempts[key()], record_sha256=made.records[key()].sha256
        )
        made.steps[made.records[key()].sha256] = made.steps[run.sha256] = planting.wb.Step(1, 1)
        inputs = made.inputs((old,))
        found = report.assess(inputs)
        self.assertNotIn(run.sha256, [admitted.sha256 for admitted in found.admitted])
        text = report.render(inputs)
        self.assertIn("rocksdb (not admitted: excluded)", text)
        self.assertIn(
            '  - decision: cause "harness fault"; evidence "a log"; figures seen "none"', text
        )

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


class Folder(unittest.TestCase):
    def test_the_command_reads_the_lists(self):
        command = planting.Command()
        made = planting.Set()
        old = made_again(made, key(SINGLE), "crashed")
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            command.folder(at, made, excluding=(old,))
            text = command.run_in(at)[1]
            self.assertIn("accepted", planting.section(text, "Evidence"))
            self.assertIn('decision: cause "harness fault"', text)
            for path in (at / "lists").iterdir():
                path.unlink()
            (at / "lists").rmdir()
            self.assertIn("refused: a case with attempts and no list", command.run_in(at)[1])


if __name__ == "__main__":
    unittest.main()
