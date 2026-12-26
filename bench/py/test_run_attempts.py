#!/usr/bin/env python3
"""The attempt record, the end states and the limit on repeated runs."""

import json
import os
import tempfile
import unittest
from unittest import mock

import run_attempts as ra

GO = "a" * 64
RECORD = "b" * 64
DECISION = {"cause": "interruption", "evidence": "the log", "figures_seen": "none"}


class Case(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = folder.name
        self.files = {machine: os.path.join(self.root, f"{machine}.jsonl") for machine in ("m", "n")}
        self.identities = {machine: ra.create(path, machine) for machine, path in self.files.items()}
        self.own = self.files["m"]

    def begin(self, repetition=0, go=GO, machine="m", files=None):
        return ra.begin(files or self.files, self.root, self.identities, cell="c", engine="rocksdb",
                        repetition=repetition, go_ahead_sha256=go, machine=machine, session="s")

    def keep_list(self, decisions=None, drop=0, extra=()):
        """What a person writes by hand after a run."""
        attempts = [{"id": key, "end_state": line["end_state"], "decision": (decisions or {}).get(key)}
                    for key, line in ra.read(self.files).items()]
        attempts = attempts[drop:] + list(extra)
        with open(os.path.join(self.root, "c.rocksdb.json"), "w") as out:
            json.dump({"cell": "c", "engine": "rocksdb", "attempts": attempts}, out)

    def run_to(self, state, repetition=0, go=GO, decision=None, machine="m"):
        identifier = self.begin(repetition, go, machine)
        if state != ra.LEFT_BEHIND:
            ra.end(self.files[machine], identifier, state, RECORD)
        decisions = {key: line.get("decision") for key, line in self.listed().items()}
        self.keep_list({**decisions, identifier: decision})
        return identifier

    def listed(self):
        try:
            with open(os.path.join(self.root, "c.rocksdb.json")) as found:
                return {entry["id"]: entry for entry in json.load(found)["attempts"]}
        except FileNotFoundError:
            return {}

    def refused(self, reason, **run):
        before = self.lines()
        with self.assertRaisesRegex(ra.Refused, reason):
            self.begin(**run)
        self.assertEqual(self.lines(), before, "a refusal leaves no attempt")

    def lines(self):
        found = []
        for path in self.files.values():
            if os.path.exists(path):
                with open(path) as opened:
                    found.append(opened.read())
        return found


class Record(Case):
    def test_an_attempt_begins_when_its_go_ahead_is_used_up(self):
        identifier = self.begin()
        line = ra.read(self.files)[identifier]
        self.assertEqual(tuple(line), ra.FIELDS)
        self.assertEqual(line["end_state"], ra.LEFT_BEHIND)
        self.keep_list()
        # It counts from here on, also with no end, and the same go-ahead starts nothing again.
        self.refused("go-ahead is used up")
        self.refused("has no end", go="c" * 64)

    def test_every_end_state_is_kept(self):
        for number, state in enumerate(set(ra.ENDS) - {ra.LEFT_BEHIND}):
            path = os.path.join(self.root, f"{number}.jsonl")
            identity = ra.create(path, "m")
            identifier = ra.begin({"m": path}, self.root, {"m": identity}, cell=f"c{number}", engine="redb",
                                  repetition=0, go_ahead_sha256=GO, machine="m", session="s")
            ra.end(path, identifier, state, RECORD)
            line = ra.read({"m": path})[identifier]
            self.assertEqual((line["end_state"], line["decision"], line["record_sha256"]), (state, None, RECORD))
            with self.assertRaisesRegex(ra.Refused, "no open attempt"):
                ra.end(path, identifier, state, RECORD)

    def test_what_cannot_be_written_as_an_end(self):
        identifier = self.begin()
        for state in ("refused", ra.LEFT_BEHIND, None, *ra.WITH_FIGURES):
            with self.assertRaises(ra.Refused):
                ra.end(self.own, identifier, state)
        ra.end(self.own, identifier, "crashed")

    def test_a_file_made_again_or_emptied_is_not_accepted(self):
        self.begin()
        os.remove(self.own)
        ra.create(self.own, "m")
        self.refused("not the file the go-ahead names")
        with open(self.own, "w"):
            pass
        self.refused("empty")
        with open(self.own, "w") as out:
            out.write("\n")
        self.refused("damaged")

    def test_no_run_begins_without_the_stated_identities(self):
        self.begin()
        os.remove(self.own)
        ra.create(self.own, "m")
        for stated in (None, {}, {"n": self.identities["n"]}):
            self.identities, kept = stated, self.identities
            self.refused("no identities")
            self.refused("no identities", files={"m": self.own})
            self.identities = kept

    def test_a_missing_or_damaged_file_refuses(self):
        identifier = self.begin()
        ra.end(self.own, identifier, "finished", RECORD)
        self.keep_list()
        with open(self.own) as found:
            head, start, end = found.read().splitlines(keepends=True)
        changed = json.loads(end)
        twice = end.replace('"session"', '"session": "s", "session"')
        for text in (start + end, head + start + end[:-1], head + start + "{}\n", head + end, head + end + start,
                     head + start + end + end, head + start + start, head + start + twice,
                     head + "[" * 100_000 + "\n",
                     *(head + start + json.dumps({**changed, **other}) + "\n" for other in (
                         {"decision": DECISION}, {"note": 1}, {"session": "t"}, {"machine": "n"},
                         {"record_sha256": None})),
                     head + start.replace('"m"', '"n"')):
            with open(self.own, "w") as out:
                out.write(text)
            self.refused("damaged", repetition=1)
        os.remove(self.own)
        self.refused("no attempts file", repetition=1)
        self.assertFalse(os.path.exists(self.own), "a run makes no file")

    def test_each_machine_has_its_own_file(self):
        self.refused("exactly the machines", files={"m": self.own})
        self.refused("exactly the machines", files={**self.files, "o": self.own})
        self.refused("two machines", files={"m": self.own, "n": self.own})
        self.refused("is the file of", files={"m": self.files["n"], "n": self.own})
        self.refused("for this machine", machine="o")
        os.remove(self.files["n"])
        self.refused("missing or damaged")

    def test_a_held_file_refuses(self):
        identifier = self.begin()
        with ra.held(self.own):
            self.refused("another writer", go="c" * 64)
            with self.assertRaisesRegex(ra.Refused, "another writer"):
                ra.end(self.own, identifier, "crashed")

    def test_every_write_reaches_the_disk(self):
        with mock.patch.object(ra.os, "fsync") as synced:
            identity = ra.create(os.path.join(self.root, "o.jsonl"), "o")
            self.assertEqual((synced.call_count, len(identity)), (2, 32))
            identifier = self.begin()
            ra.end(self.own, identifier, "crashed")
            self.assertEqual(synced.call_count, 4)

    def test_create_never_overwrites(self):
        with self.assertRaises(FileExistsError):
            ra.create(self.own, "m")

    def test_the_lists_folder_and_the_list_of_this_case(self):
        with self.assertRaisesRegex(ra.Refused, "folder of attempt lists"):
            ra.case(self.files, os.path.join(self.root, "none"), "c", "rocksdb")
        for other in ({"cell": "d", "engine": "rocksdb"}, {"cell": "c", "engine": "redb"}):
            with open(os.path.join(self.root, "c.rocksdb.json"), "w") as out:
                json.dump({**other, "attempts": []}, out)
            self.refused("not this case")

    def test_the_tool_writes_no_list_and_no_decision(self):
        identifier = self.begin()
        ra.end(self.own, identifier, "interrupted")
        with self.assertRaisesRegex(ra.Refused, "no list"):
            self.begin(go="c" * 64)
        self.assertEqual(sorted(os.listdir(self.root)), ["m.jsonl", "n.jsonl"])
        self.assertIsNone(ra.read(self.files)[identifier]["decision"])


class Limit(Case):
    def test_a_fourth_counted_run(self):
        for repetition in range(3):
            self.run_to("finished", repetition)
        self.refused("3 runs that count", repetition=2, go="c" * 64)
        self.refused("cannot|not a run", repetition=3, go="c" * 64)

    def test_two_excluded_runs_stop_the_case(self):
        self.run_to("interrupted", decision=DECISION)
        self.run_to("interrupted", go="c" * 64, decision=DECISION)
        self.refused("2 excluded runs", go="d" * 64)

    def test_exclusion_needs_cause_evidence_and_figures_seen(self):
        identifier = self.run_to("interrupted")
        self.refused("blocks the case", go="c" * 64)
        for missing in DECISION:
            for value in ({**DECISION, missing: " "}, {k: v for k, v in DECISION.items() if k != missing}):
                self.keep_list({identifier: value})
                self.refused("does not exclude", go="c" * 64)
        self.keep_list({identifier: {**DECISION, "cause": "interference"}})
        self.refused("does not exclude", go="c" * 64)
        self.keep_list({identifier: DECISION})
        self.begin(go="c" * 64)
        self.assertEqual(ra.read(self.files)[identifier]["end_state"], "interrupted", "an excluded run stays")

    def test_a_list_short_long_missing_or_changed(self):
        self.run_to("finished")
        self.run_to("finished", 1)
        unknown = {"id": ra.attempt_id("e" * 64, "c", "rocksdb", 2), "end_state": "finished", "decision": None}
        changed = dict(next(iter(self.listed().values())), end_state="crashed")
        for wrong in ({"drop": 1}, {"extra": [unknown]}, {"drop": 1, "extra": [changed]}):
            self.keep_list(**wrong)
            self.refused("differ", repetition=2)
        os.remove(os.path.join(self.root, "c.rocksdb.json"))
        self.refused("no list", repetition=2)

    def test_a_repeat_run_needs_a_list(self):
        self.refused("needs the list", repetition=1)

    def test_both_machines_are_counted(self):
        self.run_to("finished")
        self.run_to("finished", 1, machine="n")
        self.run_to("finished", 2)
        self.refused("3 runs that count", repetition=2, go="c" * 64)

    def test_an_attempt_with_no_end_blocks_until_its_end_is_recorded(self):
        identifier = self.run_to(ra.LEFT_BEHIND)
        self.refused("has no end", repetition=1)
        for cause in ("harness fault", "machine lost", "interruption"):
            self.keep_list({identifier: {**DECISION, "cause": cause}})
            self.refused("does not exclude", repetition=1)
        ra.end(self.own, identifier, "interrupted")
        self.keep_list({identifier: DECISION})
        self.begin(go="c" * 64)

    def test_a_breach_before_the_excused_cause_still_counts(self):
        state, _ = ra.end_state(began=True, status=None, exit_code=-9, breaches=[(5, "resident")],
                                interference=[(9, "backup")], failure="interrupted")
        self.assertEqual(state, "limit breach")
        identifier = self.run_to(state)
        self.keep_list({identifier: DECISION})
        self.refused("does not exclude", repetition=1)
        self.keep_list()
        self.refused("this case's result", repetition=1)

    def test_a_disk_stop_the_store_caused_counts(self):
        grew = ra.own_growth(60, 200, 100)
        state, _ = ra.end_state(began=True, status=None, exit_code=-9, stop="free_disk", store_grew=grew)
        self.assertEqual(state, "disk filled by store")
        self.run_to(state, decision={**DECISION, "cause": "disk stop"})
        self.refused("does not exclude")
        self.assertTrue(ra.own_growth(None, 200, 100), "an unread size excuses nothing")
        self.assertFalse(ra.own_growth(10, 200, 100))
        self.assertEqual(ra.end_state(began=True, status=None, exit_code=-9, stop="free_disk")[0], "disk stop")

    def test_an_unreadable_process_list_is_incomplete_evidence_not_a_cause(self):
        state, _ = ra.end_state(began=True, status="completed", exit_code=0, interference=[(1, ra.UNREAD)])
        self.assertEqual(state, "evidence incomplete")
        self.assertEqual(ra.ENDS[state], ())
        self.run_to(state, decision={**DECISION, "cause": "interference"})
        self.refused("does not exclude", repetition=1)

    def test_an_operator_stop_counts_and_gives_no_figure(self):
        for facts in ({"began": True, "status": None}, {"began": False, "status": None},
                      {"began": True, "status": "completed", "damaged": True}):
            state, _ = ra.end_state(exit_code=-2, operator_stop=True, **facts)
            self.assertEqual(state, "operator stop")
        self.assertEqual(ra.ENDS["operator stop"], ())
        self.assertNotIn("operator stop", ra.WITH_FIGURES)
        self.run_to("operator stop")
        self.refused("this run's result")
        self.run_to("finished", 1)
        self.run_to("finished", 2)
        self.refused("3 runs that count", repetition=2, go="c" * 64)


class Ends(unittest.TestCase):
    def test_each_state_from_what_was_seen(self):
        done = {"began": True, "status": "completed", "exit_code": 0}
        cases = [
            ("finished", {}),
            ("slow step", {"breaches": [(1, "step_time")]}),
            ("limit breach", {"breaches": [(1, "step_time")], "interference": [(0, "x")]}),
            ("interference", {"interference": [(1, "x")], "breaches": [(2, "resident")]}),
            # At the same millisecond the breach stands.
            ("limit breach", {"interference": [(2, "x")], "breaches": [(2, "resident")]}),
            ("limit breach", {"oom": True, "operating": True, "exit_code": -9}),
            ("check failed", {"status": "failed", "exit_code": 1}),
            ("crashed", {"status": None, "exit_code": 101}),
            ("killed", {"status": None, "exit_code": -9}),
            ("killed", {"status": None, "exit_code": -9, "stop": "resident"}),
            ("timed out", {"status": None, "exit_code": -14, "stop": "run_time"}),
            ("interrupted", {"status": None, "failure": "terminated"}),
            ("machine lost", {"status": None, "failure": "machine lost"}),
            ("record damaged", {"damaged": True}),
            ("record damaged", {"status": None}),
            ("record damaged", {"exit_code": None}),
            ("record damaged", {"has_setup": False}),
            ("interference", {"interference": [(1, "x")]}),
            ("wrong run", {"wrong": ["cell"]}),
            ("before measuring", {"began": False, "status": None, "exit_code": 2}),
        ]
        for state, facts in cases:
            self.assertEqual(ra.end_state(**{**done, **facts})[0], state, facts)
        self.assertEqual({state for state, _ in cases} | {"evidence incomplete", "disk filled by store",
                                                          "disk stop", "operator stop", ra.LEFT_BEHIND}, set(ra.ENDS))


if __name__ == "__main__":
    unittest.main()
