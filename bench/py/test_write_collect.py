#!/usr/bin/env python3
"""What was flushed, collected from planted records and logs."""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path

import write_collect
import write_hypothesis as hyp
from test_write_hypothesis import flush, record
from write_records import Refused

LOG = b"the run's log\n"
STEP_LOG = b"the step's log\n"


def digest(data):
    return hashlib.sha256(data).hexdigest()


class Folders(unittest.TestCase):
    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.at = Path(held.name)
        for name in ("records", "logs", "compactions"):
            (self.at / name).mkdir()
        self.made = record()
        self.made["engine_log_sha256"] = digest(LOG)
        # The open's own record, which is outside the writes.
        self.made["engine_records"]["flushed"].append(flush("meta", "requested", 1, 9))
        self.made["engine_records"]["flush_jobs"]["requested"] = 1
        self.put("logs", "any-name", LOG)

    def put(self, folder, name, data):
        (self.at / folder / name).write_bytes(data)

    def collect(self, made=None):
        data = json.dumps(made or self.made).encode()
        self.put("records", "run.json", data)
        found = write_collect.collect(
            self.at / "records", self.at / "logs", self.at / "kept", self.at / "compactions"
        )
        return found[digest(data)]

    def step(self, made, end="completed", log=STEP_LOG, name="step.json", mode="measure",
             stage="open", error="it would not"):
        step = {
            "mode": mode,
            "run_record_sha256": digest(json.dumps(made).encode()),
            "end": None if end is None else {"state": end, "stage": stage, "error": error},
            "engine_log_sha256": None if log is None else digest(log),
            "of": name,
        }
        self.put("compactions", name, json.dumps(step).encode())

    def kept(self):
        return sorted(path.read_bytes() for path in (self.at / "kept").iterdir())

    def test_entries_and_bytes_by_family_and_the_log_kept(self):
        found = self.collect()
        self.assertEqual(found["log_sha256"], digest(LOG))
        self.assertEqual(found["families"]["meta"], {"entries": 100, "bytes": 1_000})
        self.assertEqual(found["families"]["edges"], {"entries": 0, "bytes": 0})
        self.assertEqual(set(found["families"]), {*hyp.FAMILIES, "edges"})
        self.assertEqual(self.kept(), [LOG])
        # The same input again keeps what is there.
        self.assertEqual(self.collect(), found)

    def test_a_missing_or_changed_log_gives_no_verdict(self):
        (self.at / "logs" / "any-name").unlink()
        self.assertRegex(self.collect()["no_verdict"], "missing or changed")
        self.put("logs", "any-name", LOG + b"more\n")
        self.assertRegex(self.collect()["no_verdict"], "missing or changed")

    def test_records_of_the_engine_that_are_not_whole(self):
        del self.made["engine_records"]["flush_jobs"]["close"]
        self.assertRegex(self.collect()["no_verdict"], "close")
        self.made["engine_records"] = None
        self.assertRegex(self.collect()["no_verdict"], "no records")

    def test_the_compaction_step_s_log_is_kept_too_and_required(self):
        self.step(self.made)
        self.assertRegex(self.collect()["no_verdict"], "compaction step")
        self.put("logs", "other", STEP_LOG)
        self.assertNotIn("no_verdict", self.collect())
        self.assertEqual(self.kept(), sorted([LOG, STEP_LOG]))

    def test_only_a_step_that_never_made_a_log_may_name_none(self):
        self.step(self.made, "failed", None, mode="check")
        self.assertNotIn("no_verdict", self.collect())
        lost = "no room; the engine's log was not kept: no room"
        for given in (
            {"end": "failed"},
            {"end": "failed", "mode": "check", "stage": "engine log"},
            {"end": "failed", "mode": "check", "error": lost},
            {"end": "completed", "mode": "check"},
            {"end": None, "mode": "check"},
            {"end": "another", "mode": "check"},
        ):
            self.step(self.made, log=None, **given)
            self.assertRegex(self.collect()["no_verdict"], "compaction step", given)

    def test_the_driver_s_marker_is_checked_and_is_no_record(self):
        self.put("logs", "other", STEP_LOG)
        self.step(self.made)
        run = digest(json.dumps(self.made).encode()).encode()
        self.put("compactions", "step.json.started", run)
        self.assertNotIn("no_verdict", self.collect())
        # A step that was killed leaves its marker alone.
        # Its log is kept, though no record names it, with a half-written record beside it too.
        (self.at / "compactions" / "step.json").unlink()
        for half in (False, True):
            for path in (self.at / "kept").iterdir():
                path.unlink()
            if half:
                self.put("compactions", "step.json.part", b"{")
                with self.assertRaisesRegex(Refused, "not JSON"):
                    self.collect()
                (self.at / "compactions" / "step.json.part").unlink()
            else:
                self.assertRegex(self.collect()["no_verdict"], "left no record")
            self.assertEqual(self.kept(), sorted([LOG, STEP_LOG]), half)
        self.put("compactions", "step.json.started", b"a" * 64)
        with self.assertRaisesRegex(Refused, "marker is of no record"):
            self.collect()
        other = json.dumps({**self.made, "repetition": 1}).encode()
        self.put("records", "other.json", other)
        self.step(self.made)
        self.put("compactions", "step.json.started", digest(other).encode())
        with self.assertRaisesRegex(Refused, "not of its record's run"):
            self.collect()

    def test_one_log_serves_one_run_and_one_step(self):
        self.collect()
        self.put("records", "other.json", json.dumps({**self.made, "repetition": 1}).encode())
        for found in write_collect.collect(
            self.at / "records", self.at / "logs", self.at / "kept"
        ).values():
            self.assertRegex(found["no_verdict"], "names too")
        (self.at / "records" / "other.json").unlink()
        # A step under its run's log, and two steps under one log.
        self.step(self.made, log=LOG)
        self.assertRegex(self.collect()["no_verdict"], "names too")
        self.put("logs", "other", STEP_LOG)
        self.step(self.made)
        self.step(self.made, name="again.json")
        self.assertRegex(self.collect()["no_verdict"], "names too")

    def test_logs_are_kept_though_no_verdict_is_given(self):
        self.put("logs", "other", STEP_LOG)
        del self.made["engine_records"]["flush_jobs"]["close"]
        self.step(self.made)
        self.assertRegex(self.collect()["no_verdict"], "close")
        self.assertEqual(self.kept(), sorted([LOG, STEP_LOG]))
        # Nor does a refusal of the whole folder lose one.
        for path in (self.at / "kept").iterdir():
            path.unlink()
        self.step({"another": 1})
        with self.assertRaisesRegex(Refused, "of no record"):
            self.collect()
        self.assertEqual(self.kept(), sorted([LOG, STEP_LOG]))

    def test_a_file_under_the_hash_that_differs(self):
        (self.at / "kept").mkdir()
        self.put("kept", f"{digest(LOG)}.log", b"else\n")
        self.assertRegex(self.collect()["no_verdict"], "another file")

    def test_a_redb_run_has_no_log(self):
        self.made["build"]["engine"] = "redb"
        self.assertEqual(self.collect(), {"engine": "redb", "families": None})

    def test_no_record_and_a_step_of_no_record(self):
        with self.assertRaisesRegex(Refused, "no record"):
            write_collect.collect(self.at / "records", self.at / "logs", self.at / "kept")
        self.step({"another": 1})
        with self.assertRaisesRegex(Refused, "of no record"):
            self.collect()

    def test_the_command_s_status(self):
        self.collect()
        arguments = [str(self.at / name) for name in ("records", "logs", "kept")]
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(write_collect.main(arguments), 0)
            (self.at / "logs" / "any-name").unlink()
            self.assertEqual(write_collect.main(arguments), 1)


if __name__ == "__main__":
    unittest.main()
