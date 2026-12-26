#!/usr/bin/env python3
"""The run plan's one format."""

import copy
import json
import unittest

import run_plan

PLAN = {
    "profile": "gated",
    "cells": ["c-unwarmed", "c-warmed"],
    "machines": {"one": {"first_arm": "rocksdb"}, "two": {"first_arm": "redb"}},
    "runs": [
        {"machine": "one", "cell": "c-unwarmed", "engine": "rocksdb", "repetition": 0},
        {"machine": "one", "cell": "c-unwarmed", "engine": "redb", "repetition": 0},
        {"machine": "two", "cell": "c-warmed", "engine": "redb", "repetition": 0},
        {"machine": "two", "cell": "c-warmed", "engine": "rocksdb", "repetition": 0},
    ],
}


class Plan(unittest.TestCase):
    def refused(self, reason, change):
        plan = copy.deepcopy(PLAN)
        change(plan)
        with self.assertRaisesRegex(run_plan.Invalid, reason):
            run_plan.parse(json.dumps(plan))

    def test_a_whole_plan_is_read_in_its_order(self):
        for profile in run_plan.PROFILES:
            plan = {**PLAN, "profile": profile}
            self.assertEqual(run_plan.parse(json.dumps(plan)), plan)

    def test_a_missing_or_unknown_field(self):
        for part in (lambda p: p, lambda p: p["machines"]["one"], lambda p: p["runs"][0]):
            for key in list(part(PLAN)):
                self.refused("lacks", lambda p: part(p).pop(key))
            self.refused("unknown", lambda p: part(p).update(extra=1))
        with self.assertRaisesRegex(run_plan.Invalid, "twice"):
            run_plan.parse(json.dumps(PLAN).replace('"profile"', '"profile": "tuning", "profile"'))
        with self.assertRaisesRegex(run_plan.Invalid, "not JSON"):
            run_plan.parse("{")

    def test_a_doubled_run_on_either_machine(self):
        self.refused("twice", lambda p: p["runs"].append(dict(p["runs"][0])))
        self.refused("twice", lambda p: p["runs"].append({**p["runs"][0], "machine": "two"}))

    def test_an_unknown_profile_and_other_wrong_values(self):
        self.refused("unknown profile", lambda p: p.update(profile="smoke"))
        self.refused("unknown engine", lambda p: p["runs"][0].update(engine="other"))
        self.refused("unnamed machine", lambda p: p["runs"][0].update(machine="three"))
        self.refused("unnamed cell", lambda p: p["runs"][0].update(cell="d"))
        self.refused("cell with no run", lambda p: p["cells"].append("d"))
        self.refused("cell names", lambda p: p.update(cells=["../c"]))
        self.refused("repetition", lambda p: p["runs"][0].update(repetition=3))
        self.refused("repetition", lambda p: p["runs"][0].update(repetition=True))
        self.refused("first arm", lambda p: p["machines"]["one"].update(first_arm="redb"))


if __name__ == "__main__":
    unittest.main()
