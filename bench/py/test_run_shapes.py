"""`python3 -B -m unittest discover -s bench/py -t bench/py -p 'test_run_*.py'`"""

import json
import unittest

import run_shapes as shapes
import run_stub
from run_attempts import Refused

WORLD = run_stub.World()
SHAPES = {
    "artifact": (shapes.ARTIFACT, WORLD.artifacts[0]),
    "environment": (shapes.ENVIRONMENT, WORLD.environments[0]),
    "lock": (shapes.LOCK, WORLD.lock),
    "stamp": (shapes.STAMP, {"attempt": "a", "environment": "a" * 64, "lock": None,
                             "started_at": "2026-01-01T00:00:00Z", "memory_max_bytes": 1, "swap_max_bytes": 0}),
    "go-ahead": (shapes.GO_AHEAD, {"scope": "s", "cells": [{}], "binary_sha256": {}, **run_stub.TERMS}),
    "identity record": (shapes.IDENTITY_RECORD, {"go_ahead_sha256": "a" * 64, "identities": {"m1": "0" * 32}}),
    "proof": (shapes.PROOFS[0], WORLD.proofs[0]),
    "set": (shapes.SET, {"plan": "p", "attempts": {"m1": "a"}, "lists": "l", "go_aheads": [], "identities": [],
                         "artifacts": [], "environments": [], "filter_proofs": [], "lock": None, "records": "r",
                         "stamps": "s", "observations": "o", "parity": "c", "compactions": "k", "sides": "d"}),
    "observation": (shapes.OBSERVATION, {
        "attempt": "a", "exit_code": 0, "record_published": True, "resident_bytes": 0, "disturbances": [],
        "device": None, "base_dump_sha256": None, "end_dump_sha256": None, "end_dump_step_sha256": None,
        "step_started": False}),
    "parity": (shapes.PARITY, {"records": {"rocksdb": "a" * 64, "redb": "b" * 64}, "exit_code": 0,
                               "base": {"rocksdb": "c" * 64, "redb": "d" * 64},
                               "end": {"rocksdb": "e" * 64, "redb": "f" * 64}}),
}
# Fields that may hold anything.
OPEN = ("toolchain", "native", "tests")


class Shapes(unittest.TestCase):
    def test_a_missing_unknown_or_doubled_field_is_refused(self):
        for name, (shape, good) in SHAPES.items():
            text = json.dumps(good)
            self.assertEqual(shapes.parse(text, shape, name), good)
            for field in good:
                lacking = {key: value for key, value in good.items() if key != field}
                doubled = f"{{{json.dumps(field)}: {json.dumps(good[field])}, {text[1:]}"
                for bad in (json.dumps(lacking), doubled):
                    with self.subTest(name, field=field), self.assertRaises(Refused):
                        shapes.parse(bad, shape, name)
            with self.subTest(name), self.assertRaises(Refused):
                shapes.parse(json.dumps({**good, "other": 1}), shape, name)

    def test_each_field_refuses_a_value_of_another_kind(self):
        for name, (shape, good) in SHAPES.items():
            for field in set(good) - set(OPEN):
                with self.subTest(name, field=field), self.assertRaises(Refused):
                    shapes.parse(json.dumps({**good, field: -1.5}), shape, name)

    def test_wrong_values_are_refused(self):
        for name, field, value in (
                ("go-ahead", "repetitions", 0), ("go-ahead", "expected_minutes", 0), ("go-ahead", "disk_bytes", 0),
                ("go-ahead", "cells", []), ("go-ahead", "stop_conditions", []),
                ("go-ahead", "stop_conditions", ["  "]), ("set", "plan", "\ud800"),
                ("artifact", "engine", "other"), ("artifact", "commit", "1"), ("artifact", "debug", 0),
                ("environment", "machine", "m"), ("lock", "locked_at", "2026-1-1T00:00:00Z"),
                ("lock", "settings", {}), ("stamp", "memory_max_bytes", True),
                ("stamp", "started_at", "2026-01-01T00:00:00.5Z")):
            shape, good = SHAPES[name]
            with self.subTest(name, field=field), self.assertRaises(Refused):
                shapes.parse(json.dumps({**good, field: value}), shape, name)


class Identifiers(unittest.TestCase):
    def test_each_identified_field_changes_the_identifier_and_the_machine_does_not(self):
        for identify, good, fields in (
                (shapes.environment_id, WORLD.environments[0], shapes.ENVIRONMENT_IDENTIFIED),
                (shapes.lock_id, WORLD.lock, shapes.LOCK)):
            first = identify(good)
            self.assertEqual(identify(dict(reversed(list(good.items())))), first)
            for field in fields:
                value = good[field]
                changed = ([*value, "0" * 64] if isinstance(value, list) else {**value, "other": 1}
                           if isinstance(value, dict) else value + "x")
                with self.subTest(field):
                    self.assertNotEqual(identify({**good, field: changed}), first)
        manifest = WORLD.environments[0]
        self.assertEqual(shapes.environment_id({**manifest, "machine": "8" * 64}),
                         shapes.environment_id(manifest))


class IdentityRecords(unittest.TestCase):
    def test_each_go_ahead_needs_a_record_of_exactly_the_plans_machines(self):
        first = {"go_ahead_sha256": "a" * 64, "identities": {"m1": "0" * 32}}
        second = {**first, "go_ahead_sha256": "b" * 64}
        self.assertEqual(shapes.identities([first, second], ["a" * 64, "b" * 64], ["m1"]), {"m1": "0" * 32})
        for records, hashes, machines in (
                ([], [], ["m1"]),
                ([first], ["a" * 64, "b" * 64], ["m1"]),
                ([first], ["a" * 64], ["m1", "m2"]),
                ([first], ["a" * 64], ["m2"]),
                ([first, {**second, "identities": {"m1": "1" * 32}}], ["a" * 64], ["m1"])):
            with self.subTest(records=records, machines=machines), self.assertRaises(Refused):
                shapes.identities(records, hashes, machines)


if __name__ == "__main__":
    unittest.main()
