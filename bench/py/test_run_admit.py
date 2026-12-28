"""`python3 -B -m unittest discover -s bench/py -t bench/py -p 'test_run_*.py'`"""

import json
import os
import re
import tempfile
import unittest

import run_admit
import run_shapes as shapes
import run_stub
from run_attempts import Refused

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "admission.json")


class Case(unittest.TestCase):
    def folder(self):
        made = tempfile.TemporaryDirectory()
        self.addCleanup(made.cleanup)
        return made.name

    def admit(self, world):
        return run_admit.admit(run_admit.load(world.write(self.folder())))["attempts"]

    def reasons(self, world, cell, engine="rocksdb", repetition=0):
        wanted = f":{cell}:{engine}:{repetition}"
        for entry in self.admit(world):
            if entry["id"] and entry["id"].endswith(wanted):
                return entry["reasons"]
        self.fail(f"no attempt of {cell}")


class Faults(Case):
    def test_each_planted_fault_gives_its_reasons_and_no_other(self):
        for name, (_, expected) in run_stub.FAULTS.items():
            with self.subTest(name):
                world = run_stub.World()
                made = run_stub.plant_in(world, name)
                self.assertEqual(self.reasons(world, name, made["engine"], made["repetition"]), sorted(expected))

    def test_a_record_no_attempt_names_is_listed(self):
        world = run_stub.World()
        run_stub.plant_in(world, "orphan")
        entries = [entry for entry in self.admit(world) if entry["engine"] == "rocksdb"]
        self.assertEqual([(entry["id"] is None, entry["reasons"]) for entry in entries],
                         [(True, [shapes.NO_ATTEMPT]), (False, [])])

    def test_both_arms_of_an_unequal_pair_are_invalid_except_in_tuning(self):
        for profile in ("tuning", "holdout", "gated"):
            with self.subTest(profile):
                world = run_stub.World(profile)
                run_stub.plant_in(world, "pair-memory")
                found = [set(entry["reasons"]) & set(shapes.PAIR.values()) for entry in self.admit(world)]
                expected = set() if profile == "tuning" else {
                    shapes.PAIR["cell"], shapes.PAIR["total ceiling"], shapes.PAIR["memory limit"]}
                self.assertEqual(found, [expected, expected])

    def test_arms_under_separate_go_aheads_are_compared(self):
        for fault, key in (("pair-driver", "driver source"), ("pair-commits", "commits"), ("pair-input", "cell")):
            with self.subTest(fault):
                world = run_stub.World("holdout")
                run_stub.plant_in(world, fault)
                first, second = self.admit(world)
                self.assertNotEqual(first["id"].split(":")[0], second["id"].split(":")[0])
                self.assertIn(shapes.PAIR[key], first["reasons"])
                self.assertIn(shapes.PAIR[key], second["reasons"])

    def test_an_excluded_attempt_is_not_compared_with_the_other_arm(self):
        world = run_stub.World()
        world.run("c")
        world.run("c", "redb", stated=run_stub.cell("c", total_ceiling_bytes=1 << 31)).update(
            end_state="killed", decision={"cause": "harness fault", "evidence": "e", "figures_seen": "none"})
        # Not held to the excluded run's settings, and left without a run to compare its rows with.
        self.assertEqual(self.reasons(world, "c"), [shapes.NO_PARITY])

    def test_the_lock_refuses_gated_runs_only(self):
        for profile in ("tuning", "holdout", "gated"):
            for locked in (True, False):
                with self.subTest(profile=profile, locked=locked):
                    world = run_stub.World(profile)
                    made = world.run("c")
                    if not locked:
                        world.lock = None
                    expected = [shapes.NO_LOCK] if profile == "gated" and not locked else []
                    self.assertEqual(self.reasons(world, "c"), expected)
                    made["stamp"].update(lock=None, started_at="2025-01-01T00:00:00Z")
                    if profile == "gated" and locked:
                        expected = sorted([shapes.OTHER_LOCK, shapes.BEFORE_LOCK])
                    self.assertEqual(self.reasons(world, "c"), expected)

    def test_a_run_that_starts_as_the_lock_is_made_is_covered(self):
        world = run_stub.World()
        world.run("c")["stamp"]["started_at"] = world.lock["locked_at"]
        self.assertEqual(self.reasons(world, "c"), [])

    def test_a_replacement_machine_of_one_environment_qualifies(self):
        world = run_stub.World()
        world.environments.append(run_stub.environment(machine="8" * 64))
        world.run("c")["record"]["host"]["machine"] = "8" * 64
        self.assertEqual(self.reasons(world, "c"), [])

    def planted(self, change, expected, engine="rocksdb", disk_waits=True):
        world = run_stub.World()
        made = world.run("c", engine, stated=run_stub.cell("c", disk_waits))
        change(world, made)
        self.assertEqual(self.reasons(world, "c", engine), sorted(expected))

    def test_each_setting_is_held_to_what_the_engine_can_show(self):
        def store_cache(world, made):
            made["record"]["settings"][0]["value"] = {"observed": 1}

        def not_a_whole_number(world, made):
            made["record"]["settings"][0]["value"] = {"observed": float(run_stub.SETTINGS["store_cache_bytes"])}

        def repeated(world, made):
            made["record"]["settings"].append(made["record"]["settings"][0])

        def configured_on_redb(world, made):
            made["record"]["settings"][2]["value"] = {"configured": 25}

        for change, engine in ((store_cache, "rocksdb"), (not_a_whole_number, "rocksdb"), (repeated, "rocksdb"),
                               (configured_on_redb, "redb")):
            with self.subTest(change.__name__):
                self.planted(change, [shapes.SETTINGS_UNLIKE], engine)

    def test_only_a_paired_driver_artifact_qualifies_a_run(self):
        self.planted(lambda world, made: world.artifacts[0].update(program="read-back"), [shapes.NO_ARTIFACT])

    def test_another_machine_s_environment_does_not_qualify(self):
        def change(world, made):
            other = run_stub.environment(name="m2")
            world.environments.append(other)
            world.lock["environments"].append(shapes.environment_id(other))
            made["stamp"].update(environment=shapes.environment_id(other), lock=shapes.lock_id(world.lock))

        self.planted(change, [shapes.ENVIRONMENT_UNKNOWN])

    def test_system_and_architecture_are_the_environment_s(self):
        for key in ("os", "arch"):
            with self.subTest(key):
                self.planted(lambda world, made: made["record"]["environment"].update({key: "other"}),
                             [shapes.OTHER_SYSTEM])

    def test_a_proof_from_another_machine_proves_nothing(self):
        self.planted(lambda world, made: world.proofs[0].update(machine="8" * 64), [shapes.NO_PROOF],
                     disk_waits=False)

    def test_values_that_only_look_right_are_refused(self):
        for path, value, reason in (
                ("persist", "  ", shapes.NO_PERSIST),
                ("filter", {"installed": False, "launcher_sha256": "e" * 64}, shapes.FILTER_STATE),
                ("agreed", {**run_stub.TERMS, "disk_bytes": 1000.0}, shapes.TERMS)):
            with self.subTest(path):
                self.planted(lambda world, made: made["record"].update({path: value}), [reason])

    def test_a_name_that_is_not_unicode_makes_the_record_unreadable(self):
        self.planted(lambda world, made: made["record"]["cell"].update(name="\ud800"), [shapes.UNREADABLE])

    def test_a_redb_run_is_valid(self):
        world = run_stub.World()
        world.run("c", "redb")
        self.assertEqual(self.reasons(world, "c", "redb"), [])

    def test_a_wrongly_typed_record_is_unreadable_and_does_not_stop_the_command(self):
        for field, value in (("repetition", "0"), ("cell", None), ("settings", [1]), ("build", {})):
            with self.subTest(field):
                world = run_stub.World()
                world.run("c")["record"][field] = value
                self.assertEqual(self.reasons(world, "c"), [shapes.UNREADABLE])


class Stopped(Case):
    """A set that cannot be trusted gives no result."""

    def refused(self, change=lambda world: None, after=lambda folder: None):
        world = run_stub.World()
        world.run("c")
        change(world)
        folder = self.folder()
        set_file, result = world.write(folder), os.path.join(folder, "result.json")
        after(folder)
        self.assertEqual(run_admit.main([set_file, result]), 1)
        self.assertFalse(os.path.exists(result))
        with self.assertRaises(Refused) as caught:
            run_admit.load(set_file)
        return str(caught.exception)

    def edit(self, name, change):
        def after(folder):
            path = os.path.join(folder, name)
            with open(path, encoding="utf-8") as found:
                text = found.read()
            with open(path, "w", encoding="utf-8") as out:
                out.write(change(text))

        return after

    def test_damaged_or_differing_inputs(self):
        for name, change in (
                ("set.json", lambda text: text.replace('"lists"', '"other"')),
                ("plan.json", lambda text: "{"),
                ("attempts.jsonl", lambda text: text[:-1]),
                ("lists/c.rocksdb.json", lambda text: text.replace('"finished"', '"crashed"')),
                ("inputs/artifact-000.json", lambda text: text.replace('"debug"', '"other"')),
                ("inputs/go-ahead-000.json", lambda text: "[]"),
                ("lock.json", lambda text: text.replace("2026-01-01T00", "2026-13-01T00"))):
            with self.subTest(name):
                self.refused(after=self.edit(name, change))

    def stepped(self, record=True, marker="run", started=True, extra=None, **said):
        """One finished run, with what its step left and what the runner said of it."""
        world = run_stub.World()
        made = world.run("c")
        if not record:
            made["compaction"] = None
            made["observed"].update(step_started=started, **said)
        folder = self.folder()
        set_file = world.write(folder)
        kept, records = os.path.join(folder, "compactions"), os.path.join(folder, "records")
        sha256 = next(name for name in os.listdir(records) if self.engine_of(records, name) == "rocksdb")
        name = sha256 + ".json"
        if marker:
            with open(os.path.join(kept, name + ".started"), "w") as out:
                out.write({"run": sha256, "other": "0" * 64}.get(marker, marker))
        if extra:
            extra(kept, name, sha256)
        entries = run_admit.admit(run_admit.load(set_file))["attempts"]
        [entry] = [entry for entry in entries if entry["engine"] == "rocksdb"]
        return entry["step"], entry["reasons"]

    def test_what_a_writer_had_not_named_is_not_read(self):
        def half_written(kept, name, sha256):
            top = os.path.dirname(kept)
            for part in ("compactions", "observations", "stamps", "records", "parity", "sides"):
                if os.path.isdir(os.path.join(top, part)):
                    for data, left in ((b"", "dead.part"), (b"{", "torn.json.started.part")):
                        with open(os.path.join(top, part, left), "wb") as out:
                            out.write(data)

        self.assertEqual(self.stepped(extra=half_written), ("completed", []))

    def test_two_copies_of_an_observation_are_one_by_what_they_state(self):
        def copied(change):
            def extra(kept, name, sha256):
                folder = os.path.join(os.path.dirname(kept), "observations")
                for found in os.listdir(folder):
                    with open(os.path.join(folder, found)) as source:
                        text = source.read()
                    with open(os.path.join(folder, "copy-of-" + found), "w") as out:
                        out.write(change(text))

            return extra

        for change in (lambda text: text + " ", lambda text: json.dumps(json.loads(text), indent=1)):
            self.assertEqual(self.stepped(extra=copied(change)), ("completed", []))
        for change in (lambda text: json.dumps(dict(json.loads(text), disturbances=["other"])),
                       lambda text: json.dumps(dict(json.loads(text), exit_code=1))):
            with self.assertRaisesRegex(Refused, "two observations"):
                self.stepped(extra=copied(change))

    def engine_of(self, records, name):
        with open(os.path.join(records, name)) as found:
            return json.load(found)["build"]["engine"]

    def test_a_marker_of_a_steps_start_is_held_to_its_record_and_its_run(self):
        self.assertEqual(self.stepped(), ("completed", []))
        for said, change in (
                ("of no record", {"marker": "other"}),
                ("of no record", {"record": False, "marker": "other"}),
                ("not of its record's run", {"extra": self.beside_another_runs}),
                ("contradicts itself", {"extra": self.second_marker})):
            with self.subTest(said=said, change=change), self.assertRaisesRegex(Refused, said):
                self.stepped(**change)

    def beside_another_runs(self, kept, name, sha256):
        """The marker names another run of the set than its record does."""
        records = os.path.join(os.path.dirname(kept), "records")
        [other, *_] = [found for found in os.listdir(records) if found != sha256]
        with open(os.path.join(kept, name + ".started"), "w") as out:
            out.write(other)

    def second_marker(self, kept, name, sha256):
        with open(os.path.join(kept, "again.json.started"), "w") as out:
            out.write(sha256)

    def test_a_step_that_left_only_its_marker_failed_and_was_started(self):
        self.assertEqual(self.stepped(record=False), ("failed", []))
        self.assertEqual(self.stepped(record=False, marker=None, started=False), ("missing", []))
        # Started, with neither file and no record named: it began and did not finish.
        unnamed = self.stepped(record=False, marker=None, end_dump_step_sha256=None)
        self.assertEqual(unnamed, ("failed", []))
        # One that the observation names a record of is a record the set lacks.
        self.assertEqual(
            self.stepped(record=False, marker=None, end_dump_step_sha256="1" * 64),
            ("missing", [shapes.STEP_NOT_IN_SET]))
        self.assertEqual(self.stepped(record=False, started=False), ("failed", [shapes.STEP_NOT_STARTED]))

    def test_two_copies_of_a_steps_record_are_one_only_byte_for_byte(self):
        def copied(prefix, tail):
            def extra(kept, name, sha256):
                with open(os.path.join(kept, name), "rb") as found:
                    data = found.read()
                with open(os.path.join(kept, prefix + name), "wb") as out:
                    out.write(data + tail)

            return extra

        self.assertEqual(self.stepped(extra=copied("0-", b"")), ("completed", []))
        for prefix in ("0-", "z-"):  # whichever sorts first
            with self.subTest(prefix=prefix), self.assertRaisesRegex(Refused, "two compaction records"):
                self.stepped(extra=copied(prefix, b" "))

    def test_a_redb_run_is_admitted_only_with_its_close_checked(self):
        for said, reasons in ((True, []), (False, [shapes.CLOSE_UNCHECKED]), (None, [shapes.CLOSE_UNCHECKED])):
            with self.subTest(said=said):
                world = run_stub.World()
                made = world.run("c", "redb")
                made["observed"]["close_checked"] = said
                found = [entry for entry in self.admit(world) if entry["engine"] == "redb"]
                self.assertEqual([entry["reasons"] for entry in found], [reasons])

    def test_a_list_of_a_case_with_no_record(self):
        def after(folder):
            with open(os.path.join(folder, "lists", "d.redb.json"), "w", encoding="utf-8") as out:
                json.dump({"cell": "d", "engine": "redb",
                           "attempts": [{"id": "x", "end_state": "finished", "decision": None}]}, out)

        self.assertIn("differ", self.refused(after=after))

    def test_an_identity_record_that_is_missing_or_does_not_match(self):
        other = "1" * 32
        for name, change in (
                ("another go-ahead", lambda text: re.sub("[0-9a-f]{64}", "0" * 64, text)),
                ("another file", lambda text: text.replace(run_stub.IDENTITY, other)),
                ("other machines", lambda text: text.replace('"m1"', '"m2"'))):
            with self.subTest(name):
                self.refused(after=self.edit("inputs/identity-000.json", change))

        def none(folder):
            self.edit("set.json", lambda text: text.replace('"inputs/identity-000.json"', ""))(folder)

        self.assertIn("identity record", self.refused(after=none))

    def test_a_paired_driver_that_is_no_release_build(self):
        for field in ("debug", "fault_injection"):
            with self.subTest(field):
                self.assertIn("paired-driver", self.refused(lambda world: world.artifacts[0].update({field: True})))

    def test_a_stamp_of_no_attempt_and_a_list_of_no_engine(self):
        for name, value in (("stamps/extra.json", {"attempt": "x", "environment": "a" * 64, "lock": None,
                                                   "started_at": "2026-01-01T00:00:00Z", "memory_max_bytes": 1,
                                                   "swap_max_bytes": 0}),
                            ("lists/c.other.json", {}), ("lists/rocksdb.json", {})):
            def after(folder):
                with open(os.path.join(folder, name), "w", encoding="utf-8") as out:
                    json.dump(value, out)

            with self.subTest(name):
                self.refused(after=after)

    def test_two_stamps_for_one_attempt(self):
        def after(folder):
            stamps = os.path.join(folder, "stamps")
            with open(os.path.join(stamps, os.listdir(stamps)[0]), encoding="utf-8") as found:
                stamp = json.load(found)
            with open(os.path.join(stamps, "second.json"), "w", encoding="utf-8") as out:
                json.dump({**stamp, "swap_max_bytes": 1}, out)

        self.assertIn("two stamps", self.refused(after=after))


class Result(Case):
    def test_the_stub_set_shows_every_reason_and_equals_the_fixture(self):
        folder = self.folder()
        set_file, result = run_stub.build(os.path.join(folder, "set")), os.path.join(folder, "result.json")
        self.assertEqual(run_admit.main([set_file, result]), 0)
        with open(result, encoding="utf-8") as found, open(FIXTURE, encoding="utf-8") as expected:
            text = found.read()
            self.assertEqual(text, expected.read())
        shown = {reason for entry in json.loads(text)["attempts"] for reason in entry["reasons"]}
        self.assertEqual(shown, set(shapes.REASONS) - {shapes.NO_LOCK} | {shapes.EXCLUDED + "harness fault"})

    def test_the_order_of_the_inputs_does_not_change_the_bytes(self):
        folder = self.folder()
        set_file = run_stub.build(os.path.join(folder, "set"))
        first = run_admit.render(run_admit.admit(run_admit.load(set_file)))
        with open(set_file, encoding="utf-8") as found:
            stated = json.load(found)
        with open(set_file, "w", encoding="utf-8") as out:
            json.dump({key: value[::-1] if isinstance(value, list) else value for key, value in stated.items()}, out)
        self.assertEqual(run_admit.render(run_admit.admit(run_admit.load(set_file))), first)

    def test_a_result_is_not_written_over(self):
        path = os.path.join(self.folder(), "result.json")
        run_admit.publish("first\n", path)
        with self.assertRaises(Refused):
            run_admit.publish("second\n", path)
        with open(path, encoding="utf-8") as found:
            self.assertEqual(found.read(), "first\n")
        self.assertEqual(os.listdir(os.path.dirname(path)), ["result.json"])

    def test_what_a_killed_command_left_is_not_in_the_way(self):
        path = os.path.join(self.folder(), "result.json")
        with open(path + ".part", "w", encoding="utf-8") as out:
            out.write("half")
        run_admit.publish("whole\n", path)
        with open(path, encoding="utf-8") as found:
            self.assertEqual(found.read(), "whole\n")


if __name__ == "__main__":
    unittest.main()
