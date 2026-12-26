#!/usr/bin/env python3
"""The names the verdicts read, on planted records of both arms, and against the driver."""

from __future__ import annotations

import hashlib
import json
import re
import unittest
from pathlib import Path

import write_conform as conform
from test_write_hypothesis import record as arm_b
from test_write_rows import BULK_CELL, measured, planted

DRIVER = Path(__file__).resolve().parents[1] / "graxbench" / "src" / "paired"


def complete(engine):
    """A planted record with every name a measuring run of the arm holds, in the driver's form."""
    made = arm_b() if engine == "rocksdb" else planted(engine, BULK_CELL)
    nulls = (
        "end", "store_mark", "commit_interval", "end_memory_at", "pressure", "byte_window",
        "byte_notes", "quiescence", "persist",
    )
    made.update(dict.fromkeys(nulls))
    made.update(
        runs=3, scope="tuning", build_flags="", binary_sha256="e" * 64, base_commits=1,
        settings=[{"name": "cache", "value": {"configured": 1}}],
        environment={"os": "linux", "arch": "x86_64", "kernel": None},
        warm_up={"seed": 1, "count": 1, "distribution": "uniform"},
        agreed={"repetitions": 3, "expected_minutes": 1, "disk_bytes": 1, "stop_conditions": []},
    )
    made["filter"]["launcher_sha256"] = None
    made["cell"]["settings"] = dict.fromkeys(conform.NAMES[("cell", "settings")], 1)
    stated = made["cell"]["input"]
    stated.update(edges=BULK_CELL.edges, nodes_per_commit=1, edges_per_commit=1)
    made["base_check"] = {
        "arm": engine, "session": "s", "repetition": 0, "expected_sha256": "f" * 64,
        "when": "before the run",
        "base": {"state": {}, "commits": 1},
        "loaded_with": {"settings": made["cell"]["settings"], "input": stated},
        "store": {"root": 1, "mark": "a" * 64},
    }
    made = json.loads(json.dumps(made))
    for phase in made["phases"]:
        phase.update(details=None, pressure=None)
    if engine == "redb":
        made["engine_records"] = made["engine_log_sha256"] = None
    else:
        records = made["engine_records"]
        records.update(max_background_jobs=2, max_background_flushes=1,
                       max_background_compactions=1)
        for family in records["families"]:
            family.update(compression="lz4", bottommost_compression="zstd",
                          compaction_style="level", prefix_extractor="none",
                          table_compressions=[])
    none = {"state": "inapplicable", "reason": "not this engine's"}
    of_engine = measured(1) if engine == "rocksdb" else none
    for name in conform.RUN_MEASURED:
        made["figures"].setdefault(name, measured(1))
    for name in conform.RUN_OF_ENGINE:
        made["figures"][name] = of_engine
    return applied(made)


def applied(made):
    """The figures of the phases and clocks as the driver states them for the cell's commits."""
    at, commits = made["cell"]["input"]["loaded"], 0
    engine = made["build"]["engine"]
    none = {"state": "inapplicable", "reason": "none"}
    asked = [p for p in made["cell"]["phases"] if p["kind"] == "apply"]
    for cell, phase in zip(asked, [p for p in made["phases"] if p["kind"] == "apply"]):
        count = -(-(cell["end"] - at) // cell["edges_per_commit"])
        at, commits = cell["end"], commits + count
        for names, holds in (
            (conform.APPLY_MEASURED, count > 0),
            (conform.TENTHS, count >= 10),
            (conform.APPLY_OF_ENGINE, engine == "rocksdb"),
        ):
            phase["figures"].update({name: dict(measured(1) if holds else none) for name in names})
    for name in ("foreground_nanos", "end_to_end_nanos"):
        made["figures"][name] = measured(1) if commits else dict(none)
    return made


def empty_phase(made, first):
    """Adds an `apply` phase of no edge, before the cell's own or as the only one."""
    loaded = made["cell"]["input"]["loaded"]
    asked = {**made["cell"]["phases"][0], "end": loaded}
    phase = {**made["phases"][0], "figures": {}}
    made["cell"]["phases"] = [asked] + (made["cell"]["phases"] if first else [])
    made["phases"] = [phase] + (made["phases"] if first else [])
    return applied(made)


def faults(made, **kwargs):
    return conform.record_faults(json.dumps(made), **kwargs)


def apply_of(made):
    return next(phase for phase in made["phases"] if phase["kind"] == "apply")["figures"]


class Records(unittest.TestCase):
    def test_both_arms_hold_every_name(self):
        for engine in ("redb", "rocksdb"):
            self.assertEqual(faults(complete(engine)), [])

    def test_a_cell_that_is_not_judged_is_read(self):
        made = complete("rocksdb")
        made["cell"]["input"]["loaded"] = 7
        self.assertEqual(faults(made), [])

    def renamed(self, at, name):
        """A record with `name` renamed where `at` finds it is faulted."""
        for engine in ("redb", "rocksdb"):
            made = complete(engine)
            holder = at(made)
            holder[f"{name}_renamed"] = holder.pop(name)
            self.assertNotEqual(faults(made), [], f"{engine}: {name}")

    def test_a_renamed_name_fails(self):
        for path, names in conform.NAMES.items():
            self.assertTrue(list(conform.holders(complete("rocksdb"), path, "")), path)
            for name in names:
                for engine in ("redb", "rocksdb"):
                    made = complete(engine)
                    for holder, _ in list(conform.holders(made, path, ""))[:1]:
                        holder[f"{name}_renamed"] = holder.pop(name)
                        self.assertNotEqual(faults(made), [], f"{engine}: {path} {name}")
        for name in conform.APPLY:
            self.renamed(
                lambda made: next(p for p in made["cell"]["phases"] if p["kind"] == "apply"), name
            )
        for name in (*conform.RUN_MEASURED, *conform.RUN_OF_ENGINE):
            self.renamed(lambda made: made["figures"], name)
        for name in (*conform.APPLY_MEASURED, *conform.APPLY_OF_ENGINE, *conform.TENTHS):
            self.renamed(apply_of, name)

    def test_the_device_s_counter_is_as_the_cell_waits(self):
        left = {"state": "inapplicable", "reason": "read by the runner"}
        for engine in ("redb", "rocksdb"):
            made = complete(engine)
            made["figures"][conform.DEVICE] = left
            self.assertNotEqual(faults(made), [], engine)
            made["cell"]["disk_waits"] = False
            made["filter"]["installed"] = True
            self.assertEqual(faults(made), [], engine)
            made["figures"][conform.DEVICE] = measured(1)
            self.assertNotEqual(faults(made), [], engine)
            del made["figures"][conform.DEVICE]
            self.assertNotEqual(faults(made), [], engine)

    def test_an_empty_phase_has_no_latency_and_no_tenth(self):
        for engine in ("redb", "rocksdb"):
            for first in (False, True):
                made = empty_phase(complete(engine), first)
                self.assertEqual(faults(made), [], f"{engine} {first}")
                made["phases"][0]["figures"]["commit_p50_nanos"] = measured(1)
                self.assertNotEqual(faults(made), [])
            # A run of no commit has no clock of them, and one of some commit has.
            for first, wrong in ((False, measured(1)), (True, {"state": "inapplicable",
                                                             "reason": "none"})):
                made = empty_phase(complete(engine), first)
                made["figures"]["foreground_nanos"] = wrong
                self.assertNotEqual(faults(made), [], f"{engine} {first}")
        made = complete("redb")
        made["cell"]["phases"][0]["edges_per_commit"] = (
            made["cell"]["phases"][0]["end"] - made["cell"]["input"]["loaded"]
        )
        self.assertEqual(faults(applied(made)), [])
        apply_of(made)["tenth_01_edges"] = measured(1)
        self.assertNotEqual(faults(made), [])

    def test_a_figure_s_state_and_reason(self):
        for figure in (
            {"state": "partial", "value": 1},
            {"state": "partial", "value": 1, "reason": "part"},
            {"state": "inapplicable"},
            {"state": "inapplicable", "reason": ""},
            {"state": "measured", "value": -1},
            {"state": "measured", "value": 1, "reason": "no"},
        ):
            for at, name in ((apply_of, "tenth_01_edges"), (lambda m: m["figures"], "another")):
                made = complete("rocksdb")
                at(made)[name] = figure
                self.assertNotEqual(faults(made), [], f"{name}: {figure}")
        made = complete("rocksdb")
        made["figures"]["accounting_x"] = {"state": "partial", "value": 1, "reason": "part"}
        self.assertEqual(faults(made), [])
        made = complete("redb")
        made["figures"]["engine_flushed_bytes"] = measured(1)
        self.assertNotEqual(faults(made), [])

    def test_the_base_of_a_stream_is_stated(self):
        for engine in ("redb", "rocksdb"):
            for name in ("base", "loaded_with", "store"):
                made = complete(engine)
                made["base_check"][name] = None
                self.assertNotEqual(faults(made), [], name)
                del made["base_check"][name]
                self.assertNotEqual(faults(made), [], name)

    def test_a_maintain_run_s_flush_fault_says_it_is_out_of_scope(self):
        made = complete("rocksdb")
        flushed = made["engine_records"]["flushed"]
        flushed.append({**flushed[0], "cause": "requested", "reason": "Manual Compaction"})
        made["engine_records"]["flush_jobs"]["requested"] = 1
        self.assertNotIn("out of this check's scope", "; ".join(faults(made)))
        made["cell"]["phases"].append({"kind": "maintain"})
        made["phases"].append(
            {"kind": "maintain", "version": 1, "details": None, "figures": {}, "pressure": None}
        )
        found = "; ".join(faults(made))
        self.assertRegex(found, "Manual Compaction; .* out of this check's scope")

    def test_a_flush_fault_does_not_hide_a_figure(self):
        made = complete("rocksdb")
        made["engine_records"]["flushed"][0]["reason"] = "another"
        del made["figures"]["foreground_nanos"]
        found = "; ".join(faults(made))
        self.assertRegex(found, "another")
        self.assertRegex(found, "foreground_nanos")

    def test_a_figure_that_the_arm_must_measure(self):
        for name, at in (("engine_flushed_bytes", lambda made: made["figures"]),
                         ("backlog_level0_files", apply_of)):
            made = complete("rocksdb")
            at(made)[name] = {"state": "inapplicable", "reason": "none"}
            self.assertNotEqual(faults(made), [], name)
        made = complete("redb")
        made["figures"]["foreground_nanos"] = {"state": "failed", "reason": "no clock"}
        self.assertNotEqual(faults(made), [])

    def test_a_check_record_has_names_and_no_figure(self):
        made = complete("rocksdb")
        made.update(mode="check", host=None, filter=None, agreed=None, figures={})
        made["build"]["debug"] = True
        self.assertEqual(faults(made, figures=False), [])
        self.assertNotEqual(faults(made), [])
        del made["engine_records"]
        self.assertNotEqual(faults(made, figures=False), [])
        # Such a run need be given neither the two commits nor a place for the log.
        made.update(commits=None, engine_records=None, engine_log_sha256=None)
        self.assertEqual(faults(made, figures=False), [])
        made.update(mode="measure")
        self.assertNotEqual(faults(made), [])


def step(run_sha256, engine):
    made = complete(engine)
    kept = ("scope", "repetition", "cell", "build", "binary_sha256", "driver_source_sha256",
            "host", "settings")
    return {
        **{name: made[name] for name in kept},
        "version": 1,
        "mode": "measure",
        "run_record_sha256": run_sha256,
        "store_mark": "m",
        "session": "s",
        "end": {"state": "completed"},
        "quiescence": None,
        "byte_window": None,
        "engine_log_sha256": "a" * 64 if engine == "rocksdb" else None,
        "figures": {name: measured(1) for name in conform.STEP_MEASURED},
    }


class Compactions(unittest.TestCase):
    def test_a_check_mode_step_has_no_figure(self):
        run = "c" * 64
        for engine in ("redb", "rocksdb"):
            made = {**step(run, engine), "mode": "check", "figures": {}, "engine_log_sha256": None}
            text = json.dumps(made)
            self.assertEqual(conform.compaction_faults(text, {run: engine}, False), [])
            self.assertNotEqual(conform.compaction_faults(text, {run: engine}), [])
            made["figures"] = {"process_written_bytes": measured(1)}
            found = conform.compaction_faults(json.dumps(made), {run: engine}, False)
            self.assertNotEqual(found, [])

    def test_the_cell_is_read_as_the_run_s_is(self):
        run = "c" * 64
        for engine in ("redb", "rocksdb"):
            for path, names in conform.STEP_NAMES.items():
                for name in names if path[:1] == ("cell",) else ():
                    made = step(run, engine)
                    del next(conform.holders(made, path, ""))[0][name]
                    found = conform.compaction_faults(json.dumps(made), {run: engine})
                    self.assertNotEqual(found, [], f"{engine}: {path} {name}")
            for name in conform.APPLY:
                made = step(run, engine)
                del made["cell"]["phases"][0][name]
                found = conform.compaction_faults(json.dumps(made), {run: engine})
                self.assertNotEqual(found, [], f"{engine}: {name}")

    def test_both_arms_and_a_renamed_name(self):
        run = hashlib.sha256(b"a run").hexdigest()
        for engine in ("redb", "rocksdb"):
            made = step(run, engine)
            self.assertEqual(conform.compaction_faults(json.dumps(made), {run: engine}), [])
            for at, name in [(None, name) for name in made] + [
                ("figures", name) for name in conform.STEP_MEASURED
            ]:
                made = step(run, engine)
                holder = made[at] if at else made
                holder[f"{name}_renamed"] = holder.pop(name)
                found = conform.compaction_faults(json.dumps(made), {run: engine})
                self.assertNotEqual(found, [], f"{engine}: {name}")

    def test_a_step_of_another_run_or_one_that_failed(self):
        made = step("b" * 64, "redb")
        self.assertNotEqual(conform.compaction_faults(json.dumps(made), {}), [])
        made["end"] = {"state": "failed"}
        self.assertNotEqual(
            conform.compaction_faults(json.dumps(made), {"b" * 64: "redb"}), []
        )


def rust(file, opening):
    """The lines of a definition in the driver's source, comments left out."""
    lines = (line.strip() for line in (DRIVER / file).read_text().splitlines())
    text = "\n".join(line for line in lines if not line.startswith("//"))
    start = text.index(opening)
    end = "];\n" if opening.startswith("const ") else "}"
    return text[start : text.index(end, start)].splitlines()


def fields(file, opening, also=()):
    """`{name: type}` of what a struct or a variant always writes, and of `also`."""
    found, skipped = {}, False
    for line in rust(file, opening)[1:]:
        skipped = skipped or (line.startswith("#[") and "skip_serializing" in line)
        field = re.match(r"(?:pub(?:\([a-z]+\))? )?(\w+): (.+),$", line)
        if field:
            if not skipped or field[1] in also:
                found[field[1]] = field[2]
            skipped = False
    return found


def is_of(value, kind) -> bool:
    """Whether a planted value has the JSON form of a Rust type; other types are not looked at."""
    if kind.startswith("Option<"):
        return value is None or is_of(value, kind[7:-1])
    if kind.startswith("Vec<"):
        return isinstance(value, list) and all(is_of(item, kind[4:-1]) for item in value)
    if kind in ("u8", "u32", "u64", "usize", "i64"):
        return type(value) is int
    forms = {"String": str, "bool": bool, "Figures": dict, "BTreeSet<String>": list}
    return isinstance(value, forms.get(kind, object))


STRUCTS = {
    (): ("record.rs", "Record"),
    ("build",): ("record.rs", "Build"),
    ("commits",): ("record.rs", "Commits"),
    ("environment",): ("record.rs", "Environment"),
    ("filter",): ("record.rs", "Filter"),
    ("agreed",): ("record.rs", "Agreed"),
    ("warm_up",): ("record.rs", "WarmUp"),
    ("base_check",): ("record.rs", "BaseCheck"),
    ("base_check", "base"): ("second/interval.rs", "Base"),
    ("base_check", "loaded_with"): ("record.rs", "LoadedWith"),
    ("base_check", "loaded_with", "settings"): ("settings.rs", "Requested"),
    ("base_check", "loaded_with", "input"): ("drive.rs", "Input"),
    ("base_check", "store"): ("record.rs", "StoreSeen"),
    ("phases", "*"): ("record.rs", "PhaseRecord"),
    ("host",): ("identity.rs", "Host"),
    ("settings", "*"): ("settings.rs", "SettingRecord"),
    ("cell",): ("gate.rs", "Cell"),
    ("cell", "input"): ("drive.rs", "Input"),
    ("cell", "settings"): ("settings.rs", "Requested"),
    ("engine_records",): ("engine_records.rs", "EngineRecords"),
    ("engine_records", "families", "*"): ("engine_records.rs", "Family"),
    ("engine_records", "flushed", "*"): ("engine_records.rs", "Flushed"),
}


class Driver(unittest.TestCase):
    """A measuring run is not made here, so its names and forms are held to the source."""

    def test_the_names_and_the_planted_record_are_the_driver_s_shape(self):
        # A phase asked of a cell is an enum's variant, held below.
        self.assertEqual({*STRUCTS, ("cell", "phases", "*")}, set(conform.NAMES))
        for path, (file, struct) in STRUCTS.items():
            stream = ("base", "loaded_with", "store") if struct == "BaseCheck" else ()
            found = fields(file, f"pub struct {struct} {{", stream)
            self.assertEqual(sorted(found), sorted(conform.NAMES[path]), struct)
            for engine in ("redb", "rocksdb"):
                for holder, _ in conform.holders(complete(engine), path, ""):
                    self.assertEqual(sorted(holder), sorted(found), struct)
                    for name, kind in found.items():
                        self.assertTrue(is_of(holder[name], kind), f"{engine}: {struct}.{name}")
        step_of = fields("compaction.rs", "pub struct CompactionRecord {")
        self.assertEqual(sorted(step_of), sorted(conform.STEP))
        self.assertEqual(sorted(fields("drive.rs", "Apply {")), sorted(conform.APPLY))

    def test_what_the_collector_reads_of_a_step_is_what_the_driver_writes(self):
        source = (DRIVER / "compaction.rs").read_text()
        for said in ('("engine log",', "the engine's log was not kept: ", 'push(".started")',
                     "publish(&run_record_sha256, Path::new(&started)"):
            self.assertIn(said, source)

    def test_every_figure_name_is_in_the_list_that_defines_it(self):
        lists = {
            ("record.rs", "CLOCK_FIGURES"): ("foreground_nanos", "end_to_end_nanos"),
            ("record.rs", "BACKLOG_FIGURES"): conform.APPLY_OF_ENGINE,
            ("record.rs", "TENTHS"): conform.TENTHS,
            ("disk.rs", "COUNTERS"): (
                "process_written_bytes", "device_written_bytes", "process_wchar_bytes"
            ),
            ("disk.rs", "DEVICE"): (conform.DEVICE,),
            ("disk.rs", "OTHERS"): ("applied_edges", "store_grown_bytes"),
            ("disk.rs", "ENGINE"): conform.write_flags.CLASSES,
            ("memory.rs", "STATUS"): ("peak_resident_bytes",),
            ("quiesce.rs", "FIGURES"): ("quiescence_window_nanos",),
            ("latency.rs", "COMMIT_FIGURES"): conform.APPLY_MEASURED,
        }
        for (file, name), wanted in lists.items():
            listed = re.findall(r'"([^"]*)"', "".join(rust(file, f"const {name}:")))
            self.assertEqual(sorted(set(wanted) - set(listed)), [], name)
        self.assertEqual(
            {name for wanted in lists.values() for name in wanted},
            {
                *conform.RUN_MEASURED, *conform.RUN_OF_ENGINE, *conform.APPLY_MEASURED,
                *conform.APPLY_OF_ENGINE, *conform.TENTHS, *conform.STEP_MEASURED,
            },
        )


if __name__ == "__main__":
    unittest.main()
