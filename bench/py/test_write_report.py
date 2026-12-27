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
from unittest import mock

import test_write_hypothesis as planted_engine
import test_write_runs as planted_runs
import write_attempts as wa
import write_bytes as wb
import write_cells as wc
import write_derived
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
    "What these figures do not show",
)
FAMILIES = ("meta", "degree", "self_loop_degree", "stat_reltype_count")


def written(families=planted_engine.WRITTEN):
    # Beside the judged families a report states others, which the hypothesis passes over.
    return write_derived.Written({**families, "edges": (0, 0, 0)})


# Bytes of one planted edge record, and nodes of the planted input for each edge.
RECORD_BYTES = {"one_property": 10, "three_property": 40}
DEGREE = 20


def whole_flushes(records, cell):
    """The planted flushes of the judged families, and those of every other family written: each
    edge's rows once by the close, and the record of the open, flushed by itself."""
    rows = list(records["flushed"])
    for family in write_derived.PER_EDGE:
        key, size = write_derived.WIDTHS.get(family, (8, RECORD_BYTES[cell.payload]))
        rows.append({
            "family": family, "cause": "close", "reason": "Manual Flush", "tables": 1,
            "entries": cell.edges, "raw_key_bytes": (key + 8) * cell.edges,
            "raw_value_bytes": size * cell.edges,
        })
    rows.append({
        "family": "meta", "cause": "requested", "reason": "Manual Flush", "tables": 1,
        "entries": 1, "raw_key_bytes": 14 + 8, "raw_value_bytes": 8,
    })
    names = {*(family["name"] for family in records["families"]), *write_derived.PER_EDGE}
    return {
        "families": [{"name": name} for name in sorted(names)],
        "flushed": rows,
        "flush_jobs": {**records["flush_jobs"], "requested": 1},
    }


def dump_rows(run, point, keys):
    """`{family: (rows, key bytes, value bytes)}` of one store, with `keys` rows of each counter
    family at the end and none at the base."""
    arm, cell = run.engine, run.cell
    edges = cell.base if point == "base" else cell.end
    nodes = max(2, -(-cell.end // DEGREE))
    of_dump = write_derived.FAMILIES[: None if arm == "rocksdb" else -1]
    rows = dict.fromkeys(of_dump, (0, 0, 0))
    other = "stat_edges_created" if arm == "rocksdb" else "stat_max_degree_upper_bound"
    names = (*write_derived.META_KEYS, other)
    rows["meta"] = (14, sum(map(len, names)), 8 * 12 + 16 + len(arm))
    rows["nodes"] = (nodes, 8 * nodes, 2 * nodes)
    rows["reltype_fwd"], rows["reltype_rev"] = (8, 80, 32), (8, 32, 80)
    rows["propkey_fwd"], rows["propkey_rev"] = (4, 32, 16), (4, 16, 32)
    rows["edges"] = (edges, 8 * edges, RECORD_BYTES[cell.payload] * edges)
    for family, (key, value) in write_derived.WIDTHS.items():
        held = edges
        if family not in write_derived.PER_EDGE:
            held = keys[family] if point == "end" else 0
        rows[family] = (held, key * held, value * held)
    return rows


def denominators(run):
    """The driver's report of one run, as its cell and record make it."""
    arm, cell = run.engine, run.cell
    edges, path, grouped = cell.edges, cell.write_path, cell.edges_per_commit
    commits = -(-edges // grouped)
    ordinary = path == "ordinary"
    counters = write_derived.EDGE_COUNTERS[arm]
    rows = len(counters) + 1
    meta_puts = commits + edges * len(counters)
    value = RECORD_BYTES[cell.payload]
    # By family: keys, keys of the commits, puts.
    counts = {family: (edges, edges, edges) for family in write_derived.PER_EDGE}
    counts["meta"] = (rows, commits * rows, meta_puts)
    for family, each, keys in (
        ("degree", 2, 100),
        ("stat_reltype_count", 1, 8),
        ("self_loop_degree", 0, 100),
    ):
        written_keys = commits * min(max(each, 1) * grouped, keys)
        counts[family] = (keys, written_keys, (each * edges or written_keys) if ordinary
                          else written_keys)
    lines = [
        f"derived {arm} run write_paths {path} commits {commits}",
        f"derived {arm} run commit keys and puts are worked out from the input and none is "
        "observed; a flush observed is of the whole run, not of a write path",
    ]
    of_end = {family: keys for family, (keys, _, _) in counts.items()}
    for point in ("base", "end"):
        for family, (held, key_bytes, value_bytes) in dump_rows(run, point, of_end).items():
            lines += [
                f"{kind} {arm} {family} {point} rows {held} key_bytes {key_bytes} value_bytes "
                f"{value_bytes}"
                for kind in ("derived", "observed")
            ]
    for family, (keys, written_keys, puts) in counts.items():
        if family == "meta":
            names = commits * len("commit_seq") + edges * sum(map(len, counters))
            sizes = (len("commit_seq") + sum(map(len, counters)), 8 * rows)
            put_sizes = (names, 8 * puts)
        else:
            widths = write_derived.WIDTHS.get(family, (8, value))
            sizes = tuple(width * keys for width in widths)
            put_sizes = tuple(width * puts for width in widths)
        lines += [
            f"derived {arm} {family} run keys {keys} key_bytes {sizes[0]} value_bytes "
            f"{sizes[1]} commit_keys {written_keys} puts {puts} put_key_bytes {put_sizes[0]} "
            f"put_value_bytes {put_sizes[1]} overwrites {puts - keys}",
            f"derived {arm} {family} puts write_path {path} puts {puts} key_bytes {put_sizes[0]} "
            f"value_bytes {put_sizes[1]}",
        ]
    if arm == "redb":
        lines.append("redb run: no operation is observed, only the rows left")
    else:
        lines.append("derived rocksdb meta open_record rows 1 key_bytes 14 value_bytes 8")
        lines += [
            f"observed rocksdb {family} run flushed entries {entries} key_bytes {key} "
            f"value_bytes {size} tables {tables} (bytes held)"
            for family, (entries, key, size, tables) in write_derived._observed(run).items()
        ]
    return "".join(f"{line}\n" for line in lines)


class Set:
    """The planted evidence of every synced bulk and single-commit cell."""

    def __init__(self, factors=None, flushed=planted_engine.UNDER, unwaited=()):
        self.records, self.attempts, self.steps, self.written = {}, {}, {}, {}
        self.texts, self.started = {}, {}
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
                made["engine_records"] = whole_flushes(of_engine["engine_records"], cell)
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
            # The new attempt has the earlier one's id; nothing said of that one holds for it.
            self.started.pop(self.attempts[key].id, None)
            if cell.disk_waits:
                self.started[self.attempts[key].id] = True
                self.steps[run.sha256] = wb.Step(total // 2, total // 2)
            if engine == "rocksdb" and cell.disk_waits:
                self.written[run.sha256] = written()

    def end(self, key, state):
        """Ends an attempt otherwise, with no record, as the runner's observation says."""
        self.started[self.attempts[key].id] = False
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
                cause = "harness fault"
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
            started=dict(self.started),
        )
        proof = {identity: True for identity in MACHINES.values()}
        commits = [run.commits for run in self.records.values()]
        inputs = report.Inputs(
            evidence,
            proof,
            self.written,
            commits[0] if commits else None,
            lists=changes.get("lists", self.lists(excluded)),
        )
        found = json.dumps(admission(self))
        inputs = dataclasses.replace(inputs, admission=report.write_admission.read(found))
        return dataclasses.replace(inputs, **changes)


def environment(machine):
    return wr.hashlib.sha256(machine.encode()).hexdigest()


def admission(made, **changes):
    """The result admission gives for the planted evidence: of every attempt, invalid only where
    one left no record."""
    entries = []
    for attempt in made.attempts.values():
        reasons = []
        step = parity = None
        if attempt.record_sha256 is None:
            reasons.append("no record")
        else:
            found = made.steps.get(attempt.record_sha256)
            waits = NAMES[attempt.cell][0].disk_waits
            step = ("missing" if waits else "none") if found is None else "completed"
            if found is not None and found.failure is not None:
                step = "failed"
            parity = "dumps"
        entries.append({
            "id": attempt.id, "cell": attempt.cell, "engine": attempt.engine,
            "machine": attempt.machine, "session": attempt.session, "end_state": attempt.state,
            "record_sha256": attempt.record_sha256, "environment": environment(attempt.machine), "lock": "b" * 64,
            "step": step, "parity": parity, "reasons": reasons,
            "disposition": "invalid" if reasons else "valid",
        })
    return {
        "version": 1, "profile": "gated", "plan_sha256": "c" * 64,
        "set": {"disposition": "valid", "reasons": [], "third_runs_not_taken": []},
        "attempts": entries, **changes,
    }


def none_ran(inputs, *attempts):
    """The inputs with the runner's word that no step of these attempts started."""
    started = dict.fromkeys((attempt.id for attempt in attempts), False)
    return dataclasses.replace(inputs, evidence=dataclasses.replace(inputs.evidence, started=started))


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
            "bytes written per derived encoded put byte: not yet available",
            "growth per edge: ",
            "commit latency: commit_p50_nanos missing",
            "rate over the tenths: not yet available",
        ):
            self.assertIn(expected, text)
        self.assertNotIn("log bytes", text)
        for title in ("Cells with a pass mark", "Edges per second"):
            self.assertIn(report.WINDOWS_NOTE, section(text, title))
        self.assertIn("redb no quiet window; rocksdb quiet windows ", text)
        for limit in report.LIMITS:
            self.assertIn(f"- {limit}", section(text, "What these figures"))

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
        self.assertIn("a step is due and none is there", report.assess(made.inputs()).refusal)
        inputs = none_ran(made.inputs(), made.attempts[key()])
        found = report.assess(inputs)
        self.assertIsNone(cell_of(found, BULK_CELL).written.verdict)
        self.assertIsNone(found.hypothesis)
        text = report.render(inputs)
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
            inputs = made.inputs()
            if change is no_step:
                inputs = none_ran(inputs, made.attempts[other])
            flag = flag_of(report.assess(inputs), BULK_CELL, "one")
            expected = "not_evaluated" if change else "not_raised"
            self.assertEqual(set(flag.states.values()), {expected}, change)
            if change:
                self.assertIn("is unknown", flag.reasons[-1])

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
            "  - bytes written per derived encoded put byte: 375.0000, through full compaction "
            "1250.0000 (40000 derived encoded put bytes; writes observed)\n"
            "  - growth per edge: 4.0000\n"
            "  - bytes written per edge through full compaction: 10.0000\n"
            "  - rate over the tenths: not yet available: the figure tenth_01_edges is missing\n"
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
        marks = ((110, "stable"), (90, "stable"), (111, "not stable"), (89, "not stable"))
        for last, mark in marks:
            self.assertEqual(report.stability([100] * 9 + [last]), mark, last)
        self.assertEqual(report.stability(None), report.NOT_YET)
        for bad in ([100] * 9, [100] * 9 + [0], [100] * 9 + [True]):
            self.assertIn("unknown", report.stability(bad))
        made = Set()
        run = made.records[key()]
        apply = dict(run.phases[0]["figures"])
        for tenth in range(1, 11):
            apply[f"tenth_{tenth:02}_edges"] = measured(100)
            apply[f"tenth_{tenth:02}_nanos"] = measured(SECOND * (2 if tenth == 10 else 1))
        made.records[key()] = dataclasses.replace(run, phases=[{"kind": "apply", "figures": apply}])
        self.assertIn("tenths: not stable", report.render(made.inputs()))


def step_record(run, step):
    rocksdb = run.engine == "rocksdb"
    figures = {}
    if step.failure is None:
        figures = dict.fromkeys(report.write_steps.FIGURES, measured(0))
        if rocksdb:
            figures["quiescence_samples"] = measured(11)
            figures["quiescence_window_nanos"] = measured(10 * SECOND)
            figures["quiescence_wait_nanos"] = measured(11 * SECOND)
        else:
            none = {"state": "inapplicable", "reason": "no log"}
            missing = set(report.write_steps.FIGURES) - set(report.write_steps.ALWAYS)
            figures.update(dict.fromkeys(missing, none))
        figures["process_written_bytes"] = measured(step.process_written_bytes)
        figures["device_written_bytes"] = measured(step.device_written_bytes)
    failed = {"state": "failed", "stage": "maintain", "cause": step.failure, "error": "planted"}
    return {
        **dict.fromkeys(report.write_steps.write_conform.STEP),
        "version": 1,
        "mode": "measure",
        "run_record_sha256": run.sha256,
        "store_mark": run.store_mark,
        "scope": run.scope,
        "settings": run.settings,
        "session": run.base_session,
        "repetition": run.repetition,
        "cell": json.loads(run.stated_cell),
        "build": {"engine": run.engine, "commit": run.build_commit, "debug": False},
        "binary_sha256": run.binary_sha256,
        "driver_source_sha256": run.driver_source,
        "host": {"machine": run.machine, "boot": run.boot, "session": run.session},
        "end": failed if step.failure else {"state": "completed"},
        "quiescence": "quiet",
        "byte_window": "the whole step",
        "engine_log_sha256": "f" * 64 if rocksdb else None,
        "figures": figures,
    }


class Records(unittest.TestCase):
    """The reading of the driver's step records and denominators reports."""

    def setUp(self):
        self.made = Set()
        self.run_of = self.made.records[key()]
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.folder = Path(self.scratch.name)

    def steps(self, record=None, marker=True, unread=()):
        for path in self.folder.iterdir():
            path.unlink()
        if record is not None:
            (self.folder / "step.json").write_text(json.dumps(record))
        if marker:
            (self.folder / "step.json.started").write_text(self.run_of.sha256)
        steps, faults = report.write_steps.read(
            self.folder, (self.run_of,), dict.fromkeys(unread))
        if faults:
            raise wr.Refused("; ".join(faults.values()))
        return steps

    def test_a_step_is_read_from_its_record_and_its_marker(self):
        run, step = self.run_of, wb.Step(7, 9, reopen_table_bytes=0)
        self.assertEqual(self.steps(step_record(run, step)), {run.sha256: step})
        redb = self.made.records[key(engine="redb")]
        found = report.write_steps.read_step(step_record(redb, wb.Step(7, 9)), redb)
        self.assertEqual(found, wb.Step(7, 9))
        failed = wb.Step(failure="disk_full")
        self.assertEqual(self.steps(step_record(run, failed)), {run.sha256: failed})
        # A marker alone: the step began, and nothing says how it ended. One that was never
        # published, or half of a record, is neither.
        unanswered = wb.Step(failure="other", unanswered=True)
        self.assertEqual(self.steps(), {run.sha256: unanswered})
        for name in ("step.json.started.part", "step.json.part"):
            (self.folder / name).write_text(run.sha256[:32])
        self.assertEqual(
            report.write_steps.read(self.folder, (run,), {}), ({run.sha256: unanswered}, {}))
        self.assertEqual(self.steps(marker=False), {})
        # Started and neither file there: failed, on a cell that waits for the disk alone.
        attempt = self.made.attempts[key()]
        for waits, steps in ((True, {run.sha256: unanswered}), (False, {})):
            cell = dataclasses.replace(run.cell, disk_waits=waits)
            with tempfile.TemporaryDirectory() as empty:
                found = report.write_steps.read(
                    Path(empty), (dataclasses.replace(run, cell=cell),), {}, (attempt,),
                    MACHINES, began={attempt.id})
            self.assertEqual(found, (steps, {}), waits)

    def test_each_session_field_is_compared_with_its_own_source(self):
        made = json.loads(self.made.texts[key()])
        made["base_check"]["session"] = " s "
        run = wr.read_run(json.dumps(made), FROZEN)
        self.assertEqual((run.session, run.base_session), ("s", " s "))
        good = step_record(run, wb.Step(7, 9))
        self.assertEqual(report.write_steps.read_step(good, run).process_written_bytes, 7)
        for changed in (
            {"session": "s"},
            {"host": {**good["host"], "session": " s "}},
        ):
            with self.assertRaises(wr.Refused, msg=changed):
                report.write_steps.read_step({**good, **changed}, run)
        made["base_check"]["session"] = "t"
        with self.assertRaisesRegex(wr.Refused, "another session"):
            wr.read_run(json.dumps(made), FROZEN)

    def test_a_json_file_with_a_field_twice_or_a_number_out_of_range_is_refused(self):
        twice = self.made.texts[key()].replace("{", '{"version": 1, ', 1)
        for text in (twice, self.made.texts[key()].replace('"repetition": 0', '"repetition": ' + "9" * 5000)):
            with self.assertRaisesRegex(wr.Refused, "not JSON"):
                wr.read_run(text, FROZEN)
        for text in (b'{"a": 1, "a": 1}', b'{"a": 1e999}', b'{"a": "\\ud800"}', b"[" * 100_000):
            with self.assertRaises(ValueError, msg=text[:30]):
                wr.load_json(text)
        (self.folder / "step.json").write_text('{"version": 1, "version": 1}')
        with self.assertRaisesRegex(wr.Refused, "stated twice"):
            report.write_steps.read(self.folder, (self.run_of,), {})

    def test_a_step_that_is_not_the_runs_or_not_the_drivers_is_refused(self):
        run = self.run_of
        good = step_record(run, wb.Step(7, 9))
        failed = step_record(run, wb.Step(failure="other"))
        host, build, figures = good["host"], good["build"], good["figures"]
        for changed in (
            {"mode": "check"},
            {"repetition": 1},
            {"session": "other"},
            {"host": {**host, "boot": "other"}},
            {"host": {**host, "machine": "f" * 64}},
            {"build": {**build, "engine": "redb"}},
            {"build": {**build, "commit": "0" * 40}},
            {"binary_sha256": "0" * 64},
            {"driver_source_sha256": "0" * 64},
            {"store_mark": None},
            {"store_mark": "a" * 64},
            {"scope": "other"},
            {"settings": []},
            {"settings": [{"name": "x", "value": {"configured": -1}}]},
            {"version": True},
            {"repetition": False},
            {"build": {**build, "debug": 0}},
            {"build": {**build, "more": 1}},
            {"host": {**host, "more": "x"}},
            {"byte_window": ""},
            {"quiescence": None},
            {"engine_log_sha256": None},
            {"end": {"state": "stopped"}},
            {"end": {"state": "completed", "cause": "other"}},
            {"figures": {k: v for k, v in figures.items() if k != "store_grown_bytes"}},
            {"figures": {**figures, "quiescence_running_compactions": measured(1)}},
            {"figures": {**figures, "engine_flushed_bytes": measured(1)}},
            {"figures": {**figures, "more": measured(0)}},
            {"figures": {**figures, "device_read_bytes": {**measured(0), "reason": "x"}}},
            {"figures": {**figures, "device_read_bytes": {"state": "inapplicable",
                                                          "reason": "x"}}},
            {"figures": {**figures, "quiescence_samples": measured(1)}},
            {"figures": {**figures, "quiescence_samples": measured(12)}},
            {"figures": {**figures, "quiescence_running_flushes": measured(1)}},
            {"figures": {**figures, "quiescence_level0_files": measured(2**64)}},
            {"figures": {**figures, "store_grown_bytes": measured(1)}},
            {"figures": {**figures, "quiescence_wait_nanos": measured(1)}},
        ):
            with self.assertRaises(wr.Refused, msg=changed):
                self.steps({**good, **changed})
        for changed in (
            {"figures": figures},
            {"end": {**failed["end"], "stage": ""}},
            {"end": {**failed["end"], "cause": "memory"}},
        ):
            with self.assertRaises(wr.Refused, msg=changed):
                self.steps({**failed, **changed})
        with self.assertRaisesRegex(wr.Refused, "names the driver writes"):
            self.steps({name: value for name, value in good.items() if name != "settings"})
        unwaited = dataclasses.replace(
            run, cell=dataclasses.replace(run.cell, disk_waits=False)
        )
        with self.assertRaisesRegex(wr.Refused, "without disk waits"):
            report.write_steps.read_step(good, unwaited)
        # A record beside a marker that no record answers.
        self.steps(good)
        (self.folder / "second.json.started").write_text(run.sha256)
        _, faults = report.write_steps.read(self.folder, (run,), {})
        self.assertIn("contradicts itself", faults[run.sha256])

    def test_a_run_that_had_no_figures_has_no_step(self):
        attempt = self.made.attempts[key()]
        for state in wa.ENDS:
            of = dataclasses.replace(attempt, state=state)
            evidence = self.made.inputs().evidence
            with self.subTest(state):
                if state in ("before measuring", "check failed", "crashed", "record damaged",
                             "wrong run"):
                    with self.assertRaisesRegex(wr.Refused, "has no step, and one is kept"):
                        report.write_runs.step_of(evidence, of)
                else:
                    self.assertIsNotNone(report.write_runs.step_of(evidence, of))

    def test_a_damaged_record_that_is_kept_was_not_published(self):
        attempt = dataclasses.replace(self.made.attempts[key()], state="record damaged")
        observed = {
            "attempt": attempt.id, "exit_code": 0, "record_published": False,
            "resident_bytes": None, "disturbances": [], "device": None, "base_dump_sha256": None,
            "end_dump_sha256": None, "end_dump_step_sha256": None,
        }
        for said in ({}, {"step_started": False}):
            (self.folder / "damaged.json").write_text(json.dumps({**observed, **said}))
            self.assertEqual(
                report.write_steps.started(self.folder, (attempt,)), {attempt.id: False})
        for state, said in (("record damaged", {"step_started": True}), (wa.FINISHED, {})):
            (self.folder / "damaged.json").write_text(json.dumps({**observed, **said}))
            with self.assertRaisesRegex(wr.Refused, "at odds"):
                report.write_steps.started(
                    self.folder, (dataclasses.replace(attempt, state=state),))

    def test_an_untied_step_gives_no_figure_at_all(self):
        run = self.run_of
        for tied in (True, False):
            self.made.steps[run.sha256] = wb.Step(
                20_000, 20_000, reopen_table_bytes=123_456_789, tied=tied)
            lines = "\n".join(report._run_figures(run, self.made.inputs(), {}, ""))
            self.assertEqual("123456789" in lines, tied)

    def test_an_observation_counts_only_whole_and_in_agreement_with_its_attempt(self):
        attempt = self.made.attempts[key()]
        whole = {
            "attempt": attempt.id, "exit_code": 0, "record_published": True,
            "resident_bytes": None, "disturbances": [], "device": None, "base_dump_sha256": None,
            "end_dump_sha256": None, "end_dump_step_sha256": None, "step_started": False,
        }
        unstated = {name: value for name, value in whole.items() if name != "step_started"}

        def started(*texts, attempts=(attempt,)):
            for path in self.folder.iterdir():
                path.unlink()
            for index, text in enumerate(texts):
                (self.folder / f"{index}.json").write_text(text)
            (self.folder / "cut.json.part").write_text("{")
            return report.write_steps.started(self.folder, attempts)

        self.assertEqual(started(json.dumps(whole)), {attempt.id: False})
        self.assertEqual(started(json.dumps(whole), json.dumps(whole)), {attempt.id: False})
        self.assertEqual(started(json.dumps(unstated)), {attempt.id: None})
        text = json.dumps(whole)
        for texts, why in (
            ((text[:-1] + ', "step_started": false}',), "stated twice"),
            ((text.replace("{", '{"step_started": true, ', 1),), "stated twice"),
            ((text.replace("[]", '[{"a": 1, "a": 1}]'),), "stated twice"),
            ((text.replace('"exit_code": 0', '"exit_code": ' + "1" * 5000),), "cannot be read"),
            ((text.replace('"exit_code": 0', '"exit_code": NaN'),), "cannot be read"),
            (("[" * 100_000,), "cannot be read"),
            (("[]",), "of no attempt"),
            ((text, json.dumps({**whole, "step_started": True})), "disagree"),
            ((text, json.dumps(unstated)), "disagree"),
            ((json.dumps({"attempt": attempt.id, "step_started": False}),), "at odds"),
            ((json.dumps({**whole, "step_started": 0}),), "at odds"),
            ((json.dumps({**whole, "more": 1}),), "at odds"),
            ((json.dumps({**whole, "record_published": False}),), "at odds"),
            ((json.dumps({**whole, "end_dump_step_sha256": "a" * 64}),), "at odds"),
        ):
            with self.assertRaisesRegex(wr.Refused, why, msg=texts[-1][:200]):
                started(*texts)
        with self.assertRaisesRegex(wr.Refused, "of no attempt"):
            started(text, attempts=())
        unrecorded = dataclasses.replace(attempt, record_sha256=None)
        with self.assertRaisesRegex(wr.Refused, "at odds"):
            started(json.dumps({**whole, "record_published": False, "step_started": True}),
                    attempts=(unrecorded,))

    def test_a_report_of_the_writes_is_held_to_its_run(self):
        run = self.run_of
        text = denominators(run)
        found = write_derived.read(text, run)
        edges, width = run.cell.edges, 8 + RECORD_BYTES[run.cell.payload]
        self.assertEqual(found.families["edges"], (edges, width * edges, edges))
        for engine in wr.ENGINES:
            for cell in (BULK_CELL, SINGLE):
                of = self.made.records[key(cell, engine)]
                write_derived.read(denominators(of), of)

        def without(word):
            return "".join(f"{line}\n" for line in text.splitlines() if word not in line)

        def tenfold(family):
            lines = text.splitlines()
            for at, line in enumerate(lines):
                if f" {family} run keys" in line or f" {family} puts write_path" in line:
                    words = line.split()
                    for after in ("puts", "put_key_bytes", "put_value_bytes"):
                        if after in words:
                            index = max(i for i, w in enumerate(words) if w == after) + 1
                            words[index] = str(10 * int(words[index]))
                    if "write_path" in words:
                        for after in ("key_bytes", "value_bytes"):
                            index = words.index(after) + 1
                            words[index] = str(10 * int(words[index]))
                    lines[at] = " ".join(words)
            return "".join(f"{line}\n" for line in lines)

        for changed, why in (
            (text + "derived rocksdb meta run more 1\n", "does not write"),
            (text + text.splitlines()[0] + "\n", "stated twice"),
            (without("open_record"), "not whole"),
            (without(" nodes base "), "not every family's rows"),
            (without(" degree run keys"), "not the families"),
            (without(" degree puts"), "not the puts of each family"),
            (text.replace(" commits ", " commits 1", 1), "write path and commits"),
            (text.replace("write_paths ingest", "write_paths ordinary"), "write path"),
            (text.replace(f"rows {run.cell.base} ", "rows 1 "), "rows of edges at the base"),
            (tenfold("degree"), "counts of degree"),
            (tenfold("meta"), "counts of meta"),
            (tenfold("out_adj"), "counts of out_adj"),
            (text.replace("overwrites 0", "overwrites 1", 1), "counts of edges"),
            (text.replace("flushed entries ", "flushed entries 1", 1), "not the record's"),
            (text.replace("derived rocksdb", "derived redb", 1), "not a report of a rocksdb run"),
            (text[:-1], "not whole"),
            (text.replace("open_record rows 1", "open_record rows 2"), "that an open writes"),
            (text.replace("overwrites 0", "overwrites " + "9" * 5000, 1), "does not write"),
            (text.replace("overwrites 0", f"overwrites {2**64}", 1), "beyond 64 bits"),
            (text.replace("overwrites 0", "overwrites 00", 1), "does not write"),
        ):
            self.assertTrue(changed != text, why)
            with self.assertRaisesRegex(wr.Refused, why, msg=why):
                write_derived.read(changed, run)

    def test_every_count_and_byte_total_is_bounded_by_the_input(self):
        for engine in wr.ENGINES:
            for cell in (BULK_CELL, SINGLE):
                run = self.made.records[key(cell, engine)]
                self.bounded(run, denominators(run))

    def bounded(self, run, text):
        """No one number of a report can be changed, in every place it is derived or observed
        from, to one that the input cannot make."""
        lines = text.splitlines()

        def changed(match, column, to):
            out = []
            for line in lines:
                words = line.split()
                if match(words):
                    words[column(words)] = str(to(int(words[column(words)])))
                out.append(" ".join(words))
            return "".join(f"{line}\n" for line in out)

        def refused(made, what):
            self.assertNotEqual(made, text, what)
            with self.assertRaises(wr.Refused, msg=what):
                write_derived.read(made, run)

        def after(word):
            return lambda words: words.index(word) + 1

        def huge(value):
            return value + 10**12

        for family in write_derived.FAMILIES[: None if run.engine == "rocksdb" else -1]:
            # The rows of one store: both lines of it say the same.
            for point in ("base", "end"):
                for total in ("rows", "key_bytes", "value_bytes"):
                    refused(
                        changed(
                            lambda w: w[2:4] == [family, point], after(total), huge
                        ),
                        (family, point, total),
                    )
                    if family == "edges" and point == "end" and total == "value_bytes":
                        refused(
                            changed(lambda w: w[2:4] == [family, point], after(total), lambda _: 1),
                            "one byte of records",
                        )
        for family in {line.split()[2] for line in lines if " run keys " in line}:
            def of_run(words):
                return words[2:4] == [family, "run"] and words[4] == "keys"

            def of_path(words):
                return words[2:4] == [family, "puts"]

            for total in ("keys", "key_bytes", "value_bytes", "commit_keys", "overwrites"):
                refused(changed(of_run, after(total), huge), (family, total))
            # The puts and their bytes together, as a forger that knows the sums would state them.
            for total, on_path in (
                ("puts", "puts"), ("put_key_bytes", "key_bytes"), ("put_value_bytes", "value_bytes")
            ):
                lines_of = changed(of_run, lambda w, t=total: len(w) - 1 - w[::-1].index(t) + 1,
                                   huge)
                both = [
                    line if not of_path(line.split()) else
                    changed(of_path, lambda w, t=on_path: len(w) - w[::-1].index(t), huge)
                    .splitlines()[index]
                    for index, line in enumerate(lines_of.splitlines())
                ]
                refused("".join(f"{line}\n" for line in both), (family, total))
        # A counter's keys, commit keys, puts and bytes all a hundredfold: within one another, and
        # beyond what the edges can write.
        for family, each in (("degree", 2), ("stat_reltype_count", 1), ("self_loop_degree", 1)):
            puts = 100 * each * run.cell.edges
            width, value = write_derived.WIDTHS[family]
            made = [
                f"derived {run.engine} {family} run keys {puts} key_bytes {width * puts} "
                f"value_bytes {value * puts} commit_keys {puts} puts {puts} put_key_bytes "
                f"{width * puts} put_value_bytes {value * puts} overwrites 0"
                if f" {family} run keys " in line
                else f"derived {run.engine} {family} puts write_path {run.cell.write_path} puts "
                f"{puts} key_bytes {width * puts} value_bytes {value * puts}"
                if f" {family} puts write_path " in line
                else line
                for line in lines
            ]
            refused("".join(f"{line}\n" for line in made), family)

    def test_the_lines_read_are_those_the_driver_writes(self):
        source = Path(__file__).parents[1] / "graxbench/src/paired/denominators.rs"
        joined = " ".join(source.read_text().replace("\\\n", "").split())
        dumped = source.with_name("parity.rs").read_text().split("FAMILIES: [&str; 25] = [")[1]
        self.assertEqual(
            tuple(dumped.split("];")[0].replace('"', "").replace(",", " ").split()),
            write_derived.FAMILIES,
        )
        for name in write_derived.EDGE_COUNTERS["rocksdb"]:
            self.assertIn(f'b"{name}"', joined)
        figures = "".join(
            source.with_name(name).read_text()
            for name in ("disk.rs", "quiesce.rs", "compaction.rs")
        )
        for name in report.write_steps.FIGURES:
            self.assertIn(f'"{name}"', figures)
        # The samples of a quiet window are one for each interval of the rule, and one more.
        self.assertIn(
            "interval: Duration::from_secs(1), window: Duration::from_secs(10),",
            " ".join(source.with_name("quiesce.rs").read_text().split()),
        )
        self.assertEqual(report.write_steps.SAMPLES, 11)
        for name, degree in write_derived.MEAN_DEGREE.items():
            self.assertRegex(
                (source.parent / "second/mod.rs").read_text(),
                f'name: "{name}",\\s+seed: \\w+,\\s+mean_degree: {degree},',
            )
        for written_by_driver in (
            "derived {arm} run write_paths {} commits {}",
            "derived {arm} {family} puts write_path {path} puts {} key_bytes {} value_bytes {}",
            "derived {arm} {family} run keys {} key_bytes {} value_bytes {} commit_keys "
            "{commit_keys} puts {} put_key_bytes {} put_value_bytes {} overwrites {}",
            "observed rocksdb {family} run flushed entries {} key_bytes {} value_bytes {} tables "
            "{} ({bytes})",
        ):
            self.assertIn(written_by_driver, joined)

    def test_the_bytes_per_byte_of_input_are_shown_with_and_without_the_step(self):
        run = self.run_of
        figures = {**run.figures, "process_written_bytes": measured(60_000)}
        self.made.records[key()] = dataclasses.replace(run, figures=figures)
        self.made.steps[run.sha256] = wb.Step(20_000, 1, reopen_table_bytes=5)
        text = report.render(self.made.inputs())
        self.assertIn(
            "put byte: 1.5000, through full compaction 2.0000 (40000 derived encoded put bytes",
            text,
        )
        self.assertIn("unsampled_reopen_table_bytes 5", text)

    def test_no_outcome_unless_the_puts_were_read_at_the_runs_commits(self):
        for mapping in (None, ("0" * 40, "1" * 40)):
            found = report.assess(self.made.inputs(put_mapping=mapping))
            self.assertIsNone(found.hypothesis)
            self.assertRegex(found.hypothesis_reasons[0], "not read at the runs' commits")

    def test_more_entries_than_the_commits_wrote_keys_is_not_decided(self):
        few = {family: (1_000, 10_000, 99) for family in FAMILIES}
        stated = dict.fromkeys(self.made.written, written(few))
        found = report.assess(self.made.inputs(written=stated))
        self.assertEqual(found.hypothesis, "not_decided")
        self.assertRegex(found.hypothesis_reasons[0], "than its commits wrote keys")

    def test_a_finished_run_beside_a_lost_one_is_held_to_its_step(self):
        lost, half = key(engine="redb"), key()
        self.made.end(lost, "machine lost")
        sha256 = self.made.records[half].sha256
        identifier = self.made.attempts[half].id
        del self.made.steps[sha256]

        def refusal(started=(), faults=()):
            inputs = self.made.inputs()
            evidence = dataclasses.replace(
                inputs.evidence, started={**inputs.evidence.started, **dict(started)},
                faults=dict(faults)
            )
            return report.assess(dataclasses.replace(inputs, evidence=evidence)).refusal

        # Neither file of the step is there, which shows nothing: files can be lost.
        self.assertIn("a step is due and none is there", refusal())
        self.assertIn("a step is due and none is there", refusal({identifier: True}))
        self.assertIsNone(refusal({identifier: False}))
        marked = {sha256: "a step began and left no record"}
        self.assertIn("left no record", refusal({identifier: True}, marked))
        self.made.steps[sha256] = wb.Step(1, 1)
        self.assertIn("one is kept", refusal({identifier: False}))
        self.assertIsNone(refusal())

    def test_a_step_the_runner_says_started_keeps_an_attempt_that_lost_its_hash(self):
        lost = key()
        self.made.end(lost, "machine lost")
        attempt = self.made.attempts[lost]
        self.assertIsNone(attempt.record_sha256)
        observed = {
            "attempt": attempt.id, "exit_code": None, "record_published": True,
            "resident_bytes": None, "disturbances": [], "device": None, "base_dump_sha256": None,
            "end_dump_sha256": None, "end_dump_step_sha256": None,
        }

        def step(**said):
            (self.folder / "lost.json").write_text(json.dumps({**observed, **said}))
            started = report.write_steps.started(self.folder, self.made.attempts.values())
            evidence = dataclasses.replace(
                self.made.inputs().evidence, started=started,
                observed={attempt.id: {**observed, **said}})
            return report.write_runs.step_of(evidence, attempt)

        self.assertEqual(step(step_started=True).failure, "other")
        # Nothing shows a step where the runner does not say that one started.
        for said in ({}, {"step_started": False}):
            self.assertIsNone(step(**said))

    def test_a_commit_writes_no_more_distinct_keys_than_the_run(self):
        run = self.run_of
        commits = run.cell.edges // run.cell.edges_per_commit
        for family, keys in (("degree", 100), ("stat_reltype_count", 8), ("self_loop_degree", 100)):
            width, value = write_derived.WIDTHS[family]
            puts = commits * keys + 1
            lines = denominators(run).splitlines()
            for at, line in enumerate(lines):
                totals = f"key_bytes {width * puts} value_bytes {value * puts}"
                if f" {family} run keys " in line:
                    lines[at] = (
                        f"{line.split(' commit_keys ')[0]} commit_keys {puts} puts {puts} "
                        f"put_{totals.replace(' value', ' put_value')} overwrites {puts - keys}"
                    )
                elif f" {family} puts write_path " in line:
                    lines[at] = f"{line.rsplit(' puts ', 1)[0]} puts {puts} {totals}"
            with self.assertRaisesRegex(wr.Refused, f"counts of {family}", msg=family):
                write_derived.read("".join(f"{line}\n" for line in lines), run)

    def test_the_flushes_are_held_to_the_rows_written_as_the_driver_holds_them(self):
        run = self.run_of
        write_derived.read(denominators(run), run)

        def refused(change, family):
            records = json.loads(json.dumps(run.engine_records))
            change(records["flushed"])
            named = {row["family"] for row in records["flushed"]}
            named.update(found["name"] for found in records["families"])
            records["families"] = [{"name": name} for name in sorted(named)]
            of = dataclasses.replace(run, engine_records=records)
            with self.assertRaisesRegex(wr.Refused, f"flushes of {family} ", msg=family):
                write_derived.read(denominators(of), of)

        def of(rows, family):
            return next(row for row in rows if row["family"] == family)

        # No flush of the edges at all.
        refused(lambda rows: rows.remove(of(rows, "edges")), "edges")
        # Flushed once, and not the rows written.
        refused(lambda rows: of(rows, "out_adj").update(raw_value_bytes=1), "out_adj")
        # More often than the commits wrote a key.
        refused(lambda rows: of(rows, "stat_reltype_count").update(entries=10**9,
                raw_key_bytes=10**10), "stat_reltype_count")
        # A family that the input does not write.
        refused(lambda rows: rows.append({**of(rows, "edges"), "family": "label_fwd"}),
                "label_fwd")

    def test_every_figure_through_the_step_is_held_to_the_same_evidence(self):
        run = self.run_of
        for step in (wb.Step(20_000, None), wb.Step(failure="other"), None):
            self.made.steps[run.sha256] = step
            if step is None:
                del self.made.steps[run.sha256]
            inputs = self.made.inputs()
            lines = "\n".join(report._run_figures(run, inputs, {}, ""))
            why = wb.unavailable(step)
            self.assertIn(f"through full compaction: ", lines)
            self.assertIn(why, lines)
            self.assertIn("through full compaction not available (40000", lines)

def observe(at, attempt, **said):
    """The runner's observation of an attempt: it names the hash of the step's record that is
    there, and says that nothing was published where the attempt names no record."""
    saved = at / "compactions" / f"{attempt.record_sha256}.json"
    stated = wr.hashlib.sha256(saved.read_bytes()).hexdigest() if saved.is_file() else None
    ran = attempt.state not in (wa.BEFORE_MEASURING, wa.MACHINE_LOST)
    observed = {
        "attempt": attempt.id,
        "exit_code": (0 if attempt.record_sha256 else 1) if ran else None,
        "record_published": attempt.record_sha256 is not None, "resident_bytes": 0 if ran else None,
        "disturbances": [], "base_dump_sha256": "b" * 64 if ran else None, "end_dump_sha256": None,
        "device": {"read_bytes": 4096, "written_bytes": 81920} if attempt.record_sha256 else None,
        "end_dump_step_sha256": stated, **said,
    }
    # The runner's word on the step. With a marker alone, each case says its own.
    if not (at / "compactions" / f"{attempt.record_sha256}.json.started").is_file() or stated:
        observed.setdefault("step_started", stated is not None)
    (at / "observations" / f"{attempt.id.replace(':', '-')}.json").write_text(json.dumps(observed))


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
            "put_mapping_read": dict(zip(wr.ENGINES, next(iter(made.records.values())).commits)),
        }
        (at / "compactions").mkdir()
        (at / "observations").mkdir()
        (at / "denominators").mkdir()
        for at_key, run in made.records.items():
            # A test that damaged a record's text has no run to report on.
            if wr.hashlib.sha256(made.texts[at_key].encode()).hexdigest() != run.sha256:
                continue
            if run.sha256 in made.steps:
                record = step_record(run, made.steps[run.sha256])
                (at / "compactions" / f"{run.sha256}.json").write_text(json.dumps(record))
                (at / "compactions" / f"{run.sha256}.json.started").write_text(run.sha256)
            if run.cell.disk_waits:
                (at / "denominators" / f"{run.sha256}.txt").write_text(denominators(run))
        for attempt in made.attempts.values():
            observe(at, attempt)
        (at / "records").mkdir()
        (at / "attempts").mkdir()
        (at / "lists").mkdir()
        excluded = plan.pop("excluding", ())
        for name, text in made.lists(excluded).items():
            (at / "lists" / name).write_text(text)
        found = admission(made)
        (at / "admission.json").write_text(json.dumps(found))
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

    def test_a_step_s_record_is_the_one_its_observation_names(self):
        made = Set()
        at_key = key()
        attempt = made.attempts[at_key]

        def changed(at):
            saved = at / "compactions" / f"{attempt.record_sha256}.json"
            text = saved.read_text()
            record = json.loads(text)
            record["figures"]["process_written_bytes"]["value"] += 1
            saved.write_text(json.dumps(record))

        def named(at, stated):
            observe(at, attempt, end_dump_step_sha256=stated)

        def unobserved(at):
            (at / "observations" / f"{attempt.id.replace(':', '-')}.json").unlink()

        for change, why in (
            (changed, "names a step's record that is not the one there"),
            (lambda at: named(at, "a" * 64), "not the one there"),
            (lambda at: named(at, None), "states no hash of the step's record"),
            (unobserved, "states no hash of the step's record"),
            (lambda at: named(at, "a"), "step hash is not a hash"),
        ):
            with self.subTest(why), tempfile.TemporaryDirectory() as scratch:
                at = Path(scratch)
                self.folder(at, made)
                change(at)
                _, text, error = self.run_in(at)
                self.assertIn(why, text + error)
                self.assertNotIn("Bulk write throughput: pass", text)

    def test_what_a_turned_down_record_says_of_its_run_reaches_the_judge(self):
        made = Set()
        at_key = key(engine="redb")
        record = json.loads(made.texts[at_key])
        record["build"]["debug"] = True
        made.texts[at_key] = json.dumps(record)
        old = made.records[at_key].sha256
        new = wr.hashlib.sha256(made.texts[at_key].encode()).hexdigest()
        made.records[at_key] = dataclasses.replace(made.records[at_key], sha256=new)
        made.attempts[at_key] = dataclasses.replace(made.attempts[at_key], record_sha256=new)
        made.steps[new] = made.steps.pop(old)
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            self.folder(at, made)
            found = report.load(at, FROZEN).evidence.turned_down[new]
            attempt = made.attempts[at_key]
            self.assertEqual(
                (found.name, found.session.strip()), (attempt.cell, attempt.session))

    def test_a_run_that_ended_well_names_its_step_s_record(self):
        made = Set()
        attempt = made.attempts[key()]
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            self.folder(at, made)
            observe(at, attempt, end_dump_step_sha256=None)
            dumps = report.write_steps.dumped(
                report.write_steps.observations(at / "observations"))
            step = (at / "compactions", list(made.records.values()), {})

            def read(state, said):
                of = [dataclasses.replace(attempt, state=state)]
                return report.write_steps.read(*step, of, MACHINES, said)

            for state in (wa.FINISHED, "slow step", wa.INCOMPLETE):
                self.assertIn("states no hash", read(state, dumps)[1][attempt.record_sha256])
            # No observation could be written, or something stopped the run: nothing ties the
            # step, and nothing is refused for it.
            for state, said in ((wa.INCOMPLETE, {}), ("operator stop", dumps)):
                steps, faults = read(state, said)
                self.assertNotIn(attempt.record_sha256, faults)
                self.assertFalse(steps[attempt.record_sha256].tied)

    def test_each_observation_is_read_once(self):
        made = Set()
        read = report.write_steps._observation
        seen = []

        def changing(path):
            """A folder that is replaced under the reader: a second look finds another hash."""
            found = read(path)
            if path.name in seen:
                found = {**found, "end_dump_step_sha256": "a" * 64, "step_started": True}
            seen.append(path.name)
            return found

        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            self.folder(at, made)
            with mock.patch.object(report.write_steps, "_observation", changing):
                report.load(at, FROZEN)
            self.assertEqual(len(seen), len(set(seen)))

    def test_a_folder_gives_the_report(self):
        made = Set()
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            self.folder(at, made)
            code, text, _ = self.run_in(at)
            self.assertEqual(code, 0)
            self.assertIn("Bulk write throughput: pass", text)
            self.assertIn("outcome: validated", text)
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

    def test_a_bad_report_of_the_writes_costs_only_its_own_figures_and_the_hypothesis(self):
        made = Set()
        run = made.records[key()]
        for name, text, why in (
            (f"{'f' * 64}.txt", denominators(run), "named for no record"),
            (f"{run.sha256}.txt", "half\n", "does not write"),
            (f"{run.sha256}.txt", "half", "not whole"),
            (f"{run.sha256}.txt", denominators(run).replace(" commits ", " commits " + "9" * 5000, 1),
             "does not write"),
        ):
            with tempfile.TemporaryDirectory() as scratch:
                at = Path(scratch)
                self.folder(at, made)
                (at / "denominators" / name).write_text(text)
                (at / "denominators" / f"{run.sha256}.txt.part").write_text("{")
                code, out, _ = self.run_in(at)
                self.assertEqual(code, 0)
                self.assertIn(f"denominators report not used, {name}: ", out)
                self.assertIn(why, section(out, "Evidence"))
                self.assertIn("Bulk write throughput: pass", out)
                outcome = "not_decided" if run.sha256 in name else "validated"
                self.assertIn(f"outcome: {outcome}", out)

    def test_the_command_takes_no_exclusions(self):
        with tempfile.TemporaryDirectory() as scratch:
            at = Path(scratch)
            self.folder(at, Set(), excluded=[])
            code, text, why = self.run_in(at)
            self.assertEqual((code, text), (1, ""))
            self.assertIn("no report: the plan holds", why)


if __name__ == "__main__":
    unittest.main()
