#!/usr/bin/env python3
"""The report of the paired write benchmark.

It puts the two pass marks, the red flag warning, the hypothesis and every reported figure in one
text, from one admitted set of records: those of counted attempts that finished. Nothing that is
missing, refused or not yet settled is shown as a pass, as "not raised" or as a hypothesis outcome.
The same input gives the same bytes. Each figure is of one run; nothing is averaged.

The command takes a folder with `plan.json`, `records/`, `attempts/`, `lists/`, `compactions/`
(the driver's step records and markers), `denominators/` (the driver's report of each run, named
by its record's sha256), `observations/` (the runner's, of which `step_started` is read) and
`admission.json` (`run_admit.py`'s result, without which there is no report) and prints the report.
Only a run that admission found valid gives a figure. An attempt is excluded only by a written decision in its case's list
(`write_lists`). The hypothesis has no outcome unless the plan states, under
`put_mapping_read`, the two commits at which the product's puts were read, and they are the runs'.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections import Counter
from dataclasses import dataclass, field, replace
from fractions import Fraction
from pathlib import Path

import write_attempts as wa
import write_admission
import write_bytes
import write_cells
import write_collect
import write_derived
import write_flags
import write_hypothesis as hyp
import write_lists
import write_records
import write_rows
import write_runs
import write_steps
from write_records import ENGINES, Refused

SECOND = 1_000_000_000
CLASSES = write_flags.CLASSES
LATENCY = ("commit_p50_nanos", "commit_p95_nanos", "commit_p99_nanos", "commit_max_nanos")
BACKLOG = tuple(
    f"backlog_{name}"
    for name in (
        "running_flushes",
        "running_compactions",
        "pending_compaction_bytes",
        "level0_files",
        "write_stopped",
        "delayed_write_rate",
    )
)
# The remainder is never called the bytes of the log.
NAMED = {hyp.OTHER_BYTES: "log and everything else, by subtraction"}
TENTHS = 10
WINDOWS_NOTE = (
    "end to end: the clock that is judged holds the quiet windows; only RocksDB has them, of 10 s "
    "or more each"
)
# What a reader must not take the figures to show.
LIMITS = (
    "`unsampled_reopen_table_bytes` is a lower bound: a compaction that the close of the reopen "
    "cancelled is not counted. redb's reopen writes are not measured.",
    "A measured run carries no evidence of its write path. The path is the one its cell asks for, "
    "which only tests show the driver takes; none of it was observed.",
    "A flush of which every line of the engine's log is lost goes unnoticed.",
    "After a hard background error the engine can read as quiet with work queued. The close should "
    "then fail, which no test has shown.",
    "That redb does no background work is believed and has not been verified.",
)
NO_VERDICT = "no verdict"
NOT_YET = "not yet available"


@dataclass(frozen=True)
class Inputs:
    evidence: write_runs.Evidence
    # `{machine identity: bool}`.
    filter_proof: dict
    # `{record's sha256: write_derived.Written}`.
    written: dict = field(default_factory=dict)
    # The redb and RocksDB commits at which the product's puts were read, or `None`.
    put_mapping: tuple | None = None
    # Records that could not be read, as `(file name, sha256, why)`.
    unread: tuple = ()
    # Machines of the plan with no attempts file.
    no_file: tuple = ()
    # `denominators` reports that are not used, as `(file name, why)`.
    rejected: tuple = ()
    # `{file name: text}` of the cases' lists. Their decisions are the only exclusions: whatever
    # `evidence.excluded` holds is replaced.
    lists: dict = field(default_factory=dict)
    # Without it nothing is judged.
    admission: write_admission.Admission | None = None


@dataclass(frozen=True)
class Assessment:
    # Why the evidence as a whole was refused; then nothing below is a verdict.
    refusal: str | None
    cells: tuple
    flags: tuple
    # `None` when no outcome may be shown; `hypothesis_reasons` says why.
    hypothesis: str | None
    hypothesis_reasons: tuple
    hypothesis_runs: tuple
    # The admitted runs, by record hash.
    admitted: tuple
    # `{attempt id: write_lists.Decision}` of the excluded attempts.
    decisions: dict


def _sorted(evidence: write_runs.Evidence) -> write_runs.Evidence:
    """The same evidence in one order, so that no reason or line depends on how it was given."""
    return replace(
        evidence,
        runs=tuple(sorted(evidence.runs, key=lambda run: run.sha256)),
        attempts=tuple(sorted(evidence.attempts, key=lambda attempt: attempt.id)),
    )


def _bulk_cases():
    for cell in write_cells.cells():
        if cell.kind == write_cells.BULK:
            for warm in cell.warm_states:
                yield cell, warm


def _refused(evidence, filter_proof, why) -> Assessment:
    judged = write_runs.Judged(None, (why,))
    cells = tuple(
        write_runs.CellRuns(cell, warm, judged, judged, False, {}, {}, (), ())
        for cell, warm in _bulk_cases()
    )
    try:
        flags = write_flags.compare((), {})
    except Refused:
        flags = ()
    flags = tuple(replace(found, reasons=(why,)) for found in flags)
    return Assessment(why, cells, flags, None, (why,), (), (), {})


def _stopped(evidence) -> dict:
    """The cell names with a case that had two runs excluded, which goes no further."""
    excluded = Counter(
        (a.cell, a.engine) for a in evidence.attempts if a.id in evidence.excluded
    )
    return {
        name: f"two runs of {name} are excluded for {engine}: the case is stopped"
        for (name, engine), count in sorted(excluded.items())
        if count >= 2
    }


def _third_due(cell: write_runs.CellRuns) -> bool:
    third = {a.engine for a in cell.attempts if a.repetition == write_flags.THIRD}
    return cell.third_needed and third != set(ENGINES)


def _third_open(cells) -> dict:
    """Why a third run may still come, by cell and warm state: it is due, or without a verdict it
    is unknown whether it is."""
    found = {}
    for cell in cells:
        attempted = {a.engine for a in cell.attempts if a.repetition == write_flags.THIRD}
        if _third_due(cell):
            found[cell.cell, cell.warm] = "a third run is due on this machine"
        elif cell.throughput.verdict is None and attempted != set(ENGINES):
            found[cell.cell, cell.warm] = "whether a third run is due on this machine is unknown"
    return found


def _hold(judged: write_runs.Judged, why) -> write_runs.Judged:
    """A stopped case keeps a failure, and nothing else."""
    if why is None or judged.verdict == write_rows.FAIL:
        return judged
    return write_runs.Judged(None, (*judged.reasons, why))


def _held_flag(found, evidence, counted, third, stopped):
    """A comparison that misses a counted run of its machine cannot say "not raised"."""
    if found.machine is None:
        return found
    plan = {identity: name for name, identity in evidence.machines.items()}
    cases = ((found.cell, found.warm), (replace(found.cell, disk_waits=False), found.warm))
    names = {name for name, stated in evidence.names.items() if stated in cases}
    reasons = [
        f"the attempt {a.id} gave no admitted record"
        for a in counted
        if a.cell in names
        and a.machine == plan.get(found.machine)
        and (a.state != wa.FINISHED or a.id in evidence.invalid)
    ]
    why = third.get((found.cell, found.warm))
    if why and plan.get(found.machine) == evidence.third_machine:
        reasons.append(why)
    reasons += [why for name, why in stopped.items() if name in names]
    if not reasons:
        return found
    states = {
        clock: write_flags.NOT_EVALUATED if state == write_flags.NOT_RAISED else state
        for clock, state in found.states.items()
    }
    return replace(found, states=states, reasons=(*found.reasons, *reasons))


def _hypothesis(evidence, admitted, written, mapping, cells, counted, stopped):
    judged = {s: {f: of.families[f] for f in hyp.FAMILIES} for s, of in written.items()}
    found = hyp.judge(admitted, judged)
    withheld = []
    if any(run.commits != mapping for run in admitted):
        withheld.append(
            "the product's puts were not read at the runs' commits, so what was written must be "
            "read again before it is judged"
        )
    for cell in cells:
        at = f"{cell.cell} warm={cell.warm}"
        if _third_due(cell):
            withheld.append(f"{at}: a third run is due")
        elif cell.throughput.verdict is None:
            withheld.append(f"{at}: without a verdict, so whether a third run is due is unknown")
    records = {run.sha256 for run in evidence.runs} | evidence.set_aside
    withheld += [
        f"the counted attempt {a.id} has no record"
        for a in counted
        if a.record_sha256 not in records
    ]
    withheld += stopped.values()
    if withheld:
        return None, tuple(withheld), found.runs
    short = tuple(
        f"the attempt {a.id} ended {a.state}"
        + (", invalid by admission" if a.id in evidence.invalid else "")
        for a in counted
        if a.engine == hyp.ROCKSDB
        and (a.state != wa.FINISHED or a.id in evidence.invalid)
        and evidence.names[a.cell][0].kind in write_flags.KINDS
    )
    if short:
        return hyp.NOT_DECIDED, (*found.reasons, *short), found.runs
    return found.outcome, found.reasons, found.runs


def _damaged_unnamed(attempts) -> list:
    """The attempts whose damaged record no hash ties to a file."""
    return sorted(
        a.id for a in attempts if a.state == "record damaged" and a.record_sha256 is None
    )


def _records_kept(evidence, unread):
    """Refuses evidence that lost the record of an excluded attempt, or that holds an unreadable
    record which can be no attempt's."""
    named = {a.record_sha256 for a in evidence.attempts}
    # A damaged record with no hash may be any one of the files that no hash names.
    stray = [name for name, sha256, _ in sorted(unread) if sha256 not in named]
    spare = len(_damaged_unnamed(evidence.attempts))
    if len(stray) > spare:
        raise Refused(f"a record that cannot be read, and no attempt names it: {stray[spare]}")
    # A counted attempt that names a record which is gone is not refused here: one with figures is
    # refused by `write_runs.checked`, and any other shows as having no record, which withholds the
    # hypothesis.
    held = {run.sha256 for run in evidence.runs} | {sha256 for _, sha256, _ in unread}
    for attempt in evidence.attempts:
        if attempt.id in evidence.excluded and attempt.record_sha256 not in (None, *held):
            raise Refused(f"the record of an excluded attempt is not kept: {attempt.id}")


def assess(inputs: Inputs) -> Assessment:
    evidence = _sorted(inputs.evidence)
    try:
        decisions = write_lists.decisions(evidence.attempts, inputs.lists)
        evidence = replace(evidence, excluded=frozenset(decisions))
        _records_kept(evidence, inputs.unread)
        # The step files first: what they cannot settle is not held against admission.
        for attempt in evidence.attempts:
            write_runs.step_of(evidence, attempt)
        invalid, set_aside = write_admission.hold(
            inputs.admission, evidence.attempts, {run.sha256: run for run in evidence.runs},
            decisions, evidence.steps, {sha256 for _, sha256, _ in inputs.unread},
        )
        evidence = replace(evidence, invalid=invalid, set_aside=set_aside)
        given, counted = write_runs.checked(evidence)
        finished = {
            a.record_sha256 for a in counted if a.state == wa.FINISHED and a.id not in invalid
        }
        admitted = tuple(run for sha256, run in sorted(given.items()) if sha256 in finished)
        cells = write_runs.judge(evidence)
        flags = write_flags.compare(admitted, inputs.filter_proof)
        # A statement about a record that counts and is not admitted is not a stray one.
        written = {
            sha256: stated
            for sha256, stated in inputs.written.items()
            if sha256 in finished or sha256 not in {run.sha256 for run in evidence.runs}
        }
        stopped = _stopped(evidence)
        names = {stated: name for name, stated in evidence.names.items()}
        cells = tuple(
            replace(
                cell,
                throughput=_hold(cell.throughput, stopped.get(names.get((cell.cell, cell.warm)))),
                written=_hold(cell.written, stopped.get(names.get((cell.cell, cell.warm)))),
            )
            for cell in cells
        )
        third = _third_open(cells)
        flags = tuple(_held_flag(f, evidence, counted, third, stopped) for f in flags)
        outcome, reasons, judged = _hypothesis(
            evidence, admitted, written, inputs.put_mapping, cells, counted, stopped
        )
    except Refused as refused:
        return _refused(evidence, inputs.filter_proof, str(refused))
    return Assessment(None, cells, flags, outcome, reasons, judged, admitted, decisions)


def _label(cell: write_cells.Cell, warm) -> str:
    waits = "disk waits" if cell.disk_waits else "no disk waits"
    return (
        f"base {cell.base}, {cell.payload}, {cell.write_path} {cell.edges_per_commit}, {waits}, "
        f"{'warmed' if warm else 'unwarmed'}"
    )


def _number(value) -> str:
    return f"{float(value):.4f}"


def _figure(figures, name) -> str:
    figure = figures.get(name)
    if not isinstance(figure, dict):
        return "missing"
    state, value = figure.get("state"), figure.get("value")
    if state == "measured" and type(value) is int:
        return str(value)
    if state == "partial" and type(value) is int:
        return f"{value} (partial: {figure.get('reason')})"
    return f"{state}: {figure.get('reason', 'no reason given')}"


def _per_edge(run, name, more=0) -> str:
    try:
        total = write_records.measured(run.figures, name)
    except Refused as refused:
        return str(refused)
    return _number(Fraction(total + more, run.cell.edges))


def _rate(run, name) -> str:
    try:
        nanos = write_records.measured(run.figures, name)
    except Refused as refused:
        return str(refused)
    if nanos == 0:
        return f"the figure {name} is zero"
    return f"{float(Fraction(run.cell.edges * SECOND, nanos)):.1f}"


def _tenths(apply) -> str:
    """The mark over the rates of a run's tenths, from its apply phase's figures."""
    rates = []
    try:
        for tenth in range(1, TENTHS + 1):
            edges, nanos = (
                write_records.measured(apply, f"tenth_{tenth:02}_{of}")
                for of in ("edges", "nanos")
            )
            rates.append(Fraction(edges * SECOND, nanos) if nanos else 0)
    except Refused as refused:
        return f"{NOT_YET}: {refused}"
    return stability(rates)


def stability(rates) -> str:
    """Whether the last tenth of a run's writes is over a tenth away from the median tenth."""
    if rates is None:
        return NOT_YET
    if not (
        isinstance(rates, (list, tuple))
        and len(rates) == TENTHS
        and all(type(r) in (int, float, Fraction) and 0 < r < float("inf") for r in rates)
    ):
        return "unknown: not ten rates"
    exact = [Fraction(rate) for rate in rates]
    ordered = sorted(exact)
    median = (ordered[TENTHS // 2 - 1] + ordered[TENTHS // 2]) / 2
    return "not stable" if abs(exact[-1] - median) * 10 > median else "stable"


def _verdict(judged) -> str:
    return judged.verdict or NO_VERDICT


def _rows(found: Assessment):
    for title, name in (("Bulk write throughput", "throughput"), ("Bytes per edge", "written")):
        verdict = write_runs.row(getattr(cell, name) for cell in found.cells)
        yield f"- {title}: {verdict or NO_VERDICT}"


def _marked_cells(found: Assessment):
    yield WINDOWS_NOTE
    for cell in found.cells:
        yield f"### {_label(cell.cell, cell.warm)}"
        yield f"pairs of runs listed: {len(cell.pairs)}; third run due: {_third_due(cell)}"
        for title, judged in (("throughput", cell.throughput), ("bytes per edge", cell.written)):
            yield f"- {title}: {_verdict(judged)}"
            yield from (f"  - {reason}" for reason in judged.reasons)
        short = {a.repetition for a in cell.attempts if a.state != wa.FINISHED}
        for index, pair in sorted(cell.pairs.items()):
            note = " (evidence incomplete, settles nothing)" if index in short else ""
            clocks = ", ".join(
                f"{clock} {_number(value.factor)}" for clock, value in pair.clocks.items()
            )
            without = (
                pair.without_windows_absent
                if pair.without_windows is None
                else _number(pair.without_windows)
            )
            yield f"- run {index}{note}: {clocks}; end to end without quiet windows {without}"
            yield f"  - redb {pair.windows[0]}; rocksdb {pair.windows[1]}"
            written = cell.bytes.get(index)
            if written is None:
                yield "  - bytes: not available"
                continue
            yield (
                f"  - bytes: process {_number(written.factor)}, device "
                f"{_number(written.device_factor)}; without the step "
                f"{_number(written.without_step)} ({write_bytes.STEP_NOTE})"
            )


def _flags(found: Assessment, plan):
    for flag in found.flags:
        states = ", ".join(f"{clock} {state}" for clock, state in flag.states.items())
        machines = [plan.get(flag.machine, flag.machine)]
        # A cell that runs on two machines has a line for each, also with no record at all.
        if flag.machine is None and flag.cell.machines == 2 and flag.warm in flag.cell.warm_states:
            missing = {(f.cell, f.warm) for f in found.flags if f.machine is not None}
            if (flag.cell, flag.warm) not in missing:
                machines = ["first machine", "second machine"]
        for machine in machines:
            yield f"- {_label(flag.cell, flag.warm)}, {machine or 'any machine'}: {states}"
            yield f"  - runs with disk waits: {len(flag.synced)} pairs; without: " + (
                "1 pair" if flag.unwaited is not None else "none"
            )
            yield from (f"  - {reason}" for reason in flag.reasons)
        for mark in flag.marks:
            state = {True: "marked", False: "not marked", None: "unknown"}[mark.marked]
            yield (
                f"  - bytes passed to write calls, {mark.engine} run {mark.repetition}: {state}"
                f"{f' ({mark.reason})' if mark.reason else ''}; with waits {mark.synced}, "
                f"without {mark.unwaited}"
                f"{f'; {mark.classes_absent}' if mark.classes_absent else ''}"
            )


def _hypothesis_lines(found: Assessment, plan, mapping):
    yield f"outcome: {found.hypothesis or 'not shown'}; runs read: {len(found.hypothesis_runs)}"
    read = f"redb {mapping[0]}, rocksdb {mapping[1]}" if mapping else "no stated commit"
    yield (
        "written: derived from the input, as puts on every write path; flushed: observed in the "
        f"engine's records; the product's puts read at: {read}"
    )
    yield from (f"- {reason}" for reason in found.hypothesis_reasons)
    if found.hypothesis is None:
        return
    for run in found.hypothesis_runs:
        yield (
            f"- {_label(run.cell, run.warm)}, {plan.get(run.machine)}, run {run.repetition}: "
            f"flushed over written, entries {_number(run.entries)}, bytes {_number(run.bytes)}"
        )


def _other_bytes(found: Assessment):
    """The log is inside the remainder: the engine states no bytes of its log."""
    judged = [
        run
        for run in found.admitted
        if run.engine == hyp.ROCKSDB and run.cell.kind in write_flags.KINDS
    ]
    whole = sum(
        cell.machines * len(cell.warm_states)
        for cell in write_cells.cells()
        if cell.kind in write_flags.KINDS
    )
    first = sum(run.repetition != write_flags.THIRD for run in judged)
    yield f"runs: {len(judged)}; first runs {first} of {whole}"
    try:
        files = sum(
            write_records.measured(run.figures, name) for run in judged for name in hyp.FILE_BYTES
        )
        other = sum(write_records.measured(run.figures, hyp.OTHER_BYTES) for run in judged)
    except Refused as refused:
        yield f"totals not available: {refused}"
        return
    if not judged:
        yield "totals not available: no run"
        return
    yield f"- flush and compaction bytes: {files}"
    yield f"- log and everything else, by subtraction: {other}"
    if first < whole:
        yield "- not the whole set of runs, so which of the two dominates is not stated"
    elif other > files:
        yield (
            "- the remainder, which holds the log, is larger than flush and compaction together; "
            "if the log dominates, the model's conclusion inverts"
        )
    else:
        yield "- flush and compaction are not less than the remainder that holds the log"


def _ordered(runs, plan):
    return sorted(
        runs, key=lambda r: (plan.get(r.machine, r.machine), r.repetition, r.engine, r.sha256)
    )


def _by_base(found: Assessment, plan):
    """Edges per second of every run, for one kind of write over the base sizes."""
    yield WINDOWS_NOTE
    groups = {}
    for cell in write_cells.cells():
        for warm in cell.warm_states:
            groups.setdefault(replace(cell, base=0), {}).setdefault(warm, []).append(cell)
    for group, warms in groups.items():
        for warm, cells in sorted(warms.items()):
            yield f"### {_label(group, warm).removeprefix('base 0, ')}"
            for cell in cells:
                mine = [r for r in found.admitted if (r.cell, r.warm) == (cell, warm)]
                yield f"- base {cell.base}: {len(mine)} runs"
                for run in _ordered(mine, plan):
                    yield (
                        f"  - {plan.get(run.machine)}, run {run.repetition}, {run.engine}: "
                        f"foreground {_rate(run, 'foreground_nanos')}, "
                        f"end to end {_rate(run, 'end_to_end_nanos')}, "
                        f"{write_rows.window_note(run)}"
                    )


def _per_input(run, more, size) -> str:
    """The bytes written over the derived encoded put bytes, without and with the step's `more`."""
    try:
        written = write_records.measured(run.figures, "process_written_bytes")
    except Refused as refused:
        return str(refused)
    through = "not available" if more is None else _number(Fraction(written + more, size))
    return (
        f"{_number(Fraction(written, size))}, through full compaction {through} "
        f"({size} derived encoded put bytes; writes observed)"
    )


def _run_figures(run, inputs, plan, note):
    apply = next(phase for phase in run.phases if phase["kind"] == "apply")["figures"]
    step = inputs.evidence.steps.get(run.sha256)
    absent = write_bytes.unavailable(step)
    if absent is None:
        through = _per_edge(run, "process_written_bytes", step.process_written_bytes)
    else:
        through = f"{NOT_YET if step is None else 'not available'}: {absent}"
    yield f"- {plan.get(run.machine)}, run {run.repetition}, {run.engine}{note}"
    for title, figures, names in (
        ("commit latency", apply, LATENCY),
        ("peak resident bytes", run.figures, ("peak_resident_bytes",)),
        ("work", run.figures, CLASSES),
        ("allocated growth", run.figures, ("store_grown_bytes",)),
        ("backlog at the last commit", apply, BACKLOG),
    ):
        shown = ", ".join(
            f"{NAMED.get(name, name)} {_figure(figures, name)}" for name in names
        )
        yield f"  - {title}: {shown}"
    yield f"  - bytes written per edge: {_per_edge(run, 'process_written_bytes')}"
    of_input = inputs.written.get(run.sha256)
    per_input = NOT_YET
    if of_input is not None and of_input.bytes:
        more = None if absent else step.process_written_bytes
        per_input = _per_input(run, more, of_input.bytes)
    yield f"  - bytes written per derived encoded put byte: {per_input}"
    yield f"  - growth per edge: {_per_edge(run, 'store_grown_bytes')}"
    yield f"  - bytes written per edge through full compaction: {through}"
    if step is not None and step.reopen_table_bytes is not None:
        yield (
            "  - tables the step's reopen made, counted in neither of the above: "
            f"unsampled_reopen_table_bytes {step.reopen_table_bytes}"
        )
    yield f"  - rate over the tenths: {_tenths(apply)}"


def _per_cell(found: Assessment, inputs, plan):
    """Every run's figures, those of a counted run that is not admitted or of an excluded one
    marked as such."""
    notes = {run.sha256: "" for run in found.admitted}
    if found.refusal is None:
        invalid = {entry["id"] for entry in inputs.admission.invalid}
        for attempt in inputs.evidence.attempts:
            why = "excluded" if attempt.id in found.decisions else attempt.state
            if why == wa.FINISHED and attempt.id in invalid:
                why = "invalid by admission"
            if why != wa.FINISHED and attempt.record_sha256 is not None:
                notes[attempt.record_sha256] = f" (not admitted: {why})"
    shown = [run for run in inputs.evidence.runs if run.sha256 in notes]
    for cell in write_cells.cells():
        for warm in cell.warm_states:
            mine = [r for r in shown if (r.cell, r.warm) == (cell, warm)]
            admitted = sum(not notes[r.sha256] for r in mine)
            yield f"### {_label(cell, warm)}"
            yield f"admitted runs: {admitted}" if admitted else "no admitted record"
            for run in _ordered(mine, plan):
                yield from _run_figures(run, inputs, plan, notes[run.sha256])


def _claimed(lists) -> set:
    """The ids on which a list states a decision, from whatever can be read of refused evidence."""
    claimed = set()
    for text in lists.values():
        try:
            entries = write_records.load_json(text)["attempts"]
            claimed |= {entry["id"] for entry in entries if entry["decision"] is not None}
        except (ValueError, TypeError, KeyError, RecursionError):
            continue
    return claimed


def _attempts(found: Assessment, inputs):
    evidence = _sorted(inputs.evidence)
    yield f"attempts: {len(evidence.attempts)}; admitted only if finished, not excluded and valid by admission"
    damaged = _damaged_unnamed(evidence.attempts)
    named = {a.record_sha256 for a in evidence.attempts}
    stray = ", ".join(sorted(name for name, sha256, _ in inputs.unread if sha256 not in named))
    claimed = _claimed(inputs.lists) if found.refusal else set()
    for attempt in evidence.attempts:
        decision = found.decisions.get(attempt.id)
        excluded = decision is not None
        if attempt.state == wa.FINISHED and not excluded and attempt.id not in claimed:
            continue
        record = attempt.record_sha256 or "none"
        if attempt.id in damaged:
            candidates = f"may be among: {stray}" if stray else "no unread file can be it"
            record = f"damaged, with no hash ({candidates})"
        yield (
            f"- {attempt.id}: {attempt.cell}, {attempt.engine}, {attempt.machine}, run "
            f"{attempt.repetition}, ended {attempt.state}{', excluded' if excluded else ''}; "
            f"record {record}"
        )
        if attempt.id in claimed:
            yield "  - a list states a decision, which refused evidence does not apply"
        if excluded:
            # Quoted, so that a text of several lines stays on its own line.
            yield "  - decision: " + "; ".join(
                f"{name.replace('_', ' ')} {json.dumps(getattr(decision, name))}"
                for name in write_lists.DECISION
            )


def _evidence(found: Assessment, inputs):
    yield f"refused: {found.refusal}" if found.refusal else "accepted"
    for name, sha256, why in sorted(inputs.unread):
        of = sorted(a.id for a in inputs.evidence.attempts if a.record_sha256 == sha256)
        attempt = f"of the attempt {', '.join(of)}" if of else "of no attempt by its hash"
        damaged = _damaged_unnamed(inputs.evidence.attempts)
        if not of and damaged:
            attempt += f", perhaps of one that ended record damaged: {', '.join(damaged)}"
        yield f"- record not read, {name}, {attempt}: {why}"
    yield from (f"- no attempts file of the machine {name}" for name in inputs.no_file)
    yield from (f"- denominators report not used, {name}: {why}" for name, why in inputs.rejected)


def _admission(inputs: Inputs):
    found = inputs.admission
    if found is None:
        yield "no admission result"
        return
    yield f"set: {'invalid' if found.reasons else 'valid'}"
    yield f"the run plan's sha256 as admission states it, not checked: {found.plan_sha256}"
    yield from (f"- set: {_line(why)}" for why in found.reasons)
    yield from (f"- third run not taken: {_line(run)}" for run in found.third_runs_not_taken)
    for entry in sorted(found.invalid, key=lambda e: (e["id"] or "", e["record_sha256"] or "")):
        yield (
            f"- invalid: {_line(entry['id'] or 'no attempt')}, record "
            f"{_line(entry['record_sha256'] or 'none')}: {_line('; '.join(entry['reasons']))}"
        )
    for name in ("environment", "lock"):
        stated = Counter(entry[name] for entry in found.entries if entry[name] is not None)
        yield from (
            f"- {name} {_line(identifier)}: {count} entries"
            for identifier, count in sorted(stated.items())
        )


def _line(text: str) -> str:
    """A text from a file, kept on one line of the report."""
    return " ".join(text.split())


def render(inputs: Inputs) -> str:
    found = assess(inputs)
    plan = {identity: name for name, identity in inputs.evidence.machines.items()}
    sections = [
        ("Evidence", _evidence(found, inputs)),
        ("Admission", _admission(inputs)),
        ("Verdicts", _rows(found)),
        ("Cells with a pass mark", _marked_cells(found)),
        ("Red flag warning: a gain that only the disk waits explain", _flags(found, plan)),
        (
            "Hypothesis: repeated writes collapse before a flush",
            _hypothesis_lines(found, plan, inputs.put_mapping),
        ),
        ("Flush and compaction against the rest", _other_bytes(found)),
        ("Edges per second against base size", _by_base(found, plan)),
        ("Figures of each cell", _per_cell(found, inputs, plan)),
        ("Attempts that did not finish or are excluded", _attempts(found, inputs)),
        ("What these figures do not show", (f"- {limit}" for limit in LIMITS)),
    ]
    lines = ["# Paired write benchmark"]
    for title, body in sections:
        lines += ["", f"## {title}", *body]
    return "\n".join(lines) + "\n"


PLAN = ("names", "machines", "third_machine", "filter_proof")
OPTIONAL = ("put_mapping_read",)


def _derived(folder: Path, runs, unread) -> tuple[dict, tuple]:
    """`{record's sha256: write_derived.Written}` of the reports in the folder, if there is one,
    and the reports that are not used, which touch no figure but their own run's."""
    given = {run.sha256: run for run in runs}
    found, rejected = {}, []
    for path in write_collect.published(folder) if folder.is_dir() else ():
        sha256 = path.name.removesuffix(".txt")
        if sha256 in unread:
            continue
        try:
            if sha256 not in given or path.name == sha256:
                raise Refused("named for no record")
            found[sha256] = write_derived.read(path.read_text(), given[sha256])
        # Whatever one file makes fail stays with that file, which is listed with why.
        except Exception as refused:
            rejected.append((path.name, str(refused)))
    return found, tuple(rejected)


def load(folder: Path, frozen_profile: str) -> Inputs:
    """The inputs in a folder. A plan that is not as expected refuses the whole command."""
    try:
        # A key stated twice would let the later one replace the earlier unseen.
        plan = write_records.load_json((folder / "plan.json").read_text())
        if not set(PLAN) <= set(plan) <= {*PLAN, *OPTIONAL}:
            raise Refused(f"the plan holds {sorted(plan)}")
        names = {}
        for name, stated in plan["names"].items():
            stated = dict(stated)
            warm = stated.pop("warm")
            names[name] = (write_cells.Cell(**stated), warm)
        for name in ("machines", "filter_proof", "put_mapping_read"):
            if not isinstance(plan.get(name, {}), dict):
                raise Refused(f"the plan's {name} is not an object")
        mapping = None
        if "put_mapping_read" in plan:
            read = plan["put_mapping_read"]
            if set(read) != set(ENGINES):
                raise Refused("the plan's put_mapping_read is not a commit for each engine")
            mapping = tuple(read[engine] for engine in ENGINES)
        files = [path.read_text() for path in sorted((folder / "attempts").iterdir())]
        attempts = wa.read_attempts(files)
        # The first line of each file, which was just read, names its machine.
        filed = {write_records.load_json(text.splitlines()[0])["machine"] for text in files}
        no_file = tuple(sorted(set(plan["machines"]) - filed))
        listed = folder / "lists"
        lists = {}
        if listed.is_dir():
            lists = {path.name: path.read_text() for path in sorted(listed.iterdir())}
        runs, unread, turned_down = [], [], {}
        for path in write_collect.published(folder / "records"):
            data = path.read_bytes()
            try:
                runs.append(write_records.read_run(data.decode(), frozen_profile))
            except Exception as refused:
                unread.append((path.name, hashlib.sha256(data).hexdigest(), str(refused)))
                turned_down[unread[-1][1]] = write_steps.named(data)
        hashes = {sha256 for _, sha256, _ in unread}
        steps, faults = write_steps.read(
            folder / "compactions", runs, turned_down, attempts, plan["machines"])
        written, rejected = _derived(folder / "denominators", runs, hashes)
        started = write_steps.started(folder / "observations", attempts)
        admission = write_admission.read((folder / "admission.json").read_text())
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as error:
        raise Refused(f"the folder cannot be read: {error!r}") from error
    evidence = write_runs.Evidence(
        tuple(runs), attempts, names, plan["third_machine"], plan["machines"], steps,
        faults, started,
    )
    return Inputs(
        evidence,
        plan["filter_proof"],
        written=written,
        rejected=rejected,
        put_mapping=mapping,
        unread=tuple(unread),
        no_file=no_file,
        lists=lists,
        admission=admission,
    )


def main(arguments=None) -> int:
    parser = argparse.ArgumentParser(description="Print the report of the paired write benchmark.")
    parser.add_argument("folder", type=Path)
    parser.add_argument("--frozen-profile", required=True)
    options = parser.parse_args(arguments)
    try:
        inputs = load(options.folder, options.frozen_profile)
    except Refused as refused:
        print(f"no report: {refused}", file=sys.stderr)
        return 1
    sys.stdout.write(render(inputs))
    return 0


if __name__ == "__main__":
    sys.exit(main())
