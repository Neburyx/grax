"""The warning on a gain that only the disk waits explain, and the mark on the bytes behind it.

Each cell with disk waits that commits in bulk or one edge at a time is set beside the same cell
run without them, on one machine. The warning is raised where RocksDB is at least twice as fast
with the waits and less than 1.2 times as fast without them, on either clock. A cell that cannot be
set beside its twin is not evaluated, which is not the same as not raised.

The mark says that one engine's two runs passed amounts of bytes to their write calls that differ
by more than a tenth of the smaller, so they did not do the same work. It changes no result.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from fractions import Fraction

import write_cells
import write_rows
from write_records import ENGINES, Refused, Run, measured

RAISED = "raised"
NOT_RAISED = "not_raised"
NOT_EVALUATED = "not_evaluated"
SYNCED_MARK = 2
UNWAITED_MARK = Fraction(6, 5)
KINDS = (write_cells.BULK, write_cells.SINGLE_COMMIT)
# The third run of a bulk cell, which may be on a machine that already has a first one.
THIRD = 2
TOTAL = "process_wchar_bytes"
# Only an engine with a log of its own says how the total divides.
CLASSES = (
    "engine_flushed_bytes",
    "engine_recovery_flushed_bytes",
    "engine_compacted_bytes",
    "log_and_everything_else_by_subtraction_bytes",
)
LOGGING_ENGINE = "rocksdb"


@dataclass(frozen=True)
class Mark:
    engine: str
    repetition: int
    # `None` when the two totals cannot be compared; `reason` says why.
    marked: bool | None
    reason: str | None
    # Each run's figures by name: the total, and the classes where the engine states them. A class
    # that is not stated is absent, and `classes_absent` says why.
    synced: dict
    unwaited: dict
    classes_absent: str | None


@dataclass(frozen=True)
class Comparison:
    # The cell with disk waits.
    cell: write_cells.Cell
    warm: bool
    machine: str | None
    # By clock name.
    states: dict
    # Why something could not be evaluated. Empty when every state rests on all the evidence.
    reasons: tuple
    # `{repetition: {clock: factor}}` with waits, and `{clock: factor}` without.
    synced: dict
    unwaited: dict | None
    marks: tuple


def _checked(runs) -> dict:
    """The runs by cell and warm state, or a refusal of them all: a run counted twice could stand in
    for one that is missing."""
    if len({run.sha256 for run in runs}) != len(runs):
        raise Refused("a record is given twice")
    seen, firsts, by_cell = set(), set(), {}
    for run in runs:
        judged_cell = run.cell.kind == write_cells.BULK
        # Only a cell with a pass mark runs more than once. Halves of different runs of any other
        # must not meet as a pair.
        if run.repetition not in range(THIRD + 1 if judged_cell else 1):
            raise Refused(f"a run this cell does not have: repetition {run.repetition}")
        once = (run.cell, run.warm, run.engine, run.repetition)
        if once in seen:
            raise Refused(f"a run given twice: {run.cell} warm={run.warm} {run.engine}")
        seen.add(once)
        if judged_cell and run.repetition != THIRD:
            first = (run.cell, run.warm, run.engine, run.machine)
            if first in firsts:
                raise Refused(f"two first runs on one machine: {run.cell} warm={run.warm}")
            firsts.add(first)
        by_cell.setdefault((run.cell, run.warm), []).append(run)
    return by_cell


def _work(run: Run) -> tuple:
    """What two runs must share to be the same work, with and without disk waits."""
    stated = json.loads(run.stated_cell)
    for name in ("name", "disk_waits"):
        stated.pop(name, None)
    return json.dumps(stated, sort_keys=True), run.commits, run.driver_source, run.build_commit


def _figures(run: Run) -> tuple[dict, str | None]:
    """The total a run passed to write calls and its classes, with why the classes are absent."""
    total = measured(run.figures, TOTAL)
    if total == 0:
        raise Refused(f"the figure {TOTAL} is zero")
    if run.engine == LOGGING_ENGINE:
        return {TOTAL: total, **{name: measured(run.figures, name) for name in CLASSES}}, None
    for name in CLASSES:
        figure = run.figures.get(name)
        if not isinstance(figure, dict) or figure.get("state") != "inapplicable":
            raise Refused(f"the figure {name} of {run.engine} is not stated as inapplicable")
    return {TOTAL: total}, f"{run.engine} keeps no log of what it writes: only the total"


def _mark(synced: Run, unwaited: Run) -> Mark:
    found, absent, reason = [{}, {}], None, None
    for at, run in enumerate((synced, unwaited)):
        try:
            found[at], absent = _figures(run)
        except Refused as refused:
            reason = str(refused)
    if _work(synced) != _work(unwaited):
        reason = "the two runs are not of the same work"
    marked = None
    if reason is None:
        lower, higher = sorted(figures[TOTAL] for figures in found)
        # Whole numbers, so that exactly a tenth is not marked.
        marked = (higher - lower) * 10 > lower
    return Mark(synced.engine, synced.repetition, marked, reason, *found, absent)


def _pair(runs: dict, what: str) -> dict:
    """The factors of the two runs of `{engine: run}`."""
    if set(runs) != set(ENGINES):
        raise Refused(f"{what} needs one run of each engine, has {sorted(runs)}")
    return write_rows.factors(runs["redb"], runs["rocksdb"])


def _state(synced: dict, unwaited, clock: str, whole: bool) -> str:
    if unwaited is None:
        return NOT_EVALUATED
    flat = unwaited[clock] < UNWAITED_MARK
    # Any one pair raises it, whatever else is missing.
    if flat and any(factors[clock] >= SYNCED_MARK for factors in synced.values()):
        return RAISED
    return NOT_RAISED if whole else NOT_EVALUATED


def _compare(cell, warm, machine, synced_runs, unwaited_runs, filter_proof) -> Comparison:
    """One cell, warm state and machine. `unwaited_runs` are those of this machine or of any."""
    reasons, synced, unwaited, marks = [], {}, None, []
    here = {run.engine: run for run in unwaited_runs if run.machine == machine}
    elsewhere = any(run.machine != machine for run in unwaited_runs)
    mine = [run for run in synced_runs if run.machine == machine]
    repetitions = sorted({run.repetition for run in mine})
    if not repetitions or repetitions[0] == THIRD:
        reasons.append("no first pair with disk waits on this machine")
    proof = filter_proof.get(machine)
    if not here:
        reasons.append(
            "the run without disk waits is on another machine"
            if elsewhere
            else "no run without disk waits"
        )
    # A failed proof is why no run without disk waits was made, so it is told either way.
    if proof is False:
        reasons.append("the filter's proof did not hold")
    elif here and proof is None:
        reasons.append("no statement that the filter's proof held on this machine")
    elif here:
        try:
            unwaited = _pair(here, "the run without disk waits")
        except Refused as refused:
            reasons.append(str(refused))
    for repetition in repetitions:
        found = {run.engine: run for run in mine if run.repetition == repetition}
        for engine in ENGINES:
            if engine in found and engine in here:
                marks.append(_mark(found[engine], here[engine]))
        try:
            factors = _pair(found, f"run {repetition}")
            if any(_work(found[e]) != _work(here[e]) for e in found if e in here):
                raise Refused(f"run {repetition} and the run without disk waits differ in work")
            synced[repetition] = factors
        except Refused as refused:
            reasons.append(str(refused))
    whole = not reasons
    states = {name: _state(synced, unwaited, name, whole) for name, _ in write_rows.CLOCKS}
    return Comparison(
        cell, warm, machine, states, tuple(reasons), synced, unwaited, tuple(marks)
    )


def compare(runs, filter_proof) -> tuple[Comparison, ...]:
    """Every cell that can raise the warning, per warm state and machine.

    `runs` are all the records that may enter a verdict. `filter_proof` is
    `{machine identity: bool}`: whether the proof that the filter removes the disk waits held there.
    """
    if any(type(held) is not bool for held in filter_proof.values()):
        raise Refused("the filter's proof is stated as neither held nor not")
    by_cell = _checked(tuple(runs))
    found = []
    for cell in write_cells.cells():
        if cell.kind not in KINDS:
            continue
        twin = replace(cell, disk_waits=False)
        for warm in (False, True):
            if warm not in cell.warm_states:
                states = dict.fromkeys((name for name, _ in write_rows.CLOCKS), NOT_EVALUATED)
                reason = ("this cell is not run warmed",)
                found.append(Comparison(cell, warm, None, states, reason, {}, None, ()))
                continue
            synced = by_cell.get((cell, warm), [])
            unwaited = by_cell.get((twin, warm), [])
            machines = sorted({run.machine for run in synced + unwaited}) or [None]
            for machine in machines:
                found.append(_compare(cell, warm, machine, synced, unwaited, filter_proof))
            if machines != [None] and len(machines) < cell.machines:
                states = dict.fromkeys((name for name, _ in write_rows.CLOCKS), NOT_EVALUATED)
                reason = ("no run of this cell from a second machine",)
                found.append(Comparison(cell, warm, None, states, reason, {}, None, ()))
    return tuple(found)
