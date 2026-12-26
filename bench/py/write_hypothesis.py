"""Whether repeated writes to one key collapse before they are flushed.

For the families whose keys are written again and again, taken together, what the engine flushed is
set against what was written to it: entries, and key plus value bytes. Validated if both ratios are
under a half in every judged run, falsified if both are a half or more in every one. Anything else,
and any evidence that is missing or does not fit, is not decided.

The judged runs are the RocksDB runs of every bulk and single-commit cell with disk waits.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from fractions import Fraction

import write_cells
import write_flags
from write_records import Refused, Run, measured

VALIDATED = "validated"
FALSIFIED = "falsified"
NOT_DECIDED = "not_decided"
MARK = Fraction(1, 2)
FAMILIES = ("meta", "degree", "self_loop_degree", "stat_reltype_count")
# Every commit writes these, and a flush takes every family that holds anything, so each of them has
# one table from each counted flush job. A store without self-loops never writes the fourth.
ALWAYS = ("meta", "degree", "stat_reltype_count")
# A flush that was asked for is the open's of its own record, which is outside the writes.
COUNTED = ("engine", "close")
# The engine's words for why, by the cause the driver files them under.
REASONS = {
    "engine": ("Write Buffer Full", "Write Buffer Manager", "WAL Full"),
    "close": ("Manual Flush",),
    "requested": ("Manual Flush",),
}
ENGINE_FLUSHES = 3
# The engine states a raw key with its own bytes beside the key.
ENGINE_KEY_BYTES = 8
ROCKSDB = "rocksdb"
# Shown beside the ratios, and judged by nothing.
OTHER_BYTES = "log_and_everything_else_by_subtraction_bytes"
FILE_BYTES = (
    "engine_flushed_bytes",
    "engine_recovery_flushed_bytes",
    "engine_compacted_bytes",
)


@dataclass(frozen=True)
class Judged:
    cell: write_cells.Cell
    warm: bool
    machine: str
    repetition: int
    sha256: str
    # Flushed over written.
    entries: Fraction
    bytes: Fraction
    # Flush and compaction bytes, and what is left of all bytes beside them (the log among it).
    # `None` when the record does not give them.
    file_bytes: int | None
    other_bytes: int | None


@dataclass(frozen=True)
class Hypothesis:
    outcome: str
    # Why it is not decided. Empty for the other two outcomes.
    reasons: tuple
    runs: tuple


def _count(holder, name, least=0) -> int:
    value = holder.get(name) if isinstance(holder, dict) else None
    if type(value) is not int or value < least:
        raise Refused(f"no {name}")
    return value


def stated_flushes(records, log) -> tuple[list, list, dict]:
    """The family names, flush rows and jobs by cause of a record's engine records, checked as
    far as they can be without judging the run."""
    if not isinstance(records, dict) or not isinstance(log, str):
        raise Refused("no records of the engine")
    if not re.fullmatch("[0-9a-f]{64}", log):
        raise Refused("no hash of the engine's log")
    families, rows = records.get("families"), records.get("flushed")
    jobs = records.get("flush_jobs")
    if not (isinstance(families, list) and isinstance(rows, list) and isinstance(jobs, dict)):
        raise Refused("the engine's records are not whole")
    names = [family.get("name") if isinstance(family, dict) else None for family in families]
    if any(type(name) is not str for name in names) or len(set(names)) != len(names):
        raise Refused("the families are not each named once")
    for cause in jobs:
        if cause not in REASONS:
            raise Refused(f"a flush cause that is not known: {cause}")
        _count(jobs, cause, 1)
    return names, rows, jobs


def summed_flushes(names, rows, jobs) -> tuple[dict, Counter]:
    """`{family: [entries, key plus value bytes]}` of the flushes during the writes, for every
    family named, and the tables of each family and cause."""
    found = {name: [0, 0] for name in names}
    seen, causes, tables = set(), set(), Counter()
    for row in rows:
        if not isinstance(row, dict):
            raise Refused("a flush that cannot be read")
        family, cause, reason = (row.get(name) for name in ("family", "cause", "reason"))
        if family not in names or cause not in REASONS:
            raise Refused(f"a flush of an unknown family or cause: {family}, {cause}")
        if reason not in REASONS[cause]:
            raise Refused(f"a {cause} flush for another reason: {reason}")
        if (family, cause, reason) in seen:
            raise Refused(f"a flush is stated twice: {family}, {cause}, {reason}")
        seen.add((family, cause, reason))
        causes.add(cause)
        of_row = _count(row, "tables", 1)
        tables[family, cause] += of_row
        entries = _count(row, "entries", of_row)
        if cause == "requested" and (family, of_row, entries) != ("meta", 1, 1):
            raise Refused("a flush that was asked for, and is not of the one record of an open")
        key = _count(row, "raw_key_bytes", entries * ENGINE_KEY_BYTES)
        value = _count(row, "raw_value_bytes")
        if cause in COUNTED:
            found[family][0] += entries
            found[family][1] += key - entries * ENGINE_KEY_BYTES + value
    if causes != set(jobs):
        raise Refused("the flushes and the flush jobs are not of the same causes")
    for (family, cause), of_family in tables.items():
        if of_family > jobs[cause]:
            raise Refused(f"{family} has more {cause} tables than there were jobs")
    return found, tables


def _flushed(run: Run) -> dict:
    """Entries and bytes flushed during the writes, by judged family."""
    names, rows, jobs = stated_flushes(run.engine_records, run.engine_log_sha256)
    missing = [name for name in FAMILIES if name not in names]
    if missing:
        raise Refused(f"the engine's records have no family {', '.join(missing)}")
    if jobs.get("engine", 0) < ENGINE_FLUSHES:
        raise Refused(f"under {ENGINE_FLUSHES} flushes started by the engine")
    if jobs.get("close") != 1:
        raise Refused("not one flush by the close")
    if jobs.get("requested", 0) > 1:
        raise Refused("more than one flush that was asked for")

    found, tables = summed_flushes(names, rows, jobs)
    for family in ALWAYS:
        # A flush that is not told of would lower what was flushed.
        if any(tables[family, cause] != jobs[cause] for cause in COUNTED):
            raise Refused(f"{family} has not one table from each flush job")
    return {name: found[name] for name in FAMILIES}


def _ratios(run: Run, written) -> tuple[Fraction, Fraction]:
    """Flushed over written, in entries and in bytes.

    `written` is `{family: (puts, their key plus value bytes, the keys each commit wrote, summed)}`
    of the run's writes, on every write path. A commit keeps one version of a key, so no more
    entries than the last count can be flushed.
    """
    if not isinstance(written, dict) or set(written) != set(FAMILIES):
        raise Refused("what was written is not stated for each family, and no other")
    for stated in written.values():
        whole = type(stated) is tuple and len(stated) == 3
        if not (whole and all(type(n) is int and n >= 0 for n in stated)):
            raise Refused("what was written is not three counts")
        if len({count == 0 for count in stated}) != 1:
            raise Refused("written entries, bytes and keys of a commit are not zero together")
        if stated[2] > stated[0]:
            raise Refused("more keys written by the commits than puts")
    flushed = _flushed(run)
    for family in FAMILIES:
        # Every memtable is flushed by the end, and a flush cannot hold more than was written.
        if (flushed[family][0] == 0) != (written[family][0] == 0):
            raise Refused(f"{family} is in only one of what was written and what was flushed")
        if flushed[family][0] > written[family][2]:
            raise Refused(f"{family} has more entries flushed than its commits wrote keys")
        if flushed[family][1] > written[family][1]:
            raise Refused(f"{family} has more bytes flushed than written")
    totals = [sum(written[family][at] for family in FAMILIES) for at in (0, 1)]
    if 0 in totals:
        raise Refused("nothing was written")
    return tuple(
        Fraction(sum(flushed[family][at] for family in FAMILIES), totals[at]) for at in (0, 1)
    )


def _beside(run: Run) -> tuple[int | None, int | None]:
    try:
        return (
            sum(measured(run.figures, name) for name in FILE_BYTES),
            measured(run.figures, OTHER_BYTES),
        )
    except Refused:
        return None, None


def _judged_runs(by_cell) -> tuple[list, list]:
    """The runs that decide, and why the set of them is not whole."""
    runs, reasons = [], []
    for cell in write_cells.cells():
        if cell.kind not in write_flags.KINDS:
            continue
        for warm in cell.warm_states:
            found = [run for run in by_cell.get((cell, warm), []) if run.engine == ROCKSDB]
            firsts = {run.machine for run in found if run.repetition != write_flags.THIRD}
            if len(firsts) < cell.machines:
                reasons.append(
                    f"{cell} warm={warm}: a run is absent, has {len(firsts)} of {cell.machines}"
                )
            runs += sorted(found, key=lambda run: run.repetition)
    logs = [run.engine_log_sha256 for run in runs if type(run.engine_log_sha256) is str]
    if len(set(logs)) != len(logs):
        reasons.append("two runs name one engine log")
    if len({(run.commits, run.driver_source) for run in runs}) > 1:
        reasons.append("the runs are of different commits or driver sources")
    if any(run.build_commit != run.commits[1] for run in runs):
        reasons.append("a program was not built from its arm's commit")
    return runs, reasons


def judge(runs, written) -> Hypothesis:
    """The hypothesis over every judged run.

    `runs` are all the records that may enter a verdict. `written` is
    `{a record's hash: {family: (puts, bytes, keys of the commits)}}` for the judged runs.
    """
    runs = tuple(runs)
    by_cell = write_flags.checked(runs)
    if set(written) - {run.sha256 for run in runs}:
        raise Refused("a statement of what was written for a record that is not given")
    decisive, reasons = _judged_runs(by_cell)
    judged = []
    for run in decisive:
        at = f"{run.cell} warm={run.warm} on {run.machine}, run {run.repetition}"
        try:
            if run.sha256 not in written:
                raise Refused("no statement of what was written")
            entries, size = _ratios(run, written[run.sha256])
        except Refused as refused:
            reasons.append(f"{at}: {refused}")
            continue
        judged.append(
            Judged(
                run.cell, run.warm, run.machine, run.repetition, run.sha256, entries, size,
                *_beside(run),
            )
        )
    outcome = NOT_DECIDED
    if not reasons:
        under = [(found.entries < MARK, found.bytes < MARK) for found in judged]
        if all(entries and size for entries, size in under):
            outcome = VALIDATED
        elif not any(entries or size for entries, size in under):
            outcome = FALSIFIED
        else:
            reasons.append("the runs or the two measures disagree")
    return Hypothesis(outcome, tuple(reasons), tuple(judged))
