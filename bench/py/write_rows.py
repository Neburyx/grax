"""The verdict on bulk write throughput with disk waits.

RocksDB's rate must be at least three times redb's, in every bulk cell, warm state and clock, each
on its own. Ratios are exact, so a ratio of exactly three passes.
"""

from __future__ import annotations

from dataclasses import dataclass
from fractions import Fraction

import write_cells
from write_records import Refused, Run, measured

MARK = 3
CLOCKS = (("foreground", "foreground_nanos"), ("end_to_end", "end_to_end_nanos"))
WINDOW = "quiescence_window_nanos"
PASS = "pass"
FAIL = "fail"


@dataclass(frozen=True)
class Clock:
    factor: Fraction
    passed: bool


@dataclass(frozen=True)
class Pair:
    cell: write_cells.Cell
    warm: bool
    # By clock name.
    clocks: dict
    # The end-to-end factor with the waits' quiet windows taken out: shown, and judged by nothing.
    without_windows: Fraction | None
    without_windows_absent: str | None
    # redb's and RocksDB's quiet windows, as `window_note` words them.
    windows: tuple

    @property
    def passed(self) -> bool:
        return all(clock.passed for clock in self.clocks.values())


@dataclass(frozen=True)
class Row:
    # `None` when the evidence does not allow one; `reasons` says why.
    verdict: str | None
    reasons: tuple
    pairs: tuple


def _positive(run: Run, name: str) -> int:
    value = measured(run.figures, name)
    if value == 0:
        raise Refused(f"the figure {name} is zero")
    return value


def _window(run: Run, figures: dict) -> int:
    figure = figures.get(WINDOW)
    # redb has no background work to wait for, and so no window.
    if run.engine == "redb" and isinstance(figure, dict) and figure.get("state") == "inapplicable":
        return 0
    return measured(figures, WINDOW)


def windows(run: Run) -> list[int]:
    """The quiet windows that are inside a run's end-to-end clock, one for each wait."""
    found = [_window(run, run.figures)]
    # A wait before the first commit is outside the clock.
    written = False
    for phase in run.phases:
        written = written or phase["kind"] == "apply"
        if written and phase["kind"] == "quiesce":
            found.append(_window(run, phase["figures"]))
    return [length for length in found if length]


def window_note(run: Run) -> str:
    """The length of each quiet window inside a run's end-to-end clock."""
    try:
        found = windows(run)
    except Refused as refused:
        return f"quiet windows unknown: {refused}"
    if not found:
        return "no quiet window"
    return f"quiet windows {' + '.join(map(str, found))} ns"


def _end_to_end_without_windows(run: Run) -> int:
    nanos = _positive(run, "end_to_end_nanos") - sum(windows(run))
    if nanos <= 0:
        raise Refused("the quiet windows are no shorter than the clock")
    return nanos


def _factor(redb: Run, rocksdb: Run, nanos) -> Fraction:
    """RocksDB's edges per nanosecond over redb's."""
    rates = [Fraction(_positive(run, "applied_edges"), nanos(run)) for run in (rocksdb, redb)]
    return rates[0] / rates[1]


def factors(redb: Run, rocksdb: Run) -> dict:
    """A matched pair's factor on each clock, for any cell; the caller says what it means."""
    if (redb.engine, rocksdb.engine) != ("redb", "rocksdb"):
        raise Refused("not one run of each engine")
    if redb.stated_cell != rocksdb.stated_cell:
        raise Refused("the two runs are of different cells")
    if (redb.machine, redb.boot) != (rocksdb.machine, rocksdb.boot):
        raise Refused("the two runs are of different machines or boots")
    if redb.session != rocksdb.session:
        raise Refused("the two runs are of different sessions")
    if redb.commits != rocksdb.commits:
        raise Refused("the two runs compare different commits")
    if redb.driver_source != rocksdb.driver_source:
        raise Refused("the two runs are of different driver sources")
    if (redb.build_commit, rocksdb.build_commit) != redb.commits:
        raise Refused("a program was not built from its arm's commit")
    if any(phase["kind"] == "lookup" for phase in redb.phases):
        raise Refused("a cell with a lookup phase, whose time these clocks would hold")
    for run in (redb, rocksdb):
        # Without it, nothing shows that the end-to-end clock ran until the engine was quiet.
        _window(run, run.figures)
    found = {}
    for name, figure in CLOCKS:
        found[name] = _factor(redb, rocksdb, lambda run: _positive(run, figure))
    return found


def pair(redb: Run, rocksdb: Run) -> Pair:
    """Judges one bulk cell's two runs, one of each engine."""
    found = factors(redb, rocksdb)
    if redb.cell.kind != write_cells.BULK:
        raise Refused("not a bulk cell with disk waits")
    clocks = {name: Clock(factor, factor >= MARK) for name, factor in found.items()}
    try:
        without, absent = _factor(redb, rocksdb, _end_to_end_without_windows), None
    except Refused as refused:
        without, absent = None, str(refused)
    notes = window_note(redb), window_note(rocksdb)
    return Pair(redb.cell, redb.warm, clocks, without, absent, notes)


def row(runs, machine: str) -> Row:
    """The verdict of one machine's runs. Each bulk cell and warm state needs exactly one pair."""
    mine = [run for run in runs if run.machine == machine and run.cell.kind == write_cells.BULK]
    pairs, reasons = [], []
    if len({run.commits for run in mine}) > 1:
        reasons.append("the runs compare different commits")
    if len({run.driver_source for run in mine}) > 1:
        reasons.append("the runs are of different driver sources")
    for cell in write_cells.cells():
        if cell.kind != write_cells.BULK:
            continue
        for warm in cell.warm_states:
            found = [run for run in mine if run.cell == cell and run.warm == warm]
            by_engine = {run.engine: run for run in found}
            at = f"{cell} warm={warm}"
            if len(found) != 2 or len(by_engine) != 2:
                engines = sorted(run.engine for run in found)
                reasons.append(f"{at}: needs one run of each engine, has {engines}")
                continue
            try:
                pairs.append(pair(by_engine["redb"], by_engine["rocksdb"]))
            except Refused as refused:
                reasons.append(f"{at}: {refused}")
    verdict = None
    if not reasons:
        verdict = PASS if all(judged.passed for judged in pairs) else FAIL
    return Row(verdict, tuple(reasons), tuple(pairs))
