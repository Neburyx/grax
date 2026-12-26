"""How many runs stand behind a bulk cell's verdicts, and what they settle.

A cell with a pass mark runs once on each of two machines. A third pair, on a machine named before
any result, runs only if a figure of the first two disagrees with the other on the mark, differs
from it by more than a tenth of the smaller, or lies within a tenth of the mark. Two of the three
then settle each figure, and two failing runs stand whatever a third would have said. A broken limit
of the judged engine fails the cell alone. A counted attempt that gave no figure is never a pass.
Every counted attempt and every run is kept; nothing is averaged.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from fractions import Fraction

import write_attempts as wa
import write_bytes
import write_cells
import write_rows
from write_records import ENGINES, Refused

INCONCLUSIVE = "inconclusive"
CLOCKS = tuple(name for name, _ in write_rows.CLOCKS)
BYTES = "bytes"
FIGURES = (*CLOCKS, BYTES)
# Whose broken limit, filled disk or memory kill counts against the cell. The other engine's shows
# nothing about it: its pair has no figure, and the cell cannot pass.
JUDGED_ENGINE = "rocksdb"
MARKS = {**{name: write_rows.MARK for name in CLOCKS}, BYTES: write_bytes.MARK}


@dataclass(frozen=True)
class Evidence:
    runs: tuple
    attempts: tuple
    # `{cell name: (cell, warm)}`, as the run plan names them.
    names: dict
    # The machine of a third run, fixed before any result exists.
    third_machine: str
    # `{machine's name in the plan and attempts: the machine identity its records state}`.
    machines: dict
    # `{record's sha256: write_bytes.Step}`.
    steps: dict = field(default_factory=dict)
    # Why the step files of a run cannot be held to it, by record hash.
    faults: dict = field(default_factory=dict)
    # `{attempt id: whether its step started}`, as the runner states it; `None` where it says only
    # that the attempt published a record.
    started: dict = field(default_factory=dict)
    # The attempts that a written decision excludes, by id.
    excluded: frozenset = frozenset()
    # The attempts that admission found invalid: one that counts gives no figure.
    invalid: frozenset = frozenset()
    # The record hashes of those admission turned down whose file is there and is not read.
    set_aside: frozenset = frozenset()


@dataclass(frozen=True)
class Judged:
    # `write_rows.PASS`, `write_rows.FAIL`, `INCONCLUSIVE`, or `None` when the evidence does not
    # allow a verdict yet; `reasons` says why it is not a pass.
    verdict: str | None
    reasons: tuple = ()


@dataclass(frozen=True)
class CellRuns:
    cell: write_cells.Cell
    warm: bool
    # On both clocks.
    throughput: Judged
    written: Judged
    third_needed: bool
    # By repetition: the pair's clocks, and its bytes where both steps ran.
    pairs: dict
    bytes: dict
    attempts: tuple
    # Set aside by a written decision; none of their figures enters.
    excluded: tuple


@dataclass
class _Repetition:
    # By figure: whether it passed, or `None` for no vote.
    votes: dict
    # By figure: the factor, where there is one.
    factors: dict = field(default_factory=dict)


class _NoVerdict(Exception):
    pass


def _session(attempt) -> tuple:
    return attempt.cell, attempt.repetition, attempt.machine, attempt.session


def _lost_partner(attempt, evidence: Evidence):
    """The excluded attempt of the other engine under which the machine was lost, or `None`."""
    for lost in evidence.attempts:
        if (
            lost.id in evidence.excluded
            and lost.state == wa.MACHINE_LOST
            and lost.engine != attempt.engine
            and _session(lost) == _session(attempt)
            # An engine that gave figures in this session was not lost with it.
            and not any(
                other.engine == lost.engine
                and other.state in (wa.FINISHED, wa.INCOMPLETE)
                and _session(other) == _session(lost)
                for other in evidence.attempts
            )
        ):
            return lost
    return None


def step_of(evidence: Evidence, attempt):
    """The one reading of an attempt's step: the step, completed or failed, or `None` where none is
    there and none is due. Anything else refuses the whole evidence."""
    sha256 = attempt.record_sha256
    step, said = evidence.steps.get(sha256), evidence.started.get(attempt.id)
    # A step can be lost, so only the runner's own word shows that none ran after a published
    # record on a cell with disk waits. An excluded attempt can have lost its record's hash.
    published = sha256 is not None or (attempt.id in evidence.excluded and said is None
                                       and attempt.id in evidence.started)
    if sha256 in evidence.faults:
        why = evidence.faults[sha256]
    elif step is not None and said is False:
        why = "the runner says no step started, and one is kept"
    elif step is None and (said is True or (
            published and said is not False and attempt.cell in evidence.names
            and evidence.names[attempt.cell][0].disk_waits)):
        why = "a step is due and none is there"
    else:
        return step
    raise Refused(f"the step of the attempt {attempt.id}: {why}")


def checked(evidence: Evidence):
    """The runs that can enter a verdict, by record hash, and the counted attempts, or a refusal of
    the whole evidence."""
    if len(set(evidence.names.values())) != len(evidence.names):
        raise Refused("two names for one cell and warm state")
    if len(set(evidence.machines.values())) != len(evidence.machines):
        raise Refused("two names for one machine")
    if evidence.third_machine not in evidence.machines:
        raise Refused("the third run's machine is not one of the machines")
    given = {run.sha256: run for run in evidence.runs}
    if len(given) != len(evidence.runs):
        raise Refused("a record is given twice")
    by_id = {attempt.id: attempt for attempt in evidence.attempts}
    if len(by_id) != len(evidence.attempts):
        raise Refused("an attempt is given twice")
    released = set()
    for key in sorted(evidence.excluded):
        attempt = by_id.get(key)
        if attempt is not None and attempt.state in wa.EXCUSABLE:
            continue
        # A run with figures goes only with the other half of its pair, one for each lost machine.
        partner = None
        if attempt is not None and attempt.state in (wa.FINISHED, wa.INCOMPLETE):
            partner = _lost_partner(attempt, evidence)
        if partner is None or partner.id in released:
            raise Refused(f"no decision can exclude the attempt {key}")
        released.add(partner.id)
    of_record = {}
    for attempt in evidence.attempts:
        if attempt.cell not in evidence.names:
            raise Refused(f"an attempt at a cell with no stated name: {attempt.cell}")
        if attempt.engine not in ENGINES:
            raise Refused(f"an attempt of an unknown engine: {attempt.engine}")
        if attempt.machine not in evidence.machines:
            raise Refused(f"an attempt on a machine with no stated identity: {attempt.machine}")
        if attempt.record_sha256 is not None:
            if of_record.setdefault(attempt.record_sha256, attempt) is not attempt:
                raise Refused(f"two attempts name one record: {attempt.id}")
    if set(given) - set(of_record):
        raise Refused("a record with no attempt")
    counted = [a for a in evidence.attempts if a.id not in evidence.excluded]
    seen, runs = set(), {}
    for attempt in counted:
        once = (attempt.cell, attempt.engine, attempt.repetition)
        if once in seen:
            raise Refused(f"two counted attempts at one run: {once}")
        seen.add(once)
        # A record of any other end never enters, whatever it says.
        if attempt.state not in (wa.FINISHED, wa.INCOMPLETE):
            continue
        run = given.get(attempt.record_sha256)
        if run is None:
            if attempt.record_sha256 in evidence.set_aside:
                continue
            raise Refused(f"an attempt with figures and no record: {attempt.id}")
        stated = (attempt.cell, attempt.engine, attempt.repetition)
        if stated != (run.name, run.engine, run.repetition):
            raise Refused(f"a record unlike its attempt {attempt.id}")
        if evidence.machines[attempt.machine] != run.machine:
            raise Refused(f"a record of another machine than its attempt's: {attempt.id}")
        if evidence.names[run.name] != (run.cell, run.warm):
            raise Refused(f"a record unlike its cell's name: {run.name}")
        runs[attempt.record_sha256] = run
    if (set(evidence.steps) | set(evidence.faults)) - set(of_record):
        raise Refused("a step of a record that is not given")
    if any(step.failure not in (None, *write_bytes.FAILURES) for step in evidence.steps.values()):
        raise Refused("an unknown end of a step")
    for attempt in evidence.attempts:
        step = step_of(evidence, attempt)
        # A store that filled the disk or ran out of memory in its step did so itself, however
        # the attempt ended.
        if attempt.id in evidence.excluded and step and step.failure in write_bytes.STORE_FAILURES:
            raise Refused(f"the step failed {step.failure}, so no decision can exclude {attempt.id}")
    # A run that admission found invalid gives no figure, so it is not compared with the others.
    invalid = {a.record_sha256 for a in counted if a.id in evidence.invalid}
    for judged in (lambda run: run.commits, lambda run: run.driver_source):
        if len({judged(run) for sha256, run in runs.items() if sha256 not in invalid}) > 1:
            raise Refused("the runs are of different comparisons")
    return runs, counted


def _repetition(evidence, runs, attempts, result: CellRuns, index: int) -> _Repetition | None:
    """What one repetition's two attempts give, or `None` if not both engines were attempted."""
    by_engine = {a.engine: a for a in attempts if a.repetition == index}
    if set(by_engine) != set(ENGINES):
        return None
    redb, rocksdb = by_engine["redb"], by_engine["rocksdb"]
    if redb.machine != rocksdb.machine:
        raise _NoVerdict(f"run {index}: the two engines ran on different machines")
    states = {redb.state, rocksdb.state}
    if by_engine[JUDGED_ENGINE].state == wa.DISK_FILLED:
        return _Repetition(dict.fromkeys(FIGURES, False))
    no_vote = _Repetition(dict.fromkeys(FIGURES))
    if not states <= {wa.FINISHED, wa.INCOMPLETE}:
        return no_vote
    if {redb.id, rocksdb.id} & evidence.invalid:
        # A store that broke down in its step failed, whatever else is wrong with the run.
        step = evidence.steps.get(rocksdb.record_sha256)
        if step and step.failure in write_bytes.STORE_FAILURES:
            no_vote.votes[BYTES] = False
        return no_vote
    try:
        found = _figures(evidence, runs, redb, rocksdb, result, index)
    except _NoVerdict:
        if wa.INCOMPLETE in states:
            return no_vote
        raise
    # The figures of incomplete evidence are listed and settle nothing.
    return no_vote if wa.INCOMPLETE in states else found


def _figures(evidence, runs, redb, rocksdb, result: CellRuns, index: int) -> _Repetition:
    """What a pair of records shows, listed in `result`."""
    pair_runs = runs[redb.record_sha256], runs[rocksdb.record_sha256]
    try:
        pair = write_rows.pair(*pair_runs)
    except Refused as refused:
        raise _NoVerdict(f"run {index}: {refused}") from refused
    result.pairs[index] = pair
    found = _Repetition(
        {name: clock.passed for name, clock in pair.clocks.items()},
        {name: clock.factor for name, clock in pair.clocks.items()},
    )
    steps = [evidence.steps.get(run.sha256) for run in pair_runs]
    if None in steps:
        raise _NoVerdict(f"run {index}: a compaction step is not given")
    if any(step.failure is not None for step in steps):
        judged = next(s for run, s in zip(pair_runs, steps) if run.engine == JUDGED_ENGINE)
        found.votes[BYTES] = False if judged.failure in write_bytes.STORE_FAILURES else None
        return found
    try:
        written = write_bytes.compare(*pair_runs, *steps)
    except Refused as refused:
        raise _NoVerdict(f"run {index}: {refused}") from refused
    result.bytes[index] = written
    found.votes[BYTES] = written.passed
    found.factors[BYTES] = written.factor
    return found


def _calls_for_a_third(first: _Repetition, second: _Repetition) -> bool:
    for name in FIGURES:
        votes = first.votes[name], second.votes[name]
        if None in votes or votes[0] != votes[1]:
            return True
        factors = [found.factors[name] for found in (first, second) if name in found.factors]
        # `Fraction`, because the clocks' mark is an `int` and a tenth of it must stay exact.
        mark = Fraction(MARKS[name])
        if any(abs(factor - mark) <= mark / 10 for factor in factors):
            return True
        if len(factors) == 2 and max(factors) - min(factors) > min(factors) / 10:
            return True
    return False


def _settle(name, repetitions, third_needed) -> Judged:
    votes = [found.votes[name] if found else None for found in repetitions]
    # Two of three, whatever the third would have said.
    if votes.count(False) >= 2:
        return Judged(write_rows.FAIL)
    if not third_needed:
        return Judged(write_rows.PASS)
    if votes[2] is None:
        return Judged(INCONCLUSIVE, (f"{name}: a third run is needed and gave no vote",))
    if votes.count(True) >= 2:
        return Judged(write_rows.PASS)
    return Judged(INCONCLUSIVE, (f"{name}: no two runs agree",))


def _both_clocks(judged) -> Judged:
    reasons = tuple(reason for one in judged for reason in one.reasons)
    verdicts = {one.verdict for one in judged}
    for verdict in (write_rows.FAIL, INCONCLUSIVE):
        if verdict in verdicts:
            return Judged(verdict, reasons)
    return Judged(write_rows.PASS)


def _beside_the_other_engine(judged: Judged, reasons: tuple) -> Judged:
    """A verdict where the engine that is not judged broke a limit or lost a figure to its own
    store: two failing runs stand, and nothing else is settled."""
    if not reasons or judged.verdict == write_rows.FAIL:
        return judged
    return Judged(INCONCLUSIVE, reasons)


def _judge(evidence, runs, attempts, result):
    """The two verdicts of one cell and warm state, and whether a third run is called for."""
    broken = [a for a in attempts if a.state in wa.BREACHES]
    reasons = tuple(f"{a.state}: {a.id}" for a in broken if a.engine == JUDGED_ENGINE)
    if reasons:
        judged = Judged(write_rows.FAIL, reasons)
        return judged, judged, False
    others = tuple(
        f"{a.state}: {a.id}"
        for a in attempts
        if a.engine != JUDGED_ENGINE and a.state in (*wa.BREACHES, wa.DISK_FILLED)
    )
    for attempt in attempts:
        step = evidence.steps.get(attempt.record_sha256)
        if attempt.engine != JUDGED_ENGINE and step and step.failure in write_bytes.STORE_FAILURES:
            others += (f"step {step.failure}: {attempt.id}",)
    try:
        clocks, written, third_needed = _settled(evidence, runs, attempts, result)
    except _NoVerdict:
        # After a broken limit nothing more of the case is run.
        if not broken:
            raise
        judged = Judged(INCONCLUSIVE, others)
        return judged, judged, False
    clocks, written = (_beside_the_other_engine(one, others) for one in (clocks, written))
    return clocks, written, third_needed


def _settled(evidence, runs, attempts, result):
    """What the repetitions settle."""
    # A lost pair sets aside one attempt of an engine at most: the lost one, or the one released.
    gone = [
        a
        for a in result.excluded
        if a.state in (wa.MACHINE_LOST, wa.FINISHED, wa.INCOMPLETE)
    ]
    if len({a.engine for a in gone}) < len(gone):
        raise _NoVerdict("a pair is repeated after a lost machine once, and no more")
    opened = [a.id for a in attempts if a.state == wa.OPEN]
    if opened:
        raise _NoVerdict(f"an attempt has no end: {opened[0]}")
    for attempt in attempts:
        if attempt.state in wa.EXCUSABLE:
            raise _NoVerdict(
                f"a decision is needed on the attempt {attempt.id}, which ended {attempt.state}"
            )
    repetitions = [
        _repetition(evidence, runs, attempts, result, index) for index in range(wa.RUNS)
    ]
    if None in repetitions[:2]:
        raise _NoVerdict("the two first runs are not both attempted")
    machines = [{a.machine for a in attempts if a.repetition == index} for index in range(wa.RUNS)]
    if machines[0] == machines[1]:
        raise _NoVerdict("the two first runs are on one machine")
    third_needed = _calls_for_a_third(*repetitions[:2])
    if machines[2]:
        if machines[2] != {evidence.third_machine}:
            raise _NoVerdict("the third run is not on the machine named for it")
        if not third_needed:
            raise _NoVerdict("a third run that nothing called for")
    clocks = _both_clocks([_settle(name, repetitions, third_needed) for name in CLOCKS])
    written = _settle(BYTES, repetitions, third_needed)
    if not all(found.cross_check_agrees for found in result.bytes.values()):
        written = Judged(INCONCLUSIVE, ("the process and device counters disagree",))
    return clocks, written, third_needed


def judge(evidence: Evidence) -> tuple[CellRuns, ...]:
    """Every bulk cell and warm state with its verdicts. Refuses evidence that does not hold up."""
    runs, counted = checked(evidence)
    names = {stated: name for name, stated in evidence.names.items()}
    results = []
    for cell in write_cells.cells():
        if cell.kind != write_cells.BULK:
            continue
        for warm in cell.warm_states:
            name = names.get((cell, warm))
            attempts = tuple(a for a in counted if a.cell == name)
            excluded = tuple(
                a for a in evidence.attempts if a.cell == name and a.id in evidence.excluded
            )
            result = CellRuns(cell, warm, None, None, False, {}, {}, attempts, excluded)
            try:
                if name is None:
                    raise _NoVerdict("no name is stated for the cell")
                clocks, written, third = _judge(evidence, runs, attempts, result)
            except _NoVerdict as absent:
                clocks = written = Judged(None, (str(absent),))
                third = False
            results.append(replace(result, throughput=clocks, written=written, third_needed=third))
    return tuple(results)


def row(judged) -> str | None:
    """The verdict of a row from its cells' verdicts: every cell and warm state on its own."""
    verdicts = {one.verdict for one in judged} or {None}
    for verdict in (None, write_rows.FAIL, INCONCLUSIVE):
        if verdict in verdicts:
            return verdict
    return write_rows.PASS
