"""The verdict on physical bytes written per edge.

A pair's bytes are those of each run and of the compaction step that follows it. RocksDB may write
at most half of redb's bytes per edge, by the process's write counter; the device's counter is a
check on it. Ratios are exact.
"""

from __future__ import annotations

from dataclasses import dataclass
from fractions import Fraction

from write_records import Refused, Run, measured

MARK = Fraction(1, 2)
# How a failed step ended. The first two are the store's own doing.
DISK_FULL = "disk_full"
OUT_OF_MEMORY = "out_of_memory"
OTHER_FAILURE = "other"
STORE_FAILURES = (DISK_FULL, OUT_OF_MEMORY)
FAILURES = (*STORE_FAILURES, OTHER_FAILURE)
# To stand beside the figure without the step wherever it is shown.
STEP_NOTE = "redb's `compact` and RocksDB's `maintain` are not the same work"


@dataclass(frozen=True)
class Step:
    """What one run's compaction step wrote, or how it failed."""

    process_written_bytes: int | None = None
    device_written_bytes: int | None = None
    failure: str | None = None
    # What the step's reopen wrote into tables, outside both byte counts: a lower bound.
    reopen_table_bytes: int | None = None
    # Whether its attempt's observation names the hash of the step's record.
    tied: bool = True
    # The step left no record: only the driver's marker, or only the runner's word that it started.
    unanswered: bool = False


def unavailable(step: Step | None) -> str | None:
    """Why no figure through the compaction step can be had of a run, or `None`: every such figure
    is held to this."""
    if step is None:
        return "no compaction step"
    if step.failure is not None:
        return f"the compaction step failed ({step.failure})"
    if not step.tied:
        return "no observation ties the compaction step's record to its run"
    counted = (step.process_written_bytes, step.device_written_bytes)
    if not all(type(value) is int and value > 0 for value in counted):
        return "the compaction step states no bytes"
    return None


@dataclass(frozen=True)
class Bytes:
    # RocksDB's bytes per edge over redb's, by the process counter, run and step: what is judged.
    factor: Fraction
    # The same by the device's counter.
    device_factor: Fraction
    # The process counter's factor without the step: shown, and judged by nothing.
    without_step: Fraction

    @property
    def passed(self) -> bool:
        return self.factor <= MARK

    @property
    def cross_check_agrees(self) -> bool:
        lower, higher = sorted((self.factor, self.device_factor))
        return higher - lower <= lower / 10 and self.passed == (self.device_factor <= MARK)


def _total(run: Run, step: Step, name: str) -> int:
    value = getattr(step, name)
    if type(value) is not int or value <= 0:
        raise Refused(f"the step of {run.engine} has no {name}")
    return _written(run, name) + value


def _written(run: Run, name: str) -> int:
    value = measured(run.figures, name)
    # A run and a step both write; a zero is a counter that did not count.
    if value == 0:
        raise Refused(f"the figure {name} of {run.engine} is zero")
    return value


def _factor(redb: Run, rocksdb: Run, written) -> Fraction:
    per_edge = []
    for run in (rocksdb, redb):
        per_edge.append(Fraction(written(run), measured(run.figures, "applied_edges")))
    return per_edge[0] / per_edge[1]


def compare(redb: Run, rocksdb: Run, redb_step: Step, rocksdb_step: Step) -> Bytes:
    """The bytes of a pair whose two steps ran. The pair itself is checked by `write_rows.pair`."""
    steps = {"redb": redb_step, "rocksdb": rocksdb_step}
    if any(step.failure is not None for step in steps.values()):
        raise Refused("a step failed")

    def whole(name):
        return lambda run: _total(run, steps[run.engine], name)

    return Bytes(
        factor=_factor(redb, rocksdb, whole("process_written_bytes")),
        device_factor=_factor(redb, rocksdb, whole("device_written_bytes")),
        without_step=_factor(
            redb, rocksdb, lambda run: measured(run.figures, "process_written_bytes")
        ),
    )
