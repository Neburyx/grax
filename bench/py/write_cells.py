"""The cells of the paired write benchmark: what each writes, and how it is run.

A cell is a base size, a payload, a grouping of edges into commits and whether commits wait for the
disk. Four bases by two payloads by eight groupings by two sync settings.
"""

from __future__ import annotations

from dataclasses import dataclass

MILLION = 1_000_000
BASES = (0, MILLION, 5 * MILLION, 10 * MILLION)
PAYLOADS = ("one_property", "three_property")
# Batches go through bulk ingest, caps through one edge at a time in an ordinary transaction.
GROUPINGS = (
    ("ingest", 1),
    ("ingest", 10),
    ("ingest", 100),
    ("ingest", 1_000),
    ("ingest", 10_000),
    ("ordinary", 1),
    ("ordinary", 8),
    ("ordinary", 32),
)
# These would take too long over the whole interval.
SHORT_GROUPINGS = (("ingest", 1), ("ingest", 10), ("ordinary", 8), ("ordinary", 32))
INTERVAL_EDGES = 5 * MILLION
SHORT_INTERVAL_EDGES = 500_000

# What a cell is for.
BULK = "bulk"
SINGLE_COMMIT = "single_commit"
BULK_WITHOUT_WAITS = "bulk_without_waits"
SINGLE_COMMIT_WITHOUT_WAITS = "single_commit_without_waits"
REPORTED = "reported"


@dataclass(frozen=True)
class Cell:
    base: int
    payload: str
    write_path: str
    edges_per_commit: int
    disk_waits: bool

    @property
    def edges(self) -> int:
        """The edges written after the base."""
        short = (self.write_path, self.edges_per_commit) in SHORT_GROUPINGS
        return SHORT_INTERVAL_EDGES if short else INTERVAL_EDGES

    @property
    def end(self) -> int:
        return self.base + self.edges

    @property
    def kind(self) -> str:
        bulk = (
            self.write_path == "ingest"
            and self.edges_per_commit >= 100
            and self.base >= 5 * MILLION
        )
        single = self.write_path == "ordinary" and self.edges_per_commit == 1
        if bulk:
            return BULK if self.disk_waits else BULK_WITHOUT_WAITS
        if single:
            return SINGLE_COMMIT if self.disk_waits else SINGLE_COMMIT_WITHOUT_WAITS
        return REPORTED

    @property
    def warm_states(self) -> tuple[bool, ...]:
        """The values of `warm` the cell is run with."""
        return (False, True) if self.kind in (BULK, BULK_WITHOUT_WAITS) else (False,)

    @property
    def machines(self) -> int:
        """How many machines run the whole cell. Only a cell with a pass mark runs on both."""
        return 2 if self.kind == BULK else 1

    @property
    def third_run_by_rule(self) -> bool:
        return self.kind == BULK


def cells() -> tuple[Cell, ...]:
    return tuple(
        Cell(base, payload, write_path, edges_per_commit, disk_waits)
        for base in BASES
        for payload in PAYLOADS
        for write_path, edges_per_commit in GROUPINGS
        for disk_waits in (True, False)
    )
