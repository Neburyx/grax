"""Reads one `denominators` report as the write benchmark's report does, for a run too small to be
a cell of it: `check_write_derived.py <record> <report>`. The driver's own test runs it, so that the
constants `write_derived.py` states stay the driver's. It prints no figure."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import sys
from pathlib import Path

import write_cells
import write_derived
import write_records


@dataclasses.dataclass(frozen=True)
class Tiny(write_cells.Cell):
    """A cell whose edges after the base are the input's, where a real cell's follow from its
    grouping."""

    added: int = 0

    @property
    def edges(self) -> int:
        return self.added


def run_of(text: str) -> write_records.Run:
    record = write_records.load_json(text)
    stated, source = record["cell"], record["cell"]["input"]
    phase = stated["phases"][0]
    cell = Tiny(
        source["loaded"], source["payload"], phase["write_path"], phase["edges_per_commit"],
        stated["disk_waits"], added=source["edges"] - source["loaded"],
    )
    return write_records.Run(
        engine=record["build"]["engine"], cell=cell, warm=stated["warm"],
        stated_cell=json.dumps(stated, sort_keys=True), name=stated["name"], repetition=0,
        sha256=hashlib.sha256(text.encode()).hexdigest(), machine="", boot="", session="",
        commits=("", ""), build_commit="", driver_source="", figures={}, phases=[],
        engine_records=record.get("engine_records"),
        engine_log_sha256=record.get("engine_log_sha256"),
    )


def main(arguments) -> int:
    record, report = (Path(path).read_text() for path in arguments)
    try:
        write_derived.read(report, run_of(record))
    except write_records.Refused as refused:
        print(f"refused: {refused}", file=sys.stderr)
        return 1
    # The test asks for this: an exit status alone does not show that the reader was reached.
    print("read")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
