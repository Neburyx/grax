"""Reads the machines' files of run attempts for the verdicts.

A file holds one JSON object per line. The first names the file and is no attempt. An attempt has
one line with no end state when it begins and a second when it ends. Which attempts a written
decision excludes is not in these files.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass

from write_records import ENGINES, Refused, load_json

FINISHED = "finished"
DISK_FILLED = "disk filled by store"
# The machine was lost under the run.
MACHINE_LOST = "machine lost"
# The end of a run that published nothing.
BEFORE_MEASURING = "before measuring"
# A limit was broken.
BREACHES = ("limit breach", "slow step")
# The ends after which a case waits and gets no pass.
EXCUSABLE = (
    "check failed",
    "crashed",
    "killed",
    "timed out",
    "disk stop",
    "interrupted",
    MACHINE_LOST,
    "record damaged",
    "interference",
    "wrong run",
    BEFORE_MEASURING,
)
# The ends that the run alone decides. The runner starts a step only after a run with figures, and
# nothing that happens during or after the step can give it one of these.
NO_STEP = (BEFORE_MEASURING, "check failed", "crashed", "record damaged", "wrong run")
# The ends of a run whose figures are whole or in part.
INCOMPLETE = "evidence incomplete"
WITH_FIGURES = (FINISHED, INCOMPLETE, "slow step")
ENDS = (FINISHED, INCOMPLETE, "operator stop", DISK_FILLED, *BREACHES, *EXCUSABLE)
# A start with no end.
OPEN = "left behind"
# Counted from 0: three runs of one cell and engine at most.
RUNS = 3
TEXT = ("id", "cell", "engine", "machine", "session")
FIELDS = (*TEXT, "end_state", "decision", "record_sha256")
SHA256 = re.compile(r"[0-9a-f]{64}")
IDENTITY = re.compile(r"[0-9a-f]{32}")
# Cell and machine names become parts of file names and of attempt identifiers.
NAME = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*")


@dataclass(frozen=True)
class Attempt:
    id: str
    # The cell's name, which stands for one cell with one warm state.
    cell: str
    engine: str
    machine: str
    session: str
    repetition: int
    state: str
    record_sha256: str | None


def _decode(row):
    try:
        return load_json(row)
    except (ValueError, RecursionError) as error:
        raise Refused(f"not a line of an attempts file: {error}") from error


def _machine(head) -> str:
    """The machine whose file the first line says this is."""
    if not (
        isinstance(head, dict)
        and set(head) == {"identity", "machine"}
        and all(isinstance(value, str) for value in head.values())
        and IDENTITY.fullmatch(head["identity"])
        and NAME.fullmatch(head["machine"])
    ):
        raise Refused("the first line does not name the file")
    return head["machine"]


def _attempt(line, machine) -> Attempt:
    if not isinstance(line, dict) or set(line) != set(FIELDS):
        raise Refused("an attempt line does not have exactly its fields")
    if not all(isinstance(line[name], str) and line[name] for name in TEXT):
        raise Refused("an attempt line has an empty field")
    if line["machine"] != machine:
        raise Refused(f"a line of another machine in the file of {machine}")
    if line["engine"] not in ENGINES or not NAME.fullmatch(line["cell"]):
        raise Refused(f"no cell and engine in the attempt {line['id']}")
    parts = line["id"].split(":")
    if not (
        len(parts) == 4
        and SHA256.fullmatch(parts[0])
        and parts[1:3] == [line["cell"], line["engine"]]
        and parts[3] in map(str, range(RUNS))
    ):
        raise Refused(f"the id is not of this cell, engine and repetition: {line['id']}")
    if line["decision"] is not None:
        raise Refused(f"a decision in an attempts file: {line['id']}")
    state, record = line["end_state"], line["record_sha256"]
    if state is not None and state not in ENDS:
        raise Refused(f"an unknown end of an attempt: {state!r}")
    if record is not None and not (isinstance(record, str) and SHA256.fullmatch(record)):
        raise Refused(f"no record hash in the attempt {line['id']}")
    if (state is None and record is not None) or (state in WITH_FIGURES and record is None):
        raise Refused(f"the end and the record disagree: {line['id']}")
    values = [line[name] for name in TEXT]
    return Attempt(*values, int(parts[3]), OPEN if state is None else state, record)


def read_attempts(files) -> tuple[Attempt, ...]:
    """Every attempt in the texts of the machines' files."""
    attempts, machines = {}, set()
    for text in files:
        if not text.endswith("\n"):
            raise Refused("an attempts file is empty or a line of it was cut short")
        head, *rows = text.splitlines()
        machine = _machine(_decode(head))
        if machine in machines:
            raise Refused(f"two attempts files of one machine: {machine}")
        machines.add(machine)
        for row in rows:
            line = _attempt(_decode(row), machine)
            before = attempts.get(line.id)
            if line.state == OPEN:
                if before is not None:
                    raise Refused(f"an attempt starts twice: {line.id}")
            else:
                if before is None or before.state != OPEN:
                    raise Refused(f"an end with no open start: {line.id}")
                if (line.machine, line.session) != (before.machine, before.session):
                    raise Refused(f"an end unlike its start: {line.id}")
            attempts[line.id] = line
    return tuple(attempts.values())
