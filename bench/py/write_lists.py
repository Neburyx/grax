"""The hand-kept lists of attempts, one per case, and what their decisions exclude.

A case is a cell's name and an engine, over all machines. Its list, `<cell>.<engine>.json`, says
`{"cell", "engine", "attempts": [{"id", "end_state", "decision"}]}`, where a decision is `null` or
`{"cause", "evidence", "figures_seen"}`. The lists are the only source of an exclusion. They are
checked against the machines' attempts files in both directions, and nothing here writes one.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

import write_attempts as wa
from write_records import Refused

# The causes that excuse each end a decision may exclude.
CAUSES = {
    "check failed": ("harness fault",),
    "crashed": ("harness fault",),
    "killed": ("harness fault", "interruption", "interference"),
    "timed out": ("harness fault", "interruption", "interference"),
    "disk stop": ("disk stop",),
    "interrupted": ("interruption", "harness fault"),
    wa.MACHINE_LOST: ("machine lost", "harness fault", "interruption"),
    "record damaged": ("harness fault", "machine lost", "interruption", "disk stop"),
    "interference": ("interference",),
    "wrong run": ("harness fault",),
    "before measuring": (
        "harness fault",
        "interruption",
        "machine lost",
        "disk stop",
        "interference",
    ),
}
# A run with figures goes only with the other half of its pair, under which the machine was lost and
# whose decision says so. `write_runs` checks that there is such a half.
PARTNER = {state: ("machine lost",) for state in (wa.FINISHED, wa.INCOMPLETE)}


@dataclass(frozen=True)
class Decision:
    cause: str
    evidence: str
    figures_seen: str


DECISION = tuple(Decision.__dataclass_fields__)


def _list(file: str, text: str) -> list:
    """The entries of the list in the file of this name."""
    try:
        listed = json.loads(text, object_pairs_hook=wa._unique)
    except (ValueError, RecursionError) as error:
        raise Refused(f"the attempt list is damaged: {file}: {error}") from error
    whole = (
        isinstance(listed, dict)
        and set(listed) == {"cell", "engine", "attempts"}
        and file == f"{listed['cell']}.{listed['engine']}.json"
        and isinstance(listed["attempts"], list)
        and all(
            isinstance(entry, dict)
            and set(entry) == {"id", "end_state", "decision"}
            and isinstance(entry["id"], str)
            and isinstance(entry["end_state"], str)
            for entry in listed["attempts"]
        )
    )
    if not whole:
        raise Refused(f"the attempt list is damaged: {file}: not the list of this case")
    return listed["attempts"]


def _decision(entry: dict) -> Decision:
    stated, state = entry["decision"], entry["end_state"]
    if not (
        isinstance(stated, dict)
        and set(stated) == set(DECISION)
        and all(isinstance(value, str) and value.strip() for value in stated.values())
    ):
        raise Refused(f"a decision does not state {', '.join(DECISION)}: {entry['id']}")
    if stated["cause"] not in (CAUSES | PARTNER).get(state, ()):
        raise Refused(
            f"the cause {stated['cause']!r} does not exclude the attempt {entry['id']}, "
            f"which ended {state}"
        )
    return Decision(**stated)


def decisions(attempts, lists: dict) -> dict:
    """The decisions by attempt id. `lists` is `{file name: text}`.

    Refused unless each case with an attempt has its list and each list says exactly the attempts
    of its case, with their ends.
    """
    cases = {}
    for attempt in attempts:
        cases.setdefault(f"{attempt.cell}.{attempt.engine}.json", []).append(attempt)
    missing = sorted(set(cases) - set(lists))
    if missing:
        raise Refused(f"a case with attempts and no list: {missing[0]}")
    found = {}
    for file, text in sorted(lists.items()):
        entries = _list(file, text)
        said = sorted((entry["id"], entry["end_state"]) for entry in entries)
        # The message leaves the attempts out, so that nobody fills the list in from it.
        if said != sorted((a.id, a.state) for a in cases.get(file, [])):
            raise Refused(f"the attempt list and the attempts files differ: {file}")
        for entry in entries:
            if entry["decision"] is not None:
                found[entry["id"]] = _decision(entry)
    _partners_say_lost(attempts, found)
    return found


def _partners_say_lost(attempts, found: dict):
    """A half with figures is released only if the machine's loss is why its partner is excluded."""
    for attempt in attempts:
        if attempt.id not in found or attempt.state not in PARTNER:
            continue
        for other in attempts:
            if (
                other.state == wa.MACHINE_LOST
                and other.id in found
                and other.engine != attempt.engine
                and (other.cell, other.repetition, other.machine, other.session)
                == (attempt.cell, attempt.repetition, attempt.machine, attempt.session)
                and found[other.id].cause not in PARTNER[attempt.state]
            ):
                raise Refused(
                    f"the attempt {attempt.id} is released only by a partner excluded for a lost "
                    f"machine, and {other.id} is excluded for {found[other.id].cause}"
                )
