"""The hand-kept lists of attempts, one per case, and which attempts their decisions would exclude.

A case is a cell's name and an engine, over all machines. Its list, `<cell>.<engine>.json`, says
`{"cell", "engine", "attempts": [{"id", "end_state", "decision"}]}`, where a decision is `null` or
`{"cause", "evidence", "figures_seen"}`. The report excludes nothing, so a decision is refused. The
lists are checked against the machines' attempts files in both directions, and nothing here writes one.
"""

from __future__ import annotations

import json

from write_records import Refused, load_json

def _list(file: str, text: str) -> list:
    """The entries of the list in the file of this name."""
    try:
        listed = load_json(text)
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


def decided(attempts, lists: dict) -> list:
    """The ids of the attempts that a list states a decision on. `lists` is `{file name: text}`.

    Refused unless each case with an attempt has its list and each list says exactly the attempts
    of its case, with their ends.
    """
    cases = {}
    for attempt in attempts:
        cases.setdefault(f"{attempt.cell}.{attempt.engine}.json", []).append(attempt)
    missing = sorted(set(cases) - set(lists))
    if missing:
        raise Refused(f"a case with attempts and no list: {missing[0]}")
    found = []
    for file, text in sorted(lists.items()):
        entries = _list(file, text)
        said = sorted((entry["id"], entry["end_state"]) for entry in entries)
        # The message leaves the attempts out, so that nobody fills the list in from it.
        if said != sorted((a.id, a.state) for a in cases.get(file, [])):
            raise Refused(f"the attempt list and the attempts files differ: {file}")
        for entry in entries:
            if entry["decision"] is not None:
                found.append(entry["id"])
    return sorted(found)
