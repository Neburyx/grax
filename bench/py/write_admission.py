"""Holds the paired write benchmark's report to the admission result, as `run_admit.py` writes it.
The result holds no hash of the observations, compaction records or stamps it judged, and its run
plan's hash is of a file the report does not read."""

from __future__ import annotations

from dataclasses import dataclass

import run_shapes as shapes
from run_sets import DUMPS
from write_flags import THIRD
from write_records import ENGINES, Refused, load_json

PROFILE = "gated"
FIELDS = ("version", "profile", "plan_sha256", "set", "attempts")
SET_FIELDS = ("disposition", "reasons", "third_runs_not_taken")
ENTRY_FIELDS = (
    "id", "cell", "engine", "machine", "session", "end_state", "record_sha256", "environment",
    "lock", "step", "parity", "reasons", "disposition",
)
# What became of a compaction step; none where there is no record to say it of.
STEPS = ("completed", "failed", "missing", "none", "not this run's", None)


@dataclass(frozen=True)
class Admission:
    plan_sha256: str
    # Why the set is not the run plan's; empty for a valid one.
    reasons: tuple
    third_runs_not_taken: tuple
    # One for every attempt, and one for every record that no attempt names.
    entries: tuple

    @property
    def invalid(self) -> tuple:
        return tuple(entry for entry in self.entries if entry["disposition"] != "valid")


def _texts(found) -> bool:
    return isinstance(found, list) and all(isinstance(text, str) for text in found)


def _stated(disposition, reasons) -> bool:
    """Whether a disposition is the one its reasons give."""
    return _texts(reasons) and disposition == ("invalid" if reasons else "valid")


def _entry(entry) -> bool:
    if not isinstance(entry, dict) or set(entry) != set(ENTRY_FIELDS):
        return False
    texts = ("id", "cell", "engine", "machine", "session", "end_state", "record_sha256",
             "environment", "lock", "parity", "step")
    if not all(entry[name] is None or isinstance(entry[name], str) for name in texts):
        return False
    if entry["step"] not in STEPS or not _stated(entry["disposition"], entry["reasons"]):
        return False
    hashes = (entry[name] for name in ("record_sha256", "environment", "lock"))
    if not all(value is None or shapes.sha256(value) for value in hashes):
        return False
    if not all(r in shapes.REASONS or r.startswith(shapes.EXCLUDED) for r in entry["reasons"]):
        return False
    # What the gated writer cannot call a run valid without.
    named = ("id", "machine", "record_sha256", "end_state", "environment", "lock", "step")
    return bool(entry["reasons"]) or None not in [entry[name] for name in named]


def read(text: str) -> Admission:
    try:
        found = load_json(text)
    except (ValueError, RecursionError) as error:
        raise Refused(f"the admission result cannot be read: {error}") from error
    if not isinstance(found, dict) or set(found) != set(FIELDS):
        raise Refused("an admission result does not have exactly its fields")
    if type(found["version"]) is not int or found["version"] != 1:
        raise Refused("an admission result of another version")
    if found["profile"] != PROFILE:
        raise Refused(f"an admission result of another profile than {PROFILE}")
    of_set, entries = found["set"], found["attempts"]
    if not (
        shapes.sha256(found["plan_sha256"])
        and isinstance(of_set, dict)
        and set(of_set) == set(SET_FIELDS)
        and _stated(of_set["disposition"], of_set["reasons"])
        and _texts(of_set["third_runs_not_taken"])
        and isinstance(entries, list)
        and all(map(_entry, entries))
    ):
        raise Refused("an admission result of another shape")
    if len({entry["lock"] for entry in entries if not entry["reasons"]}) > 1:
        raise Refused("admission's valid entries are not of one lock")
    # An environment's identifier covers its machine's name in the run plan.
    machines = {}
    for entry in entries:
        if entry["reasons"]:
            continue
        if machines.setdefault(entry["environment"], entry["machine"]) != entry["machine"]:
            raise Refused("admission states one environment for two machines")
    return Admission(
        found["plan_sha256"], tuple(of_set["reasons"]), tuple(of_set["third_runs_not_taken"]),
        tuple(entries),
    )


def hold(found: Admission | None, attempts, runs: dict, decisions: dict, steps: dict,
         unread=frozenset()) -> tuple[frozenset, frozenset]:
    """The ids of the attempts whose entry is invalid, and the hashes of the records
    that are there, are not read and are turned down; or a refusal of the whole evidence.

    `decisions` are the lists', by attempt id, and `unread` the hashes of the record files that
    cannot be read."""
    if found is None:
        raise Refused("there is no admission result")
    if found.reasons:
        raise Refused(f"admission's set is invalid: {'; '.join(found.reasons)}")
    by_id = {}
    for entry in found.entries:
        if entry["id"] is None:
            raise Refused("admission found a record that no attempt names")
        if by_id.setdefault(entry["id"], entry) is not entry:
            raise Refused(f"admission has two entries for the attempt {entry['id']}")
    if unmatched := sorted(set(by_id) ^ {attempt.id for attempt in attempts}):
        raise Refused(f"admission is not of these attempts: {unmatched[0]}")
    # A third run is listed as not taken only where neither engine has one that counts.
    third = {a.cell for a in attempts if a.repetition == THIRD and a.id not in decisions}
    for listed in found.third_runs_not_taken:
        parts = listed.rsplit(":", 2)
        if len(parts) != 3 or parts[1] not in ENGINES or parts[2] != str(THIRD):
            raise Refused(f"admission lists as a third run not taken: {listed}")
        if parts[0] in third:
            raise Refused(f"admission says {listed} was not taken, and its pair has a counted run")
    set_aside = set()
    for attempt in attempts:
        entry = by_id[attempt.id]
        # Every cell of this report is a stream, and a stream's arms are compared by their dumps.
        if not entry["reasons"] and entry["parity"] != DUMPS:
            raise Refused(f"admission did not compare the dumps of {attempt.id}, which it calls valid")
        stated = (
            ("cell", attempt.cell), ("engine", attempt.engine), ("machine", attempt.machine),
            ("session", attempt.session), ("end_state", attempt.state),
            ("record_sha256", attempt.record_sha256),
        )
        for name, value in stated:
            if entry[name] != value:
                raise Refused(f"admission states another {name} for the attempt {attempt.id}")
        decision = decisions.get(attempt.id)
        said = [r for r in entry["reasons"] if r.startswith(shapes.EXCLUDED)]
        if said != ([shapes.EXCLUDED + decision.cause] if decision else []):
            raise Refused(f"admission and the lists disagree on the exclusion of {attempt.id}")
        sha256, reasons = attempt.record_sha256, set(entry["reasons"])
        run, step = runs.get(sha256), steps.get(sha256)
        # The attempt's own file, which admission read and turned down for a reason it states.
        if run is None and sha256 in unread and reasons and shapes.UNREADABLE not in reasons:
            set_aside.add(sha256)
        # Admission states no step where it had no record that it could read.
        if sha256 is None or reasons & {shapes.UNREADABLE, shapes.NO_RECORD}:
            continue
        if step is not None:
            read = ("completed" if step.failure is None else "failed",)
        elif run is None:
            read = ("missing", "none")
        else:
            read = ("missing",) if run.cell.disk_waits else ("none",)
        if entry["step"] not in read:
            raise Refused(f"admission and the compaction files disagree on {attempt.id}")
    invalid = frozenset(entry["id"] for entry in found.invalid)
    return invalid, frozenset(set_aside)
