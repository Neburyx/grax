"""The record of attempts, how each one ended, and whether another run of a case may start.

Each machine has one append-only file of JSON lines. `create` makes it once, with a first line that names the machine
and a random identity; the go-ahead or the record bound to it states the identity of each machine's file, so a file
made again is not accepted.
Every other line has exactly `FIELDS`: one, with no end state, when an attempt begins, and a second when it ends. An
attempt begins when its go-ahead is used up, which is when `begin` writes its first line: a refusal by `begin` leaves
nothing, and whatever follows is an attempt. A case is a cell and an engine, counted over all machines' files.

Beside the files there is one list per case, `<cell>.<engine>.json`, kept by hand:

    {"cell": ..., "engine": ...,
     "attempts": [{"id": ..., "end_state": ..., "decision": null | {"cause": ..., "evidence": ..., "figures_seen": ...}}]}

A decision is what excludes an attempt from the count. Nothing here writes a list or a decision, so `decision` is null
in every line of an attempts file and is filled from the list when a case is read."""

import contextlib
import fcntl
import json
import os
import re
import uuid

from run_plan import CASE_RUNS, ENGINES, name, unique_keys

FIELDS = ("id", "cell", "engine", "machine", "session", "end_state", "decision", "record_sha256")
# The excluded attempts at which a case stops.
EXCLUDED_STOP = 2
UNREAD = "unread"
LEFT_BEHIND = "left behind"
SHA256 = re.compile(r"[0-9a-f]{64}")
IDENTITY = re.compile(r"[0-9a-f]{32}")

# Every way an attempt can end, with the causes for which a decision may exclude it. A state with none stays counted.
ENDS = {
    "finished": (),
    "evidence incomplete": (),
    "slow step": (),
    "limit breach": (),
    "disk filled by store": (),
    "operator stop": (),
    "check failed": ("harness fault",),
    "crashed": ("harness fault",),
    "killed": ("harness fault", "interruption", "interference"),
    "timed out": ("harness fault", "interruption", "interference"),
    "disk stop": ("disk stop",),
    "interrupted": ("interruption", "harness fault"),
    "machine lost": ("machine lost", "harness fault", "interruption"),
    "record damaged": ("harness fault", "machine lost", "interruption", "disk stop"),
    "interference": ("interference",),
    "wrong run": ("harness fault",),
    "before measuring": ("harness fault", "interruption", "machine lost", "disk stop", "interference"),
    # Never written: a start with no end. Nothing excuses it until its end is recorded.
    LEFT_BEHIND: (),
}
# The end states whose record holds figures, and those that are a breach of a limit.
WITH_FIGURES = ("finished", "evidence incomplete", "slow step")
BREACHES = ("limit breach", "slow step")


class Refused(Exception):
    pass


class Uncertain(Exception):
    """The start line of an attempt may stand: `written` is True if the file holds it, None if that cannot be told."""

    def __init__(self, identifier, written, error):
        super().__init__(f"attempt {identifier}: the start line could not be made sure of: {error}")
        self.identifier, self.written = identifier, written


def own_growth(store_bytes, free_at_start, free_at_stop):
    """For a disk stop: true if the store holds half or more of the space that went, or if any size is unknown."""
    sizes = store_bytes, free_at_start, free_at_stop
    return None in sizes or 0 < store_bytes >= (free_at_start - free_at_stop) / 2


def interference_leads(breaches, interference):
    """Whether another process was seen strictly before the first timed breach. At the same millisecond the breach
    was not preceded by it, so the breach stands."""
    seen = [at for at, who in interference if who != UNREAD]
    breached = [at for at, _ in breaches if at is not None]
    return bool(seen and breached) and min(seen) < min(breached)


def end_state(*, began, status, exit_code, has_setup=True, wrong=(), damaged=False, breaches=(), interference=(),
              operator_stop=False, failure=None, stop=None, oom=False, operating=False, store_grew=False):
    """How an attempt ended and why, as `(state, cause)`.

    `began` says the operation started, `status` is what its record says, `exit_code` is None if not known, `wrong`
    names what differs from the run asked for, `breaches` and `interference` are `(at_ms, name)` pairs (an unread
    process list is interference named `UNREAD`), `failure` is what ended the runner itself (`"machine lost"` or an
    error), `stop` is the emergency limit that stopped the run and `store_grew` is `own_growth` for a disk stop."""
    limits = {limit for _, limit in breaches}
    if oom and operating:
        limits.add("memory kill")
    others = ", ".join(sorted({who for _, who in interference if who != UNREAD}))
    unread = any(who == UNREAD for _, who in interference)
    disturbed = damaged or failure or stop or oom or operator_stop or interference or exit_code != 0

    # What the store or the operator did stands even when much else is missing, provided it was the run asked for.
    if not wrong:
        # A step over its time is the engine's own, whatever else was running.
        if limits and ("step_time" in limits or not interference_leads(breaches, interference)):
            said = [", ".join(sorted(limits))]
            if others:
                said.append(f"interference: {others}")
            if unread:
                said.append("the process list was unread")
            slow_only = limits == {"step_time"} and not disturbed
            return "slow step" if slow_only else "limit breach", "; ".join(said)
        if store_grew:
            return "disk filled by store", "the store used up the disk"
        if operator_stop:
            return "operator stop", "the operator stopped the run"

    if damaged or (began and exit_code is None):
        return "record damaged", "part of the evidence cannot be read"
    if not began:
        if exit_code != 0 or failure or stop or oom or operator_stop:
            return "before measuring", failure or stop or f"runner exit {exit_code}"
        return "record damaged", "the runner exited well and never started"
    if wrong:
        return "wrong run", ", ".join(sorted(wrong))
    if not has_setup:
        return "record damaged", "no setup line"
    if others:
        return "interference", others
    if stop == "free_disk":
        return "disk stop", "free space ran out"
    if failure:
        return failure if failure == "machine lost" else "interrupted", failure
    if stop:
        return "timed out" if stop == "run_time" else "killed", stop
    if oom or exit_code < 0:
        return "killed", "memory kill" if oom else f"signal {-exit_code}"
    if exit_code:
        return "check failed" if status == "failed" else "crashed", f"runner exit {exit_code}"
    if status != "completed":
        return "record damaged", "the record stops before its summary"
    return ("evidence incomplete", "the process list was unread") if unread else ("finished", None)


def attempt_id(go_ahead_sha256, cell, engine, repetition):
    """One go-ahead starts one run of a case once."""
    return f"{go_ahead_sha256}:{cell}:{engine}:{repetition}"


def repetition_of(identifier):
    return int(identifier.rsplit(":", 1)[1])


def create(path, machine):
    """Makes a machine's attempts file, never over one that exists, and returns its identity. A run never makes
    one."""
    if not name(machine):
        raise Refused(f"not a machine name: {machine!r}")
    identity = uuid.uuid4().hex
    with open(path, "x", encoding="utf-8") as out:
        out.write(json.dumps({"identity": identity, "machine": machine}) + "\n")
        out.flush()
        os.fsync(out.fileno())
    above = os.open(os.path.dirname(os.path.abspath(path)), os.O_RDONLY)
    try:
        os.fsync(above)
    finally:
        os.close(above)
    return identity


def decode(text):
    return json.loads(text, object_pairs_hook=unique_keys)


def valid(line):
    if not isinstance(line, dict) or set(line) != set(FIELDS):
        return False
    text = ("id", "cell", "engine", "machine", "session")
    if not all(isinstance(line[key], str) and line[key] for key in text):
        return False
    parts = line["id"].split(":")
    state, record = line["end_state"], line["record_sha256"]
    if state is None:
        ended = record is None
    else:
        ended = isinstance(state, str) and state in ENDS and state != LEFT_BEHIND
        ended = ended and (record is not None or state not in WITH_FIGURES)
    return (ended and len(parts) == 4 and SHA256.fullmatch(parts[0]) is not None
            and parts[1:3] == [line["cell"], line["engine"]] and parts[3] in map(str, range(CASE_RUNS))
            and name(line["cell"]) and line["engine"] in ENGINES and line["decision"] is None
            and (record is None or isinstance(record, str) and SHA256.fullmatch(record) is not None))


def lines_of(path):
    """A file's first line, which says whose it is, and its attempt lines."""
    with open(path, encoding="utf-8") as found:
        text = found.read()
    if not text.endswith("\n"):
        raise ValueError("the file is empty or a line was cut short")
    head, *rows = [decode(row) for row in text.splitlines()]
    if not (isinstance(head, dict) and set(head) == {"identity", "machine"} and name(head["machine"])
            and isinstance(head["identity"], str) and IDENTITY.fullmatch(head["identity"])):
        raise ValueError("the first line does not name the file")
    return head, rows


def read(files, identities=None):
    """Every attempt of `{machine: path}` by identifier: its end line, or its start with the state `left behind`.
    With `identities`, `{machine: identity}`, the files are exactly those."""
    if identities is not None and set(files) != set(identities):
        raise Refused(f"attempts files are needed for exactly the machines {sorted(identities)}")
    if len({os.path.realpath(path) for path in files.values()}) != len(files):
        raise Refused("one attempts file is given for two machines")
    attempts = {}
    for machine, path in files.items():
        try:
            head, rows = lines_of(path)
            if head["machine"] != machine:
                raise ValueError(f"it is the file of {head['machine']}")
            if identities is not None and head["identity"] != identities[machine]:
                raise ValueError("it is not the file the go-ahead names")
            for line in rows:
                if not valid(line) or line["machine"] != machine:
                    raise ValueError(f"not an attempt line of this machine: {line}")
                before = attempts.get(line["id"])
                if line["end_state"] is None:
                    if before is not None:
                        raise ValueError(f"an attempt starts twice: {line['id']}")
                    attempts[line["id"]] = {**line, "end_state": LEFT_BEHIND}
                else:
                    if (before is None or before["end_state"] != LEFT_BEHIND
                            or (before["machine"], before["session"]) != (machine, line["session"])):
                        raise ValueError(f"an end with no open start: {line['id']}")
                    attempts[line["id"]] = line
        except (OSError, ValueError, RecursionError) as error:
            raise Refused(f"an attempts file is missing or damaged: {path}: {error}") from None
    return attempts


def stated(decision, state):
    """Whether a decision names a cause that excuses this end state, its evidence and the figures seen."""
    return (isinstance(decision, dict) and set(decision) == {"cause", "evidence", "figures_seen"}
            and all(isinstance(value, str) and value.strip() for value in decision.values())
            and decision["cause"] in ENDS[state])


def case(files, lists, cell, engine, identities=None):
    """The attempts at a case, each in the shape of `FIELDS` with the list's decision. Refused if the list and the
    records differ in either direction. A case with no attempt needs no list."""
    found = [line for line in read(files, identities).values() if (line["cell"], line["engine"]) == (cell, engine)]
    path = os.path.join(lists, f"{cell}.{engine}.json")
    if not os.path.isdir(lists):
        raise Refused(f"the folder of attempt lists is missing: {lists}")
    if not os.path.lexists(path):
        if found:
            raise Refused(f"the case has attempts and no list: {path}")
        return []
    try:
        with open(path, encoding="utf-8") as opened:
            listed = decode(opened.read())
        if set(listed) != {"cell", "engine", "attempts"} or (listed["cell"], listed["engine"]) != (cell, engine):
            raise ValueError("not this case's list")
        if any(set(entry) != {"id", "end_state", "decision"} for entry in listed["attempts"]):
            raise ValueError("an entry lacks a field or has an unknown one")
        said = sorted((entry["id"], entry["end_state"]) for entry in listed["attempts"])
        differs = said != sorted((line["id"], line["end_state"]) for line in found)
        decisions = {entry["id"]: entry["decision"] for entry in listed["attempts"]}
    except (OSError, ValueError, TypeError, RecursionError) as error:
        raise Refused(f"the attempt list is damaged: {path}: {error}") from None
    if differs:
        # The message leaves the records out, so that nobody fills the list in from it.
        raise Refused(f"the attempt list and the records differ: {path}")
    for line in found:
        line["decision"] = decisions[line["id"]]
        if line["decision"] is not None and not stated(line["decision"], line["end_state"]):
            raise Refused(f"a decision does not exclude attempt {line['id']}, which ended as {line['end_state']}")
    return found


def refusals(files, lists, identities, cell, engine, repetition, identifier):
    """Why the earlier attempts at a case do not allow this run."""
    attempts = case(files, lists, cell, engine, identities)
    if repetition > 0 and not os.path.lexists(os.path.join(lists, f"{cell}.{engine}.json")):
        return ["a repeat run needs the list of the case's earlier attempts"]
    found, counted, excluded = [], 0, 0
    for line in attempts:
        key, state, same = line["id"], line["end_state"], repetition_of(line["id"]) == repetition
        if key == identifier:
            found.append("the go-ahead is used up: it already started this run")
        if line["decision"] is not None:
            excluded += 1
            continue
        counted += 1
        if state == LEFT_BEHIND:
            found.append(f"attempt {key} has no end; its state must be recorded from its evidence first")
        elif ENDS[state]:
            found.append(f"attempt {key} ended as {state}; it counts and blocks the case until a decision excludes it")
        elif same or state in BREACHES:
            found.append(f"attempt {key} is this {'run' if same else 'case'}'s result: {state}")
    if excluded >= EXCLUDED_STOP:
        found.append(f"the case has {excluded} excluded runs and stops")
    if counted >= CASE_RUNS:
        found.append(f"the case has {counted} runs that count")
    return found


@contextlib.contextmanager
def held(path):
    """The attempts file, open for appending and held against other writers for one write. A missing file is not
    made."""
    try:
        out = open(path, "r+", encoding="utf-8")
    except OSError as error:
        raise Refused(f"there is no attempts file (`create` makes it once): {error}") from None
    with out:
        try:
            fcntl.flock(out, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise Refused(f"another writer holds the attempts file: {path}") from None
        yield out


def encoded(line):
    return (json.dumps({key: line[key] for key in FIELDS}) + "\n").encode()


def append(out, line):
    # Unbuffered, so that what the file holds after a failure is what there will ever be of the line.
    data, handle = encoded(line), out.fileno()
    os.lseek(handle, 0, os.SEEK_END)
    while data:
        data = data[os.write(handle, data):]
    os.fsync(handle)


def written(path, line):
    """True if the file holds the line, False if it holds nothing of it, None if that cannot be told."""
    try:
        with open(path, "rb") as found:
            data = found.read()
    except OSError:
        return None
    if not data.endswith(b"\n"):
        return None
    return encoded(line) in data.splitlines(keepends=True)


def begin(files, lists, identities, *, cell, engine, repetition, go_ahead_sha256, machine, session):
    """Uses up the go-ahead for one run on `machine` and returns the attempt's identifier, or refuses and writes
    nothing; `Uncertain` if the line may stand and could not be made sure of. `files` is `{machine: path}`, this machine's file and copies of the others', and `identities` what the
    go-ahead or the record bound to it states for them. Every other check of the run comes before this one."""
    if not isinstance(identities, dict) or machine not in identities:
        raise Refused(f"no identities of the attempts files are stated for this machine: {machine}")
    identifier = attempt_id(go_ahead_sha256, cell, engine, repetition)
    line = dict(zip(FIELDS, (identifier, cell, engine, machine, session, None, None, None)))
    if not valid(line) or type(repetition) is not int:
        raise Refused(f"not a run that can be recorded: {identifier}")
    if machine not in files:
        raise Refused(f"no attempts file is given for this machine: {machine}")
    with held(files[machine]) as out:
        found = refusals(files, lists, identities, cell, engine, repetition, identifier)
        if found:
            raise Refused("; ".join(found))
        try:
            append(out, line)
        except OSError as error:
            stands = written(files[machine], line)  # while the file is still held
            if stands is False:
                raise Refused(f"the start line was not written: {error}") from None
            raise Uncertain(identifier, stands, error) from None
    return identifier


def end(path, identifier, state, record_sha256=None):
    """Writes how an attempt in this file ended."""
    with held(path) as out:
        try:
            machine = lines_of(path)[0]["machine"]
        except (OSError, ValueError, RecursionError) as error:
            raise Refused(f"an attempts file is missing or damaged: {path}: {error}") from None
        line = read({machine: path}).get(identifier)
        if line is None or line["end_state"] != LEFT_BEHIND:
            raise Refused(f"no open attempt {identifier}")
        line = {**line, "end_state": state, "record_sha256": record_sha256}
        if state is None or not valid(line):
            raise Refused(f"not an end of an attempt: {state!r} with record {record_sha256!r}")
        append(out, line)
