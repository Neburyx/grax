"""Reads the paired driver's run records for the verdicts.

Only what a verdict uses is read, so fields added under the same version do not matter. Anything
needed that is absent or not as expected refuses the record: nothing is filled in.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass

import write_cells

VERSION = 1
ENGINES = ("redb", "rocksdb")
PHASES = (("apply", 1), ("maintain", 1), ("lookup", 1), ("quiesce", 1))


class Refused(Exception):
    """The record cannot enter a verdict."""


@dataclass(frozen=True)
class Run:
    engine: str
    cell: write_cells.Cell
    warm: bool
    # The whole cell as the record states it: two runs are a pair only if these are equal.
    stated_cell: str
    name: str
    # Which run of the cell this is, from 0.
    repetition: int
    # Of the record's text, which is how an attempt and a compaction step name it.
    sha256: str
    machine: str
    boot: str
    session: str
    commits: tuple[str, str]
    build_commit: str
    driver_source: str
    figures: dict
    phases: list
    # As the record holds them, not checked here: `None` when it holds none.
    engine_records: object
    engine_log_sha256: object
    binary_sha256: object = None
    store_mark: object = None
    scope: object = None
    settings: object = None
    # The session as the base check states it: the runner's own spelling, which a step copies.
    base_session: object = None


def unique(pairs):
    found = dict(pairs)
    if len(found) != len(pairs):
        raise ValueError("a field is stated twice")
    return found


def _integer(text: str) -> int:
    # The writers' whole numbers are of 64 bits.
    if len(text) > 20 or not -(2**63) <= int(text) < 2**64:
        raise ValueError("a whole number beyond 64 bits")
    return int(text)


def _finite(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("a number that is not finite")
    return value


def load_json(data):
    """The value in a JSON text, or a `ValueError`: every JSON file read for a verdict goes
    through this. A field stated twice, a number out of range and text that is not Unicode are
    refused."""
    try:
        found = json.loads(
            data,
            object_pairs_hook=unique,
            parse_int=_integer,
            parse_float=_finite,
            parse_constant=_finite,
        )
        json.dumps(found, ensure_ascii=False).encode()
    except RecursionError as error:
        raise ValueError("nested too deep") from error
    return found


def _get(holder, name, kind, what=None):
    value = holder.get(name) if isinstance(holder, dict) else None
    # `type`, so that a boolean is not taken for a number.
    if type(value) is not kind or (kind is str and not value):
        raise Refused(f"no {what or name}")
    return value


def measured(figures, name) -> int:
    """The value of a figure that was measured whole, and no other."""
    figure = figures.get(name)
    if not isinstance(figure, dict) or figure.get("state") != "measured":
        state = figure.get("state") if isinstance(figure, dict) else "missing"
        raise Refused(f"the figure {name} is {state}")
    value = figure.get("value")
    if type(value) is not int or value < 0:
        raise Refused(f"the figure {name} has no value")
    return value


def read_record(text: str, mode: str = "measure", release: bool = True) -> dict:
    """What every record must state, whichever its cell: a record's text, checked.

    Returns the record and, under `"read"`, what was read of it on the way.
    """
    try:
        record = load_json(text)
    except ValueError as error:
        raise Refused(f"not JSON: {error}") from error
    if _get(record, "version", int) != VERSION:
        raise Refused("another record version")
    if _get(record, "mode", str) != mode:
        raise Refused("not a measuring run" if mode == "measure" else f"not a {mode} record")
    build = _get(record, "build", dict)
    if _get(build, "debug", bool, "statement of the build's kind") and release:
        raise Refused("a debug build")
    engine = _get(build, "engine", str)
    if engine not in ENGINES:
        raise Refused(f"an unknown engine: {engine}")
    # A check-mode run need not be told the two commits.
    told = release or record.get("commits", 0) is not None
    commits = _get(record, "commits", dict) if told else None
    stated = _get(record, "cell", dict)
    warm = _get(stated, "warm", bool)
    disk_waits = _get(stated, "disk_waits", bool)

    phases = _get(record, "phases", list)
    asked = _get(stated, "phases", list)
    kinds = [_get(phase, "kind", str) for phase in phases]
    for phase in phases:
        _get(phase, "figures", dict, "figures of a phase")
    if kinds != [_get(phase, "kind", str) for phase in asked]:
        raise Refused("the phases are not the cell's")
    for phase, kind in zip(phases, kinds):
        if (kind, _get(phase, "version", int)) not in PHASES:
            raise Refused(f"a {kind} phase this reader does not know")
    record["read"] = {
        "engine": engine,
        "build": build,
        "commits": told and (_get(commits, "redb", str), _get(commits, "rocksdb", str)),
        "cell": stated,
        "warm": warm,
        "disk_waits": disk_waits,
    }
    return record


def host_of(record) -> tuple[str, str, str]:
    """The machine, boot and session of a measuring record, whose filter state is its cell's."""
    host = _get(record, "host", dict, "host identity")
    filtered = _get(_get(record, "filter", dict), "installed", bool, "filter state")
    if filtered == record["read"]["disk_waits"]:
        raise Refused("the sync filter's state is not the cell's")
    return tuple(_get(host, name, str) for name in ("machine", "boot", "session"))


def read_run(text: str, frozen_profile: str) -> Run:
    """A run of one of the cells, from a record's text.

    `frozen_profile` is the name the driver gives the input the cells are written from.
    """
    record = read_record(text)
    read = record["read"]
    stated, warm, build = read["cell"], read["warm"], read["build"]
    machine, boot, session = host_of(record)
    phases = record["phases"]
    cell = _cell(stated, stated["phases"], frozen_profile, read["disk_waits"])
    if warm not in cell.warm_states:
        raise Refused("a warmed run of a cell that is only run unwarmed")
    base_session = _get(_get(record, "base_check", dict), "session", str, "base session")
    if base_session.strip() != session:
        raise Refused("the base check is of another session")
    figures = _get(record, "figures", dict)
    if measured(figures, "applied_edges") != cell.edges:
        raise Refused("applied_edges is not the cell's interval")
    return Run(
        engine=read["engine"],
        cell=cell,
        warm=warm,
        stated_cell=json.dumps(stated, sort_keys=True),
        name=_get(stated, "name", str, "cell name"),
        repetition=_get(record, "repetition", int),
        sha256=hashlib.sha256(text.encode()).hexdigest(),
        machine=machine,
        boot=boot,
        session=session,
        commits=read["commits"],
        build_commit=_get(build, "commit", str, "build commit"),
        driver_source=_get(record, "driver_source_sha256", str),
        figures=figures,
        phases=phases,
        engine_records=record.get("engine_records"),
        engine_log_sha256=record.get("engine_log_sha256"),
        binary_sha256=record.get("binary_sha256"),
        store_mark=record.get("store_mark"),
        scope=record.get("scope"),
        settings=record.get("settings"),
        base_session=base_session,
    )


def _cell(stated, phases, frozen_profile, disk_waits) -> write_cells.Cell:
    source = _get(stated, "input", dict)
    if _get(source, "profile", str) != frozen_profile:
        raise Refused("not the frozen input")
    if any(phase["kind"] == "maintain" for phase in phases):
        # The call would be timed with the writes.
        raise Refused("a run that calls maintain")
    applies = [phase for phase in phases if phase["kind"] == "apply"]
    if len(applies) != 1:
        raise Refused("not one apply phase")
    cell = write_cells.Cell(
        base=_get(source, "loaded", int),
        payload=_get(source, "payload", str),
        write_path=_get(applies[0], "write_path", str),
        edges_per_commit=_get(applies[0], "edges_per_commit", int),
        disk_waits=disk_waits,
    )
    if cell not in write_cells.cells() or _get(applies[0], "end", int) != cell.end:
        raise Refused("not one of the cells")
    return cell
