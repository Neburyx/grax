#!/usr/bin/env python3
"""What the engine flushed in each run, held to the log it was read from.

    python3 write_collect.py <records folder> <logs folder> <keep folder> [--compactions <folder>]

The driver reads the engine's log when a run ends and puts each flush, and the log's hash, into
the record. No log is parsed again here: the file with that hash is found, whatever its name, and
the record's figures are summed by family. Every file of the logs folder is copied into the keep
folder, named by a record or not, whatever becomes of the verdict. A run with a log that is missing
or changed, or that another run or step names too, gets no verdict.

Collect one admission set in one call: a log used again is only seen among what one call is given.
The compactions folder is the driver's: its step records and the marker, `<name>.started`, that it
leaves beside each.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import write_hypothesis as hyp
from write_records import Refused, load_json


# A record or marker is written under this ending and then linked to its own name: a file that
# still has it was never published.
UNPUBLISHED = ".part"


def published(folder: Path) -> list[Path]:
    found = sorted(folder.iterdir())
    return [path for path in found if path.is_file() and not path.name.endswith(UNPUBLISHED)]


def _files(folder: Path) -> list[bytes]:
    return [path.read_bytes() for path in published(folder)]


def _object(data: bytes) -> dict:
    try:
        found = load_json(data)
    except ValueError as error:
        raise Refused(f"not JSON: {error}") from error
    if not isinstance(found, dict):
        raise Refused("not an object")
    return found


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _keep(keep: Path, texts: list, logs: dict) -> tuple[set, dict]:
    """Keeps every log given, before anything is judged: a step that was stopped left its log and
    no record that names it.

    Returns the logs that more than one of them names, and why a log could not be kept.
    """
    claims: dict = {}
    for data in texts:
        try:
            sha256 = _object(data).get("engine_log_sha256")
        except Refused:
            continue
        if isinstance(sha256, str):
            claims.setdefault(sha256, set()).add(_digest(data))
    keep.mkdir(parents=True, exist_ok=True)
    unkept = {}
    for sha256 in logs:
        to = keep / f"{sha256}.log"
        try:
            with to.open("xb") as new:
                new.write(logs[sha256])
        except FileExistsError:
            if to.read_bytes() != logs[sha256]:
                unkept[sha256] = f"another file is kept under the log's hash: {to.name}"
    return {sha256 for sha256, by in claims.items() if len(by) > 1}, unkept


def _held(sha256, what: str, logs: dict, unkept: dict) -> None:
    if not isinstance(sha256, str) or sha256 not in logs:
        raise Refused(f"the engine's log of {what} is missing or changed")
    if sha256 in unkept:
        raise Refused(unkept[sha256])


def _never_made(step: dict) -> bool:
    """Whether a step with no log is one that had none, not one that lost it.

    A measuring step always keeps the log, so only a failed check-mode step can have none.
    """
    end = step.get("end")
    if step.get("mode") != "check" or not isinstance(end, dict) or end.get("state") != "failed":
        return False
    stage, error = end.get("stage"), end.get("error")
    if not isinstance(stage, str) or not isinstance(error, str):
        return False
    return stage != "engine log" and "the engine's log was not kept" not in error


def compactions(folder: Path) -> tuple[dict, dict]:
    """The step records by file name, and each marker's content by its record's name."""
    records, markers = {}, {}
    for path in published(folder):
        if path.name.endswith(".started"):
            markers[path.name.removesuffix(".started")] = path.read_bytes()
        else:
            records[path.name] = path.read_bytes()
    return records, markers


def steps_by_run(records: dict, markers: dict, runs: set) -> tuple[dict, set]:
    """The steps of each run, and the runs whose step began and left no record."""
    parsed = {name: _object(data) for name, data in records.items()}
    steps: dict = {}
    for step in {data: parsed[name] for name, data in records.items()}.values():
        steps.setdefault(str(step.get("run_record_sha256")), []).append(step)
    stray = set(steps) - runs
    if stray:
        raise Refused(f"a compaction record is of no record: {min(stray)}")
    unfinished = set()
    for name, content in markers.items():
        sha256 = content.decode(errors="replace")
        if sha256 not in runs:
            raise Refused(f"a compaction marker is of no record: {name}.started")
        if name not in parsed:
            unfinished.add(sha256)
        elif parsed[name].get("run_record_sha256") != sha256:
            raise Refused(f"a compaction marker is not of its record's run: {name}.started")
    return steps, unfinished


def _run(data: bytes, logs: dict, steps: list, shared: set, unkept: dict) -> dict:
    record = _object(data)
    named = [found.get("engine_log_sha256") for found in (record, *steps)]
    if any(isinstance(sha256, str) and sha256 in shared for sha256 in named):
        raise Refused("a log that another run or step names too")
    build = record.get("build")
    engine = build.get("engine") if isinstance(build, dict) else None
    if engine != "rocksdb":
        if engine == "redb":
            return {"engine": engine, "families": None}
        raise Refused(f"an unknown engine: {engine}")
    log = record.get("engine_log_sha256")
    names, rows, jobs = hyp.stated_flushes(record.get("engine_records"), log)
    if jobs.get("close") != 1:
        raise Refused("not one flush by the close")
    found, _ = hyp.summed_flushes(names, rows, jobs)
    _held(log, "the run", logs, unkept)
    for step in steps:
        if step.get("engine_log_sha256") is not None or not _never_made(step):
            _held(step.get("engine_log_sha256"), "the compaction step", logs, unkept)
    return {
        "engine": engine,
        "mode": record.get("mode"),
        "log_sha256": log,
        "flush_jobs": jobs,
        "families": {
            name: {"entries": entries, "bytes": size} for name, (entries, size) in found.items()
        },
    }


def collect(records: Path, logs: Path, keep: Path, of_steps: Path | None = None) -> dict:
    """`{record's sha256: what was flushed, or why there is no verdict}`."""
    held = [path.read_bytes() for path in sorted(logs.iterdir()) if path.is_file()]
    held = {_digest(data): data for data in held}
    texts = _files(records)
    records_of_steps, markers = compactions(of_steps) if of_steps else ({}, {})
    shared, unkept = _keep(keep, texts + list(records_of_steps.values()), held)
    if not texts:
        raise Refused("no record")
    runs = {_digest(data) for data in texts}
    steps, unfinished = steps_by_run(records_of_steps, markers, runs)
    found = {}
    for data in texts:
        try:
            if _digest(data) in unfinished:
                raise Refused("a compaction step began and left no record")
            of_run = _run(data, held, steps.get(_digest(data), []), shared, unkept)
        except (Refused, ValueError, TypeError, KeyError, AttributeError) as refused:
            of_run = {"no_verdict": str(refused)}
        found[_digest(data)] = of_run
    return found


def main(arguments=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("records", "logs", "keep"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--compactions", type=Path)
    asked = parser.parse_args(arguments)
    try:
        found = collect(asked.records, asked.logs, asked.keep, asked.compactions)
    except (Refused, OSError) as error:
        print(f"refused: {error}", file=sys.stderr)
        return 2
    print(json.dumps(found, indent=1, sort_keys=True))
    return int(any("no_verdict" in of_run for of_run in found.values()))


if __name__ == "__main__":
    sys.exit(main())
