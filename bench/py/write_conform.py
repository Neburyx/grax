#!/usr/bin/env python3
"""Whether the driver's records of stream runs, not fixture runs, hold every name the verdicts read.

    python3 write_conform.py <record>... [--compaction <compaction record>]... [--no-figures]

A renamed or missing name fails. A record need not be of one of the judged cells, so that a
tiny run can be held to the same names. `--no-figures` is for a check-mode record, which has
no figure and need not be of a release build.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import write_flags
import write_hypothesis as hyp
import write_records
from write_records import Refused

# Every name the driver always writes, by where its object is; "*" is each item of a list. A value
# that may be absent is written as null, so its name is there all the same.
TOP = (
    "version", "mode", "runs", "build", "commits", "driver_source_sha256", "build_flags",
    "binary_sha256", "scope", "repetition", "cell", "host", "environment", "filter", "agreed",
    "settings", "warm_up", "base_commits", "base_check", "end", "store_mark", "figures",
    "commit_interval", "end_memory_at", "pressure", "byte_window", "byte_notes", "quiescence",
    "persist", "engine_log_sha256", "engine_records", "phases",
)
CELL = ("name", "warm", "disk_waits", "settings", "input", "phases")
INPUT = ("profile", "payload", "edges", "nodes_per_commit", "edges_per_commit", "loaded")
APPLY = ("write_path", "edges_per_commit", "end")
SHARED = {
    ("build",): ("engine", "commit", "debug"),
    ("cell",): CELL,
    ("cell", "input"): INPUT,
    ("cell", "phases", "*"): ("kind",),
    ("cell", "settings"): (
        "store_cache_bytes", "total_ceiling_bytes", "write_buffer_percent",
        "log_flush_trigger_bytes",
    ),
    ("host",): ("machine", "boot", "session"),
    ("settings", "*"): ("name", "value"),
}
NAMES = {
    (): TOP,
    **SHARED,
    ("commits",): ("redb", "rocksdb"),
    ("environment",): ("os", "arch", "kernel"),
    ("filter",): ("installed", "launcher_sha256"),
    ("agreed",): ("repetitions", "expected_minutes", "disk_bytes", "stop_conditions"),
    ("warm_up",): ("seed", "count", "distribution"),
    # Of a run of a stream, which is what the verdicts judge.
    ("base_check",): (
        "arm", "session", "repetition", "expected_sha256", "when", "base", "loaded_with", "store",
    ),
    ("base_check", "base"): ("state", "commits"),
    ("base_check", "loaded_with"): ("settings", "input"),
    ("base_check", "loaded_with", "settings"): SHARED[("cell", "settings")],
    ("base_check", "loaded_with", "input"): INPUT,
    ("base_check", "store"): ("root", "mark"),
    ("phases", "*"): ("kind", "version", "details", "figures", "pressure"),
    ("engine_records",): (
        "max_background_jobs", "max_background_flushes", "max_background_compactions",
        "families", "flushed", "flush_jobs",
    ),
    ("engine_records", "families", "*"): (
        "name", "compression", "bottommost_compression", "compaction_style", "prefix_extractor",
        "table_compressions",
    ),
    ("engine_records", "flushed", "*"): (
        "family", "cause", "reason", "tables", "entries", "raw_key_bytes", "raw_value_bytes",
    ),
}
# Of a compaction record.
STEP = (
    "version", "mode", "run_record_sha256", "store_mark", "scope", "repetition", "session",
    "cell", "build", "binary_sha256", "driver_source_sha256", "host", "settings", "end",
    "quiescence", "byte_window", "engine_log_sha256", "figures",
)
STEP_NAMES = {(): STEP, **SHARED}
ARM_B = "rocksdb"
DEVICE = "device_written_bytes"

# Measured in every measuring run.
RUN_MEASURED = (
    "foreground_nanos", "end_to_end_nanos", "applied_edges", "process_written_bytes",
    "device_written_bytes", "store_grown_bytes", "process_wchar_bytes", "peak_resident_bytes",
)
# Measured where the engine has them; the other engine says why not.
RUN_OF_ENGINE = ("quiescence_window_nanos", *write_flags.CLASSES)
APPLY_MEASURED = (
    "commit_p50_nanos", "commit_p95_nanos", "commit_p99_nanos", "commit_max_nanos",
)
APPLY_OF_ENGINE = tuple(
    f"backlog_{name}"
    for name in (
        "running_flushes",
        "running_compactions",
        "pending_compaction_bytes",
        "level0_files",
        "write_stopped",
        "delayed_write_rate",
    )
)
# Measured from ten commits on.
TENTHS = tuple(
    f"tenth_{tenth:02}_{of}" for tenth in range(1, 11) for of in ("edges", "nanos")
)
# Of the compaction step: both arms' bytes.
STEP_MEASURED = ("process_written_bytes", "device_written_bytes")


def _present(holder, names, where) -> list:
    return [f"{where} has no {name}" for name in names if name not in holder]


def holders(made, path, where):
    """The objects at a path, with what to call them; a null is none."""
    if made is None:
        return
    if not path:
        yield made, where
        return
    at, rest = path[0], path[1:]
    if at == "*":
        if not isinstance(made, list):
            yield None, where
            return
        for item in made:
            yield from holders(item, rest, where)
    elif isinstance(made, dict):
        yield from holders(made.get(at), rest, f"{where}'s {at}")


def _missing(made, table, where) -> list:
    wrong = []
    for path, names in table.items():
        for holder, called in holders(made, path, where):
            if isinstance(holder, dict):
                wrong += _present(holder, names, called)
            else:
                wrong.append(f"{called} is not as the driver writes it")
    return wrong


def _asked(cell) -> list:
    """What an `apply` phase of a cell, of a run or of its step, must state."""
    wrong = []
    for asked in cell["phases"] if isinstance(cell["phases"], list) else []:
        if isinstance(asked, dict) and asked.get("kind") == "apply":
            wrong += _present(asked, APPLY, "the cell's apply phase")
    return wrong


def _commits(cell) -> list:
    """How many commits each `apply` phase of a cell makes."""
    at, made = cell["input"]["loaded"], []
    for asked in cell["phases"]:
        if asked["kind"] != "apply":
            continue
        end, each = asked["end"], asked["edges_per_commit"]
        if not all(type(n) is int for n in (at, end, each)) or each <= 0 or end < at:
            raise Refused("an apply phase that is not of the cell's input")
        made.append((end - at + each - 1) // each)
        at = end
    return made


def _formed(name, figure) -> bool:
    """Whether a figure has a form that the driver's record reader allows."""
    if not isinstance(figure, dict):
        return False
    state = figure.get("state")
    wanted = {
        "measured": ("value",),
        "partial": ("value", "reason"),
        "inapplicable": ("reason",),
        "failed": ("reason",),
    }.get(state)
    if wanted is None or set(figure) != {"state", *wanted}:
        return False
    if "value" in wanted and (type(figure["value"]) is not int or figure["value"] < 0):
        return False
    if "reason" in wanted and not (isinstance(figure["reason"], str) and figure["reason"]):
        return False
    return state != "partial" or name.startswith("accounting_")


def _forms(figures, where) -> list:
    return [
        f"{where}: {name} is not formed as a figure is"
        for name, figure in figures.items()
        if not _formed(name, figure)
    ]


def _figures(figures, names, where, applies) -> list:
    """Each name holds a measured figure where it applies, and else an inapplicable one."""
    want = "measured" if applies else "inapplicable"
    wrong = []
    for name in names:
        figure = figures.get(name)
        state = figure.get("state") if isinstance(figure, dict) else None
        if state != want:
            wrong.append(f"{where}: {name} is {state or 'missing'}, not {want}")
    return wrong


def _flush_faults(record) -> list:
    names, rows, jobs = hyp.stated_flushes(
        record["engine_records"], record["engine_log_sha256"]
    )
    hyp.summed_flushes(names, rows, jobs)
    return [f"the engine's records have no family {n}" for n in hyp.FAMILIES if n not in names]


def record_faults(text: str, figures: bool = True) -> list:
    """What is wrong with a run record's names; empty if nothing."""
    mode = "measure" if figures else "check"
    try:
        record = write_records.read_record(text, mode, release=figures)
        engine = record["read"]["engine"]
        wrong = _missing(record, NAMES, "the record")
        if wrong:
            return wrong
        wrong += _asked(record["read"]["cell"])
        if wrong:
            return wrong
        check = record["base_check"]
        if check is None:
            wrong.append("the record states no base check")
        else:
            wrong += [
                f"the record's base check states no {name}"
                for name in ("base", "loaded_with", "store")
                if check[name] is None
            ]
        if engine != ARM_B:
            if record["engine_log_sha256"] is not None or record["engine_records"] is not None:
                wrong.append("a record of an engine with no log names one")
        # A check-mode run keeps the log only where it is given a place for it.
        elif figures or not (record["engine_log_sha256"] is record["engine_records"] is None):
            # A fault here does not stop the figures from being checked.
            try:
                wrong += _flush_faults(record)
            except Refused as refused:
                maintained = any(phase["kind"] == "maintain" for phase in record["phases"])
                scope = "; a run with a maintain phase is out of this check's scope"
                wrong.append(f"{refused}{scope if maintained else ''}")
        if not figures:
            return wrong
        write_records.host_of(record)
        if not record["build"].get("commit"):
            wrong.append("the record states no build commit")
        if not isinstance(record["agreed"], dict):
            wrong.append("the record states no agreement")
    except Refused as refused:
        return [str(refused)]
    try:
        commits = _commits(record["read"]["cell"])
    except Refused as refused:
        return wrong + [str(refused)]
    of_engine = engine == ARM_B
    held = record["figures"]
    wrong += _forms(held, "the run")
    applies = dict.fromkeys(RUN_MEASURED, True)
    # A run of no commit has no span of them, and one without disk waits leaves the device's
    # counter to its runner.
    applies.update(foreground_nanos=any(commits), end_to_end_nanos=any(commits))
    applies[DEVICE] = record["read"]["disk_waits"]
    applies.update(dict.fromkeys(RUN_OF_ENGINE, of_engine))
    for name, holds in applies.items():
        wrong += _figures(held, (name,), "the run", holds)
    counts = iter(commits)
    for phase in record["phases"]:
        of_phase, kind = phase["figures"], phase["kind"]
        wrong += _forms(of_phase, kind)
        if kind == "apply":
            count = next(counts)
            wrong += _figures(of_phase, APPLY_MEASURED, kind, count > 0)
            wrong += _figures(of_phase, APPLY_OF_ENGINE, kind, of_engine)
            wrong += _figures(of_phase, TENTHS, kind, count >= 10)
        elif kind == "quiesce":
            wrong += _figures(of_phase, ("quiescence_window_nanos",), kind, of_engine)
    return wrong


def compaction_faults(text: str, records: dict, figures: bool = True) -> list:
    """What is wrong with a completed compaction record; `records` is `{sha256: engine}`."""
    try:
        step = json.loads(text)
    except ValueError as error:
        return [f"not JSON: {error}"]
    if not isinstance(step, dict):
        return ["not an object"]
    wrong = _missing(step, STEP_NAMES, "the compaction record")
    wrong = wrong or _asked(step["cell"])
    if wrong:
        return wrong
    mode = "measure" if figures else "check"
    if (step["version"], step["mode"]) != (write_records.VERSION, mode):
        wrong.append(f"not a {mode}-mode compaction record of this version")
    if not isinstance(step["end"], dict) or step["end"].get("state") != "completed":
        return wrong + ["the compaction step did not complete"]
    engine = records.get(step["run_record_sha256"])
    if engine is None:
        wrong.append("the compaction record is of no record given")
    logged = step["engine_log_sha256"] is not None
    if logged != (engine == ARM_B) and (figures or logged):
        wrong.append("the compaction record's log is not as its engine's")
    if not isinstance(step["figures"], dict):
        return wrong + ["the compaction record has no figures"]
    if not figures:
        return wrong + (["a check-mode record with a figure"] if step["figures"] else [])
    wrong += _forms(step["figures"], "compaction")
    return wrong + _figures(step["figures"], STEP_MEASURED, "compaction", True)


def main(arguments=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("records", type=Path, nargs="+")
    parser.add_argument("--compaction", type=Path, action="append", default=[])
    parser.add_argument("--no-figures", action="store_true")
    asked = parser.parse_args(arguments)
    wrong, engines = [], {}
    try:
        for path in asked.records:
            data = path.read_bytes()
            text = data.decode()
            faults = record_faults(text, not asked.no_figures)
            wrong += [f"{path}: {fault}" for fault in faults]
            if not faults:
                record = json.loads(text)
                engines[hashlib.sha256(data).hexdigest()] = record["build"]["engine"]
        for path in asked.compaction:
            faults = compaction_faults(path.read_text(), engines, not asked.no_figures)
            wrong += [f"{path}: {fault}" for fault in faults]
    except (OSError, UnicodeDecodeError) as error:
        print(f"refused: {error}", file=sys.stderr)
        return 2
    print("\n".join(wrong) if wrong else "every name is there")
    return int(bool(wrong))


if __name__ == "__main__":
    sys.exit(main())
