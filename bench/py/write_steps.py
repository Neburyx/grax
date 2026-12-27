"""The compaction step of each run, from the driver's records and markers and from what the runner
states.

A step publishes a marker, `<name>.started`, before it opens the store, and its record when it
ends, completed or failed. Neither file being there does not show that no step ran: only the
runner's observation of the attempt does, under `step_started`.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import run_shapes
import write_attempts as wa
import write_bytes
import write_collect
import write_conform
from write_records import ENGINES, Refused, Run, load_json

COMPLETED = "completed"
FAILED = "failed"
# What a completed step measures, each given or said to be inapplicable.
QUIET = tuple(
    f"quiescence_{name}"
    for name in (
        "wait_nanos", "window_nanos", "samples", "running_flushes", "running_compactions",
        "pending_compaction_bytes", "level0_files", "keyspace_flushes",
    )
)
ENGINE_PARTS = (
    "engine_flushed_bytes", "engine_recovery_flushed_bytes", "engine_compacted_bytes",
    "log_and_everything_else_by_subtraction_bytes",
)
FIGURES = (
    "process_read_bytes", "process_written_bytes", "process_cancelled_write_bytes",
    "device_read_bytes", "device_written_bytes", "process_wchar_bytes",
    "store_allocated_start_bytes", "store_allocated_end_bytes", "store_grown_bytes",
    "store_shrunk_bytes", "unsampled_reopen_table_bytes", *ENGINE_PARTS, *QUIET,
)


# What every completed step measures, whatever the engine; redb says why it has none of the rest.
ALWAYS = (
    *(name for name in FIGURES if name.startswith(("process_", "device_", "store_"))),
    "quiescence_wait_nanos",
)
# The readings of the driver's rule for a quiet engine: one a second over ten seconds, both ends.
SAMPLES = 11


def _sha256(value) -> bool:
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value) is not None


def _whole(value) -> bool:
    return type(value) is int and 0 <= value < 2**64


def _said(value) -> bool:
    return isinstance(value, str) and value != ""


def _setting(setting) -> bool:
    if not isinstance(setting, dict) or set(setting) != {"name", "value"}:
        return False
    value = setting["value"]
    if not isinstance(setting["name"], str) or not isinstance(value, dict) or len(value) != 1:
        return False
    ((kind, held),) = value.items()
    if kind == "inapplicable":
        return isinstance(held, str)
    return kind in ("configured", "observed") and _whole(held)


def _given(figure, name: str) -> int | None:
    """The value of a figure as the driver writes one, or `None` where it says why there is none."""
    if isinstance(figure, dict) and set(figure) == {"state", "value"}:
        if figure["state"] == "measured" and _whole(figure["value"]):
            return figure["value"]
    if isinstance(figure, dict) and set(figure) == {"state", "reason"}:
        if figure["state"] == "inapplicable" and _said(figure["reason"]):
            return None
    raise Refused(f"the figure {name} of a step is not as the driver writes one")


def _completed(record: dict, run: Run) -> write_bytes.Step:
    figures, rocksdb = record["figures"], run.engine == "rocksdb"
    if record["settings"] != run.settings:
        raise Refused("a completed step's settings are not the run's")
    if rocksdb and not _sha256(record["engine_log_sha256"]):
        raise Refused("a completed step names no log")
    if set(figures) != set(FIGURES):
        raise Refused("a completed step has not the figures the driver writes")
    given = {name: _given(figures[name], name) for name in FIGURES}
    if any((given[name] is None) == (rocksdb or name in ALWAYS) for name in FIGURES):
        raise Refused("a completed step's figures are not those of its engine")
    grown = given["store_allocated_end_bytes"] - given["store_allocated_start_bytes"]
    stated = given["store_grown_bytes"], given["store_shrunk_bytes"]
    if stated != (max(grown, 0), max(-grown, 0)):
        raise Refused("a completed step's store sizes do not agree")
    if rocksdb:
        quiet = tuple(
            given[f"quiescence_{name}"]
            for name in ("running_flushes", "running_compactions", "samples")
        )
        if quiet != (0, 0, SAMPLES):
            raise Refused("the readings of a quiet engine are not the rule's")
        if given["quiescence_window_nanos"] > given["quiescence_wait_nanos"]:
            raise Refused("a quiet window longer than the wait that held it")
        if sum(given[name] for name in ENGINE_PARTS) != given["process_wchar_bytes"]:
            raise Refused("the engine's bytes of a step do not add up")
    return write_bytes.Step(
        given["process_written_bytes"],
        given["device_written_bytes"],
        reopen_table_bytes=given["unsampled_reopen_table_bytes"],
    )


def read_step(record: dict, run: Run) -> write_bytes.Step:
    """One step record, held to every rule of the writer's own check and of what it copies from the
    run."""
    if set(record) != set(write_conform.STEP):
        raise Refused("the record of a step has not the names the driver writes")
    build, host, end = (record[name] for name in ("build", "host", "end"))
    figures, settings = record["figures"], record["settings"]
    if (type(record["version"]), record["version"], record["mode"]) != (int, 1, "measure"):
        raise Refused("not the record of a measuring step")
    if not all(isinstance(part, dict) for part in (build, host, end, figures, record["cell"])):
        raise Refused("the record of a step is not whole")
    if set(build) != {"engine", "commit", "debug"} or set(host) != {"machine", "boot", "session"}:
        raise Refused("the record of a step is not whole")
    if not isinstance(settings, list) or not all(map(_setting, settings)):
        raise Refused("the settings of a step are not as the driver writes them")
    if not (_said(record["quiescence"]) and _said(record["byte_window"])):
        raise Refused("a measuring step states no quiescence or byte window")
    log = record["engine_log_sha256"]
    if log is not None and not (run.engine == "rocksdb" and _sha256(log)):
        raise Refused("no log's hash, or a log of an engine with none")
    if not run.cell.disk_waits:
        raise Refused("a step of a run without disk waits, which has none")
    mark = record["store_mark"]
    if not _sha256(mark) or mark != run.store_mark:
        raise Refused("the record of a step is not of the store the run left")
    # A measuring run is not of a debug build; a record turned down for being one says so itself.
    debug = build["debug"] is not False and build["debug"] is not getattr(run, "debug", False)
    if type(record["repetition"]) is not int or debug:
        raise Refused("the record of a step is not whole")
    # Each against the source the driver takes it from: the host is the run record's, and the
    # session beside it is the run's own spelling, which the base check holds.
    stated = (
        build["engine"], build["commit"], host["machine"], host["boot"], host["session"],
        record["session"], record["scope"], record["repetition"], record["binary_sha256"],
        record["driver_source_sha256"], json.dumps(record["cell"], sort_keys=True),
        record["run_record_sha256"],
    )
    of_run = (
        run.engine, run.build_commit, run.machine, run.boot, run.session,
        run.base_session, run.scope, run.repetition, run.binary_sha256,
        run.driver_source, run.stated_cell,
        run.sha256,
    )
    if stated != of_run or not all(map(_said, (run.scope, run.binary_sha256))):
        raise Refused(f"the record of a step is not of its run's: {run.engine} {run.name}")
    if end.get("state") == FAILED:
        said = all(_said(end.get(name)) for name in ("stage", "error"))
        if set(end) != {"state", "stage", "cause", "error"} or not said or figures:
            raise Refused("a failed step that is not as the driver writes one")
        if end["cause"] not in write_bytes.FAILURES:
            raise Refused("an unknown end of a step")
        return write_bytes.Step(failure=end["cause"])
    if end != {"state": COMPLETED}:
        raise Refused("an unknown end of a step")
    return _completed(record, run)


def named(data: bytes):
    """What a step copies from its run's record, of a record the reader turns down, whatever it is
    turned down for; `None` where the text does not state it."""
    try:
        record = load_json(data.decode())
        build, host, cell = record["build"], record["host"], record["cell"]
        if build["engine"] not in ENGINES or type(cell["disk_waits"]) is not bool:
            return None
        return SimpleNamespace(
            sha256=hashlib.sha256(data).hexdigest(), name=cell["name"], engine=build["engine"],
            build_commit=build["commit"], debug=build["debug"], machine=host["machine"],
            boot=host["boot"], session=host["session"],
            base_session=record["base_check"]["session"], scope=record["scope"],
            repetition=record["repetition"], binary_sha256=record["binary_sha256"],
            driver_source=record["driver_source_sha256"], store_mark=record["store_mark"],
            settings=record["settings"], stated_cell=json.dumps(cell, sort_keys=True),
            cell=SimpleNamespace(disk_waits=cell["disk_waits"]),
        )
    except (ValueError, KeyError, TypeError, RecursionError):
        return None


def read(folder: Path, runs, unread, attempts=(), machines=None, dumped={}, began=()) -> tuple[dict, dict]:
    """Every step the files give that holds to its run's record and to what its attempt's observation names,
    and why for every other, both by record hash. `unread` is `{hash: what named() gives}` of the records the
    reader turns down, `dumped` what `dumped()` gives and `began` the ids of the attempts whose step the
    runner says it started."""
    records, markers = write_collect.compactions(folder)
    held = {**unread, **{run.sha256: run for run in runs}}
    found, unfinished = write_collect.steps_by_run(records, markers, set(held))
    hashes: dict = {}
    for data in records.values():
        of = str(write_collect._object(data).get("run_record_sha256"))
        hashes.setdefault(of, set()).add(hashlib.sha256(data).hexdigest())
    of_record = {attempt.record_sha256: attempt for attempt in attempts}
    steps, faults = {}, {}
    for sha256 in set(found) | unfinished:
        run, attempt = held[sha256], of_record.get(sha256)
        try:
            if sha256 in found and (len(found[sha256]) > 1 or sha256 in unfinished):
                raise Refused("the step evidence of one run contradicts itself")
            if attempt and run and (
                    run.name, run.engine, run.repetition, run.machine, str(run.session).strip()) != (
                    attempt.cell, attempt.engine, attempt.repetition,
                    machines.get(attempt.machine), attempt.session):
                raise Refused("its run's record is not of the attempt")
            if sha256 not in found:
                # A failed step of unknown cause, if the runner says that it started it.
                steps[sha256] = write_bytes.Step(failure="other", unanswered=True)
            elif run is None:
                raise Refused("its run's record cannot be read, so it cannot be held to it")
            else:
                steps[sha256] = read_step(found[sha256][0], run)
        except Refused as why:
            faults[sha256] = str(why)
    for attempt in attempts:
        sha256, stated = attempt.record_sha256, dumped.get(attempt.id)
        there = hashes.get(sha256, ())
        # Started, and neither file of it is there: it failed, unless the observation names a record.
        held_run = held.get(sha256)
        waits = held_run is None or getattr(getattr(held_run, "cell", None), "disk_waits", True)
        if (sha256 is not None and attempt.id in began and waits
                and sha256 not in found and sha256 not in unfinished):
            steps[sha256] = write_bytes.Step(failure="other", unanswered=True)
        # A run that ended well took its end dump after its step. One whose observation could not be
        # written, or that something stopped, can have the step's record and no statement of it.
        due = attempt.state in (wa.FINISHED, "slow step") or (
            attempt.state == wa.INCOMPLETE and attempt.id in dumped)
        if stated is not None and stated not in there:
            why = "its observation names a step's record that is not the one there"
        elif stated is None and there and due:
            why = "its observation states no hash of the step's record"
        else:
            if stated is None and there and sha256 in steps:
                steps[sha256] = replace(steps[sha256], tied=False)
            continue
        if sha256 is None:
            raise Refused(f"the step of the attempt {attempt.id}: {why}")
        faults.setdefault(sha256, why)
    return steps, faults


# What the runner states of an attempt, and whether the attempt's step started.
OBSERVATION = {**run_shapes.OBSERVATION, "step_started": run_shapes.flag}


def _observation(path: Path) -> dict:
    try:
        observed = load_json(path.read_bytes())
    except ValueError as error:
        raise Refused(f"an observation that cannot be read: {path.name}: {error}") from error
    if not isinstance(observed, dict) or not _said(observed.get("attempt")):
        raise Refused(f"an observation of no attempt: {path.name}")
    return observed


def _unpublished(attempt, published) -> bool:
    """Whether "nothing published" is at odds with the attempt. A damaged record is kept under its
    hash and was never published; a run with figures was."""
    return (published is False and attempt.record_sha256 is not None
            and attempt.state in wa.WITH_FIGURES)


def _against(observed: dict, attempt) -> bool:
    """What an observation says of a step, once it is whole and agrees with its attempt."""
    if attempt is None:
        raise Refused(f"an observation of no attempt: {observed['attempt']}")
    published, said = observed.get("record_published"), observed["step_started"]
    contradicts = (
        _unpublished(attempt, published),
        # A step starts only after its run's record, and one that left a record has started.
        said is True and published is False,
        said is False and observed.get("end_dump_step_sha256") is not None,
    )
    if not run_shapes.fits(observed, OBSERVATION, True) or any(contradicts):
        raise Refused(f"an observation at odds with itself or its attempt: {attempt.id}")
    return said


def observations(folder: Path) -> dict:
    """The runner's observations by attempt id."""
    observed = {}
    for path in write_collect.published(folder) if folder.is_dir() else ():
        found = _observation(path)
        if observed.setdefault(found["attempt"], found) != found:
            raise Refused(f"two observations of one attempt disagree: {found['attempt']}")
    return observed


def dumped(observed: dict) -> dict:
    """`{attempt id: the hash its observation states of the step's record, or None}`."""
    said = {}
    for key, found in observed.items():
        said[key] = found.get("end_dump_step_sha256")
        if said[key] is not None and not run_shapes.sha256(said[key]):
            raise Refused(f"an observation whose step hash is not a hash: {key}")
    return said


def started(folder: Path, attempts, observed=None) -> dict:
    """`{attempt id: whether its step started}`, as far as the runner's observations say: `None`
    for a published record with nothing said of its step. `observed` is what `observations()` gave
    of the folder, so that it is not read again."""
    of_id = {attempt.id: attempt for attempt in attempts}
    said = {}
    for key, found in (observations(folder) if observed is None else observed).items():
        published = found.get("record_published")
        if "step_started" in found:
            said[key] = _against(found, of_id.get(key))
        elif published is True:
            said[key] = None
        elif published is False:
            # No record was published, so no step.
            if key in of_id and _unpublished(of_id[key], published):
                raise Refused(f"an observation at odds with itself or its attempt: {key}")
            said[key] = False
    return said
