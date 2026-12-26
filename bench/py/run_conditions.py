"""Whether the conditions of one run were met: what its record shows, and what its runner observed beside it."""

import json
import re

import run_attempts
import run_shapes as shapes
from run_plan import ENGINES

# No size is agreed below which what the open flushed for an earlier run does not matter, so any of it refuses.
NEGLIGIBLE_RECOVERY_BYTES = 0
PROCESS = ("process_read_bytes", "process_written_bytes", "process_cancelled_write_bytes", "process_wchar_bytes")
DEVICE = ("device_read_bytes", "device_written_bytes")
# What an engine with a log says it wrote, and what follows from it. An engine without one has none of these.
ENGINE = ("engine_flushed_bytes", "engine_recovery_flushed_bytes", "engine_compacted_bytes",
          "log_and_everything_else_by_subtraction_bytes")
# The bytes a completed compaction step states.
STEP_FIGURES = (*PROCESS, *DEVICE, *ENGINE, "store_allocated_start_bytes", "store_allocated_end_bytes",
                "store_grown_bytes", "store_shrunk_bytes", "unsampled_reopen_table_bytes")
BACKLOG = ("backlog_running_flushes", "backlog_running_compactions", "backlog_pending_compaction_bytes",
           "backlog_level0_files", "backlog_write_stopped", "backlog_delayed_write_rate")
# The points of a run each kind of reading can be taken at.
OBSERVED = {"lookup": ("post_burst", "naturally_quiescent", "after_compaction"),
            "read": ("post_burst", "compacted_base")}


def has_step(cell):
    """Whether a run of the cell is followed by a compaction step: a stream's run with disk waits."""
    return cell["disk_waits"] and "fixture" not in cell.get("input", {})


def sound(name, figure):
    """A figure that was read, or that says why there is none to read. Only an engine's accounting row may hold part
    of what its name says."""
    if not isinstance(figure, dict):
        return False
    state = figure.get("state")
    if state == "inapplicable":
        return shapes.said(figure.get("reason"))
    if state == "partial" and not (name.startswith("accounting_") and shapes.said(figure.get("reason"))):
        return False
    return state in ("measured", "partial") and shapes.number(figure.get("value"))


def all_sound(found):
    return all(sound(name, figure) for name, figure in found.items())


def measured(found, name):
    return name in found and sound(name, found[name]) and found[name]["state"] == "measured"


def stated(found, name, needed):
    """Whether the figure is there: measured, or, where it is not `needed`, with the reason there is none."""
    return measured(found, name) or (not needed and name in found and sound(name, found[name]))


def figures(record):
    """Why a figure or a counter cannot be used."""
    reasons = []
    if not all(map(all_sound, [record["figures"]] + [phase["figures"] for phase in record["phases"]])):
        reasons.append(shapes.BAD_FIGURE)
    found, logged = record["figures"], record["build"]["engine"] != "redb"
    needed = [(name, True) for name in PROCESS]
    needed += [(name, record["cell"]["disk_waits"]) for name in DEVICE]
    needed.append(("engine_recovery_flushed_bytes", logged))
    if not all(stated(found, name, need) for name, need in needed):
        reasons.append(shapes.NO_COUNTER)
    if measured(found, "engine_recovery_flushed_bytes"):
        if found["engine_recovery_flushed_bytes"]["value"] > NEGLIGIBLE_RECOVERY_BYTES:
            reasons.append(shapes.RECOVERED)
    return reasons


def out_adjacency(name):
    """Whether the cell is one the engines are compared by: each such read is the first after its burst."""
    return re.fullmatch(r"out-\d+", str(name)) is not None


def observations(record):
    """Why a lookup or a read is not of the point of the run it says it was taken at. A lookup ends a burst and a
    read does not."""
    reasons = [] if shapes.said(record["quiescence"]) else [shapes.NOT_QUIET]
    burst, compacted, quiet, backlog, written, read_since = False, False, False, False, False, False
    held = record["cell"].get("input", {}).get("loaded", 0)
    for phase in record["phases"]:
        kind, details = phase["kind"], phase["details"] if isinstance(phase["details"], dict) else {}
        if kind == "apply":
            end = details.get("end")
            wrote = end is None or end > held
            held = held if end is None else end
            burst, compacted, quiet = wrote, False, False
            written, read_since = written or wrote, read_since and not wrote
            backlog = all(name in phase["figures"] and sound(name, phase["figures"][name]) for name in BACKLOG)
        elif kind == "maintain":
            burst, compacted, quiet = False, True, False
        elif kind == "quiesce":
            burst, quiet = False, True
        elif kind in OBSERVED:
            observed, taken = details.get("observation"), not {"skipped", "not_expressible"} & set(details)
            if observed not in OBSERVED[kind]:
                reasons.append(shapes.UNKNOWN_OBSERVATION)
            elif observed == "post_burst":
                if taken and not (burst and backlog and measured(phase["figures"], "gap_nanos")):
                    reasons.append(shapes.NO_BURST_READINGS)
                if kind == "read" and read_since and out_adjacency(details.get("cell")):
                    reasons.append(shapes.GATED_NOT_FIRST)
            elif observed == "compacted_base":
                if written or compacted:
                    reasons.append(shapes.NOT_BASE)
            elif taken and not (quiet and compacted == (observed == "after_compaction")):
                reasons.append(shapes.NOT_QUIET)
            if kind == "lookup":
                burst = False
            else:
                read_since = True
    return reasons


def copy_of_proof(record):
    """Whether the checked copy of a fixture's store is of the record's proof, and the proof of this run's base."""
    cell, proof, copy = record["cell"], record.get("base_proof"), record["base_check"].get("fixture")
    if not isinstance(proof, dict) or not isinstance(copy, dict):
        return False
    base = cell["input"]
    kind = {"complete": "compacted", "burst": "loaded"}.get(base.get("base"))
    # The driver hashes the proof as it writes it: compact, its fields in their order.
    text = json.dumps(proof, separators=(",", ":"), ensure_ascii=False).encode()
    return (copy.get("proof_sha256") == shapes.digest(text) and bool(copy.get("files"))
            and all(copy.get(key) == proof.get(key) is not None for key in ("commits", "edges"))
            and (proof.get("engine"), proof.get("kind")) == (record["build"]["engine"], kind)
            and [proof.get(key) for key in ("edges", "edges_per_commit")]
            == [base.get(key) for key in ("loaded", "edges_per_commit")]
            and shapes.canonical(proof.get("settings")) == shapes.canonical(cell["settings"]))


def base(record, attempt):
    """Why the base check is not of this run's base."""
    check, cell = record["base_check"], record["cell"]
    if check is None:
        return [shapes.NO_BASE_CHECK]
    reasons = []
    if check.get("arm") != record["build"]["engine"]:
        reasons.append(shapes.BASE_ARM)
    if not shapes.sha256(check.get("expected_sha256")):
        reasons.append(shapes.BASE_UNSTATED)
    if "fixture" in cell.get("input", {}):
        found = check.get("fixture")
        if not copy_of_proof(record):
            reasons.append(shapes.BASE_PROOF)
    else:
        found = check.get("base")
        loaded = check.get("loaded_with")
        if not isinstance(loaded, dict) or any(
                shapes.canonical(loaded.get(key)) != shapes.canonical(cell.get(key)) for key in ("input", "settings")):
            reasons.append(shapes.BASE_INPUT)
    if not isinstance(found, dict) or found.get("commits") != record["base_commits"]:
        reasons.append(shapes.BASE_OTHER)
    if (str(check.get("session")).strip(), check.get("repetition")) != (
            attempt["session"], run_attempts.repetition_of(attempt["id"])):
        reasons.append(shapes.BASE_RUN)
    return reasons


def side_files(record):
    """The side files the run must have, each as what the record holds of it: a hash, or nothing."""
    owed = [record.get("series")] if any(
        phase["kind"] == "read" and isinstance(phase["details"], dict)
        and phase["details"].get("observation") == "post_burst" for phase in record["phases"]) else []
    owed += [isinstance(phase["details"], dict) and phase["details"].get("report")
             for phase in record["phases"] if phase["kind"] == "memory"]
    return [found.get("side_sha256") if isinstance(found, dict) else None for found in owed]


def runner(record, attempt, observed, sides, step_sha256):
    """Why what the runner saw of the run does not hold. `step_sha256` is the hash of the run's compaction record."""
    reasons = [] if [phase["kind"] for phase in record["phases"]] == [
        phase["kind"] for phase in record["cell"]["phases"]] else [shapes.PHASES_UNLIKE]
    named = side_files(record)
    if None in named:
        reasons.append(shapes.NO_SIDE_NAMED)
    if not {found for found in named if found is not None} <= sides:
        reasons.append(shapes.NO_SIDE_FILE)
    if attempt["end_state"] not in run_attempts.WITH_FIGURES:
        reasons.append(shapes.NOT_COMPLETE)
    if observed is None:
        return reasons + [shapes.NOT_OBSERVED]
    if observed["exit_code"] != 0:
        reasons.append(shapes.EXIT)
    if not observed["record_published"]:
        reasons.append(shapes.UNPUBLISHED)
    if observed["resident_bytes"] != 0:
        reasons.append(shapes.RESIDENT)
    if observed["disturbances"]:
        reasons.append(shapes.DISTURBED)
    if observed["base_dump_sha256"] is None:
        reasons.append(shapes.NO_BASE_DUMP)
    if observed["end_dump_sha256"] is None:
        reasons.append(shapes.NO_END_DUMP)
    elif step_sha256 is not None and observed["end_dump_step_sha256"] != step_sha256:
        reasons.append(shapes.DUMP_BEFORE_STEP)
    if step_sha256 is None and observed["end_dump_step_sha256"] is not None:
        reasons.append(shapes.STEP_NOT_IN_SET)
    device = observed["device"]
    if device is None:
        reasons.append(shapes.NO_DEVICE)
    if device is not None and min(device.values()) < 0:
        reasons.append(shapes.NEGATIVE_DEVICE)
    return reasons


def step(record, attempt, found):
    """What became of the compaction step: `found` is the run's compaction record, or None."""
    if not has_step(record["cell"]):
        return "none" if found is None else "not this run's"
    if found is None:
        return "missing"
    host = record["host"]
    ours = (found["mode"] == "measure" and found["build"]["engine"] == record["build"]["engine"]
            and all(found[key] == record[key] for key in
                    ("binary_sha256", "driver_source_sha256", "scope", "repetition"))
            and shapes.canonical(found["cell"]) == shapes.canonical(record["cell"])
            and shapes.canonical(found["host"]) == shapes.canonical(host)
            and found["session"].strip() == attempt["session"])
    if not ours:
        return "not this run's"
    logged = record["build"]["engine"] != "redb"
    finished = found["end"].get("state") == "completed" and all_sound(found["figures"]) and all(
        stated(found["figures"], name, logged or name not in (*ENGINE, "unsampled_reopen_table_bytes"))
        for name in STEP_FIGURES)
    return "completed" if finished else "failed"


def parity(found, comparisons, observed):
    """Adds to each run why the rows of its pair are not shown equal. `found` is a list of
    `(attempt, record_sha256, reasons)` of the runs that have another arm."""
    def arm(attempt):
        return attempt["cell"], run_attempts.repetition_of(attempt["id"])

    runs = {sha256: (attempt, reasons) for attempt, sha256, reasons in found}
    for attempt, sha256, reasons in found:
        ours = [seen for seen in comparisons if seen["records"].get(attempt["engine"]) == sha256]
        if not ours:
            reasons.append(shapes.NO_PARITY)
        for seen in ours:
            if seen["exit_code"] != 0:
                reasons.append(shapes.PARITY_FAILED)
            for engine in ENGINES:
                other = runs.get(seen["records"].get(engine))
                if other is None or other[0]["engine"] != engine or arm(other[0]) != arm(attempt):
                    reasons.append(shapes.PARITY_OTHER_RUNS)
                    continue
                dumps = observed.get(other[0]["id"])
                for point in ("base", "end"):
                    held = dumps and dumps[f"{point}_dump_sha256"]
                    if seen[point][engine] != held:
                        reasons.append(shapes.PARITY_OTHER_DUMPS)
