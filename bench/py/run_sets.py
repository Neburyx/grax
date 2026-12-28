"""Holds the runs of a set to each other: the two arms of each pair, and all of them to the run plan."""

import collections

import run_attempts
import run_conditions
import run_shapes as shapes

DUMPS = "dumps"
READS = "read phases; end rows not compared"
ENDS = "each arm's own end check; end rows not compared"
# The repetition that is run only if the first two do not settle the verdict.
THIRD = 2


def expressed(phase):
    return not shapes.said(run_conditions.details_of(phase).get("not_expressible"))


def unlike(first, second):
    """Why the read phases of two arms of a fixture cell are not shown to have returned the same."""
    reasons = set()
    reads = [[found for found in arm["phases"] if found["kind"] == "read"] for arm in (first, second)]
    if len(reads[0]) != len(reads[1]):
        reasons.add(shapes.READS_UNLIKE)
    for pair in zip(*reads):
        found = [run_conditions.details_of(phase) for phase in pair]
        if all(map(expressed, pair)) and len({shapes.canonical(
                [arm.get(key) for key in ("cell", *run_conditions.RESULT)]) for arm in found}) > 1:
            reasons.add(shapes.READS_UNLIKE)
    return reasons


def arms(compared):
    """Adds to each run what differs from the other arm in what was read, and returns by attempt how its rows were
    compared. `compared` is a list of `(attempt, record, stamp, reasons)` of the runs that have another arm."""
    found, how = collections.defaultdict(list), {}
    for attempt, record, _, reasons in compared:
        key = attempt["cell"], run_attempts.repetition_of(attempt["id"])
        found[key].append((attempt, record, reasons))
    for pair in found.values():
        for attempt, record, reasons in pair:
            others = [other for other in pair if other[0]["engine"] != attempt["engine"]]
            fixture = "fixture" in run_conditions.input_of(record["cell"])
            read = any(phase["kind"] == "read" and expressed(phase) for phase in record["phases"])
            how[attempt["id"]] = (READS if read else ENDS) if fixture else DUMPS
            if fixture and not others:
                reasons.append(shapes.NO_OTHER_ARM)
            for _, other, _ in others:
                if any(expressed(mine) != expressed(theirs)
                       for mine, theirs in zip(record["phases"], other["phases"])):
                    reasons.append(shapes.ONE_ARM_EXPRESSED)
                if fixture:
                    reasons += unlike(record, other)
                    if not (run_conditions.ended(record) and run_conditions.ended(other)):
                        reasons.append(shapes.NO_FIXTURE_END)
    return how


def planned(inputs):
    """How the runs that count differ from the run plan. A run is there whatever its end state: a breach is a
    result. The order runs started in is each machine's attempts file's; between machines only the clocks say it,
    whichever file is listed first."""
    plan, attempts, stamps, sequence = (inputs[key] for key in ("plan", "attempts", "stamps", "sequence"))
    reasons = []

    def differs(kind, *what):
        reasons.append(f"{shapes.PLAN[kind]}: {':'.join(map(str, what))}")

    def started(attempt):
        stamp = stamps.get(attempt["id"])
        return stamp and stamp["started_at"]

    def before(first, second):
        """Whether `first` is shown to have started first. Only the clocks order two machines."""
        if first["machine"] == second["machine"]:
            return sequence[first["id"]] < sequence[second["id"]]
        return bool(started(first) and started(second)) and started(first) < started(second)

    plan_of = {(run["cell"], run["engine"], run["repetition"]): (position, run["machine"])
               for position, run in enumerate(plan["runs"])}
    counted, excluded, originals = collections.defaultdict(list), collections.Counter(), {}
    log = sorted(attempts, key=lambda attempt: sequence[attempt["id"]])
    for attempt in log:
        key = attempt["cell"], attempt["engine"], run_attempts.repetition_of(attempt["id"])
        # A run's first start is the first on the machine planned for it.
        if key in plan_of and attempt["machine"] == plan_of[key][1]:
            originals.setdefault(key, attempt)
        if attempt["decision"] is None:
            counted[key].append(attempt)
        else:
            excluded[attempt["cell"], attempt["engine"]] += 1

    third_runs_not_taken = []
    for key in plan_of:
        cell, engine, repetition = key
        if key in counted:
            continue
        if repetition == THIRD and not any(found[0] == cell and found[2] == THIRD for found in counted):
            third_runs_not_taken.append(":".join(map(str, key)))
        else:
            differs("missing", *key)
    for case, found in excluded.items():
        if found >= run_attempts.EXCLUDED_STOP:
            differs("stopped", *case)

    pairs = collections.defaultdict(list)
    for key, found in counted.items():
        cell, engine, repetition = key
        if len(found) > 1:
            differs("twice", *key)
        if key not in plan_of:
            differs("unplanned", *key)
            continue
        for attempt in found:
            if attempt["machine"] != plan_of[key][1]:
                differs("machine", *key)
            pairs[cell, repetition].append(attempt)

    for pair, found in pairs.items():
        sessions = {(attempt["machine"], attempt["session"]) for attempt in found}
        records = [inputs["records"].get(attempt["record_sha256"]) for attempt in found]
        hosts = {shapes.canonical(record["host"]) for record in records if record and record["host"]}
        if plan["profile"] == "gated" and (len(sessions) > 1 or len(hosts) > 1):
            differs("split", *pair)

    # The arms in the plan's order: as first started, and as they count, unless only one arm was made again.
    for cell, repetition in {(cell, repetition) for cell, _, repetition in originals}:
        keys = sorted((key for key in originals if (key[0], key[2]) == (cell, repetition)),
                      key=lambda key: plan_of[key])
        if len(keys) != 2:
            continue
        runs = [[originals[key] for key in keys]]
        replaced = [originals[key]["decision"] is not None for key in keys]
        here = [next((attempt for attempt in counted.get(key, ()) if attempt["machine"] == plan_of[key][1]), None)
                for key in keys]
        if len(set(replaced)) == 1 and all(here):
            runs.append(here)
        for first, second in runs:
            if first["machine"] == second["machine"] and not before(first, second):
                differs("arm order", cell, repetition)

    def deferred(key, first):
        """Whether an excluded attempt of the pair is shown to have come before the first start of this arm, which
        waited for it."""
        return any(attempt["decision"] is not None and attempt["cell"] == key[0]
                   and run_attempts.repetition_of(attempt["id"]) == key[2]
                   and before(attempt, first) for attempt in attempts)

    # Of each machine, the first starts of the runs follow the plan. A later one replaces an excluded run.
    for machine in plan["machines"]:
        first_starts = sorted(
            (sequence[attempt["id"]], plan_of[key][0]) for key, attempt in originals.items()
            if key[2] != THIRD and attempt["machine"] == machine and not deferred(key, attempt))
        positions = [position for _, position in first_starts]
        if positions != sorted(positions):
            differs("order", machine)
        times = [started(attempt) for attempt in log if attempt["machine"] == machine and started(attempt)]
        if times != sorted(times):
            differs("stamps", machine)
    for third in log:
        if run_attempts.repetition_of(third["id"]) == THIRD and not all(
                before(attempt, third) for (cell, _, repetition), found in counted.items()
                if cell == third["cell"] and repetition != THIRD for attempt in found):
            differs("third", third["cell"], third["engine"])
    reasons = sorted(set(reasons))
    return {"disposition": "invalid" if reasons else "valid", "reasons": reasons,
            "third_runs_not_taken": sorted(third_runs_not_taken)}
