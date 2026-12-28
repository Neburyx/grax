"""Says of every attempt of a set of runs whether it is valid, and if not, every reason why.

    python3 run_admit.py <set file> <result file>

A valid disposition of an attempt means that the identity, the authority and the conditions of the run hold, and nothing
about whether its set is complete. That is `set`, which holds the runs to the plan and says nothing about validity.
The result is written whole and never over a file. A damaged or inconsistent input stops the command and writes
nothing."""

import json
import os
import sys
import tempfile

import run_attempts
import run_conditions
import run_plan
import run_sets
import run_shapes as shapes
import write_collect
from run_attempts import Refused
from run_plan import ENGINES


def contents(path):
    try:
        with open(path, "rb") as found:
            return found.read()
    except OSError as error:
        raise Refused(f"an input cannot be read: {error}") from None


def by_name(path):
    """`{name: bytes}` of every file in a folder, but those a writer had not yet given their names."""
    try:
        names = sorted(os.listdir(path))
    except OSError as error:
        raise Refused(f"an input folder cannot be read: {error}") from None
    return {name: contents(os.path.join(path, name)) for name in names if not name.endswith(write_collect.UNPUBLISHED)}


def folder(path):
    """The bytes of every file in a folder."""
    return list(by_name(path).values())


def load(set_file):
    """Every input of a set, checked against its shape."""
    stated = shapes.parse(contents(set_file), shapes.SET, "the set file")
    base = os.path.dirname(os.path.abspath(set_file))

    def at(path):
        return os.path.join(base, path)

    def one(path, shape):
        return shapes.parse(contents(at(path)), shape, path)

    plan_bytes = contents(at(stated["plan"]))
    try:
        plan = run_plan.parse(plan_bytes.decode("utf-8"))
    except (ValueError, RecursionError) as error:
        raise Refused(f"the run plan cannot be read: {error}") from None
    go_aheads = {}
    for path in stated["go_aheads"]:
        data = contents(at(path))
        go_aheads[shapes.digest(data)] = shapes.parse(data, shapes.GO_AHEAD, path)
    environments = {}
    for path in stated["environments"]:
        manifest = one(path, shapes.ENVIRONMENT)
        environments.setdefault(shapes.environment_id(manifest), []).append(manifest)
    stamps = {}
    for data in folder(at(stated["stamps"])):
        stamp = shapes.parse(data, shapes.STAMP, "a stamp")
        if stamps.setdefault(stamp["attempt"], stamp) != stamp:
            raise Refused(f"two stamps for one attempt: {stamp['attempt']}")

    def by_key(datas, shape, key, what, exact=True, same=shapes.digest):
        found = {}
        for data in datas:
            value = shapes.parse(data, shape, f"a {what}", exact)
            as_given = same(data)
            if found.setdefault(value[key], (as_given, value))[0] != as_given:
                raise Refused(f"two {what}s for one {key}: {value[key]}")
        return found

    # Observations are compared by what they state; a step's records by their bytes, since a dump names one by its
    # digest, so that a copy written otherwise is another record.
    observed = {key: value for key, (_, value) in by_key(
        folder(at(stated["observations"])), shapes.OBSERVATION, "attempt", "observation",
        same=lambda data: shapes.canonical(json.loads(data))).items()}
    # Beside a step's record lies the driver's marker of its start, `<record's name>.started`, which holds the hash of
    # the run's record.
    kept = by_name(at(stated["compactions"]))
    steps = {name: data for name, data in kept.items() if not name.endswith(".started")}
    compactions = by_key(steps.values(), shapes.COMPACTION, "run_record_sha256", "compaction record", exact=False)
    records = {shapes.digest(data): shapes.record(data) for data in folder(at(stated["records"]))}
    orphaned = sorted(set(compactions) - set(records))
    if orphaned:
        raise Refused(f"a compaction record is of no record: {orphaned[0]}")
    unfinished = set()  # the runs whose step began and left no record
    for name, data in kept.items():
        if not name.endswith(".started"):
            continue
        marked, of = data.decode(errors="replace"), name.removesuffix(".started")
        if marked not in records:
            raise Refused(f"a compaction marker is of no record: {name}")
        if of not in steps:
            unfinished.add(marked)
        elif shapes.load(steps[of])["run_record_sha256"] != marked:
            raise Refused(f"a compaction marker is not of its record's run: {name}")
    if unfinished & set(compactions):
        raise Refused(f"the step evidence of one run contradicts itself: {min(unfinished & set(compactions))}")

    files = {machine: at(path) for machine, path in stated["attempts"].items()}
    if set(files) != set(plan["machines"]):
        raise Refused("the attempts files are not of exactly the run plan's machines")
    artifacts = [one(path, shapes.ARTIFACT) for path in stated["artifacts"]]
    if any(manifest["program"] == "paired-driver" and (manifest["debug"] or manifest["fault_injection"])
           for manifest in artifacts):
        raise Refused("a paired-driver artifact is a debug build or injects faults")
    identities = shapes.identities([one(path, shapes.IDENTITY_RECORD) for path in stated["identities"]],
                                   go_aheads, plan["machines"])
    lists = at(stated["lists"])
    cases = {(line["cell"], line["engine"]) for line in run_attempts.read(files, identities).values()}
    cases.update((run["cell"], run["engine"]) for run in plan["runs"])
    try:
        listed = [name[:-len(".json")].rpartition(".") for name in os.listdir(lists) if name.endswith(".json")]
    except OSError as error:
        raise Refused(f"the folder of attempt lists cannot be read: {error}") from None
    if not all(cell and engine in ENGINES for cell, _, engine in listed):
        raise Refused("an attempt list is not named for a cell and a known engine")
    cases.update((cell, engine) for cell, _, engine in listed)
    attempts = [line for cell, engine in sorted(cases)
                for line in run_attempts.case(files, lists, cell, engine, identities)]
    for what, found in (("stamp", stamps), ("observation", observed)):
        unknown = sorted(set(found) - {line["id"] for line in attempts})
        if unknown:
            raise Refused(f"a {what} is of no attempt: {unknown[0]}")
    # Each machine's attempts file is in the order its runs started. Two machines' numbers say nothing of each other.
    sequence = {key: number for number, key in enumerate(run_attempts.read(files, identities))}
    return {
        "profile": plan["profile"],
        "plan": plan,
        "plan_sha256": shapes.digest(plan_bytes),
        "attempts": attempts,
        "sequence": sequence,
        "records": records,
        "observed": observed,
        "compactions": compactions,
        "unfinished": unfinished,
        "comparisons": [shapes.parse(data, shapes.PARITY, "a parity observation")
                        for data in folder(at(stated["parity"]))],
        "sides": {shapes.digest(data) for data in folder(at(stated["sides"]))},
        "go_aheads": go_aheads,
        "artifacts": artifacts,
        "environments": environments,
        "proofs": [proof for path in stated["filter_proofs"] for proof in one(path, shapes.PROOFS)],
        "lock": None if stated["lock"] is None else one(stated["lock"], shapes.LOCK),
        "stamps": stamps,
    }


def drivers(inputs, engine, binary):
    """The qualified paired-driver manifests of one binary."""
    wanted = ("paired-driver", engine, binary)
    return [manifest for manifest in inputs["artifacts"]
            if (manifest["program"], manifest["engine"], manifest["binary_sha256"]) == wanted]


def identity(inputs, record, attempt, stamp):
    """Why the record is not from a qualified program on a qualified machine."""
    reasons = []
    host, build, engine = record["host"], record["build"], record["build"]["engine"]
    provenance = {"host": host, "commits": record["commits"], "build commit": build["commit"],
                  "driver hash": record["driver_source_sha256"], "build flags": record["build_flags"],
                  "agreed terms": record["agreed"], "filter state": record["filter"],
                  "kernel": record["environment"]["kernel"]}
    reasons += [shapes.MISSING[key] for key, value in provenance.items() if value is None]
    if record["mode"] != "measure":
        reasons.append(shapes.NOT_MEASURING)
    if record["version"] != shapes.RECORD_VERSION:
        reasons.append(shapes.OTHER_VERSION)
    if build["debug"]:
        reasons.append(shapes.DEBUG)
    if engine not in ENGINES:
        reasons.append(shapes.NO_ENGINE)
    elif attempt and engine != attempt["engine"]:
        reasons.append(shapes.OTHER_ENGINE)

    qualified = drivers(inputs, engine, record["binary_sha256"])
    if not qualified:
        reasons.append(shapes.NO_ARTIFACT)
    for manifest in qualified:
        for reason, found, stated in (
                (shapes.BUILD_COMMIT, build["commit"], manifest["commit"]),
                (shapes.COMMITS_UNLIKE, record["commits"], manifest["commits"]),
                (shapes.BUILD_FLAGS, record["build_flags"], manifest["build_flags"]),
                (shapes.DRIVER_HASH, record["driver_source_sha256"], manifest["driver_source_sha256"])):
            if found is not None and found != stated:
                reasons.append(reason)
        if engine == "redb" and manifest["adapter_sha256"] is None:
            reasons.append(shapes.NO_ADAPTER)

    if stamp is None:
        return reasons + ([shapes.NO_STAMP] if attempt else [])
    manifests = [manifest for manifest in inputs["environments"].get(stamp["environment"], [])
                 if manifest["name"] == attempt["machine"]]
    if not manifests:
        return reasons + [shapes.ENVIRONMENT_UNKNOWN]
    # What the identifier covers is the same in every manifest of it.
    first, system = manifests[0], record["environment"]
    if record["binary_sha256"] not in first["binaries"]:
        reasons.append(shapes.BINARY_UNLISTED)
    if host and host["machine"] not in [manifest["machine"] for manifest in manifests]:
        reasons.append(shapes.OTHER_MACHINE)
    if (system["os"], system["arch"]) != (first["os"], first["arch"]) or (
            system["kernel"] not in (None, first["kernel"])):
        reasons.append(shapes.OTHER_SYSTEM)
    if host and host["session"] != attempt["session"]:
        reasons.append(shapes.OTHER_SESSION)
    return reasons


def authority(inputs, record, attempt):
    """Why the go-ahead the attempt used does not cover the run the record states."""
    reasons = []
    go_ahead_sha256, cell, engine, _ = attempt["id"].split(":")
    stated, filtered, host = record["cell"], record["filter"], record["host"]
    if (stated["name"], record["build"]["engine"], record["repetition"]) != (
            cell, engine, run_attempts.repetition_of(attempt["id"])):
        reasons.append(shapes.NOT_THE_RUN)
    go = inputs["go_aheads"].get(go_ahead_sha256)
    if go is None:
        reasons.append(shapes.NO_GO_AHEAD)
    else:
        if record["scope"] != go["scope"]:
            reasons.append(shapes.SCOPE)
        if shapes.canonical(stated) not in [shapes.canonical(listed) for listed in go["cells"]]:
            reasons.append(shapes.CELL_UNLISTED)
        if record["repetition"] >= go["repetitions"]:
            reasons.append(shapes.REPETITION)
        if go["binary_sha256"].get(engine) != record["binary_sha256"]:
            reasons.append(shapes.BINARY_UNAUTHORISED)
        agreed = {key: go[key] for key in shapes.AGREED}
        if record["agreed"] is not None and shapes.canonical(record["agreed"]) != shapes.canonical(agreed):
            reasons.append(shapes.TERMS)
        # The other arm the same go-ahead lists must be built from the same driver.
        ours = drivers(inputs, engine, go["binary_sha256"].get(engine))
        theirs = [manifest for other in ENGINES if other != engine
                  for manifest in drivers(inputs, other, go["binary_sha256"].get(other))]
        if ours and theirs and len({manifest["driver_source_sha256"] for manifest in ours + theirs}) > 1:
            reasons.append(shapes.DRIVERS_DIFFER)
    if filtered is None:
        return reasons
    if filtered["installed"] == stated["disk_waits"] or (
            not filtered["installed"] and filtered["launcher_sha256"] is not None):
        reasons.append(shapes.FILTER_STATE)
    wanted = {"arm": engine, "binary_sha256": record["binary_sha256"],
              "launcher_sha256": filtered["launcher_sha256"], "machine": host and host["machine"]}
    if filtered["installed"] and wanted not in inputs["proofs"]:
        reasons.append(shapes.NO_PROOF)
    return reasons


def settings_hold(record):
    """Whether what the store had is what the cell asked."""
    had = {setting["name"]: setting["value"] for setting in record["settings"]}
    if len(had) != len(record["settings"]):
        return False
    asked = record["cell"]["settings"]
    for name, reading in (("store_cache_bytes", "observed"), ("total_ceiling_bytes", "observed"),
                          ("write_buffer_percent", "configured"), ("log_flush_trigger_bytes", "configured")):
        value = had.get(name, {})
        if reading == "configured" and record["build"]["engine"] == "redb":
            if set(value) != {"inapplicable"}:
                return False
        elif shapes.canonical(value) != shapes.canonical({reading: asked[name]}):
            return False
    return True


def conditions(record, stamp):
    """Why the settings, the durability, the memory or the seeds are not the cell's."""
    reasons = []
    cell, warm_up = record["cell"], record["warm_up"]
    if not settings_hold(record):
        reasons.append(shapes.SETTINGS_UNLIKE)
    if not (record["persist"] or "").strip():
        reasons.append(shapes.NO_PERSIST)
    if stamp and stamp["memory_max_bytes"] != cell["settings"]["total_ceiling_bytes"]:
        reasons.append(shapes.MEMORY_LIMIT)
    if stamp and stamp["swap_max_bytes"] != 0:
        reasons.append(shapes.SWAP)
    drawn = warm_up and {key: warm_up[key] for key in shapes.WARM_UP}
    if drawn != (shapes.WARM_UP if cell["warm"] else None):
        reasons.append(shapes.WARM_UP_UNLIKE)

    def lookups(phases, said):
        return [[said(phase).get(key) for key in ("observation", "seed", "count")]
                for phase in phases if phase["kind"] == "lookup"]

    taken = lookups(record["phases"], lambda phase: phase["details"] if isinstance(phase["details"], dict) else {})
    if shapes.canonical(taken) != shapes.canonical(lookups(cell["phases"], lambda phase: phase)):
        reasons.append(shapes.LOOKUP_UNLIKE)
    return reasons


def locked(inputs, record, stamp):
    """Why a gated run is not one the lock covers."""
    lock = inputs["lock"]
    if lock is None:
        return [shapes.NO_LOCK]
    reasons = []
    if record["cell"]["settings"] != lock["settings"]:
        reasons.append(shapes.LOCKED_SETTINGS)
    if record["commits"] is not None and record["commits"] != lock["commits"]:
        reasons.append(shapes.LOCKED_COMMITS)
    if stamp:
        if stamp["lock"] != shapes.lock_id(lock):
            reasons.append(shapes.OTHER_LOCK)
        if stamp["started_at"] < lock["locked_at"]:
            reasons.append(shapes.BEFORE_LOCK)
        if stamp["environment"] not in lock["environments"]:
            reasons.append(shapes.LOCKED_ENVIRONMENT)
    return reasons


def pairs(found):
    """Adds to both arms of a cell and repetition what differs between them. `found` is a list of
    `(attempt, record, stamp, reasons)`."""
    arms = {}
    for attempt, record, stamp, reasons in found:
        key = attempt["cell"], run_attempts.repetition_of(attempt["id"])
        filtered = record["filter"]
        compared = {"driver source": record["driver_source_sha256"],
                    "commits": record["commits"],
                    "cell": shapes.canonical(record["cell"]),
                    "disk waits": record["cell"]["disk_waits"],
                    "filter state": filtered and filtered["installed"],
                    "total ceiling": record["cell"]["settings"]["total_ceiling_bytes"],
                    "memory limit": stamp and stamp["memory_max_bytes"],
                    "expected state": record["base_check"] and record["base_check"].get("expected_sha256"),
                    "host": record["host"] and [record["host"][key] for key in ("machine", "boot", "session")]}
        arms.setdefault(key, {}).setdefault(attempt["engine"], []).append((compared, reasons))
    for by_engine in arms.values():
        for first, first_reasons in by_engine.get(ENGINES[0], []):
            for second, second_reasons in by_engine.get(ENGINES[1], []):
                differs = [shapes.PAIR["machine, boot or session" if key == "host" else key]
                           for key in first if first[key] != second[key]]
                first_reasons += differs
                second_reasons += differs


def admit(inputs):
    """The result: one entry for every attempt, and one for every record that no attempt names."""
    entries, compared, streams = [], [], []
    named = [line["record_sha256"] for line in inputs["attempts"]]
    for attempt in inputs["attempts"]:
        key, record_sha256 = attempt["id"], attempt["record_sha256"]
        stamp = inputs["stamps"].get(key)
        record = inputs["records"].get(record_sha256)
        reasons, step = [], None
        if attempt["decision"] is not None:
            reasons.append(shapes.EXCLUDED + attempt["decision"]["cause"])
        if record_sha256 not in inputs["records"]:
            reasons.append(shapes.NO_RECORD)
        elif record is None:
            reasons.append(shapes.UNREADABLE)
        if record_sha256 is not None and named.count(record_sha256) > 1:
            reasons.append(shapes.CLAIMED_TWICE)
        if record is None:
            if key.split(":")[0] not in inputs["go_aheads"]:
                reasons.append(shapes.NO_GO_AHEAD)
        else:
            reasons += identity(inputs, record, attempt, stamp)
            reasons += authority(inputs, record, attempt)
            reasons += conditions(record, stamp)
            observed = inputs["observed"].get(key)
            step_sha256, compaction = inputs["compactions"].get(record_sha256, (None, None))
            unfinished = record_sha256 in inputs["unfinished"]
            # A step that the runner started, that left neither file and that the observation names no
            # record of, began and did not finish.
            began = (compaction is None and observed is not None and observed.get("step_started") is True
                     and observed.get("end_dump_step_sha256") is None
                     and run_conditions.has_step(record["cell"]))
            step = run_conditions.step(record, attempt, compaction, unfinished or began)
            reasons += run_conditions.figures(record)
            reasons += run_conditions.observations(record)
            reasons += run_conditions.base(record, attempt)
            reasons += run_conditions.reads(record)
            reasons += run_conditions.writes(record)
            reasons += run_conditions.runner(record, attempt, observed, inputs["sides"], step_sha256, unfinished)
            if inputs["profile"] == "gated":
                reasons += locked(inputs, record, stamp)
            if attempt["decision"] is None and inputs["profile"] != "tuning":
                compared.append((attempt, record, stamp, reasons))
                if "fixture" not in run_conditions.input_of(record["cell"]):
                    streams.append((attempt, record_sha256, reasons))
        entry = {field: attempt[field] for field in ("id", "cell", "engine", "machine", "session", "end_state",
                                                     "record_sha256")}
        entries.append({**entry, "environment": stamp and stamp["environment"], "lock": stamp and stamp["lock"],
                        "step": step, "reasons": reasons})
    pairs(compared)
    run_conditions.parity(streams, inputs["comparisons"], inputs["observed"])
    how = run_sets.arms(compared)
    for entry in entries:
        entry["parity"] = how.get(entry["id"])

    for record_sha256, record in inputs["records"].items():
        if record_sha256 in named:
            continue
        reasons = [shapes.NO_ATTEMPT]
        entry = dict.fromkeys(
            ("id", "cell", "engine", "machine", "session", "end_state", "environment", "lock", "step",
             "parity"))
        if record is None:
            reasons.append(shapes.UNREADABLE)
        else:
            reasons += identity(inputs, record, None, None)
            entry["cell"], entry["engine"] = record["cell"]["name"], record["build"]["engine"]
            entry["session"] = record["host"] and record["host"]["session"]
        entries.append({**entry, "record_sha256": record_sha256, "reasons": reasons})

    for entry in entries:
        entry["reasons"] = sorted(set(entry["reasons"]))
        entry["disposition"] = "invalid" if entry["reasons"] else "valid"
    entries.sort(key=lambda entry: (entry["id"] or "", entry["record_sha256"] or ""))
    return {"version": 1, "profile": inputs["profile"], "plan_sha256": inputs["plan_sha256"],
            "set": run_sets.planned(inputs), "attempts": entries}


def render(result):
    """The result as text, one attempt to a line, the same bytes for the same result."""
    lines = [json.dumps(entry, sort_keys=True) for entry in result["attempts"]]
    head = json.dumps({key: value for key, value in result.items() if key != "attempts"}, sort_keys=True)
    return head[:-1] + ', "attempts": [\n' + ",\n".join(lines) + "\n]}\n"


def publish(text, path):
    """Writes the whole file, and never over one. What a killed command left behind is not in the way."""
    try:
        handle, part = tempfile.mkstemp(suffix=".part", dir=os.path.dirname(os.path.abspath(path)))
        with open(handle, "w", encoding="utf-8") as out:
            os.chmod(part, 0o644)
            out.write(text)
            out.flush()
            os.fsync(out.fileno())
        try:
            os.link(part, path)
        finally:
            os.remove(part)
    except OSError as error:
        raise Refused(f"the result cannot be written: {error}") from None


def main(arguments):
    if len(arguments) != 2:
        print("usage: run_admit.py <set file> <result file>", file=sys.stderr)
        return 2
    try:
        publish(render(admit(load(arguments[0]))), arguments[1])
    except Refused as error:
        print(f"refused: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
