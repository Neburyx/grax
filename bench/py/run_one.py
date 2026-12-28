"""Runs one attempt of a benchmark run with every control of the measurement contract, and the compaction step after
it, and leaves its evidence.

    python3 run_one.py <job file>

The job names one arm of one cell and repetition. In order: the store is restored, its base check is made, the page
cache is dropped and checked, the driver is started in a fresh cgroup, and when it says it has ended the device
counters are read after a drain and it is told to go on, which publishes the record. Nothing copies or writes the
store between the base check and the run.

A stream's run with disk waits is followed by the compaction step, from the same program, on the store as the run left
it, in a fresh cgroup with the run's limit. The page cache is synced and drained before it and not dropped: the step
starts warm, and no time is to be read from it. Its record and the driver's marker of its start go to the job's
compactions folder, and the end dump is taken after it. Whatever refuses before the attempt begins leaves nothing; from then on the
attempt ends in a state of `run_attempts`, with a stamp, an observation and, if published, its record. One time limit,
the go-ahead's, runs from the beginning of the attempt to its end.

The store is left in place. What else happens at the end of the run and the removal of the store are not here, and
until the dumps are made the command refuses every job. What it asks of the machine is in `run_machine`."""

import datetime
import json
import os
import selectors
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import uuid

import run_attempts
import run_conditions
import run_machine
import run_plan
import run_shapes as shapes
from run_attempts import Refused
from run_machine import Stop

JOB = {
    "engine": shapes.engine_name, "driver": shapes.text, "launcher": shapes.optional(shapes.text), "run": shapes.text,
    "go_ahead": shapes.text, "proofs": shapes.optional(shapes.text), "identity": shapes.text, "base": shapes.text,
    "base_proof": shapes.optional(shapes.text), "machine": shapes.text,
    "attempts": lambda found: isinstance(found, dict) and all(map(shapes.text, found.values())),
    "lists": shapes.text, "environment": shapes.text, "lock": shapes.optional(shapes.text), "work": shapes.text,
    "results": shapes.text, "records": shapes.text, "stamps": shapes.text, "observations": shapes.text,
    "compactions": shapes.text,
}
PATHS = ("driver", "launcher", "run", "go_ahead", "proofs", "identity", "base", "base_proof", "lists",
         "environment", "lock", "work", "results", "records", "stamps", "observations", "compactions")
ENDED = "ended"
CONTINUE = "continue\n"
# Free space at which a run is stopped before the disk is full.
FREE_DISK_STOP = 10 << 30
CHUNK = 16 << 20
# What the runner tells the driver of the run; the run file's own word on these is not taken.
OWNED = ("base_check", "record", "series", "engine_log", "base_proof", "restore", "launcher", "compaction_record",
         "compaction_engine_log")
KILLED = "not reached: the step was killed for memory"
# The dump step. There is none yet.
DUMPS = None


def write_new(path, data):
    """Writes a file that does not exist, to stay: whole or not at all."""
    with tempfile.NamedTemporaryFile(dir=os.path.dirname(path), suffix=".part") as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())
        os.link(out.name, path)


def line_of(value):
    return (json.dumps(value) + "\n").encode()


def regular(path):
    """The file, open for reading. Nothing else is opened: a pipe would hold the runner for ever."""
    handle = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    if not stat.S_ISREG(os.fstat(handle).st_mode):
        os.close(handle)
        raise OSError(f"not a regular file: {path}")
    return os.fdopen(handle, "rb")


def contents(path):
    try:
        with regular(path) as found:
            return found.read()
    except OSError as error:
        raise Refused(f"an input cannot be read: {error}") from None


def file_sha256(path):
    return shapes.digest(contents(path))


def size_of(path):
    """The bytes of a file, or of the files under a folder."""
    if os.path.isfile(path):
        return os.path.getsize(path)
    total = 0
    for top, _, names in os.walk(path):
        for name in names:
            try:
                total += os.lstat(os.path.join(top, name)).st_size
            except FileNotFoundError:
                pass  # removed between the listing and the look
    return total


def by_its_limit(events):
    """Whether the memory events of one of the runner's own cgroups, fresh and with none below it, show that its own
    limit had the kernel kill in it. `oom` counts its own usage reaching that limit; `oom_kill` alone counts whoever
    killed there, the machine's own shortage too. Both at once by chance is not told apart."""
    return bool(events.get("oom") and events.get("oom_kill"))


class Stranded(Exception):
    """An attempt has begun and its end could not be recorded."""


class NoDumps:
    """Takes no dump, so that admission refuses the attempt for both. Each call may run programs through `child`,
    under the attempt's limits."""

    def copy(self, store, child):
        """Takes what a base dump is made of, after the restore and before the base check."""

    def base(self, child):
        """The hash of the base dump of the copy, made before the page cache is dropped."""

    def end(self, store, child):
        """The hash of the end dump of the run's store."""


def resolved(path, keep=False):
    """The path without links, `..` or a trailing slash. With `keep`, a link at its last name stays one, so that it is
    seen for what it is."""
    while len(path) > 1 and path.endswith((os.sep, os.sep + ".")):
        path = path[:-1]
    above, last = os.path.split(path)
    if keep and last not in ("", ".."):
        return os.path.join(os.path.realpath(above), last)
    return os.path.realpath(path)


def load(job_file):
    """The job with its paths resolved and everything it names checked. Nothing is changed."""
    job = shapes.parse(contents(job_file), JOB, "the job")
    base = os.path.dirname(os.path.abspath(job_file))
    for key in PATHS:
        if job[key] is not None:
            # A link for the base or the work folder is refused, so it has to stay visible.
            job[key] = resolved(os.path.join(base, job[key]), keep=key in ("base", "work"))
    job["attempts"] = {machine: resolved(os.path.join(base, path)) for machine, path in job["attempts"].items()}
    return job


def unfit(store):
    """Why a base cannot be copied: it is or holds something that is neither a regular file nor a folder."""
    def refuse(error):
        raise error

    try:
        found = [store]
        if stat.S_ISDIR(os.lstat(store).st_mode):
            for top, folders, files in os.walk(store, onerror=refuse):
                found += [os.path.join(top, name) for name in folders + files]
        for path in found:
            mode = os.lstat(path).st_mode
            if not (stat.S_ISREG(mode) or stat.S_ISDIR(mode)):
                return f"the base store is or holds a link or a special file: {path}"
            if not os.access(path, os.R_OK):
                return f"the base store cannot be read: {path}"
    except FileNotFoundError:
        return "there is no base store"
    except OSError as error:
        return f"the base store cannot be read: {error}"
    return None


def plain_file(path):
    """A regular file that is not a link and can be read."""
    try:
        if not stat.S_ISREG(os.lstat(path).st_mode):
            return False
        with regular(path):
            return True
    except OSError:
        return False


def runs_from(folder, data):
    """Why a program of these bytes cannot be started from `folder`, or None. It is killed as soon as it starts."""
    handle, path = tempfile.mkstemp(dir=folder, suffix=".probe")
    try:
        with os.fdopen(handle, "wb") as out:
            out.write(data)
        os.chmod(path, 0o500)
        child = subprocess.Popen([path], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                 start_new_session=True)
        child.kill()
        child.wait()
    except OSError as error:
        return f"a program cannot be started from the results folder: {error}"
    finally:
        os.remove(path)
    return None


def takes_files(folder):
    """Why a file cannot be made and linked in `folder`, as every file the runner leaves is, or None."""
    path = os.path.join(folder, uuid.uuid4().hex + ".part")
    try:
        write_new(path, b"")
        os.remove(path)
    except OSError as error:
        return f"a file cannot be written in {folder}: {error}"
    return None


def takes_work(folder):
    """Why the work folder cannot be made in `folder` and written, as the restore does, or None."""
    path = os.path.join(folder, uuid.uuid4().hex + ".probe")
    try:
        os.mkdir(path)
        try:
            with open(os.path.join(path, "file"), "xb") as out:
                out.write(b"x")
        finally:
            shutil.rmtree(path)
    except OSError as error:
        return f"the work folder cannot be made and written in {folder}: {error}"
    return None


def session_name(found):
    """Whether the driver states the session as it is given: it trims a name and refuses some."""
    return (isinstance(found, str) and found == found.strip() and not set(found) <= set("0-")
            and found != "uninitialized")


def overlap(one, other):
    """Whether two resolved paths are one, or one holds the other."""
    return os.path.commonpath([one, other]) in (one, other)


def tangled(job):
    """What the runner writes must lie apart from itself and from everything it reads."""
    roots = [job[key] for key in ("work", "results", "records", "stamps", "observations", "compactions", "lists")]
    inputs = [job[key] for key in ("driver", "launcher", "run", "go_ahead", "proofs", "identity", "base",
                                   "base_proof", "environment", "lock") if job[key] is not None]
    attempts = list(job["attempts"].values())
    pairs = [(one, other) for index, one in enumerate(roots) for other in roots[index + 1:]]
    if job["base_proof"] is None:
        inputs.append(job["base"] + ".loaded")  # only a stream's base has one
    pairs += [(root, found) for root in roots for found in [*inputs, *attempts]]
    pairs += [(job["base"], path) for path in attempts]
    return [f"two paths of the job are one, or one holds the other: {one} and {other}"
            for one, other in pairs if overlap(one, other)][:1]


def preflight(job, host):
    """Every check that refuses a run before it uses up its go-ahead. Returns what the attempt needs."""
    engine = job["engine"]
    go_bytes = contents(job["go_ahead"])
    go = shapes.parse(go_bytes, shapes.GO_AHEAD, "the go-ahead")
    go_sha256 = shapes.digest(go_bytes)
    if tangled(job):
        raise Refused(tangled(job)[0])
    identity = shapes.parse(contents(job["identity"]), shapes.IDENTITY_RECORD, "the identity record")
    identities = shapes.identities([identity], [go_sha256], job["attempts"])
    environment = shapes.parse(contents(job["environment"]), shapes.ENVIRONMENT, "the environment manifest")
    lock = None if job["lock"] is None else shapes.parse(contents(job["lock"]), shapes.LOCK, "the lock")
    try:
        run = shapes.load(contents(job["run"]))
        cell, repetition = run["cell"], run["repetition"]
        limit = cell["settings"]["total_ceiling_bytes"]
        stated = dict(run.get("supplied") or {})
        supplied = {key: value for key, value in stated.items() if key not in OWNED}
        covered = (run["scope"] == go["scope"] and type(repetition) is int and 0 <= repetition < go["repetitions"]
                   and shapes.canonical(cell) in [shapes.canonical(found) for found in go["cells"]])
        fixture = "fixture" in run_conditions.input_of(cell)
        filtered = not cell["disk_waits"]
        name, session = cell["name"], run["session"]
        if not run_plan.name(name):
            raise ValueError(f"not a cell name: {name!r}")
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError) as error:
        raise Refused(f"the run file cannot be read: {error!r}") from None
    try:
        system = host.system()
    except OSError as error:
        raise Refused(f"the machine cannot be identified: {error}") from None
    missing = [key for key in ("launcher", "proofs", "base_proof")
               if job[key] is not None and not os.path.isfile(job[key])]
    # Read once: what is checked here is what the attempt is given.
    checked = {"go-ahead.json": go_bytes, "driver": contents(job["driver"])}
    for key, kept in (("launcher", "launcher"), ("proofs", "proofs.json"), ("base_proof", "base-proof.json")):
        if job[key] is not None and key not in missing:
            checked[kept] = contents(job[key])
    binary = shapes.digest(checked["driver"])
    launcher_sha256 = shapes.digest(checked["launcher"]) if filtered and "launcher" in checked else None
    proven = not filtered
    if filtered and launcher_sha256 and "proofs.json" in checked:
        wanted = {"arm": engine, "binary_sha256": binary, "launcher_sha256": launcher_sha256,
                  "machine": system["machine"]}
        proven = wanted in shapes.parse(checked["proofs.json"], shapes.PROOFS, "the filter proofs")
    base_unfit = unfit(job["base"])
    listing = os.path.join(job["lists"], f"{name}.{engine}.json")
    folders = [job[key] for key in ("results", "records", "stamps", "observations", "compactions", "lists")]
    file_name = f"{name}.{engine}.{repetition}.{go_sha256[:12]}"
    refusals = [reason for holds, reason in (
        (covered, "the go-ahead does not cover the run"),
        (job["machine"] in job["attempts"] and environment["name"] == job["machine"],
         "the environment or the attempts files are not this machine's"),
        (all(system[key] == environment[key] for key in ("machine", "os", "arch", "kernel")),
         "this is not the machine of the environment manifest"),
        (go["binary_sha256"].get(engine) == binary == run.get("binary_sha256"),
         "the driver is not the binary the go-ahead and the run name"),
        (binary in environment["binaries"], "the environment does not list the driver"),
        (shapes.fits(supplied.get("commits"), shapes.COMMITS)
         and shapes.sha256(supplied.get("driver_source_sha256"))
         and isinstance(supplied.get("build_flags"), str),
         "the run file lacks the commits, the driver source hash or the build flags"),
        (session_name(session), "the session name is not one the driver keeps as it is"),
        (type(run.get("runs", 1)) is int and run.get("runs", 1) > 0, "the run file states no number of runs"),
        (not stated.get("cap_lifted"), "the run file says the cap is lifted, which the runner does not do yet"),
        (not filtered or job["launcher"] and job["proofs"], "a cell without disk waits needs a launcher and proofs"),
        (not missing, "a file the job names is missing"),
        (proven, "no filter proof is of this driver, launcher and machine"),
        (bool(job["base_proof"]) == fixture, "a base proof goes with a fixture cell, and only with one"),
        (not base_unfit, base_unfit),
        (fixture or plain_file(job["base"] + ".loaded"), "the base store has no load record that is a readable file"),
        (all(map(os.path.isfile, job["attempts"].values())) and (not os.path.lexists(listing)
                                                               or os.path.isfile(listing)),
         "an attempts file or the case's list is not a file"),
        (os.path.isdir(os.path.dirname(job["work"])), "the folder that would hold the work folder is missing"),
        (not os.path.lexists(job["work"]), "the work folder exists: a used store is never run again"),
        (all(map(os.path.isdir, folders)), "a folder of the results is missing"),
        (not any(os.path.lexists(os.path.join(job[key], file_name + ".json")) for key in ("stamps", "observations")),
         "a stamp or an observation of this run is there already"),
    ) if not holds]
    if not refusals and host.free_disk(os.path.dirname(job["work"])) < max(go["disk_bytes"], FREE_DISK_STOP):
        refusals = ["less free disk than the go-ahead states or than a run is stopped at"]
    if not refusals and run_conditions.has_step(cell) and any(
            host.same_device(job[key], os.path.dirname(job["work"])) for key in ("results", "compactions")):
        refusals = ["the step's record, marker and log would lie on the store's device"]
    if not refusals:
        programs = [checked[name] for name in ("driver", "launcher") if name == "driver" or filtered]
        # Every folder written once the go-ahead is used. Evidence is published by a link, the attempt's own folder is
        # made in the results folder, and the work folder, where nothing is linked, is made in its parent.
        written = ["results", "records", "stamps", "observations"] + ["compactions"] * run_conditions.has_step(cell)
        tried = [runs_from(job["results"], data) for data in programs]
        tried += [takes_files(job[key]) for key in written] + [takes_work(os.path.dirname(job["work"]))]
        refusals = [why for why in tried if why][:1]
    if refusals:
        raise Refused("; ".join(refusals))
    return {"go": go, "go_sha256": go_sha256, "identities": identities, "environment": environment, "lock": lock,
            "run": run, "supplied": supplied, "cell": cell, "name": name, "repetition": repetition,
            "session": session, "limit": limit, "fixture": fixture, "filtered": filtered, "file_name": file_name,
            "system": system, "checked": checked, "launcher_sha256": launcher_sha256}


def differences(record, plan, engine, restore, base_check):
    """What a record states that is not what the attempt was given. Nothing of it may be absent."""
    run, system, supplied, build = plan["run"], plan["system"], plan["supplied"], record["build"]
    stated = {
        "version": (record["version"], shapes.RECORD_VERSION),
        "mode": (record["mode"], "measure"),
        "runs": (record.get("runs"), run.get("runs", 1)),
        "store mark": (shapes.sha256(record.get("store_mark")), True),
        "scope": (record["scope"], run["scope"]),
        "repetition": (record["repetition"], run["repetition"]),
        "binary": (record["binary_sha256"], run["binary_sha256"]),
        "engine": (build["engine"], engine),
        "debug build": (build["debug"], False),
        "build commit": (build["commit"], supplied["commits"][engine]),
        "commits": (record["commits"], supplied["commits"]),
        "driver source": (record["driver_source_sha256"], supplied["driver_source_sha256"]),
        "build flags": (record["build_flags"], supplied["build_flags"]),
        "cell": (record["cell"], plan["cell"]),
        "host": (record["host"], {"machine": system["machine"], "boot": system["boot"], "session": plan["session"]}),
        "system": (record["environment"], {key: system[key] for key in ("os", "arch", "kernel")}),
        "agreed terms": (record["agreed"], {key: plan["go"][key] for key in shapes.AGREED}),
        "base check": (record["base_check"], base_check),
        "restore": (record.get("restore"), restore),
        "lifted cap": (record.get("cap_lifted", False), False),
        "filter state": (record["filter"],
                         {"installed": plan["filtered"], "launcher_sha256": plan["launcher_sha256"]}),
    }
    return [name for name, (found, wanted) in stated.items() if shapes.canonical(found) != shapes.canonical(wanted)]


class Attempt:
    """One attempt from the line that uses up its go-ahead to the line that states how it ended."""

    def __init__(self, job, plan, host, dumps):
        self.job, self.plan, self.host, self.dumps = job, plan, host, dumps
        self.folder = os.path.join(job["results"], plan["file_name"])
        self.file_name = plan["file_name"] + ".json"
        self.store = os.path.join(job["work"], "store")
        self.data = os.path.dirname(job["work"])
        self.failure = self.stop = self.group = self.exit_code = self.deadline = None
        self.operator_stop = self.oom = self.launched = self.ended = self.published = self.store_grew = False
        self.damaged = self.sampling = False
        self.resident = self.device = self.base_dump = self.end_dump = self.sha256 = None
        self.free_at_start = self.size_at_start = self.sampled = 0
        self.record = self.cost = self.step_sha256 = self.end_dump_step = self.step_exit = None
        self.step_started = False
        self.driver_pid = None
        self.wrong, self.supplied, self.disturbances = [], None, run_machine.Disturbances()
        # What each file of the attempt that the driver reads has to hold.
        self.kept = dict(plan["checked"])

    def at(self, name):
        return os.path.join(self.folder, name)

    def check_stop(self):
        if self.host.stop_asked == "operator":
            self.operator_stop = True
            raise Stop("the operator stopped the run")
        if self.host.stop_asked:
            raise Stop("the runner was terminated")

    def hold(self):
        """Holds the attempt to the operator's word, a termination and the one time limit."""
        self.check_stop()
        if not self.stop and self.host.now() > self.deadline:
            self.stop = "run_time"
        if self.stop:
            raise Stop(f"stopped: {self.stop}")

    def guard(self):
        """`hold`, and the disk. Asked before each step and all through each one that takes time. Also reads the other
        processes while the driver runs. What came while the disk was read is held to last, so that a program started
        right after this starts on no stop."""
        self.hold()
        if self.sampling and self.host.now() - self.sampled >= run_machine.TICK:
            self.sample()
        if not self.stop:
            free = self.host.free_disk(self.data)
            grown = size_of(self.store) if os.path.exists(self.store) else 0
            if free < FREE_DISK_STOP:
                self.stop = "free_disk"
                self.store_grew = self.launched and run_attempts.own_growth(
                    grown - self.size_at_start, self.free_at_start, free)
            elif grown > self.plan["go"]["disk_bytes"]:
                self.stop = "store_size"
        self.hold()

    def sample(self):
        self.sampled = self.host.now()
        try:
            # The driver stays the runner's own when it has ended and is not yet reaped.
            own = {*self.host.members(self.group), self.driver_pid}
        except (OSError, ValueError):
            self.disturbances.add(self.sampled, None)
            return
        self.disturbances.add(self.sampled, self.host.processes(own))

    def launch(self, args, **how):
        """Starts a program, with nothing between the last look at the guard and its start."""
        self.guard()
        return subprocess.Popen(args, **how)

    def child(self, args):
        """Runs a program to its end under the guard and returns its exit code, output and errors. Nothing it starts
        outlives it."""
        with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as errors:
            child = self.launch(args, stdin=subprocess.DEVNULL, stdout=out, stderr=errors, start_new_session=True)
            try:
                while child.poll() is None:
                    self.guard()
                    time.sleep(0.05)
            finally:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass  # nothing of it is left
                child.wait()
            self.guard()
            out.seek(0)
            errors.seek(0)
            return child.returncode, out.read(), errors.read()

    def keep_checked(self):
        """Keeps in the attempt's folder the bytes that were checked, for the attempt to run from."""
        for name, data in self.kept.items():
            write_new(self.at(name), data)
            if name in ("driver", "launcher"):
                os.chmod(self.at(name), 0o500)

    def checked(self, name):
        """A file of the attempt's folder, seen at the moment of its use to hold what was put there. It is left out of
        the page cache."""
        path = self.at(name)
        with regular(path) as found:
            if found.read() != self.kept[name]:
                raise Stop(f"{name} is no longer what was checked")
            if hasattr(os, "posix_fadvise"):
                os.posix_fadvise(found.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        return path

    def driver(self, what, *args, out=None):
        """One untimed command of the driver. Returns what it printed."""
        program = self.checked("driver")
        for name in ("run.json", "expected.json", "base-proof.json"):
            if name in self.kept and (what != "restore"):
                self.checked(name)
        code, printed, errors = self.child([program, what, *args])
        if code != 0:
            raise Stop(f"{what} failed with exit {code}: {errors.decode(errors='replace').strip()[-500:]}")
        if out:
            write_new(out, printed)
            self.kept[os.path.basename(out)] = printed
        return printed

    def copy_file(self, source, target):
        with regular(source) as found, open(target, "xb") as out:
            while True:
                self.guard()
                chunk = found.read(CHUNK)
                if not chunk:
                    break
                out.write(chunk)
        shutil.copystat(source, target)
        return target

    def run_file(self):
        return line_of(dict(self.plan["run"], supplied=self.supplied))

    def prepare(self):
        """Restores the store and makes its base check, after which nothing copies or writes it."""
        plan, job = self.plan, self.job
        self.guard()
        self.keep_checked()
        os.mkdir(job["work"])
        self.supplied = dict(plan["supplied"], base_check=self.at("base-check"), record=self.at("record.json"),
                             series=self.at("series"), engine_log=self.at("engine-log"),
                             compaction_record=self.at("compaction-record"),
                             compaction_engine_log=self.at("compaction-engine-log"))
        if plan["fixture"]:
            printed = self.driver("restore", job["base"], self.store)
            try:
                taken = json.loads(printed)
                restore = {"bytes": taken["bytes"], "nanos": taken["nanos"]}
            except (ValueError, KeyError, TypeError):
                raise Stop("restore printed no bytes and time") from None
            self.supplied.update(restore=restore, base_proof=self.at("base-proof.json"))
        else:
            if os.path.isdir(job["base"]):
                shutil.copytree(job["base"], self.store, copy_function=self.copy_file)
            else:
                self.copy_file(job["base"], self.store)
            self.copy_file(job["base"] + ".loaded", self.store + ".loaded")
        if plan["filtered"]:
            self.supplied["launcher"] = {"report": self.at("launcher-report"), "sha256": plan["launcher_sha256"]}
        self.kept["run.json"] = self.run_file()
        write_new(self.at("run.json"), self.kept["run.json"])
        self.driver("expect", self.at("run.json"), out=self.at("expected.json"))
        self.dumps.copy(self.store, self.child)
        self.driver("verify", self.store, self.at("run.json"), self.at("expected.json"), out=self.at("base-check"))
        self.base_dump = self.dumps.base(self.child)

    def chill(self):
        """Empties the page cache and checks that nothing of the store is in it."""
        for step in (self.host.sync, self.host.drop_caches):
            self.guard()
            step()
        self.guard()
        paths = [self.store] + ([self.store + ".loaded"] if not self.plan["fixture"] else [])
        self.resident = self.host.resident(paths)
        if self.resident != 0:
            raise Stop(f"{self.resident} bytes of the store stayed cached")
        if self.plan["fixture"]:
            # The driver is told so, or it refuses a run that is not warmed. The store is not touched.
            self.supplied["restore"]["cache_dropped"] = True
            self.kept["run.json"] = self.run_file()
            with tempfile.NamedTemporaryFile(dir=self.folder, delete=False) as out:
                out.write(self.kept["run.json"])
            os.replace(out.name, self.at("run.json"))

    def fence(self, what="attempt."):
        """Makes a cgroup of the run's limit and no swap, and checks that it is fresh."""
        limit = self.plan["limit"]
        self.guard()
        # Held from here on, so that it is removed whatever fails next.
        self.group = self.host.make_group(what + self.plan["file_name"])
        self.host.limit_group(self.group, limit)
        found = self.host.group_figures(self.group)
        if (found["memory_max"], found["swap_max"]) != (limit, 0):
            raise Stop("the cgroup's limits are not those written to it")
        if found["processes"] or found["events"].get("oom_kill") or found["peak"] > limit // 16:
            raise Stop("the cgroup is a used one")

    def command(self):
        for name in ("run.json", "expected.json", "base-check", "base-proof.json"):
            if name in self.kept:
                self.checked(name)
        args = [self.checked("driver"), "measure", self.store, self.at("run.json"), self.at("expected.json"),
                self.checked("go-ahead.json")]
        if self.plan["filtered"]:
            args.append(self.checked("proofs.json"))
            args = [self.checked("launcher"), "--report", self.at("launcher-report"), "--", *args]
        return args

    def measure(self):
        """Starts the driver in the cgroup and sees it to its exit."""
        self.guard()
        # Its files are read and held to what was checked before the counters are, so that reading them is not counted.
        command = self.command()
        before = self.host.device(self.data)
        self.free_at_start, self.size_at_start = self.host.free_disk(self.data), size_of(self.store)
        self.sample()
        self.sampling = True
        began = time.process_time(), self.host.now()
        with open(self.at("stderr"), "xb") as errors:
            child = self.launch(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors,
                                preexec_fn=lambda: self.host.enter(self.group))
        self.launched, self.driver_pid = True, child.pid
        try:
            self.watch(child, before)
            # A signal to the whole service ends the driver too, maybe before the next tick.
            if child.wait() != 0:
                self.check_stop()
            if self.host.now() > self.deadline:
                self.stop = "run_time"
        finally:
            self.sampling = False
            self.sample()  # the last interval, however short
            if child.poll() is None:
                child.kill()  # what it started goes with the cgroup
            child.wait()
            self.exit_code = child.returncode
            # What the runner itself used while the driver ran.
            self.cost = {"cpu_seconds": time.process_time() - began[0], "wall_seconds": self.host.now() - began[1]}
            for pipe in (child.stdin, child.stdout):
                try:
                    pipe.close()
                except BrokenPipeError:
                    pass

    def watch(self, child, before):
        selector = selectors.DefaultSelector()
        selector.register(child.stdout, selectors.EVENT_READ)
        printed, open_ = b"", True
        with selector:
            while open_ or child.poll() is None:
                if open_ and selector.select(run_machine.TICK):
                    chunk = os.read(child.stdout.fileno(), 65536)
                    open_ = bool(chunk)
                    printed += chunk
                elif not open_:
                    time.sleep(0.01)
                if child.poll() is not None:
                    self.host.kill_group(self.group)  # whatever it left behind
                self.guard()
                if not self.ended and ENDED.encode() in printed.split(b"\n")[:-1]:
                    self.answer(child, before)

    def answer(self, child, before):
        """The driver has ended and closed the store: reads the device after a drain, then lets it publish."""
        self.ended = True
        self.host.drain(self.data, self.guard)
        after = self.host.device(self.data)
        self.device = {key: after[key] - before[key] for key in before}
        self.guard()
        try:
            child.stdin.write(CONTINUE.encode())
            child.stdin.close()
        except BrokenPipeError:
            pass  # the exit code says what became of it

    def release(self, kept="cgroup.json"):
        """Empties the cgroup, reads what it saw once, after its last process is gone, and removes it. Returns its
        count of memory events, none if it could not be emptied. One failing does not stop the others."""
        events, empty = {}, False
        if not self.group:
            return events
        try:
            self.host.empty_group(self.group)
            empty = True
        except (OSError, ValueError, Stop) as error:
            self.failure = self.failure or f"the cgroup was not removed: {error}"
        try:
            figures = self.host.group_figures(self.group)
            events = figures["events"] if empty else {}
            write_new(self.at(kept), line_of(figures))
        except (OSError, ValueError, KeyError, IndexError) as error:
            self.failure = self.failure or f"the cgroup's figures were not kept: {error}"
        if empty:
            try:
                self.host.delete_group(self.group)
            except OSError as error:
                self.failure = self.failure or f"the cgroup was not removed: {error}"
        self.group = None
        return events

    def keep_record(self):
        """Keeps what the driver published, readable or not, and says what it is."""
        record = self.at("record.json")
        if not (self.ended and os.path.isfile(record) and not os.path.lexists(record + ".part")):
            return
        data = contents(record)
        sha256 = shapes.digest(data)
        kept = os.path.join(self.job["records"], sha256)
        if not os.path.lexists(kept):
            write_new(kept, data)
        elif file_sha256(kept) != sha256:
            self.damaged = True
            raise Stop("the records folder holds another file under this record's hash")
        self.sha256 = sha256
        found = shapes.record(data)
        if found is None:
            self.damaged = True
            return
        self.published = True
        self.record = found
        self.wrong = differences(found, self.plan, self.job["engine"], self.supplied.get("restore"),
                                 shapes.load(self.kept["base-check"]))

    def step_command(self):
        return [self.checked("driver"), "compact", self.store, self.checked("run.json"), self.at("record.json"),
                self.checked("go-ahead.json")]

    def compaction(self):
        """The compaction step, after a run of a cell that has one and that nothing has stopped. How the driver's step
        ends does not change how the run ended. Returns whether the end dump is due: the cell has no step, or its step
        has been run."""
        if not run_conditions.has_step(self.plan["cell"]):
            return True
        if self.state()[0] not in run_attempts.WITH_FIGURES:
            return False
        self.guard()
        self.host.sync()
        self.host.drain(self.data, self.guard)
        if file_sha256(self.at("record.json")) != self.sha256:
            raise Stop("the run's record is no longer what was published")
        command = self.step_command()
        try:
            self.fence("step.")
            with open(self.at("step-stderr"), "xb") as errors:
                child = self.launch(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=errors,
                                    preexec_fn=lambda: self.host.enter(self.group))
            self.step_started = True
            try:
                while child.poll() is None:
                    self.guard()
                    time.sleep(run_machine.TICK)
            finally:
                if child.poll() is None:
                    child.kill()
                self.host.kill_group(self.group)  # whatever it left behind
                self.step_exit = child.wait()
        finally:
            events = self.release("step-cgroup.json")
            # A kill by the step's own limit stands whatever ended the polling, a stop seen at the same time too: the
            # counts show it, and the runner's own kill adds nothing to them.
            self.keep_step(self.step_exit == -signal.SIGKILL and by_its_limit(events))
        self.guard()
        return True

    def killed_step(self):
        """The record of a step the memory limit killed, which the driver could not write: a failed step of the
        engine, told of the run as its record tells it."""
        run = self.record
        copied = ("mode", "store_mark", "scope", "repetition", "cell", "build", "binary_sha256",
                  "driver_source_sha256", "host", "settings")
        return {**{key: run[key] for key in copied}, "version": 1, "run_record_sha256": self.sha256,
                "session": self.plan["session"], "quiescence": KILLED, "byte_window": KILLED,
                "engine_log_sha256": None, "figures": {},
                "end": {"state": "failed", "stage": "written by the runner", "cause": "out_of_memory",
                        "error": "the step's cgroup killed it for memory before it wrote a record"}}

    def keep_step(self, killed):
        """Puts the step's record and the marker of its start in the compactions folder, named by the hash of the
        run's record. A marker alone stays one."""
        if not self.step_started:
            return
        write_new(self.at("step.json"), line_of({"exit_code": self.step_exit, "page_cache": "warm, not dropped"}))
        made = self.at("compaction-record")
        if killed and not os.path.lexists(made):
            write_new(made, line_of(self.killed_step()))
        for found, suffix in ((made + ".started", ".json.started"), (made, ".json")):
            if os.path.isfile(found):
                data = contents(found)
                write_new(os.path.join(self.job["compactions"], self.sha256 + suffix), data)
                if found == made:
                    self.step_sha256 = shapes.digest(data)

    def conclude(self):
        events = self.release()
        self.oom = by_its_limit(events)
        if events.get("oom_kill") and not self.oom and not self.stop:
            self.failure = self.failure or "the kernel killed for memory, and not for the run's own limit"
        try:
            write_new(self.at("disturbances.json"), line_of(self.disturbances.found))
        except OSError as error:
            self.failure = self.failure or f"the other processes' use was not kept: {error}"
        self.keep_record()
        if self.published and self.compaction():
            self.end_dump = self.dumps.end(self.store, self.child)
            self.end_dump_step = self.step_sha256
            self.guard()

    def interference(self):
        return [(int(found["at_s"] * 1000), found["name"] or run_attempts.UNREAD)
                for found in self.disturbances.found]

    def state(self):
        # The driver exited well, so a record was due, whether or not it says it ended.
        damaged = self.damaged or self.exit_code == 0 and not self.published
        return run_attempts.end_state(
            began=self.launched, status="completed" if self.published else None, exit_code=self.exit_code,
            wrong=self.wrong, damaged=damaged, interference=self.interference(), operator_stop=self.operator_stop,
            failure=self.failure, stop=self.stop, oom=self.oom, operating=self.launched and not self.ended,
            store_grew=self.store_grew)

    def observation(self, identifier):
        others = sorted({who for _, who in self.interference()})
        return {"attempt": identifier, "exit_code": self.exit_code, "record_published": self.published,
                "resident_bytes": self.resident, "disturbances": others, "device": self.device,
                "base_dump_sha256": self.base_dump, "end_dump_sha256": self.end_dump,
                "end_dump_step_sha256": self.end_dump_step, "step_started": self.step_started}


def stamp(plan, identifier):
    lock = plan["lock"]
    return {"attempt": identifier, "environment": shapes.environment_id(plan["environment"]),
            "lock": None if lock is None else shapes.lock_id(lock),
            "started_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "memory_max_bytes": plan["limit"], "swap_max_bytes": 0}


def run(job, host, dumps):
    """One attempt. Returns what became of it, or refuses before it has begun."""
    plan = preflight(job, host)
    attempt = Attempt(job, plan, host, dumps)
    try:
        os.mkdir(attempt.folder)
    except FileExistsError:
        raise Refused(f"this run has a folder of results already: {attempt.folder}") from None
    uncertain = None
    try:
        if host.stop_asked:
            raise Refused("a stop is pending")
        identifier = run_attempts.begin(
            job["attempts"], job["lists"], plan["identities"], cell=plan["name"], engine=job["engine"],
            repetition=plan["repetition"], go_ahead_sha256=plan["go_sha256"], machine=job["machine"],
            session=plan["session"])
    except Refused:
        os.rmdir(attempt.folder)  # nothing was written
        raise
    except run_attempts.Uncertain as error:
        if not error.written:
            raise Stranded(f"{error}; see the attempts file. Its folder is {attempt.folder}") from None
        identifier, uncertain = error.identifier, str(error)
    except Exception as error:
        raise Stranded(f"the attempt may have begun: {error}. Its folder is {attempt.folder}") from None
    try:
        return see_through(attempt, identifier, uncertain)
    except Stranded:
        raise
    except Exception as error:
        raise Stranded(f"attempt {identifier} has begun and its end is not recorded: {error!r}") from None


def see_through(attempt, identifier, uncertain):
    """Everything from the start line to the end line."""
    job, plan = attempt.job, attempt.plan
    attempt.deadline = attempt.host.now() + 60 * plan["go"]["expected_minutes"]
    try:
        write_new(os.path.join(job["stamps"], attempt.file_name), line_of(stamp(plan, identifier)))
        if uncertain:
            raise Stop(uncertain)  # nothing is run on a disk that fails its writes
        attempt.prepare()
        attempt.chill()
        attempt.fence()
        attempt.measure()
    except Exception as error:  # whatever stops an attempt, it has to end in a state
        if not attempt.stop:  # an emergency limit is stated as itself, not as a failure of the runner
            attempt.failure = str(error) or type(error).__name__
    try:
        attempt.conclude()
    except Exception as error:
        if not attempt.stop:
            attempt.failure = attempt.failure or f"after the run: {error}"
    # Each piece of evidence is written for itself, and the end line whatever became of them.
    unwritten = []

    def keep(path, value):
        try:
            write_new(path, line_of(value))
        except OSError as error:
            unwritten.append(f"{path}: {error}")

    keep(os.path.join(job["observations"], attempt.file_name), attempt.observation(identifier))
    if attempt.cost:
        keep(attempt.at("runner.json"), attempt.cost)

    def judged():
        state, cause = attempt.state()
        if state in run_attempts.WITH_FIGURES:
            if attempt.sha256 is None:
                return "record damaged", "no record to hold the figures"
            if unwritten:
                return "evidence incomplete", "the observation was not written"
        return state, cause

    state, cause = judged()
    if state in run_attempts.WITH_FIGURES:
        # The last look before the end line: no success is recorded after a stop or past the limit.
        try:
            attempt.hold()
        except Stop as error:
            if not attempt.stop:
                attempt.failure = str(error)
            state, cause = judged()
    try:
        run_attempts.end(job["attempts"][job["machine"]], identifier, state, attempt.sha256)
    except (OSError, ValueError, Refused) as error:
        raise Stranded(f"attempt {identifier} has begun and its end, {state}, is not recorded or not made sure of: "
                       f"{error}") from None
    outcome = {"attempt": identifier, "end_state": state, "cause": cause or attempt.failure,
               "record_sha256": attempt.sha256, "store": attempt.store}
    keep(attempt.at("outcome.json"), outcome)
    return dict(outcome, unwritten=unwritten)


def main(args):
    if len(args) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    if DUMPS is None:
        print("refused: there is no dump step yet, and an attempt without dumps counts and is never admitted",
              file=sys.stderr)
        return 1
    host = run_machine.Host()
    host.listen()
    try:
        outcome = run(load(args[0]), host, DUMPS())
    except (Refused, OSError) as error:
        print(f"refused: {error}", file=sys.stderr)
        return 1
    except Stranded as error:
        print(error, file=sys.stderr)
        return 4
    print(json.dumps(outcome))
    return 0 if outcome["end_state"] in run_attempts.WITH_FIGURES and not outcome["unwritten"] else 3


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
