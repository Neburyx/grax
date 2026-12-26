"""What the runner of one attempt asks of the machine: its identity, the page cache, the block device, the cgroup of
the driver, the other processes and the signals that stop it. Linux, cgroup v2."""

import hashlib
import math
import os
import platform
import shutil
import signal
import subprocess
import time

TICK = 1.0
# Another process that used more than this share of a core over this long disturbs the run.
BUSY = 0.5
LOOK = 5.0
# How far back readings are kept to show that a process did disturb.
HORIZON = 30.0
# How long a command of the machine, the draining of the device or the emptying of a cgroup may take.
COMMAND_LIMIT = 600
DRAIN_LIMIT = 120
EMPTY_LIMIT = 30
SIGNALS = ((signal.SIGINT, "operator"), (signal.SIGUSR1, "operator"), (signal.SIGTERM, "terminated"))


class Stop(Exception):
    """A control failed, or the run was stopped."""


def put(path, value):
    with open(path, "w", encoding="ascii") as out:
        out.write(value)


def words(path):
    with open(path, encoding="ascii") as found:
        return found.read().split()


class Host:
    """The machine."""

    # What a signal asked for: None, "operator" (the operator stops the run) or "terminated" (the machine or the
    # service ends the runner, which is an interruption).
    stop_asked = None
    proc = "/proc"
    machine_id = "/etc/machine-id"
    cgroup_root = "/sys/fs/cgroup"
    own_cgroup = "/proc/self/cgroup"

    def ask(self, what):
        # The operator's word stands, whatever signal follows it.
        if self.stop_asked != "operator":
            self.stop_asked = what

    def listen(self):
        for number, asked in SIGNALS:
            signal.signal(number, lambda *_, asked=asked: self.ask(asked))

    def now(self):
        return time.monotonic()

    def system(self):
        """This machine as a record states it, to be held to its environment manifest."""
        with open(self.machine_id, encoding="utf-8") as found:
            identity = found.read().strip()
        with open(os.path.join(self.proc, "sys/kernel/osrelease"), encoding="utf-8") as found:
            kernel = found.read().strip()
        with open(os.path.join(self.proc, "sys/kernel/random/boot_id"), encoding="utf-8") as found:
            boot = found.read().strip()
        # As the driver hashes it.
        machine = hashlib.sha256(f"grax paired machine\n{identity}".encode()).hexdigest()
        return {"machine": machine, "boot": boot, "os": platform.system().lower(), "arch": platform.machine(),
                "kernel": kernel}

    def sync(self):
        os.sync()

    def drop_caches(self):
        subprocess.run(["sudo", "-n", "tee", "/proc/sys/vm/drop_caches"], input=b"3\n", stdout=subprocess.DEVNULL,
                       check=True, timeout=COMMAND_LIMIT)

    def resident(self, paths):
        """The bytes of the files under `paths` that are in the page cache."""
        files = [os.path.join(top, name) for path in paths for top, _, names in os.walk(path) for name in names]
        files += [path for path in paths if os.path.isfile(path)]
        found = subprocess.run(["fincore", "--bytes", "--noheadings", "--output", "RES", "--", *files],
                               capture_output=True, text=True, check=True, timeout=COMMAND_LIMIT)
        return sum(int(line) for line in found.stdout.split())

    def device(self, path):
        """Bytes read from and written to the block device that holds `path`, since its boot."""
        held = os.stat(path).st_dev
        fields = words(f"/sys/dev/block/{os.major(held)}:{os.minor(held)}/stat")
        return {"read_bytes": int(fields[2]) * 512, "written_bytes": int(fields[6]) * 512}

    def drain(self, path, guard):
        """Waits until what is written has reached the device and its counters stand still."""
        self.sync()
        deadline, seen = self.now() + DRAIN_LIMIT, None
        while self.now() < deadline:
            guard()
            found = self.device(path)
            if found == seen:
                return
            seen = found
            time.sleep(TICK)
        raise Stop("the device did not fall still")

    def same_device(self, one, other):
        return os.stat(one).st_dev == os.stat(other).st_dev

    def free_disk(self, path):
        return shutil.disk_usage(path).free

    def processes(self, own):
        """`{(pid, start): (name, parent, CPU seconds)}` of every process but the runner and those of `own`, or None.
        The seconds are its own and those of the children it has reaped, so that a short life is not lost."""
        tick, found = os.sysconf("SC_CLK_TCK"), {}
        try:
            for entry in os.listdir(self.proc):
                if not entry.isdigit() or int(entry) in own or int(entry) == os.getpid():
                    continue
                try:
                    with open(os.path.join(self.proc, entry, "stat"), "rb") as stat:
                        name, _, rest = stat.read().decode(errors="replace").partition("(")[2].rpartition(")")
                except (FileNotFoundError, ProcessLookupError):
                    continue
                fields = rest.split()
                seconds = sum(int(value) for value in fields[11:15]) / tick
                found[int(entry), int(fields[19])] = (name, int(fields[1]), seconds)
        except (OSError, ValueError, IndexError):
            return None
        return found

    def make_group(self, name):
        """A new cgroup below the delegated one of the runner. Every process there, the runner among them, moves to a
        leaf first, since a cgroup that hands a controller down holds no process. It has no limit yet."""
        inside = next(line[len("0::/"):] for line in words(self.own_cgroup) if line.startswith("0::/"))
        top = os.path.join(self.cgroup_root, inside)
        if os.path.basename(top) == "runner":
            top = os.path.dirname(top)
        os.makedirs(os.path.join(top, "runner"), exist_ok=True)
        for pid in dict.fromkeys([str(os.getpid()), *words(os.path.join(top, "cgroup.procs"))]):
            try:
                put(os.path.join(top, "runner", "cgroup.procs"), pid)
            except ProcessLookupError:
                pass  # it ended since it was listed
        put(os.path.join(top, "cgroup.subtree_control"), "+memory")
        group = os.path.join(top, name)
        try:
            os.mkdir(group)
        except FileExistsError:
            raise Stop(f"the cgroup is a used one: {name}") from None
        return group

    def limit_group(self, group, limit):
        for file, value in (("memory.max", limit), ("memory.swap.max", 0), ("memory.oom.group", 1)):
            put(os.path.join(group, file), str(value))

    def members(self, group):
        return [int(pid) for pid in words(os.path.join(group, "cgroup.procs"))]

    def group_figures(self, group):
        def read(name):
            return words(os.path.join(group, name))

        events = read("memory.events")
        return {"memory_max": int(read("memory.max")[0]), "swap_max": int(read("memory.swap.max")[0]),
                "peak": int(read("memory.peak")[0]), "processes": self.members(group),
                "events": {key: int(value) for key, value in zip(events[::2], events[1::2])}}

    def enter(self, group):
        """Run in the child, between fork and the program."""
        put(os.path.join(group, "cgroup.procs"), "0")

    def kill_group(self, group):
        put(os.path.join(group, "cgroup.kill"), "1")

    def empty_group(self, group):
        """Kills whatever is in the group and returns once nothing is."""
        self.kill_group(group)
        deadline = self.now() + EMPTY_LIMIT
        while self.members(group):
            if self.now() > deadline:
                raise Stop("processes of the cgroup did not end")
            time.sleep(0.05)

    def delete_group(self, group):
        os.rmdir(group)


class Disturbances:
    """Who used the CPU beside the run. Fed a reading at every tick, and one more at the end.

    A process is named only where the readings show that it took more than `BUSY` of a core over some `LOOK`: a span
    between two readings can be covered by so many stretches of `LOOK`, and it took more than so many stretches allow.
    Where the readings do not rule that out and do not show it, the evidence is incomplete: an entry with no name,
    with the process as its `suspect`."""

    def __init__(self):
        self.readings, self.found = [], []

    def note(self, name, at, window, cpu, suspect=None):
        self.found.append({"name": name, "at_s": at, "window_s": window, "cpu_s": cpu, "suspect": suspect})

    def add(self, at, processes):
        """Takes a reading made at `at` seconds, or None for one that could not be made."""
        if processes is None:
            self.note(None, at, None, None)
            return
        if self.readings:
            last = self.readings[-1][0]
            # The latest reading that lies `LOOK` before the last one: whatever stretch of `LOOK` ends since the last
            # reading lies between it and this one, so this pair rules a disturbance out.
            covering = max((index for index, (then, _) in enumerate(self.readings) if then <= last - LOOK), default=0)
            if at - last > 2 * LOOK:
                self.note(None, at, at - last, None)
            shown = set()
            for since, before in self.readings:
                allowed = BUSY * LOOK * math.ceil((at - since - 1e-6) / LOOK)
                for name, cpu in used(before, processes):
                    if cpu > allowed + 1e-9 and name not in shown:
                        shown.add(name)
                        self.note(name, at, at - since, cpu)
            since, before = self.readings[covering]
            for name, cpu in used(before, processes):
                if cpu > BUSY * LOOK and name not in shown:
                    self.note(None, at, at - since, cpu, name)
        self.readings.append((at, processes))
        while len(self.readings) > 1 and self.readings[1][0] <= min(self.readings[-2][0] - LOOK, at - HORIZON):
            del self.readings[0]


def used(before, after):
    """`(name, CPU seconds)` of each process between two readings. What a reaped child had used before the first
    reading is taken off the ancestor that now holds it."""
    held = {key: seconds - (before[key][2] if key in before else 0.0) for key, (_, _, seconds) in after.items()}
    then = {pid: (start, parent) for (pid, start), (_, parent, _) in before.items()}
    now = {pid: (pid, start) for pid, start in after}
    for key, (_, parent, seconds) in before.items():
        if key in after:
            continue
        seen = set()
        while parent not in now and parent in then and parent not in seen:
            seen.add(parent)
            parent = then[parent][1]
        if parent in now:
            held[now[parent]] -= seconds
    return [(f"{after[key][0]} {key[0]}", cpu) for key, cpu in held.items()]
