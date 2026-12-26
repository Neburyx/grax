"""The machine side of the runner, against a `/proc` and a cgroup tree made of plain files. Nothing is measured."""

import hashlib
import os
import shutil
import signal
import tempfile
import unittest

import run_machine

TICKS = os.sysconf("SC_CLK_TCK")


class MachineTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = scratch.name
        self.host = run_machine.Host()
        self.host.proc = self.path("proc")
        os.mkdir(self.host.proc)

    def path(self, *parts):
        return os.path.join(self.root, *parts)

    def put(self, name, text):
        os.makedirs(os.path.dirname(self.path(name)), exist_ok=True)
        with open(self.path(name), "w") as out:
            out.write(text)
        return self.path(name)

    def process(self, pid, parent, own=0.0, reaped=0.0, start=5, name="a (b) c"):
        fields = ["S", str(parent)] + ["0"] * 9 + [str(int(own * TICKS)), "0", str(int(reaped * TICKS)), "0"]
        fields += ["0"] * 4 + [str(start)]
        self.put(f"proc/{pid}/stat", f"{pid} ({name}) {' '.join(fields)}\n")

    def test_processes_are_read_with_what_their_reaped_children_used(self):
        self.process(1, 0, own=1, reaped=2, name="init")
        self.process(7, 1, own=3)
        self.process(8, 1)
        self.put("proc/uptime", "1")
        self.assertEqual(self.host.processes({8}), {(1, 5): ("init", 0, 3.0), (7, 5): ("a (b) c", 1, 3.0)})
        self.put("proc/9/stat", "9 (broken) S")
        self.assertIsNone(self.host.processes(set()))
        self.host.proc = self.path("nothing")
        self.assertIsNone(self.host.processes(set()))

    def seen(self, *readings):
        watched = run_machine.Disturbances()
        for at, found in readings:
            watched.add(at, found)
        return watched.found

    def test_half_a_core_over_five_seconds_disturbs_however_short_the_life(self):
        init = lambda cpu: {(1, 0): ("init", 0, cpu)}
        # Four seconds of a core, in a life that began and ended between two readings.
        [found] = self.seen((0, init(1.0)), (4, init(5.0)))
        self.assertEqual((found["name"], found["cpu_s"], found["window_s"]), ("init 1", 4.0, 4))
        self.assertEqual(self.seen((0, init(1.0)), (4, init(3.4))), [])
        # Spread thinly over long, it does not; within any five seconds, it does.
        self.assertEqual(self.seen(*((at, init(0.4 * at)) for at in range(30))), [])
        burst = [(at, init(0.0 if at < 10 else min(at - 9, 3))) for at in range(20)]
        self.assertTrue(self.seen(*burst))
        # Ticks come a little late, which hides neither a steady share over the half nor a short burst.
        self.assertTrue(self.seen(*((1.01 * at, init(0.55 * 1.01 * at)) for at in range(12))))
        self.assertTrue(self.seen(*((1.2 * at, init(0.65 * min(max(1.2 * at - 6, 0), 4))) for at in range(20))))
        # A process born between two readings counts whole.
        born = {**init(0.0), (7, 9): ("cc", 1, 3.0)}
        self.assertEqual([found["name"] for found in self.seen((0, init(0.0)), (1, born))], ["cc 7"])

    def burst(self, times, start, cpu):
        """What is found of a process that takes `cpu` seconds evenly over the five seconds from `start`."""
        used = lambda at: cpu * min(max(at - start, 0.0), 5.0) / 5.0
        return self.seen(*((at, {(1, 0): ("init", 0, used(at))}) for at in times))

    def test_late_ticks_hide_no_stretch_of_five_seconds(self):
        steps = (0.3, 1.0, 1.001, 1.12, 1.5, 2.3, 3.0, 4.9, 5.6, 7.0, 9.9)
        for step in steps:
            times = [step * at for at in range(int(40 / step) + 2)]
            for start in (0.0, 0.3, 0.9, 1.0, 2.7, 4.4, 5.5, 8.05):
                with self.subTest(step=step, start=start):
                    self.assertTrue(self.burst(times, start, 2.6))
        # Ticks of uneven length.
        times = [0.0]
        for step in (1.0, 1.0, 4.0, 0.2, 0.2, 3.1, 1.0, 1.0, 6.0, 1.0, 0.1, 2.0) * 3:
            times.append(times[-1] + step)
        for start in (value / 4 for value in range(100)):
            with self.subTest(start=start):
                self.assertTrue(self.burst(times, start, 2.6))

    def steady(self, step, share, long=120):
        """The names and the suspects found of a process that takes a steady `share` of a core."""
        times = [step * at for at in range(int(long / step) + 1)]
        found = self.seen(*((at, {(1, 0): ("init", 0, share * at)}) for at in times))
        return {entry["name"] for entry in found if entry["name"]}, [e["suspect"] for e in found if e["suspect"]]

    def test_only_a_share_shown_to_be_over_half_a_core_is_interference(self):
        # Under the limit, however late the ticks: nobody is named. What cannot be ruled out is left as unread.
        for step, share in ((1.0, 0.49), (1.0, 0.42), (1.12, 0.39), (1.12, 0.49), (4.5, 0.19), (4.5, 0.49),
                            (1.001, 0.45), (9.9, 0.45), (1.0, 0.5), (1.12, 0.5)):
            with self.subTest(step=step, share=share):
                self.assertEqual(self.steady(step, share)[0], set())
        for step, share in ((1.0, 0.42), (4.5, 0.19)):
            with self.subTest(step=step, share=share, part="what is left open"):
                named, suspects = self.steady(step, share)
                self.assertEqual(set(suspects), {"init 1"})
        self.assertEqual(self.steady(1.0, 0.4), (set(), []))
        # Just over it with ticks that leave no span tight enough: nothing is named and nothing passes as clean.
        for step in (1.001, 4.5):
            with self.subTest(step=step, share=0.51):
                named, suspects = self.steady(step, 0.51)
                self.assertEqual((named, set(suspects)), (set(), {"init 1"}))
        # Over it, ticking late or not: shown, over a span that no five seconds can hide it in.
        for step, share in ((1.0, 0.51), (1.001, 0.55), (1.12, 0.51), (4.5, 0.6), (9.9, 1.0)):
            with self.subTest(step=step, share=share):
                self.assertEqual(self.steady(step, share)[0], {"init 1"})

    def test_a_stalled_reading_is_noted_as_unread_and_holds_only_a_share_over_the_whole(self):
        init = lambda cpu: {(1, 0): ("init", 0, cpu)}
        unread, open_ = self.seen((0, init(0.0)), (100, init(40.0)))
        self.assertEqual((unread["name"], unread["window_s"], open_["name"], open_["suspect"]),
                         (None, 100, None, "init 1"))
        unread, found = self.seen((0, init(0.0)), (100, init(60.0)))
        self.assertEqual((unread["name"], found["name"]), (None, "init 1"))

    def test_what_a_child_had_used_before_is_not_counted_again_when_it_is_reaped(self):
        before = {(1, 0): ("init", 0, 0.0), (5, 1): ("shell", 1, 0.0), (6, 2): ("old", 5, 100.0)}
        reaped = {(1, 0): ("init", 0, 0.0), (5, 1): ("shell", 1, 100.5)}
        self.assertEqual(self.seen((0, before), (1, reaped)), [])
        # Both gone: the grandparent holds them, and only what is new counts.
        self.assertEqual(self.seen((0, before), (1, {(1, 0): ("init", 0, 100.5)})), [])
        [found] = self.seen((0, before), (1, {(1, 0): ("init", 0, 104.0)}))
        self.assertEqual(found["cpu_s"], 4.0)

    def test_a_reading_that_could_not_be_made_is_noted_at_once(self):
        [found] = self.seen((0, None))
        self.assertEqual((found["name"], found["at_s"]), (None, 0))

    def test_the_machine_is_stated_as_the_driver_states_it(self):
        self.host.machine_id = self.put("machine-id", "abc\n")
        self.put("proc/sys/kernel/osrelease", "6.1\n")
        self.put("proc/sys/kernel/random/boot_id", "b-1\n")
        found = self.host.system()
        self.assertEqual(found["machine"], hashlib.sha256(b"grax paired machine\nabc").hexdigest())
        self.assertEqual((found["kernel"], found["boot"]), ("6.1", "b-1"))

    def cgroups(self):
        self.host.cgroup_root = self.path("cgroup")
        self.host.own_cgroup = self.put("own", "0::/service\n")
        self.put("cgroup/service/cgroup.procs", "11\n12\n")

    def test_a_group_is_fresh_made_below_an_emptied_one_and_then_limited(self):
        self.cgroups()
        moved, real = [], run_machine.put
        self.addCleanup(setattr, run_machine, "put", real)
        run_machine.put = lambda path, value: (moved.append((path, value)), real(path, value))
        group = self.host.make_group("attempt.a")
        leaf = self.path("cgroup", "service", "runner", "cgroup.procs")
        self.assertEqual([value for path, value in moved if path == leaf], [str(os.getpid()), "11", "12"])
        self.assertIn((self.path("cgroup", "service", "cgroup.subtree_control"), "+memory"), moved)
        self.assertEqual(os.listdir(group), [])
        with self.assertRaisesRegex(run_machine.Stop, "used one"):
            self.host.make_group("attempt.a")
        self.host.limit_group(group, 77)
        written = {os.path.basename(path): value for path, value in moved if os.path.dirname(path) == group}
        self.assertEqual(written, {"memory.max": "77", "memory.swap.max": "0", "memory.oom.group": "1"})

    def test_a_group_is_killed_and_is_removed_only_once_empty(self):
        self.cgroups()
        group = self.path("cgroup", "service", "attempt.a")
        procs = self.put("cgroup/service/attempt.a/cgroup.procs", "5\n")
        removed = []
        self.host.delete_group = removed.append
        limit, run_machine.EMPTY_LIMIT = run_machine.EMPTY_LIMIT, 0.01
        self.addCleanup(setattr, run_machine, "EMPTY_LIMIT", limit)
        with self.assertRaisesRegex(run_machine.Stop, "did not end"):
            self.host.remove_group(group)
        self.assertEqual(removed, [])
        with open(os.path.join(group, "cgroup.kill")) as found:
            self.assertEqual(found.read(), "1")
        self.put("cgroup/service/attempt.a/cgroup.procs", "")
        self.host.remove_group(group)
        self.assertEqual((removed, procs), ([group], os.path.join(group, "cgroup.procs")))

    def test_the_drain_waits_for_still_counters_under_the_guard(self):
        counts = iter([1, 2, 2])
        self.host.sync, self.host.device = lambda: None, lambda path: next(counts)
        tick, run_machine.TICK = run_machine.TICK, 0.0
        self.addCleanup(setattr, run_machine, "TICK", tick)
        asked = []
        self.host.drain("x", lambda: asked.append(True))
        self.assertEqual(len(asked), 3)

        def stop():
            raise run_machine.Stop("enough")

        with self.assertRaisesRegex(run_machine.Stop, "enough"):
            self.host.drain("x", stop)

    def test_the_operators_word_holds_whatever_signal_follows(self):
        for number, _ in run_machine.SIGNALS:
            self.addCleanup(signal.signal, number, signal.getsignal(number))
        self.host.listen()
        os.kill(os.getpid(), signal.SIGTERM)
        self.assertEqual(self.host.stop_asked, "terminated")
        for later in (signal.SIGINT, signal.SIGTERM):
            os.kill(os.getpid(), later)
            self.assertEqual(self.host.stop_asked, "operator")
        other = run_machine.Host()
        other.listen()
        os.kill(os.getpid(), signal.SIGUSR1)
        self.assertEqual(other.stop_asked, "operator")


if __name__ == "__main__":
    unittest.main()
