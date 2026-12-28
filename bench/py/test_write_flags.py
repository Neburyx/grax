#!/usr/bin/env python3
"""The warning on gains that only the disk waits explain, and the byte mark, on planted records."""

from __future__ import annotations

import unittest
from dataclasses import replace
from fractions import Fraction

import write_cells as wc
import write_flags as flags
import write_records as wr
from test_write_rows import BULK_CELL, NONE, SECOND, measured, planted, read

SINGLE = wc.Cell(0, "one_property", "ordinary", 1, True)
PROOF = {"one": True, "two": True}
# redb's clocks with RocksDB's at 400 s: factors of 1, 1.2 and 2.
RAISED = {"foreground": flags.RAISED, "end_to_end": flags.RAISED}
NOT_RAISED = {"foreground": flags.NOT_RAISED, "end_to_end": flags.NOT_RAISED}
NOT_EVALUATED = {"foreground": flags.NOT_EVALUATED, "end_to_end": flags.NOT_EVALUATED}


def record(engine, cell, factor, *, warm=False, machine="one", repetition=0, wchar=1_000):
    """A record whose clocks give `factor` beside a RocksDB run of 400 s."""
    clock = 400 * SECOND
    redb = int(clock * Fraction(factor))
    made = planted(
        engine, cell, warm, (redb, redb) if engine == "redb" else (clock, clock), machine
    )
    made["repetition"] = repetition
    made["cell"]["name"] = f"{cell.base}-{cell.disk_waits}"
    made["figures"]["process_wchar_bytes"] = measured(wchar)
    for name in flags.CLASSES:
        made["figures"][name] = NONE if engine == "redb" else measured(wchar // 4)
    return made


def pair(cell, factor, **kwargs):
    return [record(engine, cell, factor, **kwargs) for engine in wr.ENGINES]


def twin(cell):
    return replace(cell, disk_waits=False)


def judged(records, cell=BULK_CELL, machine="one", warm=False, proof=PROOF):
    found = flags.compare([read(made) for made in records], proof)
    (one,) = [
        c for c in found if (c.cell, c.warm, c.machine) == (cell, warm, machine)
    ]
    return one


def both(synced, unwaited, cell=BULK_CELL):
    return pair(cell, synced) + pair(twin(cell), unwaited)


class Flag(unittest.TestCase):
    def test_raised_on_a_bulk_and_on_a_single_commit_cell(self):
        for cell in (BULK_CELL, SINGLE):
            found = judged(both(2, 1, cell), cell)
            self.assertEqual((found.states, found.reasons), (RAISED, ()))
            self.assertEqual(found.synced[0]["end_to_end"], 2)
            self.assertEqual(found.unwaited["foreground"], 1)

    def test_the_edges(self):
        just = Fraction(1, 10**9)
        self.assertEqual(judged(both(2, Fraction(6, 5))).states, NOT_RAISED)
        self.assertEqual(judged(both(2, Fraction(6, 5) - just)).states, RAISED)
        self.assertEqual(judged(both(2 - just, 1)).states, NOT_RAISED)

    def test_each_clock_is_judged_on_its_own(self):
        records = both(2, 1)
        records[2]["figures"]["foreground_nanos"] = measured(800 * SECOND)
        self.assertEqual(
            judged(records).states,
            {"foreground": flags.NOT_RAISED, "end_to_end": flags.RAISED},
        )

    def test_every_cell_and_warm_state_is_listed(self):
        found = flags.compare([], PROOF)
        self.assertEqual(len(found), 40)
        self.assertEqual({tuple(c.states.values()) for c in found}, {(flags.NOT_EVALUATED,) * 2})
        warmed = [c for c in found if c.warm and c.cell.kind == wc.SINGLE_COMMIT]
        self.assertEqual({c.reasons for c in warmed}, {("this cell is not run warmed",)})

    def not_evaluated(self, records, why, **kwargs):
        found = judged(records, **kwargs)
        self.assertEqual(found.states, NOT_EVALUATED)
        self.assertRegex("; ".join(found.reasons), why)

    def test_what_cannot_be_evaluated(self):
        records = both(3, 3)
        self.not_evaluated(pair(BULK_CELL, 2), "no run without disk waits")
        self.not_evaluated(records, "did not hold", proof={"one": False})
        self.not_evaluated(records, "no statement", proof={"two": True})
        self.not_evaluated(records[:3], "one run of each engine, has \\['redb'\\]")
        self.not_evaluated(records[1:], "run 0 needs one run of each engine")
        self.not_evaluated(records[2:], "no first pair")
        self.not_evaluated(
            pair(BULK_CELL, 3, repetition=2) + records[2:], "no first pair"
        )

    def test_a_twin_of_other_work_is_not_compared(self):
        for change in (
            lambda r: r["cell"]["settings"].update(cache=1),
            lambda r: r.update(driver_source_sha256="e" * 64),
        ):
            records = both(3, 3)
            for made in records[2:]:
                change(made)
            self.not_evaluated(records, "differ in work")
            self.assertEqual([m.marked for m in judged(records).marks], [None, None])

    def test_a_twin_of_another_commit_gives_neither_state_nor_mark(self):
        def commits(made):
            # Only RocksDB's commit moves, so redb's build commit stays as it was.
            made["commits"]["rocksdb"] = "c" * 40
            if made["build"]["engine"] == "rocksdb":
                made["build"]["commit"] = "c" * 40

        def build(made):
            made["build"]["commit"] = "c" * 40

        for change in (commits, build):
            records = both(3, 3)
            for made in records[2:]:
                change(made)
            found = judged(records)
            self.assertEqual(found.states, NOT_EVALUATED)
            self.assertEqual([m.marked for m in found.marks], [None, None], change.__name__)

    def test_a_failed_proof_is_told_without_a_run_without_waits(self):
        self.not_evaluated(pair(BULK_CELL, 3), "did not hold", proof={"one": False})

    def test_a_missing_second_machine_has_its_own_line(self):
        def lines(records):
            found = flags.compare([read(made) for made in records], PROOF)
            return [c for c in found if (c.cell, c.warm) == (BULK_CELL, False)]

        (_, absent) = lines(both(2, 1))
        self.assertEqual((absent.machine, absent.states), (None, NOT_EVALUATED))
        self.assertIn("second machine", absent.reasons[0])
        two = both(2, 1) + pair(BULK_CELL, 2, machine="two", repetition=1)
        self.assertEqual([c.machine for c in lines(two)], ["one", "two"])

    def test_halves_of_different_runs_are_refused_outside_the_bulk_cells(self):
        for cell in (SINGLE, twin(SINGLE), twin(BULK_CELL)):
            mixed = [record("redb", cell, 3), record("rocksdb", cell, 3, repetition=1)]
            lone = [record("rocksdb", cell, 3, repetition=1)]
            for records in (mixed, lone):
                with self.assertRaisesRegex(wr.Refused, "does not have"):
                    flags.compare([read(made) for made in records], PROOF)

    def test_a_run_that_cannot_be_judged_is_not_evaluated(self):
        records = both(3, 3)
        records[3]["figures"].pop("end_to_end_nanos")
        self.not_evaluated(records, "end_to_end_nanos is missing")
        records = both(3, 3)
        records[1]["host"]["boot"] = "second"
        self.not_evaluated(records, "machines or boots")

    def test_the_other_machines_runs_are_recorded_as_not_evaluated(self):
        records = both(2, 1) + pair(BULK_CELL, 2, machine="two", repetition=1)
        self.assertEqual(judged(records).states, RAISED)
        self.not_evaluated(records, "on another machine", machine="two")

    def test_either_pair_of_the_machine_raises_it(self):
        first, third = pair(BULK_CELL, 1), pair(BULK_CELL, 2, repetition=2)
        for records in (first + third, pair(BULK_CELL, 2) + pair(BULK_CELL, 1, repetition=2)):
            self.assertEqual(judged(records + pair(twin(BULK_CELL), 1)).states, RAISED)
        # A raise stands beside a half pair; without one, the half pair is not passed over.
        records = third + first[:1] + pair(twin(BULK_CELL), 1)
        self.assertEqual(judged(records).states, RAISED)
        records = first + third[:1] + pair(twin(BULK_CELL), 1)
        self.not_evaluated(records, "run 2 needs one run")

    def test_data_given_twice_or_unknown_is_refused(self):
        def refused(records, why, proof=PROOF):
            with self.assertRaisesRegex(wr.Refused, why):
                flags.compare([read(made) for made in records], proof)

        records = both(2, 1)
        refused(records + records[:1], "record is given twice")
        refused(records + pair(BULK_CELL, 3, wchar=1), "run given twice")
        refused(records + pair(twin(BULK_CELL), 3, machine="two"), "run given twice")
        again = pair(BULK_CELL, 3, repetition=1, wchar=1)
        refused(records + again, "two first runs on one machine")
        refused(pair(SINGLE, 3) + pair(SINGLE, 3, wchar=1), "run given twice")
        refused(pair(SINGLE, 3, repetition=2), "does not have")
        refused(pair(twin(BULK_CELL), 3, repetition=2), "does not have")
        refused(pair(BULK_CELL, 3, repetition=3), "does not have")
        refused(records, "neither held nor not", proof={"one": "yes"})


class ByteMark(unittest.TestCase):
    def marks(self, synced_bytes, unwaited_bytes, change=lambda records: None):
        records = pair(BULK_CELL, 2, wchar=synced_bytes)
        records += pair(twin(BULK_CELL), 1, wchar=unwaited_bytes)
        change(records)
        found = judged(records)
        self.assertEqual(found.states, RAISED)
        return {mark.engine: mark for mark in found.marks}

    def test_exactly_a_tenth_of_the_smaller_is_not_marked(self):
        for synced, unwaited, marked in (
            (1_000, 1_100, False),
            (1_100, 1_000, False),
            (1_000, 1_101, True),
            (1_101, 1_000, True),
        ):
            found = self.marks(synced, unwaited)
            self.assertEqual({m.marked for m in found.values()}, {marked}, (synced, unwaited))

    def test_each_engine_shows_what_it_states(self):
        found = self.marks(1_000, 2_000)
        rocksdb, redb = found["rocksdb"], found["redb"]
        self.assertEqual(set(rocksdb.synced), {flags.TOTAL, *flags.CLASSES})
        self.assertEqual(rocksdb.unwaited["engine_compacted_bytes"], 500)
        self.assertIsNone(rocksdb.classes_absent)
        self.assertEqual((redb.synced, redb.unwaited), ({flags.TOTAL: 1_000}, {flags.TOTAL: 2_000}))
        self.assertIn("only the total", redb.classes_absent)

    def test_a_total_or_class_that_is_not_there_is_never_unmarked(self):
        changes = {
            "process_wchar_bytes is missing": lambda r: r[1]["figures"].pop(flags.TOTAL),
            "process_wchar_bytes is zero": lambda r: r[3]["figures"].update(
                process_wchar_bytes=measured(0)
            ),
            "engine_compacted_bytes is missing": lambda r: r[1]["figures"].pop(
                "engine_compacted_bytes"
            ),
        }
        for why, change in changes.items():
            mark = self.marks(1_000, 1_000, change)["rocksdb"]
            self.assertIsNone(mark.marked, why)
            self.assertIn(why, mark.reason)

        def measured_for_redb(records):
            records[0]["figures"]["engine_flushed_bytes"] = measured(1)

        mark = self.marks(1_000, 1_000, measured_for_redb)["redb"]
        self.assertIsNone(mark.marked)
        self.assertIn("not stated as inapplicable", mark.reason)

    def test_there_is_a_mark_for_each_pair_of_the_machine(self):
        records = both(2, 1) + pair(BULK_CELL, 2, repetition=2, wchar=2_000)
        records += pair(BULK_CELL, 2, machine="two", repetition=1)
        found = judged(records)
        self.assertEqual(
            sorted((m.repetition, m.engine, m.marked) for m in found.marks),
            [(0, "redb", False), (0, "rocksdb", False), (2, "redb", True), (2, "rocksdb", True)],
        )
        self.assertEqual(judged(records, machine="two").marks, ())


if __name__ == "__main__":
    unittest.main()
