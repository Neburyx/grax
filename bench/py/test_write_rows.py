#!/usr/bin/env python3
"""The cells, the record reader and the bulk throughput verdict, on planted records."""

from __future__ import annotations

import json
import unittest
from collections import Counter
from fractions import Fraction

import write_cells as wc
import write_records as wr
import write_rows as rows

FROZEN = "holdout"
MILLION = 1_000_000
SECOND = 1_000_000_000
BULK_CELL = wc.Cell(5 * MILLION, "three_property", "ingest", 1_000, True)
# redb's clocks, and RocksDB's at exactly a third of them.
SLOW = (900 * SECOND, 1_200 * SECOND)
FAST = (300 * SECOND, 400 * SECOND)


def measured(value):
    return {"state": "measured", "value": value}


NONE = {"state": "inapplicable", "reason": "no background work"}


def planted(engine, cell=BULK_CELL, warm=False, clocks=None, machine="one", boot="first"):
    """A record holding what the reader uses, as the driver writes it."""
    foreground, end_to_end = clocks or (SLOW if engine == "redb" else FAST)
    apply = {
        "kind": "apply",
        "write_path": cell.write_path,
        "edges_per_commit": cell.edges_per_commit,
        "end": cell.end,
    }
    stated = {
        "name": "cell",
        "warm": warm,
        "disk_waits": cell.disk_waits,
        "settings": {},
        "input": {
            "profile": FROZEN, "payload": cell.payload, "edges": cell.end, "loaded": cell.base,
        },
        "phases": [apply],
    }
    commits = {"redb": "a" * 40, "rocksdb": "b" * 40}
    window = NONE if engine == "redb" else measured(10 * SECOND)
    return {
        "version": 1,
        "mode": "measure",
        "repetition": 0,
        "build": {"engine": engine, "debug": False, "commit": commits[engine]},
        "commits": commits,
        "driver_source_sha256": "d" * 64,
        "binary_sha256": "b" * 64,
        "scope": "planted",
        "settings": [{"name": "store_cache_bytes", "value": {"configured": 1}}],
        "store_mark": "e" * 64,
        "base_check": {"session": "s"},
        "cell": stated,
        "host": {"machine": machine, "boot": boot, "session": "s"},
        "filter": {"installed": not cell.disk_waits},
        "figures": {
            "applied_edges": measured(cell.edges),
            "foreground_nanos": measured(foreground),
            "end_to_end_nanos": measured(end_to_end),
            "quiescence_window_nanos": window,
        },
        "phases": [{"kind": "apply", "version": 1, "figures": {}}],
    }


def read(record):
    return wr.read_run(json.dumps(record), FROZEN)


def bulk_cells():
    return [cell for cell in wc.cells() if cell.kind == wc.BULK]


def full_row(change=lambda record: None, machine="one"):
    """Both engines in every bulk cell and warm state, each record passed through `change`."""
    records = []
    for cell in bulk_cells():
        for warm in (False, True):
            for engine in wr.ENGINES:
                record = planted(engine, cell, warm, machine=machine)
                change(record)
                records.append(record)
    return records


def is_first(record, engine="rocksdb", warm=True):
    cell = record["cell"]
    return (
        record["build"]["engine"] == engine
        and cell["warm"] == warm
        and cell["input"]["loaded"] == BULK_CELL.base
        and cell["input"]["payload"] == BULK_CELL.payload
        and cell["phases"][0]["edges_per_commit"] == BULK_CELL.edges_per_commit
    )


class Cells(unittest.TestCase):
    def test_the_count_of_each_kind(self):
        cells = wc.cells()
        self.assertEqual((len(cells), len(set(cells))), (128, 128))
        self.assertEqual(
            Counter(cell.kind for cell in cells),
            {
                wc.BULK: 12,
                wc.BULK_WITHOUT_WAITS: 12,
                wc.SINGLE_COMMIT: 8,
                wc.SINGLE_COMMIT_WITHOUT_WAITS: 8,
                wc.REPORTED: 88,
            },
        )

    def test_how_each_kind_is_run(self):
        expected = {
            wc.BULK: ((False, True), 2, True),
            wc.BULK_WITHOUT_WAITS: ((False, True), 1, False),
            wc.SINGLE_COMMIT: ((False,), 1, False),
            wc.SINGLE_COMMIT_WITHOUT_WAITS: ((False,), 1, False),
            wc.REPORTED: ((False,), 1, False),
        }
        for cell in wc.cells():
            run = (cell.warm_states, cell.machines, cell.third_run_by_rule)
            self.assertEqual(run, expected[cell.kind], cell)

    def test_which_cells_decide(self):
        decide = {(c.base, c.payload, c.edges_per_commit) for c in bulk_cells()}
        self.assertEqual(
            decide,
            {
                (base, payload, batch)
                for base in (5 * MILLION, 10 * MILLION)
                for payload in ("one_property", "three_property")
                for batch in (100, 1_000, 10_000)
            },
        )
        self.assertTrue(all(c.write_path == "ingest" and c.disk_waits for c in bulk_cells()))

    def test_only_small_groupings_are_cut_short(self):
        short = {(c.write_path, c.edges_per_commit) for c in wc.cells() if c.edges == 500_000}
        self.assertEqual(
            short, {("ingest", 1), ("ingest", 10), ("ordinary", 8), ("ordinary", 32)}
        )
        self.assertEqual({c.edges for c in wc.cells()}, {500_000, 5 * MILLION})

    def test_every_base_is_written(self):
        self.assertEqual(
            Counter(cell.base for cell in wc.cells()),
            {0: 32, MILLION: 32, 5 * MILLION: 32, 10 * MILLION: 32},
        )


class Reader(unittest.TestCase):
    def refused(self, change, why):
        record = planted("rocksdb")
        change(record)
        with self.assertRaisesRegex(wr.Refused, why):
            read(record)

    def test_a_planted_record_is_read(self):
        run = read(planted("rocksdb", warm=True))
        self.assertEqual(
            (run.engine, run.cell, run.warm, run.machine, run.boot),
            ("rocksdb", BULK_CELL, True, "one", "first"),
        )

    def test_a_cell_on_the_empty_base_is_read(self):
        cell = wc.Cell(0, "one_property", "ordinary", 8, False)
        self.assertEqual(read(planted("redb", cell)).cell, cell)

    def test_each_record_that_cannot_be_judged(self):
        def put(*path, value):
            def change(record):
                for key in path[:-1]:
                    record = record[key]
                record[path[-1]] = value

            return change

        self.refused(put("version", value=2), "another record version")
        self.refused(put("version", value=True), "no version")
        self.refused(put("mode", value="check"), "not a measuring run")
        self.refused(put("build", "debug", value=True), "debug build")
        self.refused(put("build", "debug", value=None), "build's kind")
        self.refused(put("build", "engine", value="other"), "unknown engine")
        self.refused(put("host", value=None), "no host identity")
        self.refused(put("host", "boot", value=""), "no boot")
        self.refused(put("commits", value=None), "no commits")
        self.refused(put("filter", "installed", value=True), "filter")
        self.refused(put("cell", "input", "profile", value="tuning"), "not the frozen input")
        self.refused(put("cell", "input", "loaded", value=2 * MILLION), "not one of the cells")
        self.refused(put("cell", "input", "loaded", value=False), "no loaded")
        self.refused(put("cell", "phases", 0, "end", value=BULK_CELL.end - 1), "not one of")
        self.refused(put("phases", 0, "version", value=2), "does not know")
        self.refused(put("phases", value=[]), "not the cell's")
        applied = put("figures", "applied_edges", value=measured(0))
        self.refused(applied, "not the cell's interval")
        for edges in (BULK_CELL.edges - 1, BULK_CELL.edges + 1):
            applied = put("figures", "applied_edges", value=measured(edges))
            self.refused(applied, "not the cell's interval")
        for figures in (None, [], "none"):
            self.refused(put("phases", 0, "figures", value=figures), "no figures of a phase")
        self.refused(lambda r: r["phases"][0].pop("figures"), "no figures of a phase")
        # As many phases as the cell's, of another kind.
        self.refused(put("phases", 0, "kind", value="lookup"), "not the cell's")
        self.refused(put("build", "commit", value=None), "no build commit")
        self.refused(put("driver_source_sha256", value=None), "no driver_source_sha256")
        self.refused(lambda r: r["figures"].pop("applied_edges"), "applied_edges is missing")
        with self.assertRaisesRegex(wr.Refused, "not JSON"):
            wr.read_run("{", FROZEN)

    def test_a_run_that_calls_maintain_or_applies_twice_is_refused(self):
        for kind, why in (("maintain", "maintain"), ("apply", "not one apply phase")):

            def change(record, kind=kind):
                applied = record["cell"]["phases"][0]
                record["cell"]["phases"].append({**applied, "kind": kind})
                record["phases"].append({"kind": kind, "version": 1, "figures": {}})

            self.refused(change, why)

    def test_a_warmed_run_of_an_unwarmed_cell_is_refused(self):
        cell = wc.Cell(5 * MILLION, "one_property", "ordinary", 1, True)
        self.assertFalse(read(planted("redb", cell)).warm)
        with self.assertRaisesRegex(wr.Refused, "only run unwarmed"):
            read(planted("redb", cell, warm=True))


class Verdict(unittest.TestCase):
    def judge(self, records, machine="one"):
        return rows.row([read(record) for record in records], machine)

    def no_verdict(self, records, why, pairs=23):
        row = self.judge(records)
        self.assertIsNone(row.verdict)
        self.assertEqual(len(row.pairs), pairs)
        self.assertRegex("; ".join(row.reasons), why)

    def test_exactly_three_times_passes_everywhere(self):
        row = self.judge(full_row())
        self.assertEqual((row.verdict, row.reasons, len(row.pairs)), (rows.PASS, (), 24))
        for pair in row.pairs:
            judged = rows.Clock(Fraction(3), True)
            self.assertEqual(pair.clocks, {"foreground": judged, "end_to_end": judged})

    def failing(self, figure, nanos):
        def change(record):
            if is_first(record):
                record["figures"][figure] = measured(nanos)

        row = self.judge(full_row(change))
        self.assertEqual((row.verdict, row.reasons), (rows.FAIL, ()))
        (failed,) = [pair for pair in row.pairs if not pair.passed]
        self.assertEqual((failed.cell, failed.warm), (BULK_CELL, True))
        return {name for name, clock in failed.clocks.items() if not clock.passed}

    def test_one_nanosecond_short_on_the_end_to_end_clock_alone_fails(self):
        self.assertEqual(self.failing("end_to_end_nanos", FAST[1] + 1), {"end_to_end"})

    def test_short_on_the_foreground_clock_alone_fails(self):
        self.assertEqual(self.failing("foreground_nanos", FAST[0] + 1), {"foreground"})

    def test_each_warm_state_is_judged_on_its_own(self):
        def change(record):
            if record["build"]["engine"] == "rocksdb":
                warm = record["cell"]["warm"]
                # Far ahead unwarmed, which must not make up for the warmed runs.
                nanos = FAST[0] + 1 if warm else SECOND
                record["figures"]["foreground_nanos"] = measured(nanos)

        row = self.judge(full_row(change))
        self.assertEqual(row.verdict, rows.FAIL)
        self.assertEqual({pair.warm for pair in row.pairs if not pair.passed}, {True})

    def test_a_missing_run_gives_no_verdict(self):
        records = [record for record in full_row() if not is_first(record)]
        self.no_verdict(records, r"needs one run of each engine, has \['redb'\]")

    def test_a_second_run_of_an_engine_gives_no_verdict(self):
        records = full_row()
        self.no_verdict(records + [planted("redb", warm=True)], "'redb', 'redb', 'rocksdb'")

    def test_a_missing_run_gives_no_verdict_beside_a_failure(self):
        def change(record):
            if is_first(record, warm=False):
                record["figures"]["foreground_nanos"] = measured(SLOW[0])

        records = [record for record in full_row(change) if not is_first(record)]
        self.no_verdict(records, "needs one run")

    def test_a_pair_that_does_not_match_gives_no_verdict(self):
        changes = {
            "machines or boots": lambda r: r["host"].update(boot="second"),
            "different sessions": lambda r: (
                r["host"].update(session="t"), r["base_check"].update(session="t")
            ),
            "different cells": lambda r: r["cell"].update(name="other"),
            "different commits": lambda r: r["commits"].update(rocksdb="c" * 40),
            "different driver sources": lambda r: r.update(driver_source_sha256="e" * 64),
            "not built from its arm's": lambda r: r["build"].update(commit="c" * 40),
            "quiescence_window_nanos is missing": lambda r: r["figures"].pop(
                "quiescence_window_nanos"
            ),
            "quiescence_window_nanos is inapplicable": lambda r: r["figures"].update(
                quiescence_window_nanos=NONE
            ),
            "quiescence_window_nanos is failed": lambda r: r["figures"].update(
                quiescence_window_nanos={"state": "failed", "reason": "unread"}
            ),
            "foreground_nanos is failed": lambda r: r["figures"].update(
                foreground_nanos={"state": "failed", "reason": "unread"}
            ),
            "end_to_end_nanos is partial": lambda r: r["figures"].update(
                end_to_end_nanos={"state": "partial", "value": 1, "reason": "part"}
            ),
            "end_to_end_nanos is missing": lambda r: r["figures"].pop("end_to_end_nanos"),
            "foreground_nanos is zero": lambda r: r["figures"].update(foreground_nanos=measured(0)),
        }
        for why, broken in changes.items():
            with self.subTest(why):
                self.no_verdict(full_row(lambda r: is_first(r) and broken(r)), why)

    def test_redb_needs_a_window_figure_too(self):
        def change(record):
            if is_first(record, engine="redb"):
                record["figures"].pop("quiescence_window_nanos")

        self.no_verdict(full_row(change), "quiescence_window_nanos is missing")

    def test_a_cell_with_a_lookup_is_not_judged(self):
        def change(record):
            if is_first(record) or is_first(record, engine="redb"):
                record["cell"]["phases"].append({"kind": "lookup"})
                record["phases"].append({"kind": "lookup", "version": 1, "figures": {}})

        self.no_verdict(full_row(change), "a cell with a lookup phase")

    def test_pairs_of_different_comparisons_do_not_make_a_row(self):
        def commits(record):
            record["commits"]["rocksdb"] = record["commits"]["redb"] = "c" * 40
            record["build"]["commit"] = "c" * 40

        def source(record):
            record["driver_source_sha256"] = "e" * 64

        for change, why in ((commits, "different commits"), (source, "different driver sources")):
            records = full_row(
                lambda r: (is_first(r) or is_first(r, engine="redb")) and change(r)
            )
            self.no_verdict(records, why, pairs=24)

    def test_one_boot_name_on_two_machines_is_not_a_pair(self):
        with self.assertRaisesRegex(wr.Refused, "machines or boots"):
            rows.pair(read(planted("redb")), read(planted("rocksdb", machine="two")))

    def test_a_figure_that_is_no_count_is_refused(self):
        for value in (-1, True, "300", 3e11, None):
            record = planted("rocksdb")
            record["figures"]["foreground_nanos"] = measured(value)
            with self.subTest(value=value), self.assertRaisesRegex(wr.Refused, "has no value"):
                rows.pair(read(planted("redb")), read(record))

    def test_another_machines_runs_do_not_count(self):
        records = full_row() + full_row(machine="two")
        self.assertEqual(self.judge(records).verdict, rows.PASS)
        self.assertEqual(self.judge(records, "two").verdict, rows.PASS)
        absent = self.judge(records, "three")
        self.assertEqual((absent.verdict, len(absent.reasons)), (None, 24))

    def test_a_cell_without_a_mark_is_not_judged(self):
        cell = wc.Cell(0, "one_property", "ingest", 100, True)
        with self.assertRaisesRegex(wr.Refused, "not a bulk cell"):
            rows.pair(read(planted("redb", cell)), read(planted("rocksdb", cell)))

    def test_the_engines_cannot_be_swapped(self):
        with self.assertRaisesRegex(wr.Refused, "one run of each engine"):
            rows.pair(read(planted("rocksdb")), read(planted("redb")))


class WithoutWindows(unittest.TestCase):
    def judged(self, rocksdb_window, early):
        """A pair with a wait before the writes and one after."""
        runs = []
        for engine, window in (("redb", NONE), ("rocksdb", rocksdb_window)):
            record = planted(engine)
            record["figures"]["quiescence_window_nanos"] = window
            stated = record["cell"]["phases"]
            stated[:] = [{"kind": "quiesce"}, *stated, {"kind": "quiesce"}]
            first = early if engine == "rocksdb" else window
            waits = [
                {"kind": "quiesce", "version": 1, "figures": {"quiescence_window_nanos": span}}
                for span in (first, window)
            ]
            record["phases"] = [waits[0], *record["phases"], waits[1]]
            runs.append(read(record))
        return rows.pair(*runs)

    def test_the_windows_are_shown_taken_out_and_judged_left_in(self):
        pair = self.judged(measured(10 * SECOND), measured(99 * SECOND))
        # 1,200 s for redb; for RocksDB 400 s less the two windows after the first commit.
        self.assertEqual(pair.without_windows, Fraction(1_200, 380))
        self.assertEqual(pair.clocks["end_to_end"].factor, Fraction(3))
        self.assertIsNone(pair.without_windows_absent)

    def test_windows_that_cannot_be_taken_out(self):
        pair = self.judged(measured(200 * SECOND), NONE)
        self.assertEqual((pair.without_windows, pair.passed), (None, True))
        self.assertIn("no shorter than the clock", pair.without_windows_absent)


if __name__ == "__main__":
    unittest.main()
