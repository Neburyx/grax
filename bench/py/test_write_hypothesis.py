#!/usr/bin/env python3
"""Whether writes collapse before they are flushed, on planted records."""

from __future__ import annotations

import hashlib
import unittest
from fractions import Fraction

import write_cells as wc
import write_hypothesis as hyp
import write_records as wr
from test_write_rows import BULK_CELL, measured, planted, read

SINGLE = wc.Cell(0, "one_property", "ordinary", 1, True)
# Per family, so each measure has a total of 4,000 written entries and 40,000 written bytes.
WRITTEN = {family: (1_000, 10_000, 1_000) for family in hyp.FAMILIES}
UNDER = (100, 1_000)
OVER = (900, 9_000)


def flush(family, cause, entries, size, tables=1, reason=None):
    """A row whose key and value bytes, without the engine's own, come to `size`."""
    return {
        "family": family,
        "cause": cause,
        "reason": reason or ("WAL Full" if cause == "engine" else "Manual Flush"),
        "tables": tables,
        "entries": entries,
        "raw_key_bytes": size // 2 + 8 * entries,
        "raw_value_bytes": size - size // 2,
    }


def record(cell=BULK_CELL, warm=False, machine="one", repetition=0, flushed=UNDER):
    made = planted("rocksdb", cell, warm, machine=machine)
    made["repetition"] = repetition
    entries, size = flushed
    rows = []
    for family in hyp.FAMILIES:
        rows.append(flush(family, "engine", entries // 2, size // 2, tables=3))
        rows.append(flush(family, "close", entries - entries // 2, size - size // 2))
    names = (*hyp.FAMILIES, "edges")
    own = repr((cell, warm, machine, repetition)).encode()
    made["engine_log_sha256"] = hashlib.sha256(own).hexdigest()
    made["engine_records"] = {
        "families": [{"name": name} for name in names],
        "flushed": rows,
        "flush_jobs": {"engine": 3, "close": 1},
    }
    for name in hyp.FILE_BYTES:
        made["figures"][name] = measured(10)
    made["figures"][hyp.OTHER_BYTES] = measured(100)
    return made


def every_run(flushed=UNDER):
    """One run of each judged cell and warm state on each machine it needs."""
    return [
        record(cell, warm, machine, repetition, flushed)
        for cell in wc.cells()
        if cell.kind in (wc.BULK, wc.SINGLE_COMMIT)
        for warm in cell.warm_states
        for repetition, machine in enumerate(("one", "two")[: cell.machines])
    ]


def judged(records, change=lambda written: None, written=WRITTEN):
    runs = [read(made) for made in records]
    stated = {run.sha256: dict(written) for run in runs}
    change(stated)
    return hyp.judge(runs, stated)


def first(records, cell=BULK_CELL):
    return next(
        made
        for made in records
        if made["cell"]["input"]["loaded"] == cell.base
        and made["cell"]["phases"][0]["write_path"] == cell.write_path
    )


class Outcomes(unittest.TestCase):
    def test_validated_and_falsified(self):
        for flushed, outcome in ((UNDER, hyp.VALIDATED), (OVER, hyp.FALSIFIED)):
            found = judged(every_run(flushed))
            self.assertEqual((found.outcome, found.reasons), (outcome, ()))
            self.assertEqual(len(found.runs), 24 * 2 + 8)
        run = judged(every_run()).runs[0]
        self.assertEqual((run.entries, run.bytes), (Fraction(1, 10), Fraction(1, 10)))
        self.assertEqual((run.file_bytes, run.other_bytes), (30, 100))

    def test_a_half_is_not_under(self):
        self.assertEqual(judged(every_run((500, 5_000))).outcome, hyp.FALSIFIED)
        self.assertEqual(judged(every_run((498, 4_998))).outcome, hyp.VALIDATED)

    def not_decided(self, records, why, **kwargs):
        found = judged(records, **kwargs)
        self.assertEqual(found.outcome, hyp.NOT_DECIDED)
        self.assertRegex("; ".join(found.reasons), why)

    def test_the_two_measures_split(self):
        self.not_decided(every_run((100, 9_000)), "disagree")
        self.not_decided(every_run((900, 1_000)), "disagree")

    def test_one_run_disagrees(self):
        for flushed, other in ((UNDER, OVER), (OVER, UNDER)):
            records = every_run(flushed)
            records[0] = record(cells_of(records[0]), flushed=other)
            self.not_decided(records, "disagree")

    def test_a_third_run_counts_too(self):
        records = every_run() + [record(repetition=2, flushed=OVER)]
        self.not_decided(records, "disagree")

    def test_a_requested_flush_and_another_family_do_not_enter(self):
        records = every_run()
        for made in records:
            made["engine_records"]["flushed"] += [
                flush("meta", "requested", 1, 100_000),
                flush("edges", "engine", 10_000, 100_000),
            ]
            made["engine_records"]["flush_jobs"]["requested"] = 1
        found = judged(records)
        self.assertEqual(found.outcome, hyp.VALIDATED)
        self.assertEqual(found.runs[0].entries, Fraction(1, 10))

    def test_a_family_that_is_not_written_is_not_flushed(self):
        written = dict(WRITTEN, self_loop_degree=(0, 0, 0))
        records = every_run()
        for made in records:
            rows = made["engine_records"]["flushed"]
            rows[:] = [row for row in rows if row["family"] != "self_loop_degree"]
        self.assertEqual(judged(records, written=written).outcome, hyp.VALIDATED)


def cells_of(made):
    return read(made).cell


class Missing(unittest.TestCase):
    not_decided = Outcomes.not_decided

    def of_one_run(self, change, why):
        records = every_run()
        change(records[0])
        self.not_decided(records, why)

    def test_what_the_engines_records_must_hold(self):
        def records_of(change):
            return lambda made: change(made["engine_records"])

        def row(name, value):
            return records_of(lambda r: r["flushed"][0].update({name: value}))

        for change, why in (
            (records_of(lambda r: r["flush_jobs"].update(engine=2)), "under 3 flushes"),
            (records_of(lambda r: r["flush_jobs"].pop("close")), "not one flush by the close"),
            (records_of(lambda r: r["flush_jobs"].update(close=2)), "not one flush by the close"),
            (records_of(lambda r: r["flush_jobs"].update(other=1)), "not known"),
            (records_of(lambda r: r["flush_jobs"].update(requested=1)), "not of the same causes"),
            (records_of(lambda r: r["families"].pop(1)), "no family degree"),
            (records_of(lambda r: r["families"].append({"name": "meta"})), "each named once"),
            (records_of(lambda r: r["flushed"].append(r["flushed"][0])), "stated twice"),
            (records_of(lambda r: r["flushed"].__delitem__(slice(4, 6))), "only one of"),
            (records_of(lambda r: r["flushed"].pop(0)), "not of the same|from each flush job"),
            (row("tables", 2), "meta has not one table"),
            (row("tables", 4), "more engine tables than there were jobs"),
            (row("reason", "Manual Flush"), "another reason"),
            (records_of(lambda r: r.pop("flushed")), "not whole"),
            (row("cause", "recovery"), "unknown family or cause"),
            (row("family", "nodes"), "unknown family or cause"),
            (row("entries", True), "no entries"),
            (row("raw_key_bytes", 7), "no raw_key_bytes"),
            (row("entries", 2_000), "no raw_key_bytes"),
            (lambda made: made.pop("engine_records"), "no records of the engine"),
            (lambda made: made.update(engine_log_sha256="x"), "no hash"),
        ):
            self.of_one_run(change, why)

    def test_more_flushed_than_written(self):
        self.not_decided(every_run((1_001, 9_000)), "more entries flushed")
        self.not_decided(every_run((900, 10_002)), "more bytes flushed")

    def test_a_self_loop_table_from_each_job_is_not_required_and_more_is_refused(self):
        records = every_run()
        for made in records:
            made["engine_records"]["flushed"][4]["tables"] = 1
        self.assertEqual(judged(records).outcome, hyp.VALIDATED)
        self.of_one_run(
            lambda made: made["engine_records"]["flushed"][4].update(tables=4), "more engine tables"
        )

    def test_only_the_record_of_one_open_may_be_asked_for(self):
        def asked(row, jobs=1):
            def change(made):
                made["engine_records"]["flushed"].append(row)
                made["engine_records"]["flush_jobs"]["requested"] = jobs

            return change

        for change, why in (
            (asked(flush("meta", "requested", 1, 10), jobs=2), "more than one flush"),
            (asked(flush("degree", "requested", 1, 10)), "record of an open"),
            (asked(flush("meta", "requested", 2, 10)), "record of an open"),
            (asked(flush("meta", "requested", 2, 10, tables=2)), "record of an open"),
            (asked(flush("meta", "requested", 1, 10, reason="Manual Compaction")), "reason"),
        ):
            self.of_one_run(change, why)

    def test_one_engine_log_cannot_be_of_two_runs(self):
        records = every_run()
        records[1]["engine_log_sha256"] = records[0]["engine_log_sha256"]
        self.not_decided(records, "one engine log")

    def test_the_twins_on_redb_do_not_enter(self):
        records = every_run()
        twins = [
            planted("redb", read(made).cell, made["cell"]["warm"], machine=made["host"]["machine"])
            for made in records
        ]
        for made, twin in zip(records, twins):
            twin["repetition"] = made["repetition"]
        found = judged(records + twins)
        self.assertEqual((found.outcome, len(found.runs)), (hyp.VALIDATED, len(records)))

    def test_what_was_written_must_be_stated_whole(self):
        def state(value):
            return lambda stated: stated.update({next(iter(stated)): value})

        for value, why in (
            (None, "for each family"),
            ({f: WRITTEN[f] for f in hyp.FAMILIES[1:]}, "for each family"),
            (dict(WRITTEN, edges=(1, 1)), "for each family"),
            (dict(WRITTEN, meta=(1_000,)), "not three counts"),
            (dict(WRITTEN, meta=(1_000, -1, 1)), "not three counts"),
            (dict(WRITTEN, meta=(1_000, 0, 1_000)), "not zero together"),
            (dict(WRITTEN, meta=(1_000, 10_000, 1_001)), "than puts"),
            (dict(WRITTEN, meta=(0, 0, 0)), "only one of"),
        ):
            self.not_decided(every_run(), why, change=state(value))
        self.not_decided(every_run(), "no statement", change=lambda s: s.pop(next(iter(s))))

    def test_a_judged_run_that_is_absent(self):
        for cell in (BULK_CELL, SINGLE):
            records = every_run()
            records.remove(first(records, cell))
            self.not_decided(records, "a run is absent")
        self.not_decided([], "a run is absent")
        # A third run does not stand in for a first.
        records = every_run()
        records.remove(first(records, BULK_CELL))
        records.append(record(repetition=2))
        self.not_decided(records, "a run is absent")

    def test_runs_of_different_sources(self):
        records = every_run()
        records[0]["driver_source_sha256"] = "f" * 64
        self.not_decided(records, "different commits or driver sources")
        records = every_run()
        records[0]["build"]["commit"] = "f" * 40
        self.not_decided(records, "not built from")

    def test_the_bytes_beside_may_be_absent(self):
        records = every_run()
        del records[0]["figures"][hyp.OTHER_BYTES]
        found = judged(records)
        self.assertEqual(found.outcome, hyp.VALIDATED)
        self.assertEqual((found.runs[0].file_bytes, found.runs[0].other_bytes), (None, None))

    def test_what_is_refused_whole(self):
        records = every_run()
        for given, why in (
            (records + records[:1], "given twice"),
            (records + [record(SINGLE, repetition=1)], "does not have"),
        ):
            with self.assertRaisesRegex(wr.Refused, why):
                judged(given)
        with self.assertRaisesRegex(wr.Refused, "not given"):
            judged(records, change=lambda stated: stated.update({"0" * 64: WRITTEN}))
        calls = record()
        for holder in (calls["cell"], calls):
            call = {"kind": "maintain", "version": 1, "figures": {}}
            holder["phases"] = [*holder["phases"], call]
        with self.assertRaisesRegex(wr.Refused, "maintain"):
            read(calls)


if __name__ == "__main__":
    unittest.main()
