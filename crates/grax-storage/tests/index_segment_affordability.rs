//! A scheduler-run segment decides affordability over the work that remains. Terminal-only work needs
//! only the terminal writes; a segment whose entries fit but whose closing writes do not commits the
//! entries as durable progress and closes in a commit of its own; and when nothing legal fits, the
//! job is untouched and the refusal is typed.
#![cfg(unix)]

mod segment_support;

use grax_core::{CancellationToken, Value};
use grax_storage::IndexReadProduct as _;
use grax_storage::{
    Database, FaultPlan, Generation, IndexId, IndexJobId, IndexState, JobStatus, MemoryConfig,
    SegmentOutcome, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use segment_support::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use SegmentOutcome::{Completed, Progressed};

fn step(db: &Database, job: IndexJobId) -> Result<SegmentOutcome, StorageError> {
    db.run_sized_index_job_segment_for_test(job, 512, &CancellationToken::new())
}

/// Costs of cleaning three large entries by one-entry segments: a progress segment, then the last.
fn costs() -> (u64, u64) {
    let fx = fixture(
        "af-ref",
        WriteLimits::default(),
        big_strings(3),
        Kind::Cleanup,
    );
    for _ in 0..3 {
        fx.db().run_index_job_segment(fx.job, 1).unwrap();
    }
    let log = fx.db().take_segment_log_for_test().unwrap();
    assert!(log[2].1 > log[0].1.max(log[1].1), "{log:?}");
    (log[0].1.max(log[1].1), log[2].1)
}

fn built(tag: &str, lim: WriteLimits, values: Vec<Option<Value>>) -> Fixture {
    fixture(tag, lim, values, Kind::Backfill)
}

fn capped(tag: &str, cap: u64, values: Vec<Option<Value>>) -> Fixture {
    built(tag, limits(DEFAULT_MUTATIONS, cap), values)
}

/// One scheduler-sized segment of `fx`'s job ends as `outcome`.
fn expect(fx: &Fixture, outcome: SegmentOutcome) {
    assert_eq!(step(fx.db(), fx.job).unwrap(), outcome);
}

/// The committed state, watermark and job progress of a pending build.
fn durable_position(fx: &Fixture) -> (IndexState, Option<u64>, Option<u64>) {
    let view = fx.db().snapshot_read().unwrap();
    let catalog = view
        .index_catalog(fx.index.get(), fx.generation.get())
        .unwrap()
        .unwrap();
    let job = view.index_job(fx.job.get()).unwrap().unwrap();
    (catalog.state, catalog.watermark, job.progress)
}

fn finished_rows(values: Vec<Option<Value>>, kind: Kind) -> StoreRows {
    let fx = fixture("af-done", WriteLimits::default(), values, kind);
    finish(fx.db(), fx.job);
    fx.rows()
}

/// A store built by hand, whose index ids the tests here never read.
fn cleanup_fixture(owned: OwnedTemporaryDatabase<Arc<Database>>, job: IndexJobId) -> Fixture {
    let (index, generation) = (IndexId(0), Generation(0));
    Fixture {
        owned,
        job,
        index,
        generation,
    }
}

/// Three large entries being cleaned up under byte limit `cap`; reopened just before the closing
/// commit when `reopen` is set.
fn store(tag: &str, cap: u64, plan: FaultPlan, reopen: bool) -> (Fixture, StoreRows) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let cap_limits = limits(DEFAULT_MUTATIONS, cap);
    let mut state = None;
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create_with_fault_plan_and_config_for_test(
            path,
            plan,
            cap_limits,
            MemoryConfig::default(),
        )?;
        for value in big_strings(3) {
            let mut props = BTreeMap::new();
            props.extend(value.map(|value| (PROP, value)));
            db.create_node(vec![LABEL], props)?;
        }
        let build = db.create_index(LABEL, PROP)?;
        while step(&db, build)? == Progressed {}
        let job = db.drop_index(LABEL, PROP)?;
        for _ in 0..if reopen { 3 } else { 0 } {
            step(&db, job)?;
        }
        state = Some((job, db.store_rows_for_test()?));
        let db = if reopen {
            drop(db);
            Database::open_with_limits(path, cap_limits)?
        } else {
            db
        };
        db.arm_segment_log_for_test(64);
        Ok::<_, StorageError>(Arc::new(db))
    })
    .unwrap();
    let (job, rows) = state.unwrap();
    (cleanup_fixture(owned, job), rows)
}

fn assert_unchanged_after_refusal(fx: &Fixture, job: IndexJobId) {
    let (rows, seq) = (fx.rows(), fx.db().commit_seq().unwrap());
    let error = step(fx.db(), job).unwrap_err();
    assert!(
        matches!(error, StorageError::WriteTooLarge { .. }),
        "{error:?}"
    );
    assert_eq!(fx.rows(), rows);
    assert_eq!(fx.db().commit_seq().unwrap(), seq);
    assert!(fx.db().take_segment_log_for_test().unwrap().is_empty());
    drop(fx.db().begin_write().unwrap());
}

#[test]
fn terminal_only_work_needs_only_the_terminal_writes() {
    for (kind, name) in [(Kind::Cleanup, "clean"), (Kind::Backfill, "build")] {
        let expected = finished_rows(vec![], kind);
        let reference = fixture("af-term-ref", WriteLimits::default(), vec![], kind);
        let (m, b) = logged(&reference, 100);
        for (dimension, exact, below) in [
            (
                "mutations",
                limits(m, DEFAULT_BYTES),
                limits(m - 1, DEFAULT_BYTES),
            ),
            (
                "bytes",
                limits(DEFAULT_MUTATIONS, b),
                limits(DEFAULT_MUTATIONS, b - 1),
            ),
        ] {
            let tag = format!("af-term-{name}-{dimension}");
            let at = fixture(&tag, exact, vec![], kind);
            assert_eq!(step(at.db(), at.job).unwrap(), Completed, "{tag}");
            assert_same_work(&at, &expected, &tag);
            let under = fixture(&format!("{tag}-below"), below, vec![], kind);
            assert_unchanged_after_refusal(&under, under.job);
        }
    }
}

#[test]
fn a_backfill_over_nodes_without_the_property_advances_on_the_watermark_and_job_writes_alone() {
    let values = || vec![None; 5];
    let expected = finished_rows(values(), Kind::Backfill);
    let fx = built("af-skip", limits(2, DEFAULT_BYTES), values());
    let commits = fx.db().commit_seq().unwrap();
    let log = run_to_end(&fx, 512);
    assert_eq!(log.len(), 5);
    assert!(log.iter().all(|s| s.0 == 2), "{log:?}");
    assert_eq!(fx.db().commit_seq().unwrap() - commits, 5);
    assert_eq!(fx.status(), Some(JobStatus::Online));
    assert_same_work(&fx, &expected, "skipped nodes");

    let none = built("af-skip-none", limits(1, DEFAULT_BYTES), values());
    assert_unchanged_after_refusal(&none, none.job);
}

#[test]
fn closing_writes_that_do_not_fit_beside_the_last_entry_commit_in_their_own_commit_and_below_that_nothing_fits(
) {
    let (progress, with_closing) = costs();
    let expected = finished_rows(big_strings(3), Kind::Cleanup);

    let (at, _) = store("af-split-at", with_closing, FaultPlan::new(), false);
    let outcomes: Vec<_> = (0..3).map(|_| step(at.db(), at.job).unwrap()).collect();
    assert_eq!(outcomes, [Progressed, Progressed, Completed]);

    // One byte below it, the last entry commits as progress and the closing writes follow alone.
    let (below, _) = store("af-split", with_closing - 1, FaultPlan::new(), false);
    let db = below.db();
    let commits = db.commit_seq().unwrap();
    for _ in 0..3 {
        assert_eq!(step(db, below.job).unwrap(), Progressed);
    }
    let rows = db.store_rows_for_test().unwrap();
    // Committed: nothing left to clean, progress covers every entry, the catalog row remains.
    assert!(family(&rows, "prop_index").is_empty());
    let [(catalog_key, _)] = family(&rows, "index_catalog") else {
        panic!("the catalog row is kept until the closing commit");
    };
    let (index, generation) = (
        u32::from_be_bytes(catalog_key[0..4].try_into().unwrap()),
        u32::from_be_bytes(catalog_key[4..8].try_into().unwrap()),
    );
    let view = db.snapshot_read().unwrap();
    let catalog = view.index_catalog(index, generation).unwrap().unwrap();
    assert_eq!(
        (catalog.state, catalog.watermark),
        (IndexState::Dropping, Some(3))
    );
    let record = view.index_job(below.job.get()).unwrap().unwrap();
    assert_eq!(
        (record.status, record.progress),
        (JobStatus::Dropping, Some(3))
    );
    drop(view);

    assert_eq!(step(db, below.job).unwrap(), Completed);
    let log = db.take_segment_log_for_test().unwrap();
    assert_eq!(log.len(), 4, "{log:?}");
    assert_eq!(log[2], (6, progress), "{log:?}");
    assert_eq!(log[3].0, 4, "{log:?}");
    assert_eq!(db.commit_seq().unwrap() - commits, 4);
    let rows = db.store_rows_for_test().unwrap();
    assert_rows_match(&rows, &expected, "final rows");

    // An explicit size never splits: with one entry left it is refused at its exact cost.
    let (explicit, _) = store("af-explicit", with_closing - 1, FaultPlan::new(), false);
    for _ in 0..2 {
        step(explicit.db(), explicit.job).unwrap();
    }
    let rows = explicit.db().store_rows_for_test().unwrap();
    let refused = explicit.db().run_index_job_segment(explicit.job, 1);
    assert!(matches!(refused, Err(StorageError::WriteTooLarge { .. })));
    assert_eq!(explicit.db().store_rows_for_test().unwrap(), rows);
    drop(explicit.db().begin_write().unwrap());

    let nothing = fixture(
        "af-nothing",
        limits(DEFAULT_MUTATIONS, progress - 1),
        big_strings(2),
        Kind::Cleanup,
    );
    assert_unchanged_after_refusal(&nothing, nothing.job);
}

#[test]
fn a_reopen_between_the_two_commits_finalizes_without_repeating_any_work() {
    let (_, with_closing) = costs();
    let expected = finished_rows(big_strings(3), Kind::Cleanup);
    let (reopened, saved) = store("af-reopen", with_closing - 1, FaultPlan::new(), true);
    let db = reopened.db();
    assert_eq!(db.store_rows_for_test().unwrap(), saved); // survives the reopen
    assert!(family(&saved, "prop_index").is_empty());
    let seq = db.commit_seq().unwrap();
    assert_eq!(step(db, reopened.job).unwrap(), Completed);
    assert_eq!(db.commit_seq().unwrap(), seq + 1);
    let rows = db.store_rows_for_test().unwrap();
    assert_rows_match(&rows, &expected, "final rows");
}

#[test]
fn a_definite_failure_of_the_closing_commit_leaves_the_progress_commit_and_the_next_call_finishes()
{
    let (_, with_closing) = costs();
    let expected = finished_rows(big_strings(3), Kind::Cleanup);
    let plan = FaultPlan::new();
    let (fx, _) = store("af-fault", with_closing - 1, plan.clone(), false);
    let db = fx.db();
    for _ in 0..3 {
        assert_eq!(step(db, fx.job).unwrap(), Progressed);
    }
    let (rows, seq) = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
    let log = db.take_segment_log_for_test().unwrap();

    plan.arm_next_commit_failure();
    assert!(matches!(step(db, fx.job), Err(StorageError::Io(_))));
    assert_eq!(db.store_rows_for_test().unwrap(), rows); // the failed commit changed nothing
    assert_eq!(db.commit_seq().unwrap(), seq);
    assert!(db.take_segment_log_for_test().unwrap().is_empty());
    drop(db.begin_write().unwrap());

    assert_eq!(step(db, fx.job).unwrap(), Completed);
    assert_eq!(db.take_segment_log_for_test().unwrap().len(), 1);
    assert_eq!(log.len(), 3);
    let after = db.store_rows_for_test().unwrap();
    assert_rows_match(&after, &expected, "final rows");
}

/// The cost of the first explicit segment of `size` nodes or entries on a store with no limit.
fn first_segment(values: Vec<Option<Value>>, size: u64, tag: &str) -> ((u64, u64), Fixture) {
    let fx = built(tag, WriteLimits::default(), values);
    (logged(&fx, size), fx)
}

/// The cost of the first explicit segment of `size` run on `fx`.
fn logged(fx: &Fixture, size: u64) -> (u64, u64) {
    fx.db().run_index_job_segment(fx.job, size).unwrap();
    fx.db().take_segment_log_for_test().unwrap()[0]
}

#[test]
fn an_affordable_prefix_of_skipped_nodes_commits_when_the_next_node_does_not_fit() {
    let values = || vec![None, Some(big_strings(1).remove(0).unwrap())];
    let (skip, twin) = first_segment(values(), 1, "af-prefix-ref");
    twin.db().run_index_job_segment(twin.job, 1).unwrap();
    let entry = twin.db().take_segment_log_for_test().unwrap()[0];
    assert!(
        entry.1 > skip.1,
        "the entry costs more than the skipped node's rows"
    );

    // A limit that holds the skipped node's progress rows and not the entry beyond it.
    let fx = capped("af-prefix", skip.1, values());
    let (before, commits) = (fx.rows(), fx.db().commit_seq().unwrap());
    expect(&fx, Progressed);
    assert_eq!(fx.db().take_segment_log_for_test().unwrap(), [skip]);
    assert_eq!(fx.db().commit_seq().unwrap() - commits, 1);
    assert_ne!(fx.rows(), before);
    assert_eq!(
        durable_position(&fx),
        (IndexState::Building, Some(0), Some(0))
    );
    let (_, one_node) = first_segment(values(), 1, "af-prefix-twin");
    assert_same_work(&fx, &one_node.rows(), "the committed prefix");
    // The entry itself still does not fit: refused typed, nothing changes.
    assert_unchanged_after_refusal(&fx, fx.job);

    let both = capped("af-prefix-both", skip.1.max(entry.1), values());
    expect(&both, Completed);
    assert_same_work(
        &both,
        &finished_rows(values(), Kind::Backfill),
        "one segment",
    );

    // The failure rows beyond the prefix do not fit either: the prefix commits, the failure is refused.
    let failing = capped(
        "af-prefix-fail",
        skip.1,
        vec![None, Some(Value::Map(Default::default()))],
    );
    expect(&failing, Progressed);
    assert_eq!(failing.db().take_segment_log_for_test().unwrap(), [skip]);
    assert_eq!(failing.status(), Some(JobStatus::Building));
    assert_unchanged_after_refusal(&failing, failing.job);

    let none = capped("af-prefix-none", skip.1 - 1, values());
    assert_unchanged_after_refusal(&none, none.job);
}

#[test]
fn a_run_of_skipped_nodes_stops_before_the_watermark_outgrows_the_limit() {
    let values = || vec![None; 200];
    // Node 127 is the last whose watermark is one byte wide.
    let (narrow, twin) = first_segment(values(), 128, "af-wide-ref");
    let fx = capped("af-wide", narrow.1, values());
    expect(&fx, Progressed);
    assert_eq!(fx.db().take_segment_log_for_test().unwrap(), [narrow]);
    assert_same_work(&fx, &twin.rows(), "stopped at the last affordable node");
    // The position is durable in both rows: the next call resumes after node 127.
    assert_eq!(
        durable_position(&fx),
        (IndexState::Building, Some(127), Some(127))
    );
    // The next node's progress rows are one byte wider in each of two rows: nothing fits.
    assert_unchanged_after_refusal(&fx, fx.job);
}

/// Boolean entries and a retained error, being cleaned up after a failed build.
fn failed_generation(tag: &str, cap: WriteLimits, booleans: &[bool]) -> Fixture {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut job = None;
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for value in booleans
            .iter()
            .map(|b| Value::Bool(*b))
            .chain([Value::Str("x".repeat(2048))])
        {
            db.create_node(vec![LABEL], BTreeMap::from([(PROP, value)]))?;
        }
        let build = db.create_index(LABEL, PROP)?;
        finish(&db, build);
        job = db.reclaim_failed_generations()?.into_iter().next();
        // Only progress rows keep the retained error: it is made long enough that one entry with
        // them can outweigh two entries, each written with its value's count, and the closing rows.
        let view = db.snapshot_read()?;
        let mut row = view
            .index_catalog(0, 0)?
            .expect("the failed generation's row");
        drop(view);
        row.error = row.error.map(|error| error + &" ".repeat(24));
        let write = db.begin_write()?;
        write.set_index_catalog(IndexId(0), Generation(0), &row)?;
        write.commit()?;
        drop(db);
        Database::open_with_limits(path, cap).map(|db| {
            db.arm_segment_log_for_test(64);
            Arc::new(db)
        })
    })
    .unwrap();
    cleanup_fixture(owned, job.unwrap())
}

/// Finishing in one commit is the only legal segment at the exact cost of the whole cleanup,
/// however the entries share values: progress rows keep the catalog row's error.
#[test]
fn a_failed_generation_finishes_in_one_commit_when_all_its_entries_and_the_closing_writes_fit() {
    for (shape, booleans, single_entry_route_exceeds) in [
        ("distinct", &[true, false][..], true),
        ("identical", &[true, true][..], true),
        ("identical-three", &[true, true, true][..], false),
        ("mixed", &[true, true, false, false][..], false),
    ] {
        let n = booleans.len() as u64;
        let done = failed_generation("af-failed-ref", WriteLimits::default(), booleans);
        let whole = logged(&done, n);
        assert_eq!(done.status(), Some(JobStatus::Removed), "{shape}");
        let one_fx = failed_generation("af-failed-one", WriteLimits::default(), booleans);
        let one = logged(&one_fx, 1);
        if single_entry_route_exceeds {
            // Not vacuous: one entry with its progress rows needs more than the whole cleanup.
            assert!(one.1 > whole.1, "{shape}: {one:?} vs {whole:?}");
        }

        let fx = failed_generation(
            &format!("af-failed-{shape}"),
            limits(whole.0, whole.1),
            booleans,
        );
        expect(&fx, Completed);
        assert_eq!(fx.db().take_segment_log_for_test().unwrap(), [whole]);
        assert_same_work(&fx, &done.rows(), shape);

        let below = failed_generation(
            &format!("af-failed-below-{shape}"),
            limits(DEFAULT_MUTATIONS, whole.1 - 1),
            booleans,
        );
        if one.1 > whole.1 - 1 {
            assert_unchanged_after_refusal(&below, below.job);
        } else {
            // A smaller legal segment exists: the cleanup still completes.
            let mut guard = 0;
            while step(below.db(), below.job).unwrap() == Progressed {
                guard += 1;
                assert!(guard < 10, "{shape}");
            }
            assert_same_work(&below, &done.rows(), shape);
        }
    }
}

#[test]
fn a_backfill_of_repeated_values_completes_at_the_exact_cost_of_its_whole_run() {
    let values = || vec![Some(Value::Str("x".repeat(300))); 3];
    let (whole, done) = first_segment(values(), 3, "af-same-ref");
    let (one, _) = first_segment(values(), 1, "af-same-one");
    assert!(one.1 < whole.1, "{one:?} vs {whole:?}");

    // At the cost of one entry and at the whole run's cost the build finishes.
    for (tag, cap) in [("one", one.1), ("whole", whole.1)] {
        let fx = capped(&format!("af-same-{tag}"), cap, values());
        let mut segments = 0;
        while step(fx.db(), fx.job).unwrap() == Progressed {
            segments += 1;
            assert!(segments < 5, "{tag}");
        }
        assert_same_work(&fx, &done.rows(), tag);
    }
}

/// A pending build whose job carries a 1000-byte error, which progress rows keep and a failure replaces.
fn long_error_build(tag: &str, cap: WriteLimits, values: Vec<Option<Value>>) -> Fixture {
    fixture_with_job_error(tag, cap, values, Kind::Backfill, Some("e".repeat(1000)))
}

#[test]
fn a_failure_that_fits_is_reached_when_no_progress_before_it_does() {
    let unencodable = || Some(Value::Map(Default::default()));
    for (shape, values) in [
        ("skipped", vec![None, None, unencodable()]),
        ("entry", vec![Some(Value::Bool(true)), unencodable()]),
        (
            "entry-skip",
            vec![Some(Value::Bool(true)), None, unencodable()],
        ),
    ] {
        let size = values.len() as u64;
        let reference = long_error_build(
            &format!("af-lerr-ref-{shape}"),
            WriteLimits::default(),
            values.clone(),
        );
        let whole = logged(&reference, size);
        assert_eq!(reference.status(), Some(JobStatus::Failed), "{shape}");
        let progress = long_error_build(
            &format!("af-lerr-one-{shape}"),
            WriteLimits::default(),
            values.clone(),
        );
        let one = logged(&progress, 1);
        // Not vacuous: recording the first node's progress costs more than the failed run.
        assert!(one.1 > whole.1, "{shape}: {one:?} vs {whole:?}");

        // Both exact limits at once: the count and the bytes each derive a one-node scan.
        let fx = long_error_build(
            &format!("af-lerr-{shape}"),
            limits(whole.0, whole.1),
            values.clone(),
        );
        let commits = fx.db().commit_seq().unwrap();
        expect(&fx, Completed);
        assert_eq!(fx.db().take_segment_log_for_test().unwrap(), [whole]);
        assert_eq!(fx.db().commit_seq().unwrap() - commits, 1);
        assert_eq!(fx.status(), Some(JobStatus::Failed));
        assert_same_work(&fx, &reference.rows(), shape);

        for (dimension, below) in [
            ("mutations", limits(whole.0 - 1, whole.1)),
            ("bytes", limits(whole.0, whole.1 - 1)),
        ] {
            let tag = format!("af-lerr-below-{dimension}-{shape}");
            let fx = long_error_build(&tag, below, values.clone());
            assert_unchanged_after_refusal(&fx, fx.job);
        }
    }
}

#[test]
fn looking_past_the_derived_size_releases_each_used_up_chunk() {
    // Two mutations derive a one-node scan; the 1000-byte job error makes every progress commit
    // too large, so the segment keeps looking, one chunk at a time, until the nodes run out.
    let fx = long_error_build("af-staged", limits(2, 500), vec![None; 60]);
    Database::take_staged_nodes_peak_for_test();
    Database::arm_staging_log_for_test(64, None);
    assert_unchanged_after_refusal(&fx, fx.job);
    assert_eq!(Database::take_staged_nodes_peak_for_test(), 1);
    // Every chunk was reserved on its own: the figure never accumulated across chunks.
    let log = Database::take_staging_log_for_test().unwrap();
    assert!(log.len() > 1 && log.iter().all(|&entry| entry == ("nodes", 8)));
    assert_eq!(
        fx.db()
            .governor()
            .in_use_by(grax_core::MemoryOwner::JobStaging),
        0
    );
}
