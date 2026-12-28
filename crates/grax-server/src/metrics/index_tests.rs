//! The index families: each agrees with the catalog and job records it is read from, and a figure
//! that cannot be had is unavailable rather than zero.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use grax_core::{LabelId, PropKeyId, Value};
use grax_storage::{
    CleanupBacklog, Database as StorageDatabase, GenerationCounts, IndexJobId, IndexSummary,
    IndexSummaryUnavailable, JobCounts, SegmentOutcome, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::catalogue::Group;
use super::registry::Registry;
use super::sampler::{publish_index, sample};

const AGE: PropKeyId = PropKeyId(1);
const GENERATIONS: &str = "store_index_cleanup_backlog_generations";
const ENTRIES: &str = "store_index_cleanup_backlog_entries";

fn store(tag: &str) -> OwnedTemporaryDatabase<StorageDatabase> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| StorageDatabase::create(path)).unwrap()
}

/// The series of the index families, to their values.
fn index_lines(text: &str) -> BTreeMap<String, u64> {
    text.lines()
        .filter(|line| line.starts_with("store_index_"))
        .map(|line| {
            let (series, value) = line.rsplit_once(' ').unwrap();
            (series.to_owned(), value.parse().unwrap())
        })
        .collect()
}

fn sampled(db: &StorageDatabase) -> BTreeMap<String, u64> {
    let registry = Registry::new();
    let began = Instant::now();
    sample(&registry, db, Group::Index, began);
    index_lines(&registry.render(began))
}

/// Every series of the index families, those not named in `of` being zero.
fn counts(of: &[(&str, u64)]) -> BTreeMap<String, u64> {
    let mut wanted = BTreeMap::new();
    for state in ["building", "online", "failed", "dropping"] {
        wanted.insert(format!("store_index_generations{{state=\"{state}\"}}"), 0);
    }
    for kind in ["create", "drop"] {
        for status in [
            "building",
            "online",
            "failed",
            "cancelled",
            "dropping",
            "removed",
        ] {
            let series = format!("store_index_jobs{{kind=\"{kind}\",status=\"{status}\"}}");
            wanted.insert(series, 0);
        }
    }
    for rows in ["catalog", "count", "job"] {
        wanted.insert(format!("store_index_unreadable_rows{{rows=\"{rows}\"}}"), 0);
    }
    wanted.insert(GENERATIONS.to_owned(), 0);
    wanted.insert(ENTRIES.to_owned(), 0);
    for (series, value) in of {
        let old = wanted.insert((*series).to_owned(), *value);
        assert!(old.is_some(), "no such series: {series}");
    }
    wanted
}

fn node(db: &StorageDatabase, label: LabelId, value: Value) {
    db.create_node(vec![label], BTreeMap::from([(AGE, value)]))
        .unwrap();
}

fn run_to_end(db: &StorageDatabase, job: IndexJobId) {
    while db.run_index_job_segment(job, 100).unwrap() == SegmentOutcome::Progressed {}
}

#[test]
fn the_families_follow_an_index_through_create_drop_and_cleanup() {
    let owned = store("metrics-index-drop");
    let db = owned.handle();
    assert_eq!(sampled(db), counts(&[]));
    let label = LabelId(1);
    for age in 0..3 {
        node(db, label, Value::Int(age));
    }

    let create = db.create_index(label, AGE).unwrap();
    assert_eq!(
        sampled(db),
        counts(&[
            ("store_index_generations{state=\"building\"}", 1),
            ("store_index_jobs{kind=\"create\",status=\"building\"}", 1),
        ])
    );
    run_to_end(db, create);
    assert_eq!(
        sampled(db),
        counts(&[
            ("store_index_generations{state=\"online\"}", 1),
            ("store_index_jobs{kind=\"create\",status=\"online\"}", 1),
        ])
    );
    let drop = db.drop_index(label, AGE).unwrap();
    assert_eq!(
        sampled(db),
        counts(&[
            ("store_index_generations{state=\"dropping\"}", 1),
            ("store_index_jobs{kind=\"create\",status=\"online\"}", 1),
            ("store_index_jobs{kind=\"drop\",status=\"dropping\"}", 1),
            (GENERATIONS, 1),
            (ENTRIES, 3),
        ])
    );
    run_to_end(db, drop);
    assert_eq!(
        sampled(db),
        counts(&[
            ("store_index_jobs{kind=\"create\",status=\"online\"}", 1),
            ("store_index_jobs{kind=\"drop\",status=\"removed\"}", 1),
        ])
    );
    owned.close().unwrap();
}

#[test]
fn a_failed_build_shows_as_backlog_until_it_is_removed() {
    let owned = store("metrics-index-failed");
    let db = owned.handle();
    let label = LabelId(1);
    node(db, label, Value::Int(1));
    node(db, label, Value::Int(2));
    node(db, label, Value::Map(Default::default()));
    run_to_end(db, db.create_index(label, AGE).unwrap());
    assert_eq!(
        sampled(db),
        counts(&[
            ("store_index_generations{state=\"failed\"}", 1),
            ("store_index_jobs{kind=\"create\",status=\"failed\"}", 1),
            (GENERATIONS, 1),
            (ENTRIES, 2),
        ])
    );
    run_to_end(db, db.reclaim_failed_generations().unwrap()[0]);
    assert_eq!(
        sampled(db),
        counts(&[
            ("store_index_jobs{kind=\"create\",status=\"failed\"}", 1),
            ("store_index_jobs{kind=\"drop\",status=\"removed\"}", 1),
        ])
    );
    owned.close().unwrap();
}

#[test]
fn many_indexes_add_no_series() {
    let owned = store("metrics-index-many");
    let db = owned.handle();
    let series = |db: &StorageDatabase| sampled(db).into_keys().collect::<BTreeSet<_>>();
    let before = series(db);
    for label in 1..=40 {
        db.create_index(LabelId(label), AGE).unwrap();
    }
    assert_eq!(
        sampled(db)["store_index_generations{state=\"building\"}"],
        40
    );
    assert_eq!(series(db), before);
    owned.close().unwrap();
}

/// A summary with every figure known and zero.
fn whole() -> IndexSummary {
    IndexSummary {
        commit_seq: 1,
        generations: Some(GenerationCounts::default()),
        jobs: Some(JobCounts::default()),
        backlog: Some(CleanupBacklog::default()),
        unreadable_catalog_rows: 0,
        unreadable_job_rows: 0,
        unreadable_count_rows: 0,
    }
}

fn published(summary: Result<IndexSummary, IndexSummaryUnavailable>) -> String {
    let registry = Registry::new();
    let began = Instant::now();
    publish_index(&registry, summary, began);
    registry.render(began)
}

fn unavailable(metric: &str, series: &str, reason: &str) -> String {
    format!(
        "store_metric_unavailable{{metric=\"{metric}\",series=\"{series}\",reason=\"{reason}\"}} 1\n"
    )
}

#[test]
fn a_figure_an_unreadable_row_could_change_is_unavailable() {
    let shown = published(Ok(IndexSummary {
        generations: None,
        backlog: None,
        unreadable_catalog_rows: 2,
        ..whole()
    }));
    let found = index_lines(&shown);
    assert_eq!(found["store_index_unreadable_rows{rows=\"catalog\"}"], 2);
    // The jobs are still whole.
    assert_eq!(
        found["store_index_jobs{kind=\"create\",status=\"online\"}"],
        0
    );
    assert!(!found.keys().any(|series| series.contains("generations")));
    assert!(!found.contains_key(ENTRIES));
    for (metric, series) in [
        ("store_index_generations", "state=online"),
        (GENERATIONS, ""),
        (ENTRIES, ""),
    ] {
        let line = unavailable(metric, series, "unreadable_rows");
        assert!(shown.contains(&line), "{line}{shown}");
    }

    let shown = published(Ok(IndexSummary {
        jobs: None,
        unreadable_job_rows: 1,
        ..whole()
    }));
    let found = index_lines(&shown);
    assert!(!found.keys().any(|series| series.contains("_jobs{")));
    assert_eq!(found[GENERATIONS], 0);
    assert_eq!(found["store_index_unreadable_rows{rows=\"job\"}"], 1);
    assert_eq!(found["store_index_unreadable_rows{rows=\"count\"}"], 0);
    let line = unavailable(
        "store_index_jobs",
        "kind=drop,status=removed",
        "unreadable_rows",
    );
    assert!(shown.contains(&line), "{shown}");
}

#[test]
fn an_unreadable_entry_count_withholds_only_the_backlog() {
    let shown = published(Ok(IndexSummary {
        backlog: None,
        unreadable_count_rows: 3,
        ..whole()
    }));
    let found = index_lines(&shown);
    assert_eq!(found["store_index_unreadable_rows{rows=\"count\"}"], 3);
    assert_eq!(found["store_index_unreadable_rows{rows=\"job\"}"], 0);
    assert_eq!(found["store_index_generations{state=\"online\"}"], 0);
    assert!(!found.contains_key(GENERATIONS) && !found.contains_key(ENTRIES));
}

#[test]
fn no_summary_gives_no_value_and_keeps_the_age_of_the_last_one() {
    for (error, reason) in [
        (
            IndexSummaryUnavailable::RowBudget { budget: 1 },
            "row_budget",
        ),
        (
            IndexSummaryUnavailable::Read(StorageError::Busy {
                reason: "planted".to_owned(),
            }),
            "busy",
        ),
        (
            IndexSummaryUnavailable::Read(StorageError::Corrupt("planted".to_owned())),
            "read_failed",
        ),
    ] {
        let registry = Registry::new();
        let began = Instant::now();
        publish_index(&registry, Ok(whole()), began);
        let later = began + Duration::from_secs(30);
        publish_index(&registry, Err(error), later);
        let shown = registry.render(later);
        assert!(index_lines(&shown).is_empty(), "{shown}");
        let line = unavailable(ENTRIES, "", reason);
        assert!(shown.contains(&line), "{line}{shown}");
        let age = "store_sample_age_seconds{group=\"index\"} 30.000\n";
        assert!(shown.contains(age), "{shown}");
    }
}
