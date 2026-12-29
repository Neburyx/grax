//! The process, recovery and health figures, and the check that every signal wanted of the store
//! is published or listed as a gap.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::Request;
use grax::log::{LogConfig, LogSink};
use grax::{Database, StorageHealthState};
use grax_core::MemoryGovernor;
use grax_query::QueryThreads;
use grax_storage::{
    Availability, Database as StorageDatabase, FaultPlan, Figure, FigureAnswer, FigureProperty,
    MeasurementAvailability, MemoryAccounting, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use http_body_util::BodyExt;
use tower::ServiceExt;

use super::catalogue::{Group, UNIMPLEMENTED};
use super::registry::{Reading, Reason, Registry};
use super::sampler::{publish_engine, publish_recovery, sample, snapshot_age};
use crate::host_log::LogCounts;
use crate::readiness::{plant_poll_hook, ReadinessSnapshot};
use crate::{router, ExecutionService, ServerConfig};

fn store(tag: &str, plan: &FaultPlan) -> OwnedTemporaryDatabase<StorageDatabase> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        StorageDatabase::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap()
}

async fn service(
    tag: &str,
) -> (
    OwnedTemporaryDatabase<Database>,
    std::sync::Arc<ExecutionService>,
) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let service =
        ExecutionService::start(database.handle().clone(), ServerConfig::default()).unwrap();
    service.first_observation().await;
    (database, service)
}

/// Every sample line of the exposition: series to value.
fn lines(text: &str) -> BTreeMap<String, String> {
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| {
            let (series, value) = line.rsplit_once(' ').unwrap();
            (series.to_owned(), value.to_owned())
        })
        .collect()
}

fn rendered(registry: &Registry, now: Instant) -> BTreeMap<String, String> {
    lines(&registry.render(now))
}

fn answered(
    registry: &Registry,
    readiness: &ReadinessSnapshot,
    now: Instant,
) -> BTreeMap<String, String> {
    lines(&registry.render_with(now, Some(readiness)))
}

async fn scrape(service: &std::sync::Arc<ExecutionService>) -> BTreeMap<String, String> {
    let request = Request::get("/metrics")
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let app = router(service.clone(), grax_wire::MIN_RESPONSE_BYTES);
    let body = app.oneshot(request).await.unwrap().into_body();
    let bytes = body.collect().await.unwrap().to_bytes();
    lines(std::str::from_utf8(&bytes).unwrap())
}

fn unavailable(metric: &str, series: &str, reason: &str) -> String {
    format!(
        "store_metric_unavailable{{metric=\"{metric}\",series=\"{series}\",reason=\"{reason}\"}}"
    )
}

fn number(shown: &BTreeMap<String, String>, series: &str) -> f64 {
    let value = shown.get(series).unwrap_or_else(|| panic!("no {series}"));
    value.parse().unwrap()
}

#[test]
fn open_reads_show_their_count_their_limit_and_the_age_of_the_oldest() {
    let owned = store("process-reads", &FaultPlan::new());
    let storage = owned.handle();
    let registry = Registry::new();
    sample(&registry, storage, Group::Process, Instant::now());
    let idle = rendered(&registry, Instant::now());
    assert_eq!(idle["store_open_reads"], "0");
    assert_eq!(idle["store_oldest_read_age_seconds"], "0.000");

    let oldest = storage.begin_read().unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let newest = storage.begin_read().unwrap();
    sample(&registry, storage, Group::Process, Instant::now());
    let shown = rendered(&registry, Instant::now());
    assert_eq!(shown["store_open_reads"], "2");
    let limit = storage.max_open_read_txns();
    assert_ne!(limit, 2);
    assert_eq!(shown["store_open_reads_max"], limit.to_string());
    let age = number(&shown, "store_oldest_read_age_seconds");
    assert!((0.2..20.0).contains(&age), "{age}");
    drop((oldest, newest));
}

#[test]
fn the_oldest_snapshot_age_is_derived_only_from_two_figures_that_were_read() {
    let read = |value: u64| -> Figure<u64> { Ok(Availability::Available(value)) };
    let lost = || -> Figure<u64> { Err(StorageError::Io("injected".to_owned())) };
    let failed = Reading::Unavailable(Reason::ReadFailed);
    let now = Some(5000);
    assert_eq!(
        snapshot_age(&read(2), &read(4000), now),
        Reading::Value(1000)
    );
    assert_eq!(snapshot_age(&read(0), &read(4000), now), Reading::Value(0));
    assert_eq!(snapshot_age(&read(1), &read(0), now), Reading::Value(0));
    // A failed input is looked at before either zero.
    assert_eq!(snapshot_age(&lost(), &read(0), now), failed);
    assert_eq!(snapshot_age(&read(0), &lost(), now), failed);
    assert_eq!(snapshot_age(&read(1), &read(5001), now), failed);
    assert_eq!(snapshot_age(&read(1), &read(4000), None), failed);
    assert_eq!(
        snapshot_age(&Ok(Availability::NotExposed("gap")), &read(1), now),
        Reading::Unavailable(Reason::UnsupportedPlatform)
    );
}

#[test]
fn the_engine_read_gives_the_snapshot_age_and_no_reclaimable_estimate_from_one_sum() {
    let plan = FaultPlan::new();
    let owned = store("process-engine", &plan);
    plan.arm_figure_answer(FigureProperty::SnapshotCount, 0, FigureAnswer::Bytes(1));
    plan.arm_figure_answer(
        FigureProperty::OldestSnapshotTime,
        0,
        FigureAnswer::Bytes(1000),
    );
    let registry = Registry::new();
    let shown = |plan_name: &str| {
        sample(&registry, owned.handle(), Group::Engine, Instant::now());
        let shown = rendered(&registry, Instant::now());
        assert!(!shown.is_empty(), "{plan_name}");
        shown
    };
    let planted = shown("old snapshot");
    assert!(number(&planted, "store_oldest_snapshot_age_seconds") > 1e9);

    let gone = unavailable("store_reclaimable_bytes_estimate", "", "read_failed");
    for property in [FigureProperty::LiveData, FigureProperty::TableFiles] {
        let plan = FaultPlan::new();
        let owned = store("process-reclaimable", &plan);
        for family in 0..25 {
            plan.arm_figure_answer(property, family, FigureAnswer::Missing);
        }
        let registry = Registry::new();
        sample(&registry, owned.handle(), Group::Engine, Instant::now());
        let shown = rendered(&registry, Instant::now());
        assert!(shown.contains_key(&gone), "{property:?}");
        assert!(!shown.contains_key("store_reclaimable_bytes_estimate"));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn the_resident_figures_are_the_process_s_own() {
    let owned = store("process-resident", &FaultPlan::new());
    // Sets the peak well above the current size. Above glibc's largest mmap threshold, so dropping
    // the buffer returns it to the kernel.
    drop(std::hint::black_box(vec![1u8; 64 << 20]));
    let registry = Registry::new();
    sample(&registry, owned.handle(), Group::Process, Instant::now());
    let shown = rendered(&registry, Instant::now());
    let Ok(Availability::Available(now)) = grax_storage::resident_size() else {
        panic!("no resident size");
    };
    let resident = number(&shown, "store_process_resident_bytes");
    let peak = number(&shown, "store_process_resident_peak_bytes");
    // Other tests share the process.
    assert!(resident > now as f64 / 4.0 && resident < now as f64 * 4.0);
    assert!(peak >= resident + f64::from(32 << 20), "{peak} {resident}");
}

#[test]
fn recovery_shows_what_the_open_reported_and_nothing_without_a_report() {
    let registry = Registry::new();
    let gap = unavailable("store_recovery_open_seconds", "", "not_sampled");
    assert!(rendered(&registry, Instant::now()).contains_key(&gap));

    let elapsed = Duration::from_millis(1500);
    publish_recovery(&registry, elapsed, MeasurementAvailability::Available(77));
    let shown = rendered(&registry, Instant::now());
    assert_eq!(shown["store_recovery_open_seconds"], "1.500");
    assert_eq!(shown["store_recovery_log_bytes_before_open"], "77");

    publish_recovery(&registry, elapsed, MeasurementAvailability::Unavailable);
    let shown = rendered(&registry, Instant::now());
    assert_eq!(shown["store_recovery_open_seconds"], "1.500");
    let lost = unavailable("store_recovery_log_bytes_before_open", "", "read_failed");
    assert!(shown.contains_key(&lost));
}

const STATES: [(StorageHealthState, &str); 5] = [
    (StorageHealthState::Healthy, "healthy"),
    (StorageHealthState::Stalled, "stalled"),
    (StorageHealthState::Unknown, "unknown"),
    (StorageHealthState::WriteUnavailable, "write_unavailable"),
    (StorageHealthState::Failed, "failed"),
];

fn state_series(state: &str) -> String {
    format!("store_health_state{{state=\"{state}\"}}")
}

/// The states shown as 1; every state has a value.
fn set_states(shown: &BTreeMap<String, String>) -> Vec<&'static str> {
    STATES
        .iter()
        .filter(|(_, state)| shown[&state_series(state)] == "1")
        .map(|(_, state)| *state)
        .collect()
}

#[tokio::test]
async fn health_is_the_evaluated_state_and_is_as_old_as_the_poll() {
    let (_database, service) = service("health-states").await;
    let real = service.readiness();
    let began = Instant::now();
    for (position, (health, name)) in STATES.into_iter().enumerate() {
        let mut snapshot = real.clone();
        snapshot.evaluation.assessment.health = health;
        let mut last = snapshot.last_reading.unwrap();
        // Not the one to show.
        last.health = STATES[(position + 1) % STATES.len()].0;
        last.background_errors = Some(9);
        last.observed_at = began;
        snapshot.last_reading = Some(last);
        let registry = Registry::new();
        let shown = answered(&registry, &snapshot, began + Duration::from_secs(3));
        assert_eq!(set_states(&shown), [name]);
        assert_eq!(shown["store_background_errors"], "9");
        assert_eq!(shown["store_sample_age_seconds{group=\"health\"}"], "3.000");

        last.background_errors = None;
        snapshot.last_reading = Some(last);
        let shown = answered(&registry, &snapshot, began);
        assert_eq!(set_states(&shown), [name]);
        let lost = unavailable("store_background_errors", "", "read_failed");
        assert!(shown.contains_key(&lost));
    }

    // Two answers, one registry: each exposition is its own answer's, and none is kept.
    let answer = |health, errors, ago| {
        let mut snapshot = real.clone();
        snapshot.evaluation.assessment.health = health;
        let last = snapshot.last_reading.as_mut().unwrap();
        last.background_errors = Some(errors);
        last.observed_at = began - Duration::from_secs(ago);
        snapshot
    };
    let registry = Registry::new();
    let age = "store_sample_age_seconds{group=\"health\"}";
    for (health, name, errors, ago) in [
        (StorageHealthState::Stalled, "stalled", 4, 2),
        (StorageHealthState::Failed, "failed", 7, 8),
        (StorageHealthState::Stalled, "stalled", 4, 2),
    ] {
        let shown = answered(&registry, &answer(health, errors, ago), began);
        assert_eq!(set_states(&shown), [name]);
        assert_eq!(shown["store_background_errors"], errors.to_string());
        assert_eq!(shown[age], format!("{ago}.000"));
    }

    let mut unpolled = real.clone();
    unpolled.last_reading = None;
    let shown = answered(&registry, &unpolled, began);
    let gap = unavailable("store_health_state", "state=healthy", "not_sampled");
    assert!(shown.contains_key(&gap));
    assert!(!shown.contains_key(age));
    crate::shutdown(service).await.unwrap();
}

#[tokio::test]
async fn when_the_polls_hang_a_scrape_answers_unknown_and_keeps_the_last_count() {
    let (release, held) = mpsc::channel::<()>();
    let mut polls = 0;
    plant_poll_hook(
        move || {
            polls += 1;
            if polls > 1 {
                let _ = held.recv();
            }
        },
        Duration::from_secs(5),
    );
    let (_database, service) = service("health-hung").await;
    assert_eq!(set_states(&scrape(&service).await), ["healthy"]);

    let deadline = Instant::now() + Duration::from_secs(30);
    let shown = loop {
        let shown = scrape(&service).await;
        if set_states(&shown) == ["unknown"] {
            break shown;
        }
        assert!(Instant::now() < deadline, "{shown:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(shown["store_background_errors"], "0");
    assert!(number(&shown, "store_sample_age_seconds{group=\"health\"}") >= 5.0);
    drop(release);
    crate::shutdown(service).await.unwrap();
}

#[test]
fn each_memory_pressure_bound_shows_as_raised_on_its_own() {
    let owned = store("pressure-bounds", &FaultPlan::new());
    let storage = owned.handle();
    let bounds = ["governed", "write_buffers", "cache", "pinned"];
    let series = |bound| format!("store_memory_pressure_raised{{bound=\"{bound}\"}}");
    let shown = |accounting: Result<MemoryAccounting, StorageError>| {
        let registry = Registry::new();
        let signals = storage.store_signals();
        publish_engine(&registry, Instant::now(), &signals, &accounting, storage);
        rendered(&registry, Instant::now())
    };
    let raisers: [fn(&mut MemoryAccounting); 4] = [
        |found| found.governor_in_use = found.governor_ceiling,
        |found| {
            let buffers = &mut found.engine.write_buffers;
            buffers.usage = buffers.configured_limit + 1;
        },
        |found| {
            let cache = &mut found.engine.shared_cache;
            cache.usage = cache.configured_capacity + 1;
        },
        |found| {
            let cache = &mut found.engine.shared_cache;
            cache.pinned_usage = cache.configured_capacity;
        },
    ];
    for (raised, raise) in bounds.iter().zip(raisers) {
        let mut accounting = storage.memory_accounting().unwrap();
        raise(&mut accounting);
        let shown = shown(Ok(accounting));
        for bound in bounds {
            let wanted = if bound == *raised { "1" } else { "0" };
            assert_eq!(shown[&series(bound)], wanted, "{raised}: {bound}");
        }
    }
    let shown = shown(Err(StorageError::Io("injected".to_owned())));
    let lost = unavailable("store_memory_pressure_raised", "bound=cache", "read_failed");
    assert!(shown.contains_key(&lost));
    assert!(!shown.contains_key(&series("cache")));
}

#[test]
fn the_log_s_dropped_records_are_read_at_each_render() {
    struct Held(mpsc::Receiver<()>);
    impl std::io::Write for Held {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let _ = self.0.recv();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let (release, held) = mpsc::channel();
    let config = LogConfig {
        channel_capacity: 1,
        max_log_event_bytes: 64,
    };
    let governor = MemoryGovernor::new(64 * 1024 * 1024);
    let sink = LogSink::with_writer(&governor, config, Held(held)).unwrap();
    // Dropped before the sink, which joins the thread this holds.
    let release = release;
    let registry = Registry::new();
    let series = "store_log_records_dropped_total";
    let gap = unavailable(series, "", "not_sampled");
    assert!(rendered(&registry, Instant::now()).contains_key(&gap));

    let counts = LogCounts {
        dropped: sink.dropped_events(),
        ..Default::default()
    };
    let lost = counts.lost.clone();
    let _ = registry.log.set(counts);
    assert_eq!(rendered(&registry, Instant::now())[series], "0");
    let failures = "store_log_write_failures_total";
    assert_eq!(rendered(&registry, Instant::now())[failures], "0");
    lost.add();
    assert_eq!(rendered(&registry, Instant::now())[failures], "1");
    let mut writer = sink.writer();
    for _ in 0..10 {
        std::io::Write::write_all(&mut writer, b"event").unwrap();
    }
    assert!(sink.dropped() >= 8);
    let shown = rendered(&registry, Instant::now());
    assert_eq!(shown[series], sink.dropped().to_string());
    drop((release, writer));
}

/// One row for each signal wanted of the store: the series that carry it, each written whole, or
/// the gap it is listed as, after `gap:`. A memory class has its bound, use and high water.
const WANTED: &[(&str, &[&str])] = &[
    ("compaction backlog", &["store_compaction_pending_bytes"]),
    ("running compactions", &["store_compactions_running"]),
    ("running flushes", &["store_flushes_running"]),
    ("flush count", &["store_keyspace_flushes_total"]),
    ("recovery flush count", &["gap:recovery_flush_count"]),
    ("write stopped", &["store_write_stopped"]),
    (
        "delayed write rate",
        &["store_write_delay_rate_bytes_per_second"],
    ),
    (
        "stall count, which also stands for stall time",
        &[
            "store_write_stalls_total{kind=\"delay\"}",
            "store_write_stalls_total{kind=\"stop\"}",
        ],
    ),
    (
        "files by level",
        &[
            "store_level_files{level=\"0\"}",
            "store_level_files{level=\"1\"}",
            "store_level_files{level=\"2\"}",
            "store_level_files{level=\"3\"}",
            "store_level_files{level=\"4\"}",
            "store_level_files{level=\"5\"}",
            "store_level_files{level=\"6\"}",
            "store_level0_files_largest_keyspace",
        ],
    ),
    (
        "memtables",
        &[
            "store_memtable_active_bytes",
            "store_memtable_unflushed_bytes",
            "store_memtable_retained_bytes",
        ],
    ),
    ("estimated entries", &["store_entries_estimate"]),
    ("estimated live data", &["store_live_data_bytes_estimate"]),
    (
        "block cache usage and pinned",
        &[
            "store_memory_used_bytes{class=\"shared_cache\"}",
            "store_memory_used_bytes{class=\"pinned_cache_pressure\"}",
        ],
    ),
    (
        "table file sizes",
        &["store_live_table_bytes", "store_held_table_bytes"],
    ),
    (
        "reclaimable estimate",
        &["store_reclaimable_bytes_estimate"],
    ),
    (
        "engine snapshots",
        &["store_snapshots", "store_oldest_snapshot_timestamp_seconds"],
    ),
    (
        "oldest snapshot age",
        &["store_oldest_snapshot_age_seconds"],
    ),
    (
        "open reads",
        &["store_open_reads", "store_oldest_read_age_seconds"],
    ),
    ("maximum open reads", &["store_open_reads_max"]),
    ("background errors", &["store_background_errors"]),
    (
        "background failure state",
        &[
            "store_health_state{state=\"healthy\"}",
            "store_health_state{state=\"stalled\"}",
            "store_health_state{state=\"unknown\"}",
            "store_health_state{state=\"write_unavailable\"}",
            "store_health_state{state=\"failed\"}",
        ],
    ),
    ("log bytes", &["store_wal_bytes"]),
    (
        "physical bytes and file count",
        &["store_physical_bytes", "store_sst_count"],
    ),
    ("disk headroom", &["store_disk_free_bytes"]),
    ("stored bytes", &["store_stored_bytes"]),
    (
        "resident memory and its peak",
        &[
            "store_process_resident_bytes",
            "store_process_resident_peak_bytes",
        ],
    ),
    ("recovery time", &["store_recovery_open_seconds"]),
    (
        "recovery volume",
        &[
            "store_recovery_log_bytes_before_open",
            "gap:replayed_log_volume",
        ],
    ),
    (
        "engine identity",
        &["store_engine_info{engine=\"rocksdb\"}"],
    ),
    ("engine peaks", &["gap:exact_engine_memory_peak"]),
    (
        "which memory pressure bound is raised",
        &[
            "store_memory_pressure_raised{bound=\"governed\"}",
            "store_memory_pressure_raised{bound=\"write_buffers\"}",
            "store_memory_pressure_raised{bound=\"cache\"}",
            "store_memory_pressure_raised{bound=\"pinned\"}",
        ],
    ),
    ("log records dropped", &["store_log_records_dropped_total"]),
    ("log file lines lost", &["store_log_write_failures_total"]),
    (
        "statement threads",
        &[
            "store_query_extra_threads_in_use",
            "store_query_splits_without_threads_total",
        ],
    ),
    (
        "class: shared cache",
        &[
            "store_memory_class_info{class=\"shared_cache\",kind=\"capacity\"}",
            "store_memory_bound_bytes{class=\"shared_cache\"}",
            "store_memory_used_bytes{class=\"shared_cache\"}",
            "store_memory_sampled_high_water_bytes{class=\"shared_cache\"}",
        ],
    ),
    (
        "class: write buffers",
        &[
            "store_memory_class_info{class=\"write_buffers\",kind=\"soft_threshold\"}",
            "store_memory_bound_bytes{class=\"write_buffers\"}",
            "store_memory_used_bytes{class=\"write_buffers\"}",
            "store_memory_sampled_high_water_bytes{class=\"write_buffers\"}",
        ],
    ),
    (
        "class: foreground write batches",
        &[
            "store_memory_class_info{class=\"foreground_write_batches\",kind=\"configured_limit\"}",
            "store_memory_bound_bytes{class=\"foreground_write_batches\"}",
            "store_memory_used_bytes{class=\"foreground_write_batches\"}",
            "store_memory_peak_bytes{class=\"foreground_write_batches\"}",
        ],
    ),
    (
        "class: pinned cache pressure",
        &[
            "store_memory_class_info{class=\"pinned_cache_pressure\",kind=\"soft_capacity\"}",
            "store_memory_bound_bytes{class=\"pinned_cache_pressure\"}",
            "store_memory_used_bytes{class=\"pinned_cache_pressure\"}",
            "store_memory_sampled_high_water_bytes{class=\"pinned_cache_pressure\"}",
            "gap:pinned_bytes_outside_shared_cache",
        ],
    ),
    (
        "class: governed read reservations",
        &[
            "store_memory_class_info{class=\"governed_read_reservations\",kind=\"count_limit\"}",
            "store_memory_bound_reads{class=\"governed_read_reservations\"}",
            "gap:read_reservation_bytes",
        ],
    ),
    (
        "class: compaction work",
        &[
            "store_memory_class_info{class=\"compaction_work\",kind=\"none\"}",
            "gap:compaction_work_memory",
        ],
    ),
    (
        "class: native overhead",
        &[
            "store_memory_class_info{class=\"native_overhead\",kind=\"none\"}",
            "store_memory_used_bytes{class=\"native_overhead\"}",
            "store_memory_sampled_high_water_bytes{class=\"native_overhead\"}",
            "gap:native_memory_beyond_table_readers",
        ],
    ),
];

#[tokio::test]
async fn every_signal_wanted_of_the_store_has_a_value_or_is_a_listed_gap() {
    let (_database, service) = service("completeness").await;
    service.sampler().watch_log(LogCounts::default());
    service
        .adopt_query_threads(Arc::new(QueryThreads::new(4, 3)))
        .unwrap();
    service.record_recovery(
        Duration::from_millis(3),
        MeasurementAvailability::Available(0),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let shown = loop {
        let shown = scrape(&service).await;
        // The readiness answer is taken at the scrape, so its group has no age.
        let mut aged = Group::ALL
            .iter()
            .filter(|group| **group != Group::Readiness);
        let observed = aged.all(|group| {
            let age = format!("store_sample_age_seconds{{group=\"{}\"}}", group.label());
            shown.contains_key(&age)
        });
        if observed {
            break shown;
        }
        assert!(Instant::now() < deadline, "{shown:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    let mut gaps = BTreeSet::new();
    for (signal, carried) in WANTED {
        for series in *carried {
            if let Some(gap) = series.strip_prefix("gap:") {
                gaps.insert(gap);
                continue;
            }
            // No resident size is read off Linux.
            if !cfg!(target_os = "linux") && series.starts_with("store_process_resident") {
                let line = unavailable(series, "", "unsupported_platform");
                assert!(shown.contains_key(&line), "{signal}: {series}");
                continue;
            }
            assert!(shown.contains_key(*series), "{signal}: {series}");
        }
    }
    if !cfg!(target_os = "linux") {
        gaps.insert("process_resident_memory");
    }
    assert_eq!(gaps, UNIMPLEMENTED.iter().copied().collect());
    crate::shutdown(service).await.unwrap();
}
