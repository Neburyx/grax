//! The sampler's failures and its thread. That each series shows its own source is checked
//! through the route, in `tests/metrics_route.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use grax::{Database, SchedulerConfig};
use grax_core::{MemoryOwner, PropMap};
use grax_storage::{
    Availability, BoundKind, BoundUnit, ClassUse, Database as StorageDatabase, FaultPlan, Figure,
    FigureAnswer, FigureProperty, MemoryAccounting, MemoryClass, MemoryClassName, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::catalogue::Group;
use super::registry::{Reason, Registry, READ_LIMIT};
use super::sampler::{publish_engine, sample, Sampler, SAMPLED};
use crate::read_executor::{ActiveServiceGuardCell, DatabaseCell};

const WAIT: Duration = Duration::from_secs(30);

fn store(tag: &str, plan: &FaultPlan) -> OwnedTemporaryDatabase<StorageDatabase> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        StorageDatabase::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap()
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

fn unavailable(metric: &str) -> String {
    format!("store_metric_unavailable{{metric=\"{metric}\",series=\"\",reason=\"read_failed\"}}")
}

#[test]
fn a_failed_figure_fails_alone_and_a_wholly_failed_read_keeps_the_old_age() {
    let plan = FaultPlan::new();
    let owned = store("sampler-failed", &plan);
    let registry = Registry::new();
    let start = Instant::now();
    let age = "store_sample_age_seconds{group=\"files\"}";
    let later = start + Duration::from_secs(5);

    plan.arm_figure_answer(FigureProperty::WalBytes, 0, FigureAnswer::Missing);
    sample(&registry, owned.handle(), Group::Files, start);
    let shown = lines(&registry.render(start));
    assert!(!shown.contains_key("store_wal_bytes"));
    assert_eq!(shown[&unavailable("store_wal_bytes")], "1");
    assert!(shown.contains_key("store_physical_bytes"));
    assert_eq!(shown[age], "0.000");

    for property in [
        FigureProperty::PhysicalBytes,
        FigureProperty::LiveTableFiles,
    ] {
        plan.arm_figure_answer(property, 0, FigureAnswer::Missing);
    }
    plan.arm_headroom_answer(FigureAnswer::Missing);
    sample(&registry, owned.handle(), Group::Files, later);
    let shown = lines(&registry.render(later));
    assert!(!shown.contains_key("store_physical_bytes"));
    assert_eq!(shown[&unavailable("store_physical_bytes")], "1");
    assert_eq!(shown[age], "5.000");
}

/// One read of the engine group over `accounting`.
fn publish_accounting(
    registry: &Registry,
    store: &StorageDatabase,
    accounting: Result<MemoryAccounting, StorageError>,
) -> BTreeMap<String, String> {
    let now = Instant::now();
    let signals = store.store_signals();
    publish_engine(registry, now, &signals, &accounting, store);
    lines(&registry.render(now))
}

#[test]
fn a_high_water_mark_keeps_the_largest_use_through_lower_and_failed_reads() {
    let owned = store("sampler-high-water", &FaultPlan::new());
    let storage = owned.handle();
    let registry = Registry::new();
    let used = "store_memory_used_bytes{class=\"native_overhead\"}";
    let mark = "store_memory_sampled_high_water_bytes{class=\"native_overhead\"}";
    let read = |answer: Result<u64, String>| {
        let accounting = storage.memory_accounting_overriding_for_test(
            "default",
            "rocksdb.estimate-table-readers-mem",
            answer,
        );
        publish_accounting(&registry, storage, accounting)
    };

    let low = read(Ok(1_000));
    assert_eq!(low[mark], low[used]);
    let high = read(Ok(9_000_000));
    assert_eq!(high[mark], high[used]);
    let lower = read(Ok(2_000));
    assert_ne!(lower[used], high[used]);
    assert_eq!(lower[mark], high[mark]);
    let failed = read(Err("injected".to_owned()));
    assert!(!failed.contains_key(used) && !failed.contains_key(mark));
    assert_eq!(read(Ok(2_000))[mark], high[mark]);
    // Only part of the class is counted, and the mark says so too.
    let partial = "store_metric_partial{metric=\"store_memory_sampled_high_water_bytes\",\
                   series=\"class=native_overhead\"}";
    assert_eq!(read(Ok(1))[partial], "1");
}

#[test]
fn a_failed_memory_figure_fails_only_what_is_read_from_it() {
    let owned = store("sampler-memory-failed", &FaultPlan::new());
    let storage = owned.handle();
    let registry = Registry::new();
    let failed = |metric: &str, series: &str| {
        format!(
            "store_metric_unavailable{{metric=\"{metric}\",series=\"{series}\",\
             reason=\"read_failed\"}}"
        )
    };

    let accounting = storage.memory_accounting_overriding_for_test(
        "default",
        "rocksdb.cur-size-active-mem-table",
        Err("injected".to_owned()),
    );
    let shown = publish_accounting(&registry, storage, accounting);
    let gone: Vec<_> = shown
        .keys()
        .filter(|series| series.ends_with("reason=\"read_failed\"}"))
        .collect();
    assert_eq!(gone, [&failed("store_memtable_active_bytes", "")]);

    let lost = Err(StorageError::Io("injected".to_owned()));
    let shown = publish_accounting(&registry, storage, lost);
    for (metric, series) in [
        ("store_memory_used_bytes", "class=shared_cache"),
        ("store_memory_bound_bytes", "class=write_buffers"),
        ("store_memtable_retained_bytes", ""),
    ] {
        assert_eq!(shown[&failed(metric, series)], "1");
    }
    assert!(shown.contains_key("store_memory_ceiling_bytes"));
    assert!(shown.contains_key("store_memory_peak_bytes{class=\"foreground_write_batches\"}"));
    assert!(shown.contains_key("store_snapshots"));
}

/// The label of a class and of the kind of its bound.
fn class_labels(class: &MemoryClass) -> (&'static str, &'static str) {
    let name = match class.name {
        MemoryClassName::SharedCache => "shared_cache",
        MemoryClassName::WriteBuffers => "write_buffers",
        MemoryClassName::ForegroundWriteBatches => "foreground_write_batches",
        MemoryClassName::PinnedCachePressure => "pinned_cache_pressure",
        MemoryClassName::GovernedReadReservations => "governed_read_reservations",
        MemoryClassName::CompactionWork => "compaction_work",
        MemoryClassName::NativeOverhead => "native_overhead",
        other => panic!("a new class: {other:?}"),
    };
    let kind = match class.bound.kind {
        BoundKind::Capacity => "capacity",
        BoundKind::SoftThreshold => "soft_threshold",
        BoundKind::ConfiguredLimit => "configured_limit",
        BoundKind::CountLimit => "count_limit",
        BoundKind::SoftCapacity => "soft_capacity",
        BoundKind::None(_) => "none",
        other => panic!("a new kind of bound: {other:?}"),
    };
    (name, kind)
}

fn value(figure: &Figure<u64>) -> u64 {
    match figure {
        Ok(Availability::Available(value)) => *value,
        other => panic!("expected a figure: {other:?}"),
    }
}

#[test]
fn every_memory_figure_is_the_one_its_source_gives() {
    let owned = store("sampler-memory", &FaultPlan::new());
    let storage = owned.handle();
    // A table file whose blocks are then cached, and writes that stay in a memtable.
    let ids: Vec<_> = (0..2000)
        .map(|_| storage.create_node(Vec::new(), PropMap::new()).unwrap())
        .collect();
    storage.flush_for_test().unwrap();
    for id in ids.iter().step_by(100) {
        storage.node(*id).unwrap();
    }
    for _ in 0..500 {
        storage.create_node(Vec::new(), PropMap::new()).unwrap();
    }
    storage.settle_background_work_for_test().unwrap();
    // A use and a larger peak for each owner that is published.
    let governor = storage.governor();
    let hold = |owner, bytes| governor.try_reserve(owner, bytes).unwrap();
    let _query = hold(MemoryOwner::Query, 5_000);
    drop(hold(MemoryOwner::Query, 7_000));
    let _write = hold(MemoryOwner::WriteOverlay, 3_000);
    drop(hold(MemoryOwner::WriteOverlay, 8_000));
    // The active memtables, set apart from the unflushed ones.
    let accounting = storage.memory_accounting_overriding_for_test(
        "default",
        "rocksdb.cur-size-active-mem-table",
        Ok(1),
    );
    let expected = accounting.as_ref().unwrap();

    let mut wanted = Vec::new();
    let mut absent = Vec::new();
    let mut uses = BTreeSet::new();
    let mut with_use = 0;
    let mut partial = BTreeSet::new();
    for class in &expected.classes {
        let (name, kind) = class_labels(class);
        let label = format!("{{class=\"{name}\"}}");
        wanted.push(format!(
            "store_memory_class_info{{class=\"{name}\",kind=\"{kind}\"}} 1"
        ));
        match (class.bound.value, class.bound.unit) {
            (Some(bound), BoundUnit::Bytes) => {
                wanted.push(format!("store_memory_bound_bytes{label} {bound}"));
            }
            (Some(bound), _) => wanted.push(format!("store_memory_bound_reads{label} {bound}")),
            (None, _) => absent.push(format!("store_memory_bound_bytes{label}")),
        }
        match class.used {
            ClassUse::Available(used) | ClassUse::Partial(used, _) => {
                with_use += 1;
                uses.insert(used);
                assert_ne!(Some(used), class.bound.value, "{name}");
                wanted.push(format!("store_memory_used_bytes{label} {used}"));
                // The first read is the largest so far.
                wanted.push(match name {
                    "foreground_write_batches" => format!("store_memory_peak_bytes{label} 11000"),
                    _ => format!("store_memory_sampled_high_water_bytes{label} {used}"),
                });
                if matches!(class.used, ClassUse::Partial(..)) {
                    for metric in ["used", "sampled_high_water"] {
                        partial.insert(format!(
                            "store_metric_partial{{metric=\"store_memory_{metric}_bytes\",\
                             series=\"class={name}\"}}"
                        ));
                    }
                }
            }
            _ => absent.push(format!("store_memory_used_bytes{label}")),
        }
    }
    // Distinct, so that no two rows can be swapped unseen.
    assert_eq!((with_use, uses.len()), (5, 5), "{uses:?}");

    let memory = &expected.engine;
    let figures = [
        (
            "store_memtable_active_bytes",
            value(&memory.memtable_active),
        ),
        (
            "store_memtable_unflushed_bytes",
            value(&memory.memtable_unflushed),
        ),
        (
            "store_memtable_retained_bytes",
            value(&memory.memtable_retained),
        ),
        ("store_memory_ceiling_bytes", governor.cap() as u64),
        ("store_memory_governed_bytes", governor.in_use() as u64),
        ("store_memory_governed_peak_bytes", governor.peak() as u64),
        ("store_query_reserved_bytes", 5_000),
        ("store_query_reserved_peak_bytes", 12_000),
    ];
    let distinct: BTreeSet<_> = figures.iter().map(|(_, figure)| figure).collect();
    // The in-use total and its peak among them.
    assert_eq!(distinct.len(), figures.len(), "{figures:?}");
    wanted.extend(figures.map(|(series, figure)| format!("{series} {figure}")));

    let registry = Registry::new();
    let shown = publish_accounting(&registry, storage, accounting);
    for line in wanted {
        let (series, figure) = line.rsplit_once(' ').unwrap();
        assert_eq!(
            shown.get(series).map(String::as_str),
            Some(figure),
            "{line}"
        );
    }
    for series in absent {
        assert!(!shown.contains_key(&series), "{series}");
    }
    // Those rows and no other: pinned and native overhead.
    assert_eq!(partial.len(), 4);
    let marked: BTreeSet<_> = shown
        .keys()
        .filter(|series| series.starts_with("store_metric_partial"))
        .cloned()
        .collect();
    assert_eq!(marked, partial);

    // The sampler's own read makes the same accounting.
    let registry = Registry::new();
    sample(&registry, storage, Group::Engine, Instant::now());
    let shown = lines(&registry.render(Instant::now()));
    let retained = value(
        &storage
            .memory_accounting()
            .unwrap()
            .engine
            .memtable_retained,
    );
    assert_eq!(shown["store_memtable_retained_bytes"], retained.to_string());
}

#[test]
fn a_read_in_which_every_fallible_figure_failed_keeps_the_old_age() {
    let plan = FaultPlan::new();
    let owned = store("sampler-all-failed", &plan);
    let storage = owned.handle();
    let registry = Registry::new();
    let start = Instant::now();
    sample(&registry, storage, Group::Engine, start);

    for property in [
        FigureProperty::TableFiles,
        FigureProperty::LiveData,
        FigureProperty::PendingCompaction,
        FigureProperty::LiveTableBytes,
        FigureProperty::EstimatedEntries,
        FigureProperty::MemtableBytes,
        FigureProperty::RunningCompactions,
        FigureProperty::RunningFlushes,
        FigureProperty::KeyspaceFlushes,
        FigureProperty::StallDelays,
        FigureProperty::StallStops,
        FigureProperty::WriteStopped,
        FigureProperty::DelayedWriteRate,
        FigureProperty::LevelFiles,
        FigureProperty::SnapshotCount,
        FigureProperty::OldestSnapshotTime,
    ] {
        for family in 0..25 {
            plan.arm_figure_answer(property, family, FigureAnswer::Missing);
        }
    }
    // The four memory figures that can fail, in an otherwise good accounting.
    let mut accounting = storage
        .memory_accounting_overriding_for_test(
            "default",
            "rocksdb.estimate-table-readers-mem",
            Err("injected".to_owned()),
        )
        .unwrap();
    let lost = || Err(StorageError::Io("injected".to_owned()));
    accounting.engine.memtable_active = lost();
    accounting.engine.memtable_unflushed = lost();
    accounting.engine.memtable_retained = lost();
    publish_engine(
        &registry,
        start + Duration::from_secs(9),
        &storage.store_signals(),
        &Ok(accounting),
        storage,
    );

    let shown = lines(&registry.render(start + Duration::from_secs(10)));
    assert_eq!(
        shown["store_sample_age_seconds{group=\"engine\"}"],
        "10.000"
    );
    assert!(!shown.contains_key("store_memory_ceiling_bytes"));
    assert!(!shown.contains_key("store_memory_used_bytes{class=\"shared_cache\"}"));
}

/// Waits until `sampler` renders what `wanted` accepts, and returns it.
fn render_when(
    sampler: &Sampler,
    wanted: impl Fn(&BTreeMap<String, String>) -> bool,
) -> BTreeMap<String, String> {
    let deadline = Instant::now() + WAIT;
    loop {
        let shown = lines(&sampler.render(Instant::now()));
        if wanted(&shown) {
            return shown;
        }
        assert!(Instant::now() < deadline, "{shown:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn cells(storage: &StorageDatabase) -> (DatabaseCell, ActiveServiceGuardCell) {
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    let guard = database.try_claim_service(Default::default()).unwrap();
    let guard = ActiveServiceGuardCell::new(Arc::new(guard));
    (DatabaseCell::new(database), guard)
}

#[test]
fn a_held_write_and_a_held_read_stop_neither_the_samples_nor_a_scrape() {
    let owned = store("sampler-held", &FaultPlan::new());
    let storage = owned.handle();
    let (database, guard) = cells(storage);
    let write = storage.begin_write().unwrap();
    write.create_node(Vec::new(), PropMap::new()).unwrap();
    let read = storage.begin_read().unwrap();

    let sampler = Sampler::new(WAIT);
    sampler.watch(database, guard).unwrap();
    let ages = ["engine", "files", "index", "process"]
        .map(|group| format!("store_sample_age_seconds{{group=\"{group}\"}}"));
    let shown = render_when(&sampler, |shown| {
        ages.iter().all(|age| shown.contains_key(age))
    });
    // Recovery, health, the readiness answer and the log's count are not the sampler's to read.
    let pushed = [
        "store_recovery_",
        "store_health_state",
        "store_background_errors",
        "store_readiness",
        "store_service_state",
        "\"store_memory_pressure\"",
        "store_observed_storage_health",
        "store_log_records_dropped_total",
        "store_log_write_failures_total",
        "store_query_",
    ];
    assert!(!shown.keys().any(|series| {
        series.starts_with("store_metric_unavailable")
            && !series.contains("unsupported_platform")
            && !pushed.iter().any(|name| series.contains(name))
    }));
    assert!(shown.contains_key("store_wal_bytes") && shown.contains_key("store_snapshots"));
    assert!(sampler.join());
    drop((write, read));
}

#[test]
fn the_index_rows_are_not_read_until_the_figures_are_asked_for() {
    let owned = store("sampler-unscraped", &FaultPlan::new());
    let (database, guard) = cells(owned.handle());
    let sampler = Sampler::new(WAIT);
    sampler.watch(database, guard).unwrap();
    let age = |group: &str| format!("store_sample_age_seconds{{group=\"{group}\"}}");
    // Asked of the registry, which is not a scrape.
    let unscraped = || lines(&sampler.registry().render(Instant::now()));
    let deadline = Instant::now() + WAIT;
    while !unscraped().contains_key(&age("files")) {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    // It would be next, at once.
    std::thread::sleep(Duration::from_millis(300));
    assert!(!unscraped().contains_key(&age("index")));

    render_when(&sampler, |shown| shown.contains_key(&age("index")));
    assert!(sampler.join());
}

#[test]
fn every_group_is_read_at_once_and_a_hanging_read_holds_back_no_scrape() {
    let sampler = Sampler::new(WAIT);
    let (seen, reads) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let mut count = 0;
    sampler
        .start(
            [
                Duration::from_millis(1),
                Duration::from_secs(3600),
                Duration::from_secs(3600),
                Duration::from_secs(3600),
            ],
            move |group, _| {
                count += 1;
                seen.send(group).unwrap();
                if count == 7 {
                    let _ = released.recv();
                }
                true
            },
        )
        .unwrap();
    let first: Vec<Group> = (0..7).map(|_| reads.recv_timeout(WAIT).unwrap()).collect();
    assert_eq!(first[..4], SAMPLED);
    assert_eq!(first[4..], [Group::Engine; 3]);
    // The seventh read hangs: no eighth starts, and a scrape still answers.
    assert!(reads.recv_timeout(Duration::from_millis(50)).is_err());
    assert!(sampler.render(Instant::now()).contains("store_engine_info"));
    sampler.stop();
    drop(release);
    assert!(sampler.join());
}

#[test]
fn a_read_is_told_when_it_began_and_the_next_is_due_from_then() {
    const ENGINE: Duration = Duration::from_millis(400);
    const FILES: Duration = Duration::from_millis(1200);
    const SLOW: Duration = Duration::from_millis(300);
    let sampler = Sampler::new(WAIT);
    let (seen, reads) = mpsc::channel();
    sampler
        .start([ENGINE, FILES, FILES, FILES], move |group, began| {
            let entered = Instant::now();
            seen.send((group, began, entered)).unwrap();
            if group == Group::Engine {
                std::thread::sleep(SLOW);
            }
            true
        })
        .unwrap();
    let mut began_of = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    while began_of[0].len() < 4 || began_of[1].len() < 2 {
        let (group, began, entered) = reads.recv_timeout(WAIT).unwrap();
        // The start of this read, not its end.
        assert!(began <= entered && entered - began < Duration::from_secs(5));
        began_of[group as usize].push(began);
    }
    assert!(sampler.join());
    let [engine, files, ..] = began_of;
    let apart: Vec<_> = engine.windows(2).map(|pair| pair[1] - pair[0]).collect();
    assert!(apart.iter().all(|apart| *apart >= ENGINE), "{apart:?}");
    // Due from the start of a read: from its end, every gap would be at least this.
    assert!(
        apart.iter().any(|apart| *apart < ENGINE + SLOW),
        "{apart:?}"
    );
    let apart = files[1] - files[0];
    assert!(apart >= FILES, "{apart:?}");
}

#[test]
fn a_panicking_read_fails_its_group_and_the_next_still_runs() {
    let sampler = Sampler::new(WAIT);
    let (seen, reads) = mpsc::channel();
    sampler
        .start([Duration::from_secs(3600); 4], move |group, _| {
            seen.send(group).unwrap();
            assert!(group != Group::Engine, "a planted panic");
            true
        })
        .unwrap();
    let read: BTreeSet<_> = (0..4)
        .map(|_| reads.recv_timeout(WAIT).unwrap().label())
        .collect();
    assert_eq!(
        read,
        BTreeSet::from(["engine", "files", "index", "process"])
    );
    let failed = format!(
        "store_metric_unavailable{{metric=\"store_snapshots\",series=\"\",reason=\"{}\"}}",
        "read_failed"
    );
    render_when(&sampler, |shown| shown.contains_key(&failed));
    assert!(sampler.join());
    // The reason is the one a failed read gives.
    let registry = Registry::new();
    registry.fail(Group::Engine, Reason::ReadFailed);
    assert!(registry.render(Instant::now()).contains(&failed));
}

#[test]
fn a_read_out_past_the_limit_times_out_its_group_until_it_returns() {
    let owned = store("sampler-timed-out", &FaultPlan::new());
    let storage = owned.handle().clone();
    let sampler = Arc::new(Sampler::new(WAIT));
    let publisher = Arc::clone(&sampler);
    let (entering, entered) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let (seen, reads) = mpsc::channel();
    let mut engine_reads = 0;
    // The second engine read is held; files stay due all the while.
    sampler
        .start([Duration::from_millis(20); 4], move |group, began| {
            seen.send(group).unwrap();
            if group == Group::Engine {
                engine_reads += 1;
                if engine_reads == 2 {
                    entering.send(began).unwrap();
                    let _ = released.recv();
                }
            }
            sample(publisher.registry(), &storage, group, began);
            engine_reads < 3
        })
        .unwrap();
    let began = entered.recv_timeout(WAIT).unwrap();

    let age = |group: &str| format!("store_sample_age_seconds{{group=\"{group}\"}}");
    let timed_out = |metric: &str| {
        format!("store_metric_unavailable{{metric=\"{metric}\",series=\"\",reason=\"timed_out\"}}")
    };
    let before = lines(&sampler.render(began + READ_LIMIT - Duration::from_millis(1)));
    assert!(before.contains_key("store_snapshots"));

    let out = lines(&sampler.render(began + READ_LIMIT));
    assert!(!out.contains_key("store_snapshots"));
    assert_eq!(out[&timed_out("store_snapshots")], "1");
    // Only the group being read.
    assert!(out.contains_key("store_wal_bytes"));
    assert!(!out.contains_key(&timed_out("store_wal_bytes")));
    let grown = lines(&sampler.render(began + READ_LIMIT + Duration::from_secs(5)));
    let seconds = |shown: &BTreeMap<String, String>| shown[&age("engine")].parse::<f64>().unwrap();
    assert!(seconds(&grown) - seconds(&out) > 4.9);
    // No second read while one is out.
    while reads.try_recv().is_ok() {}
    assert!(reads.recv_timeout(Duration::from_millis(100)).is_err());

    drop(release);
    while reads.recv_timeout(WAIT).unwrap() != Group::Engine {}
    assert!(sampler.join());
    let at = began + Duration::from_secs(60);
    let back = lines(&sampler.render(at));
    assert!(back.contains_key("store_snapshots"));
}

#[test]
fn a_late_result_is_dated_at_the_start_of_its_read() {
    let owned = store("sampler-late", &FaultPlan::new());
    let registry = Registry::new();
    let began = Instant::now();
    registry.begin(Group::Engine, began);
    let late = began + READ_LIMIT + Duration::from_secs(5);
    assert!(registry.render(late).contains("reason=\"timed_out\""));

    sample(&registry, owned.handle(), Group::Engine, began);

    let shown = lines(&registry.render(late));
    assert!(shown.contains_key("store_snapshots"));
    assert_eq!(
        shown["store_sample_age_seconds{group=\"engine\"}"],
        "15.000"
    );
}

#[test]
fn a_read_that_ends_the_sampler_is_not_left_under_way() {
    let sampler = Sampler::new(WAIT);
    sampler
        .start([Duration::from_secs(3600); 4], |_, _| false)
        .unwrap();
    assert!(sampler.join());
    let shown = sampler.render(Instant::now() + READ_LIMIT + WAIT);
    assert!(!shown.contains("timed_out"), "{shown}");
}

#[test]
fn a_blocked_read_is_waited_for_only_to_the_limit_and_counted_as_a_reader() {
    let owned = store("sampler-blocked", &FaultPlan::new());
    let (database, guard) = cells(owned.handle());
    let sampler = Sampler::new(Duration::from_millis(50));
    let (entered, inside) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let held = database.clone();
    sampler
        .start([Duration::from_secs(3600); 4], move |_, _| {
            let Some(_reader) = held.acquire(&guard) else {
                return false;
            };
            entered.send(()).unwrap();
            let _ = released.recv();
            true
        })
        .unwrap();
    inside.recv_timeout(WAIT).unwrap();
    let asked = Instant::now();
    assert!(!sampler.join());
    assert!(asked.elapsed() < WAIT);
    assert_eq!(database.reader_shares(), 1);
    drop(release);
    let deadline = Instant::now() + WAIT;
    while !sampler.join() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(database.reader_shares(), 0);
    // Stopped before the second group was read.
    assert!(inside.try_recv().is_err());
}
