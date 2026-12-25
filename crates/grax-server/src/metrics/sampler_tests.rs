//! The sampler's failures and its thread. That each series shows its own source is checked
//! through the route, in `tests/metrics_route.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use grax::{Database, SchedulerConfig};
use grax_core::PropMap;
use grax_storage::{Database as StorageDatabase, FaultPlan, FigureAnswer, FigureProperty};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::catalogue::Group;
use super::registry::{Reason, Registry, READ_LIMIT};
use super::sampler::{sample, Sampler};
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
    let ages = ["engine", "files", "index"]
        .map(|group| format!("store_sample_age_seconds{{group=\"{group}\"}}"));
    let shown = render_when(&sampler, |shown| {
        ages.iter().all(|age| shown.contains_key(age))
    });
    assert!(!shown
        .keys()
        .any(|series| series.starts_with("store_metric_unavailable")));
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
            ],
            move |group, _| {
                count += 1;
                seen.send(group).unwrap();
                if count == 6 {
                    let _ = released.recv();
                }
                true
            },
        )
        .unwrap();
    let first: Vec<Group> = (0..6).map(|_| reads.recv_timeout(WAIT).unwrap()).collect();
    assert_eq!(first[..3], Group::ALL);
    assert_eq!(first[3..], [Group::Engine; 3]);
    // The sixth read hangs: no seventh starts, and a scrape still answers.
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
        .start([ENGINE, FILES, FILES], move |group, began| {
            let entered = Instant::now();
            seen.send((group, began, entered)).unwrap();
            if group == Group::Engine {
                std::thread::sleep(SLOW);
            }
            true
        })
        .unwrap();
    let mut began_of = [Vec::new(), Vec::new(), Vec::new()];
    while began_of[0].len() < 4 || began_of[1].len() < 2 {
        let (group, began, entered) = reads.recv_timeout(WAIT).unwrap();
        // The start of this read, not its end.
        assert!(began <= entered && entered - began < Duration::from_secs(5));
        began_of[group as usize].push(began);
    }
    assert!(sampler.join());
    let [engine, files, _] = began_of;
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
        .start([Duration::from_secs(3600); 3], move |group, _| {
            seen.send(group).unwrap();
            assert!(group != Group::Engine, "a planted panic");
            true
        })
        .unwrap();
    let read: BTreeSet<_> = (0..3)
        .map(|_| reads.recv_timeout(WAIT).unwrap().label())
        .collect();
    assert_eq!(read, BTreeSet::from(["engine", "files", "index"]));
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
        .start([Duration::from_millis(20); 3], move |group, began| {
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
        .start([Duration::from_secs(3600); 3], |_, _| false)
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
        .start([Duration::from_secs(3600); 3], move |_, _| {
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
