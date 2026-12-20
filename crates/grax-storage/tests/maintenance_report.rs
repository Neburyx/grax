use std::path::PathBuf;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use grax_core::PropMap;
use grax_storage::{
    CancellationBoundary, Database, FaultPlan, MaintenanceEnd, MaintenanceError, MaintenanceFigure,
    MaintenanceLimits, MaintenanceOutcome, MaintenancePoint, MeasurementAvailability,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Far above any wait these tests should take.
const WITHIN: Duration = Duration::from_secs(10);
/// A bound no run in these tests should be left to reach.
const LONG: Duration = Duration::from_secs(60);

/// A store with rows in it, its fault plan and its path.
fn create(tag: &str) -> (OwnedTemporaryDatabase<Database>, FaultPlan, PathBuf) {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut store = PathBuf::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        store = path.to_path_buf();
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    for _ in 0..50 {
        owned
            .handle()
            .create_node(Vec::new(), PropMap::new())
            .unwrap();
    }
    (owned, plan, store)
}

fn within(bound: Duration) -> MaintenanceLimits {
    MaintenanceLimits {
        drain_timeout: bound,
        ..MaintenanceLimits::default()
    }
}

fn available(figure: &MaintenanceFigure) -> u64 {
    match figure {
        Ok(MeasurementAvailability::Available(bytes)) => *bytes,
        other => panic!("expected an available figure, got {other:?}"),
    }
}

/// The free bytes are a whole number of the file system's blocks, positive, and no more than the
/// file system holds, checked against a reading the test takes itself.
#[cfg(unix)]
fn assert_free_bytes(figure: &MaintenanceFigure, store: &std::path::Path) {
    let fs = rustix::fs::statvfs(store).unwrap();
    let bytes = available(figure);
    assert!(bytes > 0);
    assert_eq!(bytes % fs.f_frsize, 0);
    assert!(bytes <= fs.f_blocks * fs.f_frsize);
}

#[cfg(not(unix))]
fn assert_free_bytes(figure: &MaintenanceFigure, _store: &std::path::Path) {
    assert!(matches!(figure, Ok(MeasurementAvailability::Unavailable)));
}

/// Polls `condition` until it holds, failing after `within`. An event to observe gets `WITHIN`; an
/// interval the test means to hold gets that interval plus `WITHIN` as scheduling allowance.
fn wait_until(what: &str, within: Duration, mut condition: impl FnMut() -> bool) {
    let watchdog = Instant::now() + within;
    while !condition() {
        assert!(Instant::now() < watchdog, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn a_run_reports_how_it_ended_and_every_figure() {
    let (mut owned, _plan, store) = create("report-figures");
    let db = owned.handle_mut();

    // Reads are refused while the run holds the lane, so a figure read through the read path
    // would be an error here, not a value.
    let first = db.maintain_with(within(Duration::ZERO)).unwrap();
    assert_eq!(
        first.end,
        MaintenanceEnd::Completed(MaintenanceOutcome::WorkPerformed)
    );
    assert_eq!(first.cancellation, CancellationBoundary::BeforeEachStep);
    let _ = available(&first.reclaimable_estimate);
    let _ = available(&first.pending_compaction);
    assert_free_bytes(&first.disk_headroom, &store);
    assert!(first.duration >= first.waited);
    assert_eq!(db.open_read_txn_count(), 0);

    let fixed_point = (0..2).any(|_| {
        let report = db.maintain_with(within(Duration::ZERO)).unwrap();
        matches!(
            report.end,
            MaintenanceEnd::Completed(MaintenanceOutcome::AlreadyAtFixedPoint)
        )
    });
    assert!(fixed_point, "no fixed point within three runs");
    owned.close().unwrap();
}

#[test]
fn the_report_times_and_figures_stop_before_the_handover() {
    const HELD: Duration = Duration::from_millis(200);
    const PAUSED: Duration = Duration::from_millis(400);
    let (mut owned, plan, _store) = create("report-handover");
    let db: &Database = owned.handle_mut();
    std::thread::scope(|scope| {
        let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let handover = plan.arm_maintenance_pause(MaintenancePoint::AfterLaneRelease);
        let writer = db.begin_write().unwrap();
        let (outcome, outcome_rx) = mpsc::channel();
        let before_call = Instant::now();
        scope.spawn(move || {
            let _ = outcome.send(db.maintain_with(within(LONG)));
        });
        // The run is queued behind the writer; it entered before this clock started, so it waited
        // at least the interval the writer is made to hold the lane for.
        wait_until("the run to queue for the lane", WITHIN, || {
            db.write_gate_waiters().foreground == 1
        });
        let queued = Instant::now();
        wait_until("the writer's interval", HELD + WITHIN, || {
            queued.elapsed() >= HELD
        });
        drop(writer);
        // Admitted, the run parks at the start of its body. Everything it has waited so far lies
        // between the call and this sighting, which bounds `waited` from above. It is held there
        // longer than that bound, so a `waited` taken after the body would exceed it.
        assert!(in_run.wait_until_paused(WITHIN));
        let parked = Instant::now();
        let waited_bound = parked - before_call;
        let body_interval = PAUSED.max(waited_bound);
        wait_until("the body's interval", body_interval + WITHIN, || {
            parked.elapsed() > body_interval
        });
        in_run.release();
        // The run has read its figures and parks again as the lane is handed back. Its duration
        // lies between the call and this sighting, and it is held longer than that bound, so a
        // duration taken after the handover would exceed it.
        assert!(handover.wait_until_paused(WITHIN));
        let handed_back = Instant::now();
        let duration_bound = handed_back - before_call;
        assert_eq!(db.maintenance_figure_reads_for_test(), 1);
        wait_until("the handover's interval", duration_bound + WITHIN, || {
            handed_back.elapsed() > duration_bound
        });
        handover.release();
        let report = outcome_rx.recv_timeout(WITHIN).unwrap().unwrap();
        assert!(report.waited >= HELD && report.waited <= waited_bound);
        assert!(report.duration >= report.waited + PAUSED);
        assert!(report.duration <= duration_bound);
    });
    owned.close().unwrap();
}

#[test]
fn only_a_report_reads_the_figures_and_a_refused_run_reads_none() {
    let (mut owned, _plan, _store) = create("report-figure-reads");
    let db = owned.handle_mut();
    db.maintain().unwrap();
    assert_eq!(db.maintenance_figure_reads_for_test(), 0);

    let snapshot = db.snapshot_read().unwrap();
    assert!(matches!(
        db.maintain_with(within(Duration::ZERO)),
        Err(MaintenanceError::Busy(_))
    ));
    assert_eq!(db.maintenance_figure_reads_for_test(), 0);
    drop(snapshot);

    db.maintain_with(within(Duration::ZERO)).unwrap();
    assert_eq!(db.maintenance_figure_reads_for_test(), 1);
    owned.close().unwrap();
}
