//! A close refused because something still holds the database: what the report says, and that what
//! holds it keeps working.

use std::collections::HashMap;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use grax::{Database, Value};
use grax_server::{
    shutdown, CloseDetail, ErrorCode, ExecutionService, FailureCause, HostedOptions, ReleaseStatus,
    RetainedDatabase, ServerConfig, ShutdownStep, StepOutcome,
};
use grax_storage::path_is_claimed_for_test;
use grax_testkit::process::{RunningTemporaryProcess, TemporaryProcessWaitTimeoutError};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const BOUND: Duration = Duration::from_secs(60);

fn temporary(tag: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("refusal-{tag}"))
            .expect("reserve temporary database"),
    )
}

/// Run `scenario` on its own thread, so a shutdown that never returns fails the test instead of
/// hanging it.
fn bounded(scenario: impl FnOnce() + Send + 'static) {
    let (done_tx, done) = mpsc::channel::<()>();
    let runner = std::thread::spawn(move || {
        let _done = done_tx;
        scenario();
    });
    assert_eq!(
        done.recv_timeout(BOUND),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "scenario did not finish"
    );
    if let Err(payload) = runner.join() {
        std::panic::resume_unwind(payload);
    }
}

/// Start a hosted service over `db`, shut it down, and check that the only step to fail is the
/// release, refused on `detail`.
fn refused_shutdown(db: Database, detail: CloseDetail) -> Arc<ExecutionService> {
    let service =
        ExecutionService::start_hosted(db, ServerConfig::default(), HostedOptions::default())
            .expect("hosted start");
    let report = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime")
        .block_on(shutdown(Arc::clone(&service)))
        .expect("shutdown runs");

    assert_eq!(report.failed_step(), Some(ShutdownStep::ReleaseBackend));
    for &(step, outcome) in report.step_outcomes() {
        let expected = if step == ShutdownStep::ReleaseBackend {
            StepOutcome::Failed(FailureCause::Close(detail))
        } else {
            StepOutcome::Completed
        };
        assert_eq!(outcome, expected, "{step:?}");
    }
    assert_eq!(report.release_status(), Some(ReleaseStatus::Refused));
    service
}

fn assert_still_held(path: &Path) {
    assert!(path_is_claimed_for_test(path).expect("resolve"));
    assert!(matches!(
        Database::open(path),
        Err(error) if error.code() == ErrorCode::DatabaseBusy
    ));
}

#[test]
fn a_storage_snapshot_alone_refuses_the_close_and_keeps_reading() {
    bounded(|| {
        let cleanup = temporary("snapshot");
        let path = cleanup.path().expect("reserved path");
        let db = Database::create(&path).expect("create database");
        let node = db
            .storage()
            .create_node(Vec::new(), Default::default())
            .expect("write");
        let id = db.storage().database_id();
        let snapshot = db.storage().snapshot_read().expect("snapshot");

        let service = refused_shutdown(
            db,
            CloseDetail::StorageRefused {
                shared_handle: true,
                open_reads: true,
                writer_active: false,
                scheduler_registered: false,
            },
        );

        assert!(snapshot.node(node, id).expect("read").is_some());
        assert_still_held(&path);
        let Some(RetainedDatabase::Storage(kept)) = service.take_retained_database() else {
            panic!("the storage handle was not kept");
        };
        assert!(service.take_retained_database().is_none(), "given once");
        drop(service);

        // With the service gone, the taken handle and the snapshot still hold the path.
        assert!(kept.node(node).expect("read").is_some());
        assert!(snapshot.node(node, id).expect("read").is_some());
        assert_still_held(&path);
        drop((snapshot, kept));
        cleanup.checked_cleanup().expect("clean up");
    });
}

#[test]
fn a_read_transaction_alone_refuses_the_close_and_keeps_reading() {
    bounded(|| {
        let cleanup = temporary("read-txn");
        let path = cleanup.path().expect("reserved path");
        let db = Database::create(&path).expect("create database");
        db.session()
            .run("CREATE (:L)", HashMap::<String, Value>::new())
            .expect("write");
        let txn = db.begin_read().expect("read transaction");
        let rows = || {
            txn.run("MATCH (n:L) RETURN n", HashMap::new())
                .expect("the transaction still reads")
                .rows
                .len()
        };

        let service = refused_shutdown(db, CloseDetail::FacadeHeld);

        assert_eq!(rows(), 1);
        assert_still_held(&path);
        let Some(RetainedDatabase::Facade(kept)) = service.take_retained_database() else {
            panic!("the facade was not kept");
        };
        assert!(service.take_retained_database().is_none(), "given once");
        drop(service);

        assert_eq!(rows(), 1);
        assert_still_held(&path);
        drop(kept);
        drop(txn);
        cleanup.checked_cleanup().expect("clean up");
    });
}

/// The exit code only the end of the leaked-writer child produces.
const LEAKED_WRITER_DONE: i32 = 42;
const CHILD_DATABASE: &str = "GRAX_REFUSAL_LEAKED_WRITER_DATABASE";

/// The child of the leaked-writer test. Without the variable it is a trivial pass.
#[test]
fn leaked_writer_child() {
    let Some(path) = std::env::var_os(CHILD_DATABASE) else {
        return;
    };
    let path = Path::new(&path);
    let db = Database::create(path).expect("create database");
    std::mem::forget(db.begin_write().expect("writer"));

    let service = refused_shutdown(
        db,
        CloseDetail::StorageRefused {
            shared_handle: false,
            open_reads: false,
            writer_active: true,
            scheduler_registered: false,
        },
    );

    let Some(RetainedDatabase::Storage(kept)) = service.take_retained_database() else {
        panic!("the storage handle was not kept");
    };
    assert!(kept.write_txn_active());
    kept.commit_seq().expect("the kept handle still reads");
    assert_still_held(path);
    // The leaked transaction cannot be recovered, so no teardown is run or claimed.
    std::process::exit(LEAKED_WRITER_DONE);
}

#[test]
fn a_leaked_writer_refuses_the_close_and_the_handle_is_kept() {
    let cleanup = temporary("leaked-writer");
    // Holds the cleanup until the child is known to be gone, on an unwind too.
    let child = RunningTemporaryProcess::spawn(&cleanup, |path| {
        Command::new(std::env::current_exe().expect("this test executable"))
            .args(["leaked_writer_child", "--exact", "--test-threads=1"])
            .env(CHILD_DATABASE, path)
            .stdout(Stdio::null())
            .spawn()
    })
    .expect("start the child");
    let terminated = match child.wait_timeout(BOUND) {
        Ok(terminated) => terminated,
        Err(TemporaryProcessWaitTimeoutError::TimedOut(child)) => {
            let reaped = child.kill_and_wait().expect("reap the child");
            reaped.into_authority().checked_cleanup().expect("clean up");
            panic!("the child did not finish");
        }
        Err(error) => panic!("wait for the child: {error:?}"),
    };
    let status = terminated.status();
    assert_eq!(status.code(), Some(LEAKED_WRITER_DONE), "{status:?}");
    terminated
        .into_authority()
        .checked_cleanup()
        .expect("clean up");
}
