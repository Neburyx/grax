//! Waits that fail a test instead of hanging it: the write lane, a job's segments and a live
//! scheduler, whose own `join` and `Drop` wait without a bound.

#![allow(dead_code)] // not every test binary using this module needs all of it

use grax_core::{CancellationToken, Deadline};
use grax_storage::{Database, IndexJobId, IndexScheduler, SchedulerConfig, SegmentOutcome};
use std::ops::Deref;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

/// How long a test waits for the write lane.
const LANE: Duration = Duration::from_secs(10);

/// Takes and drops the write lane under a deadline: a lane held where it should be free fails the
/// test instead of hanging it.
pub fn lane_is_free(db: &Database) {
    let deadline = Some(Deadline::after(LANE));
    let w = db.begin_write_controlled(&CancellationToken::new(), deadline);
    w.expect("the lane is not free").rollback();
}

/// Runs `job` to its end in segments of `batch`, of which the known work needs at most `segments`.
pub fn run_within(db: &Database, job: IndexJobId, batch: u64, segments: usize) {
    let ended = (0..segments)
        .any(|_| db.run_index_job_segment(job, batch).unwrap() != SegmentOutcome::Progressed);
    assert!(ended, "job {job:?} did not end in {segments} segments");
}

/// The test's deadline for the worker to exit, counted from the shutdown request.
const SHUTDOWN: Duration = Duration::from_secs(30);

/// Shuts its scheduler down and waits for it within [`SHUTDOWN`], on [`Self::stop`] or on drop.
pub struct Scheduler {
    scheduler: Arc<IndexScheduler>,
    stopped: bool,
}

impl Scheduler {
    pub fn spawn(db: &Arc<Database>, config: SchedulerConfig) -> Self {
        let scheduler = IndexScheduler::spawn_with_config(db.clone(), config).unwrap();
        Self {
            scheduler: Arc::new(scheduler),
            stopped: false,
        }
    }

    /// Panics if the worker does not exit in time, or had panicked.
    pub fn stop(&mut self) {
        if let Err(why) = self.end() {
            panic!("{why}");
        }
    }

    /// The join runs on a thread of its own, which keeps a handle: if it never returns, this value
    /// drops without running the scheduler's blocking `Drop`.
    fn end(&mut self) -> Result<(), &'static str> {
        if std::mem::replace(&mut self.stopped, true) {
            return Ok(());
        }
        self.scheduler.begin_shutdown();
        let scheduler = self.scheduler.clone();
        let (done, exited) = mpsc::channel();
        thread::spawn(move || {
            let joined = scheduler.join().is_ok();
            // This handle holds the database open, and the test may close it as soon as it hears
            // from here: so the handle goes first.
            drop(scheduler);
            done.send(joined)
        });
        match exited.recv_timeout(SHUTDOWN) {
            Ok(true) => Ok(()),
            Ok(false) => Err("the scheduler's worker panicked"),
            Err(_) => Err("the scheduler's worker did not exit within the bound"),
        }
    }
}

impl Deref for Scheduler {
    type Target = IndexScheduler;

    fn deref(&self) -> &IndexScheduler {
        &self.scheduler
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        if let Err(why) = self.end() {
            // A second panic while unwinding would abort the whole test process.
            if thread::panicking() {
                eprintln!("{why}");
            } else {
                panic!("{why}");
            }
        }
    }
}
