//! The outcome of closing a [`Database`](crate::Database) explicitly.

use std::fmt;
use std::time::Duration;

use crate::maintenance::MaintenanceFigure;
use crate::{Database, StorageError};

/// The longest duration a close accepts, in microseconds. The engine adds the current clock to a
/// wait to form an absolute deadline in signed microseconds, so a limit above this could overflow
/// that sum; the clock stays below half of it for tens of thousands of years.
pub(crate) const NATIVE_WAIT_CEILING_MICROS: u128 = 1 << 62;

/// How long a close may take.
///
/// The limit is counted from the start of the call and is checked before each step that can still
/// be refused; a step that has begun is not interrupted, so a close can overrun the limit by that
/// step. A limit that has already passed, including zero, refuses the close. A limit too large to
/// add to the clock is refused as an I/O error, as is one above 2^62 microseconds. That figure is
/// the API's conservative safety ceiling (itself accepted), chosen so the engine's waits cannot
/// overflow; whether a limit below it is accepted also depends on the clock's representable range.
///
/// The limit is the only time value of a close. The wait for the engine's background work is not a
/// separate setting: it is the time that is left of the limit when the wait starts, so it is never
/// longer than the limit and never open-ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CloseLimits {
    /// How long the whole call may take. Default thirty seconds.
    pub time_limit: Duration,
}

impl CloseLimits {
    /// The default time limit, thirty seconds.
    pub const DEFAULT_TIME_LIMIT: Duration = Duration::from_secs(30);
}

impl Default for CloseLimits {
    fn default() -> Self {
        Self {
            time_limit: Self::DEFAULT_TIME_LIMIT,
        }
    }
}

/// A step of a close, as named by the step a spent limit or a failure belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CloseStep {
    /// The call's own start: the validation of the limit and its first check.
    Entry,
    /// The sync of the write-ahead log, which makes every acknowledged commit durable.
    SyncLog,
    /// The request for one flush of everything held in memory to the table files, so that a
    /// closed store does not depend on its write-ahead log. The request does not wait for the
    /// flush; the next step does. The jobs already outstanding are waited for before it, and a
    /// wait that fails or runs out of time then is reported as
    /// [`WaitBackground`](Self::WaitBackground).
    FlushMemtables,
    /// The wait for the engine's outstanding flush and compaction jobs, the flush this close
    /// requested among them. A flush that fails or runs past the limit is reported here. If the
    /// engine's background work is paused the wait fails instead of waiting out the limit, which
    /// is a `Storage` error at this step with the handle returned.
    WaitBackground,
    /// The reading of the disk's free bytes, which is informational.
    DiskHeadroom,
    /// The check made immediately before the handle is destroyed.
    BeforeTeardown,
}

/// What kept a close from happening, as one observation of the database.
///
/// `shared_core` is authoritative for exclusivity only: the close needs the one handle that is
/// left, and the database is shared while any clone, snapshot, or unfinished cursor holds a share.
/// The registry and the scheduler are checked independently and each refuses on its own, so a
/// refusal can have `shared_core == false` (a leaked write transaction does). The other fields
/// describe the holders and can disagree with each other when holders come and go during the call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Alive {
    /// Whether anything besides the closing handle still shares the database.
    pub shared_core: bool,
    /// An estimate of the handles (clones, schedulers) besides the closing one and the read pins,
    /// or `None` when the counts did not allow one.
    pub other_holders: Option<u64>,
    /// Read pins retained by a lease or an unfinished cursor.
    pub open_reads: u64,
    /// The age of the oldest of those pins.
    pub oldest_read_age: Option<Duration>,
    /// Whether a write transaction is registered, including one that was leaked.
    pub writer_active: bool,
    /// Whether an index scheduler is registered with the database. It is not a claim that its
    /// worker is running.
    pub scheduler_registered: bool,
}

/// Why a close did not happen.
#[derive(Debug)]
#[non_exhaustive]
pub enum CloseCause {
    /// Something still holds the database; see [`Alive`].
    Refused(Alive),
    /// The time limit was spent at or before the named step: it had passed when the step was
    /// reached, or, for the background wait, it ran out during the wait.
    LimitSpent(CloseStep),
    /// The step failed or its limit was not usable.
    Storage {
        /// The step that failed.
        step: CloseStep,
        /// What went wrong.
        error: StorageError,
    },
}

/// What a completed close took.
#[derive(Debug)]
#[non_exhaustive]
pub struct CloseReport {
    /// The whole call, including the destruction of the handle.
    pub elapsed: Duration,
    /// The time limit the call ran under.
    pub limit: Duration,
    /// The bytes free to an unprivileged writer on the file system holding the store, read before
    /// the engine closed. It has no threshold and never fails the close: a reading that could not
    /// be taken is the error here, and `Unavailable` where the platform has none.
    pub disk_headroom: MaintenanceFigure,
}

/// A close that did not happen. It carries the handle back. A storage failure at a close step can
/// leave that handle refusing every write until a new open; ask
/// [`Database::write_refusal`](crate::Database::write_refusal). Dropping it frees the path once
/// nothing else holds the database.
pub struct CloseError {
    pub(crate) cause: CloseCause,
    pub(crate) elapsed: Duration,
    pub(crate) limit: Duration,
    pub(crate) database: Database,
}

impl CloseError {
    /// Why the close did not happen.
    pub fn cause(&self) -> &CloseCause {
        &self.cause
    }

    /// How long the call had run when it gave up.
    pub fn elapsed(&self) -> Duration {
        self.elapsed
    }

    /// The time limit the call ran under.
    pub fn limit(&self) -> Duration {
        self.limit
    }

    /// The handle. It is as it was before the call unless a storage failure at a close step left it
    /// refusing writes; see [`Database::write_refusal`](crate::Database::write_refusal). Dropping it
    /// frees the path once nothing else holds the database.
    pub fn into_database(self) -> Database {
        self.database
    }

    /// The cause and the handle.
    pub fn into_parts(self) -> (CloseCause, Database) {
        (self.cause, self.database)
    }
}

impl fmt::Debug for CloseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloseError")
            .field("cause", &self.cause)
            .field("elapsed", &self.elapsed)
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for CloseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.cause {
            CloseCause::Refused(alive) => {
                write!(f, "close refused: the database is still held")?;
                if alive.shared_core {
                    write!(f, " by other handles or read pins")?;
                }
                if let Some(holders) = alive.other_holders.filter(|holders| *holders > 0) {
                    write!(f, ", about {holders} other handles")?;
                }
                if alive.open_reads > 0 {
                    write!(
                        f,
                        ", {} read pins retained by a lease or an unfinished cursor",
                        alive.open_reads
                    )?;
                }
                if alive.writer_active {
                    write!(f, ", a write transaction is registered")?;
                }
                if alive.scheduler_registered {
                    write!(f, ", an index scheduler is registered")?;
                }
                Ok(())
            }
            CloseCause::LimitSpent(step) => {
                write!(
                    f,
                    "close not done: the {:?} limit was spent at or before {step:?}",
                    self.limit
                )?;
                unflushed_note(f, *step)
            }
            CloseCause::Storage { step, error } => {
                write!(f, "close failed at {step:?}: {error}")?;
                unflushed_note(f, *step)
            }
        }
    }
}

/// Says, for a failure at or after the flush request, where what was not flushed still is.
fn unflushed_note(f: &mut fmt::Formatter<'_>, step: CloseStep) -> fmt::Result {
    if matches!(step, CloseStep::FlushMemtables | CloseStep::WaitBackground) {
        write!(
            f,
            "; commits not yet in table files stay in the synced write-ahead log"
        )?;
    }
    Ok(())
}

impl std::error::Error for CloseError {}
