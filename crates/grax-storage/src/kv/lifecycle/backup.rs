//! Online backup of a live store. The engine's checkpoint is taken into a child of a pinned,
//! private staging directory, locked as this call's own, moved up beside the staging lock and
//! published like a copy.
//!
//! The child is touched only under a lock this call created itself. A lock that cannot be
//! established that way, or any mismatch of identity, keeps the staging directory and removes
//! nothing from it. Only a staging directory with no child of the checkpoint is removed.

use std::time::{Duration, Instant};

use crate::StorageError;
use grax_core::CancellationToken;

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
pub(crate) use anchored::backup_store;

/// A place in a backup where the total time limit is checked and a test may force it to run out.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
    allow(dead_code, reason = "only the anchored backup reaches most of these")
)]
pub enum BackupStep {
    /// The call has begun.
    Entry,
    /// The destination is admitted; the write lane is next.
    Admitted,
    /// The lane is held; the cut and the free-space check are next.
    LaneHeld,
    /// The free-space check passed; the staging directory is next.
    Preflighted,
    /// The staging directory exists; the child names are claimed next, and an expiry here is acted
    /// on only once they are.
    Allocated,
    /// Immediately before the engine's checkpoint.
    BeforeEngine,
    /// The checkpoint is made and its directory locked.
    EngineReturned,
    /// The checkpoint is about to be inspected, under the lane.
    Inspect,
    /// The payload is about to move into the staging directory.
    MoveUp,
    /// The staging directory is about to be flushed.
    Flush,
    /// The staging directory is about to be renamed to the destination.
    Publish,
    /// The lane is released after the checkpoint. Observed only.
    LaneReleased,
    /// The engine returned; the staging directory is validated just after and no lock is taken yet.
    /// Observed only.
    EngineDone,
    /// The child holds its lock and still holds `CURRENT`. Observed only.
    ChildLocked,
    /// The checkpoint's entries are validated; `CURRENT` is about to be set aside. Observed only.
    BeforeHide,
    /// `CURRENT` is set aside and nothing is named `CURRENT` yet. Observed only.
    AfterHide,
    /// The payload is in the staging directory and the child is gone. Observed only.
    MovedUp,
    /// The destination is renamed into place, before its parent is flushed. Observed only.
    AfterRename,
    /// A failed attempt emptying its checkpoint under its lock has unlinked `CURRENT`. Observed
    /// only.
    CurrentUnlinked,
}

/// Tells the hook, if a test set one, that `step` was reached.
fn tell(probe: &mut BackupProbe, step: BackupStep) {
    if let Some(hook) = probe.at_step.as_mut() {
        (hook.0)(step);
    }
}

/// What a finished backup measured, besides the cut.
#[derive(Debug, Default)]
pub(crate) struct BackupOutcome {
    pub(crate) commit_seq: u64,
    pub(crate) size_bytes: u64,
    pub(crate) files_linked: u64,
    pub(crate) files_copied: u64,
    pub(crate) new_level0_file_observed: bool,
    pub(crate) lane_held: Duration,
}

/// A closure a test sets to run at each boundary and observed point of a backup, in the backup's
/// own thread. A boundary that is only observed is neither recorded nor a time check, so it
/// cannot be the `expire_at` step.
pub struct StepHook(Box<dyn FnMut(BackupStep) + Send>);

impl StepHook {
    #[cfg_attr(
        not(any(test, feature = "fault-injection")),
        allow(dead_code, reason = "only tests set a hook")
    )]
    pub fn new(hook: impl FnMut(BackupStep) + Send + 'static) -> Self {
        Self(Box::new(hook))
    }
}

impl std::fmt::Debug for StepHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StepHook")
    }
}

/// One free-space comparison the preflight made.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    not(any(test, feature = "fault-injection")),
    allow(
        dead_code,
        reason = "the fields are read only by the tests that watch the preflight"
    )
)]
pub struct SpaceCheck {
    /// The device checked: `"destination"` or `"source"`.
    pub device: &'static str,
    /// The free bytes it was given.
    pub free: u64,
    /// The estimate of what the backup writes there.
    pub estimate: u64,
    /// The estimate and its margin: the least the device must have free.
    pub required: u64,
}

/// A closure a test sets to run with a path.
#[cfg(any(test, feature = "fault-injection"))]
pub type PathHook = Box<dyn FnMut(&std::path::Path) + Send>;

/// A closure a test sets to run at each step of publishing a backup and of rolling it back; an
/// error fails the step.
#[cfg(any(test, feature = "fault-injection"))]
pub type PublicationFault = Box<
    dyn FnMut(crate::kv::lifecycle::PublicationStep, &std::path::Path) -> Result<(), StorageError>
        + Send,
>;

/// What a test may set to steer a backup and read afterwards. The default changes nothing.
#[derive(Default)]
#[cfg_attr(
    not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
    allow(dead_code, reason = "only the anchored backup reads or writes these")
)]
pub struct BackupProbe {
    /// Free bytes to report for the destination's device instead of the system's figure.
    pub destination_free_bytes: Option<u64>,
    /// Free bytes to report for the source's device.
    pub source_free_bytes: Option<u64>,
    /// The engine's memtable size: `Some(None)` is a size the engine did not report.
    pub memtable_bytes: Option<Option<u64>>,
    /// Whether the source and the destination's parent are one device.
    pub same_device: Option<bool>,
    /// The boundary at which the total time limit is treated as spent. A step that is only
    /// observed (`LaneReleased`, `EngineDone`, `ChildLocked`, `BeforeHide`, `AfterHide`,
    /// `MovedUp`, `AfterRename`, `CurrentUnlinked`) is never a time check, so naming one here has
    /// no effect.
    pub expire_at: Option<BackupStep>,
    /// Treat the limit as spent at every check after the destination is published.
    pub expire_after_publish: bool,
    /// Every boundary reached, in order, the one that expired included.
    pub reached: Vec<BackupStep>,
    /// How many times the engine's checkpoint was called.
    pub engine_calls: u64,
    /// Every free-space comparison made, all of them recorded before the first refusal.
    pub space_checks: Vec<SpaceCheck>,
    /// Run at every boundary and observed point.
    pub at_step: Option<StepHook>,
    /// Set once the time limit is treated as spent for good.
    #[doc(hidden)]
    pub expired: bool,
    /// Runs with the path of each source file the estimate counts, listed and not yet sized.
    #[cfg(any(test, feature = "fault-injection"))]
    pub at_source_file: Option<PathHook>,
    /// Fails the allocation of the staging directory: before it exists, or after it exists and
    /// before it is pinned.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fail_at: Option<crate::kv::lifecycle::AttemptStep>,
    /// Runs with the staging directory's path once it exists.
    #[cfg(any(test, feature = "fault-injection"))]
    pub after_attempt_created: Option<PathHook>,
    /// Runs at each step of publication and of a rollback, including a cleanup's.
    #[cfg(any(test, feature = "fault-injection"))]
    pub at_publication: Option<PublicationFault>,
    /// Runs with the staging directory's path before a failed attempt is removed.
    #[cfg(any(test, feature = "fault-injection"))]
    pub before_cleanup: Option<PathHook>,
    /// Fails the emptying of the checkpoint directory once its `CURRENT` is unlinked.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fail_child_removal: bool,
    /// Fails the flush of the staging directory.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fail_flush: bool,
    /// Makes the engine call fail with this status text, classified as the engine adapter
    /// classifies a checkpoint failure, without running.
    #[cfg(any(test, feature = "fault-injection"))]
    pub engine_error: Option<String>,
    /// Fails the read of the engine's live table files while the checkpoint is inspected.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fail_properties: bool,
}

impl std::fmt::Debug for BackupProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupProbe")
            .field("reached", &self.reached)
            .field("engine_calls", &self.engine_calls)
            .field("space_checks", &self.space_checks)
            .field("expired", &self.expired)
            .finish_non_exhaustive()
    }
}

/// The time bounds of one backup, what may cancel it and the probe that watches them.
#[cfg_attr(
    not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
    allow(
        dead_code,
        reason = "only the anchored backup reads the lane bound and the probe"
    )
)]
pub(crate) struct Bounds<'a> {
    total: Instant,
    lane: Instant,
    stop: Option<CancellationToken>,
    probe: &'a mut BackupProbe,
}

impl<'a> Bounds<'a> {
    /// Both bounds run from `entry`; the lane's never passes the total. A limit that cannot be
    /// added to the clock is an I/O error.
    pub(crate) fn new(
        entry: Instant,
        lane_wait: Duration,
        time_limit: Duration,
        probe: &'a mut BackupProbe,
    ) -> Result<Self, StorageError> {
        let at = |limit: Duration| {
            entry
                .checked_add(limit)
                .ok_or_else(|| StorageError::Io(format!("backup limit {limit:?} is out of range")))
        };
        let total = at(time_limit)?;
        Ok(Self {
            total,
            lane: at(lane_wait)?.min(total),
            stop: None,
            probe,
        })
    }

    /// The same bounds, with `stop`, if any, cancelling the call wherever the limit is judged.
    pub(crate) fn stopped_by(mut self, stop: Option<&CancellationToken>) -> Self {
        self.stop = stop.cloned();
        self
    }

    #[cfg_attr(
        not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
        allow(dead_code, reason = "only the anchored backup waits for the lane")
    )]
    pub(crate) fn lane_deadline(&self) -> Instant {
        self.lane
    }

    /// Tells the test hook, if any, that `step` was passed.
    #[cfg_attr(
        not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
        allow(dead_code, reason = "only the anchored backup passes these points")
    )]
    pub(crate) fn observe(&mut self, step: BackupStep) {
        tell(self.probe, step);
    }

    /// Records `step`, and refuses to go on when the call is cancelled or the total limit is spent.
    pub(crate) fn reach(&mut self, step: BackupStep) -> Result<(), StorageError> {
        self.enter(step);
        self.judge(step)
    }

    /// Records `step` and tells the hook, without judging the limit, for a caller that must look
    /// at something the hook may have changed before it is judged.
    pub(crate) fn enter(&mut self, step: BackupStep) {
        self.probe.reached.push(step);
        self.observe(step);
    }

    /// Refuses when the call is cancelled, and otherwise when the total limit is spent or `step`
    /// is the one a test made expire.
    pub(crate) fn judge(&self, step: BackupStep) -> Result<(), StorageError> {
        if self
            .stop
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return Err(StorageError::Cancelled);
        }
        if self.probe.expire_at == Some(step) || self.probe.expired || Instant::now() >= self.total
        {
            Err(StorageError::DeadlineExceeded)
        } else {
            Ok(())
        }
    }
}

/// Whether this platform can anchor a backup; asked before anything else is looked at.
pub(crate) const fn backup_supported() -> bool {
    cfg!(any(
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android"
    ))
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
pub(crate) fn backup_store<O, L>(
    _owner: &O,
    _source: &std::path::Path,
    _destination: &std::path::Path,
    _bounds: &mut Bounds<'_>,
    _lane: impl FnOnce(Instant) -> Result<L, StorageError>,
    _cut: impl FnOnce() -> Result<u64, StorageError>,
) -> Result<BackupOutcome, crate::StorageError> {
    Err(crate::StorageError::Io(
        "safe anchored directory copy is unavailable on this platform".to_owned(),
    ))
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
mod anchored {
    use std::collections::{HashMap, HashSet};
    use std::fs::File;
    use std::os::fd::{AsFd, OwnedFd};
    #[cfg(any(test, feature = "fault-injection"))]
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;
    use std::time::Instant;

    use rustix::fs::{
        fcntl_lock, fstat, open, openat, renameat_with, stat, statat, statvfs, unlinkat, AtFlags,
        Dir, FileType, FlockOperation, Mode, OFlags, RenameFlags, Stat,
    };
    use rustix::io::Errno;

    use super::{BackupOutcome, BackupProbe, BackupStep, Bounds, SpaceCheck};
    use crate::kv::lifecycle::{
        copy_failure_with_cleanup, copy_io_error, database_physical_bytes, directory_flags,
        ensure_lock_shape, path_traverses_symlink, remove_open_directory_contents,
        retained_or_unknown, unprivileged_free_bytes, unverified, validate_locked_copy_target,
        validate_owned_directory, widen_identity, DatabaseCopyAttempt, DatabaseLifecycle,
        DatabaseTarget, OwnedDirectoryTarget, PublicationStep, SelectedDatabaseLifecycle,
    };
    use crate::kv::owner::{DatabaseOwner, TableFile};
    use crate::{lock::PathLock, StorageError};

    /// The directory the engine makes, and the name it stages it under.
    const CHILD: &str = "checkpoint";
    const CHILD_TEMPORARY: &str = "checkpoint.tmp";
    /// Where `CURRENT` waits while the rest moves, so no half-moved store ever names a manifest.
    const HIDDEN: &str = "CURRENT.pending";

    /// What the call does with the staging directory after a failure.
    enum Fate {
        /// Empty the child if this call holds it, then remove the staging directory when no child
        /// name remains.
        Dispose,
        /// Remove nothing and name the staging directory.
        Retain,
        /// The error already says what is known.
        Final,
    }

    type Failure = (StorageError, Fate);

    fn dispose(error: StorageError) -> Failure {
        (error, Fate::Dispose)
    }

    fn retain(error: StorageError) -> Failure {
        (error, Fate::Retain)
    }

    /// This process's claims on the two names the engine may create in the staging directory,
    /// held until the call returns so that no quarantine can be entered through them unclaimed.
    struct ChildNames {
        _directory: PathLock,
        _temporary: PathLock,
    }

    impl ChildNames {
        fn register(owned: &OwnedDirectoryTarget) -> Result<Self, StorageError> {
            let claim = |name: &str| {
                PathLock::acquire(&DatabaseTarget::Missing {
                    path: owned.path.join(name),
                    lock_identity: owned.lock_identity.join(name),
                })
            };
            Ok(Self {
                _directory: claim(CHILD)?,
                _temporary: claim(CHILD_TEMPORARY)?,
            })
        }
    }

    /// The checkpoint directory, open, with the `LOCK` this call created in it and holds.
    struct LockedChild {
        directory: OwnedFd,
        lock: File,
        identity: (u64, u64),
        lock_identity: (u64, u64),
    }

    impl LockedChild {
        /// The name still reaches the held directory, and `LOCK` still reaches the held lock as
        /// its only link.
        fn verify(&self, owned: &OwnedDirectoryTarget) -> Result<(), StorageError> {
            verify_named(owned, self.identity)?;
            let named = statat(&self.directory, "LOCK", AtFlags::SYMLINK_NOFOLLOW)
                .map_err(copy_io_error)?;
            if identity_of(&named) != self.lock_identity || named.st_nlink != 1 {
                return Err(changed());
            }
            Ok(())
        }
    }

    fn changed() -> StorageError {
        StorageError::Io("the checkpoint changed while it was held".to_owned())
    }

    /// The name of the child still reaches the directory with `identity`.
    fn verify_named(
        owned: &OwnedDirectoryTarget,
        identity: (u64, u64),
    ) -> Result<(), StorageError> {
        let named =
            statat(&owned.pin.0, CHILD, AtFlags::SYMLINK_NOFOLLOW).map_err(copy_io_error)?;
        if identity_of(&named) == identity {
            Ok(())
        } else {
            Err(changed())
        }
    }

    struct State {
        names: Option<ChildNames>,
        child: Option<LockedChild>,
        outcome: BackupOutcome,
        lane_since: Instant,
    }

    fn identity_of(status: &Stat) -> (u64, u64) {
        (widen_identity(status.st_dev), widen_identity(status.st_ino))
    }

    /// Whether nothing is named `name` in the staging directory; a status that cannot be read is
    /// an error, never absence.
    fn absent(owned: &OwnedDirectoryTarget, name: &str) -> Result<bool, StorageError> {
        match statat(&owned.pin.0, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => Ok(false),
            Err(Errno::NOENT) => Ok(true),
            Err(error) => Err(copy_io_error(error)),
        }
    }

    /// Backs up a live store, whose engine `owner` holds `source`, into `destination`. `lane`
    /// takes the write lane by the deadline it is given; the guard it returns is released once
    /// the child is locked and the checkpoint is no longer being read. `cut` reads the commit
    /// the backup will hold, under the lane. Nothing is created before the free-space check
    /// passes. Returns the cut and what was measured.
    pub(crate) fn backup_store<O: DatabaseOwner, L>(
        owner: &O,
        source: &Path,
        destination: &Path,
        bounds: &mut Bounds<'_>,
        lane: impl FnOnce(Instant) -> Result<L, StorageError>,
        cut: impl FnOnce() -> Result<u64, StorageError>,
    ) -> Result<BackupOutcome, StorageError> {
        let (_destination_claim, target) = admit(source, destination)?;
        bounds.reach(BackupStep::Admitted)?;
        let guard = lane(bounds.lane_deadline())?;
        let lane_since = Instant::now();
        bounds.reach(BackupStep::LaneHeld)?;
        let cut = cut()?;
        preflight(owner, source, &target, &mut *bounds.probe)?;
        bounds.reach(BackupStep::Preflighted)?;
        let mut guard = Some(guard);
        let mut attempt = create_attempt(&target, &mut *bounds.probe)?;
        let mut state = State {
            names: None,
            child: None,
            outcome: BackupOutcome {
                commit_seq: cut,
                ..Default::default()
            },
            lane_since,
        };
        let run = run(
            owner,
            source,
            &mut attempt,
            &target,
            bounds,
            &mut guard,
            &mut state,
        );
        match run {
            Ok(()) => Ok(state.outcome),
            Err((error, fate)) => Err(settle(
                &mut attempt,
                error,
                fate,
                state.child.take(),
                &mut *bounds.probe,
            )),
        }
    }

    /// Makes the staging directory; a test may fail the allocation or the pin, or look at the
    /// directory once it exists.
    fn create_attempt(
        target: &DatabaseTarget,
        probe: &mut BackupProbe,
    ) -> Result<DatabaseCopyAttempt, StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        {
            use crate::kv::lifecycle::AttemptStep;
            let injected =
                |step: AttemptStep| StorageError::Io(format!("injected failure at {step:?}"));
            if probe.fail_at == Some(AttemptStep::Allocate) {
                return Err(injected(AttemptStep::Allocate));
            }
            let fail_at = probe.fail_at;
            let attempt =
                DatabaseCopyAttempt::create_store_with(target.lock_identity(), &mut |_| {
                    match fail_at {
                        Some(AttemptStep::Pin) => Err(injected(AttemptStep::Pin)),
                        _ => Ok(()),
                    }
                })?;
            if let Some(hook) = probe.after_attempt_created.as_mut() {
                hook(attempt.staging_path());
            }
            Ok(attempt)
        }
        #[cfg(not(any(test, feature = "fault-injection")))]
        {
            let _ = probe;
            DatabaseCopyAttempt::create_store(target.lock_identity())
        }
    }

    /// Resolves both ends, refuses a destination that is the source, inside it, reached through a
    /// link or already there, and claims the destination before looking at it again.
    fn admit(
        source: &Path,
        destination: &Path,
    ) -> Result<(PathLock, DatabaseTarget), StorageError> {
        let source = SelectedDatabaseLifecycle::resolve_target(source)?;
        let destination = SelectedDatabaseLifecycle::resolve_target(destination)?;
        if source.lock_identity() == destination.lock_identity() {
            return Err(StorageError::Io(format!(
                "backup destination is the source database: {}",
                source.lock_identity().display()
            )));
        }
        if destination
            .lock_identity()
            .starts_with(source.lock_identity())
        {
            return Err(StorageError::Io(format!(
                "backup destination is inside the source: {}",
                destination.path().display()
            )));
        }
        let claim = PathLock::acquire(&destination)?;
        let locked = SelectedDatabaseLifecycle::resolve_target(destination.path())?;
        validate_locked_copy_target(&destination, &locked, "destination")?;
        if path_traverses_symlink(locked.path())? {
            return Err(StorageError::Io(
                "backup destination must not traverse symlinks".to_owned(),
            ));
        }
        if locked.kind().is_some() {
            return Err(StorageError::Io(format!(
                "backup destination already exists: {}",
                locked.path().display()
            )));
        }
        Ok((claim, locked))
    }

    fn check(owned: &OwnedDirectoryTarget) -> Result<(), Failure> {
        validate_owned_directory(&owned.path, owned)
            .map_err(|error| (unverified(error, &owned.path, owned), Fate::Final))
    }

    fn run<O: DatabaseOwner, L>(
        owner: &O,
        source: &Path,
        attempt: &mut DatabaseCopyAttempt,
        target: &DatabaseTarget,
        bounds: &mut Bounds<'_>,
        lane: &mut Option<L>,
        state: &mut State,
    ) -> Result<(), Failure> {
        let owned = attempt.directory_ownership().map_err(retain)?;
        // Looked at at once, but acted on only after the names are claimed and verified absent,
        // which cleanup needs to be safe.
        let allocated = bounds.reach(BackupStep::Allocated);
        for name in [CHILD, CHILD_TEMPORARY] {
            if !absent(owned, name).map_err(retain)? {
                return Err(retain(StorageError::Io(format!(
                    "backup staging already holds {name}"
                ))));
            }
        }
        // Another caller may have claimed or created a name since the check above, and the
        // engine empties a staging name it finds without taking that store's lock. So the names
        // are checked again under this call's claims, and any doubt keeps the directory.
        state.names = Some(ChildNames::register(owned).map_err(retain)?);
        for name in [CHILD, CHILD_TEMPORARY] {
            if !absent(owned, name).map_err(retain)? {
                return Err(retain(StorageError::Io(format!(
                    "backup staging gained {name} before the checkpoint"
                ))));
            }
        }
        allocated.map_err(dispose)?;
        // The hook may have changed the staging directory, so ownership is validated after it
        // and the limit is judged last, immediately before the engine call.
        let before = table_names(owner).map_err(dispose)?;
        bounds.enter(BackupStep::BeforeEngine);
        check(owned)?;
        bounds.judge(BackupStep::BeforeEngine).map_err(dispose)?;
        bounds.probe.engine_calls += 1;
        #[cfg(any(test, feature = "fault-injection"))]
        let injected = bounds.probe.engine_error.take();
        #[cfg(not(any(test, feature = "fault-injection")))]
        let injected: Option<String> = None;
        let engine = match injected {
            #[cfg(any(test, feature = "fault-injection"))]
            Some(status) => Err(owner.checkpoint_status(&status)),
            #[cfg(not(any(test, feature = "fault-injection")))]
            Some(_) => unreachable!("no failure is injected outside tests"),
            None => owner.checkpoint(&owned.path.join(CHILD)),
        };
        // Looked at whatever the engine returned: a staging path renamed away must not be taken
        // for one that was removed.
        match (engine, check(owned)) {
            (engine, Err((invalid, fate))) => {
                return Err(match engine {
                    Err(error) => (StorageError::Io(format!("{error}; {invalid}")), fate),
                    Ok(()) => (invalid, fate),
                })
            }
            (Err(error), Ok(())) => return Err(dispose(error)),
            (Ok(()), Ok(())) => {}
        }
        // The hook may have changed the directory again, so it is validated once more.
        bounds.observe(BackupStep::EngineDone);
        check(owned)?;
        let child = state.child.insert(lock_child(owned).map_err(retain)?);
        child.verify(owned).map_err(retain)?;
        bounds.observe(BackupStep::ChildLocked);
        bounds.reach(BackupStep::EngineReturned).map_err(dispose)?;
        bounds.reach(BackupStep::Inspect).map_err(dispose)?;
        let fail_properties = faults(bounds.probe).properties;
        inspect(
            owner,
            source,
            owned,
            child,
            &before,
            fail_properties,
            &mut state.outcome,
        )?;
        // The checkpoint is complete and held by this call, so writers may proceed.
        drop(lane.take());
        state.outcome.lane_held = state.lane_since.elapsed();
        bounds.observe(BackupStep::LaneReleased);
        bounds.reach(BackupStep::MoveUp).map_err(dispose)?;
        move_up(owned, child, bounds)?;
        if let Some(child) = state.child.take() {
            empty_and_remove_child(owned, child, false, bounds.probe).map_err(retain)?;
        }
        bounds.observe(BackupStep::MovedUp);
        bounds.reach(BackupStep::Flush).map_err(dispose)?;
        attempt
            .finish_payload_with(&mut |_| flush_fault(bounds.probe))
            .map_err(dispose)?;
        bounds.reach(BackupStep::Publish).map_err(dispose)?;
        attempt
            .publish_with(target.path(), target.lock_identity(), &mut |step, path| {
                #[cfg(any(test, feature = "fault-injection"))]
                if let Some(hook) = bounds.probe.at_publication.as_mut() {
                    hook(step, path)?;
                }
                #[cfg(not(any(test, feature = "fault-injection")))]
                let _ = path;
                if step == PublicationStep::ParentFlush {
                    bounds.observe(BackupStep::AfterRename);
                    if bounds.probe.expire_after_publish {
                        bounds.probe.expired = true;
                    }
                }
                Ok(())
            })
            .map_err(dispose)
    }

    /// The failures a test asked for, none outside tests.
    #[derive(Clone, Copy, Default)]
    struct Faults {
        child_removal: bool,
        flush: bool,
        properties: bool,
    }

    fn faults(probe: &BackupProbe) -> Faults {
        #[cfg(any(test, feature = "fault-injection"))]
        return Faults {
            child_removal: probe.fail_child_removal,
            flush: probe.fail_flush,
            properties: probe.fail_properties,
        };
        #[cfg(not(any(test, feature = "fault-injection")))]
        {
            let _ = probe;
            Faults::default()
        }
    }

    fn flush_fault(probe: &BackupProbe) -> Result<(), StorageError> {
        match faults(probe).flush {
            true => Err(StorageError::Io("injected failure flushing".to_owned())),
            false => Ok(()),
        }
    }

    /// The names of the table files the engine holds live.
    fn table_names<O: DatabaseOwner>(owner: &O) -> Result<HashSet<String>, StorageError> {
        Ok(owner
            .live_table_files()?
            .into_iter()
            .map(|file| file.name)
            .collect())
    }

    /// Counts and sizes the checkpoint's files under the lane, by status only. A
    /// file is linked when it has another link or the source, listed again after the engine
    /// returned, holds the same device and inode under the same name; the staging directory's own lock is counted once,
    /// as copied, and the child's lock not at all.
    fn inspect<O: DatabaseOwner>(
        owner: &O,
        source: &Path,
        owned: &OwnedDirectoryTarget,
        child: &LockedChild,
        before: &HashSet<String>,
        fail_properties: bool,
        outcome: &mut BackupOutcome,
    ) -> Result<(), Failure> {
        child.verify(owned).map_err(retain)?;
        let directory = open(source, directory_flags(), Mode::empty())
            .map_err(copy_io_error)
            .map_err(dispose)?;
        let mut listed = HashMap::new();
        for entry in Dir::read_from(&directory)
            .map_err(copy_io_error)
            .map_err(dispose)?
        {
            let entry = entry.map_err(copy_io_error).map_err(dispose)?;
            // A file the source removed since it was listed has no counterpart to match.
            match statat(&directory, entry.file_name(), AtFlags::SYMLINK_NOFOLLOW) {
                Ok(status) => {
                    listed.insert(entry.file_name().to_bytes().to_vec(), identity_of(&status));
                }
                Err(Errno::NOENT) => {}
                Err(error) => return Err(dispose(copy_io_error(error))),
            }
        }
        let (mut size, mut linked, mut copied) = (0u64, 0u64, 0u64);
        // What the call cannot establish about the child it holds keeps the staging directory.
        for entry in Dir::read_from(&child.directory)
            .map_err(copy_io_error)
            .map_err(retain)?
        {
            let entry = entry.map_err(copy_io_error).map_err(retain)?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b".." | b"LOCK") {
                continue;
            }
            let status = statat(&child.directory, name, AtFlags::SYMLINK_NOFOLLOW)
                .map_err(copy_io_error)
                .map_err(retain)?;
            if !FileType::from_raw_mode(status.st_mode).is_file() {
                continue;
            }
            size =
                add(&[size, u64::try_from(status.st_size).unwrap_or(u64::MAX)]).map_err(dispose)?;
            if status.st_nlink > 1 || listed.get(name.to_bytes()) == Some(&identity_of(&status)) {
                linked += 1;
            } else {
                copied += 1;
            }
        }
        let lock = owned
            .lock
            .as_ref()
            .ok_or_else(|| retain(StorageError::Io("the staging lock is not held".to_owned())))?;
        let lock = fstat(lock).map_err(copy_io_error).map_err(retain)?;
        size = add(&[size, u64::try_from(lock.st_size).unwrap_or(u64::MAX)]).map_err(dispose)?;
        let after = match fail_properties {
            true => Err(StorageError::Io(
                "injected failure reading tables".to_owned(),
            )),
            false => owner.live_table_files(),
        }
        .map_err(dispose)?;
        outcome.size_bytes = size;
        outcome.files_linked = linked;
        outcome.files_copied = copied + 1;
        outcome.new_level0_file_observed = new_level0(before, &after);
        Ok(())
    }

    /// Whether the engine holds a level-0 table that was not there before.
    pub(super) fn new_level0(before: &HashSet<String>, after: &[TableFile]) -> bool {
        after
            .iter()
            .any(|file| file.level == 0 && !before.contains(&file.name))
    }

    /// The least a backup must find free, as an estimate: the engine's memtables, which the
    /// checkpoint flushes into new table files, the write-ahead log and the manifest and options
    /// files. When the store and its destination are on different devices the engine copies
    /// every file, so the destination needs the whole store as well, and the source's device
    /// still needs the flush. Nothing is created and no file is opened.
    fn preflight<O: DatabaseOwner>(
        owner: &O,
        source: &Path,
        target: &DatabaseTarget,
        probe: &mut BackupProbe,
    ) -> Result<(), StorageError> {
        let parent = target.lock_identity().parent().ok_or_else(|| {
            StorageError::Io("backup destination has no parent directory".to_owned())
        })?;
        let memtables = match probe.memtable_bytes {
            Some(overridden) => overridden,
            None => Some(owner.memtable_bytes()?),
        }
        .ok_or_else(|| StorageError::Io("the engine reported no memtable size".to_owned()))?;
        let (wal, files) = inventory(source, probe)?;
        let incoming = add(&[memtables, wal, files])?;
        let same = match probe.same_device {
            Some(same) => same,
            None => {
                stat(source).map_err(copy_io_error)?.st_dev
                    == stat(parent).map_err(copy_io_error)?.st_dev
            }
        };
        let free = |overridden: Option<u64>, path: &Path| match overridden {
            Some(bytes) => Ok(bytes),
            None => bytes_available(path),
        };
        let mut checks = vec![];
        if same {
            checks.push((
                "destination",
                free(probe.destination_free_bytes, parent)?,
                incoming,
            ));
        } else {
            let copied = add(&[database_physical_bytes(source)?, incoming])?;
            checks.push((
                "destination",
                free(probe.destination_free_bytes, parent)?,
                copied,
            ));
            checks.push(("source", free(probe.source_free_bytes, source)?, incoming));
        }
        require(probe, &checks)
    }

    /// The bytes of the write-ahead-log files and of the manifest, options and `CURRENT` files in
    /// `source`, by status without following links. The engine deletes obsolete logs, manifests
    /// and options files in the background, so one that is gone once listed is not counted.
    fn inventory(source: &Path, probe: &mut BackupProbe) -> Result<(u64, u64), StorageError> {
        #[cfg(not(any(test, feature = "fault-injection")))]
        let _ = probe;
        let directory = open(source, directory_flags(), Mode::empty()).map_err(copy_io_error)?;
        let (mut wal, mut files) = (0, 0);
        for entry in Dir::read_from(&directory).map_err(copy_io_error)? {
            let entry = entry.map_err(copy_io_error)?;
            let name = entry.file_name();
            let Some(is_wal) = classify(name.to_bytes()) else {
                continue;
            };
            #[cfg(any(test, feature = "fault-injection"))]
            if let Some(hook) = probe.at_source_file.as_mut() {
                hook(&source.join(std::ffi::OsStr::from_bytes(name.to_bytes())));
            }
            let status = match statat(&directory, name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(status) => status,
                Err(Errno::NOENT) => continue,
                Err(error) => return Err(copy_io_error(error)),
            };
            if !FileType::from_raw_mode(status.st_mode).is_file() {
                continue;
            }
            let size = u64::try_from(status.st_size)
                .map_err(|_| StorageError::Io(format!("{name:?} has a negative size")))?;
            if is_wal {
                wal = add(&[wal, size])?;
            } else {
                files = add(&[files, size])?;
            }
        }
        Ok((wal, files))
    }

    /// `Some(true)` for a write-ahead log, `Some(false)` for a manifest, options or `CURRENT`
    /// file, and `None` for any other name, judged on the raw bytes so a name that is not UTF-8
    /// is still counted.
    pub(super) fn classify(name: &[u8]) -> Option<bool> {
        if name.ends_with(b".log") {
            Some(true)
        } else if name == b"CURRENT"
            || name.starts_with(b"MANIFEST-")
            || name.starts_with(b"OPTIONS-")
        {
            Some(false)
        } else {
            None
        }
    }

    /// Free bytes an unprivileged writer has on the device holding `path`.
    fn bytes_available(path: &Path) -> Result<u64, StorageError> {
        let status = statvfs(path).map_err(copy_io_error)?;
        unprivileged_free_bytes(&status)
            .ok_or_else(|| StorageError::Io(format!("free space of {} overflowed", path.display())))
    }

    fn add(parts: &[u64]) -> Result<u64, StorageError> {
        parts
            .iter()
            .try_fold(0u64, |sum, part| sum.checked_add(*part))
            .ok_or_else(|| StorageError::Io(format!("backup size estimate overflowed: {parts:?}")))
    }

    /// Refuses when the free bytes of a device, as `(device, free, estimate)`, fall short of the
    /// estimate and its margin: a thirty-second of the estimate, and at least a mebibyte. Every
    /// check is evaluated and recorded before the first shortage is returned.
    fn require(
        probe: &mut BackupProbe,
        checks: &[(&'static str, u64, u64)],
    ) -> Result<(), StorageError> {
        let mut refusal = None;
        for &(device, free, estimate) in checks {
            let required = add(&[estimate, (estimate / 32).max(1 << 20)])?;
            probe.space_checks.push(SpaceCheck {
                device,
                free,
                estimate,
                required,
            });
            if free < required && refusal.is_none() {
                refusal = Some(StorageError::Io(format!(
                    "not enough free space for a backup on the {device} device: {free} bytes \
                     free, {required} needed ({estimate} estimated, plus a margin)"
                )));
            }
        }
        refusal.map_or(Ok(()), Err)
    }

    /// Opens the checkpoint directory and creates, locks and verifies a `LOCK` in it. The create
    /// is exclusive, so a `LOCK` that was already there is never opened.
    fn lock_child(owned: &OwnedDirectoryTarget) -> Result<LockedChild, StorageError> {
        let parent = &owned.pin.0;
        let directory =
            openat(parent, CHILD, directory_flags(), Mode::empty()).map_err(copy_io_error)?;
        let status = fstat(&directory).map_err(copy_io_error)?;
        if status.st_dev != fstat(parent).map_err(copy_io_error)?.st_dev {
            return Err(StorageError::Io(
                "the checkpoint is not on the staging device".to_owned(),
            ));
        }
        let flags =
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let lock = File::from(
            openat(&directory, "LOCK", flags, Mode::from_raw_mode(0o600)).map_err(copy_io_error)?,
        );
        fcntl_lock(&lock, FlockOperation::NonBlockingLockExclusive).map_err(copy_io_error)?;
        let held = fstat(&lock).map_err(copy_io_error)?;
        ensure_lock_shape(&held, &owned.path.join(CHILD).join("LOCK"))?;
        let named = statat(&directory, "LOCK", AtFlags::SYMLINK_NOFOLLOW).map_err(copy_io_error)?;
        if identity_of(&named) != identity_of(&held) {
            return Err(StorageError::Io(
                "the checkpoint's LOCK changed while it was locked".to_owned(),
            ));
        }
        if !absent(owned, CHILD_TEMPORARY)? {
            return Err(StorageError::Io(format!(
                "the engine left {CHILD_TEMPORARY} beside the checkpoint"
            )));
        }
        Ok(LockedChild {
            directory,
            lock,
            identity: identity_of(&status),
            lock_identity: identity_of(&held),
        })
    }

    fn move_entry(
        from: &impl AsFd,
        from_name: &str,
        to: &impl AsFd,
        to_name: &str,
    ) -> Result<(), StorageError> {
        renameat_with(from, from_name, to, to_name, RenameFlags::NOREPLACE).map_err(copy_io_error)
    }

    /// Validates every entry of the child first, then moves them into the staging directory with
    /// `CURRENT` last, so the staging directory names no manifest until all its files are there.
    ///
    /// A failure of ownership (the lock is missing or is not the held one, the child or its lock
    /// was replaced) keeps the staging directory; a refused entry, or a failed move, under the
    /// verified lock is disposed of, which verifies ownership again first.
    fn move_up(
        owned: &OwnedDirectoryTarget,
        child: &LockedChild,
        bounds: &mut Bounds<'_>,
    ) -> Result<(), Failure> {
        let refuse = |name: &str, reason: &str| {
            dispose(StorageError::Io(format!(
                "checkpoint entry {name:?} {reason}"
            )))
        };
        let mut payload = Vec::new();
        let mut lock_seen = false;
        for entry in Dir::read_from(&child.directory)
            .map_err(copy_io_error)
            .map_err(retain)?
        {
            let entry = entry.map_err(copy_io_error).map_err(retain)?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            let status = statat(&child.directory, name, AtFlags::SYMLINK_NOFOLLOW)
                .map_err(copy_io_error)
                .map_err(retain)?;
            if name.to_bytes() == b"LOCK" {
                if identity_of(&status) != child.lock_identity {
                    return Err(retain(StorageError::Io(
                        "checkpoint entry \"LOCK\" is not the lock this call holds".to_owned(),
                    )));
                }
                lock_seen = true;
                continue;
            }
            let Ok(text) = name.to_str() else {
                return Err(refuse(&name.to_string_lossy(), "is not valid UTF-8"));
            };
            if !FileType::from_raw_mode(status.st_mode).is_file()
                || !SelectedDatabaseLifecycle::checkpoint_name_allowed(text)
            {
                return Err(refuse(text, "is not an engine file"));
            }
            if text == "CURRENT" && status.st_size == 0 {
                return Err(refuse(text, "is empty"));
            }
            payload.push(text.to_owned());
        }
        if !lock_seen {
            return Err(retain(StorageError::Io(
                "checkpoint entry \"LOCK\" is missing from the checkpoint".to_owned(),
            )));
        }
        if !payload.iter().any(|name| name == "CURRENT") {
            return Err(refuse("CURRENT", "is missing"));
        }
        child.verify(owned).map_err(retain)?;
        bounds.observe(BackupStep::BeforeHide);
        // The hook may have changed the child or its lock, so it is established again.
        child.verify(owned).map_err(retain)?;
        let from = &child.directory;
        move_entry(from, "CURRENT", from, HIDDEN).map_err(dispose)?;
        bounds.observe(BackupStep::AfterHide);
        for name in payload.iter().filter(|name| *name != "CURRENT") {
            move_entry(from, name, &owned.pin.0, name).map_err(dispose)?;
        }
        move_entry(from, HIDDEN, &owned.pin.0, "CURRENT").map_err(dispose)
    }

    /// Removes the child under the lock this call holds. On a failure route `CURRENT` goes first,
    /// so a child that is left cannot be opened as a store. The lock is unlinked with the rest
    /// through the held descriptor and closed afterwards; nothing here opens a file by name.
    fn empty_and_remove_child(
        owned: &OwnedDirectoryTarget,
        child: LockedChild,
        failure: bool,
        probe: &mut BackupProbe,
    ) -> Result<(), StorageError> {
        child.verify(owned)?;
        if failure {
            for name in ["CURRENT", HIDDEN] {
                match unlinkat(&child.directory, name, AtFlags::empty()) {
                    Ok(()) | Err(Errno::NOENT) => {}
                    Err(error) => return Err(copy_io_error(error)),
                }
            }
            super::tell(probe, BackupStep::CurrentUnlinked);
            // Nothing is removed on the strength of what held before the hook ran.
            child.verify(owned)?;
            if faults(probe).child_removal {
                return Err(StorageError::Io(
                    "injected failure emptying the checkpoint".to_owned(),
                ));
            }
        }
        let LockedChild {
            directory,
            lock,
            identity,
            ..
        } = child;
        let parent = &owned.pin.0;
        remove_open_directory_contents(
            &directory,
            &owned.path.join(CHILD),
            false,
            &mut |_| Ok(()),
        )?;
        drop(lock);
        verify_named(owned, identity)?;
        unlinkat(parent, CHILD, AtFlags::REMOVEDIR).map_err(copy_io_error)?;
        if absent(owned, CHILD)? && absent(owned, CHILD_TEMPORARY)? {
            Ok(())
        } else {
            Err(changed())
        }
    }

    /// The error of a failed backup, with the staging directory dealt with as `fate` says. The
    /// directory is removed only when no child name remains; otherwise it is kept and named.
    fn settle(
        attempt: &mut DatabaseCopyAttempt,
        mut error: StorageError,
        mut fate: Fate,
        child: Option<LockedChild>,
        probe: &mut BackupProbe,
    ) -> StorageError {
        let Ok((path, identity)) = attempt
            .directory_ownership()
            .map(|owned| (owned.path.clone(), owned.identity))
        else {
            return error;
        };
        // Whatever failed before publication, a staging directory that was swapped or moved away
        // is not removed or taken for one already gone: it is reported as it is found. A
        // published attempt has no staging registration and is rolled back instead.
        if matches!(fate, Fate::Dispose) {
            let staged = attempt
                .directory_ownership()
                .ok()
                .filter(|owned| owned.registration.is_some());
            if let Some(Err((invalid, _))) = staged.map(check) {
                return StorageError::Io(format!("{error}; {invalid}"));
            }
        }
        let held = child.filter(|_| matches!(fate, Fate::Dispose));
        if let Some(child) = held {
            let removal = attempt
                .directory_ownership()
                .and_then(|owned| empty_and_remove_child(owned, child, true, probe));
            if let Err(removal) = removal {
                error = StorageError::Io(format!(
                    "{error}; removing the checkpoint failed: {removal}"
                ));
                fate = Fate::Retain;
            }
        }
        let children_gone = || {
            attempt.directory_ownership().is_ok_and(|owned| {
                absent(owned, CHILD).unwrap_or(false)
                    && absent(owned, CHILD_TEMPORARY).unwrap_or(false)
            })
        };
        match fate {
            Fate::Final => error,
            Fate::Dispose if children_gone() => {
                // The hook may put a checkpoint name back, so the names are looked at after it.
                #[cfg(any(test, feature = "fault-injection"))]
                if let Some(hook) = probe.before_cleanup.as_mut() {
                    hook(attempt.staging_path());
                    if !children_gone() {
                        return retained_or_unknown(error, &path, identity);
                    }
                }
                copy_failure_with_cleanup(error, attempt, &mut |attempt| {
                    #[cfg(any(test, feature = "fault-injection"))]
                    {
                        let mut at = |step, path: &Path| match probe.at_publication.as_mut() {
                            Some(hook) => hook(step, path),
                            None => Ok(()),
                        };
                        attempt.cleanup_with(&mut at)
                    }
                    #[cfg(not(any(test, feature = "fault-injection")))]
                    attempt.cleanup()
                })
            }
            Fate::Dispose | Fate::Retain => retained_or_unknown(error, &path, identity),
        }
    }
}

#[cfg(all(
    test,
    any(target_vendor = "apple", target_os = "linux", target_os = "android")
))]
mod classify_tests {
    use super::anchored::{classify, new_level0};
    use crate::kv::owner::TableFile;
    use std::{collections::HashSet, ffi::OsStr, os::unix::ffi::OsStrExt};

    #[test]
    fn only_a_new_table_at_level_zero_counts() {
        let table = |name: &str, level| TableFile {
            name: name.to_owned(),
            level,
        };
        let before = HashSet::from(["1.sst".to_owned()]);
        assert!(new_level0(&before, &[table("1.sst", 0), table("2.sst", 0)]));
        assert!(!new_level0(
            &before,
            &[table("1.sst", 0), table("2.sst", 1)]
        ));
        assert!(!new_level0(
            &before,
            &[table("1.sst", 0), table("3.sst", 6)]
        ));
        assert!(!new_level0(&before, &[table("1.sst", 0)]));
    }

    #[test]
    fn names_are_judged_on_their_raw_bytes() {
        let odd = OsStr::from_bytes(b"\xff\xfe.log");
        assert_eq!(classify(odd.as_bytes()), Some(true));
        assert_eq!(classify(b"000012.log"), Some(true));
        assert_eq!(classify(b"MANIFEST-000005"), Some(false));
        assert_eq!(classify(b"OPTIONS-\xff"), Some(false));
        assert_eq!(classify(b"CURRENT"), Some(false));
        assert_eq!(classify(b"CURRENT.pending"), None);
        assert_eq!(classify(b"000012.sst"), None);
    }
}
