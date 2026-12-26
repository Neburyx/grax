//! The RocksDB fault decorator: an armed [`FaultPlan`] is consulted at three kinds of place. A
//! create step either fails the create there or, armed as an abort, publishes a marker beside the
//! target and ends the process. Before the leaf is reserved nothing exists to clean up. After it is
//! reserved the failure takes the ordinary cleanup of the reservation. After the engine has created
//! the store, and after the initialization commit is durable, the failure leaves what is on disk:
//! an unfinished store in the first case, a complete one in the second. At the commit boundary,
//! after every write of the commit is pending and before the engine commit, a refusal applies
//! nothing and a panic unwinds through Grax's own frames only. One fault sits after the engine
//! commit of a write session: the commit has applied and the call reports a failure. It models
//! "applied, then reported as failed" and nothing else; a partial sync or a partly applied batch is
//! not modeled. A maintenance run parks at an armed hold once its lane is held, once reads are
//! closed, inside its run, between a family's flush and its compaction and just after its write
//! lane is released, and the figures of its report answer from armed values where a test set them,
//! and the result of a flush or compaction step is replaced by an armed failure, and a run can be
//! armed to stop right after a step passed its check, by cancelling its token or, without one, by
//! spending its limit, and the step itself can be armed to panic. A backup parks at an armed hold
//! once it has the write lane, and a checkpoint just before the engine is asked for it. Every item
//! is test or fault-injection surface.

#[cfg(any(test, feature = "fault-injection"))]
use rocksdb::{ErrorKind, FlushOptions};

#[cfg(any(test, feature = "fault-injection"))]
use crate::{
    kv::{
        family::CfId,
        fault::{
            CloseFaultPoint, CommitFailure, CreateAction, CreateStep, FaultPlan, FaultSite,
            FaultStatusKind, MaintenancePoint, MaintenanceStep, OpenRecordAction, OpenRecordStep,
        },
        lifecycle::DatabaseTarget,
        owner::{RunStage, WaitFailure},
    },
    shutdown::CloseStep,
    StorageError,
};

#[cfg(any(test, feature = "fault-injection"))]
use super::definitions::{create_native, create_reserved_around, StoreResources};
#[cfg(any(test, feature = "fault-injection"))]
use super::owner::RunControl;
#[cfg(any(test, feature = "fault-injection"))]
use super::{
    definitions::NativeTxn, shutdown::wait_failure_of_kind, status::Site, RocksDatabaseOwner,
};
#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::owner::StoreOptions;

#[cfg(any(test, feature = "fault-injection"))]
impl RocksDatabaseOwner {
    /// Creates a store as `create` does and hands it `plan`, so the initialization commit is the
    /// first one the plan sees. The options size the engine's cache and write buffers.
    pub(crate) fn create_with_fault_plan_for_test(
        target: &DatabaseTarget,
        options: impl Into<StoreOptions>,
        plan: FaultPlan,
    ) -> Result<Self, StorageError> {
        let options = options.into();
        let resources = StoreResources::new(&options);
        let wal_flush_trigger_bytes = options.wal_flush_trigger_bytes;
        let step = |step: CreateStep| perform_create_step(&plan, step);
        step(CreateStep::BeforeReservation)?;
        let native = create_reserved_around(
            target.path(),
            || step(CreateStep::AfterReservation),
            |path| create_native(path, wal_flush_trigger_bytes, &resources),
            || step(CreateStep::AfterEngineCreate),
        )?;
        let mut owner = Self::from_native(native, resources);
        owner.faults = Some(plan);
        Ok(owner)
    }

    /// Parks the calling maintenance run if its plan armed a hold at `point`.
    pub(crate) fn pause_maintenance_for_test(&self, point: MaintenancePoint) {
        if let Some(plan) = &self.faults {
            plan.pause_maintenance_at(point);
        }
    }

    /// Parks the calling backup if its plan armed a hold.
    pub(crate) fn pause_backup_for_test(&self) {
        if let Some(plan) = &self.faults {
            plan.pause_backup();
        }
    }

    /// Parks the calling checkpoint if its plan armed a hold.
    pub(super) fn pause_checkpoint_for_test(&self) {
        if let Some(plan) = &self.faults {
            plan.pause_checkpoint();
        }
    }

    /// Runs the limit out right after a step of this kind passed its check, if the plan armed it.
    pub(super) fn expire_after_admission(&self, control: &mut RunControl, stage: RunStage) {
        let step = match stage {
            RunStage::Flush => MaintenanceStep::Flush,
            RunStage::Compaction => MaintenanceStep::Compaction,
        };
        if self
            .faults
            .as_ref()
            .is_some_and(|plan| plan.take_run_expiry(step))
        {
            control.run_out();
        }
    }

    /// What a step's engine result becomes: the result itself, or the failure the plan armed for
    /// this step, classified at the step's own site as a real status of that kind would be.
    pub(super) fn step_result(
        &self,
        step: MaintenanceStep,
        site: Site,
        result: Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        if self
            .faults
            .as_ref()
            .is_some_and(|plan| plan.take_step_panic(step))
        {
            panic!("planted in a maintenance step");
        }
        match self
            .faults
            .as_ref()
            .and_then(|plan| plan.take_step_failure(step))
        {
            Some((kind, message)) => Err(self.latch.classify(&engine_kind(kind), &message, site)),
            None => result,
        }
    }

    /// Hands an already opened owner `plan`, before the open writes its record.
    pub(crate) fn attach_fault_plan_for_test(&mut self, plan: FaultPlan) {
        self.faults = Some(plan);
    }

    /// Reports a status of `kind` at `site` as the engine would, through the store's latch.
    pub(crate) fn report_status_for_test(
        &self,
        kind: FaultStatusKind,
        message: &str,
        site: FaultSite,
    ) -> StorageError {
        let site = match site {
            FaultSite::Commit => Site::Commit,
            FaultSite::Write => Site::Write,
            FaultSite::Read => Site::Read,
            FaultSite::Measure => Site::Measure,
            FaultSite::Checkpoint => Site::Checkpoint,
            FaultSite::LogSync => Site::LogSync,
            FaultSite::Flush => Site::Flush,
            FaultSite::Compaction => Site::Compact,
        };
        self.latch.classify(&engine_kind(kind), message, site)
    }

    /// Makes [`DatabaseOwner::storage_health`](crate::kv::owner::DatabaseOwner::storage_health)
    /// report `signal` in place of the engine's stall figures; `None` reads the engine again.
    pub(crate) fn force_stall_signal_for_test(&self, signal: Option<crate::StallSignal>) {
        *self
            .forced_stall
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = signal;
    }

    pub(crate) fn force_read_failures_for_test(&self, fail: bool) {
        self.latch.force_read_failures(fail);
    }

    /// Changes the level-0 file counts at which one family compacts, delays writes and stops them.
    pub(crate) fn set_level0_triggers_for_test(
        &self,
        family: &str,
        compaction: u32,
        slowdown: u32,
        stop: u32,
    ) -> Result<(), StorageError> {
        let handle = self
            .inner
            .cf_handle(family)
            .ok_or_else(|| StorageError::Io(format!("column family {family} is not open")))?;
        let (compaction, slowdown, stop) = (
            compaction.to_string(),
            slowdown.to_string(),
            stop.to_string(),
        );
        self.inner
            .set_options_cf(
                &handle,
                &[
                    ("level0_file_num_compaction_trigger", compaction.as_str()),
                    ("level0_slowdown_writes_trigger", slowdown.as_str()),
                    ("level0_stop_writes_trigger", stop.as_str()),
                ],
            )
            .map_err(|error| self.latch.engine_status(&error, Site::Measure))
    }

    /// Flushes every family that holds unflushed rows, as one atomic flush.
    pub(crate) fn flush_families_for_test(&self) -> Result<(), StorageError> {
        let handles = CfId::ALL
            .into_iter()
            .map(|family| self.family_handle(family))
            .collect::<Result<Vec<_>, _>>()?;
        let handles: Vec<_> = handles.iter().collect();
        self.inner
            .flush_cfs_opt(&handles, &FlushOptions::default())
            .map_err(|error| self.latch.engine_status(&error, Site::Flush))
    }

    /// Does what the plan armed for this step of the open's record.
    pub(super) fn open_record_step(&self, step: OpenRecordStep) -> Result<(), StorageError> {
        let armed = self
            .faults
            .as_ref()
            .and_then(|plan| plan.take_open_record(step));
        match armed {
            None => Ok(()),
            Some(OpenRecordAction::Fail) => {
                let site = match step {
                    OpenRecordStep::BeforeWrite => Site::Write,
                    OpenRecordStep::BeforeFlush | OpenRecordStep::AfterFlush => Site::Flush,
                };
                Err(self
                    .latch
                    .classify(&ErrorKind::IOError, "injected open record failure", site))
            }
            Some(OpenRecordAction::Abort(marker)) => {
                publish_marker(&marker, step)?;
                std::process::abort()
            }
        }
    }

    /// Runs what the owner's own plan armed for a create step that comes after the owner is built.
    pub(crate) fn create_step_for_test(&self, step: CreateStep) -> Result<(), StorageError> {
        match &self.faults {
            Some(plan) => perform_create_step(plan, step),
            None => Ok(()),
        }
    }
}

/// Does what the plan armed for `step`: nothing, an injected failure, or a marker followed by the
/// end of the process.
#[cfg(any(test, feature = "fault-injection"))]
fn perform_create_step(plan: &FaultPlan, step: CreateStep) -> Result<(), StorageError> {
    match plan.take_create_step(step) {
        None => Ok(()),
        Some(CreateAction::Fail) => Err(StorageError::Io(format!(
            "injected create failure at {step:?}"
        ))),
        Some(CreateAction::Abort(marker)) => {
            publish_marker(&marker, step)?;
            std::process::abort()
        }
        Some(CreateAction::PlantUnusableLock(store)) => std::fs::create_dir(store.join("LOCK"))
            .map_err(|error| StorageError::Io(format!("plant lock: {error}"))),
    }
}

/// Writes `marker` so that a reader never sees it half written: a synced temporary file renamed
/// into place, then the directory synced. A failure is an error, so a process that could not
/// publish never aborts as if it had.
#[cfg(any(test, feature = "fault-injection"))]
fn publish_marker(
    marker: &std::path::Path,
    step: impl std::fmt::Debug,
) -> Result<(), StorageError> {
    use std::io::Write;
    let fail =
        |error: std::io::Error| StorageError::Io(format!("marker {}: {error}", marker.display()));
    let mut temporary = marker.as_os_str().to_owned();
    temporary.push(".tmp");
    let temporary = std::path::PathBuf::from(temporary);
    let mut file = std::fs::File::create(&temporary).map_err(fail)?;
    file.write_all(format!("{step:?}").as_bytes())
        .map_err(fail)?;
    file.sync_all().map_err(fail)?;
    std::fs::rename(&temporary, marker).map_err(fail)?;
    let parent = marker
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    std::fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(fail)
}

/// The engine status kind an injected neutral kind stands for.
#[cfg(any(test, feature = "fault-injection"))]
fn engine_kind(kind: FaultStatusKind) -> ErrorKind {
    match kind {
        FaultStatusKind::Io => ErrorKind::IOError,
        FaultStatusKind::Corruption => ErrorKind::Corruption,
        FaultStatusKind::Busy => ErrorKind::Busy,
        FaultStatusKind::TryAgain => ErrorKind::TryAgain,
        FaultStatusKind::Incomplete => ErrorKind::Incomplete,
        FaultStatusKind::TimedOut => ErrorKind::TimedOut,
    }
}

#[cfg(any(test, feature = "fault-injection"))]
impl RocksDatabaseOwner {
    /// The faults past the engine's commit: it has applied, and the caller is told it failed, or
    /// gets no result at all.
    pub(super) fn after_commit(&self) -> Result<(), StorageError> {
        if self
            .faults
            .as_ref()
            .is_some_and(FaultPlan::take_after_commit_panic)
        {
            panic!("injected panic after the commit applied (neutral fault plan)");
        }
        let armed = self
            .faults
            .as_ref()
            .is_some_and(FaultPlan::take_after_commit_failure);
        match armed {
            true => Err(StorageError::Io(
                "simulated failure after the commit applied (neutral fault plan)".to_owned(),
            )),
            false => Ok(()),
        }
    }

    /// Runs the plan's armed faults against one pending commit, in a fixed order.
    pub(super) fn before_commit(&self, txn: &NativeTxn<'_>) -> Result<(), StorageError> {
        let Some(plan) = &self.faults else {
            return Ok(());
        };
        match plan.take_commit_failure() {
            None => {}
            Some(CommitFailure::Payload(payload)) => return Err(StorageError::Io(payload)),
            Some(CommitFailure::Status { kind, message }) => {
                // Always at the commit site, also when the plan is consumed by the initialization
                // commit, so the guarded call at both commit sites stays as it is.
                return Err(self
                    .latch
                    .classify(&engine_kind(kind), &message, Site::Commit));
            }
        }
        // A budget rejects only a length above what remains, so the charge must never be zero: the
        // pending batch has a positive size even for the smallest commit.
        if plan.check_no_space_budget(txn.get_writebatch().size_in_bytes() as u64) {
            return Err(self.latch.classify(
                &ErrorKind::IOError,
                "IO error: No space left on device",
                Site::Commit,
            ));
        }
        if plan.check_intermittent_failure() {
            return Err(StorageError::Io(
                "simulated transient I/O failure (neutral fault plan)".to_owned(),
            ));
        }
        plan.wait_if_blocked();
        plan.check_commit_panic();
        plan.check_panic_at_durability_stage();
        Ok(())
    }
}

#[cfg(any(test, feature = "fault-injection"))]
impl RocksDatabaseOwner {
    /// Runs the plan's armed faults at the head of a close's log sync: a panic, or a failure the
    /// sync would classify as it classifies a real one.
    pub(super) fn close_sync_hook(&self) -> Result<(), StorageError> {
        let Some(plan) = &self.faults else {
            return Ok(());
        };
        if plan.take_close_panic(CloseFaultPoint::SyncLog) {
            panic!("injected panic before the close's log sync");
        }
        if plan.take_close_sync_failure() {
            return Err(self.latch.classify(
                &ErrorKind::IOError,
                "injected log sync failure",
                Site::LogSync,
            ));
        }
        Ok(())
    }

    /// Runs the plan's armed faults at the head of a close's flush request: a panic, or a failure
    /// classified as a real flush failure is.
    pub(super) fn close_flush_hook(&self) -> Result<(), StorageError> {
        let Some(plan) = &self.faults else {
            return Ok(());
        };
        if plan.take_close_panic(CloseFaultPoint::FlushMemtables) {
            panic!("injected panic before the close's flush request");
        }
        if plan.take_close_flush_failure() {
            return Err(self.latch.classify(
                &ErrorKind::IOError,
                "injected flush failure",
                Site::Flush,
            ));
        }
        Ok(())
    }

    /// Runs the plan's armed faults at the head of a close's wait: a panic, or a status that goes
    /// through the one mapping a real wait failure goes through.
    pub(super) fn close_wait_hook(&self) -> Result<(), WaitFailure> {
        let Some(plan) = &self.faults else {
            return Ok(());
        };
        if plan.take_close_panic(CloseFaultPoint::WaitBackground) {
            panic!("injected panic before the close's wait");
        }
        match plan.take_close_wait_status() {
            Some(kind) => Err(wait_failure_of_kind(
                &self.latch,
                engine_kind(kind),
                "injected wait status",
            )),
            None => Ok(()),
        }
    }

    /// Whether the plan spends a close's limit at its check before `step`.
    pub(super) fn close_limit_spent(&self, step: CloseStep) -> bool {
        self.faults
            .as_ref()
            .is_some_and(|plan| plan.take_close_expiry(step))
    }
}
