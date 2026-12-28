//! Open or create the configured database, hold it outside every unwind boundary, and release it.

use std::fmt;
use std::path::Path;
use std::thread;
use std::time::Duration;

use grax::Database;
use grax_core::MemoryGovernor;
use grax_storage::{
    CloseLimits, CompatibilityMismatch, Database as Storage, DetectedIdentity, EngineIdentity,
    LayoutFinding, MemoryConfig, NoopEffectsSink, OpenReport, RecordedEngine, RecoveryBudget,
    RecoveryConfig, SchedulerConfig, StorageError, WriteLimits,
};

use super::{contained, target_kind_name, Diagnostics, ExitClass, Failure, Probes, REBUILD};
use crate::bootstrap::ValidatedBootstrapPlan;
use crate::hosted::{close_database, CloseDetail, Closed, ReleaseStatus, RetainedDatabase};

/// The pause between two attempts to settle the scheduler. It paces them; it limits nothing.
const SETTLEMENT_PAUSE: Duration = Duration::from_secs(1);

/// What the run holds. It lives outside every unwind boundary, so a panic loses nothing.
#[derive(Default)]
pub(super) struct Holder {
    /// The storage handle until the facade is built over it, then the facade.
    database: Option<(RetainedDatabase, CloseLimits)>,
    /// What the open reported, for the startup report; `None` for a database this run created.
    pub(super) open_report: Option<OpenReport>,
}

impl Holder {
    /// Whether there is a database still to be closed.
    pub(super) fn holds_database(&self) -> bool {
        self.database.is_some()
    }

    /// The facade, once it is built.
    pub(super) fn facade(&self) -> Option<Database> {
        match &self.database.as_ref()?.0 {
            RetainedDatabase::Facade(database) => Some(database.clone()),
            RetainedDatabase::Storage(_) => None,
        }
    }

    /// Drop what is held, unclosed: something else now closes the database.
    pub(super) fn let_go(&mut self) {
        self.database = None;
    }

    /// The governor of the database, once the facade is built over it.
    pub(super) fn governor(&self) -> Option<MemoryGovernor> {
        match &self.database.as_ref()?.0 {
            RetainedDatabase::Facade(database) => Some(database.governor().clone()),
            RetainedDatabase::Storage(_) => None,
        }
    }
}

/// Open the database at the validated path, or create it where there is none, and build the facade
/// into `holder`. Says which of the two happened. A failure or a panic leaves in `holder` whatever
/// there is by then to close.
#[cfg_attr(not(any(test, feature = "host-selectors")), allow(unused_variables))] // the probes are a test's
pub(super) fn acquire(
    plan: &ValidatedBootstrapPlan,
    holder: &mut Holder,
    probes: &mut Probes,
) -> Result<&'static str, Failure> {
    let path = plan.database_path().as_path();
    let limits = CloseLimits {
        time_limit: plan.close_time_limit(),
    };
    let memory = plan.memory_config();
    let target = EngineIdentity::probe_target(path).map_err(|error| refused_storage(&error))?;
    let (storage, state) = if target.target_kind.is_some() {
        (
            open_existing(path, memory, &target, holder, probes)?,
            "opened",
        )
    } else {
        (create_new(path, memory, probes)?, "created")
    };
    // The facade is given a share. One that fails or panics releases it and settles its own
    // scheduler, and this one is still here to close.
    holder.database = Some((RetainedDatabase::Storage(storage.clone()), limits));
    #[cfg(any(test, feature = "host-selectors"))]
    if let Some(probe) = probes.before_construction.take() {
        probe(&storage);
    }
    let database = Database::from_storage(storage, SchedulerConfig::default())
        .map_err(|error| refused_construction(&error))?;
    #[cfg(any(test, feature = "host-selectors"))]
    let probed = database.clone();
    holder.database = Some((RetainedDatabase::Facade(database), limits));
    #[cfg(any(test, feature = "host-selectors"))]
    if let Some(probe) = probes.after_construction.take() {
        probe(&probed);
    }
    Ok(state)
}

/// Open the database that is there, keeping the report of the open in `holder`. `target` is what
/// its shape said before the open.
#[cfg_attr(not(any(test, feature = "host-selectors")), allow(unused_variables))] // the probes are a test's
fn open_existing(
    path: &Path,
    memory: MemoryConfig,
    target: &DetectedIdentity,
    holder: &mut Holder,
    probes: &Probes,
) -> Result<Storage, Failure> {
    #[cfg(any(test, feature = "host-selectors"))]
    if let Some(plan) = &probes.fault_plan {
        return Storage::open_with_fault_plan_and_config_for_test(path, plan.clone(), memory)
            .map_err(|error| refused_storage(&error));
    }
    let (storage, report) = Storage::open_reported_with_config(
        path,
        WriteLimits::default(),
        memory,
        RecoveryConfig::default(),
        Box::new(NoopEffectsSink),
        RecoveryBudget::default(),
    )
    .map_err(|failure| {
        let mut refusal = refused_storage(&failure.error);
        // A refusal that compared identities names them; any other gets the shape's.
        if compared(&failure.error).is_none() {
            refusal = with_identity(refusal, target);
        }
        let shortfall = grax_storage::open_file_shortfall(path);
        refusal = with_open_file_guidance(refusal, &failure.error, shortfall);
        refusal.with_field("open_phase", Some(&variant(&failure.phase)))
    })?;
    holder.open_report = Some(report);
    Ok(storage)
}

/// Names the limit on open files as a possible cause, where it is near what the database's files
/// take. A refusal that compared identities is not that, and keeps the guidance it has.
fn with_open_file_guidance(
    refusal: Failure,
    error: &StorageError,
    shortfall: Option<String>,
) -> Failure {
    match shortfall.filter(|_| compared(error).is_none()) {
        Some(why) => {
            let guidance = format!("this may be the limit on open files: {why}");
            refusal.with_field("guidance", Some(&guidance))
        }
        None => refusal,
    }
}

/// Create the database. A create that loses a race keeps its own refusal, and nothing is removed.
#[cfg_attr(not(any(test, feature = "host-selectors")), allow(unused_variables))] // the probes are a test's
fn create_new(path: &Path, memory: MemoryConfig, probes: &Probes) -> Result<Storage, Failure> {
    #[cfg(any(test, feature = "host-selectors"))]
    if let Some(plan) = &probes.fault_plan {
        let limits = WriteLimits::default();
        return Storage::create_with_fault_plan_and_config_for_test(
            path,
            plan.clone(),
            limits,
            memory,
        )
        .map_err(|error| refused_storage(&error));
    }
    Storage::create_with_config(
        path,
        WriteLimits::default(),
        memory,
        Box::new(NoopEffectsSink),
    )
    .map_err(|error| refused_storage(&error))
}

/// The variant's name alone: whatever it carries, a path or engine text included, is left out.
pub(super) fn variant(value: &impl fmt::Debug) -> String {
    format!("{value:?}")
        .chars()
        .take_while(char::is_ascii_alphanumeric)
        .collect()
}

fn refused(class: ExitClass, detail: &'static str, error: &impl fmt::Debug) -> Failure {
    Failure {
        class,
        detail,
        fields: format!("error={}", variant(error)),
    }
}

/// An open or a create that storage refused. `detail` says no more than the typed error does: a
/// corrupt record refuses this open and says nothing of the rest of the store.
fn refused_storage(error: &StorageError) -> Failure {
    let (class, detail) = match error {
        StorageError::MigrationRequired { compatibility, .. } => {
            (ExitClass::StorageRefused, mismatch(compatibility))
        }
        StorageError::DatabaseBusy { .. } => (ExitClass::StorageRefused, "lock_conflict"),
        StorageError::Corrupt(_) => (ExitClass::StorageRefused, "corruption"),
        StorageError::Resource(_) | StorageError::MemoryConfigInvalid { .. } => {
            (ExitClass::ServiceRefused, "service")
        }
        // Every variant is named, so a new one has to be placed here.
        StorageError::PartialCompletion { .. }
        | StorageError::Io(_)
        | StorageError::Codec(_)
        | StorageError::UnsupportedFile
        | StorageError::TargetExists { .. }
        | StorageError::MissingEndpoint(_)
        | StorageError::MissingNode(_)
        | StorageError::MissingEdge(_)
        | StorageError::NodeHasEdges(_)
        | StorageError::CounterOverflow(_)
        | StorageError::Busy { .. }
        | StorageError::BulkIngestActive
        | StorageError::Cancelled
        | StorageError::DeadlineExceeded
        | StorageError::SchedulerAlreadyRunning
        | StorageError::WriteTooLarge { .. }
        | StorageError::InvalidArgument { .. }
        | StorageError::IndexEncodingError { .. }
        | StorageError::IndexAlreadyExists { .. }
        | StorageError::IndexNotFound { .. }
        | StorageError::IndexJobNotFound { .. }
        | StorageError::NoSpace
        | StorageError::BackgroundFailure(_)
        | StorageError::WriteStopped
        | StorageError::CommitSequenceExhausted
        | StorageError::CommitUnknown { .. }
        // Whatever the earlier failure was, the line claims nothing of it.
        | StorageError::WriteRefused { .. } => (ExitClass::StorageRefused, "io"),
    };
    let mut failure = refused(class, detail, error);
    if let Some(compatibility) = compared(error) {
        failure = with_identity(failure, &compatibility.detected);
    }
    if detail == REBUILD_DETAIL {
        failure = failure.with_field("guidance", Some(REBUILD));
    }
    failure
}

/// What a refusal compared, for the errors that carry it.
fn compared(error: &StorageError) -> Option<&CompatibilityMismatch> {
    match error {
        StorageError::MigrationRequired { compatibility, .. }
        | StorageError::TargetExists { compatibility } => Some(compatibility),
        _ => None,
    }
}

const REBUILD_DETAIL: &str = "migration_required_rebuild";

/// Which mismatch a refused store is. The layout comes first: a store rejected for its layout had
/// no metadata read, so it says nothing of an engine or a schema.
fn mismatch(compatibility: &CompatibilityMismatch) -> &'static str {
    let CompatibilityMismatch { intended, detected } = compatibility;
    match detected.layout {
        LayoutFinding::NotInspected => {}
        LayoutFinding::Missing { .. }
        | LayoutFinding::Extra { .. }
        | LayoutFinding::Mistyped { .. }
        | LayoutFinding::ReservedNotEmpty { .. } => return "invalid_layout",
        // `Unreadable`, and any finding added later, confirms nothing about the layout.
        _ => return "io",
    }
    match detected.engine {
        RecordedEngine::Recorded(engine) if engine != intended.engine => "wrong_identity",
        RecordedEngine::Unrecognised => "wrong_identity",
        _ => REBUILD_DETAIL,
    }
}

/// The detected identity, in bounded names and numbers. The engine is the one the refusal's
/// comparison recorded or, where nothing was compared, the one the target's shape names.
fn with_identity(failure: Failure, detected: &DetectedIdentity) -> Failure {
    let engine = match detected.engine {
        RecordedEngine::Recorded(engine) | RecordedEngine::FromShape(engine) => {
            engine.persisted_name()
        }
        RecordedEngine::NotRecorded => "not_recorded",
        RecordedEngine::Unrecognised => "unrecognised",
        _ => "unobserved",
    };
    let schema = detected
        .schema
        .map_or_else(|| "unobserved".to_owned(), |schema| schema.to_string());
    let layout = match detected.layout {
        LayoutFinding::NotInspected => None,
        LayoutFinding::Missing { .. } => Some("missing"),
        LayoutFinding::Extra { .. } => Some("extra"),
        LayoutFinding::Mistyped { .. } => Some("mistyped"),
        LayoutFinding::Unreadable => Some("unreadable"),
        LayoutFinding::ReservedNotEmpty { .. } => Some("reserved_not_empty"),
        _ => Some("unknown"),
    };
    failure
        .with_field("detected_kind", detected.target_kind.map(target_kind_name))
        .with_field("detected_engine", Some(engine))
        .with_field("detected_schema", Some(&schema))
        .with_field("layout", layout)
}

/// A facade that could not be built over the storage handle.
fn refused_construction(error: &grax::Error) -> Failure {
    match error {
        grax::Error::Storage(error @ StorageError::SchedulerAlreadyRunning) => {
            refused(ExitClass::ServiceRefused, "service", error)
        }
        grax::Error::Storage(error) => refused_storage(error),
        other => refused(ExitClass::ServiceRefused, "service", other),
    }
}

/// How the database was let go.
pub(super) struct Release {
    pub(super) closed: Closed,
    /// A settlement attempt unwound before one returned.
    settlement_retried: bool,
    /// The scheduler worker had panicked.
    worker_panicked: bool,
}

impl Release {
    /// What makes an otherwise successful run a failed one, if anything does.
    pub(super) fn failure(&self) -> Option<Failure> {
        let (detail, fields) = if self.settlement_retried {
            (
                "scheduler_settlement_panicked",
                "settlement=recovered".to_owned(),
            )
        } else if self.worker_panicked {
            ("scheduler_worker_panicked", "scheduler=panicked".to_owned())
        } else {
            let detail = self.closed.detail?;
            ("database_close", format!("close={}", variant(&detail)))
        };
        Some(Failure {
            class: ExitClass::ShutdownStepFailed,
            detail,
            fields,
        })
    }

    /// The one line that says what became of the database.
    fn line(&self) -> String {
        let mut line = close_line(self.closed.status, self.closed.detail);
        if self.settlement_retried {
            line.push_str(" settlement=recovered");
        }
        if self.worker_panicked {
            line.push_str(" scheduler_worker=panicked");
        }
        line
    }
}

/// What became of the database, as far as its close says it.
pub(super) fn close_line(status: ReleaseStatus, detail: Option<CloseDetail>) -> String {
    let (status, overran) = match status {
        ReleaseStatus::Released { overran } => ("released", overran),
        ReleaseStatus::Refused => ("refused", false),
        ReleaseStatus::NotCompleted => ("not_completed", false),
    };
    let mut line = format!("event=database_close status={status}");
    if let Some(detail) = detail {
        line = format!("{line} close={}", variant(&detail));
    }
    if overran {
        line.push_str(" overran=true");
    }
    line
}

/// What settling the scheduler took and found.
#[derive(Default)]
pub(super) struct Settlement {
    retried: bool,
    worker_panicked: bool,
}

/// Settle the facade's scheduler. An attempt that unwinds is repeated; none but one that returns
/// ends this.
#[cfg_attr(not(test), allow(unused_variables))] // the probes are a test's
fn settle(database: &Database, diagnostics: &mut Diagnostics, probes: &mut Probes) -> Settlement {
    let mut retried = false;
    loop {
        let attempt = contained(|| {
            #[cfg(test)]
            if let Some(probe) = probes.settlement.as_mut() {
                probe();
            }
            database.begin_shutdown();
            database.join().is_err()
        });
        match attempt {
            // A join that returned, with a worker's panic too, has settled it.
            Ok(worker_panicked) => {
                return Settlement {
                    retried,
                    worker_panicked,
                }
            }
            Err(_) => {
                if !retried {
                    retried = true;
                    let _ = diagnostics.write(format_args!("event=settlement state=unconfirmed"));
                }
                thread::sleep(SETTLEMENT_PAUSE);
            }
        }
    }
}

/// Settle the scheduler of what `holder` holds, if it has one of the host's. It does not return
/// while that is unsettled.
pub(super) fn settle_held(
    holder: &Holder,
    diagnostics: &mut Diagnostics,
    probes: &mut Probes,
) -> Settlement {
    match &holder.database {
        Some((RetainedDatabase::Facade(database), _)) => settle(database, diagnostics, probes),
        // A lone handle has no scheduler of the host's.
        _ => Settlement::default(),
    }
}

/// Close what `holder` holds, after [`settle_held`] has returned `settlement` for it, and say so.
/// Nothing is done if it holds nothing.
#[cfg_attr(not(test), allow(unused_variables))] // the probes are a test's
pub(super) fn close_held(
    holder: &mut Holder,
    settlement: Settlement,
    diagnostics: &mut Diagnostics,
    probes: &mut Probes,
) -> Option<Release> {
    let (database, limits) = holder.database.take()?;
    #[cfg(any(test, feature = "host-selectors"))]
    let probe = probes.close.take();
    // The close catches its own panic; this boundary covers what is around it.
    let closed = contained(move || {
        #[cfg(any(test, feature = "host-selectors"))]
        let mut limits = limits;
        #[cfg(any(test, feature = "host-selectors"))]
        if let Some(probe) = probe {
            probe(&mut limits);
        }
        close_database(database, limits)
    })
    .unwrap_or_else(|_| Closed {
        status: ReleaseStatus::NotCompleted,
        detail: Some(CloseDetail::Panicked),
        retained: None,
        unrecognised: None,
    });
    let release = Release {
        closed,
        settlement_retried: settlement.retried,
        worker_panicked: settlement.worker_panicked,
    };
    // The close has returned, so what blocks from here on may be ended by force.
    diagnostics.watchdog.arm();
    // A notice: the class is decided by what happened, not by whether it can be said.
    let _ = diagnostics.write(format_args!("{}", release.line()));
    Some(release)
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax_storage::{DatabaseTargetKind, IntendedIdentity};

    fn after(closed: Closed) -> Release {
        Release {
            closed,
            settlement_retried: false,
            worker_panicked: false,
        }
    }

    #[test]
    fn a_close_past_its_limit_that_succeeded_is_released_and_noted() {
        let limit = Duration::from_secs(1);
        let late = after(Closed::released(limit + Duration::from_nanos(1), limit));
        assert!(late.failure().is_none());
        assert_eq!(
            late.line(),
            "event=database_close status=released overran=true"
        );
        let in_time = after(Closed::released(limit, limit));
        assert_eq!(in_time.line(), "event=database_close status=released");
    }

    /// The rows no store on disk reaches: what a create or a construction can be refused with, and
    /// the identities an open does not produce.
    #[test]
    fn a_storage_refusal_is_classed_by_its_typed_values() {
        let exists = "error=TargetExists detected_kind=file detected_engine=unobserved \
                      detected_schema=unobserved";
        let schema = format!(
            "error=MigrationRequired detected_engine=not_recorded detected_schema=9 \
             guidance={REBUILD}"
        );
        let reason = || "secret_marker".to_owned();
        for (error, class, detail, fields) in [
            (
                StorageError::target_exists_for_test(),
                ExitClass::StorageRefused,
                "io",
                exists,
            ),
            (
                StorageError::migration_required_for_test(9, 4),
                ExitClass::StorageRefused,
                "migration_required_rebuild",
                schema.as_str(),
            ),
            (
                StorageError::Corrupt(reason()),
                ExitClass::StorageRefused,
                "corruption",
                "error=Corrupt",
            ),
            (
                StorageError::MemoryConfigInvalid { reason: reason() },
                ExitClass::ServiceRefused,
                "service",
                "error=MemoryConfigInvalid",
            ),
            (
                StorageError::Resource(grax_core::ResourceLimit {
                    owner: grax_core::MemoryOwner::StoreCache,
                    requested: 1,
                    in_use: 0,
                    cap: 0,
                }),
                ExitClass::ServiceRefused,
                "service",
                "error=Resource",
            ),
            (
                StorageError::DatabaseBusy {
                    path: "secret_marker".into(),
                },
                ExitClass::StorageRefused,
                "lock_conflict",
                "error=DatabaseBusy",
            ),
            (
                // An earlier corruption does not make this refusal one.
                StorageError::WriteRefused {
                    cause: Box::new(StorageError::Corrupt(reason())),
                },
                ExitClass::StorageRefused,
                "io",
                "error=WriteRefused",
            ),
        ] {
            let failure = refused_storage(&error);
            assert_eq!(
                (failure.class, failure.detail, failure.fields.as_str()),
                (class, detail, fields)
            );
        }
    }

    /// The two layout findings no store made here produces.
    #[test]
    fn a_layout_is_called_invalid_only_on_a_confirmed_finding() {
        for (layout, detail, name) in [
            (
                LayoutFinding::Mistyped { family: "nodes" },
                "invalid_layout",
                "mistyped",
            ),
            (LayoutFinding::Unreadable, "io", "unreadable"),
        ] {
            let failure = refused_storage(&StorageError::MigrationRequired {
                found: 0,
                expected: 4,
                compatibility: Box::new(CompatibilityMismatch {
                    intended: IntendedIdentity {
                        engine: EngineIdentity::of_this_build(),
                        schema: 4,
                    },
                    detected: DetectedIdentity {
                        target_kind: Some(DatabaseTargetKind::Directory),
                        engine: RecordedEngine::NotRead,
                        schema: None,
                        layout,
                    },
                }),
            });
            assert_eq!(
                (failure.class, failure.detail, failure.fields),
                (
                    ExitClass::StorageRefused,
                    detail,
                    format!(
                        "error=MigrationRequired detected_kind=directory \
                         detected_engine=unobserved detected_schema=unobserved layout={name}"
                    ),
                )
            );
        }
    }

    #[test]
    fn the_limit_on_open_files_is_named_once_and_replaces_no_other_guidance() {
        let guided = |error: StorageError, shortfall: Option<&str>| {
            let shortfall = shortfall.map(str::to_owned);
            with_open_file_guidance(refused_storage(&error), &error, shortfall).fields
        };
        let io = || StorageError::Io("engine".to_owned());
        assert_eq!(
            guided(io(), Some("40 files")),
            "error=Io guidance=this may be the limit on open files: 40 files"
        );
        assert_eq!(guided(io(), None), "error=Io");
        let compared = StorageError::MigrationRequired {
            found: 3,
            expected: 4,
            compatibility: Box::new(CompatibilityMismatch {
                intended: IntendedIdentity {
                    engine: EngineIdentity::of_this_build(),
                    schema: 4,
                },
                detected: DetectedIdentity {
                    target_kind: Some(DatabaseTargetKind::Directory),
                    engine: RecordedEngine::NotRead,
                    schema: Some(3),
                    layout: LayoutFinding::NotInspected,
                },
            }),
        };
        let fields = guided(compared, Some("40 files"));
        assert!(!fields.contains("open files"), "{fields}");
        assert_eq!(fields.matches("guidance=").count(), 1, "{fields}");
    }

    #[test]
    fn a_construction_refusal_is_classed_by_its_variant() {
        for (error, class, detail, fields) in [
            (
                grax::Error::Storage(StorageError::SchedulerAlreadyRunning),
                ExitClass::ServiceRefused,
                "service",
                "error=SchedulerAlreadyRunning",
            ),
            (
                grax::Error::Storage(StorageError::Io("secret_marker".to_owned())),
                ExitClass::StorageRefused,
                "io",
                "error=Io",
            ),
            (
                grax::Error::InvalidServerConfig("secret_marker"),
                ExitClass::ServiceRefused,
                "service",
                "error=InvalidServerConfig",
            ),
        ] {
            let failure = refused_construction(&error);
            assert_eq!(
                (failure.class, failure.detail, failure.fields.as_str()),
                (class, detail, fields)
            );
        }
    }
}
