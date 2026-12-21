//! The fixed reservations are taken from the governor before the store is created or opened, and
//! every route out of a create or open, success or failure, leaves the governor at zero once the
//! database is gone.
#![cfg(unix)]
#![forbid(unsafe_code)]

use grax_core::{MemoryGovernor, MemoryOwner};
use grax_storage::{
    destroy_database, CreateStep, Database, FaultPlan, MemoryConfig, OpenPhase, StorageError,
    WriteLimits,
};
use grax_testkit::TemporaryDatabaseTarget;

const OWNERS: [MemoryOwner; 14] = [
    MemoryOwner::StoreCache,
    MemoryOwner::Dictionaries,
    MemoryOwner::Logging,
    MemoryOwner::ServerChannels,
    MemoryOwner::Query,
    MemoryOwner::OutputChannel,
    MemoryOwner::CacheBuild,
    MemoryOwner::WriteOverlay,
    MemoryOwner::EffectSet,
    MemoryOwner::EagerFrontier,
    MemoryOwner::DetachStaging,
    MemoryOwner::JobStaging,
    MemoryOwner::WriteWaiter,
    MemoryOwner::Unwind,
];

fn governor() -> MemoryGovernor {
    MemoryGovernor::new(MemoryConfig::default().total_ceiling)
}

fn assert_released(governor: &MemoryGovernor, what: &str) {
    assert_eq!(governor.in_use(), 0, "{what}: total");
    for owner in OWNERS {
        assert_eq!(governor.in_use_by(owner), 0, "{what}: {owner:?}");
    }
}

fn assert_fixed_held(governor: &MemoryGovernor, what: &str) {
    let memory = MemoryConfig::default();
    assert_eq!(
        governor.in_use_by(MemoryOwner::StoreCache),
        memory.store_cache,
        "{what}"
    );
    assert_eq!(
        governor.in_use_by(MemoryOwner::Dictionaries),
        DICTIONARY_FLOOR,
        "{what}"
    );
}

/// The dictionary cache's fixed reservation, 1 MiB.
const DICTIONARY_FLOOR: usize = 1 << 20;

fn io_text(error: &StorageError) -> &str {
    match error {
        StorageError::Io(text) => text,
        other => panic!("not an I/O error: {other:?}"),
    }
}

#[test]
fn a_created_and_a_reopened_database_hold_the_fixed_reservations_until_dropped() {
    let target = TemporaryDatabaseTarget::reserve("reservation-order-success").unwrap();
    let created = governor();
    let db = Database::create_with_governor_for_test(
        target.path(),
        WriteLimits::default(),
        MemoryConfig::default(),
        created.clone(),
    )
    .unwrap();
    assert_fixed_held(&created, "after create");
    drop(db);
    assert_released(&created, "after dropping the created database");

    let reopened = governor();
    let db = Database::open_with_governor_for_test(
        target.path(),
        WriteLimits::default(),
        MemoryConfig::default(),
        reopened.clone(),
    )
    .unwrap();
    assert_fixed_held(&reopened, "after open");
    drop(db);
    assert_released(&reopened, "after dropping the reopened database");
}

#[test]
fn a_create_that_fails_at_each_step_releases_the_reservations_and_the_path() {
    for (tag, step) in [
        ("BeforeReservation", CreateStep::BeforeReservation),
        ("AfterReservation", CreateStep::AfterReservation),
        ("AfterEngineCreate", CreateStep::AfterEngineCreate),
        ("AfterInitCommit", CreateStep::AfterInitCommit),
    ] {
        let target =
            TemporaryDatabaseTarget::reserve(&format!("reservation-order-create-{tag}")).unwrap();
        let held = governor();
        let plan = FaultPlan::new();
        plan.arm_create_step_failure(step);
        let error = Database::create_with_fault_plan_and_governor_for_test(
            target.path(),
            plan,
            held.clone(),
        )
        .err()
        .unwrap_or_else(|| panic!("{tag}: the create succeeded"));
        assert!(io_text(&error).contains(tag), "{tag}: {error:?}");
        assert_released(&held, tag);
        // The path registration was released too: what the create left can be destroyed.
        destroy_database(target.path()).unwrap_or_else(|error| panic!("{tag}: {error:?}"));
    }
}

#[test]
fn a_failed_initialization_commit_releases_the_reservations_and_the_path() {
    let target = TemporaryDatabaseTarget::reserve("reservation-order-init-commit").unwrap();
    let held = governor();
    let plan = FaultPlan::new();
    plan.arm_next_commit_failure_with_payload("reservation-order-commit");
    let error =
        Database::create_with_fault_plan_and_governor_for_test(target.path(), plan, held.clone())
            .err()
            .expect("the create succeeded");
    assert_eq!(io_text(&error), "reservation-order-commit");
    assert_released(&held, "failed initialization commit");
    destroy_database(target.path()).unwrap();
}

#[test]
fn a_create_the_governor_cannot_fund_fails_before_the_store_exists() {
    let store_cache = MemoryConfig::default().store_cache;
    // 1 MiB cannot fund the store cache; exactly the store cache cannot fund the dictionary floor
    // that follows it, so the first reservation must be given back.
    for (tag, ceiling) in [("cache", 1usize << 20), ("dictionary", store_cache)] {
        let target =
            TemporaryDatabaseTarget::reserve(&format!("reservation-order-unfunded-{tag}")).unwrap();
        let small = MemoryGovernor::new(ceiling);
        let error = Database::create_with_governor_for_test(
            target.path(),
            WriteLimits::default(),
            MemoryConfig::default(),
            small.clone(),
        )
        .err()
        .unwrap_or_else(|| panic!("{tag}: the create succeeded"));
        assert!(matches!(error, StorageError::Io(_)), "{tag}: {error:?}");
        assert_released(&small, tag);
        let missing = std::fs::symlink_metadata(target.path()).unwrap_err();
        assert_eq!(
            missing.kind(),
            std::io::ErrorKind::NotFound,
            "{tag}: the store was created before its budget was reserved"
        );
    }
}

#[test]
fn an_open_the_governor_cannot_fund_stops_before_the_engine_is_asked() {
    let target = TemporaryDatabaseTarget::reserve("reservation-order-open-unfunded").unwrap();
    drop(Database::create(target.path()).unwrap());
    let store_cache = MemoryConfig::default().store_cache;
    for (tag, ceiling) in [("cache", 1usize << 20), ("dictionary", store_cache)] {
        let small = MemoryGovernor::new(ceiling);
        let error = Database::open_with_governor_for_test(
            target.path(),
            WriteLimits::default(),
            MemoryConfig::default(),
            small.clone(),
        )
        .err()
        .unwrap_or_else(|| panic!("{tag}: the open succeeded"));
        assert!(matches!(error.error, StorageError::Io(_)), "{tag}: {error}");
        assert_eq!(error.phase, OpenPhase::BeforeEngine, "{tag}");
        assert!(
            error.elapsed.is_none(),
            "{tag}: the engine was asked to open"
        );
        assert_released(&small, tag);
    }
}

#[test]
fn a_create_refused_for_an_existing_target_leaves_nothing_reserved() {
    let target = TemporaryDatabaseTarget::reserve("reservation-order-existing").unwrap();
    drop(Database::create(target.path()).unwrap());
    let held = governor();
    let error = Database::create_with_governor_for_test(
        target.path(),
        WriteLimits::default(),
        MemoryConfig::default(),
        held.clone(),
    )
    .err()
    .expect("the create of an existing store succeeded");
    assert!(
        !matches!(error, StorageError::DatabaseBusy { .. }),
        "{error:?}"
    );
    assert_released(&held, "create of an existing store");
    drop(Database::open(target.path()).unwrap());
}

#[test]
fn an_open_that_fails_after_the_engine_opened_releases_the_reservations_and_the_path() {
    let target = TemporaryDatabaseTarget::reserve("reservation-order-open-after-engine").unwrap();
    drop(Database::create(target.path()).unwrap());
    Database::plant_malformed_schema_version_for_test(target.path()).unwrap();
    let held = governor();
    let error = Database::open_with_governor_for_test(
        target.path(),
        WriteLimits::default(),
        MemoryConfig::default(),
        held.clone(),
    )
    .err()
    .expect("the open succeeded");
    assert_eq!(error.phase, OpenPhase::AfterEngine, "{error}");
    assert!(matches!(error.error, StorageError::Corrupt(_)), "{error}");
    assert_released(&held, "open that failed after the engine opened");
    // The path registration was released: the same store is refused again for its content, not
    // as busy.
    let again = Database::open(target.path())
        .err()
        .expect("the open succeeded");
    assert!(
        !matches!(again, StorageError::DatabaseBusy { .. }),
        "{again:?}"
    );
}

#[test]
fn an_open_of_a_missing_store_leaves_nothing_reserved() {
    let target = TemporaryDatabaseTarget::reserve("reservation-order-open-missing").unwrap();
    let held = governor();
    let error = Database::open_with_governor_for_test(
        target.path(),
        WriteLimits::default(),
        MemoryConfig::default(),
        held.clone(),
    )
    .err()
    .expect("the open succeeded");
    assert_eq!(error.phase, OpenPhase::BeforeEngine);
    assert_released(&held, "open of a missing store");
}

/// The engine's own create refusing the location (a parent directory it may not write into): a
/// different route from an injected step, after both fixed reservations were taken.
#[cfg(unix)]
#[test]
fn a_create_the_engine_itself_refuses_releases_the_reservations() {
    use std::os::unix::fs::PermissionsExt;
    let target = TemporaryDatabaseTarget::reserve("reservation-order-engine-create").unwrap();
    let parent = target.path().join("locked");
    std::fs::create_dir_all(&parent).unwrap();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o555)).unwrap();
    let held = governor();
    let result = Database::create_with_governor_for_test(
        parent.join("store"),
        WriteLimits::default(),
        MemoryConfig::default(),
        held.clone(),
    );
    // The same location with a governor that cannot fund the budget is refused for memory, not for
    // the directory: the reservation step runs before the location is touched, so the refusal
    // above came after both reservations had been taken.
    let unfunded = Database::create_with_governor_for_test(
        parent.join("store"),
        WriteLimits::default(),
        MemoryConfig::default(),
        MemoryGovernor::new(1 << 20),
    )
    .err()
    .expect("an unfunded create succeeded");
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(io_text(&unfunded).contains("memory limit"), "{unfunded:?}");
    let error = result.err().expect("the create succeeded");
    assert!(matches!(error, StorageError::Io(_)), "{error:?}");
    assert_released(&held, "engine create refused");
    assert!(!parent.join("store").exists());
}
