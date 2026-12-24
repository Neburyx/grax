//! Everything about an index run that depends on the storage engine the build carries.

use std::fs;
use std::io;
use std::path::Path;

use grax_storage::{
    Availability, CommitEffects, Database, EffectsSink, EngineObservation, MaintenanceEnd,
    MaintenanceFigure, MaintenanceLimits, MaintenanceOutcome, MeasurementAvailability,
    MemoryConfig, PressureThresholds, RecoveryConfig, StorageError, WriteLimits,
};
use serde_json::{json, Value};

use super::settings::Settings;
use super::{check, RunError};

pub(super) const NAME: &str = "rocksdb";

/// The reviewed target list outside this package that names the runner, where the tree has one.
pub const SHAPE_LIST: Option<&str> = Some("xtask/src/feature_policy/graxbench_shape.rs");

struct Discard;

impl EffectsSink for Discard {
    fn consume(&self, _: CommitEffects) {}
}

fn memory(settings: &Settings) -> MemoryConfig {
    let thresholds = settings.pressure_thresholds;
    MemoryConfig {
        total_ceiling: settings.total_ceiling,
        store_cache: settings.store_cache,
        write_buffer_percent: settings.write_buffer_percent,
        thresholds: PressureThresholds {
            governed_percent: thresholds.governed_percent,
            write_buffer_percent_of_limit: thresholds.write_buffer_percent_of_limit,
            cache_percent_of_capacity: thresholds.cache_percent_of_capacity,
            pinned_percent_of_capacity: thresholds.pinned_percent_of_capacity,
        },
    }
}

fn recovery(settings: &Settings) -> RecoveryConfig {
    RecoveryConfig {
        wal_flush_trigger_bytes: settings.wal_flush_trigger_bytes,
    }
}

pub(super) fn supplied(settings: &Settings) -> Value {
    let limits = WriteLimits::default();
    let mut supplied = json!(settings);
    supplied["write_limits"] = json!({
        "max_write_mutations": limits.max_write_mutations,
        "max_write_bytes": limits.max_write_bytes,
        "max_detach_relationships": limits.max_detach_relationships,
        "max_open_read_txns": limits.max_open_read_txns,
        "max_write_waiters": limits.max_write_waiters,
        "max_index_job_history": limits.max_index_job_history,
    });
    supplied
}

/// Creates the store, and returns it with what it reports of its settings.
pub(super) fn create(path: &Path, settings: &Settings) -> Result<(Database, Value), RunError> {
    let db = Database::create_with_recovery_config(
        path,
        WriteLimits::default(),
        memory(settings),
        recovery(settings),
        Box::new(Discard),
    )?;
    let observed = in_force(&db, settings)?;
    Ok((db, observed))
}

pub(super) fn open(path: &Path, settings: &Settings) -> Result<Database, RunError> {
    open_asking(path, settings, settings)
}

/// Opens with `given`, and refuses a store that does not report `asked`.
fn open_asking(path: &Path, given: &Settings, asked: &Settings) -> Result<Database, RunError> {
    let db = Database::open_with_recovery_config(
        path,
        WriteLimits::default(),
        memory(given),
        recovery(given),
        Box::new(Discard),
    )?;
    in_force(&db, asked)?;
    Ok(db)
}

/// What the store reports of its settings, refused unless it is what was asked for.
fn in_force(db: &Database, settings: &Settings) -> Result<Value, RunError> {
    let engine = db.engine_memory()?;
    let capacity = match engine.cache_capacity {
        Ok(Availability::Available(bytes)) => Some(bytes),
        _ => None,
    };
    let thresholds = db.pressure_thresholds();
    let observed = json!({
        "governor_cap": db.governor().cap(),
        "cache_reservation": db.block_cache_bytes(),
        "cache_capacity": capacity,
        "write_buffer_limit": engine.write_buffers.configured_limit,
        "pressure_thresholds": {
            "governed_percent": thresholds.governed_percent,
            "write_buffer_percent_of_limit": thresholds.write_buffer_percent_of_limit,
            "cache_percent_of_capacity": thresholds.cache_percent_of_capacity,
            "pinned_percent_of_capacity": thresholds.pinned_percent_of_capacity,
        },
        "max_write_bytes": db.write_lane_bytes(),
        "max_open_read_txns": db.max_open_read_txns(),
    });
    // The share is taken of the quotient and the remainder apart, rounding down, as the engine does.
    let (cache, percent) = (
        settings.store_cache,
        usize::from(settings.write_buffer_percent),
    );
    let asked = json!({
        "governor_cap": settings.total_ceiling,
        "cache_reservation": cache,
        "cache_capacity": cache,
        "write_buffer_limit": cache / 100 * percent + cache % 100 * percent / 100,
        "pressure_thresholds": settings.pressure_thresholds,
        "max_write_bytes": WriteLimits::default().max_write_bytes,
        "max_open_read_txns": WriteLimits::default().max_open_read_txns,
    });
    if observed == asked {
        return Ok(observed);
    }
    Err(check(format!(
        "the store does not have the settings asked for: {observed}, asked {asked}"
    )))
}

/// One maintenance run: how it ended, what it left pending and whether it found nothing to do.
pub(super) fn maintain(db: &mut Database) -> Result<(String, Value, bool), RunError> {
    let report = db
        .maintain_with(MaintenanceLimits::default())
        .map_err(StorageError::from)?;
    let fixed = matches!(
        report.end,
        MaintenanceEnd::Completed(MaintenanceOutcome::AlreadyAtFixedPoint)
    );
    Ok((
        format!("{:?}", report.end),
        pending(report.pending_compaction),
        fixed,
    ))
}

fn pending(figure: MaintenanceFigure) -> Value {
    match figure {
        Ok(MeasurementAvailability::Available(bytes)) => json!(bytes),
        _ => json!("unread"),
    }
}

/// What the engine reports of its memory, and the pressure it classifies from those same figures.
pub(super) fn readings(db: &Database) -> Value {
    // The sample wants a resident size; this record takes its own, by kind.
    let resident = Ok(Availability::NotExposed("read beside the sample"));
    let sample = db.conformance_sample("", resident);
    let EngineObservation::Live {
        accounting,
        pressure,
    } = sample.engine()
    else {
        return json!("unread");
    };
    let engine = &accounting.engine;
    let figure = |figure: &Result<Availability<u64>, StorageError>| match figure {
        Ok(Availability::Available(bytes)) => json!(bytes),
        _ => json!("unread"),
    };
    let signals: Vec<Value> = pressure
        .signals
        .iter()
        .map(|signal| {
            json!({"kind": format!("{:?}", signal.kind), "seen": signal.observed,
                "bound": signal.bound, "threshold_percent": signal.threshold_percent})
        })
        .collect();
    let unverified: Vec<&str> = pressure.unverified.iter().map(|u| u.figure).collect();
    json!({
        "cache_usage": engine.shared_cache.usage,
        "pinned_usage": engine.shared_cache.pinned_usage,
        "write_buffer_usage": engine.write_buffers.usage,
        "memtable_retained": figure(&engine.memtable_retained),
        "table_readers": figure(&engine.table_readers),
        "pressure": {
            "state": format!("{:?}", pressure.state),
            "signals": signals,
            "unverified": unverified,
        },
    })
}

#[cfg(test)]
pub(super) fn assert_readings(engine: &Value) {
    for name in [
        "cache_usage",
        "pinned_usage",
        "write_buffer_usage",
        "memtable_retained",
        "table_readers",
    ] {
        assert!(engine[name].is_u64(), "{name}: {engine}");
    }
    assert_eq!(engine["pressure"]["state"], "Normal", "{engine}");
}

/// Copies the engine's `LOG*` files, unread.
pub(super) fn copy_logs(store: &Path, to: &Path) -> io::Result<()> {
    for entry in fs::read_dir(store)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with("LOG") {
            fs::copy(entry.path(), to.join(entry.file_name()))?;
        }
    }
    Ok(())
}

/// The copy of the logs the timed operation wrote is in place.
#[cfg(test)]
pub(super) fn assert_logs_saved(to: &Path) {
    assert!(fs::metadata(to.join("LOG")).unwrap().len() > 0);
}

/// What the copies taken before and after the timed operation must hold.
#[cfg(test)]
pub(super) fn assert_logs(before: &Path, after: &Path) {
    assert!(fs::metadata(before.join("LOG")).unwrap().len() > 0);
    let mut names = fs::read_dir(after).unwrap().map(|e| e.unwrap().file_name());
    assert!(names.any(|name| name.to_string_lossy().starts_with("LOG.old.")));
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::settings::tests::SETTINGS;
    use super::*;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    /// What a store made with the tests' settings reports.
    pub(crate) fn observed_settings() -> Value {
        json!({
            "governor_cap": 805_306_368,
            "cache_reservation": 134_217_728,
            "cache_capacity": 134_217_728,
            "write_buffer_limit": 40_265_318,
            "pressure_thresholds": {
                "governed_percent": 70,
                "write_buffer_percent_of_limit": 90,
                "cache_percent_of_capacity": 95,
                "pinned_percent_of_capacity": 40,
            },
            "max_write_bytes": 268_435_456,
            "max_open_read_txns": 1_024,
        })
    }

    /// The settings file of the tests, written out. Its ceiling is not the engine's default.
    const FILE: &str = r#"{"total_ceiling": 805306368, "store_cache": 134217728,
        "write_buffer_percent": 30, "wal_flush_trigger_bytes": 67108864,
        "pressure_thresholds": {"governed_percent": 70, "write_buffer_percent_of_limit": 90,
            "cache_percent_of_capacity": 95, "pinned_percent_of_capacity": 40}}"#;

    /// The supplied settings as a record states them, written out.
    pub(crate) fn supplied_settings() -> Value {
        json!({
            "total_ceiling": 805_306_368,
            "store_cache": 134_217_728,
            "write_buffer_percent": 30,
            "wal_flush_trigger_bytes": 67_108_864,
            "pressure_thresholds": {
                "governed_percent": 70,
                "write_buffer_percent_of_limit": 90,
                "cache_percent_of_capacity": 95,
                "pinned_percent_of_capacity": 40,
            },
            "write_limits": {
                "max_write_mutations": 1_000_000,
                "max_write_bytes": 268_435_456,
                "max_detach_relationships": 100_000,
                "max_open_read_txns": 1_024,
                "max_write_waiters": 1_024,
                "max_index_job_history": 1_000,
            },
        })
    }

    #[test]
    fn pending_work_the_engine_does_not_report_is_unread_not_zero() {
        let available = MeasurementAvailability::Available(7);
        assert_eq!(pending(Ok(available)), json!(7));
        let unavailable = MeasurementAvailability::Unavailable;
        assert_eq!(pending(Ok(unavailable)), json!("unread"));
    }

    #[test]
    fn a_settings_file_is_in_force_at_create_and_at_every_reopen() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-run-settings").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let file = path.with_extension("settings");
            fs::write(&file, FILE)?;
            let settings = Settings::read(&file)?;
            fs::remove_file(file)?;
            let (db, observed) = create(path, &settings)?;
            assert_eq!(observed, observed_settings());
            drop(db);
            let [mut ceiling, mut cache, mut share, mut threshold] = [settings; 4];
            ceiling.total_ceiling -= 1;
            cache.store_cache -= 1;
            share.write_buffer_percent -= 1;
            threshold.pressure_thresholds.pinned_percent_of_capacity -= 1;
            for other in [ceiling, cache, share, threshold] {
                let reopened = open_asking(path, &other, &settings).map(drop);
                let refusal = reopened.unwrap_err().to_string();
                assert!(refusal.starts_with("the store does not have"), "{refusal}");
            }
            open(path, &settings)
        })
        .unwrap();
        let found = in_force(owned.handle(), &SETTINGS).unwrap();
        assert_eq!(found, observed_settings());
        owned.close().unwrap();
    }

    #[test]
    fn a_setting_out_of_range_leaves_no_store() {
        let mut reserved = TemporaryDatabaseTarget::reserve("index-run-range").unwrap();
        let path = reserved.path().to_owned();
        let mut settings = SETTINGS;
        settings.write_buffer_percent = 0;
        let error = create(&path, &settings).map(drop).unwrap_err().to_string();
        assert!(error.contains("write_buffer_percent"), "{error}");
        assert!(!path.exists());
        reserved.cleanup().unwrap();
    }
}
