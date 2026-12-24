//! The adapter of the current tree (RocksDB): what differs between the two builds.

use std::{error::Error, fs, path::Path};

use grax_core::MemoryOwner;
use grax_storage::{
    Availability, CommitEffects, Database, EffectsSink, MemoryConfig, RecoveryConfig, StorageError,
    WriteLimits,
};

use crate::paired::settings::{confirm, write_limits, Reading, Requested, Setting};

pub const ARM: &str = "rocksdb";

/// What `Database::create` does with a commit's effects: nothing.
struct Discard;

impl EffectsSink for Discard {
    fn consume(&self, _: CommitEffects) {}
}

fn memory(requested: &Requested) -> MemoryConfig {
    MemoryConfig {
        store_cache: requested.store_cache_bytes,
        total_ceiling: requested.total_ceiling_bytes,
        write_buffer_percent: requested.write_buffer_percent,
        ..MemoryConfig::default()
    }
}

fn recovery(requested: &Requested) -> RecoveryConfig {
    RecoveryConfig {
        wal_flush_trigger_bytes: requested.log_flush_trigger_bytes,
    }
}

pub fn create(path: &Path, requested: &Requested) -> Result<Database, StorageError> {
    Database::create_with_recovery_config(
        path,
        WriteLimits::default(),
        memory(requested),
        recovery(requested),
        Box::new(Discard),
    )
}

pub fn open(path: &Path, requested: &Requested) -> Result<Database, StorageError> {
    Database::open_with_recovery_config(
        path,
        WriteLimits::default(),
        memory(requested),
        recovery(requested),
        Box::new(Discard),
    )
}

pub fn maintain(database: &mut Database) -> Result<(), StorageError> {
    database.maintain().map(drop)
}

/// What each section of an options file whose header starts with `header` gives `key`.
fn stated(options: &str, header: &str, key: &str) -> Vec<Option<u64>> {
    let mut sections: Vec<Option<u64>> = Vec::new();
    let mut inside = false;
    for line in options.lines().map(str::trim) {
        if line.starts_with('[') {
            inside = line.starts_with(header);
            if inside {
                sections.push(None);
            }
        } else if let Some(value) = line
            .strip_prefix(key)
            .and_then(|rest| rest.strip_prefix('='))
        {
            if let Some(section) = sections.last_mut().filter(|_| inside) {
                *section = value.parse().ok();
            }
        }
    }
    sections
}

/// The log trigger of the database, and the write buffer of every family.
fn confirm_options(options: &str, trigger: u64, family_buffer: u64) -> Result<(), String> {
    for (header, key, expected) in [
        ("[DBOptions]", "max_total_wal_size", trigger),
        ("[CFOptions ", "write_buffer_size", family_buffer),
    ] {
        let sections = stated(options, header, key);
        if sections.is_empty() {
            confirm(key, expected, None)?;
        }
        for value in sections {
            confirm(key, expected, value)?;
        }
    }
    Ok(())
}

/// The options the engine wrote at this open: the file with the highest number.
fn newest_options(store: &Path) -> Result<String, Box<dyn Error>> {
    let mut newest = None;
    for entry in fs::read_dir(store)? {
        let path = entry?.path();
        let number = path
            .file_name()
            .and_then(|name| name.to_str()?.strip_prefix("OPTIONS-")?.parse::<u64>().ok());
        if let Some(number) = number {
            newest = newest.max(Some((number, path)));
        }
    }
    let (_, path) = newest.ok_or("the store has no options file")?;
    Ok(fs::read_to_string(path)?)
}

pub fn effective(
    database: &Database,
    path: &Path,
    requested: &Requested,
) -> Result<Vec<Setting>, Box<dyn Error>> {
    let cache = requested.store_cache_bytes as u64;
    let ceiling = requested.total_ceiling_bytes as u64;
    let governor = database.governor();
    let reserved = governor.in_use_by(MemoryOwner::StoreCache) as u64;
    confirm("store_cache_bytes", cache, Some(reserved))?;
    confirm("total_ceiling_bytes", ceiling, Some(governor.cap() as u64))?;

    let engine = database.engine_memory()?;
    let capacity = match engine.cache_capacity? {
        Availability::Available(bytes) => Some(bytes as u64),
        Availability::NotExposed(_) => None,
    };
    confirm("engine cache capacity", cache, capacity)?;

    let percent = u64::from(requested.write_buffer_percent);
    let limit = u64::try_from(u128::from(cache) * u128::from(percent) / 100)?;
    let buffers = engine.write_buffers;
    let configured_limit = buffers.configured_limit as u64;
    let family = buffers.configured_family_buffer as u64;
    confirm("write_buffer_limit_bytes", limit, Some(configured_limit))?;
    let trigger = requested.log_flush_trigger_bytes;
    confirm_options(&newest_options(path)?, trigger, family)?;

    let thresholds = database.pressure_thresholds();
    let defaults = MemoryConfig::default().thresholds;
    let mut settings = vec![
        Setting("store_cache_bytes", Ok(Reading::Observed(reserved))),
        Setting("total_ceiling_bytes", Ok(Reading::Observed(ceiling))),
        Setting("write_buffer_percent", Ok(Reading::Configured(percent))),
        Setting("write_buffer_limit_bytes", Ok(Reading::Configured(limit))),
        Setting("family_write_buffer_bytes", Ok(Reading::Configured(family))),
        Setting("log_flush_trigger_bytes", Ok(Reading::Configured(trigger))),
    ];
    settings.extend(write_limits(&WriteLimits::default()));
    for (name, value, default) in [
        (
            "governed_percent",
            thresholds.governed_percent,
            defaults.governed_percent,
        ),
        (
            "write_buffer_percent_of_limit",
            thresholds.write_buffer_percent_of_limit,
            defaults.write_buffer_percent_of_limit,
        ),
        (
            "cache_percent_of_capacity",
            thresholds.cache_percent_of_capacity,
            defaults.cache_percent_of_capacity,
        ),
        (
            "pinned_percent_of_capacity",
            thresholds.pinned_percent_of_capacity,
            defaults.pinned_percent_of_capacity,
        ),
    ] {
        confirm(name, default.into(), Some(value.into()))?;
        settings.push(Setting(name, Ok(Reading::Observed(value.into()))));
    }
    Ok(settings)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_options_file_that_differs_or_does_not_say_is_refused() {
        let right = "[DBOptions]\n  max_total_wal_size=9\n[CFOptions \"a\"]\n  \
                     write_buffer_size=4\n[CFOptions \"b\"]\n  write_buffer_size=4\n";
        assert_eq!(confirm_options(right, 9, 4), Ok(()));
        for wrong in [
            right.replace("wal_size=9", "wal_size=8"),
            right.replacen("buffer_size=4", "buffer_size=5", 1),
            right.replace(
                "\"b\"]\n  write_buffer_size=4",
                "\"b\"]\n  write_buffer_size=x",
            ),
            right.replace("max_total_wal_size=9", ""),
            right.replace("write_buffer_size=4", ""),
            // One family does not say, and the other does.
            right.replacen("write_buffer_size=4", "", 1),
            right.replace("[DBOptions]", "[Other]"),
        ] {
            assert!(confirm_options(&wrong, 9, 4).is_err(), "{wrong}");
        }
    }

    #[test]
    fn the_requested_defaults_are_the_product_s() {
        let defaults = Requested::defaults(MemoryConfig::DEFAULT_STORE_CACHE);
        let product = MemoryConfig::default();
        assert_eq!(defaults.total_ceiling_bytes, product.total_ceiling);
        assert_eq!(defaults.write_buffer_percent, product.write_buffer_percent);
        assert_eq!(recovery(&defaults), RecoveryConfig::default());
    }
}
