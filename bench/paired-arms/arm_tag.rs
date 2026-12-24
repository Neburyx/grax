//! The adapter of the `redb-final` tree: what differs between the two builds.

use std::{error::Error, path::Path};

use grax_core::MemoryOwner;
use grax_storage::{CommitEffects, Database, EffectsSink, MemoryConfig, StorageError, WriteLimits};

use crate::paired::settings::{confirm, write_limits, Reading, Requested, Setting};

pub const ARM: &str = "redb";

/// What `Database::create` does with a commit's effects: nothing.
struct Discard;

impl EffectsSink for Discard {
    fn consume(&self, _: CommitEffects) {}
}

fn memory(requested: &Requested) -> MemoryConfig {
    MemoryConfig {
        store_cache: requested.store_cache_bytes,
        total_ceiling: requested.total_ceiling_bytes,
    }
}

pub fn create(path: &Path, requested: &Requested) -> Result<Database, StorageError> {
    Database::create_with_config(
        path,
        WriteLimits::default(),
        memory(requested),
        Box::new(Discard),
    )
}

pub fn open(path: &Path, requested: &Requested) -> Result<Database, StorageError> {
    Database::open_with_config(
        path,
        WriteLimits::default(),
        memory(requested),
        Box::new(Discard),
    )
}

pub fn maintain(database: &mut Database) -> Result<(), StorageError> {
    database.maintain().map(drop)
}

pub fn effective(
    database: &Database,
    _: &Path,
    requested: &Requested,
) -> Result<Vec<Setting>, Box<dyn Error>> {
    let governor = database.governor();
    let reserved = governor.in_use_by(MemoryOwner::StoreCache) as u64;
    let cap = governor.cap() as u64;
    confirm(
        "store_cache_bytes",
        requested.store_cache_bytes as u64,
        Some(reserved),
    )?;
    confirm(
        "total_ceiling_bytes",
        requested.total_ceiling_bytes as u64,
        Some(cap),
    )?;
    let absent = |reason| move |name| Setting(name, Err(reason));
    let mut settings = vec![
        Setting("store_cache_bytes", Ok(Reading::Observed(reserved))),
        Setting("total_ceiling_bytes", Ok(Reading::Observed(cap))),
    ];
    settings.extend(
        [
            "write_buffer_percent",
            "write_buffer_limit_bytes",
            "family_write_buffer_bytes",
        ]
        .map(absent("redb has no write buffers")),
    );
    settings.push(absent("redb keeps no write-ahead log")(
        "log_flush_trigger_bytes",
    ));
    settings.extend(write_limits(&WriteLimits::default()));
    settings.extend(
        [
            "governed_percent",
            "write_buffer_percent_of_limit",
            "cache_percent_of_capacity",
            "pinned_percent_of_capacity",
        ]
        .map(absent("the redb build has no pressure thresholds")),
    );
    Ok(settings)
}
