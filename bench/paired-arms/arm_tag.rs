//! The adapter of the `redb-final` tree: what differs between the two builds.

// What the record calls this engine is a constant, so a build of this adapter must be of it.
#[cfg(not(feature = "backend-redb"))]
compile_error!("the redb adapter is built with the feature backend-redb");

use std::{error::Error, path::Path, time::Duration};

use grax_core::MemoryOwner;
use grax_storage::{CommitEffects, Database, EffectsSink, MemoryConfig, StorageError, WriteLimits};

use crate::paired::{
    memory::{Pressure, ENGINE_FIGURES},
    quiesce::EngineWork,
    quiesce::NO_BACKGROUND_WORK,
    record::{Figure, Figures, BACKLOG_FIGURES, UNWAITED},
    settings::{confirm, write_limits, Reading, Requested, Setting},
};

pub const ARM: &str = "redb";
pub const HAS_ENGINE_LOG: bool = false;
/// A drop has no limit; the value is the other arm's.
pub const CLOSE_LIMIT: Duration = Duration::from_secs(1800);
pub fn quiescence(disk_waits: bool) -> String {
    let durable = match disk_waits {
        true => "commits are durable when they return".to_owned(),
        false => format!("{UNWAITED}, so no commit is known durable when it returns"),
    };
    format!("{durable}, and the build reports no background work of its engine; then a drop")
}

pub fn persist(disk_waits: bool) -> String {
    match disk_waits {
        true => "every commit is of immediate durability, so the last commit's return is the \
                 persist; no separate call is made"
            .to_owned(),
        false => format!(
            "every commit is of immediate durability, but {UNWAITED}, so no commit is known \
             durable at its return; no separate call is made"
        ),
    }
}

pub fn close(database: Database, _: Duration) -> Result<(), String> {
    drop(database);
    Ok(())
}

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

/// The tag reports no background work.
pub fn engine_work(_: &Database) -> Result<Option<EngineWork>, String> {
    Ok(None)
}

/// Why this build cannot express a read cell, where it cannot: only the planted one, so far.
pub fn inexpressible(cell: &str) -> Option<&'static str> {
    (cell == crate::paired::PLANTED).then_some("planted: no build expresses this cell")
}

pub fn backlog(_: &Database) -> Figures {
    BACKLOG_FIGURES
        .map(|name| {
            let reason = NO_BACKGROUND_WORK.into();
            (name.to_owned(), Figure::Inapplicable { reason })
        })
        .into()
}

/// redb reports no figure of its own memory and has no pressure state.
pub fn engine_memory(_: &Database) -> Result<(Figures, Pressure), Box<dyn Error>> {
    let reason = "the redb build reports no engine memory";
    let figures = ENGINE_FIGURES.map(|name| {
        let reason = reason.into();
        (name.to_owned(), Figure::Inapplicable { reason })
    });
    Ok((figures.into(), Pressure::Inapplicable(reason.into())))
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
