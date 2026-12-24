//! The adapter of the current tree (RocksDB): what differs between the two builds.

use std::path::Path;

use grax_storage::{CommitEffects, Database, EffectsSink, MemoryConfig, StorageError, WriteLimits};

pub const ARM: &str = "rocksdb";

/// What `Database::create` does with a commit's effects: nothing.
struct Discard;

impl EffectsSink for Discard {
    fn consume(&self, _: CommitEffects) {}
}

fn memory(store_cache: usize) -> MemoryConfig {
    MemoryConfig {
        store_cache,
        ..MemoryConfig::default()
    }
}

pub fn create(path: &Path, store_cache: usize) -> Result<Database, StorageError> {
    Database::create_with_config(
        path,
        WriteLimits::default(),
        memory(store_cache),
        Box::new(Discard),
    )
}

pub fn open(path: &Path, store_cache: usize) -> Result<Database, StorageError> {
    Database::open_with_config(
        path,
        WriteLimits::default(),
        memory(store_cache),
        Box::new(Discard),
    )
}

pub fn maintain(database: &mut Database) -> Result<(), StorageError> {
    database.maintain().map(drop)
}
