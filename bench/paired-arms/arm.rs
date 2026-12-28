//! The adapter of the current tree (RocksDB): what differs between the two builds.

use std::{error::Error, fs, path::Path, time::Duration};

use grax_core::MemoryOwner;
use grax_storage::{
    Availability, ClassUse, CloseLimits, CommitEffects, Database, EffectsSink, MemoryClassName,
    MemoryConfig, PressureState, RecoveryConfig, StorageError, WriteLimits,
};

use crate::paired::{
    memory::Pressure,
    quiesce::EngineWork,
    record::{Figure, Figures, BACKLOG_FIGURES, UNWAITED},
    settings::{confirm, write_limits, Reading, Requested, Setting},
};

pub const ARM: &str = "rocksdb";
/// The engine writes, beside its files, a `LOG` of each table it makes.
pub const HAS_ENGINE_LOG: bool = true;
/// Long enough for the flush of full write buffers and the compactions it brings on any disk a
/// run uses; a close that spends it refuses the run.
pub const CLOSE_LIMIT: Duration = Duration::from_secs(1800);
/// What the claim that nothing was left running at a run's end rests on.
pub fn quiescence(disk_waits: bool) -> String {
    let log = match disk_waits {
        true => "the log synced".to_owned(),
        false => format!("a sync of the log asked for, though {UNWAITED}"),
    };
    format!(
        "readings 1 s apart over 10 s, each with no flush or compaction running and all with the \
         same pending compaction bytes, flush count, table files by level and table bytes; then \
         the engine's close, with a limit of 1800 s: {log}, every family flushed, the flush and \
         compaction jobs waited for"
    )
}

/// What makes a commit durable, and so when what the run wrote was.
pub fn persist(disk_waits: bool) -> String {
    match disk_waits {
        true => "every commit is written with a sync of the log, so the last commit's return is \
                 the persist; no separate call is made"
            .to_owned(),
        false => format!(
            "every commit asks for a sync of the log, but {UNWAITED}, so no commit is known \
             durable at its return; no separate call is made"
        ),
    }
}

pub fn close(database: Database, limit: Duration) -> Result<(), String> {
    let closed = database.close_with(CloseLimits { time_limit: limit });
    closed
        .map(drop)
        .map_err(|refused| format!("the close did not end: {refused}"))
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

/// An engine figure as the record holds it: a gap stays a gap, with its reason.
fn held(read: &grax_storage::Figure<u64>) -> Figure {
    match read {
        Ok(Availability::Available(value)) => Figure::Measured { value: *value },
        Ok(Availability::NotExposed(reason)) => Figure::Inapplicable {
            reason: (*reason).into(),
        },
        Err(error) => Figure::Failed {
            reason: error.to_string(),
        },
    }
}

/// A figure the rule for a quiet engine needs, or why it is not to be had.
fn known(name: &str, read: &grax_storage::Figure<u64>) -> Result<u64, String> {
    match read {
        Ok(Availability::Available(value)) => Ok(*value),
        Ok(Availability::NotExposed(reason)) => Err(format!("{name}: {reason}")),
        Err(error) => Err(format!("{name}: {error}")),
    }
}

/// The engine's background work now.
pub fn engine_work(database: &Database) -> Result<Option<EngineWork>, String> {
    let signals = database.store_signals();
    let mut level_files = [0; 7];
    for (files, read) in level_files.iter_mut().zip(&signals.level_files) {
        *files = known("level_files", read)?;
    }
    Ok(Some(EngineWork {
        running_flushes: known("running_flushes", &signals.running_flushes)?,
        running_compactions: known("running_compactions", &signals.running_compactions)?,
        pending_compaction_bytes: known(
            "pending_compaction_bytes",
            &signals.pending_compaction_bytes,
        )?,
        keyspace_flushes: known("keyspace_flushes", &signals.keyspace_flushes)?,
        live_table_bytes: known("live_table_bytes", &signals.live_table_bytes)?,
        level_files,
    }))
}

/// Why this build cannot express a read cell, where it cannot: only the planted one, so far.
pub fn inexpressible(cell: &str) -> Option<&'static str> {
    (cell == crate::paired::PLANTED).then_some("planted: no build expresses this cell")
}

/// The engine's background work and backpressure now, in the order of [`BACKLOG_FIGURES`].
pub fn backlog(database: &Database) -> Figures {
    let signals = database.store_signals();
    let stopped = signals.write_stopped.map(|read| match read {
        Availability::Available(stopped) => Availability::Available(u64::from(stopped)),
        Availability::NotExposed(reason) => Availability::NotExposed(reason),
    });
    let read = [
        &signals.running_flushes,
        &signals.running_compactions,
        &signals.pending_compaction_bytes,
        &signals.level_files[0],
        &stopped,
        &signals.delayed_write_rate,
    ];
    BACKLOG_FIGURES
        .into_iter()
        .zip(read)
        .map(|(name, read)| (name.to_owned(), held(read)))
        .collect()
}

/// The engine's memory figures, its accounting rows and its pressure.
pub fn engine_memory(database: &Database) -> Result<(Figures, Pressure), Box<dyn Error>> {
    let accounting = database.memory_accounting()?;
    let engine = &accounting.engine;
    let measured = |value: usize| Figure::Measured {
        value: value as u64,
    };
    let mut figures: Figures = [
        ("engine_cache_bytes", measured(engine.shared_cache.usage)),
        (
            "engine_cache_pinned_bytes",
            measured(engine.shared_cache.pinned_usage),
        ),
        (
            "engine_write_buffer_bytes",
            measured(engine.write_buffers.usage),
        ),
        (
            "engine_memtable_unflushed_bytes",
            held(&engine.memtable_unflushed),
        ),
        ("engine_table_reader_bytes", held(&engine.table_readers)),
    ]
    .map(|(name, figure)| (name.to_owned(), figure))
    .into();
    for class in &accounting.classes {
        let name = match class.name {
            MemoryClassName::SharedCache => "shared_cache",
            MemoryClassName::WriteBuffers => "write_buffers",
            MemoryClassName::ForegroundWriteBatches => "foreground_write_batches",
            MemoryClassName::PinnedCachePressure => "pinned_cache",
            MemoryClassName::GovernedReadReservations => "governed_read_reservations",
            MemoryClassName::CompactionWork => "compaction_work",
            MemoryClassName::NativeOverhead => "native_overhead",
            _ => return Err("a memory class the driver does not know".into()),
        };
        let used = match &class.used {
            ClassUse::Available(value) => Figure::Measured { value: *value },
            ClassUse::Partial(value, reason) => Figure::Partial {
                value: *value,
                reason: (*reason).into(),
            },
            ClassUse::NotExposed(reason) => Figure::Inapplicable {
                reason: (*reason).into(),
            },
            ClassUse::Failed { detail, .. } => Figure::Failed {
                reason: detail.clone(),
            },
            _ => return Err("a memory figure the driver does not know".into()),
        };
        figures.insert(format!("accounting_{name}_bytes"), used);
    }
    let read = database.memory_pressure()?;
    let pressure = Pressure::Read {
        state: match read.state {
            PressureState::Normal => "normal".into(),
            PressureState::Pressure => "pressure".into(),
        },
        signals: read
            .signals
            .iter()
            .map(|signal| format!("{:?}", signal.kind))
            .collect(),
        unverified: read
            .unverified
            .iter()
            .map(|unread| format!("{}: {}", unread.figure, unread.reason))
            .collect(),
    };
    Ok((figures, pressure))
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

/// The log trigger of the database, the write buffer of every family, and that the engine writes
/// through calls the process's counters see, not through mapped memory.
fn confirm_options(options: &str, trigger: u64, family_buffer: u64) -> Result<(), String> {
    let mapped: Vec<_> = options
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with("allow_mmap_writes="))
        .collect();
    if mapped != ["allow_mmap_writes=false"] {
        return Err("the engine's options do not say that writes are not memory-mapped".into());
    }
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
    fn a_close_that_spends_its_limit_is_refused() {
        let store = std::env::temp_dir().join(format!("paired-close-{}", std::process::id()));
        let database = create(&store, &Requested::defaults(32 << 20)).unwrap();
        let refused = close(database, Duration::ZERO);
        fs::remove_dir_all(&store).unwrap();
        assert!(refused.unwrap_err().contains("did not end"));
        let rule = crate::paired::quiesce::RULE;
        let (apart, over) = (rule.interval.as_secs(), rule.window.as_secs());
        for disk_waits in [true, false] {
            let said = quiescence(disk_waits);
            assert!(said.contains(&format!("limit of {} s", CLOSE_LIMIT.as_secs())));
            assert!(said.contains(&format!("readings {apart} s apart over {over} s")));
        }
    }

    #[test]
    fn a_figure_the_engine_does_not_give_is_not_a_quiet_one() {
        assert_eq!(known("a", &Ok(Availability::Available(0))), Ok(0));
        assert!(known("a", &Ok(Availability::NotExposed("why"))).is_err());
        assert!(known("a", &Err(StorageError::Io("why".into()))).is_err());
    }

    #[test]
    fn an_options_file_that_differs_or_does_not_say_is_refused() {
        let right = "[DBOptions]\n  allow_mmap_writes=false\n  max_total_wal_size=9\n\
                     [CFOptions \"a\"]\n  write_buffer_size=4\n[CFOptions \"b\"]\n  \
                     write_buffer_size=4\n";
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
            right.replace("mmap_writes=false", "mmap_writes=true"),
            right.replace("allow_mmap_writes=false", ""),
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
