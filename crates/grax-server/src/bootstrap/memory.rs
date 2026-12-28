//! Whether the memory settings work, asked before the database folder is touched. Storage, the
//! server's read guard and the log each say what they need; no rule of theirs is written here.

use grax::log::LogConfig;
use grax::DatabaseCapacity;
use grax_storage::{MemoryConfig, WriteLimits};

use super::parser::MEMORY_MIB_RANGE;
use super::{BootstrapExtendedKey, BootstrapValidationError};
use crate::ServerConfig;

/// The configuration storage is given for the two settings.
pub(super) fn memory_config(limit_mib: u64, cache_mib: Option<u64>) -> MemoryConfig {
    let bytes =
        |mib: u64| usize::try_from(mib).map_or(usize::MAX, |mib| mib.saturating_mul(1 << 20));
    let mut memory = MemoryConfig::with_ceiling(bytes(limit_mib));
    // The default is a quarter in whole MiB, so that the start log says what is in force.
    memory.store_cache = bytes(cache_mib.unwrap_or(limit_mib / 4));
    memory
}

/// Whether storage takes the configuration and, with what the log keeps taken off, the limit still
/// funds the reads the server runs at once.
fn works(memory: &MemoryConfig, server: &ServerConfig) -> bool {
    let limits = WriteLimits::default();
    let Ok(figures) = memory.check(&limits) else {
        return false;
    };
    let log = LogConfig::default().reserved_bytes();
    let Some(total_ceiling) = memory.total_ceiling.checked_sub(log) else {
        return false;
    };
    let capacity = DatabaseCapacity {
        total_ceiling,
        store_cache: memory.store_cache,
        fixed_floors: figures.fixed_floors,
        write_lane: figures.write_lane,
        max_open_read_txns: limits.max_open_read_txns,
    };
    server.validate(&capacity).is_ok()
}

/// The first of `from..=to` that `holds`, which holds for all after it; `None` if not for `to`.
fn first(mut from: u64, mut to: u64, holds: impl Fn(u64) -> bool) -> Option<u64> {
    if !holds(to) {
        return None;
    }
    while from < to {
        let middle = from + (to - from) / 2;
        if holds(middle) {
            to = middle;
        } else {
            from = middle + 1;
        }
    }
    Some(from)
}

/// Refuses settings that do not work. A bound is named only where the settings work with it.
pub(super) fn check_memory(
    limit_mib: u64,
    cache_mib: Option<u64>,
    server: &ServerConfig,
) -> Result<(), BootstrapValidationError> {
    let fits = |limit, cache| works(&memory_config(limit, cache), server);
    if fits(limit_mib, cache_mib) {
        return Ok(());
    }
    let most_mib = *MEMORY_MIB_RANGE.end() as u64;
    let refused = |key, value_mib, bound_mib, at_least| {
        Err(BootstrapValidationError::Memory {
            key,
            value_mib,
            bound_mib,
            at_least,
        })
    };
    if let Some(cache) = cache_mib {
        // The least cache any limit can hold; half the range leaves room for the rest.
        if let Some(least) = first(1, most_mib / 2, |cache| fits(most_mib, Some(cache))) {
            let key = BootstrapExtendedKey::StorageCacheMib;
            if fits(limit_mib, Some(least)) {
                if cache < least {
                    return refused(key, cache, least, true);
                }
                let over = first(least, limit_mib, |cache| !fits(limit_mib, Some(cache)));
                return refused(key, cache, over.map_or(limit_mib, |over| over - 1), false);
            }
            // This limit holds no cache. It alone will do only if some limit holds this one.
            if cache < least || !fits(most_mib, Some(cache)) {
                let limit = first(1, most_mib, |limit| fits(limit, Some(least)));
                return Err(BootstrapValidationError::MemoryBoth {
                    limit_mib,
                    cache_mib: cache,
                    works_limit_mib: limit.unwrap_or(most_mib),
                    works_cache_mib: least,
                });
            }
        }
    }
    let least = first(1, most_mib, |limit| fits(limit, cache_mib)).unwrap_or(most_mib);
    let key = BootstrapExtendedKey::StorageMemoryLimitMib;
    refused(key, limit_mib, least, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(limit_mib: u64, cache_mib: Option<u64>) -> (&'static str, u64, u64, bool) {
        match check_memory(limit_mib, cache_mib, &ServerConfig::default()) {
            Err(BootstrapValidationError::Memory {
                key,
                value_mib,
                bound_mib,
                at_least,
            }) => (key.label(), value_mib, bound_mib, at_least),
            other => panic!("{limit_mib} {cache_mib:?}: {other:?}"),
        }
    }

    #[test]
    fn what_a_refusal_says_works_when_applied() {
        const MOST: u64 = 1 << 30;
        let caches = [1, 15, 16, 64, 466, 2000, MOST].map(Some);
        for limit in [1, 100, 465, 466, 598, 599, 1024, MOST] {
            for cache in caches.into_iter().chain([None]) {
                let server = ServerConfig::default();
                let (limit, cache) = match check_memory(limit, cache, &server) {
                    Ok(()) => continue,
                    Err(BootstrapValidationError::Memory { key, bound_mib, .. }) => match key {
                        BootstrapExtendedKey::StorageCacheMib => (limit, Some(bound_mib)),
                        _ => (bound_mib, cache),
                    },
                    Err(BootstrapValidationError::MemoryBoth {
                        works_limit_mib,
                        works_cache_mib,
                        ..
                    }) => (works_limit_mib, Some(works_cache_mib)),
                    Err(other) => panic!("{other:?}"),
                };
                assert!(taken(limit, cache), "{limit} {cache:?}");
            }
        }
        for (limit, cache) in [(1, 1), (100, MOST), (100, 1)] {
            assert!(matches!(
                check_memory(limit, Some(cache), &ServerConfig::default()),
                Err(BootstrapValidationError::MemoryBoth { .. })
            ));
        }
    }

    fn taken(limit_mib: u64, cache_mib: Option<u64>) -> bool {
        check_memory(limit_mib, cache_mib, &ServerConfig::default()).is_ok()
    }

    #[test]
    fn a_setting_that_does_not_work_is_named_with_how_far_to_change_it() {
        const LIMIT: &str = "storage.memory_limit_mib";
        const CACHE: &str = "storage.cache_mib";
        assert!(taken(1024, None));
        for limit in [1, 500] {
            let (key, value, least, at_least) = refused(limit, None);
            assert_eq!((key, value, at_least), (LIMIT, limit, true));
            assert!(taken(least, None) && !taken(least - 1, None), "{least}");
        }

        let (key, value, least, at_least) = refused(1024, Some(1));
        assert_eq!((key, value, at_least), (CACHE, 1, true));
        assert!(taken(1024, Some(least)) && !taken(1024, Some(least - 1)));

        let (key, value, most, at_least) = refused(1024, Some(2000));
        assert_eq!((key, value, at_least), (CACHE, 2000, false));
        assert!(taken(1024, Some(most)) && !taken(1024, Some(most + 1)));

        // With no cache that would do, it is the limit, for the cache that was set.
        let (key, value, limit, at_least) = refused(100, Some(64));
        assert_eq!((key, value, at_least), (LIMIT, 100, true));
        assert!(taken(limit, Some(64)) && !taken(limit - 1, Some(64)));
    }

    /// The README's figures follow the constants they come from.
    #[test]
    fn the_readme_gives_the_least_limit_and_cache_that_work() {
        let (_, _, limit, _) = refused(1, None);
        let (_, _, cache, _) = refused(1024, Some(1));
        let (_, _, least, _) = refused(1, Some(cache));
        let said = format!(
            "at least {limit} MiB with the default cache, and at least {least} MiB with the \
             least cache, {cache} MiB"
        );
        let readme = include_str!("../../README.md");
        let readme = readme.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(readme.contains(&said), "{said}");
    }
}
