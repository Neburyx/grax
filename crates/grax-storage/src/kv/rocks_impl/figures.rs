//! The engine figures read from its properties: the cache capacity every family reports, the
//! memtable sizes and the table-reader memory, each summed over `default` and the Grax families.
//! A property source is a parameter, so a test can fail or change one reading without damaging an
//! engine. A figure is what the engine reports, an approximation for the memtable sizes and the
//! table-reader memory; Grax estimates nothing, and a figure the engine does not expose is a typed gap.

use rocksdb::properties::{
    PropName, BLOCK_CACHE_CAPACITY, CUR_SIZE_ACTIVE_MEM_TABLE, CUR_SIZE_ALL_MEM_TABLES,
    ESTIMATE_TABLE_READERS_MEM, SIZE_ALL_MEM_TABLES,
};

use super::{
    definitions::family_names,
    status::{engine_status, Site},
    RocksDatabaseOwner,
};
use crate::{Availability, Figure, StorageError};

/// Reads one integer property of one family by name: `None` when the engine reports no value.
pub(super) type PropertySource<'a> =
    &'a dyn Fn(&str, &'static PropName) -> Result<Option<u64>, StorageError>;

/// Why each figure the safe binding cannot read is not reported.
pub(super) const BLOCK_ONLY_GAP: &str =
    "the engine reports no per-role cache usage the binding can read without formatting a string";
pub(super) const COMPACTION_GAP: &str = "the engine exposes no figure for compaction memory";
pub(super) const ITERATOR_GAP: &str = "the engine exposes no figure for iterator memory";

impl RocksDatabaseOwner {
    /// The engine's own reading of one property of one family.
    pub(super) fn engine_property(
        &self,
        family: &str,
        property: &'static PropName,
    ) -> Result<Option<u64>, StorageError> {
        let handle = self
            .inner
            .cf_handle(family)
            .ok_or_else(|| StorageError::Io(format!("column family {family} is not open")))?;
        self.inner
            .property_int_value_cf(&handle, property.as_c_str())
            .map_err(|error| engine_status(&error, Site::Measure))
    }

    /// The capacity every family's cache reports, checked against the configured budget.
    pub(super) fn cache_capacity(&self, source: PropertySource<'_>) -> Figure<usize> {
        capacity_figure(source, self.resources.store_budget)
    }
}

impl RocksDatabaseOwner {
    /// The engine memory observation, every property read through `source`.
    pub(super) fn engine_memory_from(
        &self,
        source: PropertySource<'_>,
    ) -> Result<crate::EngineMemory, StorageError> {
        let resources = &self.resources;
        let limit = resources.write_buffers.get_buffer_size();
        let usage = resources.write_buffers.get_usage();
        Ok(crate::EngineMemory {
            cache_capacity: self.cache_capacity(source),
            memtable_active: sum_figure(source, CUR_SIZE_ACTIVE_MEM_TABLE),
            memtable_unflushed: sum_figure(source, CUR_SIZE_ALL_MEM_TABLES),
            memtable_retained: sum_figure(source, SIZE_ALL_MEM_TABLES),
            table_readers: sum_figure(source, ESTIMATE_TABLE_READERS_MEM),
            block_only_usage: Ok(Availability::NotExposed(BLOCK_ONLY_GAP)),
            compaction_memory: Ok(Availability::NotExposed(COMPACTION_GAP)),
            iterator_memory: Ok(Availability::NotExposed(ITERATOR_GAP)),
            shared_cache: crate::SharedCacheFigures {
                configured_capacity: resources.store_budget,
                usage: resources.cache.get_usage(),
                pinned_usage: resources.cache.get_pinned_usage(),
            },
            write_buffers: crate::WriteBufferFigures {
                configured_limit: limit,
                usage,
                overshoot: usage.saturating_sub(limit),
                configured_family_buffer: resources.family_buffer,
            },
        })
    }

    /// Test seam: [`Self::engine_memory_from`] with one reading replaced by `answer`, so a test
    /// can fail a reading or make one family report another value.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn engine_memory_overriding_for_test(
        &self,
        family: &str,
        property: &str,
        answer: Result<u64, String>,
    ) -> Result<crate::EngineMemory, StorageError> {
        self.engine_memory_from(&|name, wanted| {
            if name == family && wanted.as_str() == property {
                return answer.clone().map(Some).map_err(StorageError::Io);
            }
            self.engine_property(name, wanted)
        })
    }
}

fn missing(family: &str, property: &PropName) -> StorageError {
    StorageError::Io(format!(
        "the engine reported no {} for column family {family}",
        property.as_str()
    ))
}

/// The figure for one property summed over `default` and every Grax family, with checked addition.
fn sum_figure(source: PropertySource<'_>, property: &'static PropName) -> Figure<u64> {
    family_names()
        .try_fold(0u64, |total, family| {
            let value = source(family, property)?.ok_or_else(|| missing(family, property))?;
            total.checked_add(value).ok_or_else(|| {
                StorageError::Io(format!("the sum of {} overflowed", property.as_str()))
            })
        })
        .map(Availability::Available)
}

/// The capacity every family's cache reports, each compared with the configured budget.
fn capacity_figure(source: PropertySource<'_>, configured: usize) -> Figure<usize> {
    for family in family_names() {
        let reported = source(family, BLOCK_CACHE_CAPACITY)?
            .ok_or_else(|| missing(family, BLOCK_CACHE_CAPACITY))?;
        if usize::try_from(reported).ok() != Some(configured) {
            return Err(StorageError::Io(format!(
                "column family {family} reports a block cache capacity of {reported} bytes, not the configured {configured}"
            )));
        }
    }
    Ok(Availability::Available(configured))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index_of(family: &str) -> u64 {
        family_names().position(|name| name == family).unwrap() as u64
    }

    #[test]
    fn a_sum_reads_every_family_once_and_adds_exactly() {
        let seen = std::cell::RefCell::new(Vec::new());
        let source = |family: &str, _: &'static PropName| {
            seen.borrow_mut().push(family.to_owned());
            Ok(Some(1u64 << index_of(family)))
        };
        let total = sum_figure(&source, SIZE_ALL_MEM_TABLES).unwrap();
        // 25 families: default and the 24 Grax families, each read once, each contributing a
        // distinct power of two, so the total proves which families were read.
        assert!(matches!(total, Availability::Available(value) if value == (1 << 25) - 1));
        let names: Vec<_> = family_names().map(str::to_owned).collect();
        assert_eq!(*seen.borrow(), names);
        assert_eq!(names.len(), 25);
    }

    #[test]
    fn a_missing_reading_in_the_first_or_the_last_family_is_a_failure_naming_it() {
        for target in [
            family_names().next().unwrap(),
            family_names().last().unwrap(),
        ] {
            let source =
                |family: &str, _: &'static PropName| Ok((family != target).then_some(1u64));
            let error = sum_figure(&source, ESTIMATE_TABLE_READERS_MEM).unwrap_err();
            assert!(error.to_string().contains(target), "{target}: {error}");
        }
    }

    #[test]
    fn a_sum_that_overflows_is_a_failure_not_a_wrapped_figure() {
        let source = |_: &str, _: &'static PropName| Ok(Some(u64::MAX / 2));
        assert!(sum_figure(&source, CUR_SIZE_ACTIVE_MEM_TABLE).is_err());
        let source = |family: &str, _: &'static PropName| {
            Ok(Some(if family == "default" { u64::MAX } else { 1 }))
        };
        assert!(sum_figure(&source, CUR_SIZE_ALL_MEM_TABLES).is_err());
    }

    #[test]
    fn one_family_with_another_capacity_fails_the_check_wherever_it_is() {
        for odd in [
            family_names().next().unwrap(),
            family_names().last().unwrap(),
        ] {
            let source =
                |family: &str, _: &'static PropName| Ok(Some(if family == odd { 7 } else { 4096 }));
            let error = capacity_figure(&source, 4096).unwrap_err();
            assert!(error.to_string().contains(odd), "{odd}: {error}");
        }
        let source = |_: &str, _: &'static PropName| Ok(Some(4096));
        assert!(matches!(
            capacity_figure(&source, 4096),
            Ok(Availability::Available(4096))
        ));
    }
}
