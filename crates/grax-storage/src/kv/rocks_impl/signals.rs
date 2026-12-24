//! The engine's work and backpressure figures, read from its properties.

use rocksdb::{
    properties::{
        num_files_at_level, PropName, ACTUAL_DELAYED_WRITE_RATE, IS_WRITE_STOPPED,
        NUM_RUNNING_COMPACTIONS, NUM_RUNNING_FLUSHES, NUM_SNAPSHOTS, OLDEST_SNAPSHOT_TIME,
    },
    DEFAULT_COLUMN_FAMILY_NAME,
};

#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::fault::FigureProperty;

use super::{bound_family, figures::PropertySource, status::Site, RocksDatabaseOwner};
use crate::{
    kv::{family::CfId, lifecycle::MeasurementAvailability},
    Availability, Figure, StorageError, StoreSignals,
};

impl RocksDatabaseOwner {
    /// Every figure, with the engine-wide properties read through `source`.
    pub(super) fn store_signals_from(&self, source: PropertySource<'_>) -> StoreSignals {
        // These cover the whole engine, so one family is asked.
        let one = |property: &'static PropName| {
            source(DEFAULT_COLUMN_FAMILY_NAME, property)?
                .map(Availability::Available)
                .ok_or_else(|| no_value(property.as_str()))
        };
        // The rate reads zero when a stop is the only hold, so when both read as clear it is read
        // again: a move from stopped to delayed between the reads is then not published as no stall.
        let delayed = one(ACTUAL_DELAYED_WRITE_RATE);
        let stopped = one(IS_WRITE_STOPPED);
        let delayed = match (&delayed, &stopped) {
            (Ok(Availability::Available(0)), Ok(Availability::Available(0))) => {
                one(ACTUAL_DELAYED_WRITE_RATE)
            }
            _ => delayed,
        };
        let level0 = self.files_at_level(0);
        StoreSignals {
            pending_compaction_bytes: self.pending_compaction_signal(),
            running_compactions: one(NUM_RUNNING_COMPACTIONS),
            running_flushes: one(NUM_RUNNING_FLUSHES),
            write_stopped: stopped.map(|figure| match figure {
                Availability::Available(value) => Availability::Available(value != 0),
                Availability::NotExposed(reason) => Availability::NotExposed(reason),
            }),
            delayed_write_rate: delayed,
            level_files: std::array::from_fn(|level| {
                let counts = match level {
                    0 => level0.clone(),
                    _ => self.files_at_level(level),
                };
                counts.and_then(|counts| {
                    counts
                        .into_iter()
                        .try_fold(0u64, u64::checked_add)
                        .map(Availability::Available)
                        .ok_or(StorageError::CounterOverflow("level file count"))
                })
            }),
            level0_files_largest_keyspace: level0
                .map(|counts| Availability::Available(counts.into_iter().max().unwrap_or(0))),
            snapshot_count: one(NUM_SNAPSHOTS),
            oldest_snapshot_unix_seconds: one(OLDEST_SNAPSHOT_TIME),
        }
    }

    /// The engine's reading of an engine-wide property, or the answer a test armed for it.
    pub(super) fn signal_property(
        &self,
        family: &str,
        property: &'static PropName,
    ) -> Result<Option<u64>, StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        if let Some(answer) = self
            .faults
            .as_ref()
            .and_then(|plan| plan.figure_answer(armed_signal(property)?, 0))
        {
            return answer.reading();
        }
        self.engine_property(family, property)
    }

    fn pending_compaction_signal(&self) -> Figure<u64> {
        match self.pending_compaction_figure()? {
            MeasurementAvailability::Available(bytes) => Ok(Availability::Available(bytes)),
            MeasurementAvailability::Unavailable => Err(no_value("pending compaction estimate")),
        }
    }

    /// The table files each family holds at `level`.
    fn files_at_level(&self, level: usize) -> Result<Vec<u64>, StorageError> {
        let property = num_files_at_level(level);
        CfId::ALL
            .into_iter()
            .map(|family| {
                #[cfg(any(test, feature = "fault-injection"))]
                if let Some(answer) = self.faults.as_ref().and_then(|plan| {
                    let index = CfId::ALL
                        .iter()
                        .position(|candidate| *candidate == family)?;
                    plan.figure_answer(FigureProperty::LevelFiles, index)
                }) {
                    return answer.reading()?.ok_or_else(|| no_value(property.as_str()));
                }
                // The engine gives this count as text only.
                let handle = bound_family(&self.inner, family)?;
                let text = self
                    .inner
                    .property_value_cf(&handle, property.as_c_str())
                    .map_err(|error| self.latch.engine_status(&error, Site::Measure))?
                    .ok_or_else(|| no_value(property.as_str()))?;
                let Ok(count) = text.parse() else {
                    return Err(StorageError::Io(format!(
                        "{} is not a count",
                        property.as_str()
                    )));
                };
                Ok(count)
            })
            .collect()
    }
}

/// The name an armed answer for an engine-wide property is filed under.
#[cfg(any(test, feature = "fault-injection"))]
fn armed_signal(property: &PropName) -> Option<FigureProperty> {
    [
        (NUM_RUNNING_COMPACTIONS, FigureProperty::RunningCompactions),
        (NUM_RUNNING_FLUSHES, FigureProperty::RunningFlushes),
        (IS_WRITE_STOPPED, FigureProperty::WriteStopped),
        (ACTUAL_DELAYED_WRITE_RATE, FigureProperty::DelayedWriteRate),
        (NUM_SNAPSHOTS, FigureProperty::SnapshotCount),
        (OLDEST_SNAPSHOT_TIME, FigureProperty::OldestSnapshotTime),
    ]
    .into_iter()
    .find_map(|(named, armed)| (named.as_c_str() == property.as_c_str()).then_some(armed))
}

fn no_value(what: &str) -> StorageError {
    StorageError::Io(format!("the engine reported no {what}"))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::kv::rocks_impl::{fixtures::fresh_owner, scratch::ScratchDir};

    fn value(figure: &Figure<u64>) -> u64 {
        match figure {
            Ok(Availability::Available(value)) => *value,
            other => panic!("expected a figure, got {other:?}"),
        }
    }

    #[test]
    fn a_property_with_no_value_is_an_error_and_the_others_are_still_read() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let signals = owner.store_signals_from(&|_, property| {
            Ok((property.as_c_str() != IS_WRITE_STOPPED.as_c_str()).then_some(3))
        });
        assert!(matches!(signals.write_stopped, Err(StorageError::Io(_))));
        assert_eq!(value(&signals.delayed_write_rate), 3);
        assert_eq!(value(&signals.running_flushes), 3);
    }

    #[test]
    fn the_rate_is_read_again_only_when_it_and_the_stop_flag_both_read_as_clear() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        for (stopped, rate_reads, rate) in [(0, 2, 17), (1, 1, 0)] {
            let reads = Cell::new(0);
            let signals = owner.store_signals_from(&|_, property| {
                if property.as_c_str() == ACTUAL_DELAYED_WRITE_RATE.as_c_str() {
                    reads.set(reads.get() + 1);
                    return Ok(Some(if reads.get() == 1 { 0 } else { 17 }));
                }
                Ok(Some(stopped))
            });
            assert_eq!(reads.get(), rate_reads, "stopped {stopped}");
            assert_eq!(value(&signals.delayed_write_rate), rate);
        }
    }
}
