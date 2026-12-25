//! How `maintain` is sampled in the current tree (RocksDB), whose `maintain` takes the store by
//! reference: the engine's accounting and pressure are read while it runs.

use std::time::Duration;

use grax_storage::{Database, MaintenanceOutcome, StorageError};

use super::{process, sample_while, with_engine, Read, Series, Taken};
use crate::{arm, paired::Outcome};

impl Series {
    /// Takes one sample of the process, the governor and the engine, from any thread.
    pub fn sampler<'a>(
        database: &'a Database,
        read: &'a Read<'a>,
    ) -> impl FnMut() -> Taken + Send + 'a {
        move || {
            let figures = process(database.governor(), read);
            with_engine(figures, arm::engine_memory(database))
        }
    }

    pub fn maintain(
        &mut self,
        database: &mut Database,
        interval: Duration,
        read: &Read,
    ) -> Outcome<MaintenanceOutcome> {
        let database: &Database = database;
        let take = Series::sampler(database, read);
        let work = || database.maintain();
        let maintained: Result<_, StorageError> =
            sample_while(self, "maintain", interval, take, work)?;
        Ok(maintained?)
    }
}

#[cfg(test)]
mod tests {
    use grax_core::PropMap;

    use super::{
        super::{entries, Entry},
        *,
    };
    use crate::paired::{
        memory::tests::host_answers, record::Figure, settings::Requested, tests::Scratch,
    };

    #[test]
    fn a_sample_of_the_engine_falls_inside_maintain() {
        let scratch = Scratch::new("series-maintain");
        let path = scratch.0.join("store");
        let mut database = arm::create(&path, &Requested::defaults(32 << 20)).unwrap();
        let side = scratch.0.join("side");
        let mut series = Series::start(&side, &database, &host_answers).unwrap();
        let inside = |read: &Entry| read.point == "maintain";
        // A call can end between two samples; with rows to write out each time, one soon does not.
        for _ in 0..50 {
            let write = database.begin_write().unwrap();
            for _ in 0..200 {
                write.create_node(Vec::new(), PropMap::new()).unwrap();
            }
            write.commit().unwrap();
            series
                .maintain(&mut database, Duration::ZERO, &host_answers)
                .unwrap();
            if entries(&side).unwrap().iter().any(inside) {
                break;
            }
        }
        let read = entries(&side).unwrap();
        let entry = read.iter().find(|entry| inside(entry)).unwrap();
        for name in ["engine_cache_bytes", "accounting_compaction_work_bytes"] {
            assert!(entry.figures.contains_key(name), "{name}");
        }
        assert!(matches!(
            entry.figures["engine_cache_bytes"],
            Figure::Measured { .. }
        ));
        assert!(
            matches!(entry.pressure, Some(Ok(_))),
            "{:?}",
            entry.pressure
        );
        assert!(entry.figures.contains_key("governor_in_use_bytes"));
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }
}
