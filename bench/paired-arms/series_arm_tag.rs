//! How `maintain` is sampled in the `redb-final` tree, whose `maintain` takes the store for itself:
//! the sampling thread holds a clone of the governor and reads the host, and nothing of the engine.

use std::time::Duration;

use grax_storage::{Database, MaintenanceOutcome, StorageError};

use super::{process, sample_while, Read, Series, Taken};
use crate::paired::{
    memory::{Pressure, ENGINE_FIGURES},
    record::Figure,
    Outcome,
};

impl Series {
    /// Takes one sample of the process and the governor, from any thread. It holds a clone of the
    /// governor and nothing of the store.
    pub fn sampler<'a>(
        database: &Database,
        read: &'a Read<'a>,
    ) -> impl FnMut() -> Taken + Send + 'a {
        let governor = database.governor().clone();
        move || {
            let reason = "the redb build gives no engine reading in a sample";
            let mut figures = process(&governor, read);
            for name in ENGINE_FIGURES {
                let reason = reason.into();
                figures.insert(name.into(), Figure::Inapplicable { reason });
            }
            (figures, Some(Ok(Pressure::Inapplicable(reason.into()))))
        }
    }

    pub fn maintain(
        &mut self,
        database: &mut Database,
        interval: Duration,
        read: &Read,
    ) -> Outcome<MaintenanceOutcome> {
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
    use crate::{
        arm,
        paired::{memory::tests::host_answers, settings::Requested, tests::Scratch},
    };

    #[test]
    fn a_sample_of_the_governor_falls_inside_maintain() {
        let scratch = Scratch::new("series-maintain");
        let path = scratch.0.join("store");
        let mut database = arm::create(&path, &Requested::defaults(32 << 20)).unwrap();
        let side = scratch.0.join("side");
        let mut series = Series::start(&side, &database, &host_answers).unwrap();
        let inside = |read: &Entry| read.point == "maintain";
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
        assert!(matches!(
            entry.figures["governor_in_use_bytes"],
            Figure::Measured { .. }
        ));
        assert!(matches!(
            entry.figures["engine_cache_bytes"],
            Figure::Inapplicable { .. }
        ));
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }
}
