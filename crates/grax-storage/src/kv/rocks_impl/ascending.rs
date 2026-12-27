//! Node records for a statement that asks for them in ascending id order, as a scan does: one
//! iterator stepping forward costs less than a point read for each. Whatever it cannot serve is
//! left to the point read, which also meets whatever error there is to meet.

use std::{cell::RefCell, sync::Arc};

use crate::{
    kv::{codec::LogicalValue, family::CfId, point::PointRead, traversal::TraversalBounds},
    StorageError,
};

use super::{codec_error, lease::LeasedIter, traversal::Scan, RocksSnapshot};

/// Ascending reads in a row before an iterator is worth opening.
const OPEN_AFTER: u32 = 3;
/// Entries stepped over towards a key before seeking to it.
const STEPS: u32 = 4;
/// Seeks in a row after which point reads are the cheaper way.
const SEEKS: u32 = 8;
/// Reads an iterator must have served to have paid for itself.
const WORTH: u32 = 64;
/// Point reads made before trying again, doubled each time an iterator did not pay.
const FIRST_PAUSE: u32 = 16;
const LONGEST_PAUSE: u32 = 4096;

#[derive(Default)]
struct State {
    iter: Option<LeasedIter>,
    last: u64,
    ascending: u32,
    seeks: u32,
    served: u32,
    pause: u32,
    penalty: u32,
}

impl State {
    /// Drops the iterator, and after one that did not pay waits longer before the next.
    fn close(&mut self) {
        if self.iter.take().is_some() {
            if self.served >= WORTH {
                self.penalty = 0;
            } else {
                self.penalty = (self.penalty * 2).clamp(FIRST_PAUSE, LONGEST_PAUSE);
                self.pause = self.penalty;
            }
        }
        (self.ascending, self.seeks, self.served) = (0, 0, 0);
    }
}

/// One statement's run of ascending node reads. An iterator it holds pins blocks and files, so
/// it is dropped as soon as the run is over.
#[derive(Default)]
pub(crate) struct Ascending(RefCell<State>);

impl Ascending {
    /// The scan has ended.
    pub(crate) fn close(&self) {
        self.0.borrow_mut().close();
    }

    /// The statement has ended: nothing is carried to the next.
    pub(crate) fn reset(&self) {
        *self.0.borrow_mut() = State::default();
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn is_open(&self) -> bool {
        self.0.borrow().iter.is_some()
    }

    /// As `snapshot.inspect_point` of a node record, with the same checks before it.
    pub(crate) fn inspect<R, T>(
        &self,
        snapshot: &RocksSnapshot<R>,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let LogicalValue::U64(id) = key else {
            return snapshot.inspect_point(CfId::Nodes, key, inspect);
        };
        #[cfg(test)]
        crate::kv::read_fault::check(CfId::Nodes)?;
        let encoded = CfId::Nodes.descriptor().key.encode(key);
        let encoded = encoded.map_err(codec_error)?;
        snapshot.check_readable()?;
        let mut state = self.0.borrow_mut();
        let descending = id < state.last;
        let next = id > state.last;
        state.last = id;
        if state.pause > 0 {
            state.pause -= 1;
        } else if state.iter.is_none() {
            // The same node again neither adds to the run nor ends it.
            state.ascending = match () {
                () if descending => 0,
                () if next => state.ascending + 1,
                () => state.ascending,
            };
            if state.ascending >= OPEN_AFTER {
                state.open(snapshot, encoded.as_bytes());
            }
        } else if descending {
            state.close();
        } else {
            state.approach(encoded.as_bytes());
        }
        if let Some(iter) = state.iter.as_mut() {
            let mut inspect = Some(inspect);
            let done = iter.with_iter(|iter| {
                let at = iter.key()?;
                let found = (at == encoded.as_bytes()).then(|| iter.value()).flatten();
                Some(inspect.take().expect("inspects once")(found))
            });
            if let Some(done) = done {
                if state.seeks >= SEEKS {
                    state.close();
                }
                return done;
            }
            // Past the last record, or an engine error: the point read says which.
            state.close();
            let inspect = inspect.expect("the iterator served nothing");
            return snapshot
                .handle()
                .inspect(CfId::Nodes, encoded.as_bytes(), inspect);
        }
        drop(state);
        snapshot
            .handle()
            .inspect(CfId::Nodes, encoded.as_bytes(), inspect)
    }
}

impl State {
    fn open<R>(&mut self, snapshot: &RocksSnapshot<R>, key: &[u8]) {
        let handle = snapshot.handle();
        let latch = Arc::clone(handle.latch());
        let opened = Scan::new(CfId::Nodes, TraversalBounds::UNBOUNDED, latch)
            .and_then(|mut scan| LeasedIter::open(handle, CfId::Nodes, &mut scan));
        if let Ok(mut iter) = opened {
            iter.with_iter(|iter| iter.seek(key));
            self.iter = Some(iter);
        }
    }

    /// Moves to the first record at or after `key`, which is not before the last one asked for.
    fn approach(&mut self, key: &[u8]) {
        let Some(iter) = self.iter.as_mut() else {
            return;
        };
        let sought = iter.with_iter(|iter| {
            for _ in 0..STEPS {
                if iter.key().is_none_or(|at| at >= key) {
                    return false;
                }
                iter.next();
            }
            let short = iter.key().is_some_and(|at| at < key);
            if short {
                iter.seek(key);
            }
            short
        });
        if sought {
            self.seeks += 1;
        } else {
            self.seeks = 0;
            self.served += 1;
        }
    }
}
