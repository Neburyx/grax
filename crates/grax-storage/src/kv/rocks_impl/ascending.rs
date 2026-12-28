//! Node records for a statement that asks for them in ascending id order, as a scan does: one
//! iterator stepping forward costs less than a point read for each. An engine error it meets is
//! the read's result; a record past its last is left to the point read.

use std::{cell::RefCell, sync::Arc};

use crate::{
    kv::{codec::LogicalValue, family::CfId, point::PointRead, traversal::TraversalBounds},
    StorageError,
};

use super::{codec_error, lease::LeasedIter, status::Site, traversal::Scan, RocksSnapshot};

/// Ascending reads in a row before an iterator is worth opening.
const OPEN_AFTER: u32 = 3;
/// Entries stepped over towards a key before seeking to it.
const STEPS: u32 = 4;
/// Ids further apart than this are sought at once: a step also passes over every removed record
/// on its way, so the distance bounds what stepping can cost. An id that is itself removed can
/// still lead over a long removed range: a scan asks only for ids its snapshot holds, a list of
/// ids crosses such a range once for each iterator, and the scan's own cursor crosses it too.
const NEAR: u64 = 64;
/// Seeks, less the cheap moves between them, after which point reads are the cheaper way.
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
        let distance = id.saturating_sub(state.last);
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
                state.open(snapshot, encoded.as_bytes())?;
            }
        } else if descending {
            state.close();
        } else {
            state.approach(encoded.as_bytes(), distance);
        }
        if let Some(iter) = state.iter.as_mut() {
            let mut inspect = Some(inspect);
            let done = iter.with_iter(|iter| match iter.key() {
                Some(at) => {
                    let found = (at == encoded.as_bytes()).then(|| iter.value()).flatten();
                    Ok(Some(inspect.take().expect("inspects once")(found)))
                }
                // No record left, or a failed move, which only the status tells apart.
                None => iter.status().map(|()| None),
            });
            match done {
                Ok(Some(done)) => {
                    if state.seeks >= SEEKS {
                        state.close();
                    }
                    return done;
                }
                Ok(None) => state.close(),
                Err(error) => {
                    state.close();
                    let latch = snapshot.handle().latch();
                    return Err(latch.engine_status(&error, Site::Read));
                }
            }
            drop(state);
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
    fn open<R>(&mut self, snapshot: &RocksSnapshot<R>, key: &[u8]) -> Result<(), StorageError> {
        let handle = snapshot.handle();
        let latch = Arc::clone(handle.latch());
        let mut scan = Scan::new(CfId::Nodes, TraversalBounds::UNBOUNDED, latch)?;
        let mut iter = LeasedIter::open(handle, CfId::Nodes, &mut scan)?;
        iter.with_iter(|iter| iter.seek(key));
        self.iter = Some(iter);
        Ok(())
    }

    /// Moves to the first record at or after `key`, which is `distance` ids past the last one
    /// asked for.
    fn approach(&mut self, key: &[u8], distance: u64) {
        let Some(iter) = self.iter.as_mut() else {
            return;
        };
        let sought = iter.with_iter(|iter| {
            let steps = if distance > NEAR { 0 } else { STEPS };
            for _ in 0..steps {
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
            self.seeks = self.seeks.saturating_sub(1);
            self.served += 1;
        }
    }
}
