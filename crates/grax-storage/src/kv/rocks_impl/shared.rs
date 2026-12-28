//! One iterator that serves an expansion's sources one after another: each source takes it,
//! reads its own range and gives it back. It costs less than an iterator for each.
//!
//! It has no upper bound, so the engine could walk any distance over removed records to find
//! what follows a source's last row. [`SKIPPED`] bounds that: past it the engine gives up, and
//! the source is read on through a bounded iterator of its own. The limit counts the internal
//! entries the engine examines, so removed, overwritten and newer versions, but not the work
//! behind a range deletion or a merge chain; the adjacency families have neither.

use std::any::Any;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::lease::{LeasedIter, RocksSnapshotHandle};
use crate::kv::family::CfId;

/// The engine's skip threshold: a move of the shared iterator that has examined more internal
/// entries than this gives up at the next one it would skip. One that has passed this many can
/// still return the next.
pub(super) const SKIPPED: u64 = 128;
/// Entries stepped over towards a source's first key before seeking to it.
const STEPS: u32 = 4;
/// Sources read without the shared iterator after it gave up, doubled each time it does.
const FIRST_PAUSE: u32 = 64;
const LONGEST_PAUSE: u32 = 4096;

#[derive(Default)]
struct State {
    idle: Option<Shared>,
    sources: u64,
    pause: u32,
    penalty: u32,
}

/// What one expansion keeps between its sources, one for each direction.
#[derive(Clone, Default)]
pub(crate) struct Share(Arc<Mutex<State>>);

impl Share {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the next source is to use the shared iterator: not the first, which may be the
    /// only one, and not while waiting after it gave up.
    pub(super) fn next_source(&self) -> bool {
        let mut state = self.state();
        state.sources += 1;
        if state.pause > 0 {
            state.pause -= 1;
            return false;
        }
        state.sources > 1
    }

    /// Whether a source has been here before, so that the next one may open the iterator.
    pub(crate) fn used(&self) -> bool {
        self.state().sources > 0
    }

    /// The idle iterator, if it reads `family` at `handle`'s snapshot. Any other is dropped.
    pub(super) fn take(&self, family: CfId, handle: &RocksSnapshotHandle) -> Option<Shared> {
        let idle = self.state().idle.take();
        idle.filter(|shared| shared.family == family && shared.iter.reads(handle))
    }

    pub(super) fn give_back(&self, shared: Shared) {
        self.state().idle = Some(shared);
    }

    pub(super) fn gave_up(&self) {
        let mut state = self.state();
        state.penalty = (state.penalty * 2).clamp(FIRST_PAUSE, LONGEST_PAUSE);
        state.pause = state.penalty;
    }
}

/// The iterator and how far it is known to be: no key lies from `floor` up to the one it is on.
pub(super) struct Shared {
    pub(super) iter: LeasedIter,
    family: CfId,
    floor: Vec<u8>,
    /// Holds the snapshot's place among the open ones for as long as `iter` pins it; after
    /// `iter`, so dropped after it.
    _retention: Box<dyn Any + Send>,
}

impl Shared {
    pub(super) fn new(iter: LeasedIter, family: CfId, retention: impl Any + Send) -> Self {
        Self {
            iter,
            family,
            floor: Vec::new(),
            _retention: Box::new(retention),
        }
    }

    /// Moves to the first key at or after `start`. An iterator left invalid by this either has
    /// no key left or has failed, which only its status tells apart.
    pub(super) fn position(&mut self, start: &[u8]) {
        let behind = !self.floor.is_empty() && self.floor.as_slice() <= start;
        self.iter.with_iter(|iter| {
            if behind {
                for _ in 0..STEPS {
                    if iter.key().is_none_or(|at| at >= start) {
                        return;
                    }
                    iter.next();
                }
                if iter.key().is_none_or(|at| at >= start) {
                    return;
                }
            }
            iter.seek(start);
        });
        self.passed(start);
    }

    /// Steps past the key it is on.
    pub(super) fn step(&mut self) {
        self.iter.with_iter(|iter| iter.next());
    }

    fn passed(&mut self, floor: &[u8]) {
        self.floor.clear();
        self.floor.extend_from_slice(floor);
    }

    /// The row at `key` is read: once stepped past, nothing lies from just after it.
    pub(super) fn read(&mut self, key: &[u8]) {
        self.passed(key);
        self.floor.push(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How many sources go without the shared iterator from here.
    fn alone(share: &Share) -> u32 {
        (0..).take_while(|_| !share.next_source()).count() as u32
    }

    #[test]
    fn after_giving_up_the_wait_doubles_up_to_a_bound() {
        let share = Share::default();
        assert_eq!(alone(&share), 1);
        let mut waits = Vec::new();
        for _ in 0..9 {
            share.gave_up();
            waits.push(alone(&share));
        }
        assert_eq!(waits, [64, 128, 256, 512, 1024, 2048, 4096, 4096, 4096]);
    }
}
