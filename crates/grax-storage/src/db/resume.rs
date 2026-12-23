//! Where each index cleanup resumes.

use std::{collections::VecDeque, sync::Mutex};

use crate::{order_key::MAX_INDEX_KEY_BYTES, CommitOutcome};

/// `(index id, generation)`.
type GenerationId = (u32, u32);

/// The most generations a position is held for; the least recently advanced goes first.
const CAPACITY: usize = 64;

/// The longest `prop_index` key an encoded value gives: the generation prefix, the order key and
/// the node.
const MAX_KEY_BYTES: usize = 8 + MAX_INDEX_KEY_BYTES + 8;

/// For each partly cleaned generation, the last `prop_index` key a committed cleanup segment
/// removed, so that the next segment's scan starts after it instead of stepping over what is
/// already deleted.
///
/// Held in memory only and not charged to the memory governor: at most 64 generations of one key
/// each, none longer than an encoded value can give. A longer key, which only the raw setters can
/// store, is not kept and any older position stays, so over a run of such keys a cleanup steps
/// again over what it removed.
///
/// No live entry may sort at or below a position. Every writer that can add one clears the
/// position before it writes, and it stays cleared if that transaction rolls back. A reopen or an
/// eviction costs one rescan from the generation's prefix. So does a clear, unless the raw write
/// behind it put live entries back before a stretch already removed: every segment whose walk
/// crosses that stretch then steps over it again, until the position is past it. The segment after
/// the one that removes the last of those entries can still cross it. Nothing is lost or
/// miscounted.
#[derive(Default)]
pub(super) struct ResumePositions(Mutex<VecDeque<(GenerationId, Vec<u8>)>>);

impl ResumePositions {
    pub(super) fn get(&self, id: GenerationId) -> Option<Vec<u8>> {
        let held = self.0.lock().unwrap();
        held.iter()
            .find(|(of, _)| *of == id)
            .map(|(_, key)| key.clone())
    }

    pub(super) fn clear(&self, id: GenerationId) {
        self.0.lock().unwrap().retain(|(of, _)| *of != id);
    }

    pub(super) fn advance(&self, id: GenerationId, key: Vec<u8>) {
        if key.len() > MAX_KEY_BYTES {
            return;
        }
        let mut held = self.0.lock().unwrap();
        held.retain(|(of, _)| *of != id);
        if held.len() == CAPACITY {
            held.pop_front();
        }
        held.push_back((id, key));
    }
}

/// What one segment wants done with its generation's position when its commit is over.
pub(super) struct Resume<'a> {
    positions: &'a ResumePositions,
    /// The generation, with the last key removed, or `None` if the segment finishes it.
    end: Option<(GenerationId, Option<Vec<u8>>)>,
}

impl<'a> Resume<'a> {
    pub(super) fn new(positions: &'a ResumePositions) -> Self {
        Self {
            positions,
            end: None,
        }
    }

    pub(super) fn position(&self, id: GenerationId) -> Option<Vec<u8>> {
        self.positions.get(id)
    }

    /// Drops a position found to have a live entry behind it, at once.
    pub(super) fn discard(&self, id: GenerationId) {
        self.positions.clear(id);
    }

    pub(super) fn removed_through(&mut self, id: GenerationId, last: Vec<u8>) {
        self.end = Some((id, Some(last)));
    }

    pub(super) fn finishes(&mut self, id: GenerationId) {
        self.end = Some((id, None));
    }

    /// Applies the segment's commit result, and drops the key it was holding either way. To be
    /// called while the segment's write permit is held, so that no later segment has run.
    ///
    /// A confirmed commit advances the position or drops a finished generation's. A commit that
    /// changed nothing, or whose outcome is unknown, leaves the position as it was, which is at or
    /// below the truth. The exception is a finishing segment of unknown outcome: it may have removed
    /// the generation, and no later segment would then visit it to drop the position.
    pub(super) fn settle(self, committed: Result<(), CommitOutcome>) {
        match (self.end, committed) {
            (Some((id, Some(last))), Ok(())) => self.positions.advance(id, last),
            (Some((id, None)), Ok(()) | Err(CommitOutcome::Unknown)) => self.positions.clear(id),
            _ => {}
        }
    }
}
