//! Reading several runs as one, in order.

use std::cmp::Reverse;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};

use grax_core::CancellationToken;

use super::disk::{RunBuilder, RunReader};
use super::index::Index;
use super::run::{Buffer, Shared};
use super::{Lent, Run, SortError, Threads};

/// Records between two looks at the cancellation.
const CANCEL_EVERY: u32 = 4096;

/// One of the merges a sort has memory for, free again when dropped.
pub(super) struct Slot<'a>(pub(super) &'a AtomicUsize);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// The records of some runs whose keys are in a range, in order.
pub struct Merge<'a> {
    readers: Vec<RunReader<'a>>,
    /// A block for each reader, in their order.
    arena: Buffer<'a>,
    block_bytes: usize,
    /// The readers that have a record, as a binary heap with the smallest first.
    heap: Vec<usize>,
    to: Option<Vec<u8>>,
    /// The first record was lent, and its reader has to move on.
    lent: bool,
    count: u32,
    cancel: &'a CancellationToken,
    /// After the arena, so that it is back before another merge may open.
    _slot: Option<Slot<'a>>,
}

impl<'a> Merge<'a> {
    /// The keys from `from` up to and without `to`; `None` leaves that end open.
    pub(super) fn new(
        shared: &'a Shared,
        runs: &'a [Run],
        from: Option<&[u8]>,
        to: Option<&[u8]>,
        slot: Option<Slot<'a>>,
    ) -> Result<Self, SortError> {
        let mut merge = Self {
            readers: Vec::with_capacity(runs.len()),
            arena: shared.arena(),
            block_bytes: shared.plan.block_limit(),
            heap: Vec::with_capacity(runs.len()),
            to: to.map(<[u8]>::to_vec),
            lent: false,
            count: 0,
            cancel: &shared.cancel,
            _slot: slot,
        };
        for run in runs {
            let mut reader = run.reader_from(from);
            let found = loop {
                merge.tick()?;
                let block = merge.block(merge.readers.len());
                if !reader.advance(block)? {
                    break false;
                }
                if from.is_none_or(|from| reader.current(block).0 >= from) {
                    break true;
                }
            };
            if found {
                merge.heap.push(merge.readers.len());
                merge.readers.push(reader);
            }
        }
        for i in (0..merge.heap.len() / 2).rev() {
            merge.sift_down(i);
        }
        Ok(merge)
    }

    /// The next key and payload.
    #[allow(clippy::should_implement_trait)] // A record borrows a reader's block.
    pub fn next(&mut self) -> Result<Option<Lent<'_>>, SortError> {
        self.tick()?;
        if self.lent {
            let first = self.heap[0];
            let start = first * self.block_bytes;
            let block = &mut self.arena[start..start + self.block_bytes];
            if !self.readers[first].advance(block)? {
                self.heap.swap_remove(0);
            }
            self.sift_down(0);
            self.lent = false;
        }
        let Some(&first) = self.heap.first() else {
            return Ok(None);
        };
        let record = self.record(first);
        if self.to.as_deref().is_some_and(|to| record.0 >= to) {
            self.heap.clear();
            return Ok(None);
        }
        self.lent = true;
        Ok(Some(self.record(first)))
    }

    fn block(&mut self, reader: usize) -> &mut [u8] {
        let start = reader * self.block_bytes;
        &mut self.arena[start..start + self.block_bytes]
    }

    fn record(&self, reader: usize) -> Lent<'_> {
        let block = &self.arena[reader * self.block_bytes..];
        self.readers[reader].current(block)
    }

    fn tick(&mut self) -> Result<(), SortError> {
        if self.count.is_multiple_of(CANCEL_EVERY) && self.cancel.is_cancelled() {
            return Err(SortError::Cancelled);
        }
        self.count = self.count.wrapping_add(1);
        Ok(())
    }

    fn sift_down(&mut self, mut at: usize) {
        loop {
            let mut least = at;
            for child in [2 * at + 1, 2 * at + 2] {
                let record = |i: usize| self.record(self.heap[i]);
                if child < self.heap.len() && record(child) < record(least) {
                    least = child;
                }
            }
            if least == at {
                return;
            }
            self.heap.swap(at, least);
            at = least;
        }
    }
}

/// Merges runs into larger ones until a single merge can read all. The writers are gone, so
/// each of as many threads has the memory one of them had.
pub(super) fn reduce(
    shared: &Shared,
    mut runs: Vec<Run>,
    threads: &Threads<'_>,
) -> Result<Vec<Run>, SortError> {
    let fan_in = shared.plan.fan_in();
    let records = |runs: &[Run]| runs.iter().map(Run::records).sum::<u64>();
    let before = records(&runs);
    while runs.len() > fan_in {
        // The smallest first, and no more of them than it takes.
        runs.sort_by_key(|run| Reverse(run.records()));
        let mut excess = runs.len() - fan_in;
        let mut groups = Vec::new();
        while excess > 0 && runs.len() > 1 {
            let size = fan_in.min(excess + 1).min(runs.len());
            groups.push(runs.split_off(runs.len() - size));
            excess -= size - 1;
        }
        let count = groups.len();
        let workers = shared.plan.writers.min(count);
        let pass = Mutex::new(Pass {
            groups,
            merged: Vec::new(),
            error: None,
        });
        let lock = || pass.lock().unwrap_or_else(PoisonError::into_inner);
        let next = || {
            let mut pass = lock();
            match pass.error {
                None => pass.groups.pop(),
                Some(_) => None,
            }
        };
        let work = || {
            while let Some(group) = next() {
                match merge_runs(shared, group) {
                    Ok(run) => lock().merged.push(run),
                    Err(error) => {
                        lock().error.get_or_insert(error);
                    }
                }
            }
        };
        threads(workers, &work);
        // Whatever the threads left.
        work();
        let pass = pass.into_inner().unwrap_or_else(PoisonError::into_inner);
        if let Some(error) = pass.error {
            return Err(error);
        }
        // A thread that panicked, and whose panic was swallowed, took its group along.
        if pass.merged.len() != count {
            return Err(SortError::Unfinished);
        }
        runs.extend(pass.merged);
    }
    if records(&runs) != before {
        return Err(SortError::Unfinished);
    }
    Ok(runs)
}

struct Pass {
    groups: Vec<Vec<Run>>,
    merged: Vec<Run>,
    error: Option<SortError>,
}

/// One run of several, which are removed once it is whole.
fn merge_runs(shared: &Shared, mut runs: Vec<Run>) -> Result<Run, SortError> {
    let plan = shared.plan;
    // The merge reads its inputs from the start, so their indexes make room for the output's.
    let index_bytes = runs
        .iter_mut()
        .map(|run| std::mem::replace(&mut run.index, Index::new()).bytes())
        .sum();
    let mut block = shared.block();
    let mut output = RunBuilder::new(
        &shared.folder,
        plan.name,
        &mut block,
        plan.block_limit(),
        index_bytes,
    )?;
    let mut merge = Merge::new(shared, &runs, None, None, None)?;
    while let Some((key, payload)) = merge.next()? {
        output.push(key, payload)?;
    }
    output.finish()
}
