//! From records in any order to sorted runs.

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, PoisonError};

use grax_core::CancellationToken;

use super::disk::{RunBuilder, BLOCK_HEADER, RECORD_HEADER};
use super::{merge, Grant, Run, SortError, SortFolder, Sorted, Threads};

/// Key prefix, offset, key length, payload length. The prefix is compared first; keys that
/// share their first eight bytes are compared in the arena, which makes sorting them several
/// times as dear.
const ENTRY: usize = 16;
/// Keeps offsets in 32 bits and the time one sort cannot be cancelled to seconds.
const MAX_WRITER_BYTES: usize = 512 << 20;
/// The block size to plan with: larger ones gain little and cost memory.
pub const BLOCK_BYTES: usize = 128 << 10;
/// The most runs one merge reads.
const MAX_FAN_IN: usize = 512;
/// Keeps the runs, and so what is held for each outside the budget, few.
const MIN_WRITER_BYTES: usize = if cfg!(test) { 1 } else { 1 << 20 };

/// What a sort will hold, decided before it starts.
#[derive(Debug, Clone, Copy)]
pub struct SortPlan {
    /// Begins the names of the run files: ASCII letters, digits, `-` and `_`.
    pub name: &'static str,
    pub writers: usize,
    /// All the memory of one writer.
    pub writer_bytes: usize,
    /// The longest key and payload together, below 64 KiB.
    pub max_record: usize,
    /// How much of a run is written and read at once.
    pub block_bytes: usize,
}

impl SortPlan {
    /// What [`Sorter::new`] takes of the budget.
    pub fn bytes(&self) -> usize {
        self.writers.saturating_mul(self.writer_bytes)
    }

    pub(super) fn block_limit(&self) -> usize {
        self.block_bytes
            .max(BLOCK_HEADER + RECORD_HEADER + self.max_record)
    }

    /// The part of a writer's memory that says where in its runs a key is.
    pub(super) fn index_bytes(&self) -> usize {
        self.writer_bytes / 16
    }

    /// How many runs one merge in the memory of a writer reads, beside the block it writes.
    pub(super) fn fan_in(&self) -> usize {
        let blocks = (self.writer_bytes - self.index_bytes()) / self.block_limit();
        blocks.saturating_sub(1).min(MAX_FAN_IN)
    }

    /// The part of a writer's memory that its records and their entries fill: a run of them.
    fn arena_bytes(&self) -> usize {
        self.writer_bytes - self.block_limit() - self.index_bytes()
    }

    /// The records of `length` bytes of key and payload that one run holds.
    fn run_records(&self, length: usize) -> u64 {
        (self.arena_bytes() / (length + ENTRY)).max(1) as u64
    }

    /// Whether `records` of `length` bytes of key and payload, spread over the writers, make
    /// more runs than one merge reads, so that the sort is written again when it is finished.
    pub fn merges(&self, records: u64, length: usize) -> bool {
        let per_run = self.run_records(length);
        let writers = self.writers.max(1) as u64;
        // The most runs any spread gives: each writer ends on one it has only begun.
        let writers = writers.min(records);
        let runs = writers.saturating_add((records - writers) / per_run);
        runs > self.fan_in() as u64
    }

    fn check(&self) -> Result<(), SortError> {
        if self.writers == 0 || self.max_record > usize::from(u16::MAX) {
            return Err(SortError::Plan(
                "a sort needs a writer and records below 64 KiB",
            ));
        }
        let plain = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
        if self.name.is_empty() || !self.name.bytes().all(plain) {
            return Err(SortError::Plan("the name of a sort is not a plain word"));
        }
        if !(MIN_WRITER_BYTES..=MAX_WRITER_BYTES).contains(&self.writer_bytes) {
            return Err(SortError::Plan("a writer holds from 1 MiB to 512 MiB"));
        }
        if self.writers.checked_mul(self.writer_bytes).is_none() {
            return Err(SortError::Plan("more memory than can be addressed"));
        }
        if self.block_bytes > self.writer_bytes {
            return Err(SortError::Plan(
                "a block is at most as large as the memory of a writer",
            ));
        }
        // A merge needs two runs read and one written.
        if self.fan_in() < 2 {
            let least = (3 * self.block_limit() * 16).div_ceil(15);
            return Err(SortError::Budget {
                needed: least.saturating_mul(self.writers),
                available: self.bytes(),
            });
        }
        Ok(())
    }
}

pub(super) struct Shared {
    pub(super) folder: Arc<SortFolder>,
    pub(super) plan: SortPlan,
    pub(super) cancel: CancellationToken,
    done: Mutex<Done>,
    /// The buffers of finished writers, which the merges use in turn: memory that is freed
    /// and asked for again may be taken twice from the system.
    arenas: Pool,
    blocks: Pool,
    /// Held as long as a writer or a reader can hold memory, so it is last.
    _grant: Grant,
}

type Pool = Mutex<Vec<Vec<u8>>>;

/// A buffer of a pool, back in it when dropped. There are never more of a kind in use than
/// writers, so no more than those are made.
pub(super) struct Buffer<'a> {
    bytes: Vec<u8>,
    pool: &'a Pool,
}

/// A buffer of the pool, or a new one; [`give`] puts it back.
fn take(pool: &Pool, bytes: usize) -> Vec<u8> {
    let spare = pool.lock().unwrap_or_else(PoisonError::into_inner).pop();
    spare.unwrap_or_else(|| vec![0; bytes])
}

fn give(pool: &Pool, bytes: Vec<u8>) {
    pool.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(bytes);
}

impl Deref for Buffer<'_> {
    type Target = Vec<u8>;

    fn deref(&self) -> &Vec<u8> {
        &self.bytes
    }
}

impl DerefMut for Buffer<'_> {
    fn deref_mut(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }
}

impl Drop for Buffer<'_> {
    fn drop(&mut self) {
        give(self.pool, std::mem::take(&mut self.bytes));
    }
}

impl Shared {
    /// Room for a block of each run a merge reads.
    pub(super) fn arena(&self) -> Buffer<'_> {
        Buffer {
            bytes: take(&self.arenas, self.plan.arena_bytes()),
            pool: &self.arenas,
        }
    }

    /// Room for the block a writer or a merge writes.
    pub(super) fn block(&self) -> Buffer<'_> {
        Buffer {
            bytes: take(&self.blocks, self.plan.block_limit()),
            pool: &self.blocks,
        }
    }

    #[cfg(test)]
    pub(super) fn spare_arenas(&self) -> Vec<usize> {
        let arenas = self.arenas.lock().unwrap_or_else(PoisonError::into_inner);
        let mut places: Vec<_> = arenas.iter().map(|arena| arena.as_ptr() as usize).collect();
        places.sort_unstable();
        places
    }
}

#[derive(Default)]
struct Done {
    started: usize,
    finished: usize,
    runs: Vec<Run>,
}

/// One sort: its writers give runs.
pub struct Sorter(Arc<Shared>);

impl Sorter {
    /// `grant` holds at least [`SortPlan::bytes`]; no memory is asked for later.
    pub fn new(
        folder: &Arc<SortFolder>,
        plan: SortPlan,
        mut grant: Grant,
        cancel: CancellationToken,
    ) -> Result<Self, SortError> {
        plan.check()?;
        let available = grant.bytes();
        let Some(grant) = grant.split(plan.bytes()) else {
            return Err(SortError::Budget {
                needed: plan.bytes(),
                available,
            });
        };
        Ok(Self(Arc::new(Shared {
            folder: Arc::clone(folder),
            plan,
            cancel,
            done: Mutex::default(),
            arenas: Pool::default(),
            blocks: Pool::default(),
            _grant: grant,
        })))
    }

    /// The memory of one thread; at most [`SortPlan::writers`] are given.
    pub fn writer(&self) -> Result<RunWriter, SortError> {
        let plan = self.0.plan;
        let mut done = self.0.done.lock().unwrap_or_else(PoisonError::into_inner);
        if done.started == plan.writers {
            return Err(SortError::Plan("more writers than planned"));
        }
        done.started += 1;
        // Kept by the writer, and given back to the pools when it finishes.
        let arena = take(&self.0.arenas, self.0.plan.arena_bytes());
        let block = take(&self.0.blocks, plan.block_limit());
        Ok(RunWriter {
            data: 0,
            entries: arena.len(),
            arena,
            block,
            runs: Vec::new(),
            shared: Arc::clone(&self.0),
        })
    }

    /// The sort's name, if its runs so far are more than one merge reads, so that finishing
    /// it writes them again first.
    pub fn needs_pass(&self) -> Option<&'static str> {
        let done = self.0.done.lock().unwrap_or_else(PoisonError::into_inner);
        (done.runs.len() > self.0.plan.fan_in()).then_some(self.0.plan.name)
    }

    /// [`Sorter::finish_on`] the calling thread alone.
    pub fn finish(self) -> Result<Sorted, SortError> {
        self.finish_on(&|_, _| {})
    }

    /// Merges the runs of all writers until one merge can read them. Refused if a writer was
    /// dropped, since its records would be lost.
    pub fn finish_on(self, threads: &Threads<'_>) -> Result<Sorted, SortError> {
        if self.0.cancel.is_cancelled() {
            return Err(SortError::Cancelled);
        }
        let mut done = self.0.done.lock().unwrap_or_else(PoisonError::into_inner);
        if done.finished != done.started {
            return Err(SortError::Unfinished);
        }
        let runs = std::mem::take(&mut done.runs);
        drop(done);
        let runs = merge::reduce(&self.0, runs, threads)?;
        if self.0.cancel.is_cancelled() {
            return Err(SortError::Cancelled);
        }
        Ok(Sorted::new(runs, self.0))
    }
}

/// Records from the front of the arena, their index entries from the back.
pub struct RunWriter {
    arena: Vec<u8>,
    data: usize,
    entries: usize,
    block: Vec<u8>,
    runs: Vec<Run>,
    /// Holds the grant: last, so that the memory above is freed before it is given back.
    shared: Arc<Shared>,
}

impl RunWriter {
    pub fn push(&mut self, key: &[u8], payload: &[u8]) -> Result<(), SortError> {
        self.check_cancel()?;
        let length = key.len() + payload.len();
        let max = self.shared.plan.max_record;
        if length > max {
            return Err(SortError::TooLong { length, max });
        }
        if self.data + length + ENTRY > self.entries {
            self.write_run()?;
        }
        let mut entry = [0; ENTRY];
        let prefix = key.len().min(8);
        entry[..prefix].copy_from_slice(&key[..prefix]);
        entry[8..12].copy_from_slice(&(self.data as u32).to_le_bytes());
        entry[12..14].copy_from_slice(&(key.len() as u16).to_le_bytes());
        entry[14..].copy_from_slice(&(payload.len() as u16).to_le_bytes());
        self.entries -= ENTRY;
        self.arena[self.entries..self.entries + ENTRY].copy_from_slice(&entry);
        for part in [key, payload] {
            self.arena[self.data..self.data + part.len()].copy_from_slice(part);
            self.data += part.len();
        }
        Ok(())
    }

    fn check_cancel(&self) -> Result<(), SortError> {
        if self.shared.cancel.is_cancelled() {
            return Err(SortError::Cancelled);
        }
        Ok(())
    }

    fn write_run(&mut self) -> Result<(), SortError> {
        if self.entries == self.arena.len() {
            return Ok(());
        }
        let (data, index) = self.arena.split_at_mut(self.entries);
        let (index, _) = index.as_chunks_mut::<ENTRY>();
        index.sort_unstable_by(|a, b| {
            let prefix = |e: &[u8; ENTRY]| e.first_chunk().map(|p| u64::from_be_bytes(*p));
            prefix(a)
                .cmp(&prefix(b))
                .then_with(|| record(data, a).cmp(&record(data, b)))
        });
        let plan = self.shared.plan;
        let index_bytes = make_room(&mut self.runs, plan.index_bytes());
        let mut run = RunBuilder::new(
            &self.shared.folder,
            plan.name,
            &mut self.block,
            plan.block_limit(),
            index_bytes,
        )?;
        for entry in index.iter() {
            let (key, payload) = record(data, entry);
            if run.push(key, payload)? && self.shared.cancel.is_cancelled() {
                return Err(SortError::Cancelled);
            }
        }
        self.runs.push(run.finish()?);
        self.data = 0;
        self.entries = self.arena.len();
        Ok(())
    }

    /// Writes what is left and hands the runs to the sort. A writer that fails or is dropped
    /// takes its runs with it.
    pub fn finish(mut self) -> Result<(), SortError> {
        self.check_cancel()?;
        self.write_run()?;
        // Cancelled during the last flush still means cancelled.
        self.check_cancel()?;
        // In the pools before the sort can be told that all writers are done.
        give(&self.shared.arenas, std::mem::take(&mut self.arena));
        give(&self.shared.blocks, std::mem::take(&mut self.block));
        let mut done = self
            .shared
            .done
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        done.runs.append(&mut self.runs);
        done.finished += 1;
        Ok(())
    }
}

/// Thins the indexes of `runs`, the largest first, until one more has its part of `share`, and
/// says how large that part is.
fn make_room(runs: &mut [Run], share: usize) -> usize {
    let room = share / (runs.len() + 1);
    let mut held: usize = runs.iter().map(|run| run.index.bytes()).sum();
    while held > share - room {
        let Some(run) = runs.iter_mut().max_by_key(|run| run.index.bytes()) else {
            break;
        };
        let before = run.index.bytes();
        if !run.index.thin() {
            break;
        }
        held = held - before + run.index.bytes();
    }
    share.saturating_sub(held)
}

/// The key and payload an entry points at.
fn record<'a>(data: &'a [u8], entry: &[u8; ENTRY]) -> (&'a [u8], &'a [u8]) {
    let [.., a, b, c, d, e, f, g, h] = *entry;
    let start = u32::from_le_bytes([a, b, c, d]) as usize;
    let key = usize::from(u16::from_le_bytes([e, f]));
    let payload = usize::from(u16::from_le_bytes([g, h]));
    data[start..start + key + payload].split_at(key)
}
