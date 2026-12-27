//! From records in any order to sorted runs.

use std::sync::{Arc, Mutex, PoisonError};

use grax_core::CancellationToken;

use super::disk::{RunBuilder, BLOCK_HEADER, RECORD_HEADER};
use super::{merge, Grant, Run, SortError, SortFolder, Sorted, Threads};

/// Key prefix, offset, key length, payload length.
const ENTRY: usize = 16;
/// Keeps offsets in 32 bits and the time one sort cannot be cancelled to seconds.
const MAX_WRITER_BYTES: usize = 512 << 20;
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
    /// Held as long as a writer or a reader can hold memory, so it is last.
    _grant: Grant,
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
        let arena = plan.writer_bytes - plan.block_limit() - plan.index_bytes();
        Ok(RunWriter {
            arena: vec![0; arena],
            data: 0,
            entries: arena,
            block: Vec::with_capacity(plan.block_limit()),
            runs: Vec::new(),
            shared: Arc::clone(&self.0),
        })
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
        // Gone before the sort can be told that all writers are done.
        self.arena = Vec::new();
        self.block = Vec::new();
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
