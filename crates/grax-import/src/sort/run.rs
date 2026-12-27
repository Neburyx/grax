//! From records in any order to sorted runs.

use std::sync::{Arc, Mutex, PoisonError};

use grax_core::CancellationToken;

use super::disk::{RunBuilder, BLOCK_HEADER, RECORD_HEADER};
use super::{Grant, Run, SortError, SortFolder};

/// Key prefix, offset, key length, payload length.
const ENTRY: usize = 16;
/// Keeps offsets in 32 bits and the time one sort cannot be cancelled to seconds.
const MAX_WRITER_BYTES: usize = 512 << 20;

/// What a sort will hold, decided before it starts.
#[derive(Debug, Clone, Copy)]
pub struct SortPlan {
    /// Begins the names of the run files.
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

    fn block_limit(&self) -> usize {
        self.block_bytes
            .max(BLOCK_HEADER + RECORD_HEADER + self.max_record)
    }

    fn check(&self) -> Result<(), SortError> {
        if self.writers == 0 || self.max_record > usize::from(u16::MAX) {
            return Err(SortError::Plan(
                "a sort needs a writer and records below 64 KiB",
            ));
        }
        let least = self.block_limit() + 2 * (self.max_record + ENTRY);
        if self.writer_bytes < least {
            return Err(SortError::Budget {
                needed: least.saturating_mul(self.writers),
                available: self.bytes(),
            });
        }
        if self.writer_bytes > MAX_WRITER_BYTES {
            return Err(SortError::Plan("a writer may hold at most 512 MiB"));
        }
        Ok(())
    }
}

struct Shared {
    folder: Arc<SortFolder>,
    plan: SortPlan,
    cancel: CancellationToken,
    done: Mutex<Done>,
    /// Held as long as any writer can hold memory.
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
        let arena = plan.writer_bytes - plan.block_limit();
        Ok(RunWriter {
            shared: Arc::clone(&self.0),
            arena: vec![0; arena],
            data: 0,
            entries: arena,
            block: Vec::with_capacity(plan.block_limit()),
            runs: Vec::new(),
        })
    }

    /// The runs of all writers. Refused if one was dropped, since its records would be lost.
    pub fn finish(self) -> Result<Vec<Run>, SortError> {
        let mut done = self.0.done.lock().unwrap_or_else(PoisonError::into_inner);
        if done.finished != done.started {
            return Err(SortError::Unfinished);
        }
        Ok(std::mem::take(&mut done.runs))
    }
}

/// Records from the front of the arena, their index entries from the back.
pub struct RunWriter {
    shared: Arc<Shared>,
    arena: Vec<u8>,
    data: usize,
    entries: usize,
    block: Vec<u8>,
    runs: Vec<Run>,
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
        let mut run = RunBuilder::new(
            &self.shared.folder,
            plan.name,
            &mut self.block,
            plan.block_limit(),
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

/// The key and payload an entry points at.
fn record<'a>(data: &'a [u8], entry: &[u8; ENTRY]) -> (&'a [u8], &'a [u8]) {
    let [.., a, b, c, d, e, f, g, h] = *entry;
    let start = u32::from_le_bytes([a, b, c, d]) as usize;
    let key = usize::from(u16::from_le_bytes([e, f]));
    let payload = usize::from(u16::from_le_bytes([g, h]));
    data[start..start + key + payload].split_at(key)
}
