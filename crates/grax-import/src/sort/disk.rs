//! The run files: blocks of whole records, each with its length and checksum. Nothing is
//! synced, since a run does not outlive its load. Only files made here are removed.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use super::SortError;

/// Length of the records, their number, their checksum.
pub(crate) const BLOCK_HEADER: usize = 16;
/// Length of the key and of the payload.
pub(crate) const RECORD_HEADER: usize = 4;

type Output = Box<dyn Write + Send>;
type NewOutput = Box<dyn Fn(&Path) -> io::Result<Output> + Send + Sync>;

/// A folder of one load's run files, removed when the last of them is gone.
pub struct SortFolder {
    path: PathBuf,
    next: AtomicU64,
    new_output: NewOutput,
}

impl SortFolder {
    /// `path` must not exist: what is there belongs to someone else.
    pub fn create(path: &Path) -> Result<Arc<Self>, SortError> {
        Self::with_output(
            path,
            Box::new(|path| {
                let file = OpenOptions::new().write(true).create_new(true).open(path)?;
                Ok(Box::new(file) as Output)
            }),
        )
    }

    pub(crate) fn with_output(path: &Path, new_output: NewOutput) -> Result<Arc<Self>, SortError> {
        fs::create_dir(path).map_err(|source| io_error(path, source))?;
        Ok(Arc::new(Self {
            path: path.to_owned(),
            next: AtomicU64::new(0),
            new_output,
        }))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for SortFolder {
    fn drop(&mut self) {
        // Fails, rightly, if something not ours is in it.
        let _ = fs::remove_dir(&self.path);
    }
}

fn io_error(path: &Path, source: io::Error) -> SortError {
    SortError::Io {
        path: path.to_owned(),
        source,
    }
}

/// One sorted file, removed when dropped.
pub struct Run {
    path: PathBuf,
    records: u64,
    largest_block: usize,
    _folder: Arc<SortFolder>,
}

impl Drop for Run {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

impl Run {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn records(&self) -> u64 {
        self.records
    }

    /// The bytes a reader of this run holds.
    pub fn read_bytes(&self) -> usize {
        self.largest_block
    }

    pub fn reader(&self) -> RunReader<'_> {
        RunReader {
            run: self,
            offset: 0,
            left: self.records,
            block: Vec::with_capacity(self.largest_block),
            at: 0,
        }
    }
}

/// Makes a run from records given in order. `block` is its only memory.
pub(crate) struct RunBuilder<'a> {
    run: Run,
    output: Output,
    block: &'a mut Vec<u8>,
    in_block: u32,
    limit: usize,
}

impl<'a> RunBuilder<'a> {
    pub(crate) fn new(
        folder: &Arc<SortFolder>,
        name: &str,
        block: &'a mut Vec<u8>,
        limit: usize,
    ) -> Result<Self, SortError> {
        let number = folder.next.fetch_add(1, Ordering::Relaxed);
        let path = folder.path.join(format!("{name}-{number}.run"));
        let output = (folder.new_output)(&path).map_err(|source| io_error(&path, source))?;
        // From here on the file is removed if anything fails.
        let run = Run {
            path,
            records: 0,
            largest_block: 0,
            _folder: Arc::clone(folder),
        };
        block.clear();
        block.resize(BLOCK_HEADER, 0);
        Ok(Self {
            run,
            output,
            block,
            in_block: 0,
            limit,
        })
    }

    /// True when a block was written first.
    pub(crate) fn push(&mut self, key: &[u8], payload: &[u8]) -> Result<bool, SortError> {
        let length = RECORD_HEADER + key.len() + payload.len();
        let full = self.in_block > 0 && self.block.len() + length > self.limit;
        if full {
            self.write_block()?;
        }
        self.block
            .extend_from_slice(&(key.len() as u16).to_le_bytes());
        self.block
            .extend_from_slice(&(payload.len() as u16).to_le_bytes());
        self.block.extend_from_slice(key);
        self.block.extend_from_slice(payload);
        self.in_block += 1;
        self.run.records += 1;
        Ok(full)
    }

    fn write_block(&mut self) -> Result<(), SortError> {
        let length = self.block.len() - BLOCK_HEADER;
        let checksum = checksum(self.in_block, &self.block[BLOCK_HEADER..]);
        self.block[..4].copy_from_slice(&(length as u32).to_le_bytes());
        self.block[4..8].copy_from_slice(&self.in_block.to_le_bytes());
        self.block[8..BLOCK_HEADER].copy_from_slice(&checksum.to_le_bytes());
        self.output
            .write_all(self.block)
            .map_err(|source| io_error(&self.run.path, source))?;
        self.run.largest_block = self.run.largest_block.max(self.block.len());
        self.block.truncate(BLOCK_HEADER);
        self.in_block = 0;
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Run, SortError> {
        if self.in_block > 0 {
            self.write_block()?;
        }
        self.output
            .flush()
            .map_err(|source| io_error(&self.run.path, source))?;
        Ok(self.run)
    }
}

/// A key and its payload, lent by a reader.
pub type Lent<'a> = (&'a [u8], &'a [u8]);

/// The records of a run in order. The file is open only while a block is read.
pub struct RunReader<'a> {
    run: &'a Run,
    offset: u64,
    left: u64,
    block: Vec<u8>,
    at: usize,
}

impl RunReader<'_> {
    #[allow(clippy::should_implement_trait)] // A record borrows the reader's block.
    pub fn next(&mut self) -> Result<Option<Lent<'_>>, SortError> {
        if self.left == 0 {
            return Ok(None);
        }
        if self.at == self.block.len() {
            self.read_block()?;
        }
        let record = &self.block[self.at..];
        let lengths = record.first_chunk::<RECORD_HEADER>();
        let split = lengths.and_then(|&[a, b, c, d]| {
            let key = usize::from(u16::from_le_bytes([a, b]));
            let payload = usize::from(u16::from_le_bytes([c, d]));
            let body = record.get(RECORD_HEADER..RECORD_HEADER + key + payload)?;
            Some(body.split_at(key))
        });
        let Some((key, payload)) = split else {
            return Err(damaged(&self.run.path, "holds a broken record"));
        };
        self.at += RECORD_HEADER + key.len() + payload.len();
        self.left -= 1;
        Ok(Some((key, payload)))
    }

    fn read_block(&mut self) -> Result<(), SortError> {
        let path = &self.run.path;
        let short = |source: io::Error| match source.kind() {
            io::ErrorKind::UnexpectedEof => damaged(path, "is shorter than what was written"),
            _ => io_error(path, source),
        };
        let mut file = File::open(path).map_err(|source| io_error(path, source))?;
        file.seek(SeekFrom::Start(self.offset)).map_err(short)?;
        let mut header = [0; BLOCK_HEADER];
        file.read_exact(&mut header).map_err(short)?;
        let [a, b, c, d, e, f, g, h, sum @ ..] = header;
        let length = u32::from_le_bytes([a, b, c, d]) as usize;
        let records = u32::from_le_bytes([e, f, g, h]);
        if length == 0 || length + BLOCK_HEADER > self.run.largest_block {
            return Err(damaged(path, "holds a broken block length"));
        }
        self.block.resize(length, 0);
        file.read_exact(&mut self.block).map_err(short)?;
        if checksum(records, &self.block) != u64::from_le_bytes(sum) {
            return Err(damaged(path, "does not match its checksum"));
        }
        self.offset += (BLOCK_HEADER + length) as u64;
        self.at = 0;
        Ok(())
    }
}

fn damaged(path: &Path, what: &'static str) -> SortError {
    SortError::Damaged {
        path: path.to_owned(),
        what,
    }
}

/// Finds accidental damage; it is no guard against intent.
fn checksum(records: u32, bytes: &[u8]) -> u64 {
    const MIX: u64 = 0x9e37_79b9_7f4a_7c15;
    let mix = |sum: u64, word: u64| (sum ^ word).wrapping_mul(MIX).rotate_left(29);
    let (words, rest) = bytes.as_chunks::<8>();
    let mut last = [0; 8];
    last[..rest.len()].copy_from_slice(rest);
    let start = mix(u64::from(records), bytes.len() as u64);
    let sum = words
        .iter()
        .fold(start, |sum, word| mix(sum, u64::from_le_bytes(*word)));
    mix(sum, u64::from_le_bytes(last))
}
