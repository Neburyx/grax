//! The run files: blocks of whole records, each with its length and checksum. Nothing is
//! synced, since a run does not outlive its load. Only files made here are removed.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use super::index::Index;
use super::SortError;

/// Length of the records, their number, their checksum.
pub(crate) const BLOCK_HEADER: usize = 16;
/// Length of the key and of the payload.
pub(crate) const RECORD_HEADER: usize = 4;

type Output = Box<dyn Write + Send>;
type NewOutput = Box<dyn Fn(&Path) -> io::Result<Output> + Send + Sync>;

/// A folder of one load's run files, removed when the last of them is gone. What cannot be
/// removed stays without an error: a caller that wants to say so looks whether the folder is
/// still there.
pub struct SortFolder {
    path: PathBuf,
    /// Given the path if the folder cannot be removed.
    left: Arc<OnceLock<PathBuf>>,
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

    /// Like [`SortFolder::create`], with `left` set to the path if the folder stays.
    pub fn create_reporting(
        path: &Path,
        left: Arc<OnceLock<PathBuf>>,
    ) -> Result<Arc<Self>, SortError> {
        let mut folder = Self::create(path)?;
        if let Some(folder) = Arc::get_mut(&mut folder) {
            folder.left = left;
        }
        Ok(folder)
    }

    pub(crate) fn with_output(path: &Path, new_output: NewOutput) -> Result<Arc<Self>, SortError> {
        // Absolute, so that a change of the working folder cannot turn a removal elsewhere.
        let path = std::path::absolute(path).map_err(|source| io_error(path, source))?;
        fs::create_dir(&path).map_err(|source| io_error(&path, source))?;
        Ok(Arc::new(Self {
            path,
            left: Arc::default(),
            next: AtomicU64::new(0),
            new_output,
        }))
    }

    #[cfg(test)]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for SortFolder {
    fn drop(&mut self) {
        // Fails, rightly, if something not ours is in it.
        match fs::remove_dir(&self.path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => {
                let _ = self.left.set(self.path.clone());
            }
            _ => {}
        }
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
    number: u64,
    records: u64,
    largest_block: usize,
    pub(crate) index: Index,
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

    #[cfg(test)]
    /// The bytes a reader of this run holds.
    pub fn read_bytes(&self) -> usize {
        self.largest_block
    }

    #[cfg(test)]
    pub(crate) fn reader(&self) -> Alone<'_> {
        Alone {
            reader: self.reader_from(None),
            block: vec![0; self.largest_block],
        }
    }

    /// A reader that starts at or before the first record with the key `from`.
    pub(crate) fn reader_from(&self, from: Option<&[u8]>) -> RunReader<'_> {
        let (offset, before) = from.map_or((0, 0), |from| self.index.seek(from));
        RunReader {
            run: self,
            offset,
            left: self.records - before,
            filled: 0,
            at: 0,
            current: (0, 0, 0),
            failed: false,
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
    /// Where the block being filled will be in the file.
    offset: u64,
    blocks: u64,
    index_bytes: usize,
}

impl<'a> RunBuilder<'a> {
    pub(crate) fn new(
        folder: &Arc<SortFolder>,
        name: &str,
        block: &'a mut Vec<u8>,
        limit: usize,
        index_bytes: usize,
    ) -> Result<Self, SortError> {
        let number = folder.next.fetch_add(1, Ordering::Relaxed);
        let path = folder.path.join(format!("{name}-{number}.run"));
        let output = (folder.new_output)(&path).map_err(|source| io_error(&path, source))?;
        // From here on the file is removed if anything fails.
        let run = Run {
            path,
            number,
            records: 0,
            largest_block: 0,
            index: Index::new(),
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
            offset: 0,
            blocks: 0,
            index_bytes,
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
        let checksum = checksum(
            self.run.number,
            self.offset,
            self.in_block,
            &self.block[BLOCK_HEADER..],
        );
        self.block[..4].copy_from_slice(&(length as u32).to_le_bytes());
        self.block[4..8].copy_from_slice(&self.in_block.to_le_bytes());
        self.block[8..BLOCK_HEADER].copy_from_slice(&checksum.to_le_bytes());
        self.output
            .write_all(self.block)
            .map_err(|source| io_error(&self.run.path, source))?;
        self.run.largest_block = self.run.largest_block.max(self.block.len());
        let first = &self.block[BLOCK_HEADER..];
        let key = usize::from(u16::from_le_bytes([first[0], first[1]]));
        let before = self.run.records - u64::from(self.in_block);
        let key = &first[RECORD_HEADER..RECORD_HEADER + key];
        let index = &mut self.run.index;
        index.offer(self.blocks, self.offset, before, key, self.index_bytes);
        self.offset += self.block.len() as u64;
        self.blocks += 1;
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

/// The records of a run in order, read into a block of at least the run's largest block, which the
/// caller hands to every call. The file is open only while a block is read.
pub struct RunReader<'a> {
    run: &'a Run,
    offset: u64,
    left: u64,
    /// The bytes of the block that hold records.
    filled: usize,
    at: usize,
    /// Where the current record's key starts and ends, and where its payload ends.
    current: (usize, usize, usize),
    /// Set by the first error; what the block holds then is not to be trusted.
    failed: bool,
}

impl RunReader<'_> {
    /// The record the last `advance` went to, empty if it went to none.
    pub(crate) fn current<'b>(&self, block: &'b [u8]) -> Lent<'b> {
        let (start, middle, end) = self.current;
        (&block[start..middle], &block[middle..end])
    }

    /// Goes to the next record; false when there is none. After an error it only fails.
    pub(crate) fn advance(&mut self, block: &mut [u8]) -> Result<bool, SortError> {
        // Nothing of the block is shown until a record of it has passed.
        self.current = (0, 0, 0);
        if self.failed {
            return Err(damaged(&self.run.path, "was not read after an error"));
        }
        let advanced = self.step(block);
        self.failed = advanced.is_err();
        advanced
    }

    fn step(&mut self, block: &mut [u8]) -> Result<bool, SortError> {
        if self.left == 0 {
            return Ok(false);
        }
        if self.at == self.filled {
            self.read_block(block)?;
        }
        let record = &block[self.at..self.filled];
        let lengths = record.first_chunk::<RECORD_HEADER>();
        let lengths = lengths.map(|&[a, b, c, d]| {
            let key = usize::from(u16::from_le_bytes([a, b]));
            (key, usize::from(u16::from_le_bytes([c, d])))
        });
        let Some((key, payload)) = lengths.filter(|(k, p)| RECORD_HEADER + k + p <= record.len())
        else {
            return Err(damaged(&self.run.path, "holds a broken record"));
        };
        let start = self.at + RECORD_HEADER;
        self.current = (start, start + key, start + key + payload);
        self.at = start + key + payload;
        self.left -= 1;
        if self.left == 0 {
            self.check_end()?;
        }
        Ok(true)
    }

    /// With the last record, the last block and the file end.
    fn check_end(&self) -> Result<(), SortError> {
        let path = &self.run.path;
        let length = fs::metadata(path)
            .map_err(|source| io_error(path, source))?
            .len();
        if self.at != self.filled || length != self.offset {
            return Err(damaged(path, "does not end with its last record"));
        }
        Ok(())
    }

    fn read_block(&mut self, block: &mut [u8]) -> Result<(), SortError> {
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
        let body = &mut block[..length];
        file.read_exact(body).map_err(short)?;
        if checksum(self.run.number, self.offset, records, body) != u64::from_le_bytes(sum) {
            return Err(damaged(path, "does not match its checksum"));
        }
        self.offset += (BLOCK_HEADER + length) as u64;
        self.filled = length;
        self.at = 0;
        Ok(())
    }
}

/// A reader with a block of its own, for tests.
#[cfg(test)]
pub(crate) struct Alone<'a> {
    reader: RunReader<'a>,
    block: Vec<u8>,
}

#[cfg(test)]
impl Alone<'_> {
    pub(crate) fn next(&mut self) -> Result<Option<Lent<'_>>, SortError> {
        let found = self.reader.advance(&mut self.block)?;
        Ok(found.then(|| self.reader.current(&self.block)))
    }

    pub(crate) fn current(&self) -> Lent<'_> {
        self.reader.current(&self.block)
    }
}

fn damaged(path: &Path, what: &'static str) -> SortError {
    SortError::Damaged {
        path: path.to_owned(),
        what,
    }
}

/// Finds accidental damage; it is no guard against intent.
fn checksum(run: u64, offset: u64, records: u32, bytes: &[u8]) -> u64 {
    const MIX: u64 = 0x9e37_79b9_7f4a_7c15;
    let mix = |sum: u64, word: u64| (sum ^ word).wrapping_mul(MIX).rotate_left(29);
    let (words, rest) = bytes.as_chunks::<8>();
    let mut last = [0; 8];
    last[..rest.len()].copy_from_slice(rest);
    // Run and offset find blocks that are moved, repeated or from another file.
    let place = mix(mix(run, offset), u64::from(records));
    let start = mix(place, bytes.len() as u64);
    let sum = words
        .iter()
        .fold(start, |sum, word| mix(sum, u64::from_le_bytes(*word)));
    mix(sum, u64::from_le_bytes(last))
}
