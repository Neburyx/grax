//! Reads every row of a closed Grax RocksDB store and writes them as text, so that two stores can
//! be compared row by row.
//!
//! A row is a pair of byte strings as the engine stores them. The output is made of lines:
//!
//! ```text
//! grax-store-rows 1
//! storage_engine rocksdb
//! family <name>            one section for each family, in Grax's fixed family order
//! <key> <value>            one line for each row, ascending strictly by key bytes
//! end <name> <rows> <digest>
//! complete <families>
//! ```
//!
//! Keys, values and digests are lower-case hex, and `-` stands for an empty string. A family's
//! digest is SHA-256 over every row in order: key length, key, value length, value; the lengths are
//! big-endian `u64`.
//!
//! The read goes through the storage crate's test seam, which opens the engine itself: the rows
//! stay as they were, but the store's files do not. It is for a store nothing else will measure.
//!
//! It does not detect a store that was not closed cleanly: the open replays what the store's log
//! holds, and the rows are written as after that replay.
#![forbid(unsafe_code)]

use std::{fmt, io::Write, path::Path};

use grax_storage::{Database, StorageError};
use sha2::{Digest, Sha256};

/// The only engine name a store may record.
const ENGINE: &str = "rocksdb";
const ENGINE_KEY: &str = "storage_engine";
const META: &str = "meta";

/// Every family's name and rows, in family order.
pub type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

#[derive(Debug)]
pub enum ReadbackError {
    /// The store was refused or could not be read: absent, held, foreign or damaged.
    Store(StorageError),
    /// The keys of a family did not ascend strictly in byte order.
    Order(&'static str),
    MissingEngineIdentity,
    WrongEngineIdentity(Vec<u8>),
    Output(std::io::Error),
}

impl fmt::Display for ReadbackError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => write!(f, "the store cannot be read: {error}"),
            Self::Order(name) => write!(f, "keys of {name} are not in byte order"),
            Self::MissingEngineIdentity => write!(f, "the store records no storage engine"),
            Self::WrongEngineIdentity(found) => write!(
                f,
                "the store records storage engine {:?}, not {ENGINE:?}",
                String::from_utf8_lossy(found)
            ),
            Self::Output(error) => write!(f, "cannot write the output: {error}"),
        }
    }
}

impl std::error::Error for ReadbackError {}

impl From<std::io::Error> for ReadbackError {
    fn from(error: std::io::Error) -> Self {
        Self::Output(error)
    }
}

/// Reads all rows of the closed store at `path`, into memory.
pub fn read_store(path: impl AsRef<Path>) -> Result<Rows, ReadbackError> {
    Database::closed_store_rows_for_test(path).map_err(ReadbackError::Store)
}

/// The name, row count and digest of one family as written.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FamilySummary {
    pub name: &'static str,
    pub rows: u64,
    /// The digest the family's `end` line holds.
    pub sha256: [u8; 32],
}

/// Refuses rows whose recorded engine is missing or is not RocksDB.
fn check_engine(rows: &Rows) -> Result<(), ReadbackError> {
    let recorded = rows
        .iter()
        .filter(|(name, _)| *name == META)
        .flat_map(|(_, rows)| rows)
        .find(|(key, _)| key == ENGINE_KEY.as_bytes());
    match recorded {
        None => Err(ReadbackError::MissingEngineIdentity),
        Some((_, found)) if found != ENGINE.as_bytes() => {
            Err(ReadbackError::WrongEngineIdentity(found.clone()))
        }
        Some(_) => Ok(()),
    }
}

/// Writes every row to `out`. Rows whose engine is missing or another's are refused before
/// anything is written.
pub fn write_rows(rows: &Rows, out: &mut impl Write) -> Result<Vec<FamilySummary>, ReadbackError> {
    check_engine(rows)?;
    writeln!(out, "grax-store-rows 1")?;
    writeln!(out, "{ENGINE_KEY} {ENGINE}")?;
    let mut summaries = Vec::with_capacity(rows.len());
    for (name, family) in rows {
        summaries.push(write_family(name, family, out)?);
    }
    writeln!(out, "complete {}", summaries.len())?;
    Ok(summaries)
}

/// Writes one family's rows and checks that their keys ascend strictly.
fn write_family(
    name: &'static str,
    family: &[(Vec<u8>, Vec<u8>)],
    out: &mut impl Write,
) -> Result<FamilySummary, ReadbackError> {
    if !family.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return Err(ReadbackError::Order(name));
    }
    writeln!(out, "family {name}")?;
    let mut digest = Sha256::new();
    for (key, value) in family {
        for field in [key, value] {
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field);
        }
        write_hex_field(out, key)?;
        out.write_all(b" ")?;
        write_hex_field(out, value)?;
        out.write_all(b"\n")?;
    }
    let sha256: [u8; 32] = digest.finalize().into();
    let rows = family.len() as u64;
    write!(out, "end {name} {rows} ")?;
    write_hex_field(out, &sha256)?;
    writeln!(out)?;
    Ok(FamilySummary { name, rows, sha256 })
}

/// Lower-case hex, or `-` for an empty string so that every row has two fields.
fn write_hex_field(out: &mut impl Write, bytes: &[u8]) -> std::io::Result<()> {
    if bytes.is_empty() {
        return out.write_all(b"-");
    }
    for byte in bytes {
        write!(out, "{byte:02x}")?;
    }
    Ok(())
}
