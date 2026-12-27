//! Sorting more records than memory holds. A record is a key and a short payload; records are
//! ordered by the bytes of the key, then those of the payload. Each thread fills memory of its
//! own and writes it, sorted, as a run file; the runs are merged while they are read. Memory comes from a [`Budget`], except the small entry
//! kept for each run: a writer holds at least 1 MiB, so there are few of them.

mod budget;
mod disk;
mod index;
mod merge;
mod run;
mod sorted;
#[cfg(test)]
mod tests;

use std::io;
use std::path::PathBuf;

pub use budget::{Budget, Grant};
pub use disk::{Lent, Run, SortFolder};
pub use merge::Merge;
pub use run::{RunWriter, SortPlan, Sorter, BLOCK_BYTES, MAX_FAN_IN};
pub use sorted::Sorted;

/// Calls `work` on at most `count` threads at once and returns when they have. This crate
/// starts none of its own, and calls `work` itself for whatever is left.
pub type Threads<'a> = dyn Fn(usize, &(dyn Fn() + Sync)) + 'a;

#[derive(Debug, thiserror::Error)]
pub enum SortError {
    #[error("the sort needs {needed} bytes of memory and has {available}")]
    Budget { needed: usize, available: usize },
    #[error("cancelled")]
    Cancelled,
    #[error("sort file {}: {source}", path.display())]
    Io { path: PathBuf, source: io::Error },
    #[error("sort file {} {what}", path.display())]
    Damaged { path: PathBuf, what: &'static str },
    #[error("a record of {length} bytes; at most {max} can be sorted")]
    TooLong { length: usize, max: usize },
    #[error("{0}")]
    Plan(&'static str),
    #[error("a part of the sort did not finish")]
    Unfinished,
}
