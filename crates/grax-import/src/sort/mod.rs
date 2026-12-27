//! Sorting more records than memory holds. A record is a key and a short payload; records are
//! ordered by the bytes of the key, then those of the payload. Each thread fills memory of its
//! own and writes it, sorted, as a run file. All memory comes from a [`Budget`].

mod budget;
mod disk;
mod run;
#[cfg(test)]
mod tests;

use std::io;
use std::path::PathBuf;

pub use budget::{Budget, Grant};
pub use disk::{Lent, Run, RunReader, SortFolder};
pub use run::{RunWriter, SortPlan, Sorter};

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
    #[error("a writer of the sort did not finish")]
    Unfinished,
}
