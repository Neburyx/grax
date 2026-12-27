//! Writing the rows of an import into a bulk load. One thread cuts the files into pieces and
//! several parse them. For nodes they write one table of each piece; relationships they only hand
//! to sinks.

mod flow;
mod ids;
mod indexes;
mod names;
mod nodes;
mod relationships;
mod rows;
mod stage;
#[cfg(test)]
mod tests;

use std::path::PathBuf;

use grax_storage::StorageError;

pub(crate) use ids::{read_ids, IdSink};
pub(crate) use indexes::check as check_indexes;
pub use indexes::{name_indexes, IndexName};
pub use names::Names;
#[cfg(test)]
pub use nodes::load_nodes;
pub(crate) use nodes::load_nodes_leaving;
pub use nodes::{NodeSink, Nodes};
pub use relationships::{load_relationships, RelationshipSink, Relationships};
pub use stage::Work;

use crate::{Error, ImportStep, Reason};

pub type SinkError = Box<dyn std::error::Error + Send + Sync>;

/// Why an import stopped. After it the bulk load can only be given up, unless what was asked
/// for was refused as a whole, as an import without a thread: that leaves the load as it was.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// Something in the files is refused.
    #[error(transparent)]
    Refused(Box<Error>),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Sink(SinkError),
    #[error("a thread of the import could not be started: {0}")]
    Thread(std::io::Error),
    /// An index that was asked for is refused.
    #[error("the index {index}: {reason}")]
    Index { index: String, reason: Box<Reason> },
    #[error("a thread of the import panicked")]
    Panicked,
    /// Ids given twice, or else ends without a node: the first in the files, of `total`.
    #[error("{}", listed(.first, *.total))]
    Ids { first: Vec<Error>, total: u64 },
    /// More rows are bad than were to be left out.
    #[error(
        "{total} rows would have to be left out, more than the {allowed} that may be; the \
         first are listed in {}\n{}",
        report.display(),
        listed(.first, *.total)
    )]
    Tolerance {
        first: Vec<Error>,
        total: u64,
        allowed: u64,
        report: PathBuf,
    },
    #[error("cancelled")]
    Cancelled,
    /// A step has no room on disk.
    #[error(
        "the {step} step needs about {need} bytes on the volume of {}, which has {free} free",
        folder.display()
    )]
    NoRoom {
        step: ImportStep,
        folder: PathBuf,
        need: u64,
        free: u64,
    },
    /// The import was given up, and these of its folders could not be removed.
    #[error("{error}; {}", left.join("; "))]
    Left {
        error: Box<LoadError>,
        left: Vec<String>,
    },
}

/// One line a refusal, and how many there are beside them.
fn listed(first: &[Error], total: u64) -> String {
    let lines: Vec<_> = first.iter().map(ToString::to_string).collect();
    let mut text = lines.join("\n");
    let more = total.saturating_sub(first.len() as u64);
    if more > 0 {
        text += &format!("\n(and {more} more)");
    }
    text
}

impl From<Error> for LoadError {
    fn from(error: Error) -> Self {
        Self::Refused(Box::new(error))
    }
}
