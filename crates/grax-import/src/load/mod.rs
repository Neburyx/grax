//! Writing the rows of an import into a bulk load. One thread cuts the files into pieces; several
//! parse them and write one table of each.

#[allow(dead_code, reason = "the node stage is not written yet")]
mod flow;
#[allow(dead_code, reason = "the node stage is not written yet")]
mod names;

use grax_storage::StorageError;

pub use names::Names;

use crate::Error;

pub type SinkError = Box<dyn std::error::Error + Send + Sync>;

/// Why an import stopped. After it the bulk load can only be given up.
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
    #[error("a thread of the import panicked")]
    Panicked,
}

impl From<Error> for LoadError {
    fn from(error: Error) -> Self {
        Self::Refused(Box::new(error))
    }
}
