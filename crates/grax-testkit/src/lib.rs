//! `grax-testkit` (dev-only): the `ModelGraph` **oracle**, `proptest` generators, test **fakes**
//! (a test-local `FakeTopology`/`FakeStorage` that are **not** production
//! `TopologyImpl` variants),
//! and the P0A **vector loader**.
#![forbid(unsafe_code)]

pub mod datasets;
pub mod engine_files;
pub mod fakes;
pub mod fixtures;
pub mod gen;
pub mod oracle;
pub mod owned;
pub mod process;
pub mod reference;
pub mod temporary;
pub mod unwind;
pub mod vectors;

pub use fakes::{FakeStorage, FakeTopology};
pub use oracle::{EntityRef, ModelGraph, Op};
pub use owned::{
    BorrowedTemporaryCleanupRefused, BorrowedTemporaryDatabase, OwnedTemporaryDatabase,
    RetainedTemporaryProduct, TemporaryCloseError, TemporaryConstructionError,
};
pub use process::{
    RunningTemporaryProcess, TemporaryProcessSpawnError, TemporaryProcessTerminationError,
    TemporaryProcessWaitError, TemporaryProcessWaitTimeoutError, TerminatedTemporaryProcess,
};
pub use temporary::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
pub use unwind::{
    arb_unwind_case, ClausePosition, UnwindBoundary, UnwindCase, UnwindConsumer, UnwindScope,
    UnwindSource, UnwindValueShape,
};
