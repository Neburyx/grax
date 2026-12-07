//! Grax wire format: the protocol's DTOs, codecs and canonical fixtures.

#![forbid(unsafe_code)]

mod error;
pub mod fixtures;

pub use error::{WireError, WireErrorCode};
