//! Grax wire format: the protocol's DTOs, codecs and canonical fixtures.

#![forbid(unsafe_code)]

pub mod cell;
mod codec;
mod error;
pub mod fixtures;

pub use cell::WireCell;
pub use codec::{from_json, to_json};
pub use error::{WireError, WireErrorCode};
