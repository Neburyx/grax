//! Grax wire format: the protocol's DTOs, codecs and canonical fixtures.

#![forbid(unsafe_code)]

pub mod cell;
mod codec;
mod convert;
mod error;
pub mod fixtures;
mod plan;
mod value;

pub use cell::{WireCell, WireEdge, WireNode, WirePath, MAX_NESTING_DEPTH, MAX_VALUE_BYTES};
pub use codec::{from_json, to_json};
pub use convert::{convert_value, convert_wire_params, EntityNameResolver};
pub use error::{WireError, WireErrorCode};
pub use plan::{WirePlanArg, WirePlanDocument, WirePlanNode, WirePlanProfile};
pub use value::WireValue;
