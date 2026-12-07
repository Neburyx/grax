//! Grax wire format: the protocol's DTOs, codecs and canonical fixtures.

#![forbid(unsafe_code)]

pub mod cell;
mod codec;
mod convert;
mod error;
pub mod fixtures;
mod plan;
mod value;
pub mod version;

pub use cell::{WireCell, WireEdge, WireNode, WirePath, MAX_NESTING_DEPTH, MAX_VALUE_BYTES};
pub use codec::{from_json, to_json, MIN_RESPONSE_BYTES};
pub use convert::{convert_value, convert_wire_params, EntityNameResolver};
pub use error::{WireError, WireErrorCode};
pub use grax_core::{
    MAX_CAPABILITY_ENTRIES, MAX_CAPABILITY_ID_BYTES, MAX_CAPABILITY_METADATA_ENTRIES,
    MAX_CAPABILITY_METADATA_KEY_BYTES, MAX_CAPABILITY_METADATA_VALUE_BYTES,
};
pub use plan::{WirePlanArg, WirePlanDocument, WirePlanNode, WirePlanProfile};
pub use value::WireValue;
pub use version::{WireVersion, WIRE_VERSION};
