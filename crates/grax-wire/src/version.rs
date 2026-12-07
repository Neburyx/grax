//! The wire format version.

use serde::{Deserialize, Serialize};

/// A wire format version; encodes as a bare JSON number.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireVersion(pub u32);

impl WireVersion {
    /// The only version this build produces and accepts.
    pub const CURRENT: WireVersion = WireVersion(2);
}

/// The version every encoder stamps.
pub const WIRE_VERSION: WireVersion = WireVersion::CURRENT;
