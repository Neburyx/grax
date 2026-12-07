//! JSON entry points and the typed-error channel through serde.

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::WireError;

/// The smallest accepted response byte cap: the largest `Committed` acknowledgement always fits
/// within it.
pub const MIN_RESPONSE_BYTES: usize = 192;

/// The marker for a value outside the native value model.
const NATIVE_VIOLATION_MSG: &str = "grax-wire: native value violation";

/// serde errors carry only a message, so each typed error crosses serde as a fixed marker.
const MARKERS: [(&str, WireError); 10] = [
    ("grax-wire: duplicate key", WireError::DuplicateKey),
    ("grax-wire: invalid envelope", WireError::InvalidEnvelope),
    ("grax-wire: unknown tag", WireError::UnknownTag),
    ("grax-wire: invalid tagged int", WireError::InvalidTaggedInt),
    (
        "grax-wire: non-canonical base64",
        WireError::NonCanonicalBase64,
    ),
    (
        "grax-wire: map escape required",
        WireError::MapEscapeRequired,
    ),
    ("grax-wire: invalid entity", WireError::InvalidEntity),
    ("grax-wire: nesting too deep", WireError::NestingTooDeep),
    ("grax-wire: value too large", WireError::ValueTooLarge),
    (NATIVE_VIOLATION_MSG, WireError::UnsupportedValue),
];

/// Encodes `value` as canonical JSON.
pub fn to_json<T: Serialize>(value: &T) -> Result<String, WireError> {
    serde_json::to_string(value).map_err(wire_error)
}

/// Decodes `json` strictly.
pub fn from_json<T: DeserializeOwned>(json: &str) -> Result<T, WireError> {
    serde_json::from_str(json).map_err(wire_error)
}

/// The serde message that carries `error`; [`wire_error`] turns it back.
pub(crate) fn serde_message(error: WireError) -> String {
    match MARKERS.iter().find(|(_, marked)| *marked == error) {
        Some((marker, _)) => (*marker).to_owned(),
        None => match error {
            WireError::Codec(message) => message,
            other => other.to_string(),
        },
    }
}

/// The typed error a marker names, tolerating serde_json's ` at line L column C` suffix;
/// any other failure is `Codec`.
pub(crate) fn wire_error(error: serde_json::Error) -> WireError {
    let message = error.to_string();
    MARKERS
        .iter()
        .find(|(marker, _)| {
            message
                .strip_prefix(marker)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(" at line "))
        })
        .map_or(WireError::Codec(message), |(_, marked)| marked.clone())
}
