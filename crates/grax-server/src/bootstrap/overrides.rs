use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;

use super::parser::{ExtendedSlot, SHUTDOWN_KEY_COUNT};
use super::{
    BootstrapConfigKey, BootstrapExtendedKey, BootstrapLogDestination, BootstrapLogFormat,
};

/// One already-captured override pair. Formatting never reveals either input string.
#[derive(Clone, Copy)]
pub struct BootstrapOverride<'a> {
    key: &'a str,
    value: &'a str,
}

impl<'a> BootstrapOverride<'a> {
    /// Construct an input captured by the caller's single process adapter.
    pub const fn new(key: &'a str, value: &'a str) -> Self {
        Self { key, value }
    }
}

impl fmt::Debug for BootstrapOverride<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BootstrapOverride(<redacted>)")
    }
}

/// The bounded declared override layer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapOverrideSource {
    /// Already-captured allowlisted environment values.
    Environment,
    /// Already-captured explicit CLI values.
    Cli,
}

/// A closed captured-override failure class.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapOverrideErrorKind {
    /// The supplied name is not an overrideable schema-v1 key.
    NonAllowlistedKey,
    /// One declared source supplied the same key more than once.
    DuplicateKey,
    /// A known key's captured value does not have its required type.
    InvalidType,
}

/// A bounded, value-free captured-override diagnostic.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct BootstrapOverrideError {
    source: BootstrapOverrideSource,
    key: Option<BootstrapConfigKey>,
    extended_key: Option<BootstrapExtendedKey>,
    kind: BootstrapOverrideErrorKind,
}

impl BootstrapOverrideError {
    /// The declared layer that failed.
    pub fn source_class(&self) -> BootstrapOverrideSource {
        self.source
    }

    /// The known schema key, or `None` when an attacker-controlled name was rejected or the key is
    /// an extended one; see [`Self::extended_key`].
    pub fn key(&self) -> Option<BootstrapConfigKey> {
        self.key
    }

    /// The extended key that failed, if one did.
    pub fn extended_key(&self) -> Option<BootstrapExtendedKey> {
        self.extended_key
    }

    /// The closed failure kind.
    pub fn kind(&self) -> BootstrapOverrideErrorKind {
        self.kind
    }
}

impl fmt::Debug for BootstrapOverrideError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BootstrapOverrideError")
            .field("source", &self.source)
            .field("key", &self.key)
            .field("extended_key", &self.extended_key)
            .field("kind", &self.kind)
            .finish()
    }
}

impl fmt::Display for BootstrapOverrideError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?} bootstrap override has {:?}",
            self.source, self.kind
        )
    }
}

impl std::error::Error for BootstrapOverrideError {}

#[derive(Default)]
pub(super) struct DecodedOverrides {
    pub(super) listen: Option<SocketAddr>,
    pub(super) grpc_listen: Option<SocketAddr>,
    pub(super) database_path: Option<PathBuf>,
    pub(super) log_filter: Option<String>,
    pub(super) log_format: Option<BootstrapLogFormat>,
    pub(super) log_destination: Option<BootstrapLogDestination>,
    pub(super) log_file: Option<PathBuf>,
    pub(super) default_deadline_ms: Option<u64>,
    pub(super) max_deadline_ms: Option<u64>,
    pub(super) shutdown_ms: [Option<u64>; SHUTDOWN_KEY_COUNT],
    pub(super) slow_client_timeout_ms: Option<u64>,
}

pub(super) fn decode_overrides(
    source: BootstrapOverrideSource,
    inputs: &[BootstrapOverride<'_>],
) -> Result<DecodedOverrides, BootstrapOverrideError> {
    let mut decoded = DecodedOverrides::default();
    let mut seen = [false; OVERRIDE_KEYS.len()];
    for input in inputs {
        let (key, index) = override_key(input.key).ok_or(BootstrapOverrideError {
            source,
            key: None,
            extended_key: None,
            kind: BootstrapOverrideErrorKind::NonAllowlistedKey,
        })?;
        let (schema_key, extended_key) = match key {
            OverrideKey::Schema(key) => (Some(key), None),
            OverrideKey::Extended(key) => (None, Some(key)),
        };
        let failure = |kind| BootstrapOverrideError {
            source,
            key: schema_key,
            extended_key,
            kind,
        };
        if std::mem::replace(&mut seen[index], true) {
            return Err(failure(BootstrapOverrideErrorKind::DuplicateKey));
        }
        let invalid = || failure(BootstrapOverrideErrorKind::InvalidType);
        let key = match key {
            OverrideKey::Schema(key) => key,
            OverrideKey::Extended(key) => {
                match key.slot() {
                    ExtendedSlot::GrpcListen => {
                        decoded.grpc_listen = Some(input.value.parse().map_err(|_| invalid())?);
                    }
                    ExtendedSlot::Shutdown(place) => {
                        decoded.shutdown_ms[place] =
                            Some(input.value.parse().map_err(|_| invalid())?);
                    }
                    ExtendedSlot::SlowClientTimeout => {
                        decoded.slow_client_timeout_ms =
                            Some(input.value.parse().map_err(|_| invalid())?);
                    }
                    ExtendedSlot::LogFile => decoded.log_file = Some(PathBuf::from(input.value)),
                    // Set in the file only, so no override name leads here.
                    ExtendedSlot::CloseTimeLimit
                    | ExtendedSlot::BackupRoot
                    | ExtendedSlot::QueryThreads
                    | ExtendedSlot::QueryExtraThreads
                    | ExtendedSlot::MemoryLimit
                    | ExtendedSlot::Cache
                    | ExtendedSlot::LogFileMaxMib
                    | ExtendedSlot::LogFiles => {
                        return Err(failure(BootstrapOverrideErrorKind::NonAllowlistedKey));
                    }
                }
                continue;
            }
        };
        match key {
            BootstrapConfigKey::ServerListen => {
                decoded.listen = Some(input.value.parse().map_err(|_| invalid())?);
            }
            BootstrapConfigKey::DatabasePath => {
                decoded.database_path = Some(PathBuf::from(input.value));
            }
            BootstrapConfigKey::LoggingFilter => decoded.log_filter = Some(input.value.to_owned()),
            BootstrapConfigKey::LoggingFormat => {
                decoded.log_format = Some(match input.value {
                    "compact" => BootstrapLogFormat::Compact,
                    "json" => BootstrapLogFormat::Json,
                    _ => return Err(invalid()),
                });
            }
            BootstrapConfigKey::LoggingDestination => {
                decoded.log_destination = Some(match input.value {
                    "stderr" => BootstrapLogDestination::Stderr,
                    "stdout" => BootstrapLogDestination::Stdout,
                    "file" => BootstrapLogDestination::File,
                    _ => return Err(invalid()),
                });
            }
            BootstrapConfigKey::QueryDefaultDeadlineMs => {
                decoded.default_deadline_ms = Some(input.value.parse().map_err(|_| invalid())?);
            }
            BootstrapConfigKey::QueryMaxDeadlineMs => {
                decoded.max_deadline_ms = Some(input.value.parse().map_err(|_| invalid())?);
            }
            _ => unreachable!("override_key returns only leaf keys"),
        }
    }
    Ok(decoded)
}

#[derive(Clone, Copy)]
enum OverrideKey {
    Schema(BootstrapConfigKey),
    Extended(BootstrapExtendedKey),
}

/// Every name an override may have and the key it sets, at the position `decode_overrides` marks
/// it as seen.
const OVERRIDE_KEYS: [(&str, OverrideKey); 14] = {
    use BootstrapConfigKey as Key;
    use BootstrapExtendedKey as Extended;
    use OverrideKey::{Extended as E, Schema as S};
    [
        ("server.listen", S(Key::ServerListen)),
        ("database.path", S(Key::DatabasePath)),
        ("logging.filter", S(Key::LoggingFilter)),
        ("logging.format", S(Key::LoggingFormat)),
        ("logging.destination", S(Key::LoggingDestination)),
        ("logging.file", E(BootstrapExtendedKey::LoggingFile)),
        ("query.default_deadline_ms", S(Key::QueryDefaultDeadlineMs)),
        ("query.max_deadline_ms", S(Key::QueryMaxDeadlineMs)),
        ("server.grpc_listen", E(Extended::ServerGrpcListen)),
        (
            "shutdown.reader_drain_ms",
            E(Extended::ShutdownReaderDrainMs),
        ),
        (
            "shutdown.transport_join_ms",
            E(Extended::ShutdownTransportJoinMs),
        ),
        (
            "shutdown.runtime_teardown_ms",
            E(Extended::ShutdownRuntimeTeardownMs),
        ),
        ("shutdown.log_join_ms", E(Extended::ShutdownLogJoinMs)),
        (
            "server.slow_client_timeout_ms",
            E(Extended::ServerSlowClientTimeoutMs),
        ),
    ]
};

/// The override names and the names of the two sources, as diagnostics print them.
pub(super) fn override_names() -> Vec<String> {
    let sources = [
        BootstrapOverrideSource::Environment,
        BootstrapOverrideSource::Cli,
    ];
    OVERRIDE_KEYS
        .iter()
        .map(|(name, _)| (*name).to_owned())
        .chain(sources.map(|source| format!("{source:?}")))
        .collect()
}

fn override_key(key: &str) -> Option<(OverrideKey, usize)> {
    let index = OVERRIDE_KEYS.iter().position(|(name, _)| *name == key)?;
    Some((OVERRIDE_KEYS[index].1, index))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3a_f_override_failures_are_closed_and_redacted() {
        let sentinel = "s3a_f_override_secret";
        for (inputs, kind, key) in [
            (
                vec![BootstrapOverride::new(sentinel, sentinel)],
                BootstrapOverrideErrorKind::NonAllowlistedKey,
                None,
            ),
            (
                vec![
                    BootstrapOverride::new("server.listen", "127.0.0.1:1"),
                    BootstrapOverride::new("server.listen", "127.0.0.1:2"),
                ],
                BootstrapOverrideErrorKind::DuplicateKey,
                Some(BootstrapConfigKey::ServerListen),
            ),
            (
                vec![BootstrapOverride::new("query.max_deadline_ms", sentinel)],
                BootstrapOverrideErrorKind::InvalidType,
                Some(BootstrapConfigKey::QueryMaxDeadlineMs),
            ),
        ] {
            let error = decode_overrides(BootstrapOverrideSource::Cli, &inputs)
                .err()
                .expect("invalid captured inputs must fail");
            assert_eq!(error.kind(), kind);
            assert_eq!(error.key(), key);
            for text in [format!("{error:?}"), error.to_string()] {
                assert!(!text.contains(sentinel));
            }
        }
        assert_eq!(
            decode_overrides(
                BootstrapOverrideSource::Environment,
                &[BootstrapOverride::new("RUST_LOG", sentinel)]
            )
            .err()
            .expect("ambient RUST_LOG must be rejected")
            .kind(),
            BootstrapOverrideErrorKind::NonAllowlistedKey
        );
    }
}
