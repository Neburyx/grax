//! Typed process-bootstrap policy owned by `grax-server`.

use std::fmt;

mod defaults;
mod effective;
mod mapping;
mod model;
mod overrides;
mod parser;
mod path;
mod resolver;
mod restart;
mod validation;

pub(crate) use defaults::DEFAULT_SHUTDOWN_LIMITS;
pub use effective::{
    bootstrap_sensitivity, BootstrapConfigDigest, BootstrapSensitivity, EffectiveBootstrapConfig,
    EffectiveBootstrapEntry, EffectiveBootstrapSummary, ExtendedBootstrapEntry,
    SCHEMA_V1_VALUE_KEYS,
};
pub(crate) use model::BootstrapConfig;
pub use model::{
    BootstrapDatabaseLayer, BootstrapFileLayer, BootstrapLoggingLayer, BootstrapQueryLayer,
    BootstrapSchemaVersion, BootstrapServerLayer, BootstrapShutdownLayer, BootstrapShutdownLimits,
    BootstrapStorageLayer,
};
pub use overrides::{
    BootstrapOverride, BootstrapOverrideError, BootstrapOverrideErrorKind, BootstrapOverrideSource,
};
pub use parser::{
    parse_bootstrap_file_layer, BootstrapConfigError, BootstrapConfigErrorKind, BootstrapConfigKey,
    BootstrapConfigSource, BootstrapExtendedKey,
};
pub use path::{
    validate_database_path, DatabasePathContext, DatabasePathError, ValidatedDatabasePath,
};
pub use resolver::{resolve_bootstrap_layers, BootstrapValueSource, ResolvedBootstrapCandidate};
pub use restart::{compare_restart_required, RestartRequiredDiff};
pub(crate) use validation::{classify_bootstrap, BootstrapRefusal};
pub use validation::{
    resolve_and_validate_bootstrap, validate_bootstrap_listener, BootstrapListenerError,
    BootstrapResolutionContext, BootstrapValidationError, ValidatedBootstrapPlan,
};

/// The schema-v1 tracing output format.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapLogFormat {
    /// Human-readable compact text.
    Compact,
    /// Structured JSON records.
    Json,
}

/// The schema-v1 tracing output destination.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapLogDestination {
    /// Standard error.
    Stderr,
    /// Standard output.
    Stdout,
}

/// The server-owned bootstrap logging policy.
#[derive(Clone, Eq, PartialEq)]
pub struct BootstrapLogging {
    filter: String,
    format: BootstrapLogFormat,
    destination: BootstrapLogDestination,
}

impl BootstrapLogging {
    /// Construct a policy. The filter is validated when it crosses into `grax::log`.
    pub fn new(
        filter: impl Into<String>,
        format: BootstrapLogFormat,
        destination: BootstrapLogDestination,
    ) -> Self {
        Self {
            filter: filter.into(),
            format,
            destination,
        }
    }

    /// The selected explicit filter.
    pub fn filter(&self) -> &str {
        &self.filter
    }

    /// The selected output format.
    pub fn format(&self) -> BootstrapLogFormat {
        self.format
    }

    /// The selected output destination.
    pub fn destination(&self) -> BootstrapLogDestination {
        self.destination
    }

    /// Validate and convert into the lower-layer explicit tracing policy.
    pub fn to_tracing_config(&self) -> Result<grax::log::TracingConfig, BootstrapLoggingError> {
        grax::log::TracingConfig::new(
            &self.filter,
            match self.format {
                BootstrapLogFormat::Compact => grax::log::TracingFormat::Compact,
                BootstrapLogFormat::Json => grax::log::TracingFormat::Json,
            },
            match self.destination {
                BootstrapLogDestination::Stderr => grax::log::TracingDestination::Stderr,
                BootstrapLogDestination::Stdout => grax::log::TracingDestination::Stdout,
            },
        )
        .map_err(|error| match error {
            grax::log::TracingConfigError::InvalidFilter => BootstrapLoggingError::InvalidFilter,
        })
    }
}

impl fmt::Debug for BootstrapLogging {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BootstrapLogging")
            .field("filter", &grax::log::fields::REDACTED)
            .field("format", &self.format)
            .field("destination", &self.destination)
            .finish()
    }
}

/// Why a server bootstrap logging policy could not be converted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapLoggingError {
    /// The explicit filter is invalid.
    InvalidFilter,
}

impl fmt::Display for BootstrapLoggingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid bootstrap logging filter")
    }
}

impl std::error::Error for BootstrapLoggingError {}

/// Every name the configuration has: each diagnostic label, each key a table of the file may
/// hold, each override name and the two override sources.
pub(crate) fn configuration_names() -> Vec<String> {
    let labels = parser::CONFIG_KEYS
        .iter()
        .map(|key| key.label())
        .chain(parser::EXTENDED_VALUE_KEYS.iter().map(|key| key.label()));
    labels
        .chain(parser::table_keys())
        .map(str::to_owned)
        .chain(overrides::override_names())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3a_e_logging_policy_maps_closed_values_exactly() {
        for (format, expected_format) in [
            (
                BootstrapLogFormat::Compact,
                grax::log::TracingFormat::Compact,
            ),
            (BootstrapLogFormat::Json, grax::log::TracingFormat::Json),
        ] {
            for (destination, expected_destination) in [
                (
                    BootstrapLogDestination::Stderr,
                    grax::log::TracingDestination::Stderr,
                ),
                (
                    BootstrapLogDestination::Stdout,
                    grax::log::TracingDestination::Stdout,
                ),
            ] {
                let policy = BootstrapLogging::new("debug", format, destination);
                let mapped = policy.to_tracing_config().unwrap();
                let expected =
                    grax::log::TracingConfig::new("debug", expected_format, expected_destination)
                        .unwrap();
                assert_eq!(policy.format(), format);
                assert_eq!(policy.destination(), destination);
                assert_eq!(mapped.format(), expected_format);
                assert_eq!(mapped.destination(), expected_destination);
                assert_eq!(mapped, expected);
            }
        }
    }

    #[test]
    fn s3a_e_logging_policy_rejects_and_redacts_invalid_filter() {
        let sentinel = "s3a_e_server_secret[";
        let policy = BootstrapLogging::new(
            sentinel,
            BootstrapLogFormat::Compact,
            BootstrapLogDestination::Stderr,
        );
        let debug = format!("{policy:?}");
        assert!(debug.contains(grax::log::fields::REDACTED));
        assert!(!debug.contains(sentinel));

        let error = policy.to_tracing_config().unwrap_err();
        assert_eq!(error.to_string(), "invalid bootstrap logging filter");
        assert_eq!(format!("{error:?}"), "InvalidFilter");
        assert!(!error.to_string().contains(sentinel));
        assert!(!format!("{error:?}").contains(sentinel));
        assert!(std::error::Error::source(&error).is_none());
    }
}
