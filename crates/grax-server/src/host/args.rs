//! The command line and environment the host accepts, turned into bootstrap inputs.

use std::ffi::OsString;
use std::path::PathBuf;

/// Each environment variable the host reads and the configuration key it sets.
const VARIABLES: [(&str, &str); 14] = [
    ("GRAX_SERVER_LISTEN", "server.listen"),
    ("GRAX_SERVER_GRPC_LISTEN", "server.grpc_listen"),
    ("GRAX_DATABASE_PATH", "database.path"),
    ("GRAX_LOGGING_FILTER", "logging.filter"),
    ("GRAX_LOGGING_FORMAT", "logging.format"),
    ("GRAX_LOGGING_DESTINATION", "logging.destination"),
    ("GRAX_LOGGING_FILE", "logging.file"),
    (
        "GRAX_QUERY_DEFAULT_DEADLINE_MS",
        "query.default_deadline_ms",
    ),
    ("GRAX_QUERY_MAX_DEADLINE_MS", "query.max_deadline_ms"),
    ("GRAX_SHUTDOWN_READER_DRAIN_MS", "shutdown.reader_drain_ms"),
    (
        "GRAX_SHUTDOWN_TRANSPORT_JOIN_MS",
        "shutdown.transport_join_ms",
    ),
    (
        "GRAX_SHUTDOWN_RUNTIME_TEARDOWN_MS",
        "shutdown.runtime_teardown_ms",
    ),
    ("GRAX_SHUTDOWN_LOG_JOIN_MS", "shutdown.log_join_ms"),
    (
        "GRAX_SERVER_SLOW_CLIENT_TIMEOUT_MS",
        "server.slow_client_timeout_ms",
    ),
];

/// A variable under one of these prefixes is meant for the host, so an unknown one is refused.
const RESERVED_PREFIXES: [&str; 6] = [
    "GRAX_SERVER_",
    "GRAX_DATABASE_",
    "GRAX_LOGGING_",
    "GRAX_QUERY_",
    "GRAX_SHUTDOWN_",
    // No storage key is read from the environment, so every name here is refused.
    "GRAX_STORAGE_",
];

/// The two command-line flags.
const CONFIG_FLAG: &str = "--config";
const SET_FLAG: &str = "--set";

/// Every environment variable and reserved prefix the host reads, and its command-line flags.
pub(crate) fn surface_names() -> Vec<&'static str> {
    VARIABLES
        .iter()
        .map(|(variable, _)| *variable)
        .chain(RESERVED_PREFIXES)
        .chain([CONFIG_FLAG, SET_FLAG])
        .collect()
}

/// The accepted command line.
pub(super) struct Invocation {
    pub(super) config: Option<PathBuf>,
    pub(super) overrides: Vec<(String, String)>,
}

#[derive(Debug)]
pub(super) enum ArgumentError {
    UnknownArgument,
    MissingValue,
    RepeatedConfig,
    NotText,
    MissingSeparator,
}

/// `--config <file>` at most once, and `--set <key>=<value>` as often as wanted.
pub(super) fn parse_arguments(arguments: Vec<OsString>) -> Result<Invocation, ArgumentError> {
    let mut invocation = Invocation {
        config: None,
        overrides: Vec::new(),
    };
    let mut arguments = arguments.into_iter();
    while let Some(argument) = arguments.next() {
        match argument.to_str() {
            Some(CONFIG_FLAG) => {
                let file = arguments.next().ok_or(ArgumentError::MissingValue)?;
                if invocation.config.replace(file.into()).is_some() {
                    return Err(ArgumentError::RepeatedConfig);
                }
            }
            Some(SET_FLAG) => {
                let pair = arguments.next().ok_or(ArgumentError::MissingValue)?;
                let pair = pair.into_string().map_err(|_| ArgumentError::NotText)?;
                let (key, value) = pair
                    .split_once('=')
                    .ok_or(ArgumentError::MissingSeparator)?;
                invocation
                    .overrides
                    .push((key.to_owned(), value.to_owned()));
            }
            _ => return Err(ArgumentError::UnknownArgument),
        }
    }
    Ok(invocation)
}

#[derive(Debug)]
pub(super) enum EnvironmentErrorKind {
    NotText,
    UnknownName,
}

pub(super) struct EnvironmentError {
    pub(super) kind: EnvironmentErrorKind,
    /// The configuration key of the variable at fault, when it is a known one.
    pub(super) key: Option<&'static str>,
}

/// Pick out the host's variables as configuration pairs; every other variable is ignored.
pub(super) fn read_environment(
    environment: Vec<(OsString, OsString)>,
) -> Result<Vec<(&'static str, String)>, EnvironmentError> {
    let mut pairs = Vec::new();
    for (name, value) in environment {
        let known = VARIABLES
            .iter()
            .find(|(variable, _)| name.to_str() == Some(variable));
        if let Some(&(_, key)) = known {
            let value = value.into_string().map_err(|_| EnvironmentError {
                kind: EnvironmentErrorKind::NotText,
                key: Some(key),
            })?;
            pairs.push((key, value));
        } else if RESERVED_PREFIXES
            .iter()
            .any(|prefix| name.as_encoded_bytes().starts_with(prefix.as_bytes()))
        {
            return Err(EnvironmentError {
                kind: EnvironmentErrorKind::UnknownName,
                key: None,
            });
        }
    }
    Ok(pairs)
}
