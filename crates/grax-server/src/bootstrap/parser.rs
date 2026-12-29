use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;

use serde::Deserialize;

use super::{
    BootstrapDatabaseLayer, BootstrapFileLayer, BootstrapLogDestination, BootstrapLogFormat,
    BootstrapLogging, BootstrapLoggingLayer, BootstrapQueryLayer, BootstrapSchemaVersion,
    BootstrapServerLayer, BootstrapShutdownLayer, BootstrapStorageLayer,
};

/// The bounded origin classification for bootstrap configuration diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapConfigSource {
    /// Text explicitly selected by the caller.
    SelectedFile,
}

/// A bounded schema location. Unknown user-provided names never enter diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapConfigKey {
    /// The root document.
    Root,
    /// `config_version`.
    ConfigVersion,
    /// The `server` table.
    Server,
    /// `server.listen`.
    ServerListen,
    /// The `database` table.
    Database,
    /// `database.path`.
    DatabasePath,
    /// The `logging` table.
    Logging,
    /// `logging.filter`.
    LoggingFilter,
    /// `logging.format`.
    LoggingFormat,
    /// `logging.destination`.
    LoggingDestination,
    /// The `query` table.
    Query,
    /// `query.default_deadline_ms`.
    QueryDefaultDeadlineMs,
    /// `query.max_deadline_ms`.
    QueryMaxDeadlineMs,
}

/// Every [`BootstrapConfigKey`].
pub(super) const CONFIG_KEYS: [BootstrapConfigKey; 13] = [
    BootstrapConfigKey::Root,
    BootstrapConfigKey::ConfigVersion,
    BootstrapConfigKey::Server,
    BootstrapConfigKey::ServerListen,
    BootstrapConfigKey::Database,
    BootstrapConfigKey::DatabasePath,
    BootstrapConfigKey::Logging,
    BootstrapConfigKey::LoggingFilter,
    BootstrapConfigKey::LoggingFormat,
    BootstrapConfigKey::LoggingDestination,
    BootstrapConfigKey::Query,
    BootstrapConfigKey::QueryDefaultDeadlineMs,
    BootstrapConfigKey::QueryMaxDeadlineMs,
];

impl BootstrapConfigKey {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Root => "root",
            Self::ConfigVersion => "config_version",
            Self::Server => "server",
            Self::ServerListen => "server.listen",
            Self::Database => "database",
            Self::DatabasePath => "database.path",
            Self::Logging => "logging",
            Self::LoggingFilter => "logging.filter",
            Self::LoggingFormat => "logging.format",
            Self::LoggingDestination => "logging.destination",
            Self::Query => "query",
            Self::QueryDefaultDeadlineMs => "query.default_deadline_ms",
            Self::QueryMaxDeadlineMs => "query.max_deadline_ms",
        }
    }
}

/// A schema-v1 value added after [`BootstrapConfigKey`] was published. Such keys are reported
/// through the `extended` accessors beside the original ones.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapExtendedKey {
    /// `server.grpc_listen`.
    ServerGrpcListen,
    /// `server.slow_client_timeout_ms`.
    ServerSlowClientTimeoutMs,
    /// `shutdown.reader_drain_ms`.
    ShutdownReaderDrainMs,
    /// `shutdown.transport_join_ms`.
    ShutdownTransportJoinMs,
    /// `shutdown.runtime_teardown_ms`.
    ShutdownRuntimeTeardownMs,
    /// `shutdown.log_join_ms`.
    ShutdownLogJoinMs,
    /// `storage.close_time_limit_ms`. Set in the configuration file only.
    StorageCloseTimeLimitMs,
    /// `storage.backup_root`. Set in the configuration file only.
    StorageBackupRoot,
    /// `storage.memory_limit_mib`. Set in the configuration file only.
    StorageMemoryLimitMib,
    /// `storage.cache_mib`. Set in the configuration file only.
    StorageCacheMib,
    /// `query.threads`. Set in the configuration file only.
    QueryThreads,
    /// `query.extra_threads`. Set in the configuration file only.
    QueryExtraThreads,
    /// `logging.file`.
    LoggingFile,
    /// `logging.file_max_mib`. Set in the configuration file only.
    LoggingFileMaxMib,
    /// `logging.files`. Set in the configuration file only.
    LoggingFiles,
}

impl BootstrapExtendedKey {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::ServerGrpcListen => "server.grpc_listen",
            Self::ServerSlowClientTimeoutMs => "server.slow_client_timeout_ms",
            Self::ShutdownReaderDrainMs => "shutdown.reader_drain_ms",
            Self::ShutdownTransportJoinMs => "shutdown.transport_join_ms",
            Self::ShutdownRuntimeTeardownMs => "shutdown.runtime_teardown_ms",
            Self::ShutdownLogJoinMs => "shutdown.log_join_ms",
            Self::StorageCloseTimeLimitMs => "storage.close_time_limit_ms",
            Self::StorageBackupRoot => "storage.backup_root",
            Self::StorageMemoryLimitMib => "storage.memory_limit_mib",
            Self::StorageCacheMib => "storage.cache_mib",
            Self::QueryThreads => "query.threads",
            Self::QueryExtraThreads => "query.extra_threads",
            Self::LoggingFile => "logging.file",
            Self::LoggingFileMaxMib => "logging.file_max_mib",
            Self::LoggingFiles => "logging.files",
        }
    }

    /// Where this key's value is kept: the one map from a shutdown key to its place.
    pub(super) fn slot(self) -> ExtendedSlot {
        match self {
            Self::ServerGrpcListen => ExtendedSlot::GrpcListen,
            Self::ServerSlowClientTimeoutMs => ExtendedSlot::SlowClientTimeout,
            Self::ShutdownReaderDrainMs => ExtendedSlot::Shutdown(0),
            Self::ShutdownTransportJoinMs => ExtendedSlot::Shutdown(1),
            Self::ShutdownRuntimeTeardownMs => ExtendedSlot::Shutdown(2),
            Self::ShutdownLogJoinMs => ExtendedSlot::Shutdown(3),
            Self::StorageCloseTimeLimitMs => ExtendedSlot::CloseTimeLimit,
            Self::StorageBackupRoot => ExtendedSlot::BackupRoot,
            Self::StorageMemoryLimitMib => ExtendedSlot::MemoryLimit,
            Self::StorageCacheMib => ExtendedSlot::Cache,
            Self::QueryThreads => ExtendedSlot::QueryThreads,
            Self::QueryExtraThreads => ExtendedSlot::QueryExtraThreads,
            Self::LoggingFile => ExtendedSlot::LogFile,
            Self::LoggingFileMaxMib => ExtendedSlot::LogFileMaxMib,
            Self::LoggingFiles => ExtendedSlot::LogFiles,
        }
    }
}

/// The storage place of one extended value.
#[derive(Clone, Copy)]
pub(super) enum ExtendedSlot {
    GrpcListen,
    Shutdown(usize),
    CloseTimeLimit,
    BackupRoot,
    SlowClientTimeout,
    QueryThreads,
    QueryExtraThreads,
    MemoryLimit,
    Cache,
    LogFile,
    LogFileMaxMib,
    LogFiles,
}

/// The number of `shutdown.*` keys.
pub(super) const SHUTDOWN_KEY_COUNT: usize = 4;

/// The keys of the `storage` table.
const CLOSE_TIME_LIMIT_LEAF: &str = "close_time_limit_ms";
const BACKUP_ROOT_LEAF: &str = "backup_root";
const MEMORY_LIMIT_LEAF: &str = "memory_limit_mib";
const CACHE_LEAF: &str = "cache_mib";
const MEMORY_LIMIT: Location = (
    BootstrapConfigKey::Root,
    Some(BootstrapExtendedKey::StorageMemoryLimitMib),
);
const CACHE: Location = (
    BootstrapConfigKey::Root,
    Some(BootstrapExtendedKey::StorageCacheMib),
);
/// The range of both memory keys, up to 1 PiB. Which values in it work is checked when the two
/// are known.
pub(super) const MEMORY_MIB_RANGE: std::ops::RangeInclusive<i64> = 1..=1 << 30;
/// The keys of the `query` table that say how many threads statements may use, with their ranges.
const THREADS_LEAF: &str = "threads";
const EXTRA_THREADS_LEAF: &str = "extra_threads";
const THREADS: Location = (
    BootstrapConfigKey::Query,
    Some(BootstrapExtendedKey::QueryThreads),
);
const EXTRA_THREADS: Location = (
    BootstrapConfigKey::Query,
    Some(BootstrapExtendedKey::QueryExtraThreads),
);
const THREADS_RANGE: std::ops::RangeInclusive<i64> = 1..=16;
pub(super) const EXTRA_THREADS_RANGE: std::ops::RangeInclusive<i64> = 0..=1024;
const BACKUP_ROOT: Location = (
    BootstrapConfigKey::Root,
    Some(BootstrapExtendedKey::StorageBackupRoot),
);

/// The keys of the `logging` table that say which file the log goes to and how much is kept.
const LOG_FILE_LEAF: &str = "file";
const LOG_FILE_MAX_LEAF: &str = "file_max_mib";
const LOG_FILES_LEAF: &str = "files";
const LOG_FILE: Location = (
    BootstrapConfigKey::Logging,
    Some(BootstrapExtendedKey::LoggingFile),
);
const LOG_FILE_MAX: Location = (
    BootstrapConfigKey::Logging,
    Some(BootstrapExtendedKey::LoggingFileMaxMib),
);
const LOG_FILES: Location = (
    BootstrapConfigKey::Logging,
    Some(BootstrapExtendedKey::LoggingFiles),
);
const LOG_FILE_MAX_RANGE: std::ops::RangeInclusive<i64> = 1..=4096;
/// The file being written is one of them.
const LOG_FILES_RANGE: std::ops::RangeInclusive<i64> = 2..=1000;

/// The `shutdown` table's keys, in slot order.
const SHUTDOWN_LEAVES: [(&str, BootstrapExtendedKey); SHUTDOWN_KEY_COUNT] = [
    (
        "reader_drain_ms",
        BootstrapExtendedKey::ShutdownReaderDrainMs,
    ),
    (
        "transport_join_ms",
        BootstrapExtendedKey::ShutdownTransportJoinMs,
    ),
    (
        "runtime_teardown_ms",
        BootstrapExtendedKey::ShutdownRuntimeTeardownMs,
    ),
    ("log_join_ms", BootstrapExtendedKey::ShutdownLogJoinMs),
];

/// The one canonical order of the extended values.
pub(super) const EXTENDED_VALUE_KEYS: [BootstrapExtendedKey; 11 + SHUTDOWN_KEY_COUNT] = [
    BootstrapExtendedKey::ServerGrpcListen,
    BootstrapExtendedKey::ShutdownReaderDrainMs,
    BootstrapExtendedKey::ShutdownTransportJoinMs,
    BootstrapExtendedKey::ShutdownRuntimeTeardownMs,
    BootstrapExtendedKey::ShutdownLogJoinMs,
    BootstrapExtendedKey::StorageCloseTimeLimitMs,
    BootstrapExtendedKey::StorageBackupRoot,
    BootstrapExtendedKey::ServerSlowClientTimeoutMs,
    BootstrapExtendedKey::QueryThreads,
    BootstrapExtendedKey::QueryExtraThreads,
    BootstrapExtendedKey::StorageMemoryLimitMib,
    BootstrapExtendedKey::StorageCacheMib,
    BootstrapExtendedKey::LoggingFile,
    BootstrapExtendedKey::LoggingFileMaxMib,
    BootstrapExtendedKey::LoggingFiles,
];

/// A schema location: the nearest [`BootstrapConfigKey`], and the extended key when there is one.
type Location = (BootstrapConfigKey, Option<BootstrapExtendedKey>);

const ROOT: Location = (BootstrapConfigKey::Root, None);
const GRPC_LISTEN: Location = (
    BootstrapConfigKey::Server,
    Some(BootstrapExtendedKey::ServerGrpcListen),
);
const SLOW_CLIENT_TIMEOUT_LEAF: &str = "slow_client_timeout_ms";
const SLOW_CLIENT_TIMEOUT: Location = (
    BootstrapConfigKey::Server,
    Some(BootstrapExtendedKey::ServerSlowClientTimeoutMs),
);

/// The closed bootstrap failure taxonomy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapConfigErrorKind {
    /// The selected text is not valid TOML syntax.
    MalformedSyntax,
    /// A key or table is defined more than once.
    DuplicateKey,
    /// A known key has the wrong TOML scalar/table type.
    InvalidType,
    /// A correctly typed scalar is outside its closed value domain.
    InvalidValue,
    /// A key outside schema v1 is present.
    UnknownKey,
    /// A required schema value is absent.
    MissingRequiredValue,
    /// `config_version` is syntactically valid but unsupported.
    UnsupportedVersion,
    /// Later S3a-f semantic/path validation rejected a decoded candidate.
    SemanticValidation,
}

impl BootstrapConfigErrorKind {
    fn label(self) -> &'static str {
        match self {
            Self::MalformedSyntax => "malformed syntax",
            Self::DuplicateKey => "duplicate key or table",
            Self::InvalidType => "invalid type",
            Self::InvalidValue => "invalid value",
            Self::UnknownKey => "unknown key",
            Self::MissingRequiredValue => "missing required value",
            Self::UnsupportedVersion => "unsupported configuration version",
            Self::SemanticValidation => "semantic validation failure",
        }
    }
}

/// A bounded, redacted bootstrap parsing diagnostic.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct BootstrapConfigError {
    source: BootstrapConfigSource,
    key: BootstrapConfigKey,
    extended_key: Option<BootstrapExtendedKey>,
    kind: BootstrapConfigErrorKind,
}

impl BootstrapConfigError {
    /// The refusal of a configured backup root that is not a usable directory.
    pub(super) fn unusable_backup_root() -> Self {
        Self::at(BACKUP_ROOT, BootstrapConfigErrorKind::SemanticValidation)
    }

    fn selected(key: BootstrapConfigKey, kind: BootstrapConfigErrorKind) -> Self {
        Self {
            source: BootstrapConfigSource::SelectedFile,
            key,
            extended_key: None,
            kind,
        }
    }

    fn at(location: Location, kind: BootstrapConfigErrorKind) -> Self {
        Self {
            extended_key: location.1,
            ..Self::selected(location.0, kind)
        }
    }

    /// The bounded source class.
    pub fn source_class(&self) -> BootstrapConfigSource {
        self.source
    }

    /// The bounded known schema location. For an extended key this is the nearest location this
    /// type names; see [`Self::extended_key`].
    pub fn key(&self) -> BootstrapConfigKey {
        self.key
    }

    /// The extended key that failed, if one did.
    pub fn extended_key(&self) -> Option<BootstrapExtendedKey> {
        self.extended_key
    }

    /// The closed failure kind.
    pub fn kind(&self) -> BootstrapConfigErrorKind {
        self.kind
    }
}

impl fmt::Debug for BootstrapConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BootstrapConfigError")
            .field("source", &self.source)
            .field("key", &self.key)
            .field("extended_key", &self.extended_key)
            .field("kind", &self.kind)
            .finish()
    }
}

impl fmt::Display for BootstrapConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "selected bootstrap configuration has {} at {}",
            self.kind.label(),
            self.extended_key
                .map_or(self.key.label(), BootstrapExtendedKey::label)
        )
    }
}

impl std::error::Error for BootstrapConfigError {}

/// Strictly decode one caller-supplied schema-v1 TOML document into an optional file layer.
pub fn parse_bootstrap_file_layer(
    source: &str,
) -> Result<BootstrapFileLayer, BootstrapConfigError> {
    let table: toml::Table =
        toml::from_str(source).map_err(|error| classify_syntax_error(source, error))?;
    validate_version(&table)?;
    validate_schema(&table)?;

    let ingress: BootstrapIngress = toml::from_str(source).map_err(classify_schema_error)?;
    ingress.into_file_layer()
}

fn classify_syntax_error(source: &str, error: toml::de::Error) -> BootstrapConfigError {
    let message = error.message().to_ascii_lowercase();
    let duplicate = is_definition_collision(&message);
    let location = if duplicate {
        error.span().map_or(ROOT, |span| {
            let duplicate_key = duplicate_location(source, span.start, span.end);
            if message.contains("cannot extend") {
                let collision_key = definition_collision_location(source, span.start, span.end);
                if collision_key == ROOT {
                    duplicate_key
                } else {
                    collision_key
                }
            } else {
                duplicate_key
            }
        })
    } else {
        ROOT
    };
    let kind = if duplicate {
        BootstrapConfigErrorKind::DuplicateKey
    } else {
        BootstrapConfigErrorKind::MalformedSyntax
    };
    drop(error);
    BootstrapConfigError::at(location, kind)
}

fn is_definition_collision(message: &str) -> bool {
    message.contains("duplicate")
        || message.contains("cannot extend value of type inline table with a dotted key")
}

fn duplicate_location(source: &str, span_start: usize, span_end: usize) -> Location {
    let bounded_start = span_start.min(source.len());
    let bounded_end = span_end.min(source.len()).max(bounded_start);
    let Some(original_key) = logical_key_name(&source[bounded_start..bounded_end]) else {
        return ROOT;
    };

    let Some(mut path) = repaired_duplicate_path(source, bounded_start, bounded_end) else {
        return ROOT;
    };
    let Some(last) = path.last_mut() else {
        return ROOT;
    };
    *last = original_key;
    bounded_location(&path)
}

fn logical_key_name(source: &str) -> Option<String> {
    let table: toml::Table = toml::from_str(&format!("{source} = 0")).ok()?;
    if table.len() != 1 {
        return None;
    }
    table.into_iter().next().map(|(key, _)| key)
}

fn definition_collision_location(source: &str, span_start: usize, span_end: usize) -> Location {
    let line_start = source[..span_start.min(source.len())]
        .rfind('\n')
        .map_or(0, |index| index + 1);
    let line_end = source[span_end.min(source.len())..]
        .find('\n')
        .map_or(source.len(), |index| span_end.min(source.len()) + index);
    let line = &source[line_start..line_end];
    let expression = unquoted_equals(line)
        .map_or(&source[line_start..span_end.min(source.len())], |equals| {
            &line[..equals]
        });
    let Some(mut path) = logical_path_from_key_expression(expression) else {
        return ROOT;
    };
    if let Some(mut active) = active_table_path(&source[..line_start]) {
        active.append(&mut path);
        path = active;
    }
    bounded_location(&path)
}

fn unquoted_equals(line: &str) -> Option<usize> {
    let mut quote = None;
    let mut escaped = false;
    for (index, character) in line.char_indices() {
        match quote {
            Some('"') if escaped => escaped = false,
            Some('"') if character == '\\' => escaped = true,
            Some(active) if character == active => quote = None,
            Some(_) => {}
            None if matches!(character, '"' | '\'') => quote = Some(character),
            None if character == '=' => return Some(index),
            None => {}
        }
    }
    None
}

fn logical_path_from_key_expression(expression: &str) -> Option<Vec<String>> {
    let table: toml::Table = toml::from_str(&format!("{expression} = 0")).ok()?;
    single_table_path(&table)
}

fn single_table_path(table: &toml::Table) -> Option<Vec<String>> {
    let mut path = Vec::new();
    let mut current = table;
    loop {
        let mut entries = current.iter();
        let (key, value) = entries.next()?;
        if entries.next().is_some() {
            return None;
        }
        path.push(key.clone());
        let Some(next) = value.as_table() else {
            return Some(path);
        };
        if next.is_empty() {
            return Some(path);
        }
        current = next;
    }
}

fn active_table_path(prefix: &str) -> Option<Vec<String>> {
    let mut ordinal = 0_u64;
    loop {
        let probe = format!("__grax_s3ae_active_probe_{ordinal:x}");
        let document = format!("{prefix}\n{probe} = 0\n");
        match toml::from_str::<toml::Table>(&document) {
            Ok(table) => {
                let mut paths = Vec::new();
                collect_value_paths(
                    &toml::Value::Table(table),
                    &probe,
                    &mut Vec::new(),
                    &mut paths,
                );
                if paths.len() == 1 {
                    let mut path = paths.pop()?;
                    path.pop();
                    return Some(path);
                }
            }
            Err(error) if duplicate_error_is_probe_collision(&document, &error, &probe) => {}
            Err(_) => return None,
        }
        ordinal = ordinal
            .checked_add(1)
            .expect("finite TOML source cannot contain every u64 probe");
    }
}

fn repaired_duplicate_path(
    source: &str,
    span_start: usize,
    _span_end: usize,
) -> Option<Vec<String>> {
    let mut ordinal = 0_u64;
    loop {
        let probe = format!("__grax_s3ae_duplicate_probe_{ordinal:x}");
        let repaired = duplicate_prefix_document(source, span_start, &probe);
        match toml::from_str::<toml::Table>(&repaired) {
            Ok(table) => {
                let mut paths = Vec::new();
                collect_value_paths(
                    &toml::Value::Table(table),
                    &probe,
                    &mut Vec::new(),
                    &mut paths,
                );
                if paths.len() == 1 {
                    return paths.pop();
                }
            }
            Err(error) if duplicate_error_is_probe_collision(&repaired, &error, &probe) => {}
            Err(_) => return None,
        }
        ordinal = ordinal
            .checked_add(1)
            .expect("finite TOML source cannot contain every u64 probe");
    }
}

fn duplicate_prefix_document(source: &str, span_start: usize, probe: &str) -> String {
    let prefix = &source[..span_start];
    let line_start = prefix.rfind('\n').map_or(0, |index| index + 1);
    let current_line = prefix[line_start..].trim_start();
    let mut repaired = String::with_capacity(prefix.len() + probe.len() + 16);
    repaired.push_str(prefix);
    repaired.push_str(probe);
    if current_line.starts_with("[[") {
        repaired.push_str("]]\n");
    } else if current_line.starts_with('[') {
        repaired.push_str("]\n");
    } else {
        repaired.push_str(" = 0");
        for delimiter in unclosed_value_delimiters(prefix).into_iter().rev() {
            match delimiter {
                b'{' => repaired.push_str(" }"),
                b'[' => repaired.push_str(" ]"),
                _ => unreachable!("only value delimiters are retained"),
            }
        }
        repaired.push('\n');
    }
    repaired
}

fn unclosed_value_delimiters(source: &str) -> Vec<u8> {
    #[derive(Clone, Copy)]
    enum State {
        Normal,
        Comment,
        Basic,
        Literal,
        MultiBasic,
        MultiLiteral,
    }

    let bytes = source.as_bytes();
    let mut state = State::Normal;
    let mut open = Vec::new();
    let mut index = 0_usize;
    while index < bytes.len() {
        match state {
            State::Normal => match bytes[index] {
                b'#' => state = State::Comment,
                b'"' if bytes.get(index..index + 3) == Some(b"\"\"\"") => {
                    state = State::MultiBasic;
                    index += 2;
                }
                b'\'' if bytes.get(index..index + 3) == Some(b"'''") => {
                    state = State::MultiLiteral;
                    index += 2;
                }
                b'"' => state = State::Basic,
                b'\'' => state = State::Literal,
                b'{' | b'[' => open.push(bytes[index]),
                b'}' if open.last() == Some(&b'{') => {
                    open.pop();
                }
                b']' if open.last() == Some(&b'[') => {
                    open.pop();
                }
                _ => {}
            },
            State::Comment => {
                if bytes[index] == b'\n' {
                    state = State::Normal;
                }
            }
            State::Basic => match bytes[index] {
                b'\\' => index += usize::from(index + 1 < bytes.len()),
                b'"' => state = State::Normal,
                _ => {}
            },
            State::Literal => {
                if bytes[index] == b'\'' {
                    state = State::Normal;
                }
            }
            State::MultiBasic => {
                if bytes.get(index..index + 3) == Some(b"\"\"\"") {
                    state = State::Normal;
                    index += 2;
                } else if bytes[index] == b'\\' {
                    index += usize::from(index + 1 < bytes.len());
                }
            }
            State::MultiLiteral => {
                if bytes.get(index..index + 3) == Some(b"'''") {
                    state = State::Normal;
                    index += 2;
                }
            }
        }
        index += 1;
    }
    open
}

fn duplicate_error_is_probe_collision(source: &str, error: &toml::de::Error, probe: &str) -> bool {
    if !is_definition_collision(&error.message().to_ascii_lowercase()) {
        return false;
    }
    error
        .span()
        .and_then(|span| source.get(span))
        .and_then(logical_key_name)
        .is_some_and(|key| key == probe)
}

fn collect_value_paths(
    value: &toml::Value,
    needle: &str,
    prefix: &mut Vec<String>,
    found: &mut Vec<Vec<String>>,
) {
    match value {
        toml::Value::Table(table) => {
            for (key, value) in table {
                prefix.push(key.clone());
                if key == needle {
                    found.push(prefix.clone());
                }
                collect_value_paths(value, needle, prefix, found);
                prefix.pop();
            }
        }
        toml::Value::Array(values) => {
            for value in values {
                collect_value_paths(value, needle, prefix, found);
            }
        }
        _ => {}
    }
}

fn bounded_location(path: &[String]) -> Location {
    let key = match path {
        [root] if root == "config_version" => BootstrapConfigKey::ConfigVersion,
        [root, leaf, ..] if root == "server" && leaf == "listen" => {
            BootstrapConfigKey::ServerListen
        }
        [root, leaf, ..] if root == "server" && leaf == "grpc_listen" => return GRPC_LISTEN,
        [root, leaf, ..] if root == "server" && leaf == SLOW_CLIENT_TIMEOUT_LEAF => {
            return SLOW_CLIENT_TIMEOUT;
        }
        [root, leaf, ..] if root == "shutdown" => {
            let extended = SHUTDOWN_LEAVES
                .iter()
                .find(|(name, _)| name == leaf)
                .map(|(_, key)| *key);
            return (BootstrapConfigKey::Root, extended);
        }
        [root, leaf, ..] if root == "storage" && leaf == CLOSE_TIME_LIMIT_LEAF => {
            return (
                BootstrapConfigKey::Root,
                Some(BootstrapExtendedKey::StorageCloseTimeLimitMs),
            );
        }
        [root, leaf, ..] if root == "storage" && leaf == BACKUP_ROOT_LEAF => return BACKUP_ROOT,
        [root, leaf, ..] if root == "storage" && leaf == MEMORY_LIMIT_LEAF => return MEMORY_LIMIT,
        [root, leaf, ..] if root == "storage" && leaf == CACHE_LEAF => return CACHE,
        [root, leaf, ..] if root == "logging" && leaf == LOG_FILE_LEAF => return LOG_FILE,
        [root, leaf, ..] if root == "logging" && leaf == LOG_FILE_MAX_LEAF => return LOG_FILE_MAX,
        [root, leaf, ..] if root == "logging" && leaf == LOG_FILES_LEAF => return LOG_FILES,
        [root, leaf, ..] if root == "database" && leaf == "path" => {
            BootstrapConfigKey::DatabasePath
        }
        [root, leaf, ..] if root == "logging" && leaf == "filter" => {
            BootstrapConfigKey::LoggingFilter
        }
        [root, leaf, ..] if root == "logging" && leaf == "format" => {
            BootstrapConfigKey::LoggingFormat
        }
        [root, leaf, ..] if root == "logging" && leaf == "destination" => {
            BootstrapConfigKey::LoggingDestination
        }
        [root, leaf, ..] if root == "query" && leaf == "default_deadline_ms" => {
            BootstrapConfigKey::QueryDefaultDeadlineMs
        }
        [root, leaf, ..] if root == "query" && leaf == "max_deadline_ms" => {
            BootstrapConfigKey::QueryMaxDeadlineMs
        }
        [root, leaf, ..] if root == "query" && leaf == THREADS_LEAF => return THREADS,
        [root, leaf, ..] if root == "query" && leaf == EXTRA_THREADS_LEAF => return EXTRA_THREADS,
        [root, ..] if root == "server" => BootstrapConfigKey::Server,
        [root, ..] if root == "database" => BootstrapConfigKey::Database,
        [root, ..] if root == "logging" => BootstrapConfigKey::Logging,
        [root, ..] if root == "query" => BootstrapConfigKey::Query,
        _ => BootstrapConfigKey::Root,
    };
    (key, None)
}

fn validate_version(table: &toml::Table) -> Result<(), BootstrapConfigError> {
    let Some(value) = table.get("config_version") else {
        return Err(BootstrapConfigError::selected(
            BootstrapConfigKey::ConfigVersion,
            BootstrapConfigErrorKind::MissingRequiredValue,
        ));
    };
    let Some(version) = value.as_integer() else {
        return Err(BootstrapConfigError::selected(
            BootstrapConfigKey::ConfigVersion,
            BootstrapConfigErrorKind::InvalidType,
        ));
    };
    if version != 1 {
        return Err(BootstrapConfigError::selected(
            BootstrapConfigKey::ConfigVersion,
            BootstrapConfigErrorKind::UnsupportedVersion,
        ));
    }
    Ok(())
}

/// The keys each table of the file may hold; `shutdown`'s are `SHUTDOWN_LEAVES`.
const ROOT_KEYS: [&str; 7] = [
    "config_version",
    "server",
    "database",
    "logging",
    "query",
    "shutdown",
    "storage",
];
const SERVER_KEYS: [&str; 3] = ["listen", "grpc_listen", SLOW_CLIENT_TIMEOUT_LEAF];
const DATABASE_KEYS: [&str; 1] = ["path"];
const LOGGING_KEYS: [&str; 6] = [
    "filter",
    "format",
    "destination",
    LOG_FILE_LEAF,
    LOG_FILE_MAX_LEAF,
    LOG_FILES_LEAF,
];
const QUERY_KEYS: [&str; 4] = [
    "default_deadline_ms",
    "max_deadline_ms",
    THREADS_LEAF,
    EXTRA_THREADS_LEAF,
];
const STORAGE_KEYS: [&str; 4] = [
    CLOSE_TIME_LIMIT_LEAF,
    BACKUP_ROOT_LEAF,
    MEMORY_LIMIT_LEAF,
    CACHE_LEAF,
];

/// Every key a table of the file may hold.
pub(super) fn table_keys() -> Vec<&'static str> {
    [
        &ROOT_KEYS[..],
        &SERVER_KEYS,
        &DATABASE_KEYS,
        &LOGGING_KEYS,
        &QUERY_KEYS,
        &SHUTDOWN_LEAVES.map(|(name, _)| name),
        &STORAGE_KEYS,
    ]
    .concat()
}

fn validate_schema(table: &toml::Table) -> Result<(), BootstrapConfigError> {
    validate_known_keys(table, &ROOT_KEYS, BootstrapConfigKey::Root)?;

    let server = optional_table(table, "server", BootstrapConfigKey::Server)?;
    let database = optional_table(table, "database", BootstrapConfigKey::Database)?;
    let logging = optional_table(table, "logging", BootstrapConfigKey::Logging)?;
    let query = optional_table(table, "query", BootstrapConfigKey::Query)?;
    let shutdown = optional_table(table, "shutdown", BootstrapConfigKey::Root)?;
    let storage = optional_table(table, "storage", BootstrapConfigKey::Root)?;

    if let Some(server) = server {
        validate_known_keys(server, &SERVER_KEYS, BootstrapConfigKey::Server)?;
        if let Some(listen) = optional_string(server, "listen", BootstrapConfigKey::ServerListen)? {
            listen.parse::<SocketAddr>().map_err(|_| {
                BootstrapConfigError::selected(
                    BootstrapConfigKey::ServerListen,
                    BootstrapConfigErrorKind::InvalidValue,
                )
            })?;
        }
        if let Some(value) = server.get("grpc_listen") {
            let text = value.as_str().ok_or_else(|| {
                BootstrapConfigError::at(GRPC_LISTEN, BootstrapConfigErrorKind::InvalidType)
            })?;
            parse_grpc_listen(text)?;
        }
        validate_optional_u64(server, SLOW_CLIENT_TIMEOUT_LEAF, SLOW_CLIENT_TIMEOUT)?;
    }

    if let Some(database) = database {
        validate_known_keys(database, &DATABASE_KEYS, BootstrapConfigKey::Database)?;
        optional_string(database, "path", BootstrapConfigKey::DatabasePath)?;
    }

    if let Some(logging) = logging {
        validate_known_keys(logging, &LOGGING_KEYS, BootstrapConfigKey::Logging)?;
        if let Some(filter) = optional_string(logging, "filter", BootstrapConfigKey::LoggingFilter)?
        {
            BootstrapLogging::new(
                filter,
                BootstrapLogFormat::Compact,
                BootstrapLogDestination::Stderr,
            )
            .to_tracing_config()
            .map_err(|_| {
                BootstrapConfigError::selected(
                    BootstrapConfigKey::LoggingFilter,
                    BootstrapConfigErrorKind::InvalidValue,
                )
            })?;
        }
        validate_closed_string(
            logging,
            "format",
            BootstrapConfigKey::LoggingFormat,
            &["compact", "json"],
        )?;
        validate_closed_string(
            logging,
            "destination",
            BootstrapConfigKey::LoggingDestination,
            &["stderr", "stdout", "file"],
        )?;
        if logging
            .get(LOG_FILE_LEAF)
            .is_some_and(|file| file.as_str().is_none())
        {
            return Err(BootstrapConfigError::at(
                LOG_FILE,
                BootstrapConfigErrorKind::InvalidType,
            ));
        }
        validate_optional_within(logging, LOG_FILE_MAX_LEAF, LOG_FILE_MAX, LOG_FILE_MAX_RANGE)?;
        validate_optional_within(logging, LOG_FILES_LEAF, LOG_FILES, LOG_FILES_RANGE)?;
    }

    if let Some(query) = query {
        validate_known_keys(query, &QUERY_KEYS, BootstrapConfigKey::Query)?;
        validate_optional_u64(
            query,
            "default_deadline_ms",
            (BootstrapConfigKey::QueryDefaultDeadlineMs, None),
        )?;
        validate_optional_u64(
            query,
            "max_deadline_ms",
            (BootstrapConfigKey::QueryMaxDeadlineMs, None),
        )?;
        validate_optional_within(query, THREADS_LEAF, THREADS, THREADS_RANGE)?;
        validate_optional_within(
            query,
            EXTRA_THREADS_LEAF,
            EXTRA_THREADS,
            EXTRA_THREADS_RANGE,
        )?;
    }

    if let Some(shutdown) = shutdown {
        validate_known_keys(
            shutdown,
            &SHUTDOWN_LEAVES.map(|(name, _)| name),
            BootstrapConfigKey::Root,
        )?;
        for (name, key) in SHUTDOWN_LEAVES {
            validate_optional_u64(shutdown, name, (BootstrapConfigKey::Root, Some(key)))?;
        }
    }

    if let Some(storage) = storage {
        validate_known_keys(storage, &STORAGE_KEYS, BootstrapConfigKey::Root)?;
        if storage
            .get(BACKUP_ROOT_LEAF)
            .is_some_and(|value| !value.is_str())
        {
            return Err(BootstrapConfigError::at(
                BACKUP_ROOT,
                BootstrapConfigErrorKind::InvalidType,
            ));
        }
        validate_optional_u64(
            storage,
            CLOSE_TIME_LIMIT_LEAF,
            (
                BootstrapConfigKey::Root,
                Some(BootstrapExtendedKey::StorageCloseTimeLimitMs),
            ),
        )?;
        validate_optional_within(storage, MEMORY_LIMIT_LEAF, MEMORY_LIMIT, MEMORY_MIB_RANGE)?;
        validate_optional_within(storage, CACHE_LEAF, CACHE, MEMORY_MIB_RANGE)?;
    }

    Ok(())
}

fn parse_grpc_listen(text: &str) -> Result<SocketAddr, BootstrapConfigError> {
    text.parse()
        .map_err(|_| BootstrapConfigError::at(GRPC_LISTEN, BootstrapConfigErrorKind::InvalidValue))
}

fn validate_known_keys(
    table: &toml::Table,
    allowed: &[&str],
    location: BootstrapConfigKey,
) -> Result<(), BootstrapConfigError> {
    if table.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(BootstrapConfigError::selected(
            location,
            BootstrapConfigErrorKind::UnknownKey,
        ));
    }
    Ok(())
}

fn optional_table<'a>(
    table: &'a toml::Table,
    name: &str,
    key: BootstrapConfigKey,
) -> Result<Option<&'a toml::Table>, BootstrapConfigError> {
    table
        .get(name)
        .map(|value| {
            value.as_table().ok_or_else(|| {
                BootstrapConfigError::selected(key, BootstrapConfigErrorKind::InvalidType)
            })
        })
        .transpose()
}

fn optional_string<'a>(
    table: &'a toml::Table,
    name: &str,
    key: BootstrapConfigKey,
) -> Result<Option<&'a str>, BootstrapConfigError> {
    table
        .get(name)
        .map(|value| {
            value.as_str().ok_or_else(|| {
                BootstrapConfigError::selected(key, BootstrapConfigErrorKind::InvalidType)
            })
        })
        .transpose()
}

fn validate_closed_string(
    table: &toml::Table,
    name: &str,
    key: BootstrapConfigKey,
    allowed: &[&str],
) -> Result<(), BootstrapConfigError> {
    let Some(value) = optional_string(table, name, key)? else {
        return Ok(());
    };
    if !allowed.contains(&value) {
        return Err(BootstrapConfigError::selected(
            key,
            BootstrapConfigErrorKind::InvalidValue,
        ));
    }
    Ok(())
}

fn validate_optional_u64(
    table: &toml::Table,
    name: &str,
    location: Location,
) -> Result<(), BootstrapConfigError> {
    let Some(value) = table.get(name) else {
        return Ok(());
    };
    let Some(value) = value.as_integer() else {
        return Err(BootstrapConfigError::at(
            location,
            BootstrapConfigErrorKind::InvalidType,
        ));
    };
    u64::try_from(value)
        .map_err(|_| BootstrapConfigError::at(location, BootstrapConfigErrorKind::InvalidValue))?;
    Ok(())
}

/// As [`validate_optional_u64`], for a value with a closed range.
fn validate_optional_within(
    table: &toml::Table,
    name: &str,
    location: Location,
    range: std::ops::RangeInclusive<i64>,
) -> Result<(), BootstrapConfigError> {
    validate_optional_u64(table, name, location)?;
    match table.get(name).and_then(toml::Value::as_integer) {
        Some(value) if !range.contains(&value) => Err(BootstrapConfigError::at(
            location,
            BootstrapConfigErrorKind::InvalidValue,
        )),
        _ => Ok(()),
    }
}

fn classify_schema_error(error: toml::de::Error) -> BootstrapConfigError {
    let kind = if error
        .message()
        .to_ascii_lowercase()
        .contains("unknown field")
    {
        BootstrapConfigErrorKind::UnknownKey
    } else {
        BootstrapConfigErrorKind::InvalidType
    };
    drop(error);
    BootstrapConfigError::selected(BootstrapConfigKey::Root, kind)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BootstrapIngress {
    config_version: i64,
    server: Option<ServerIngress>,
    database: Option<DatabaseIngress>,
    logging: Option<LoggingIngress>,
    query: Option<QueryIngress>,
    shutdown: Option<ShutdownIngress>,
    storage: Option<StorageIngress>,
}

impl BootstrapIngress {
    fn into_file_layer(self) -> Result<BootstrapFileLayer, BootstrapConfigError> {
        debug_assert_eq!(self.config_version, 1);

        let (listen, grpc_listen, slow_client_timeout_ms) =
            self.server.map_or((None, None, None), |server| {
                (
                    server.listen,
                    server.grpc_listen,
                    server.slow_client_timeout_ms,
                )
            });
        let grpc_listen = grpc_listen
            .map(|text| parse_grpc_listen(&text))
            .transpose()?;
        let listen = listen
            .map(|listen| {
                listen.parse::<SocketAddr>().map_err(|_| {
                    BootstrapConfigError::selected(
                        BootstrapConfigKey::ServerListen,
                        BootstrapConfigErrorKind::InvalidValue,
                    )
                })
            })
            .transpose()?;
        let database_path = self
            .database
            .and_then(|database| database.path)
            .map(PathBuf::from);
        let logging = self.logging.unwrap_or_default();
        let query = self.query.unwrap_or_default();
        let shutdown = self.shutdown.unwrap_or_default();
        let storage = self.storage.unwrap_or_default();

        Ok(BootstrapFileLayer::new(
            BootstrapSchemaVersion::V1,
            BootstrapServerLayer::new(listen)
                .with_grpc_listen(grpc_listen)
                .with_slow_client_timeout_ms(slow_client_timeout_ms),
            BootstrapDatabaseLayer::new(database_path),
            BootstrapLoggingLayer::new(
                logging.filter,
                logging.format.map(Into::into),
                logging.destination.map(Into::into),
            )
            .with_file(logging.file.map(PathBuf::from))
            .with_file_max_mib(logging.file_max_mib)
            .with_files(logging.files),
            BootstrapQueryLayer::new(query.default_deadline_ms, query.max_deadline_ms)
                .with_threads(query.threads)
                .with_extra_threads(query.extra_threads),
        )
        .with_shutdown(
            BootstrapShutdownLayer::default()
                .with_reader_drain_ms(shutdown.reader_drain_ms)
                .with_transport_join_ms(shutdown.transport_join_ms)
                .with_runtime_teardown_ms(shutdown.runtime_teardown_ms)
                .with_log_join_ms(shutdown.log_join_ms),
        )
        .with_storage(
            BootstrapStorageLayer::default()
                .with_close_time_limit_ms(storage.close_time_limit_ms)
                .with_backup_root(storage.backup_root.map(PathBuf::from))
                .with_memory_limit_mib(storage.memory_limit_mib)
                .with_cache_mib(storage.cache_mib),
        ))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerIngress {
    listen: Option<String>,
    grpc_listen: Option<String>,
    slow_client_timeout_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DatabaseIngress {
    path: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct LoggingIngress {
    filter: Option<String>,
    format: Option<LogFormatIngress>,
    destination: Option<LogDestinationIngress>,
    file: Option<String>,
    file_max_mib: Option<u64>,
    files: Option<u64>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum LogFormatIngress {
    Compact,
    Json,
}

impl From<LogFormatIngress> for BootstrapLogFormat {
    fn from(value: LogFormatIngress) -> Self {
        match value {
            LogFormatIngress::Compact => Self::Compact,
            LogFormatIngress::Json => Self::Json,
        }
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum LogDestinationIngress {
    Stderr,
    Stdout,
    File,
}

impl From<LogDestinationIngress> for BootstrapLogDestination {
    fn from(value: LogDestinationIngress) -> Self {
        match value {
            LogDestinationIngress::Stderr => Self::Stderr,
            LogDestinationIngress::Stdout => Self::Stdout,
            LogDestinationIngress::File => Self::File,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ShutdownIngress {
    reader_drain_ms: Option<u64>,
    transport_join_ms: Option<u64>,
    runtime_teardown_ms: Option<u64>,
    log_join_ms: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StorageIngress {
    close_time_limit_ms: Option<u64>,
    backup_root: Option<String>,
    memory_limit_mib: Option<u64>,
    cache_mib: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryIngress {
    default_deadline_ms: Option<u64>,
    max_deadline_ms: Option<u64>,
    threads: Option<u64>,
    extra_threads: Option<u64>,
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::path::Path;

    use super::*;

    #[test]
    fn s3a_e_parser_malformed_diagnostic_is_bounded_and_redacted() {
        let secret_path = "/private/s3a-e/config.toml";
        let secret_value = "s3a_e_secret_filter";
        let error = parse_bootstrap_file_layer(&format!(
            "config_version = 1\n[logging]\nfilter = \"{secret_value}\n# {secret_path}\n"
        ))
        .unwrap_err();

        assert_eq!(error.source_class(), BootstrapConfigSource::SelectedFile);
        assert_eq!(error.key(), BootstrapConfigKey::Root);
        assert_eq!(error.kind(), BootstrapConfigErrorKind::MalformedSyntax);
        assert!(error.source().is_none());
        for rendered in [error.to_string(), format!("{error:?}")] {
            assert!(rendered.len() < 256);
            assert!(!rendered.contains(secret_path));
            assert!(!rendered.contains(secret_value));
        }
    }

    #[test]
    fn s3a_e_parser_unsupported_version_is_distinct_and_redacted() {
        let error = parse_bootstrap_file_layer(
            "config_version = 987654321\nunknown_secret = \"s3a_e_private_value\"\n",
        )
        .unwrap_err();
        assert_eq!(error.key(), BootstrapConfigKey::ConfigVersion);
        assert_eq!(error.kind(), BootstrapConfigErrorKind::UnsupportedVersion);
        assert!(!error.to_string().contains("987654321"));
        assert!(!format!("{error:?}").contains("s3a_e_private_value"));
    }

    #[test]
    fn s3a_e_parser_decodes_the_complete_non_default_schema() {
        let layer = parse_bootstrap_file_layer(
            r#"
config_version = 1

[server]
listen = "127.0.0.1:8181"

[database]
path = "./data/full-sentinel.db"

[logging]
filter = "grax_server=trace"
format = "json"
destination = "stdout"

[query]
default_deadline_ms = 1234
max_deadline_ms = 5678
"#,
        )
        .unwrap();

        assert_eq!(layer.config_version(), BootstrapSchemaVersion::V1);
        assert_eq!(layer.server().listen(), Some(([127, 0, 0, 1], 8181).into()));
        assert_eq!(
            layer.database().path(),
            Some(Path::new("./data/full-sentinel.db"))
        );
        assert_eq!(layer.logging().filter(), Some("grax_server=trace"));
        assert_eq!(layer.logging().format(), Some(BootstrapLogFormat::Json));
        assert_eq!(
            layer.logging().destination(),
            Some(BootstrapLogDestination::Stdout)
        );
        assert_eq!(layer.query().default_deadline_ms(), Some(1234));
        assert_eq!(layer.query().max_deadline_ms(), Some(5678));
    }

    #[test]
    fn s3a_e_parser_decodes_the_canonical_example_without_query_values() {
        let layer = parse_bootstrap_file_layer(
            r#"
config_version = 1

[server]
listen = "127.0.0.1:7474"

[database]
path = "./data/example.db"

[logging]
filter = "info"
format = "compact"
destination = "stderr"
"#,
        )
        .unwrap();

        assert_eq!(
            layer.database().path(),
            Some(Path::new("./data/example.db"))
        );
        assert_eq!(layer.query().default_deadline_ms(), None);
        assert_eq!(layer.query().max_deadline_ms(), None);
    }

    #[test]
    fn s3a_e_parser_preserves_absence_in_a_version_only_layer() {
        let layer = parse_bootstrap_file_layer("config_version = 1\n").unwrap();
        assert_eq!(layer.server().listen(), None);
        assert_eq!(layer.database().path(), None);
        assert_eq!(layer.logging().filter(), None);
        assert_eq!(layer.logging().format(), None);
        assert_eq!(layer.logging().destination(), None);
        assert_eq!(layer.query().default_deadline_ms(), None);
        assert_eq!(layer.query().max_deadline_ms(), None);
    }

    fn assert_error(
        source: &str,
        expected_key: BootstrapConfigKey,
        expected_kind: BootstrapConfigErrorKind,
    ) {
        let error = parse_bootstrap_file_layer(source).unwrap_err();
        assert_eq!(error.source_class(), BootstrapConfigSource::SelectedFile);
        assert_eq!(error.key(), expected_key, "source: {source:?}");
        assert_eq!(error.kind(), expected_kind, "source: {source:?}");
        assert!(error.source().is_none());
        for rendered in [error.to_string(), format!("{error:?}")] {
            assert!(rendered.len() < 256);
            assert!(!rendered.contains("s3a_e_secret"));
        }
    }

    #[test]
    fn s3a_e_parser_classifies_duplicate_keys_and_tables() {
        for (source, key) in [
            (
                "config_version = 1\nconfig_version = 1\n# s3a_e_secret\n",
                BootstrapConfigKey::ConfigVersion,
            ),
            (
                "config_version = 1\n[server]\n[server]\n# s3a_e_secret\n",
                BootstrapConfigKey::Server,
            ),
            (
                "config_version = 1\n[server]\nlisten = \"127.0.0.1:1\"\nlisten = \
                 \"127.0.0.1:2\"\n# s3a_e_secret\n",
                BootstrapConfigKey::ServerListen,
            ),
            (
                "config_version = 1\n[database]\npath = \"a\"\npath = \"b\"\n# s3a_e_secret\n",
                BootstrapConfigKey::DatabasePath,
            ),
            (
                "config_version = 1\n[logging]\nfilter = \"info\"\nfilter = \"debug\"\n# \
                 s3a_e_secret\n",
                BootstrapConfigKey::LoggingFilter,
            ),
            (
                "config_version = 1\n[query]\ndefault_deadline_ms = 1\ndefault_deadline_ms = \
                 2\n# s3a_e_secret\n",
                BootstrapConfigKey::QueryDefaultDeadlineMs,
            ),
            (
                "\"config_version\" = 1\n\"config_version\" = 1\n# s3a_e_secret\n",
                BootstrapConfigKey::ConfigVersion,
            ),
            (
                "config_version = 1\nserver.listen = \"127.0.0.1:1\"\nserver.listen = \
                 \"127.0.0.1:2\"\n# s3a_e_secret\n",
                BootstrapConfigKey::ServerListen,
            ),
            (
                "config_version = 1\nconfig_version_extra = 1\nconfig_version_extra = 2\n# \
                 s3a_e_secret\n",
                BootstrapConfigKey::Root,
            ),
            (
                "config_version = 1\n[server]\nnoise = [\n  [1],\n  [2],\n]\nlisten = \
                 \"127.0.0.1:1\"\nlisten = \"127.0.0.1:2\"\n# s3a_e_secret\n",
                BootstrapConfigKey::ServerListen,
            ),
            (
                "config_version = 1\n[logging]\nnoise = \"\"\"\n[query]\ns3a_e_secret\n\"\"\"\n\
                 filter = \"info\"\nfilter = \"debug\"\n",
                BootstrapConfigKey::LoggingFilter,
            ),
            (
                "config_version = 1\nlogging = { filter = \"info\", filter = \"debug\" }\n# \
                 s3a_e_secret\n",
                BootstrapConfigKey::LoggingFilter,
            ),
            (
                "config_version = 1\nlogging = { filter = \"info\", filter = \"debug\", \
                 destination = \"stderr\", destination = \"stdout\" }\n# s3a_e_secret\n",
                BootstrapConfigKey::LoggingFilter,
            ),
            (
                "config_version = 1\nlogging = {\n  filter = \"info\",\n  filter = \"debug\",\n}\n# \
                 s3a_e_secret\n",
                BootstrapConfigKey::LoggingFilter,
            ),
            (
                "config_version = 1\nlogging = {\n  filter = \"info\",\n  filter = \"debug\",\n  \
                 destination = \"stderr\",\n  destination = \"stdout\",\n}\n# s3a_e_secret\n",
                BootstrapConfigKey::LoggingFilter,
            ),
            (
                "config_version = 1\nlogging = {\n  nested = {\n    filter = \"info\",\n    filter \
                 = \"debug\",\n  },\n}\n# s3a_e_secret\n",
                BootstrapConfigKey::Logging,
            ),
            (
                "config_version = 1\nlogging = {\n  nested = {\n    filter = \"info\",\n    filter \
                 = \"debug\",\n    destination = \"stderr\",\n    destination = \"stdout\",\n  },\n\
                 }\n# s3a_e_secret\n",
                BootstrapConfigKey::Logging,
            ),
            (
                "config_version = 1\nlogging = [{ filter = \"info\", filter = \"debug\" }]\n# \
                 s3a_e_secret\n",
                BootstrapConfigKey::LoggingFilter,
            ),
            (
                "config_version = 1\nlogging = [{ nested = [{ filter = \"info\", filter = \
                 \"debug\" }] }]\n# s3a_e_secret\n",
                BootstrapConfigKey::Logging,
            ),
            (
                "config_version = 1\n\"__grax_s3ae_duplicate_probe_\\u0030\" = 0\n[server]\n\
                 \"__grax_s3ae_duplicate_probe_\\u0031\" = 1\nlisten = \
                 \"127.0.0.1:1\"\nlisten = \"127.0.0.1:2\"\n# s3a_e_secret\n",
                BootstrapConfigKey::ServerListen,
            ),
            (
                "config_version = 1\n[server]\nlisten = \"127.0.0.1:1\"\nlisten = \
                 \"127.0.0.1:2\"\n[logging]\nfilter = \"info\"\nfilter = \"debug\"\n",
                BootstrapConfigKey::ServerListen,
            ),
            (
                "config_version = 1\n[server]\nlisten = \"127.0.0.1:1\"\nlisten = \
                 \"127.0.0.1:2\"\n[logging]\nfilter = \"s3a_e_secret\n",
                BootstrapConfigKey::ServerListen,
            ),
        ] {
            assert_error(source, key, BootstrapConfigErrorKind::DuplicateKey);
        }

        assert_error(
            "config_version = 1\nlogging = { filter = \"info\" }\nlogging.destination = \
             \"stderr\"\n# s3a_e_secret\n",
            BootstrapConfigKey::LoggingDestination,
            BootstrapConfigErrorKind::DuplicateKey,
        );
    }

    #[test]
    fn s3a_e_parser_classifies_version_failures_before_schema_failures() {
        for (source, kind) in [
            (
                "unknown_secret = \"s3a_e_secret\"\n",
                BootstrapConfigErrorKind::MissingRequiredValue,
            ),
            (
                "config_version = \"s3a_e_secret\"\nunknown_secret = true\n",
                BootstrapConfigErrorKind::InvalidType,
            ),
            (
                "config_version = 2\nunknown_secret = \"s3a_e_secret\"\n",
                BootstrapConfigErrorKind::UnsupportedVersion,
            ),
        ] {
            assert_error(source, BootstrapConfigKey::ConfigVersion, kind);
        }

        assert_error(
            "config_version = 2\n[logging]\nfilter = \"s3a_e_secret\n",
            BootstrapConfigKey::Root,
            BootstrapConfigErrorKind::MalformedSyntax,
        );
        assert_error(
            "config_version = 1\ndatabase = 7\n[server]\ns3a_e_secret = true\n",
            BootstrapConfigKey::Database,
            BootstrapConfigErrorKind::InvalidType,
        );
    }

    #[test]
    fn s3a_e_parser_rejects_unknown_keys_at_every_nesting_level() {
        for (source, key) in [
            (
                "config_version = 1\ns3a_e_secret = true\n",
                BootstrapConfigKey::Root,
            ),
            (
                "config_version = 1\n[server]\ns3a_e_secret = true\n",
                BootstrapConfigKey::Server,
            ),
            (
                "config_version = 1\n[database]\ns3a_e_secret = true\n",
                BootstrapConfigKey::Database,
            ),
            (
                "config_version = 1\n[logging]\ns3a_e_secret = true\n",
                BootstrapConfigKey::Logging,
            ),
            (
                "config_version = 1\n[query]\ns3a_e_secret = true\n",
                BootstrapConfigKey::Query,
            ),
        ] {
            assert_error(source, key, BootstrapConfigErrorKind::UnknownKey);
        }
    }

    #[test]
    fn s3a_e_parser_rejects_every_known_table_and_scalar_type_mismatch() {
        for (source, key) in [
            (
                "config_version = 1\nserver = 7\n",
                BootstrapConfigKey::Server,
            ),
            (
                "config_version = 1\n[server]\nlisten = 7\n",
                BootstrapConfigKey::ServerListen,
            ),
            (
                "config_version = 1\ndatabase = 7\n",
                BootstrapConfigKey::Database,
            ),
            (
                "config_version = 1\n[database]\npath = 7\n",
                BootstrapConfigKey::DatabasePath,
            ),
            (
                "config_version = 1\nlogging = 7\n",
                BootstrapConfigKey::Logging,
            ),
            (
                "config_version = 1\n[logging]\nfilter = 7\n",
                BootstrapConfigKey::LoggingFilter,
            ),
            (
                "config_version = 1\n[logging]\nformat = 7\n",
                BootstrapConfigKey::LoggingFormat,
            ),
            (
                "config_version = 1\n[logging]\ndestination = 7\n",
                BootstrapConfigKey::LoggingDestination,
            ),
            ("config_version = 1\nquery = 7\n", BootstrapConfigKey::Query),
            (
                "config_version = 1\n[query]\ndefault_deadline_ms = \"s3a_e_secret\"\n",
                BootstrapConfigKey::QueryDefaultDeadlineMs,
            ),
            (
                "config_version = 1\n[query]\nmax_deadline_ms = \"s3a_e_secret\"\n",
                BootstrapConfigKey::QueryMaxDeadlineMs,
            ),
        ] {
            assert_error(source, key, BootstrapConfigErrorKind::InvalidType);
        }
    }

    #[test]
    fn s3a_e_parser_rejects_every_closed_domain_value() {
        for (source, key) in [
            (
                "config_version = 1\n[server]\nlisten = \"s3a_e_secret\"\n",
                BootstrapConfigKey::ServerListen,
            ),
            (
                "config_version = 1\n[logging]\nfilter = \"s3a_e_secret[\"\n",
                BootstrapConfigKey::LoggingFilter,
            ),
            (
                "config_version = 1\n[logging]\nformat = \"s3a_e_secret\"\n",
                BootstrapConfigKey::LoggingFormat,
            ),
            (
                "config_version = 1\n[logging]\ndestination = \"s3a_e_secret\"\n",
                BootstrapConfigKey::LoggingDestination,
            ),
            (
                "config_version = 1\n[query]\ndefault_deadline_ms = -1\n# s3a_e_secret\n",
                BootstrapConfigKey::QueryDefaultDeadlineMs,
            ),
            (
                "config_version = 1\n[query]\nmax_deadline_ms = -1\n# s3a_e_secret\n",
                BootstrapConfigKey::QueryMaxDeadlineMs,
            ),
        ] {
            assert_error(source, key, BootstrapConfigErrorKind::InvalidValue);
        }
    }
}
