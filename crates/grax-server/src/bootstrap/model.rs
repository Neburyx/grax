use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::parser::SHUTDOWN_KEY_COUNT;
use super::{BootstrapLogDestination, BootstrapLogFormat, BootstrapLogging};

/// The supported bootstrap configuration schema.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapSchemaVersion {
    /// The initial `grax.toml` schema.
    V1,
}

/// Optional `server` values selected from a schema-v1 file.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BootstrapServerLayer {
    listen: Option<SocketAddr>,
    grpc_listen: Option<SocketAddr>,
    slow_client_timeout_ms: Option<u64>,
}

impl BootstrapServerLayer {
    /// Construct a selected-file server section.
    pub fn new(listen: Option<SocketAddr>) -> Self {
        Self {
            listen,
            grpc_listen: None,
            slow_client_timeout_ms: None,
        }
    }

    /// The same section with a selected limit, in milliseconds, on a client that takes nothing.
    pub fn with_slow_client_timeout_ms(mut self, value: Option<u64>) -> Self {
        self.slow_client_timeout_ms = value;
        self
    }

    /// The selected slow-client limit in milliseconds, if supplied.
    pub fn slow_client_timeout_ms(&self) -> Option<u64> {
        self.slow_client_timeout_ms
    }

    /// The same section with a selected gRPC listener address.
    pub fn with_grpc_listen(mut self, grpc_listen: Option<SocketAddr>) -> Self {
        self.grpc_listen = grpc_listen;
        self
    }

    /// The selected gRPC listener address, if supplied.
    pub fn grpc_listen(&self) -> Option<SocketAddr> {
        self.grpc_listen
    }

    /// The selected Browser HTTP listener address, if supplied.
    pub fn listen(&self) -> Option<SocketAddr> {
        self.listen
    }
}

/// Optional `database` values selected from a schema-v1 file.
#[derive(Clone, Default, Eq, PartialEq)]
pub struct BootstrapDatabaseLayer {
    path: Option<PathBuf>,
}

impl BootstrapDatabaseLayer {
    /// Construct a selected-file database section.
    pub fn new(path: Option<PathBuf>) -> Self {
        Self { path }
    }

    /// The selected database path, if supplied.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }
}

impl fmt::Debug for BootstrapDatabaseLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BootstrapDatabaseLayer")
            .field("path", &RedactedPresence(self.path.is_some()))
            .finish()
    }
}

/// Optional `logging` values selected from a schema-v1 file.
#[derive(Clone, Default, Eq, PartialEq)]
pub struct BootstrapLoggingLayer {
    filter: Option<String>,
    format: Option<BootstrapLogFormat>,
    destination: Option<BootstrapLogDestination>,
    pub(super) log_file: super::LogFileSettings,
}

impl BootstrapLoggingLayer {
    /// Construct a selected-file logging section.
    pub fn new(
        filter: Option<String>,
        format: Option<BootstrapLogFormat>,
        destination: Option<BootstrapLogDestination>,
    ) -> Self {
        Self {
            filter,
            format,
            destination,
            log_file: super::LogFileSettings::default(),
        }
    }

    /// Name the file of a log with destination `file`.
    pub fn with_file(mut self, value: Option<PathBuf>) -> Self {
        self.log_file.file = value;
        self
    }

    /// Set the size in MiB at which the log file is rotated.
    pub fn with_file_max_mib(mut self, value: Option<u64>) -> Self {
        self.log_file.max_mib = value;
        self
    }

    /// Set how many log files are kept, the one being written included.
    pub fn with_files(mut self, value: Option<u64>) -> Self {
        self.log_file.files = value;
        self
    }

    /// The log file as written, if supplied.
    pub fn file(&self) -> Option<&Path> {
        self.log_file.file.as_deref()
    }

    /// The log file's size limit in MiB, if supplied.
    pub fn file_max_mib(&self) -> Option<u64> {
        self.log_file.max_mib
    }

    /// The number of log files, if supplied.
    pub fn files(&self) -> Option<u64> {
        self.log_file.files
    }

    /// The selected explicit filter, if supplied.
    pub fn filter(&self) -> Option<&str> {
        self.filter.as_deref()
    }

    /// The selected output format, if supplied.
    pub fn format(&self) -> Option<BootstrapLogFormat> {
        self.format
    }

    /// The selected output destination, if supplied.
    pub fn destination(&self) -> Option<BootstrapLogDestination> {
        self.destination
    }
}

impl fmt::Debug for BootstrapLoggingLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BootstrapLoggingLayer")
            .field("filter", &RedactedPresence(self.filter.is_some()))
            .field("format", &self.format)
            .field("destination", &self.destination)
            .field("file", &RedactedPresence(self.log_file.file.is_some()))
            .field("file_max_mib", &self.log_file.max_mib)
            .field("files", &self.log_file.files)
            .finish()
    }
}

/// Optional `query` values selected from a schema-v1 file.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BootstrapQueryLayer {
    default_deadline_ms: Option<u64>,
    max_deadline_ms: Option<u64>,
    threads: Option<u64>,
    extra_threads: Option<u64>,
}

impl BootstrapQueryLayer {
    /// Construct a selected-file query section.
    pub fn new(default_deadline_ms: Option<u64>, max_deadline_ms: Option<u64>) -> Self {
        Self {
            default_deadline_ms,
            max_deadline_ms,
            threads: None,
            extra_threads: None,
        }
    }

    /// The same section with a selected number of threads for one statement.
    pub fn with_threads(mut self, value: Option<u64>) -> Self {
        self.threads = value;
        self
    }

    /// The selected number of threads for one statement, if supplied.
    pub fn threads(&self) -> Option<u64> {
        self.threads
    }

    /// The same section with a selected number of extra threads for all statements.
    pub fn with_extra_threads(mut self, value: Option<u64>) -> Self {
        self.extra_threads = value;
        self
    }

    /// The selected number of extra threads for all statements, if supplied.
    pub fn extra_threads(&self) -> Option<u64> {
        self.extra_threads
    }

    /// The selected default deadline in milliseconds, if supplied.
    pub fn default_deadline_ms(&self) -> Option<u64> {
        self.default_deadline_ms
    }

    /// The selected maximum deadline in milliseconds, if supplied.
    pub fn max_deadline_ms(&self) -> Option<u64> {
        self.max_deadline_ms
    }
}

/// Optional `shutdown` values selected from a schema-v1 file.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BootstrapShutdownLayer {
    pub(super) ms: [Option<u64>; SHUTDOWN_KEY_COUNT],
}

impl BootstrapShutdownLayer {
    /// The same section with a selected reader drain limit in milliseconds.
    pub fn with_reader_drain_ms(mut self, value: Option<u64>) -> Self {
        self.ms[0] = value;
        self
    }

    /// The selected reader drain limit in milliseconds, if supplied.
    pub fn reader_drain_ms(&self) -> Option<u64> {
        self.ms[0]
    }

    /// The same section with a selected transport join limit in milliseconds.
    pub fn with_transport_join_ms(mut self, value: Option<u64>) -> Self {
        self.ms[1] = value;
        self
    }

    /// The selected transport join limit in milliseconds, if supplied.
    pub fn transport_join_ms(&self) -> Option<u64> {
        self.ms[1]
    }

    /// The same section with a selected runtime teardown limit in milliseconds.
    pub fn with_runtime_teardown_ms(mut self, value: Option<u64>) -> Self {
        self.ms[2] = value;
        self
    }

    /// The selected runtime teardown limit in milliseconds, if supplied.
    pub fn runtime_teardown_ms(&self) -> Option<u64> {
        self.ms[2]
    }

    /// The same section with a selected log join limit in milliseconds.
    pub fn with_log_join_ms(mut self, value: Option<u64>) -> Self {
        self.ms[3] = value;
        self
    }

    /// The selected log join limit in milliseconds, if supplied.
    pub fn log_join_ms(&self) -> Option<u64> {
        self.ms[3]
    }
}

/// Optional `storage` values selected from a schema-v1 file.
#[derive(Clone, Default, Eq, PartialEq)]
pub struct BootstrapStorageLayer {
    close_time_limit_ms: Option<u64>,
    backup_root: Option<PathBuf>,
    memory_limit_mib: Option<u64>,
    cache_mib: Option<u64>,
}

impl BootstrapStorageLayer {
    /// The same section with a selected memory limit in MiB.
    pub fn with_memory_limit_mib(mut self, value: Option<u64>) -> Self {
        self.memory_limit_mib = value;
        self
    }

    /// The selected memory limit in MiB, if supplied.
    pub fn memory_limit_mib(&self) -> Option<u64> {
        self.memory_limit_mib
    }

    /// The same section with a selected store cache in MiB.
    pub fn with_cache_mib(mut self, value: Option<u64>) -> Self {
        self.cache_mib = value;
        self
    }

    /// The selected store cache in MiB, if supplied.
    pub fn cache_mib(&self) -> Option<u64> {
        self.cache_mib
    }

    /// The same section with a selected database close time limit in milliseconds.
    pub fn with_close_time_limit_ms(mut self, value: Option<u64>) -> Self {
        self.close_time_limit_ms = value;
        self
    }

    /// The selected database close time limit in milliseconds, if supplied.
    pub fn close_time_limit_ms(&self) -> Option<u64> {
        self.close_time_limit_ms
    }

    /// The same section with a selected directory that backups are written under.
    pub fn with_backup_root(mut self, value: Option<PathBuf>) -> Self {
        self.backup_root = value;
        self
    }

    /// The selected backup root as written, if supplied.
    pub fn backup_root(&self) -> Option<&Path> {
        self.backup_root.as_deref()
    }
}

impl fmt::Debug for BootstrapStorageLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BootstrapStorageLayer")
            .field("close_time_limit_ms", &self.close_time_limit_ms)
            .field("backup_root", &RedactedPresence(self.backup_root.is_some()))
            .field("memory_limit_mib", &self.memory_limit_mib)
            .field("cache_mib", &self.cache_mib)
            .finish()
    }
}

/// The resolved time limits of an orderly shutdown.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BootstrapShutdownLimits(pub(super) [Duration; SHUTDOWN_KEY_COUNT]);

impl BootstrapShutdownLimits {
    /// The reader drain limit.
    pub fn reader_drain(&self) -> Duration {
        self.0[0]
    }

    /// The transport join limit.
    pub fn transport_join(&self) -> Duration {
        self.0[1]
    }

    /// The runtime teardown limit.
    pub fn runtime_teardown(&self) -> Duration {
        self.0[2]
    }

    /// The log join limit.
    pub fn log_join(&self) -> Duration {
        self.0[3]
    }
}

/// One successfully decoded schema-v1 file before defaulting or precedence resolution.
#[derive(Clone, Eq, PartialEq)]
pub struct BootstrapFileLayer {
    config_version: BootstrapSchemaVersion,
    server: BootstrapServerLayer,
    database: BootstrapDatabaseLayer,
    logging: BootstrapLoggingLayer,
    query: BootstrapQueryLayer,
    shutdown: BootstrapShutdownLayer,
    storage: BootstrapStorageLayer,
}

impl BootstrapFileLayer {
    /// Construct a selected file layer without filling absent values.
    pub fn new(
        config_version: BootstrapSchemaVersion,
        server: BootstrapServerLayer,
        database: BootstrapDatabaseLayer,
        logging: BootstrapLoggingLayer,
        query: BootstrapQueryLayer,
    ) -> Self {
        Self {
            config_version,
            server,
            database,
            logging,
            query,
            shutdown: BootstrapShutdownLayer::default(),
            storage: BootstrapStorageLayer::default(),
        }
    }

    /// The same file layer with a selected shutdown section.
    pub fn with_shutdown(mut self, shutdown: BootstrapShutdownLayer) -> Self {
        self.shutdown = shutdown;
        self
    }

    /// The selected shutdown section.
    pub fn shutdown(&self) -> &BootstrapShutdownLayer {
        &self.shutdown
    }

    /// The same file layer with a selected storage section.
    pub fn with_storage(mut self, storage: BootstrapStorageLayer) -> Self {
        self.storage = storage;
        self
    }

    /// The selected storage section.
    pub fn storage(&self) -> &BootstrapStorageLayer {
        &self.storage
    }

    /// The explicitly selected schema version.
    pub fn config_version(&self) -> BootstrapSchemaVersion {
        self.config_version
    }

    /// The selected server section.
    pub fn server(&self) -> &BootstrapServerLayer {
        &self.server
    }

    /// The selected database section.
    pub fn database(&self) -> &BootstrapDatabaseLayer {
        &self.database
    }

    /// The selected logging section.
    pub fn logging(&self) -> &BootstrapLoggingLayer {
        &self.logging
    }

    /// The selected query section.
    pub fn query(&self) -> &BootstrapQueryLayer {
        &self.query
    }
}

impl fmt::Debug for BootstrapFileLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BootstrapFileLayer")
            .field("config_version", &self.config_version)
            .field("server", &self.server)
            .field("database", &self.database)
            .field("logging", &self.logging)
            .field("query", &self.query)
            .field("shutdown", &self.shutdown)
            .field("storage", &self.storage)
            .finish()
    }
}

/// The complete, projectable process-bootstrap configuration.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct BootstrapConfig {
    pub(super) config_version: BootstrapSchemaVersion,
    pub(super) database_path: PathBuf,
    pub(super) listen: SocketAddr,
    pub(super) grpc_listen: SocketAddr,
    pub(super) close_time_limit: Duration,
    pub(super) memory_limit_mib: u64,
    /// `None` for a quarter of the memory limit.
    pub(super) cache_mib: Option<u64>,
    pub(super) slow_client_timeout: Duration,
    /// As configured until validation, which replaces it with its resolved form.
    pub(super) backup_root: Option<PathBuf>,
    pub(super) log_file: super::LogFileSettings,
    pub(super) logging: BootstrapLogging,
    pub(super) default_query_deadline: Duration,
    pub(super) max_query_deadline: Duration,
    /// `None` for the default, which follows the machine's cores.
    pub(super) query_threads: Option<u64>,
    /// `None` for one fewer than the machine's cores.
    pub(super) query_extra_threads: Option<u64>,
    pub(super) shutdown: BootstrapShutdownLimits,
}

impl BootstrapConfig {
    /// Construct one complete candidate. Semantic policy validation is owned by S3a-f.
    pub(crate) fn new(
        config_version: BootstrapSchemaVersion,
        database_path: PathBuf,
        listen: SocketAddr,
        logging: BootstrapLogging,
        default_query_deadline: Duration,
        max_query_deadline: Duration,
    ) -> Self {
        Self {
            config_version,
            database_path,
            listen,
            grpc_listen: super::defaults::DEFAULT_GRPC_LISTEN,
            logging,
            default_query_deadline,
            max_query_deadline,
            query_threads: None,
            query_extra_threads: None,
            memory_limit_mib: super::defaults::DEFAULT_MEMORY_LIMIT_MIB,
            cache_mib: None,
            shutdown: super::defaults::DEFAULT_SHUTDOWN_LIMITS,
            close_time_limit: super::defaults::DEFAULT_CLOSE_TIME_LIMIT,
            slow_client_timeout: super::defaults::DEFAULT_SLOW_CLIENT_TIMEOUT,
            backup_root: None,
            log_file: super::LogFileSettings::default(),
        }
    }

    /// The resolved schema version.
    pub(crate) fn config_version(&self) -> BootstrapSchemaVersion {
        self.config_version
    }

    /// The unresolved database path exactly as configured.
    pub(crate) fn database_path(&self) -> &Path {
        &self.database_path
    }

    /// The resolved Browser HTTP listener address.
    pub(crate) fn listen(&self) -> SocketAddr {
        self.listen
    }

    /// The resolved logging policy.
    pub(crate) fn logging(&self) -> &BootstrapLogging {
        &self.logging
    }

    /// The resolved default query deadline.
    pub(crate) fn default_query_deadline(&self) -> Duration {
        self.default_query_deadline
    }

    /// The resolved maximum query deadline.
    pub(crate) fn max_query_deadline(&self) -> Duration {
        self.max_query_deadline
    }
}

impl fmt::Debug for BootstrapConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BootstrapConfig(<redacted>)")
    }
}

struct RedactedPresence(bool);

impl fmt::Debug for RedactedPresence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 {
            f.write_str("<redacted>")
        } else {
            f.write_str("None")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3a_e_model_preserves_full_and_partial_file_presence() {
        let full = BootstrapFileLayer::new(
            BootstrapSchemaVersion::V1,
            BootstrapServerLayer::new(Some(([127, 0, 0, 1], 8181).into())),
            BootstrapDatabaseLayer::new(Some(PathBuf::from("./private-db"))),
            BootstrapLoggingLayer::new(
                Some("grax=debug".to_owned()),
                Some(BootstrapLogFormat::Json),
                Some(BootstrapLogDestination::Stdout),
            ),
            BootstrapQueryLayer::new(Some(17), Some(29)),
        );
        assert_eq!(full.config_version(), BootstrapSchemaVersion::V1);
        assert_eq!(full.server().listen(), Some(([127, 0, 0, 1], 8181).into()));
        assert_eq!(full.database().path(), Some(Path::new("./private-db")));
        assert_eq!(full.logging().filter(), Some("grax=debug"));
        assert_eq!(full.logging().format(), Some(BootstrapLogFormat::Json));
        assert_eq!(
            full.logging().destination(),
            Some(BootstrapLogDestination::Stdout)
        );
        assert_eq!(full.query().default_deadline_ms(), Some(17));
        assert_eq!(full.query().max_deadline_ms(), Some(29));

        let partial = BootstrapFileLayer::new(
            BootstrapSchemaVersion::V1,
            BootstrapServerLayer::default(),
            BootstrapDatabaseLayer::default(),
            BootstrapLoggingLayer::default(),
            BootstrapQueryLayer::default(),
        );
        assert_eq!(partial.server().listen(), None);
        assert_eq!(partial.database().path(), None);
        assert_eq!(partial.logging().filter(), None);
        assert_eq!(partial.logging().format(), None);
        assert_eq!(partial.logging().destination(), None);
        assert_eq!(partial.query().default_deadline_ms(), None);
        assert_eq!(partial.query().max_deadline_ms(), None);
    }

    #[test]
    fn s3a_e_model_debug_redacts_paths_and_filters() {
        let path_sentinel = "./s3a-e-secret-path";
        let filter_sentinel = "s3a_e_secret_filter=trace";
        let layer = BootstrapFileLayer::new(
            BootstrapSchemaVersion::V1,
            BootstrapServerLayer::default(),
            BootstrapDatabaseLayer::new(Some(PathBuf::from(path_sentinel))),
            BootstrapLoggingLayer::new(Some(filter_sentinel.to_owned()), None, None),
            BootstrapQueryLayer::default(),
        );
        let complete = BootstrapConfig::new(
            BootstrapSchemaVersion::V1,
            PathBuf::from(path_sentinel),
            ([127, 0, 0, 1], 7474).into(),
            BootstrapLogging::new(
                filter_sentinel,
                BootstrapLogFormat::Compact,
                BootstrapLogDestination::Stderr,
            ),
            Duration::from_secs(30),
            Duration::from_secs(300),
        );

        for debug in [format!("{layer:?}"), format!("{complete:?}")] {
            assert!(debug.contains("<redacted>"));
            assert!(!debug.contains(path_sentinel));
            assert!(!debug.contains(filter_sentinel));
        }
    }
}
