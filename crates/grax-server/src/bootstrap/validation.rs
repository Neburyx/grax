use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use grax_storage::MemoryConfig;

use crate::config::REASON_INVERTED_QUERY_DEADLINE;
use crate::{GrpcConfig, HttpConfig, ListenerError, ServerConfig};

use super::defaults::default_query_threads;
use super::memory::{check_memory, memory_config};
use super::parser::EXTRA_THREADS_RANGE;
use super::path::{classify_database_path, resolve_backup_root};
use super::{
    parse_bootstrap_file_layer, resolve_bootstrap_layers, BootstrapConfigError, BootstrapConfigKey,
    BootstrapExtendedKey, BootstrapLoggingError, BootstrapOverride, BootstrapOverrideError,
    BootstrapShutdownLimits, BootstrapValueSource, DatabasePathContext, DatabasePathError,
    ResolvedBootstrapCandidate, ValidatedDatabasePath,
};

const MIN_SHUTDOWN_LIMIT: Duration = Duration::from_millis(1);
const MAX_SHUTDOWN_LIMIT: Duration = Duration::from_secs(3600);
const MIN_CLOSE_TIME_LIMIT: Duration = Duration::from_secs(1);
const MAX_CLOSE_TIME_LIMIT: Duration = Duration::from_secs(3600);
const MIN_SLOW_CLIENT_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_SLOW_CLIENT_TIMEOUT: Duration = Duration::from_secs(3600);

/// A bounded bootstrap listener preflight failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapListenerError {
    /// The bootstrap listener is not safe for the unauthenticated V2 boundary.
    UnsafeBind,
}

impl fmt::Display for BootstrapListenerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("unsafe bootstrap listener configuration")
    }
}

impl std::error::Error for BootstrapListenerError {}

/// Caller-supplied, process-state-independent context for one complete bootstrap resolution.
#[derive(Clone, Copy)]
pub enum BootstrapResolutionContext<'a> {
    /// No file was selected; resolve relative paths against this captured invocation directory.
    InvocationDirectory(&'a Path),
    /// Parse this captured selected-file text and resolve relative paths from its identity.
    SelectedFile {
        /// Already-captured file contents.
        contents: &'a str,
        /// Identity of the sole selected file; the library does not read it.
        path: &'a Path,
    },
}

impl fmt::Debug for BootstrapResolutionContext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvocationDirectory(_) => f.write_str("InvocationDirectory(<redacted>)"),
            Self::SelectedFile { .. } => f.write_str("SelectedFile(<redacted>)"),
        }
    }
}

/// A bounded failure from the atomic bootstrap resolver and validator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapValidationError {
    /// Strict selected-file parsing failed.
    SelectedFile(BootstrapConfigError),
    /// A captured environment or CLI layer failed closed decoding.
    Override(BootstrapOverrideError),
    /// The configured database target failed canonical open-or-create preflight.
    DatabasePath(DatabasePathError),
    /// The listener was unsafe for unauthenticated bootstrap.
    Listener(BootstrapListenerError),
    /// The explicit logging policy was invalid.
    Logging(BootstrapLoggingError),
    /// The query deadline policy was zero, unrepresentable or fractional, or a shutdown
    /// limit was outside 1 ms to 1 h, or the close time limit or the slow-client limit outside
    /// 1 s to 1 h.
    DeadlinePolicy,
    /// The default query deadline that was set is above the maximum.
    DefaultDeadlineAboveMaximum,
    /// A memory setting that the database or the server cannot work with.
    Memory {
        /// The setting to change.
        key: BootstrapExtendedKey,
        /// Its value, set or by default, in MiB.
        value_mib: u64,
        /// The least or the most of it that works with the other setting.
        bound_mib: u64,
        /// Whether `bound_mib` is the least.
        at_least: bool,
    },
    /// Neither memory setting can be changed alone to one that works.
    MemoryBoth {
        limit_mib: u64,
        cache_mib: u64,
        works_limit_mib: u64,
        works_cache_mib: u64,
    },
}

impl fmt::Display for BootstrapValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::SelectedFile(_) => "invalid selected bootstrap configuration",
            Self::Override(_) => "invalid captured bootstrap override",
            Self::DatabasePath(_) => "invalid bootstrap database target",
            Self::Listener(_) => "invalid bootstrap listener policy",
            Self::Logging(_) => "invalid bootstrap logging policy",
            Self::DeadlinePolicy => "invalid bootstrap deadline policy",
            Self::DefaultDeadlineAboveMaximum => {
                "query.default_deadline_ms is above query.max_deadline_ms"
            }
            Self::Memory { .. } | Self::MemoryBoth { .. } => "invalid bootstrap memory setting",
        };
        f.write_str(message)
    }
}

impl std::error::Error for BootstrapValidationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::SelectedFile(error) => Some(error),
            Self::Override(error) => Some(error),
            Self::DatabasePath(error) => Some(error),
            Self::Listener(error) => Some(error),
            Self::Logging(error) => Some(error),
            Self::DeadlinePolicy
            | Self::DefaultDeadlineAboveMaximum
            | Self::Memory { .. }
            | Self::MemoryBoth { .. } => None,
        }
    }
}

/// The only complete bootstrap result exposed to future launcher orchestration.
///
/// Unvalidated bootstrap configuration is deliberately not part of the public API:
///
/// ```compile_fail
/// use grax_server::BootstrapConfig;
/// ```
#[derive(Clone)]
pub struct ValidatedBootstrapPlan {
    candidate: ResolvedBootstrapCandidate,
    database_path: ValidatedDatabasePath,
    tracing_config: grax::log::TracingConfig,
}

/// The cores the process may use, read once, so that the start line and the service agree.
fn cores() -> Option<usize> {
    static CORES: OnceLock<Option<usize>> = OnceLock::new();
    *CORES.get_or_init(|| {
        std::thread::available_parallelism()
            .ok()
            .map(|cores| cores.get())
    })
}

impl ValidatedBootstrapPlan {
    pub(super) fn resolved_config(&self) -> &super::BootstrapConfig {
        self.candidate.config()
    }

    /// The canonical target checked for the later database open-or-create consumer.
    pub fn database_path(&self) -> &ValidatedDatabasePath {
        &self.database_path
    }

    /// Return bounded provenance for one schema-v1 value.
    pub fn source_for(&self, key: BootstrapConfigKey) -> Option<BootstrapValueSource> {
        self.candidate.source_for(key)
    }

    /// Project the already-validated loopback listener configuration.
    pub fn http_config(&self) -> HttpConfig {
        self.candidate.config().http_config()
    }

    /// Return bounded provenance for one extended value.
    pub fn extended_source_for(&self, key: BootstrapExtendedKey) -> BootstrapValueSource {
        self.candidate.extended_source_for(key)
    }

    /// Replace a configured log file by the place it names, so that the digest and the comparison
    /// across a restart see that place.
    pub(crate) fn resolve_log_file(
        &mut self,
        selected_folder: Option<&Path>,
        invocation_directory: Option<&Path>,
    ) {
        self.candidate
            .resolve_log_file(selected_folder, invocation_directory);
    }

    /// The validated time limits of an orderly shutdown.
    pub fn shutdown_limits(&self) -> BootstrapShutdownLimits {
        self.candidate.config().shutdown
    }

    /// The validated time limit of a database close.
    pub fn close_time_limit(&self) -> Duration {
        self.candidate.config().close_time_limit
    }

    /// The validated directory that backups go under, resolved; `None` if none is configured.
    pub fn backup_root(&self) -> Option<&Path> {
        self.candidate.config().backup_root.as_deref()
    }

    /// Whether the log goes to a file, which the tracing policy does not say.
    pub(crate) fn logs_to_file(&self) -> bool {
        self.candidate.config().logging().destination() == super::BootstrapLogDestination::File
    }

    /// The log file's settings, the path as configured.
    pub(crate) fn log_file(&self) -> &super::LogFileSettings {
        &self.candidate.config().log_file
    }

    /// The memory the database is created or opened with: `storage.memory_limit_mib` and
    /// `storage.cache_mib`.
    pub fn memory_config(&self) -> MemoryConfig {
        let config = self.candidate.config();
        memory_config(config.memory_limit_mib, config.cache_mib)
    }

    /// The threads that may fold one statement. Its own thread takes in what they give meanwhile.
    /// Unless set, 4 where the process may use 8 cores or more, else 1; 1 also where
    /// `query.extra_threads` is set below 3.
    pub fn query_threads(&self) -> usize {
        let config = self.candidate.config();
        let threads = config
            .query_threads
            .unwrap_or_else(|| default_query_threads(cores(), config.query_extra_threads));
        usize::try_from(threads).unwrap_or(usize::MAX)
    }

    /// Whether `query.threads` is left to the default.
    pub(crate) fn query_threads_defaulted(&self) -> bool {
        self.candidate.config().query_threads.is_none()
    }

    /// The threads all statements may use between them beside their own; unless set, one fewer
    /// than the machine's cores and no more than a file may set.
    pub fn query_extra_threads(&self) -> usize {
        match self.candidate.config().query_extra_threads {
            Some(extra) => usize::try_from(extra).unwrap_or(usize::MAX),
            None => {
                let most = usize::try_from(*EXTRA_THREADS_RANGE.end()).unwrap_or(usize::MAX);
                (cores().unwrap_or(1) - 1).min(most)
            }
        }
    }

    /// Project the already-validated loopback gRPC listener configuration.
    pub fn grpc_config(&self) -> GrpcConfig {
        self.candidate.config().grpc_config()
    }

    /// Project the server configuration whose bootstrap deadline policy was validated.
    pub fn server_config(&self) -> ServerConfig {
        self.candidate.config().server_config()
    }

    /// Borrow the explicit logging policy validated without ambient process state.
    pub fn tracing_config(&self) -> &grax::log::TracingConfig {
        &self.tracing_config
    }
}

impl fmt::Debug for ValidatedBootstrapPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ValidatedBootstrapPlan(<redacted>)")
    }
}

/// A bootstrap refusal and, for a database path, the target that may be examined further.
pub(crate) struct BootstrapRefusal {
    pub(crate) error: BootstrapValidationError,
    pub(crate) database_target: Option<PathBuf>,
}

impl From<BootstrapValidationError> for BootstrapRefusal {
    fn from(error: BootstrapValidationError) -> Self {
        Self {
            error,
            database_target: None,
        }
    }
}

/// Resolve and validate every bootstrap input atomically before constructing a consumer plan.
pub fn resolve_and_validate_bootstrap(
    context: BootstrapResolutionContext<'_>,
    environment: &[BootstrapOverride<'_>],
    cli: &[BootstrapOverride<'_>],
) -> Result<ValidatedBootstrapPlan, BootstrapValidationError> {
    classify_bootstrap(context, environment, cli).map_err(|refusal| refusal.error)
}

/// [`resolve_and_validate_bootstrap`], keeping a refused database target.
pub(crate) fn classify_bootstrap(
    context: BootstrapResolutionContext<'_>,
    environment: &[BootstrapOverride<'_>],
    cli: &[BootstrapOverride<'_>],
) -> Result<ValidatedBootstrapPlan, BootstrapRefusal> {
    let (file, path_context) = match context {
        BootstrapResolutionContext::InvocationDirectory(path) => {
            (None, DatabasePathContext::invocation_directory(path))
        }
        BootstrapResolutionContext::SelectedFile { contents, path } => (
            Some(
                parse_bootstrap_file_layer(contents)
                    .map_err(BootstrapValidationError::SelectedFile)?,
            ),
            DatabasePathContext::selected_file(path),
        ),
    };

    let mut candidate = resolve_bootstrap_layers(file.as_ref(), environment, cli)
        .map_err(BootstrapValidationError::Override)?;
    let config = candidate.config();
    let database_path =
        classify_database_path(config.database_path(), &path_context).map_err(|refusal| {
            BootstrapRefusal {
                error: BootstrapValidationError::DatabasePath(refusal.error),
                database_target: refusal.target,
            }
        })?;
    let backup_root = config
        .backup_root
        .as_deref()
        .map(|configured| {
            resolve_backup_root(configured, &path_context, database_path.as_path()).ok_or_else(
                || {
                    BootstrapValidationError::SelectedFile(
                        BootstrapConfigError::unusable_backup_root(),
                    )
                },
            )
        })
        .transpose()?;
    validate_bootstrap_listener(config.listen()).map_err(BootstrapValidationError::Listener)?;
    validate_bootstrap_listener(config.grpc_listen).map_err(BootstrapValidationError::Listener)?;
    let tracing_config = config
        .tracing_config()
        .map_err(BootstrapValidationError::Logging)?;
    config
        .server_config()
        .validate_query_deadline_policy()
        .map_err(|error| match error {
            grax::Error::InvalidServerConfig(REASON_INVERTED_QUERY_DEADLINE) => {
                BootstrapValidationError::DefaultDeadlineAboveMaximum
            }
            _ => BootstrapValidationError::DeadlinePolicy,
        })?;
    if !config
        .shutdown
        .0
        .iter()
        .all(|limit| (MIN_SHUTDOWN_LIMIT..=MAX_SHUTDOWN_LIMIT).contains(limit))
    {
        return Err(BootstrapValidationError::DeadlinePolicy.into());
    }
    if !(MIN_CLOSE_TIME_LIMIT..=MAX_CLOSE_TIME_LIMIT).contains(&config.close_time_limit) {
        return Err(BootstrapValidationError::DeadlinePolicy.into());
    }
    if !(MIN_SLOW_CLIENT_TIMEOUT..=MAX_SLOW_CLIENT_TIMEOUT).contains(&config.slow_client_timeout) {
        return Err(BootstrapValidationError::DeadlinePolicy.into());
    }

    check_memory(
        config.memory_limit_mib,
        config.cache_mib,
        &config.server_config(),
    )?;

    if let Some(root) = backup_root {
        candidate.resolve_backup_root(root);
    }

    Ok(ValidatedBootstrapPlan {
        candidate,
        database_path,
        tracing_config,
    })
}

/// Validate the bootstrap HTTP listener without opening a socket.
pub fn validate_bootstrap_listener(bind_addr: SocketAddr) -> Result<(), BootstrapListenerError> {
    let config = HttpConfig {
        bind_addr,
        allow_insecure_remote: false,
        ..HttpConfig::default()
    };
    crate::listener::resolve_bind_addr(&config)
        .map(|_| ())
        .map_err(|error| match error {
            ListenerError::InvalidConfiguration => BootstrapListenerError::UnsafeBind,
            ListenerError::Io(_) => unreachable!("pure listener validation performs no I/O"),
        })
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;
    use std::fs::{self, File, OpenOptions};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

    use super::*;
    use crate::bootstrap::{
        BootstrapConfigErrorKind, BootstrapOverrideErrorKind, BootstrapOverrideSource,
    };

    #[derive(Default)]
    struct Probes {
        database: AtomicUsize,
        listener: AtomicUsize,
    }

    struct Fixture {
        root: PathBuf,
        cleanup: TemporaryCleanupAuthority,
    }

    impl Fixture {
        fn new(label: &str) -> Self {
            static ID: AtomicUsize = AtomicUsize::new(0);
            let id = ID.fetch_add(1, Ordering::Relaxed);
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("s3a-f-validation-{id}-{label}"))
                    .unwrap(),
            );
            let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
            fs::create_dir_all(&root).unwrap();
            Self { root, cleanup }
        }

        fn mkdir(&self, relative: &str) -> PathBuf {
            let path = self.root.join(relative);
            fs::create_dir_all(&path).unwrap();
            path
        }

        fn file(&self, relative: &str) -> PathBuf {
            let path = self.root.join(relative);
            File::create(&path).unwrap();
            path
        }

        /// A stand-in for an existing database, in the shape this engine stores one.
        #[cfg(unix)]
        fn database(&self, relative: &str) -> PathBuf {
            {
                let path = self.mkdir(relative);
                set_mode(&path, 0o700);
                path
            }
        }

        /// The shape this engine does not store a database in.
        fn wrong_kind(&self, relative: &str) -> PathBuf {
            {
                self.file(relative)
            }
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
            let _ = self.cleanup.checked_cleanup();
        }
    }

    #[cfg(unix)]
    fn can_create_file(parent: &Path) -> bool {
        let probe = parent.join("access-probe");
        match OpenOptions::new().write(true).create_new(true).open(&probe) {
            Ok(_) => {
                fs::remove_file(probe).unwrap();
                true
            }
            Err(_) => false,
        }
    }

    /// Whether this process can really read and write the database at `path`.
    #[cfg(unix)]
    fn can_open_read_write(path: &Path) -> bool {
        {
            fs::read_dir(path).is_ok() && can_create_file(path)
        }
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;

        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    fn guarded(addr: SocketAddr, probes: &Probes) -> Result<(), BootstrapListenerError> {
        validate_bootstrap_listener(addr)?;
        probes.database.fetch_add(1, Ordering::Relaxed);
        probes.listener.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn guarded_plan(
        context: BootstrapResolutionContext<'_>,
        environment: &[BootstrapOverride<'_>],
        cli: &[BootstrapOverride<'_>],
        probes: &Probes,
    ) -> Result<ValidatedBootstrapPlan, BootstrapValidationError> {
        let plan = resolve_and_validate_bootstrap(context, environment, cli)?;
        probes.database.fetch_add(1, Ordering::Relaxed);
        probes.listener.fetch_add(1, Ordering::Relaxed);
        Ok(plan)
    }

    fn assert_plan_failure(
        context: BootstrapResolutionContext<'_>,
        environment: &[BootstrapOverride<'_>],
        cli: &[BootstrapOverride<'_>],
    ) -> BootstrapValidationError {
        let probes = Probes::default();
        let error =
            guarded_plan(context, environment, cli, &probes).expect_err("validation must fail");
        assert_eq!(probes.database.load(Ordering::Relaxed), 0);
        assert_eq!(probes.listener.load(Ordering::Relaxed), 0);
        error
    }

    fn assert_error_chain_redacts(error: &BootstrapValidationError, sentinel: &str) {
        let mut rendered = format!("{error:?}\n{error}");
        let mut source = std::error::Error::source(error);
        while let Some(error) = source {
            write!(&mut rendered, "\n{error:?}\n{error}").unwrap();
            source = error.source();
        }
        assert!(
            !rendered.contains(sentinel),
            "leaked {sentinel}: {rendered}"
        );
    }

    #[test]
    fn s3a_f_bootstrap_listener_accepts_only_loopback_before_open() {
        for addr in ["127.0.0.1:7474", "[::1]:7474"] {
            let probes = Probes::default();
            guarded(addr.parse().unwrap(), &probes).unwrap();
            assert_eq!(probes.database.load(Ordering::Relaxed), 1);
            assert_eq!(probes.listener.load(Ordering::Relaxed), 1);
        }

        for addr in [
            "0.0.0.0:7474",
            "[::]:7474",
            "10.0.0.1:7474",
            "192.168.1.1:7474",
            "8.8.8.8:7474",
            "[2001:db8::1]:7474",
        ] {
            let probes = Probes::default();
            assert_eq!(
                guarded(addr.parse().unwrap(), &probes),
                Err(BootstrapListenerError::UnsafeBind)
            );
            assert_eq!(probes.database.load(Ordering::Relaxed), 0);
            assert_eq!(probes.listener.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn s3a_f_final_plan_is_the_only_success_path_to_consumers() {
        let fixture = Fixture::new("success");
        let probes = Probes::default();
        let plan = guarded_plan(
            BootstrapResolutionContext::InvocationDirectory(&fixture.root),
            &[],
            &[
                BootstrapOverride::new("server.listen", "127.0.0.1:8484"),
                BootstrapOverride::new("database.path", "created.db"),
                BootstrapOverride::new("logging.filter", "grax_server=debug"),
                BootstrapOverride::new("query.default_deadline_ms", "17"),
                BootstrapOverride::new("query.max_deadline_ms", "29"),
            ],
            &probes,
        )
        .unwrap();

        assert_eq!(probes.database.load(Ordering::Relaxed), 1);
        assert_eq!(probes.listener.load(Ordering::Relaxed), 1);
        assert_eq!(plan.http_config().bind_addr.port(), 8484);
        assert_eq!(
            plan.database_path().as_path(),
            fs::canonicalize(&fixture.root).unwrap().join("created.db")
        );
        assert!(!plan.database_path().as_path().exists());
        assert_eq!(
            plan.source_for(BootstrapConfigKey::ServerListen),
            Some(BootstrapValueSource::Cli)
        );
        assert_eq!(
            plan.server_config().default_query_deadline,
            std::time::Duration::from_millis(17)
        );
        assert_eq!(
            plan.tracing_config().format(),
            grax::log::TracingFormat::Compact
        );
    }

    #[test]
    fn s3a_f_captured_selected_text_survives_selected_file_disappearance() {
        let fixture = Fixture::new("captured-file-disappeared");
        let data = fixture.mkdir("selected/data");
        let selected_path = fixture.file("selected/grax.toml");
        fs::remove_file(&selected_path).unwrap();
        let contents = "config_version = 1\n[database]\npath = \"data/captured.db\"\n";

        let plan = resolve_and_validate_bootstrap(
            BootstrapResolutionContext::SelectedFile {
                contents,
                path: &selected_path,
            },
            &[],
            &[],
        )
        .unwrap();

        assert_eq!(
            plan.database_path().as_path(),
            fs::canonicalize(data).unwrap().join("captured.db")
        );
    }

    #[test]
    fn s3a_f_final_seam_rejects_captured_file_and_semantic_families_before_open() {
        let fixture = Fixture::new("integrated-errors");
        let selected_path = fixture.file("grax.toml");
        let invocation = BootstrapResolutionContext::InvocationDirectory(&fixture.root);

        for (environment, cli, source, kind, key) in [
            (
                vec![BootstrapOverride::new("unknown-secret", "value-secret")],
                vec![],
                BootstrapOverrideSource::Environment,
                BootstrapOverrideErrorKind::NonAllowlistedKey,
                None,
            ),
            (
                vec![
                    BootstrapOverride::new("database.path", "first-secret"),
                    BootstrapOverride::new("database.path", "second-secret"),
                ],
                vec![],
                BootstrapOverrideSource::Environment,
                BootstrapOverrideErrorKind::DuplicateKey,
                Some(BootstrapConfigKey::DatabasePath),
            ),
            (
                vec![],
                vec![BootstrapOverride::new("server.listen", "value-secret")],
                BootstrapOverrideSource::Cli,
                BootstrapOverrideErrorKind::InvalidType,
                Some(BootstrapConfigKey::ServerListen),
            ),
            (
                vec![],
                vec![
                    BootstrapOverride::new("database.path", "first-secret"),
                    BootstrapOverride::new("database.path", "second-secret"),
                ],
                BootstrapOverrideSource::Cli,
                BootstrapOverrideErrorKind::DuplicateKey,
                Some(BootstrapConfigKey::DatabasePath),
            ),
        ] {
            let BootstrapValidationError::Override(error) =
                assert_plan_failure(invocation, &environment, &cli)
            else {
                panic!("captured input must fail as an override")
            };
            assert_eq!(error.source_class(), source);
            assert_eq!(error.kind(), kind);
            assert_eq!(error.key(), key);
        }

        for (contents, key, kind) in [
            (
                "not = [valid",
                BootstrapConfigKey::Root,
                BootstrapConfigErrorKind::MalformedSyntax,
            ),
            (
                "",
                BootstrapConfigKey::ConfigVersion,
                BootstrapConfigErrorKind::MissingRequiredValue,
            ),
            (
                "config_version = 2\n",
                BootstrapConfigKey::ConfigVersion,
                BootstrapConfigErrorKind::UnsupportedVersion,
            ),
            (
                "config_version = \"one\"\n",
                BootstrapConfigKey::ConfigVersion,
                BootstrapConfigErrorKind::InvalidType,
            ),
            (
                "config_version = 1\nunknown_secret = true\n",
                BootstrapConfigKey::Root,
                BootstrapConfigErrorKind::UnknownKey,
            ),
            (
                "config_version = 1\nconfig_version = 1\n",
                BootstrapConfigKey::ConfigVersion,
                BootstrapConfigErrorKind::DuplicateKey,
            ),
            (
                "config_version = 1\n[server]\nlisten = \"not-an-address\"\n",
                BootstrapConfigKey::ServerListen,
                BootstrapConfigErrorKind::InvalidValue,
            ),
        ] {
            let BootstrapValidationError::SelectedFile(error) = assert_plan_failure(
                BootstrapResolutionContext::SelectedFile {
                    contents,
                    path: &selected_path,
                },
                &[],
                &[],
            ) else {
                panic!("selected text must fail in strict parsing")
            };
            assert_eq!(error.key(), key);
            assert_eq!(error.kind(), kind);
        }

        let unsafe_listener = [BootstrapOverride::new("server.listen", "0.0.0.0:7474")];
        assert_eq!(
            assert_plan_failure(invocation, &[], &unsafe_listener),
            BootstrapValidationError::Listener(BootstrapListenerError::UnsafeBind)
        );
        let invalid_logging = [BootstrapOverride::new("logging.filter", "invalid-secret[")];
        assert_eq!(
            assert_plan_failure(invocation, &[], &invalid_logging),
            BootstrapValidationError::Logging(BootstrapLoggingError::InvalidFilter)
        );
        let zero_deadline = [BootstrapOverride::new("query.default_deadline_ms", "0")];
        assert_eq!(
            assert_plan_failure(invocation, &[], &zero_deadline),
            BootstrapValidationError::DeadlinePolicy
        );
        let inverted_deadline = [
            BootstrapOverride::new("query.default_deadline_ms", "30"),
            BootstrapOverride::new("query.max_deadline_ms", "20"),
        ];
        assert_eq!(
            assert_plan_failure(invocation, &[], &inverted_deadline),
            BootstrapValidationError::DefaultDeadlineAboveMaximum
        );
    }

    #[test]
    fn s3a_f_final_seam_rejects_every_open_or_create_path_family_before_open() {
        let fixture = Fixture::new("path-errors");
        fixture.file("not-a-directory");
        fixture.wrong_kind("wrong-kind.db");
        let context = BootstrapResolutionContext::InvocationDirectory(&fixture.root);

        for (path, expected) in [
            ("missing/target.db", DatabasePathError::InvalidParent),
            (
                "not-a-directory/target.db",
                DatabasePathError::InvalidParent,
            ),
            ("wrong-kind.db", DatabasePathError::InvalidExistingTarget),
        ] {
            let override_value = [BootstrapOverride::new("database.path", path)];
            assert_eq!(
                assert_plan_failure(context, &[], &override_value),
                BootstrapValidationError::DatabasePath(expected)
            );
        }

        #[cfg(unix)]
        {
            const UNUSABLE: &[u32] = &[0o500, 0o600];

            let locked_parent = fixture.mkdir("locked-parent");
            set_mode(&locked_parent, 0o555);
            let parent_case = [BootstrapOverride::new(
                "database.path",
                "locked-parent/target.db",
            )];
            if can_create_file(&locked_parent) {
                resolve_and_validate_bootstrap(context, &[], &parent_case).unwrap();
            } else {
                assert_eq!(
                    assert_plan_failure(context, &[], &parent_case),
                    BootstrapValidationError::DatabasePath(DatabasePathError::InvalidParent)
                );
            }

            let locked_target = fixture.database("locked-target.db");
            let target_case = [BootstrapOverride::new("database.path", "locked-target.db")];
            for &mode in UNUSABLE {
                set_mode(&locked_target, mode);
                if can_open_read_write(&locked_target) {
                    resolve_and_validate_bootstrap(context, &[], &target_case).unwrap();
                } else {
                    assert_eq!(
                        assert_plan_failure(context, &[], &target_case),
                        BootstrapValidationError::DatabasePath(
                            DatabasePathError::InvalidExistingTarget
                        ),
                        "mode {mode:o}"
                    );
                }
            }
            // With its access back the same target is accepted, so the refusal was not about its
            // shape.
            set_mode(&locked_target, 0o700);
            resolve_and_validate_bootstrap(context, &[], &target_case).unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn s3a_f_final_seam_aggregates_prior_escape_and_listener_witnesses() {
        use std::os::unix::fs::symlink;

        let fixture = Fixture::new("aggregate");
        let base = fixture.mkdir("base");
        let outside = fixture.mkdir("outside");
        symlink(outside, base.join("escape")).unwrap();
        let context = BootstrapResolutionContext::InvocationDirectory(&base);

        let escape = [BootstrapOverride::new("database.path", "escape/secret.db")];
        assert_eq!(
            assert_plan_failure(context, &[], &escape),
            BootstrapValidationError::DatabasePath(DatabasePathError::RelativeEscape)
        );
        let listener = [BootstrapOverride::new("server.listen", "[::]:7474")];
        assert_eq!(
            assert_plan_failure(context, &[], &listener),
            BootstrapValidationError::Listener(BootstrapListenerError::UnsafeBind)
        );
        let ambient = [BootstrapOverride::new("RUST_LOG", "aggregate-secret")];
        let BootstrapValidationError::Override(error) = assert_plan_failure(context, &[], &ambient)
        else {
            panic!("ambient input must fail as an override")
        };
        assert_eq!(error.source_class(), BootstrapOverrideSource::Cli);
        assert_eq!(error.key(), None);
        assert_eq!(error.kind(), BootstrapOverrideErrorKind::NonAllowlistedKey);
    }

    #[test]
    fn s3a_f_final_context_plan_and_errors_are_redacted_and_source_neutral() {
        let fixture = Fixture::new("redaction");
        let sentinel = "s3a_f_atomic_secret";
        let selected_path = fixture.file(sentinel);
        let context = BootstrapResolutionContext::SelectedFile {
            contents: "not = [valid s3a_f_atomic_secret",
            path: &selected_path,
        };
        let context_debug = format!("{context:?}");
        let error = assert_plan_failure(context, &[], &[]);
        let rendered = format!("{error:?} {error}");
        assert!(!context_debug.contains(sentinel));
        assert!(!rendered.contains(sentinel));

        let plan = resolve_and_validate_bootstrap(
            BootstrapResolutionContext::InvocationDirectory(&fixture.root),
            &[],
            &[],
        )
        .unwrap();
        assert_eq!(format!("{plan:?}"), "ValidatedBootstrapPlan(<redacted>)");

        let forbidden = ["std", "::env", "::"].concat();
        let production = include_str!("validation.rs")
            .split_once("#[cfg(test)]")
            .unwrap()
            .0;
        assert!(!production.contains(&forbidden));
    }

    #[test]
    fn s3a_f_final_failure_families_redact_complete_error_chains_before_open() {
        let fixture = Fixture::new("complete-error-redaction");
        let selected_path = fixture.root.join("already-captured.toml");

        let selected_sentinel = "selected_file_chain_secret";
        let selected = assert_plan_failure(
            BootstrapResolutionContext::SelectedFile {
                contents: "not = [valid selected_file_chain_secret",
                path: &selected_path,
            },
            &[],
            &[],
        );
        assert!(matches!(
            selected,
            BootstrapValidationError::SelectedFile(_)
        ));
        assert_error_chain_redacts(&selected, selected_sentinel);

        let override_sentinel = "override_chain_secret";
        let bad_override = [BootstrapOverride::new(override_sentinel, override_sentinel)];
        let captured = assert_plan_failure(
            BootstrapResolutionContext::InvocationDirectory(&fixture.root),
            &bad_override,
            &[],
        );
        assert!(matches!(captured, BootstrapValidationError::Override(_)));
        assert_error_chain_redacts(&captured, override_sentinel);

        let path_sentinel = "path_chain_secret";
        let path_value = format!("missing-{path_sentinel}/database.db");
        let bad_path = [BootstrapOverride::new("database.path", &path_value)];
        let path = assert_plan_failure(
            BootstrapResolutionContext::InvocationDirectory(&fixture.root),
            &[],
            &bad_path,
        );
        assert!(matches!(path, BootstrapValidationError::DatabasePath(_)));
        assert_error_chain_redacts(&path, path_sentinel);

        let semantic_sentinel = "semantic_chain_secret[";
        let bad_logging = [BootstrapOverride::new("logging.filter", semantic_sentinel)];
        let semantic = assert_plan_failure(
            BootstrapResolutionContext::InvocationDirectory(&fixture.root),
            &[],
            &bad_logging,
        );
        assert!(matches!(semantic, BootstrapValidationError::Logging(_)));
        assert_error_chain_redacts(&semantic, semantic_sentinel);
    }
}
