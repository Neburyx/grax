use std::ffi::OsStr;
use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use super::defaults::{DEFAULT_MEMORY_LIMIT_MIB, DEFAULT_SLOW_CLIENT_TIMEOUT};
use super::parser::{ExtendedSlot, EXTENDED_VALUE_KEYS};
use super::{
    BootstrapConfigKey, BootstrapExtendedKey, BootstrapLogDestination, BootstrapLogFormat,
    BootstrapSchemaVersion, BootstrapShutdownLimits, BootstrapValueSource, ValidatedBootstrapPlan,
};

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// The canonical order of the original scalar values of bootstrap schema v1. Values added later are
/// [`BootstrapExtendedKey`]s and are not listed here.
pub const SCHEMA_V1_VALUE_KEYS: [BootstrapConfigKey; 8] = [
    BootstrapConfigKey::ConfigVersion,
    BootstrapConfigKey::ServerListen,
    BootstrapConfigKey::DatabasePath,
    BootstrapConfigKey::LoggingFilter,
    BootstrapConfigKey::LoggingFormat,
    BootstrapConfigKey::LoggingDestination,
    BootstrapConfigKey::QueryDefaultDeadlineMs,
    BootstrapConfigKey::QueryMaxDeadlineMs,
];

/// Schema-owned disclosure policy for an effective bootstrap value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapSensitivity {
    /// The value must never be rendered; only its bounded key and provenance may be reported.
    Redacted,
}

/// Return the disclosure policy for a scalar schema-v1 key.
pub fn bootstrap_sensitivity(key: BootstrapConfigKey) -> Option<BootstrapSensitivity> {
    SCHEMA_V1_VALUE_KEYS
        .contains(&key)
        .then_some(BootstrapSensitivity::Redacted)
}

/// An opaque, stable digest of one validated effective bootstrap identity.
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub struct BootstrapConfigDigest(u64);

impl fmt::Debug for BootstrapConfigDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for BootstrapConfigDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// One redacted effective scalar and its bounded winning source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EffectiveBootstrapEntry {
    key: BootstrapConfigKey,
    source: BootstrapValueSource,
    sensitivity: BootstrapSensitivity,
}

impl EffectiveBootstrapEntry {
    /// The bounded schema key; no raw value is retained here.
    pub fn key(self) -> BootstrapConfigKey {
        self.key
    }

    /// The bounded winning layer.
    pub fn source(self) -> BootstrapValueSource {
        self.source
    }

    /// The schema-owned disclosure policy.
    pub fn sensitivity(self) -> BootstrapSensitivity {
        self.sensitivity
    }
}

/// One redacted effective extended value and its bounded winning source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExtendedBootstrapEntry {
    key: BootstrapExtendedKey,
    source: BootstrapValueSource,
    sensitivity: BootstrapSensitivity,
}

impl ExtendedBootstrapEntry {
    /// The bounded schema key; no raw value is retained here.
    pub fn key(self) -> BootstrapExtendedKey {
        self.key
    }

    /// The bounded winning layer.
    pub fn source(self) -> BootstrapValueSource {
        self.source
    }

    /// The schema-owned disclosure policy.
    pub fn sensitivity(self) -> BootstrapSensitivity {
        self.sensitivity
    }
}

/// Stable, entirely redacted metadata for an effective bootstrap configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EffectiveBootstrapSummary {
    schema: BootstrapSchemaVersion,
    digest: BootstrapConfigDigest,
    entries: [EffectiveBootstrapEntry; 8],
    extended_entries: Vec<ExtendedBootstrapEntry>,
}

impl EffectiveBootstrapSummary {
    /// The supported schema identity.
    pub fn schema(&self) -> BootstrapSchemaVersion {
        self.schema
    }

    /// The opaque digest of the validated typed values.
    pub fn digest(&self) -> BootstrapConfigDigest {
        self.digest
    }

    /// Every original scalar key and its bounded source in canonical schema order.
    pub fn entries(&self) -> &[EffectiveBootstrapEntry; 8] {
        &self.entries
    }

    /// Every extended key and its bounded source, in canonical order.
    pub fn extended_entries(&self) -> &[ExtendedBootstrapEntry] {
        &self.extended_entries
    }
}

/// Immutable reporting and comparison identity derived from a validated bootstrap plan.
#[derive(Clone, Eq, PartialEq)]
pub struct EffectiveBootstrapConfig {
    summary: EffectiveBootstrapSummary,
    pub(super) identity: EffectiveIdentity,
}

impl EffectiveBootstrapConfig {
    /// Stable redacted schema, digest, and source metadata.
    pub fn summary(&self) -> &EffectiveBootstrapSummary {
        &self.summary
    }

    /// The opaque stable digest.
    pub fn digest(&self) -> BootstrapConfigDigest {
        self.summary.digest
    }

    /// Every original scalar key and bounded source in canonical schema order.
    pub fn entries(&self) -> &[EffectiveBootstrapEntry; 8] {
        &self.summary.entries
    }

    /// Every extended key and its bounded source, in canonical order.
    pub fn extended_entries(&self) -> &[ExtendedBootstrapEntry] {
        &self.summary.extended_entries
    }
}

impl fmt::Debug for EffectiveBootstrapConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EffectiveBootstrapConfig")
            .field("summary", &self.summary)
            .field("values", &"<redacted>")
            .finish()
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(super) struct EffectiveIdentity {
    schema: BootstrapSchemaVersion,
    database_path: PathBuf,
    listen: SocketAddr,
    grpc_listen: SocketAddr,
    logging_filter: String,
    logging_format: BootstrapLogFormat,
    logging_destination: BootstrapLogDestination,
    default_query_deadline: Duration,
    max_query_deadline: Duration,
    shutdown: BootstrapShutdownLimits,
    close_time_limit: Duration,
    backup_root: Option<PathBuf>,
    log_file: super::LogFileSettings,
    slow_client_timeout: Duration,
    query_threads: Option<u64>,
    query_extra_threads: Option<u64>,
    memory_limit_mib: u64,
    cache_mib: Option<u64>,
}

impl EffectiveIdentity {
    pub(super) fn differs_at(&self, other: &Self, key: BootstrapConfigKey) -> bool {
        match key {
            BootstrapConfigKey::ConfigVersion => self.schema != other.schema,
            BootstrapConfigKey::ServerListen => self.listen != other.listen,
            BootstrapConfigKey::DatabasePath => self.database_path != other.database_path,
            BootstrapConfigKey::LoggingFilter => self.logging_filter != other.logging_filter,
            BootstrapConfigKey::LoggingFormat => self.logging_format != other.logging_format,
            BootstrapConfigKey::LoggingDestination => {
                self.logging_destination != other.logging_destination
            }
            BootstrapConfigKey::QueryDefaultDeadlineMs => {
                self.default_query_deadline != other.default_query_deadline
            }
            BootstrapConfigKey::QueryMaxDeadlineMs => {
                self.max_query_deadline != other.max_query_deadline
            }
            BootstrapConfigKey::Root
            | BootstrapConfigKey::Server
            | BootstrapConfigKey::Database
            | BootstrapConfigKey::Logging
            | BootstrapConfigKey::Query => false,
        }
    }

    pub(super) fn differs_at_extended(&self, other: &Self, key: BootstrapExtendedKey) -> bool {
        match key.slot() {
            ExtendedSlot::GrpcListen => self.grpc_listen != other.grpc_listen,
            ExtendedSlot::Shutdown(place) => self.shutdown.0[place] != other.shutdown.0[place],
            ExtendedSlot::CloseTimeLimit => self.close_time_limit != other.close_time_limit,
            ExtendedSlot::BackupRoot => self.backup_root != other.backup_root,
            ExtendedSlot::LogFile => self.log_file.file != other.log_file.file,
            ExtendedSlot::LogFileMaxMib => self.log_file.max_mib != other.log_file.max_mib,
            ExtendedSlot::LogFiles => self.log_file.files != other.log_file.files,
            ExtendedSlot::SlowClientTimeout => {
                self.slow_client_timeout != other.slow_client_timeout
            }
            ExtendedSlot::QueryThreads => self.query_threads != other.query_threads,
            ExtendedSlot::QueryExtraThreads => {
                self.query_extra_threads != other.query_extra_threads
            }
            ExtendedSlot::MemoryLimit => self.memory_limit_mib != other.memory_limit_mib,
            ExtendedSlot::Cache => self.cache_mib != other.cache_mib,
        }
    }

    fn digest(&self) -> BootstrapConfigDigest {
        let mut digest = StableDigest::new();
        digest.field(b"grax.bootstrap.effective.v1");
        for (index, key) in SCHEMA_V1_VALUE_KEYS.into_iter().enumerate() {
            digest.field(&[index as u8]);
            match key {
                BootstrapConfigKey::ConfigVersion => digest.field(&[match self.schema {
                    BootstrapSchemaVersion::V1 => 1,
                }]),
                BootstrapConfigKey::ServerListen => {
                    digest.field(self.listen.to_string().as_bytes())
                }
                BootstrapConfigKey::DatabasePath => digest.os_field(self.database_path.as_os_str()),
                BootstrapConfigKey::LoggingFilter => digest.field(self.logging_filter.as_bytes()),
                BootstrapConfigKey::LoggingFormat => digest.field(&[match self.logging_format {
                    BootstrapLogFormat::Compact => 1,
                    BootstrapLogFormat::Json => 2,
                }]),
                BootstrapConfigKey::LoggingDestination => {
                    digest.field(&[match self.logging_destination {
                        BootstrapLogDestination::Stderr => 1,
                        BootstrapLogDestination::Stdout => 2,
                        BootstrapLogDestination::File => 3,
                    }]);
                }
                BootstrapConfigKey::QueryDefaultDeadlineMs => {
                    digest.duration_field(self.default_query_deadline)
                }
                BootstrapConfigKey::QueryMaxDeadlineMs => {
                    digest.duration_field(self.max_query_deadline)
                }
                BootstrapConfigKey::Root
                | BootstrapConfigKey::Server
                | BootstrapConfigKey::Database
                | BootstrapConfigKey::Logging
                | BootstrapConfigKey::Query => {
                    unreachable!("the scalar schema inventory contains no section key")
                }
            }
        }
        for (index, key) in EXTENDED_VALUE_KEYS.into_iter().enumerate() {
            // Hashed only when set, or set away from the default, so a configuration without it
            // keeps the digest it had.
            let unset = match key.slot() {
                ExtendedSlot::BackupRoot => self.backup_root.is_none(),
                ExtendedSlot::SlowClientTimeout => {
                    self.slow_client_timeout == DEFAULT_SLOW_CLIENT_TIMEOUT
                }
                ExtendedSlot::QueryThreads => self.query_threads.is_none(),
                ExtendedSlot::QueryExtraThreads => self.query_extra_threads.is_none(),
                ExtendedSlot::MemoryLimit => self.memory_limit_mib == DEFAULT_MEMORY_LIMIT_MIB,
                ExtendedSlot::Cache => self.cache_mib.is_none(),
                ExtendedSlot::LogFile => self.log_file.file.is_none(),
                ExtendedSlot::LogFileMaxMib => self.log_file.max_mib.is_none(),
                ExtendedSlot::LogFiles => self.log_file.files.is_none(),
                _ => false,
            };
            if unset {
                continue;
            }
            digest.field(&[(SCHEMA_V1_VALUE_KEYS.len() + index) as u8]);
            match key.slot() {
                ExtendedSlot::GrpcListen => digest.field(self.grpc_listen.to_string().as_bytes()),
                ExtendedSlot::Shutdown(place) => digest.duration_field(self.shutdown.0[place]),
                ExtendedSlot::CloseTimeLimit => digest.duration_field(self.close_time_limit),
                ExtendedSlot::SlowClientTimeout => digest.duration_field(self.slow_client_timeout),
                ExtendedSlot::QueryThreads => {
                    if let Some(threads) = self.query_threads {
                        digest.field(&threads.to_le_bytes());
                    }
                }
                ExtendedSlot::QueryExtraThreads => {
                    if let Some(extra) = self.query_extra_threads {
                        digest.field(&extra.to_le_bytes());
                    }
                }
                ExtendedSlot::MemoryLimit => digest.field(&self.memory_limit_mib.to_le_bytes()),
                ExtendedSlot::Cache => {
                    if let Some(cache) = self.cache_mib {
                        digest.field(&cache.to_le_bytes());
                    }
                }
                ExtendedSlot::BackupRoot => {
                    if let Some(root) = &self.backup_root {
                        digest.os_field(root.as_os_str());
                    }
                }
                ExtendedSlot::LogFile => {
                    if let Some(file) = &self.log_file.file {
                        digest.os_field(file.as_os_str());
                    }
                }
                ExtendedSlot::LogFileMaxMib => {
                    if let Some(size) = self.log_file.max_mib {
                        digest.field(&size.to_le_bytes());
                    }
                }
                ExtendedSlot::LogFiles => {
                    if let Some(files) = self.log_file.files {
                        digest.field(&files.to_le_bytes());
                    }
                }
            }
        }
        BootstrapConfigDigest(digest.finish())
    }
}

impl ValidatedBootstrapPlan {
    /// Derive immutable redacted reporting/comparison state from this validated plan.
    pub fn effective_config(&self) -> EffectiveBootstrapConfig {
        let config = self.resolved_config();
        let identity = EffectiveIdentity {
            schema: config.config_version(),
            database_path: self.database_path().as_path().to_path_buf(),
            listen: config.listen(),
            grpc_listen: config.grpc_listen,
            logging_filter: config.logging().filter().to_owned(),
            logging_format: config.logging().format(),
            logging_destination: config.logging().destination(),
            default_query_deadline: config.default_query_deadline(),
            max_query_deadline: config.max_query_deadline(),
            shutdown: config.shutdown,
            close_time_limit: config.close_time_limit,
            backup_root: config.backup_root.clone(),
            log_file: config.log_file.clone(),
            slow_client_timeout: config.slow_client_timeout,
            query_threads: config.query_threads,
            query_extra_threads: config.query_extra_threads,
            memory_limit_mib: config.memory_limit_mib,
            cache_mib: config.cache_mib,
        };
        let entries = SCHEMA_V1_VALUE_KEYS.map(|key| EffectiveBootstrapEntry {
            key,
            source: self
                .source_for(key)
                .expect("the scalar schema inventory and resolver provenance must stay aligned"),
            sensitivity: bootstrap_sensitivity(key)
                .expect("every scalar schema key must own a sensitivity policy"),
        });
        let extended_entries = EXTENDED_VALUE_KEYS
            .into_iter()
            .map(|key| ExtendedBootstrapEntry {
                key,
                source: self.extended_source_for(key),
                sensitivity: BootstrapSensitivity::Redacted,
            })
            .collect();
        let summary = EffectiveBootstrapSummary {
            schema: identity.schema,
            digest: identity.digest(),
            entries,
            extended_entries,
        };
        EffectiveBootstrapConfig { summary, identity }
    }
}

struct StableDigest(u64);

impl StableDigest {
    fn new() -> Self {
        Self(FNV_OFFSET_BASIS)
    }

    fn field(&mut self, bytes: &[u8]) {
        self.bytes(&(bytes.len() as u64).to_le_bytes());
        self.bytes(bytes);
    }

    fn duration_field(&mut self, duration: Duration) {
        self.field(&duration.as_secs().to_le_bytes());
        self.field(&duration.subsec_nanos().to_le_bytes());
    }

    #[cfg(unix)]
    fn os_field(&mut self, value: &OsStr) {
        use std::os::unix::ffi::OsStrExt;
        self.field(value.as_bytes());
    }

    #[cfg(windows)]
    fn os_field(&mut self, value: &OsStr) {
        use std::os::windows::ffi::OsStrExt;
        let units: Vec<u8> = value.encode_wide().flat_map(u16::to_le_bytes).collect();
        self.field(&units);
    }

    fn bytes(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(FNV_PRIME);
        }
    }

    fn finish(self) -> u64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

    use super::*;
    use crate::bootstrap::{
        resolve_and_validate_bootstrap, BootstrapOverride, BootstrapResolutionContext,
    };

    struct Fixture(PathBuf, TemporaryCleanupAuthority);

    impl Fixture {
        fn new() -> Self {
            static ID: AtomicUsize = AtomicUsize::new(0);
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!(
                    "s3af-effective-{}",
                    ID.fetch_add(1, Ordering::Relaxed)
                ))
                .unwrap(),
            );
            let path = cleanup.path().unwrap().parent().unwrap().join("fixture");
            fs::create_dir_all(&path).unwrap();
            Self(path, cleanup)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
            let _ = self.1.checked_cleanup();
        }
    }

    #[test]
    fn effective_output_is_ordered_schema_owned_and_contains_no_source_value() {
        let fixture = Fixture::new();
        let file_sentinel = "file_sentinel";
        let environment_sentinel = "environment_sentinel";
        let cli_sentinel = "cli_sentinel";
        let path_sentinel = "path_sentinel.db";
        let file = format!(
            "config_version = 1\n[server]\nlisten = \"127.0.0.1:7111\"\n[database]\npath = \"{path_sentinel}\"\n[logging]\nfilter = \"{file_sentinel}=debug\"\nformat = \"compact\"\ndestination = \"stderr\"\n[query]\ndefault_deadline_ms = 31\nmax_deadline_ms = 310\n"
        );
        let config_path = fixture.0.join("grax.toml");
        std::fs::File::create(&config_path).unwrap();
        let file_plan = resolve_and_validate_bootstrap(
            BootstrapResolutionContext::SelectedFile {
                contents: &file,
                path: &config_path,
            },
            &[],
            &[],
        )
        .unwrap();
        let environment_value = format!("{environment_sentinel}=info");
        let environment = [BootstrapOverride::new("logging.filter", &environment_value)];
        let environment_plan = resolve_and_validate_bootstrap(
            BootstrapResolutionContext::InvocationDirectory(&fixture.0),
            &environment,
            &[],
        )
        .unwrap();
        let cli_value = format!("{cli_sentinel}=trace");
        let cli = [BootstrapOverride::new("logging.filter", &cli_value)];
        let cli_plan = resolve_and_validate_bootstrap(
            BootstrapResolutionContext::InvocationDirectory(&fixture.0),
            &[],
            &cli,
        )
        .unwrap();

        let file_effective = file_plan.effective_config();
        let environment_effective = environment_plan.effective_config();
        let cli_effective = cli_plan.effective_config();
        assert_eq!(
            file_effective.summary().schema(),
            BootstrapSchemaVersion::V1
        );
        assert_eq!(
            file_effective.entries().map(EffectiveBootstrapEntry::key),
            SCHEMA_V1_VALUE_KEYS
        );
        assert!(file_effective
            .entries()
            .iter()
            .all(|entry| entry.sensitivity() == BootstrapSensitivity::Redacted));
        for (effective, source) in [
            (&file_effective, BootstrapValueSource::SelectedFile),
            (&environment_effective, BootstrapValueSource::Environment),
            (&cli_effective, BootstrapValueSource::Cli),
        ] {
            assert_eq!(
                effective
                    .entries()
                    .iter()
                    .find(|entry| entry.key() == BootstrapConfigKey::LoggingFilter)
                    .unwrap()
                    .source(),
                source
            );
        }
        let rendered = format!(
            "{file_effective:?} {:?} {:?} {} {environment_effective:?} {:?} {} {cli_effective:?} {:?} {}",
            file_effective.summary(),
            file_effective.entries(),
            file_effective.digest(),
            environment_effective.summary(),
            environment_effective.digest(),
            cli_effective.summary(),
            cli_effective.digest(),
        );
        for sentinel in [
            file_sentinel,
            environment_sentinel,
            cli_sentinel,
            path_sentinel,
            "127.0.0.1:7111",
        ] {
            assert!(!rendered.contains(sentinel), "leaked {sentinel}");
        }
        assert_eq!(format!("{}", file_effective.digest()).len(), 16);
    }

    #[test]
    fn equivalent_validated_inputs_have_stable_digest_and_source_summary() {
        let fixture = Fixture::new();
        let context = BootstrapResolutionContext::InvocationDirectory(&fixture.0);
        let first = resolve_and_validate_bootstrap(context, &[], &[])
            .unwrap()
            .effective_config();
        let second = resolve_and_validate_bootstrap(context, &[], &[])
            .unwrap()
            .effective_config();
        assert_eq!(first, second);
        assert_eq!(first.digest(), second.digest());
        assert_eq!(first.summary(), second.summary());
    }

    #[cfg(unix)]
    #[test]
    fn stable_digest_has_a_locked_schema_v1_vector() {
        let identity = EffectiveIdentity {
            schema: BootstrapSchemaVersion::V1,
            database_path: PathBuf::from("/stable/vector.db"),
            listen: ([127, 0, 0, 1], 7474).into(),
            grpc_listen: ([127, 0, 0, 1], 7475).into(),
            logging_filter: "grax_server=info".to_owned(),
            logging_format: BootstrapLogFormat::Compact,
            logging_destination: BootstrapLogDestination::Stderr,
            default_query_deadline: Duration::from_millis(30_000),
            max_query_deadline: Duration::from_millis(300_000),
            shutdown: BootstrapShutdownLimits(
                [30_000, 30_000, 5_000, 5_000].map(Duration::from_millis),
            ),
            close_time_limit: Duration::from_millis(30_000),
            backup_root: None,
            log_file: Default::default(),
            slow_client_timeout: DEFAULT_SLOW_CLIENT_TIMEOUT,
            query_threads: None,
            query_extra_threads: None,
            memory_limit_mib: DEFAULT_MEMORY_LIMIT_MIB,
            cache_mib: None,
        };
        assert_eq!(format!("{}", identity.digest()), "d3821a215430d333");
    }

    #[test]
    fn every_mutable_scalar_changes_the_stable_digest() {
        let fixture = Fixture::new();
        let context = BootstrapResolutionContext::InvocationDirectory(&fixture.0);
        let baseline = resolve_and_validate_bootstrap(context, &[], &[])
            .unwrap()
            .effective_config();
        let cases = [
            ("server.listen", "127.0.0.1:7475"),
            ("database.path", "other.db"),
            ("logging.filter", "grax_server=debug"),
            ("logging.format", "json"),
            ("logging.destination", "stdout"),
            ("query.default_deadline_ms", "31000"),
            ("query.max_deadline_ms", "301000"),
        ];
        for (key, value) in cases {
            let overrides = [BootstrapOverride::new(key, value)];
            let changed = resolve_and_validate_bootstrap(context, &[], &overrides)
                .unwrap()
                .effective_config();
            assert_ne!(baseline.digest(), changed.digest(), "digest ignored {key}");
        }
    }

    #[test]
    fn projection_and_comparison_support_code_emit_no_logs() {
        let fixture = Fixture::new();
        let capture = crate::querylog_capture::begin_session();
        tracing::event!(
            target: "grax_server::bootstrap::capture_control",
            tracing::Level::INFO,
            marker = "bootstrap-capture-control"
        );
        let control = capture.events();
        assert_eq!(control.len(), 1, "bootstrap log capture must be active");
        assert_eq!(
            control[0].get("marker").map(String::as_str),
            Some("bootstrap-capture-control")
        );

        let sentinel = "bootstrap_log_capture_sentinel=debug";
        let overrides = [BootstrapOverride::new("logging.filter", sentinel)];
        let plan = resolve_and_validate_bootstrap(
            BootstrapResolutionContext::InvocationDirectory(&fixture.0),
            &[],
            &overrides,
        )
        .unwrap();
        let active = plan.effective_config();
        let _ = super::super::compare_restart_required(&active, &active);
        let failure_sentinel = "bootstrap_log_failure_sentinel[";
        let invalid = [BootstrapOverride::new("logging.filter", failure_sentinel)];
        assert!(resolve_and_validate_bootstrap(
            BootstrapResolutionContext::InvocationDirectory(&fixture.0),
            &[],
            &invalid,
        )
        .is_err());

        let events = capture.events();
        let rendered = format!("{events:?}");
        assert!(events.len() == 1, "unexpected bootstrap log: {rendered}");
        assert!(!rendered.contains(sentinel));
        assert!(!rendered.contains(failure_sentinel));
    }
}
