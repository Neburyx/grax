use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::overrides::{decode_overrides, DecodedOverrides};
use super::parser::{ExtendedSlot, SHUTDOWN_KEY_COUNT};
use super::{
    BootstrapConfig, BootstrapConfigKey, BootstrapExtendedKey, BootstrapFileLayer,
    BootstrapLogDestination, BootstrapLogFormat, BootstrapLogging, BootstrapOverride,
    BootstrapOverrideError, BootstrapOverrideSource,
};

/// The bounded winning layer for one schema-v1 value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BootstrapValueSource {
    /// Safe compiled defaults.
    CompiledDefault,
    /// The sole already-parsed selected file.
    SelectedFile,
    /// Already-captured allowlisted environment input.
    Environment,
    /// Already-captured explicit CLI input.
    Cli,
}

/// A complete layered candidate that has not yet passed path and semantic validation.
#[derive(Clone, Eq, PartialEq)]
pub struct ResolvedBootstrapCandidate {
    config: BootstrapConfig,
    sources: [BootstrapValueSource; 8],
    grpc_listen_source: BootstrapValueSource,
    shutdown_sources: [BootstrapValueSource; SHUTDOWN_KEY_COUNT],
    close_time_limit_source: BootstrapValueSource,
    backup_root_source: BootstrapValueSource,
    log_file_sources: [BootstrapValueSource; 3],
    slow_client_timeout_source: BootstrapValueSource,
    query_threads_source: BootstrapValueSource,
    query_extra_threads_source: BootstrapValueSource,
    memory_limit_source: BootstrapValueSource,
    cache_source: BootstrapValueSource,
}

impl ResolvedBootstrapCandidate {
    /// Return bounded provenance for a value key; sections and the root have none.
    pub fn source_for(&self, key: BootstrapConfigKey) -> Option<BootstrapValueSource> {
        source_index(key).map(|index| self.sources[index])
    }

    pub(super) fn extended_source_for(&self, key: BootstrapExtendedKey) -> BootstrapValueSource {
        match key.slot() {
            ExtendedSlot::GrpcListen => self.grpc_listen_source,
            ExtendedSlot::Shutdown(place) => self.shutdown_sources[place],
            ExtendedSlot::CloseTimeLimit => self.close_time_limit_source,
            ExtendedSlot::BackupRoot => self.backup_root_source,
            ExtendedSlot::SlowClientTimeout => self.slow_client_timeout_source,
            ExtendedSlot::QueryThreads => self.query_threads_source,
            ExtendedSlot::QueryExtraThreads => self.query_extra_threads_source,
            ExtendedSlot::MemoryLimit => self.memory_limit_source,
            ExtendedSlot::Cache => self.cache_source,
            ExtendedSlot::LogFile => self.log_file_sources[0],
            ExtendedSlot::LogFileMaxMib => self.log_file_sources[1],
            ExtendedSlot::LogFiles => self.log_file_sources[2],
        }
    }

    /// Replace a configured backup root by the form validation resolved it to.
    pub(super) fn resolve_backup_root(&mut self, resolved: PathBuf) {
        self.config.backup_root = Some(resolved);
    }

    /// A relative log file is taken from the selected file's directory where that file names it,
    /// and from the invocation directory otherwise. Its directory is made canonical where it can
    /// be; the file itself is not followed.
    pub(super) fn resolve_log_file(
        &mut self,
        selected_folder: Option<&Path>,
        invocation_directory: Option<&Path>,
    ) {
        let base = if self.log_file_sources[0] == BootstrapValueSource::SelectedFile {
            selected_folder
        } else {
            invocation_directory
        };
        let Some(file) = &mut self.config.log_file.file else {
            return;
        };
        if file.as_os_str().is_empty() {
            return;
        }
        let path = base.map_or_else(|| file.clone(), |base| base.join(&file));
        let canonical = path
            .parent()
            .and_then(|folder| std::fs::canonicalize(folder).ok())
            .zip(path.file_name())
            .map(|(folder, name)| folder.join(name));
        *file = canonical.unwrap_or(path);
    }

    pub(super) fn config(&self) -> &BootstrapConfig {
        &self.config
    }
}

impl fmt::Debug for ResolvedBootstrapCandidate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedBootstrapCandidate")
            .field("config", &self.config)
            .field("sources", &self.sources)
            .field("grpc_listen_source", &self.grpc_listen_source)
            .field("shutdown_sources", &self.shutdown_sources)
            .field("close_time_limit_source", &self.close_time_limit_source)
            .field("backup_root_source", &self.backup_root_source)
            .field(
                "slow_client_timeout_source",
                &self.slow_client_timeout_source,
            )
            .field("query_threads_source", &self.query_threads_source)
            .field(
                "query_extra_threads_source",
                &self.query_extra_threads_source,
            )
            .field("memory_limit_source", &self.memory_limit_source)
            .field("cache_source", &self.cache_source)
            .finish()
    }
}

/// Resolve defaults, an optional file, environment, and CLI in fixed low-to-high order.
pub fn resolve_bootstrap_layers(
    file: Option<&BootstrapFileLayer>,
    environment: &[BootstrapOverride<'_>],
    cli: &[BootstrapOverride<'_>],
) -> Result<ResolvedBootstrapCandidate, BootstrapOverrideError> {
    let environment = decode_overrides(BootstrapOverrideSource::Environment, environment)?;
    let cli = decode_overrides(BootstrapOverrideSource::Cli, cli)?;
    let mut working = Working::defaults();
    if let Some(file) = file {
        working.apply_file(file);
    }
    working.apply_decoded(environment, BootstrapValueSource::Environment);
    working.apply_decoded(cli, BootstrapValueSource::Cli);
    Ok(working.finish())
}

struct Working {
    version: super::BootstrapSchemaVersion,
    listen: SocketAddr,
    database_path: PathBuf,
    log_filter: String,
    log_format: BootstrapLogFormat,
    log_destination: BootstrapLogDestination,
    default_deadline: Duration,
    max_deadline: Duration,
    sources: [BootstrapValueSource; 8],
    grpc_listen: SocketAddr,
    grpc_listen_source: BootstrapValueSource,
    shutdown: [Duration; SHUTDOWN_KEY_COUNT],
    close_time_limit: Duration,
    shutdown_sources: [BootstrapValueSource; SHUTDOWN_KEY_COUNT],
    close_time_limit_source: BootstrapValueSource,
    backup_root: Option<PathBuf>,
    backup_root_source: BootstrapValueSource,
    log_file: super::LogFileSettings,
    log_file_sources: [BootstrapValueSource; 3],
    slow_client_timeout: Duration,
    slow_client_timeout_source: BootstrapValueSource,
    query_threads: Option<u64>,
    query_threads_source: BootstrapValueSource,
    query_extra_threads: Option<u64>,
    query_extra_threads_source: BootstrapValueSource,
    memory_limit_mib: u64,
    memory_limit_source: BootstrapValueSource,
    cache_mib: Option<u64>,
    cache_source: BootstrapValueSource,
}

impl Working {
    fn defaults() -> Self {
        let defaults = BootstrapConfig::default();
        Self {
            version: defaults.config_version(),
            listen: defaults.listen(),
            database_path: defaults.database_path().to_path_buf(),
            log_filter: defaults.logging().filter().to_owned(),
            log_format: defaults.logging().format(),
            log_destination: defaults.logging().destination(),
            default_deadline: defaults.default_query_deadline(),
            max_deadline: defaults.max_query_deadline(),
            sources: [BootstrapValueSource::CompiledDefault; 8],
            grpc_listen: defaults.grpc_listen,
            grpc_listen_source: BootstrapValueSource::CompiledDefault,
            shutdown: defaults.shutdown.0,
            shutdown_sources: [BootstrapValueSource::CompiledDefault; SHUTDOWN_KEY_COUNT],
            close_time_limit: defaults.close_time_limit,
            close_time_limit_source: BootstrapValueSource::CompiledDefault,
            backup_root: None,
            backup_root_source: BootstrapValueSource::CompiledDefault,
            log_file: super::LogFileSettings::default(),
            log_file_sources: [BootstrapValueSource::CompiledDefault; 3],
            slow_client_timeout: defaults.slow_client_timeout,
            slow_client_timeout_source: BootstrapValueSource::CompiledDefault,
            query_threads: defaults.query_threads,
            query_threads_source: BootstrapValueSource::CompiledDefault,
            query_extra_threads: None,
            query_extra_threads_source: BootstrapValueSource::CompiledDefault,
            memory_limit_mib: defaults.memory_limit_mib,
            memory_limit_source: BootstrapValueSource::CompiledDefault,
            cache_mib: None,
            cache_source: BootstrapValueSource::CompiledDefault,
        }
    }

    fn apply_file(&mut self, file: &BootstrapFileLayer) {
        self.version = file.config_version();
        self.sources[0] = BootstrapValueSource::SelectedFile;
        if let Some(value) = file.server().listen() {
            self.listen = value;
            self.sources[1] = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.server().grpc_listen() {
            self.grpc_listen = value;
            self.grpc_listen_source = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.server().slow_client_timeout_ms() {
            self.slow_client_timeout = Duration::from_millis(value);
            self.slow_client_timeout_source = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.database().path() {
            self.database_path = value.to_path_buf();
            self.sources[2] = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.logging().filter() {
            self.log_filter = value.to_owned();
            self.sources[3] = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.logging().format() {
            self.log_format = value;
            self.sources[4] = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.logging().destination() {
            self.log_destination = value;
            self.sources[5] = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.logging().file() {
            self.log_file.file = Some(value.to_path_buf());
            self.log_file_sources[0] = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.logging().file_max_mib() {
            self.log_file.max_mib = Some(value);
            self.log_file_sources[1] = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.logging().files() {
            self.log_file.files = Some(value);
            self.log_file_sources[2] = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.query().default_deadline_ms() {
            self.default_deadline = Duration::from_millis(value);
            self.sources[6] = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.query().max_deadline_ms() {
            self.max_deadline = Duration::from_millis(value);
            self.sources[7] = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.query().threads() {
            self.query_threads = Some(value);
            self.query_threads_source = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.query().extra_threads() {
            self.query_extra_threads = Some(value);
            self.query_extra_threads_source = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.storage().memory_limit_mib() {
            self.memory_limit_mib = value;
            self.memory_limit_source = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.storage().cache_mib() {
            self.cache_mib = Some(value);
            self.cache_source = BootstrapValueSource::SelectedFile;
        }
        self.apply_shutdown(file.shutdown().ms, BootstrapValueSource::SelectedFile);
        if let Some(value) = file.storage().close_time_limit_ms() {
            self.close_time_limit = Duration::from_millis(value);
            self.close_time_limit_source = BootstrapValueSource::SelectedFile;
        }
        if let Some(value) = file.storage().backup_root() {
            self.backup_root = Some(value.to_path_buf());
            self.backup_root_source = BootstrapValueSource::SelectedFile;
        }
    }

    fn apply_shutdown(
        &mut self,
        layer: [Option<u64>; SHUTDOWN_KEY_COUNT],
        source: BootstrapValueSource,
    ) {
        for (place, value) in layer.into_iter().enumerate() {
            if let Some(value) = value {
                self.shutdown[place] = Duration::from_millis(value);
                self.shutdown_sources[place] = source;
            }
        }
    }

    fn apply_decoded(&mut self, layer: DecodedOverrides, source: BootstrapValueSource) {
        macro_rules! apply {
            ($field:expr, $target:ident, $index:expr) => {
                if let Some(value) = $field {
                    self.$target = value;
                    self.sources[$index] = source;
                }
            };
        }
        apply!(layer.listen, listen, 1);
        if let Some(value) = layer.grpc_listen {
            self.grpc_listen = value;
            self.grpc_listen_source = source;
        }
        if let Some(value) = layer.slow_client_timeout_ms {
            self.slow_client_timeout = Duration::from_millis(value);
            self.slow_client_timeout_source = source;
        }
        apply!(layer.database_path, database_path, 2);
        apply!(layer.log_filter, log_filter, 3);
        apply!(layer.log_format, log_format, 4);
        apply!(layer.log_destination, log_destination, 5);
        if let Some(value) = layer.log_file {
            self.log_file.file = Some(value);
            self.log_file_sources[0] = source;
        }
        if let Some(value) = layer.default_deadline_ms {
            self.default_deadline = Duration::from_millis(value);
            self.sources[6] = source;
        }
        if let Some(value) = layer.max_deadline_ms {
            self.max_deadline = Duration::from_millis(value);
            self.sources[7] = source;
        }
        self.apply_shutdown(layer.shutdown_ms, source);
    }

    fn finish(mut self) -> ResolvedBootstrapCandidate {
        // A maximum set below the built-in default lowers that default with it. A default that was
        // set is left as written, and validation refuses it if it exceeds the maximum.
        if self.sources[6] == BootstrapValueSource::CompiledDefault {
            self.default_deadline = self.default_deadline.min(self.max_deadline);
        }
        let mut config = BootstrapConfig::new(
            self.version,
            self.database_path,
            self.listen,
            BootstrapLogging::new(self.log_filter, self.log_format, self.log_destination),
            self.default_deadline,
            self.max_deadline,
        );
        config.grpc_listen = self.grpc_listen;
        config.shutdown = super::BootstrapShutdownLimits(self.shutdown);
        config.close_time_limit = self.close_time_limit;
        config.backup_root = self.backup_root;
        config.log_file = self.log_file;
        config.slow_client_timeout = self.slow_client_timeout;
        config.query_threads = self.query_threads;
        config.query_extra_threads = self.query_extra_threads;
        config.memory_limit_mib = self.memory_limit_mib;
        config.cache_mib = self.cache_mib;
        ResolvedBootstrapCandidate {
            config,
            sources: self.sources,
            grpc_listen_source: self.grpc_listen_source,
            shutdown_sources: self.shutdown_sources,
            close_time_limit_source: self.close_time_limit_source,
            backup_root_source: self.backup_root_source,
            log_file_sources: self.log_file_sources,
            slow_client_timeout_source: self.slow_client_timeout_source,
            query_threads_source: self.query_threads_source,
            query_extra_threads_source: self.query_extra_threads_source,
            memory_limit_source: self.memory_limit_source,
            cache_source: self.cache_source,
        }
    }
}

fn source_index(key: BootstrapConfigKey) -> Option<usize> {
    Some(match key {
        BootstrapConfigKey::ConfigVersion => 0,
        BootstrapConfigKey::ServerListen => 1,
        BootstrapConfigKey::DatabasePath => 2,
        BootstrapConfigKey::LoggingFilter => 3,
        BootstrapConfigKey::LoggingFormat => 4,
        BootstrapConfigKey::LoggingDestination => 5,
        BootstrapConfigKey::QueryDefaultDeadlineMs => 6,
        BootstrapConfigKey::QueryMaxDeadlineMs => 7,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::bootstrap::{
        BootstrapDatabaseLayer, BootstrapLoggingLayer, BootstrapQueryLayer, BootstrapSchemaVersion,
        BootstrapServerLayer,
    };

    const ENV: &[BootstrapOverride<'static>] = &[
        BootstrapOverride::new("server.listen", "127.0.0.1:2222"),
        BootstrapOverride::new("database.path", "env.db"),
        BootstrapOverride::new("logging.filter", "env"),
        BootstrapOverride::new("logging.format", "compact"),
        BootstrapOverride::new("logging.destination", "stderr"),
        BootstrapOverride::new("query.default_deadline_ms", "33"),
        BootstrapOverride::new("query.max_deadline_ms", "44"),
    ];
    const CLI: &[BootstrapOverride<'static>] = &[
        BootstrapOverride::new("server.listen", "127.0.0.1:3333"),
        BootstrapOverride::new("database.path", "cli.db"),
        BootstrapOverride::new("logging.filter", "cli"),
        BootstrapOverride::new("logging.format", "json"),
        BootstrapOverride::new("logging.destination", "stdout"),
        BootstrapOverride::new("query.default_deadline_ms", "55"),
        BootstrapOverride::new("query.max_deadline_ms", "66"),
    ];

    #[derive(Default)]
    struct Probes {
        database: AtomicUsize,
        listener: AtomicUsize,
    }

    fn guarded_resolve<'a>(
        file: Option<&BootstrapFileLayer>,
        environment: &[BootstrapOverride<'a>],
        cli: &[BootstrapOverride<'a>],
        probes: &Probes,
    ) -> Result<ResolvedBootstrapCandidate, BootstrapOverrideError> {
        let candidate = resolve_bootstrap_layers(file, environment, cli)?;
        probes.database.fetch_add(1, Ordering::Relaxed);
        probes.listener.fetch_add(1, Ordering::Relaxed);
        Ok(candidate)
    }

    fn file() -> BootstrapFileLayer {
        BootstrapFileLayer::new(
            BootstrapSchemaVersion::V1,
            BootstrapServerLayer::new(Some("127.0.0.1:1111".parse().unwrap())),
            BootstrapDatabaseLayer::new(Some("file.db".into())),
            BootstrapLoggingLayer::new(
                Some("file".into()),
                Some(BootstrapLogFormat::Json),
                Some(BootstrapLogDestination::Stdout),
            ),
            BootstrapQueryLayer::new(Some(11), Some(22)),
        )
    }

    #[test]
    fn a_lower_maximum_deadline_lowers_an_unset_default_with_it() {
        let max_only = [BootstrapOverride::new("query.max_deadline_ms", "20000")];
        let config = resolve_bootstrap_layers(None, &[], &max_only).unwrap();
        let server = config.config().server_config();
        assert_eq!(server.default_query_deadline, Duration::from_secs(20));
        assert_eq!(server.max_query_deadline, Duration::from_secs(20));
        server.validate_query_deadline_policy().unwrap();

        // A higher maximum leaves the built-in default alone, and a default that was set is kept
        // as written, so that a contradiction is still refused.
        let higher = [BootstrapOverride::new("query.max_deadline_ms", "400000")];
        let config = resolve_bootstrap_layers(None, &[], &higher).unwrap();
        assert_eq!(
            config.config().default_query_deadline(),
            Duration::from_secs(30)
        );
        let inverted = [
            BootstrapOverride::new("query.default_deadline_ms", "30000"),
            BootstrapOverride::new("query.max_deadline_ms", "20000"),
        ];
        for (environment, cli) in [(&inverted[..], &[][..]), (&inverted[..1], &inverted[1..])] {
            let config = resolve_bootstrap_layers(None, environment, cli).unwrap();
            config
                .config()
                .server_config()
                .validate_query_deadline_policy()
                .unwrap_err();
        }
    }

    #[test]
    fn s3a_f_every_key_obeys_every_layer_presence_combination() {
        for mask in 0_u8..8 {
            let file = file();
            let selected = (mask & 1 != 0).then_some(&file);
            let environment = if mask & 2 != 0 { ENV } else { &[] };
            let cli = if mask & 4 != 0 { CLI } else { &[] };
            let resolved = resolve_bootstrap_layers(selected, environment, cli).unwrap();
            let (winner, tag, port, default_ms, max_ms, format, destination) = if mask & 4 != 0 {
                (
                    BootstrapValueSource::Cli,
                    "cli",
                    3333,
                    55,
                    66,
                    BootstrapLogFormat::Json,
                    BootstrapLogDestination::Stdout,
                )
            } else if mask & 2 != 0 {
                (
                    BootstrapValueSource::Environment,
                    "env",
                    2222,
                    33,
                    44,
                    BootstrapLogFormat::Compact,
                    BootstrapLogDestination::Stderr,
                )
            } else if mask & 1 != 0 {
                (
                    BootstrapValueSource::SelectedFile,
                    "file",
                    1111,
                    11,
                    22,
                    BootstrapLogFormat::Json,
                    BootstrapLogDestination::Stdout,
                )
            } else {
                (
                    BootstrapValueSource::CompiledDefault,
                    "default",
                    7474,
                    30_000,
                    300_000,
                    BootstrapLogFormat::Compact,
                    BootstrapLogDestination::Stderr,
                )
            };
            for key in [
                BootstrapConfigKey::ServerListen,
                BootstrapConfigKey::DatabasePath,
                BootstrapConfigKey::LoggingFilter,
                BootstrapConfigKey::LoggingFormat,
                BootstrapConfigKey::LoggingDestination,
                BootstrapConfigKey::QueryDefaultDeadlineMs,
                BootstrapConfigKey::QueryMaxDeadlineMs,
            ] {
                assert_eq!(resolved.source_for(key), Some(winner));
            }
            let config = &resolved.config;
            assert_eq!(config.listen().port(), port);
            assert_eq!(
                config.database_path(),
                if tag == "default" {
                    Path::new("./grax.db")
                } else {
                    Path::new(match tag {
                        "file" => "file.db",
                        "env" => "env.db",
                        "cli" => "cli.db",
                        _ => unreachable!(),
                    })
                }
            );
            assert_eq!(
                config.logging().filter(),
                if tag == "default" { "info" } else { tag }
            );
            assert_eq!(config.logging().format(), format);
            assert_eq!(config.logging().destination(), destination);
            assert_eq!(
                config.default_query_deadline(),
                Duration::from_millis(default_ms)
            );
            assert_eq!(config.max_query_deadline(), Duration::from_millis(max_ms));
            assert_eq!(
                resolved,
                resolve_bootstrap_layers(selected, environment, cli).unwrap()
            );
            assert_eq!(
                resolved.source_for(BootstrapConfigKey::ConfigVersion),
                Some(if selected.is_some() {
                    BootstrapValueSource::SelectedFile
                } else {
                    BootstrapValueSource::CompiledDefault
                })
            );
        }
    }

    #[test]
    fn s3a_f_invalid_high_layers_never_fall_back_or_read_ambient_state() {
        let success = Probes::default();
        guarded_resolve(Some(&file()), ENV, CLI, &success).unwrap();
        assert_eq!(success.database.load(Ordering::Relaxed), 1);
        assert_eq!(success.listener.load(Ordering::Relaxed), 1);

        for bad in [
            vec![BootstrapOverride::new("RUST_LOG", "secret")],
            vec![BootstrapOverride::new("--config", "secret")],
            vec![BootstrapOverride::new("config_version", "1")],
            vec![BootstrapOverride::new("server.listen", "secret")],
            vec![
                BootstrapOverride::new("database.path", "a"),
                BootstrapOverride::new("database.path", "b"),
            ],
        ] {
            let probes = Probes::default();
            assert!(guarded_resolve(Some(&file()), ENV, &bad, &probes).is_err());
            assert_eq!(probes.database.load(Ordering::Relaxed), 0);
            assert_eq!(probes.listener.load(Ordering::Relaxed), 0);
        }
        let forbidden = ["std", "::env", "::"].concat();
        for source in [include_str!("resolver.rs"), include_str!("overrides.rs")] {
            let production = source.split_once("#[cfg(test)]").unwrap().0;
            assert!(!production.contains(&forbidden));
        }
    }
}
