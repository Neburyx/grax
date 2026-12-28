use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

use super::{
    BootstrapConfig, BootstrapLogDestination, BootstrapLogFormat, BootstrapLogging,
    BootstrapSchemaVersion, BootstrapShutdownLimits,
};

pub(super) const DEFAULT_GRPC_LISTEN: SocketAddr =
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7475);

pub(crate) const DEFAULT_SHUTDOWN_LIMITS: BootstrapShutdownLimits = BootstrapShutdownLimits([
    Duration::from_secs(30),
    Duration::from_secs(30),
    Duration::from_secs(5),
    Duration::from_secs(5),
]);

pub(super) const DEFAULT_CLOSE_TIME_LIMIT: Duration = Duration::from_secs(30);

pub(super) const DEFAULT_SLOW_CLIENT_TIMEOUT: Duration = Duration::from_secs(30);
/// The fewest cores where statements are split unless the file says otherwise, and into how many
/// threads.
const SPLIT_CORES: usize = 8;
const SPLIT_THREADS: u64 = 4;

/// `query.threads` where the file does not set it, from the cores the process may use (`None` where
/// that cannot be read) and `query.extra_threads` as set. Extra threads set too few for a split give
/// 1, so that the default causes no warning.
pub(super) fn default_query_threads(cores: Option<usize>, extra: Option<u64>) -> u64 {
    let needed = grax_query::LEAST_SPLIT_THREADS as u64 - 1;
    let enough = extra.is_none_or(|extra| extra >= needed);
    if enough && cores.is_some_and(|cores| cores >= SPLIT_CORES) {
        SPLIT_THREADS
    } else {
        1
    }
}
pub(super) const DEFAULT_MEMORY_LIMIT_MIB: u64 =
    (grax_storage::MemoryConfig::DEFAULT_TOTAL_CEILING >> 20) as u64;

impl Default for BootstrapConfig {
    fn default() -> Self {
        Self::new(
            BootstrapSchemaVersion::V1,
            PathBuf::from("./grax.db"),
            ([127, 0, 0, 1], 7474).into(),
            BootstrapLogging::new(
                "info",
                BootstrapLogFormat::Compact,
                BootstrapLogDestination::Stderr,
            ),
            Duration::from_millis(30_000),
            Duration::from_millis(300_000),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn s3a_e_defaults_are_deterministic_safe_and_projectable() {
        let first = BootstrapConfig::default();
        let second = BootstrapConfig::default();
        assert_eq!(first, second);
        assert_eq!(first.config_version(), BootstrapSchemaVersion::V1);
        assert_eq!(first.database_path(), Path::new("./grax.db"));
        assert_eq!(first.listen(), ([127, 0, 0, 1], 7474).into());
        assert_eq!(first.grpc_listen, ([127, 0, 0, 1], 7475).into());
        let shutdown = first.shutdown;
        assert_eq!(
            [
                shutdown.reader_drain(),
                shutdown.transport_join(),
                shutdown.runtime_teardown(),
                shutdown.log_join(),
            ],
            [30_000, 30_000, 5_000, 5_000].map(Duration::from_millis)
        );
        assert_eq!(first.close_time_limit, Duration::from_millis(30_000));
        assert_eq!(first.logging().filter(), "info");
        assert_eq!(first.logging().format(), BootstrapLogFormat::Compact);
        assert_eq!(
            first.logging().destination(),
            BootstrapLogDestination::Stderr
        );
        assert_eq!(
            first.default_query_deadline(),
            Duration::from_millis(30_000)
        );
        assert_eq!(first.max_query_deadline(), Duration::from_millis(300_000));

        let server = first.server_config();
        let server_defaults = crate::ServerConfig::default();
        assert_eq!(server.fingerprint(), server_defaults.fingerprint());

        let http = first.http_config();
        let http_defaults = crate::HttpConfig::default();
        assert_eq!(http.bind_addr, ([127, 0, 0, 1], 7474).into());
        assert!(!http.allow_insecure_remote);
        assert_eq!(http.max_response_bytes, http_defaults.max_response_bytes);
        assert_eq!(http.max_request_bytes, http_defaults.max_request_bytes);

        let debug = format!("{first:?}");
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("./grax.db"));
        assert!(!debug.contains("info"));
    }

    #[test]
    fn s3a_e_defaults_do_not_rewrite_the_reference_example_path() {
        let candidate = BootstrapConfig::new(
            BootstrapSchemaVersion::V1,
            PathBuf::from("./data/example.db"),
            ([127, 0, 0, 1], 7474).into(),
            BootstrapLogging::new(
                "info",
                BootstrapLogFormat::Compact,
                BootstrapLogDestination::Stderr,
            ),
            Duration::from_millis(30_000),
            Duration::from_millis(300_000),
        );

        assert_eq!(candidate.database_path(), Path::new("./data/example.db"));
        assert_ne!(
            candidate.database_path(),
            BootstrapConfig::default().database_path()
        );
    }

    #[test]
    fn statements_are_split_by_default_from_eight_cores_on() {
        let threads = default_query_threads;
        assert_eq!(threads(None, None), 1);
        assert_eq!(threads(Some(1), None), 1);
        assert_eq!(threads(Some(7), None), 1);
        assert_eq!(threads(Some(8), None), 4);
        assert_eq!(threads(Some(192), None), 4);
        for extra in [0, 2] {
            assert_eq!(threads(Some(8), Some(extra)), 1);
        }
        assert_eq!(threads(Some(8), Some(3)), 4);
        assert_eq!(threads(Some(7), Some(1024)), 1);
    }
}
