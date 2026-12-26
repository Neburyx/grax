use crate::{GrpcConfig, HttpConfig, ServerConfig};

use super::{BootstrapConfig, BootstrapLoggingError};

impl BootstrapConfig {
    /// Project the resolved query defaults onto the established server tuning surface.
    pub(crate) fn server_config(&self) -> ServerConfig {
        ServerConfig {
            default_query_deadline: self.default_query_deadline,
            max_query_deadline: self.max_query_deadline,
            slow_client_timeout: self.slow_client_timeout,
            ..ServerConfig::default()
        }
    }

    /// Project the resolved Browser HTTP address onto the established loopback-only listener policy.
    pub(crate) fn http_config(&self) -> HttpConfig {
        HttpConfig {
            bind_addr: self.listen,
            allow_insecure_remote: false,
            ..HttpConfig::default()
        }
    }

    /// Project the resolved gRPC address onto the same loopback-only listener policy.
    pub(crate) fn grpc_config(&self) -> GrpcConfig {
        GrpcConfig {
            bind_addr: self.grpc_listen,
            allow_insecure_remote: false,
            ..GrpcConfig::default()
        }
    }

    /// Validate and project the resolved logging policy onto the explicit lower-layer seam.
    pub(crate) fn tracing_config(&self) -> Result<grax::log::TracingConfig, BootstrapLoggingError> {
        self.logging.to_tracing_config()
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use super::*;
    use crate::bootstrap::{
        BootstrapLogDestination, BootstrapLogFormat, BootstrapLogging, BootstrapSchemaVersion,
    };

    #[test]
    fn s3a_e_mapping_projects_every_selected_value_without_changing_other_defaults() {
        let candidate = BootstrapConfig::new(
            BootstrapSchemaVersion::V1,
            PathBuf::from("./mapping-sentinel.db"),
            ([127, 0, 0, 1], 9191).into(),
            BootstrapLogging::new(
                "grax_server=trace",
                BootstrapLogFormat::Json,
                BootstrapLogDestination::Stdout,
            ),
            Duration::from_millis(1_234),
            Duration::from_millis(5_678),
        );
        let server = candidate.server_config();
        let server_defaults = ServerConfig::default();
        assert_eq!(
            server.max_read_concurrency,
            server_defaults.max_read_concurrency
        );
        assert_eq!(
            server.max_inflight_reads,
            server_defaults.max_inflight_reads
        );
        assert_eq!(
            server.min_per_query_budget,
            server_defaults.min_per_query_budget
        );
        assert_eq!(
            server.max_write_queue_depth,
            server_defaults.max_write_queue_depth
        );
        assert_eq!(
            server.batch_channel_capacity,
            server_defaults.batch_channel_capacity
        );
        assert_eq!(server.max_batch_bytes, server_defaults.max_batch_bytes);
        assert_eq!(
            server.slow_client_timeout,
            server_defaults.slow_client_timeout
        );
        assert_eq!(server.default_query_deadline, Duration::from_millis(1_234));
        assert_eq!(server.max_query_deadline, Duration::from_millis(5_678));
        assert_ne!(server.fingerprint(), server_defaults.fingerprint());

        let http = candidate.http_config();
        let http_defaults = HttpConfig::default();
        assert_eq!(http.bind_addr, ([127, 0, 0, 1], 9191).into());
        assert!(!http.allow_insecure_remote);
        assert_eq!(http.max_response_bytes, http_defaults.max_response_bytes);
        assert_eq!(http.max_request_bytes, http_defaults.max_request_bytes);

        let tracing = candidate.tracing_config().unwrap();
        assert_eq!(tracing.format(), grax::log::TracingFormat::Json);
        assert_eq!(tracing.destination(), grax::log::TracingDestination::Stdout);
        assert_eq!(
            tracing,
            grax::log::TracingConfig::new(
                "grax_server=trace",
                grax::log::TracingFormat::Json,
                grax::log::TracingDestination::Stdout,
            )
            .unwrap()
        );
    }
}
