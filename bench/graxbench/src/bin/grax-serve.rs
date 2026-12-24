//! The HTTP benchmark host: serves an already-loaded benchmark database over loopback HTTP
//! (`POST /query`, `GET /health`) at the benchmark's memory budget, for `bench/py/run_http.py`,
//! `bench/py/run_writes.py --engine http` and the R15/R16 producers.
//!
//! The host binds `127.0.0.1:<port>` only, with the frozen HTTP byte caps (4 MiB request,
//! 64 MiB response) and the frozen write caps, on a current-thread runtime. It runs until it is
//! killed; every write is a durable commit before it is acknowledged, so a killed host loses no
//! acknowledged write. If serving itself fails, the public shutdown seam runs before a nonzero exit.
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]

use grax_server::{serve_http, ExecutionService, HttpConfig, ServerConfig};
use graxbench::Budget;
use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::Arc,
};

const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
struct Config {
    db: PathBuf,
    port: u16,
    ceiling_mib: usize,
    cache_mib: usize,
    read_concurrency: usize,
    max_inflight_reads: Option<usize>,
}

fn parse_args(argv: &[String]) -> Result<Config, String> {
    const FLAGS: [&str; 6] = [
        "db",
        "port",
        "ceiling-mib",
        "cache-mib",
        "read-concurrency",
        "max-inflight-reads",
    ];
    let mut values: BTreeMap<&str, &str> = BTreeMap::new();
    let mut it = argv.iter();
    while let Some(flag) = it.next() {
        let name = flag
            .strip_prefix("--")
            .ok_or_else(|| format!("unexpected argument {flag:?}"))?;
        let name = FLAGS
            .into_iter()
            .find(|known| *known == name)
            .ok_or_else(|| format!("unknown flag --{name}"))?;
        let value = it.next().ok_or_else(|| format!("--{name} needs a value"))?;
        if values.insert(name, value).is_some() {
            return Err(format!("--{name} given twice"));
        }
    }
    let number = |name: &str| -> Result<Option<u64>, String> {
        values
            .get(name)
            .map(|raw| {
                raw.parse::<u64>()
                    .map_err(|_| format!("--{name} must be a non-negative integer, got {raw:?}"))
            })
            .transpose()
    };
    let required = |name: &str| -> Result<u64, String> {
        number(name)?.ok_or_else(|| format!("--{name} is required"))
    };
    let port = u16::try_from(required("port")?).map_err(|_| "--port is out of range".to_owned())?;
    if port == 0 {
        return Err("--port must be a fixed, nonzero port".to_owned());
    }
    Ok(Config {
        db: values
            .get("db")
            .map(PathBuf::from)
            .ok_or("--db is required")?,
        port,
        ceiling_mib: required("ceiling-mib")? as usize,
        cache_mib: required("cache-mib")? as usize,
        read_concurrency: required("read-concurrency")? as usize,
        max_inflight_reads: number("max-inflight-reads")?.map(|n| n as usize),
    })
}

/// The concurrency flags mapped onto the server's own configuration. `ExecutionService::start`
/// validates the result (nonzero bounds, read concurrency within the database's read capacity).
fn server_config(cfg: &Config) -> ServerConfig {
    let defaults = ServerConfig::default();
    ServerConfig {
        max_read_concurrency: cfg.read_concurrency,
        max_inflight_reads: cfg
            .max_inflight_reads
            .unwrap_or(defaults.max_inflight_reads),
        ..defaults
    }
}

fn http_config(cfg: &Config) -> HttpConfig {
    HttpConfig {
        bind_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, cfg.port)),
        allow_insecure_remote: false,
        max_response_bytes: MAX_RESPONSE_BYTES,
        max_request_bytes: MAX_REQUEST_BYTES,
    }
}

/// Serve until the listener ends. A serving failure runs the shutdown seam, then is reported.
async fn serve(service: Arc<ExecutionService>, http: HttpConfig) -> Result<(), String> {
    match serve_http(Arc::clone(&service), http).await {
        Ok(()) => Ok(()),
        Err(error) => {
            let shutdown = grax_server::shutdown(service).await;
            Err(format!(
                "serving failed: {error}; shutdown: {:?}",
                shutdown.map(|report| report.status())
            ))
        }
    }
}

fn run(argv: &[String]) -> Result<(), String> {
    let cfg = parse_args(argv)?;
    if !cfg.db.exists() {
        return Err(format!("database does not exist: {}", cfg.db.display()));
    }
    let db = graxbench::open_db(
        cfg.db.to_str().ok_or("database path is not UTF-8")?,
        Budget {
            ceiling_mib: cfg.ceiling_mib,
            cache_mib: cfg.cache_mib,
        },
    );
    let service = ExecutionService::start(db, server_config(&cfg))
        .map_err(|e| format!("cannot start the execution service: {e}"))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("cannot build the runtime: {e}"))?;
    eprintln!("grax-serve: serving on http://127.0.0.1:{}", cfg.port);
    runtime.block_on(serve(service, http_config(&cfg)))
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if let Err(error) = run(&argv) {
        eprintln!("grax-serve: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| (*arg).to_owned()).collect()
    }

    const PRODUCER_ARGS: [&str; 10] = [
        "--db",
        "/data/grax.db",
        "--port",
        "7999",
        "--ceiling-mib",
        "2048",
        "--cache-mib",
        "512",
        "--read-concurrency",
        "2",
    ];

    #[test]
    fn producer_arguments_map_onto_the_server_and_loopback_listener() {
        let cfg = parse_args(&argv(&PRODUCER_ARGS)).unwrap();
        let server = server_config(&cfg);
        let defaults = ServerConfig::default();
        assert_eq!(server.max_read_concurrency, 2);
        assert_eq!(server.max_inflight_reads, defaults.max_inflight_reads);
        assert_eq!(server.min_per_query_budget, defaults.min_per_query_budget);
        let http = http_config(&cfg);
        assert_eq!(http.bind_addr, "127.0.0.1:7999".parse().unwrap());
        assert!(!http.allow_insecure_remote);
        assert_eq!(
            (http.max_request_bytes, http.max_response_bytes),
            (4 << 20, 64 << 20)
        );

        let mut with_inflight = argv(&PRODUCER_ARGS);
        with_inflight.extend(argv(&["--max-inflight-reads", "8192"]));
        let cfg = parse_args(&with_inflight).unwrap();
        assert_eq!(server_config(&cfg).max_inflight_reads, 8192);
    }

    #[test]
    fn malformed_arguments_and_a_missing_database_fail_before_serving() {
        let with = |replace: Option<(usize, &str)>, extra: &[&str]| {
            let mut args = argv(&PRODUCER_ARGS);
            if let Some((index, value)) = replace {
                args[index] = value.to_owned();
            }
            args.extend(argv(extra));
            args
        };
        for (args, expected) in [
            (with(Some((3, "0")), &[]), "nonzero port"),
            (with(Some((3, "70000")), &[]), "out of range"),
            (with(None, &["--threads", "1"]), "unknown flag --threads"),
            (with(None, &["--max-inflight-reads"]), "needs a value"),
            (with(None, &["--cache-mib", "512"]), "given twice"),
            (with(Some((9, "two")), &[]), "non-negative integer"),
        ] {
            let error = parse_args(&args).expect_err(expected);
            assert!(
                error.contains(expected),
                "expected {expected:?}, got {error:?}"
            );
        }
        let missing =
            std::env::temp_dir().join(format!("grax-serve-unit-missing-{}.db", std::process::id()));
        let mut args = argv(&PRODUCER_ARGS);
        args[1] = missing.to_str().unwrap().to_owned();
        let error = run(&args).expect_err("a missing database must not be created");
        assert!(error.contains("database does not exist"), "{error}");
        assert!(!missing.exists());
    }
}
