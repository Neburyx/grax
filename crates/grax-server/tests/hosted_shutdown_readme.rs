//! The hosted-shutdown snippet of the crate's README, compiled and run as it is written there.

use std::error::Error;

use grax::Database;
use grax_server::{shutdown_hosted, ExecutionService, HostedOptions, Listener};
use grax_server::{GrpcConfig, HttpConfig, ServerConfig};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

async fn snippet(
    db: Database,
    config: ServerConfig,
    http_config: HttpConfig,
    grpc_config: GrpcConfig,
) -> Result<bool, Box<dyn Error>> {
    let service = ExecutionService::start_hosted(db, config, HostedOptions::default())?;
    let http = Listener::bind_http(service.clone(), http_config).await?;
    let grpc = Listener::bind_grpc(service.clone(), grpc_config).await?;
    // ... serve until asked to stop ...
    let outcome = shutdown_hosted(&service, Some(http), Some(grpc)).await?;
    let clean = outcome.clean();
    Ok(clean)
}

#[tokio::test]
async fn the_snippet_stops_cleanly() {
    let cleanup = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("readme-hosted-shutdown").unwrap(),
    );
    let db = Database::create(cleanup.path().unwrap()).unwrap();
    let clean = snippet(
        db,
        ServerConfig::default(),
        HttpConfig::default(),
        GrpcConfig::default(),
    )
    .await
    .unwrap();
    assert!(clean);
    let _ = cleanup.checked_cleanup();
}

#[test]
fn the_readme_shows_the_code_that_is_run_here() {
    let readme = include_str!("../README.md");
    let (_, section) = readme.split_once("\n## Hosted shutdown\n").unwrap();
    let (_, block) = section.split_once("```rust\n").unwrap();
    let (block, _) = block.split_once("```").unwrap();
    let source: Vec<_> = include_str!("hosted_shutdown_readme.rs")
        .lines()
        .map(str::trim)
        .collect();
    let (imports, body): (Vec<_>, Vec<_>) = block
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .partition(|line| line.starts_with("use "));
    assert!(!imports.is_empty() && body.len() > 4, "{block}");
    for import in imports {
        assert!(source.contains(&import), "{import}");
    }
    assert!(
        source.windows(body.len()).any(|window| window == body),
        "{block}"
    );
}
