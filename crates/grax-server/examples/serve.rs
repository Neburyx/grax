//! A minimal runnable grax HTTP server (Phase 5) — a convenience example, NOT part of the shipped
//! API surface. `cargo run -p grax-server --example serve` brings up `POST /query` + `GET /health`
//! over a real loopback socket. The production serving entry point it wraps is
//! [`grax_server::serve_http`].
//!
//! ```text
//! cargo run -p grax-server --example serve -- [DB_PATH] [BIND_ADDR]
//! ```
//! Defaults: `DB_PATH=grax.db` (opened if it exists, else created), `BIND_ADDR=127.0.0.1:8080`.
//!
//! Then, from another terminal, run queries with `scripts/grax-query.sh` or `curl` directly (see that
//! script / the CLAUDE.md P5 notes for the request shape).
//!
//! A current-thread tokio runtime drives `axum::serve` and the read executor's `spawn_blocking` pool —
//! the workspace forbids `tokio/rt-multi-thread` everywhere, and current-thread is exactly what the
//! Slice 14f / 15 gate tests exercise.

use std::path::Path;

use grax::Database;
use grax_server::{serve_http, ExecutionService, HttpConfig, ServerConfig};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let db_path = args.next().unwrap_or_else(|| "grax.db".to_owned());
    let bind_addr = args.next().unwrap_or_else(|| "127.0.0.1:8080".to_owned());

    // This is a caller-selected persistent work target, not a temporary fixture: open it if it
    // exists, else create it, and deliberately leave it in place so repeated runs reuse the data.
    let db = if Path::new(&db_path).exists() {
        Database::open(&db_path)?
    } else {
        Database::create(&db_path)?
    };

    // One shared execution service owns the database, read admission, and the single writer lane.
    let service = ExecutionService::start(db, ServerConfig::default())?;

    let cfg = HttpConfig {
        // A fixed loopback port (HttpConfig::default() would bind 127.0.0.1:0 — an OS-assigned,
        // unknowable port). Pass a different BIND_ADDR arg to change it.
        bind_addr: bind_addr.parse()?,
        // Loopback needs no acknowledgement. To expose on a non-loopback address set this to `true`
        // — but there is no authentication or TLS yet, so only do so on a trusted network.
        allow_insecure_remote: false,
        max_response_bytes: 10 * 1024 * 1024,
        // Phase 5 Slice 17b: bound the request body (413 RequestTooLarge above this).
        max_request_bytes: 4 * 1024 * 1024,
    };

    println!(
        "grax: serving {db_path} on http://{bind_addr}  (POST /query, GET /health) — Ctrl-C to stop"
    );
    serve_http(service, cfg).await?;
    Ok(())
}
