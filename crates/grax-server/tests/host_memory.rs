//! `storage.memory_limit_mib` through the `grax-server` binary: a refused value leaves no database,
//! and a create and a reopen run under the limit the file gives.
#![cfg(unix)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use grax::Database;
use grax_core::{PropMap, Value};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    to_json, WireExecutionMode, WireFramingPreference, WireQueryHandle, WireRequest,
    WireRequestedDeadline, WIRE_VERSION,
};

#[path = "support/stop.rs"]
mod stop;

/// The body of the answer to one HTTP request to the server whose start log is `text`.
fn exchange(text: &str, request: &str, body: &str) -> String {
    let said = "event=listening protocol=http address=";
    let line = text.lines().find_map(|line| line.split_once(said));
    let address: SocketAddr = line.expect("an address line").1.parse().unwrap();
    let bound = Duration::from_secs(150);
    let mut stream = TcpStream::connect_timeout(&address, bound).unwrap();
    stream.set_read_timeout(Some(bound)).unwrap();
    write!(
        stream,
        "{request} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    answer
}

/// 450 copies of a 1 MiB string held at once.
const HEAVY: &str = "MATCH (a:A)-[:R]->(b) WITH collect(a.s) AS all RETURN all IS NULL AS none";

fn heavy(text: &str) -> String {
    let request = to_json(&WireRequest {
        query_handle: WireQueryHandle::from_bytes([7; 16]),
        // Far above the default, so that a slow machine finishes within it.
        requested_deadline: Some(WireRequestedDeadline {
            timeout_ms: 120_000,
        }),
        statement: HEAVY.to_owned(),
        params: Default::default(),
        mode: WireExecutionMode::Read,
        framing: WireFramingPreference::Ndjson,
        format_version: WIRE_VERSION,
    })
    .unwrap();
    exchange(text, "POST /query", &request)
}

/// Runs the binary with `[storage] <storage>` over `database`, and `serving` while it serves.
fn run(root: &Path, storage: &str, serving: impl FnOnce(&str) + Send + 'static) -> (i32, String) {
    let config = format!("config_version = 1\n[database]\npath = \"db\"\n[storage]\n{storage}\n");
    std::fs::write(root.join("memory.toml"), config).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"GRAX_") {
            command.env_remove(name);
        }
    }
    command.current_dir(root).args(["--config", "memory.toml"]);
    let (code, _, text) = stop::run_binary_with(&mut command, serving);
    (code.expect("an exit code"), text)
}

/// Asks the metrics for the ceiling and the cache's bound, once they have been sampled.
fn measured(text: &str, limit_mib: u64, cache_mib: u64) {
    let wanted = [
        format!("store_memory_ceiling_bytes {}", limit_mib << 20),
        format!(
            "store_memory_bound_bytes{{class=\"shared_cache\"}} {}",
            cache_mib << 20
        ),
    ];
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let metrics = exchange(text, "GET /metrics", "");
        if wanted
            .iter()
            .all(|wanted| metrics.lines().any(|line| line == wanted))
        {
            return;
        }
        assert!(Instant::now() < until, "{metrics}");
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn line<'t>(text: &'t str, event: &str) -> &'t str {
    let said = format!(" event={event} ");
    let found = text.lines().find(|line| line.contains(&said));
    found.unwrap_or_else(|| panic!("no {event} line: {text}"))
}

#[test]
fn the_memory_limit_is_refused_before_the_database_and_holds_from_create_to_reopen() {
    let cleanup =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("host-memory").unwrap());
    let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
    std::fs::create_dir_all(&root).unwrap();

    let (code, text) = run(&root, "memory_limit_mib = 500", |_| {});
    assert_eq!(code, 2, "{text}");
    let refused = line(&text, "failed");
    for part in [
        "detail=memory",
        "key=storage.memory_limit_mib",
        "value_mib=500",
        "least_mib=599",
    ] {
        assert!(refused.contains(part), "{refused}");
    }
    assert!(!root.join("db").exists(), "{text}");

    // Created at the least limit that works, which leaves the statement under 400 MiB.
    let (code, text) = run(&root, "memory_limit_mib = 599", |text| {
        measured(text, 599, 149);
    });
    assert_eq!(code, 0, "{text}");
    assert!(text.contains(" database=created"), "{text}");
    let said = line(&text, "memory");
    assert!(said.ends_with(" limit_mib=599 cache_mib=149"), "{said}");

    let database = Database::open(root.join("db")).expect("open to fill");
    let write = database.storage().begin_write().unwrap();
    let (a, r) = (
        write.intern_label("A").unwrap(),
        write.intern_reltype("R").unwrap(),
    );
    let s = write.intern_propkey("s").unwrap();
    let mut props = PropMap::new();
    props.insert(s, Value::Str("x".repeat(1 << 20)));
    let from = write.create_node(vec![a], props).unwrap();
    for _ in 0..450 {
        let to = write.create_node(vec![], PropMap::new()).unwrap();
        write.create_edge(from, to, r, PropMap::new()).unwrap();
    }
    write.commit().unwrap();
    drop(database);

    let (code, text) = run(&root, "memory_limit_mib = 599", |text| {
        let answer = heavy(text);
        assert!(answer.contains("RESOURCE_LIMIT"), "{answer}");
    });
    assert_eq!(code, 0, "{text}");
    assert!(text.contains(" database=opened"), "{text}");

    // Reopened with more, and a cache of its own.
    let more = "memory_limit_mib = 1100\ncache_mib = 64";
    let (code, text) = run(&root, more, |text| {
        measured(text, 1100, 64);
        let answer = heavy(text);
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        let lines = |kind| {
            let said = format!("{{\"kind\":\"{kind}\"");
            answer.lines().filter(move |line| line.starts_with(&said))
        };
        let rows: Vec<_> = lines("row").collect();
        assert_eq!(rows, [r#"{"kind":"row","values":[false]}"#], "{answer}");
        let end = lines("terminal").next().expect("a terminal record");
        assert!(end.contains(r#""body":{"kind":"clean""#), "{answer}");
    });
    assert_eq!(code, 0, "{text}");
    let said = line(&text, "memory");
    assert!(said.ends_with(" limit_mib=1100 cache_mib=64"), "{said}");

    // A limit no machine has is taken, and said to be.
    let huge = "memory_limit_mib = 1073741824\ncache_mib = 64";
    let (code, text) = run(&root, huge, |_| {});
    assert_eq!(code, 0, "{text}");
    let warning = line(&text, "memory_warning");
    assert!(
        warning.contains("limit_mib=1073741824 machine_mib="),
        "{warning}"
    );
}
