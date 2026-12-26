//! No name of the public surface carries a storage engine's brand. Each source is read from the
//! real artifact by a function which returns names, and one rule judges them all.
//!
//! Not judged: names in tests and documentation, the library's Rust API, the client's (`grax-cli`)
//! command line, and metric label values, one of which names the engine.
//!
//! Left out: `GRAX_HOST_SELECTOR` and `GRAX_HOST_HOLD_DIR`, which only a build with the test seam
//! `host-selectors` reads.

use std::path::{Path, PathBuf};

use axum::body::{to_bytes, Body};
use axum::http::Request;
use grax::Database;
use grax_server::{router, ExecutionService, ServerConfig};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::fixtures::{all_cases, FixtureEncoding};
use prost::Message as _;
use prost_types::{DescriptorProto, EnumDescriptorProto, FileDescriptorSet};
use serde_json::{json, Value};
use tower::ServiceExt as _;

const BRANDS: [&str; 5] = ["rocks", "rocksdb", "redb", "leveldb", "lmdb"];
const WHOLE_WORD_BRAND: &str = "sled";

/// The one member whose value may name the engine.
const ENGINE_MEMBER: &str = "storage_engine";

/// The old cache key, which only old evidence files still spell.
const LEGACY_KEY: &str = "redb_cache_bytes";
const LEGACY_KEY_FILES: [&str; 2] = [
    "crates/grax-server/benches/phase5_protocol/metadata.rs",
    "xtask/src/perf_gate/evidence.rs",
];

/// One source of names: how the real artifact is read, and the same reading of that artifact with
/// a branded name planted in it, so that no source can be added without the proof that it is read.
struct Source {
    name: &'static str,
    read: fn() -> Vec<String>,
    planted: fn() -> Vec<String>,
    /// What the check reports of the planted artifact.
    reported: &'static str,
}

const SOURCES: [Source; 7] = [
    Source {
        name: "proto",
        read: || proto_names(&descriptor()),
        planted: planted_proto_field,
        reported: "rocksdb_bytes",
    },
    Source {
        name: "accepted members",
        read: || accepted_member_names(&grax_wire::accepted_members()),
        planted: || {
            let mut members = grax_wire::accepted_members();
            members.push("rocks_stall");
            accepted_member_names(&members)
        },
        reported: "rocks_stall",
    },
    Source {
        name: "emitted documents",
        read: || emitted_names(&documents()),
        planted: || emitted_names(&with_member(documents(), "rocks_stall")),
        reported: "rocks_stall",
    },
    Source {
        name: "live answers",
        read: || emitted_names(&live_answers()),
        // A capability id is a value, and the live advertisement is where the server lists them.
        planted: || {
            let mut answers = live_answers();
            let entries = answers
                .iter_mut()
                .find_map(|answer| answer.pointer_mut("/capabilities/entries"))
                .and_then(Value::as_array_mut)
                .expect("an advertisement");
            entries[0]["id"] = json!("cap.v2.redb_cache");
            emitted_names(&answers)
        },
        reported: "cap.v2.redb_cache",
    },
    Source {
        name: "configuration",
        read: || configuration_names(&grax_server::configuration_surface_names()),
        planted: || {
            let mut names = grax_server::configuration_surface_names();
            names.push("storage.redb_cache_bytes".to_owned());
            configuration_names(&names)
        },
        reported: "storage.redb_cache_bytes",
    },
    Source {
        name: "routes",
        read: || route_names(ROUTER_SOURCE),
        planted: || {
            let planted = format!("{ROUTER_SOURCE}\n.route(\n    \"/rocksdb/stats\", get(stats))");
            route_names(&planted)
        },
        reported: "/rocksdb/stats",
    },
    Source {
        name: "metric names",
        read: || metric_names(&grax_server::scrape_metric_names()),
        planted: || {
            let mut names = grax_server::scrape_metric_names();
            names.push("store_rocksdb_wal_bytes");
            metric_names(&names)
        },
        reported: "store_rocksdb_wal_bytes",
    },
];

const ROUTER_SOURCE: &str = include_str!("../src/http.rs");

// ---- the rule -----------------------------------------------------------------------------------

/// The words of a name, lowercased: split at every character which is neither a letter nor a
/// digit, at every camel-case step and at every step between letters and digits.
fn words(name: &str) -> Vec<String> {
    let characters: Vec<char> = name.chars().collect();
    let mut words = vec![String::new()];
    for (at, &character) in characters.iter().enumerate() {
        if !character.is_alphanumeric() {
            words.push(String::new());
            continue;
        }
        let before = at.checked_sub(1).map(|at| characters[at]);
        let after = characters.get(at + 1);
        let step = before.is_some_and(|before| {
            (before.is_lowercase() && character.is_uppercase())
                || (before.is_uppercase()
                    && character.is_uppercase()
                    && after.is_some_and(|after| after.is_lowercase()))
                || (before.is_alphanumeric() && before.is_numeric() != character.is_numeric())
        });
        if step {
            words.push(String::new());
        }
        let last = words.last_mut().expect("one word at least");
        last.extend(character.to_lowercase());
    }
    words.retain(|word| !word.is_empty());
    words
}

/// Whether a name carries a brand: as a word, as neighbouring words joined, or `rocksdb` anywhere.
fn offends(name: &str) -> bool {
    let words = words(name);
    let joined = |from: usize| {
        let mut run = String::new();
        words[from..].iter().any(|word| {
            run.push_str(word);
            BRANDS.contains(&run.as_str()) || run == WHOLE_WORD_BRAND
        })
    };
    name.to_lowercase().contains("rocksdb") || (0..words.len()).any(joined)
}

fn offenders(names: &[String]) -> Vec<String> {
    names.iter().filter(|name| offends(name)).cloned().collect()
}

// ---- the sources --------------------------------------------------------------------------------

fn descriptor() -> FileDescriptorSet {
    FileDescriptorSet::decode(grax_server::GRPC_FILE_DESCRIPTOR_SET).expect("the descriptor set")
}

fn message_names(message: &DescriptorProto, out: &mut Vec<String>) {
    out.extend(message.name.clone());
    for field in &message.field {
        out.extend(field.name.clone());
        out.extend(field.json_name.clone());
    }
    out.extend(message.oneof_decl.iter().filter_map(|one| one.name.clone()));
    message
        .nested_type
        .iter()
        .for_each(|nested| message_names(nested, out));
    message
        .enum_type
        .iter()
        .for_each(|nested| enum_names(nested, out));
}

fn enum_names(enumeration: &EnumDescriptorProto, out: &mut Vec<String>) {
    out.extend(enumeration.name.clone());
    out.extend(
        enumeration
            .value
            .iter()
            .filter_map(|value| value.name.clone()),
    );
}

fn proto_names(set: &FileDescriptorSet) -> Vec<String> {
    let mut out = Vec::new();
    for file in &set.file {
        out.extend(file.package.clone());
        file.message_type
            .iter()
            .for_each(|message| message_names(message, &mut out));
        file.enum_type
            .iter()
            .for_each(|enumeration| enum_names(enumeration, &mut out));
        for service in &file.service {
            out.extend(service.name.clone());
            out.extend(
                service
                    .method
                    .iter()
                    .filter_map(|method| method.name.clone()),
            );
        }
    }
    out
}

fn accepted_member_names(members: &[&str]) -> Vec<String> {
    members.iter().map(|member| (*member).to_owned()).collect()
}

/// Every JSON document the fixtures hold, one for each line of a stream.
fn documents() -> Vec<Value> {
    let mut documents = Vec::new();
    for case in all_cases() {
        if case.encoding != FixtureEncoding::Json {
            continue;
        }
        let text = std::str::from_utf8(&case.bytes).expect("a JSON case is text");
        let lines: Vec<&str> = if case.path.ends_with(".ndjson") {
            text.lines().collect()
        } else {
            vec![text]
        };
        for line in lines {
            let document = serde_json::from_str(line);
            documents.push(document.unwrap_or_else(|error| panic!("{}: {error}", case.id)));
        }
    }
    documents
}

fn planted_proto_field() -> Vec<String> {
    let mut set = descriptor();
    let message = set
        .file
        .iter_mut()
        .find_map(|file| file.message_type.first_mut())
        .expect("a message");
    message.field.push(prost_types::FieldDescriptorProto {
        name: Some("rocksdb_bytes".to_owned()),
        ..Default::default()
    });
    proto_names(&set)
}

fn with_member(mut documents: Vec<Value>, name: &str) -> Vec<Value> {
    let object = documents
        .iter_mut()
        .find_map(Value::as_object_mut)
        .expect("an object document");
    object.insert(name.to_owned(), json!(1));
    documents
}

/// `GET /health` and `GET /ready` of a started service: the fixtures hold made-up advertisements.
fn live_answers() -> Vec<Value> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let target = TemporaryDatabaseTarget::reserve("neutral-live").expect("a target");
        let authority = TemporaryCleanupAuthority::new(target);
        let database = Database::create(authority.path().expect("a path")).expect("a database");
        let service =
            ExecutionService::start(database, ServerConfig::default()).expect("a service");
        let mut answers = Vec::new();
        for path in ["/health", "/ready"] {
            let request = Request::get(path)
                .header("host", "localhost")
                .body(Body::empty())
                .expect("a request");
            let app = router(service.clone(), 1_000_000);
            let body = app.oneshot(request).await.expect("an answer").into_body();
            let bytes = to_bytes(body, usize::MAX).await.expect("a body");
            answers.push(serde_json::from_slice(&bytes).expect("a JSON answer"));
        }
        grax_server::shutdown(service).await.expect("a shutdown");
        answers
    })
}

fn walk(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::Object(members) => {
            for (name, value) in members {
                out.push(name.clone());
                if name != ENGINE_MEMBER || !value.is_string() {
                    walk(value, out);
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|item| walk(item, out)),
        Value::String(text) => out.push(text.clone()),
        _ => {}
    }
}

/// The member names and the string values, but for the value of `storage_engine`.
fn emitted_names(documents: &[Value]) -> Vec<String> {
    let mut out = Vec::new();
    documents
        .iter()
        .for_each(|document| walk(document, &mut out));
    out
}

fn configuration_names(names: &[String]) -> Vec<String> {
    names.to_vec()
}

fn metric_names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// The literal of each `.route(` of the router's source. `request_checks.rs` fails on a route
/// registered any other way.
fn route_names(source: &str) -> Vec<String> {
    source
        .split(".route(")
        .skip(1)
        .map(|rest| {
            let literal = rest.trim_start().strip_prefix('"');
            let (path, _) = literal
                .and_then(|literal| literal.split_once('"'))
                .expect("a route is a literal");
            path.to_owned()
        })
        .collect()
}

// ---- the legacy key -----------------------------------------------------------------------------

/// The production sources under `dir`: every `.rs` file outside test folders and test modules.
fn sources(root: &Path, dir: &Path, out: &mut Vec<(String, String)>) {
    for entry in std::fs::read_dir(dir).expect("read a source folder") {
        let path: PathBuf = entry.expect("a folder entry").path();
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("a source name is text");
        if path.is_dir() {
            if name != "tests" && name != "target" {
                sources(root, &path, out);
            }
        } else if name.ends_with(".rs") && name != "tests.rs" && !name.ends_with("_tests.rs") {
            let relative = path.strip_prefix(root).expect("under the root");
            let text = std::fs::read_to_string(&path).expect("read a source");
            out.push((relative.to_string_lossy().replace('\\', "/"), text));
        }
    }
}

fn workspace_sources() -> Vec<(String, String)> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut out = Vec::new();
    for folder in ["crates", "xtask"] {
        sources(&root, &root.join(folder), &mut out);
    }
    out
}

/// What is wrong with where the old key is spelled: a file which should not hold it, or one which
/// no longer does.
fn legacy_key_findings(files: &[(String, String)]) -> Vec<String> {
    let holding: Vec<&str> = files
        .iter()
        .filter(|(_, text)| text.contains(LEGACY_KEY))
        .map(|(path, _)| path.as_str())
        .collect();
    let extra = holding
        .iter()
        .filter(|path| !LEGACY_KEY_FILES.contains(path))
        .map(|path| format!("{path} spells the old key"));
    let gone = LEGACY_KEY_FILES
        .iter()
        .filter(|path| !holding.contains(path))
        .map(|path| format!("{path} no longer spells the old key"));
    extra.chain(gone).collect()
}

// ---- the tests ----------------------------------------------------------------------------------

#[test]
fn the_real_surface_names_no_engine() {
    for source in &SOURCES {
        let names = (source.read)();
        assert!(!names.is_empty(), "{}: nothing was read", source.name);
        assert_eq!(offenders(&names), Vec::<String>::new(), "{}", source.name);
    }
}

#[test]
fn a_planted_violation_in_each_source_is_reported() {
    for source in &SOURCES {
        let names = (source.planted)();
        assert_eq!(offenders(&names), [source.reported], "{}", source.name);
    }
}

/// The check above reads the operator's surface.
#[test]
fn the_sources_hold_the_operator_names() {
    for (source, name) in [
        ("routes", "/admin/compaction"),
        ("routes", "/admin/backup"),
        ("configuration", "storage.backup_root"),
        ("emitted documents", "maintenance"),
        ("metric names", "store_operator_started_total"),
        ("metric names", "store_operator_requests_total"),
        ("metric names", "store_operator_last_duration_seconds"),
        ("metric names", "store_operator_in_progress"),
        ("live answers", "cap.v2.wire_format"),
        ("live answers", "cap.a4.capability_matrix"),
    ] {
        let names = SOURCES
            .iter()
            .find(|found| found.name == source)
            .expect("a source");
        assert!(
            (names.read)().iter().any(|found| found == name),
            "{source}: {name}"
        );
    }
}

#[test]
fn the_old_key_is_spelled_only_where_old_evidence_needs_it() {
    assert_eq!(
        legacy_key_findings(&workspace_sources()),
        Vec::<String>::new()
    );
}

#[test]
fn a_brand_in_any_spelling_is_reported() {
    for name in [
        "LevelDbStats",
        "level_db_bytes",
        "redb2_bytes",
        "rocksWalBytes",
        "RocksDBStats",
        "myrocksdbthing",
        "lmdb-pages",
        "sled",
        "/rocks/stats",
    ] {
        assert!(offends(name), "{name}");
    }
}

#[test]
fn a_neutral_name_is_not_reported() {
    for name in [
        "stored_bytes",
        "store_wal_bytes",
        "disabled",
        "cap.v2.wire_format",
        "GRAX_STORAGE_",
    ] {
        assert!(!offends(name), "{name}");
    }
}

/// One name of each kind the real descriptor holds. It has no nested type, so the planted test
/// below holds that walk.
#[test]
fn the_proto_names_hold_each_kind() {
    let names = proto_names(&descriptor());
    for name in ["ERROR_CODE_SYNTAX_ERROR", "kind", "Cancel"] {
        assert!(names.iter().any(|found| found == name), "{name}");
    }
}

#[test]
fn a_planted_nested_type_is_reported() {
    let mut set = descriptor();
    let message = set
        .file
        .iter_mut()
        .find_map(|file| file.message_type.first_mut())
        .expect("a message");
    message.nested_type.push(DescriptorProto {
        name: Some("RocksStats".to_owned()),
        ..Default::default()
    });
    message.enum_type.push(EnumDescriptorProto {
        name: Some("RedbState".to_owned()),
        value: vec![prost_types::EnumValueDescriptorProto {
            name: Some("LMDB_STATE".to_owned()),
            ..Default::default()
        }],
        ..Default::default()
    });
    assert_eq!(
        offenders(&proto_names(&set)),
        ["RocksStats", "RedbState", "LMDB_STATE"]
    );
}

#[test]
fn only_the_value_of_storage_engine_may_name_the_engine() {
    let allowed = [json!({"storage_engine": "rocksdb"})];
    assert_eq!(offenders(&emitted_names(&allowed)), Vec::<String>::new());
    let elsewhere = [json!({"build_version": "rocksdb"})];
    assert_eq!(offenders(&emitted_names(&elsewhere)), ["rocksdb"]);
    let nested = [json!({"storage_engine": {"name": "redb"}})];
    assert_eq!(offenders(&emitted_names(&nested)), ["redb"]);
}

#[test]
fn a_third_source_of_the_old_key_is_reported() {
    let mut files = workspace_sources();
    files.push(("crates/grax/src/new.rs".to_owned(), LEGACY_KEY.to_owned()));
    assert_eq!(
        legacy_key_findings(&files),
        ["crates/grax/src/new.rs spells the old key"]
    );
    files.retain(|(path, _)| path != LEGACY_KEY_FILES[0]);
    assert!(legacy_key_findings(&files).contains(&format!(
        "{} no longer spells the old key",
        LEGACY_KEY_FILES[0]
    )));
}

#[test]
fn the_metric_names_hold_a_scheduler_family() {
    assert!(grax_server::scrape_metric_names().contains(&"store_scheduler_state"));
}
