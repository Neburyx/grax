//! No name of the public surface carries a storage engine's brand. Each source is read from the
//! real artifact by a function which returns names, and one rule judges them all.
//!
//! Left out: `GRAX_HOST_SELECTOR` and `GRAX_HOST_HOLD_DIR`, which only a build with the test seam
//! `host-selectors` reads.

use std::path::{Path, PathBuf};

use grax_wire::fixtures::{all_cases, FixtureEncoding};
use prost::Message as _;
use prost_types::{DescriptorProto, EnumDescriptorProto, FileDescriptorSet};
use serde_json::{json, Value};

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

type Source = (&'static str, fn() -> Vec<String>);

/// Each source read from the real artifact.
const SOURCES: [Source; 6] = [
    ("proto", || proto_names(&descriptor())),
    ("accepted members", || {
        accepted_member_names(&grax_wire::accepted_members())
    }),
    ("emitted documents", || emitted_names(&documents())),
    ("configuration", || {
        configuration_names(&grax_server::configuration_surface_names())
    }),
    ("routes", || route_names(ROUTER_SOURCE)),
    ("metric names", || {
        metric_names(&grax_server::scrape_metric_names())
    }),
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
    for (source, names) in SOURCES {
        let names = names();
        assert!(!names.is_empty(), "{source}: nothing was read");
        assert_eq!(offenders(&names), Vec::<String>::new(), "{source}");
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
    ] {
        let (_, names) = SOURCES
            .iter()
            .find(|(found, _)| *found == source)
            .expect("a source");
        assert!(
            names().iter().any(|found| found == name),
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
fn a_planted_proto_field_is_reported() {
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
    assert_eq!(offenders(&proto_names(&set)), ["rocksdb_bytes"]);
}

#[test]
fn a_planted_json_member_is_reported() {
    let mut planted = documents();
    let object = planted
        .iter_mut()
        .find_map(Value::as_object_mut)
        .expect("an object document");
    object.insert("rocks_stall".to_owned(), json!(1));
    assert_eq!(offenders(&emitted_names(&planted)), ["rocks_stall"]);

    let mut members = grax_wire::accepted_members();
    members.push("rocks_stall");
    assert_eq!(offenders(&accepted_member_names(&members)), ["rocks_stall"]);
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
fn a_planted_configuration_key_is_reported() {
    let mut names = grax_server::configuration_surface_names();
    names.push("storage.redb_cache_bytes".to_owned());
    assert_eq!(
        offenders(&configuration_names(&names)),
        ["storage.redb_cache_bytes"]
    );
}

#[test]
fn a_planted_route_is_reported() {
    let planted = format!("{ROUTER_SOURCE}\n.route(\n    \"/rocksdb/stats\", get(stats))");
    assert_eq!(offenders(&route_names(&planted)), ["/rocksdb/stats"]);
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
fn a_planted_metric_name_is_reported() {
    let mut names = grax_server::scrape_metric_names();
    assert!(
        names.contains(&"store_scheduler_state"),
        "a scheduler family"
    );
    names.push("store_rocksdb_wal_bytes");
    assert_eq!(
        offenders(&metric_names(&names)),
        ["store_rocksdb_wal_bytes"]
    );
}
