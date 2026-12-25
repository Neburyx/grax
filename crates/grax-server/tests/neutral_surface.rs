//! No name of the public surface carries a storage engine's brand. Each source is read from the
//! real artifact by a function which returns names, and one rule judges them all.
//!
//! Left out: `GRAX_HOST_SELECTOR` and `GRAX_HOST_HOLD_DIR`, which only a build with the test seam
//! `host-selectors` reads.

use grax_wire::fixtures::{all_cases, FixtureEncoding};
use serde_json::{json, Value};

const BRANDS: [&str; 5] = ["rocks", "rocksdb", "redb", "leveldb", "lmdb"];
const WHOLE_WORD_BRAND: &str = "sled";

/// The one member whose value may name the engine.
const ENGINE_MEMBER: &str = "storage_engine";

type Source = (&'static str, fn() -> Vec<String>);

/// Each source read from the real artifact.
const SOURCES: [Source; 5] = [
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

fn accepted_member_names(members: &[&str]) -> Vec<String> {
    members.iter().map(|member| (*member).to_owned()).collect()
}

/// Every JSON document the fixtures hold, one for each line of a stream. A case made to be over a
/// bound is nested too deep for the generic parser and repeats the case it was made from.
fn documents() -> Vec<Value> {
    let mut documents = Vec::new();
    for case in all_cases() {
        if case.encoding != FixtureEncoding::Json {
            continue;
        }
        let text = std::str::from_utf8(&case.bytes).expect("a JSON case is text");
        if case.path.ends_with(".ndjson") {
            documents.extend(
                text.lines()
                    .filter_map(|line| serde_json::from_str(line).ok()),
            );
        } else {
            documents.extend(serde_json::from_str::<Value>(text).ok());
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

// ---- the tests ----------------------------------------------------------------------------------

#[test]
fn the_real_surface_names_no_engine() {
    for (source, names) in SOURCES {
        let names = names();
        assert!(!names.is_empty(), "{source}: nothing was read");
        assert_eq!(offenders(&names), Vec::<String>::new(), "{source}");
    }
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
fn a_planted_metric_name_is_reported() {
    let mut names = grax_server::scrape_metric_names();
    names.push("store_rocksdb_wal_bytes");
    assert_eq!(
        offenders(&metric_names(&names)),
        ["store_rocksdb_wal_bytes"]
    );
}
