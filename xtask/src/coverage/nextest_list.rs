//! The object set of an instrumented run comes from `cargo nextest list --message-format json`:
//! the binaries with at least one selected, non-ignored test. A malformed list fails closed rather
//! than silently shrinking what is measured.

use std::fmt;
use std::path::PathBuf;

use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedSuite {
    pub binary_id: String,
    pub binary_path: PathBuf,
    pub selected: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListError(pub String);

impl fmt::Display for ListError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "nextest list: {}", self.0)
    }
}

fn malformed(why: impl Into<String>) -> ListError {
    ListError(why.into())
}

/// The suites that have at least one selected test, sorted by binary id.
pub fn parse(json: &str) -> Result<Vec<ListedSuite>, ListError> {
    let root: Value =
        serde_json::from_str(json).map_err(|error| malformed(format!("not JSON: {error}")))?;
    let suites = root
        .get("rust-suites")
        .and_then(Value::as_object)
        .ok_or_else(|| malformed("no `rust-suites` object"))?;
    let mut listed = Vec::new();
    for (binary_id, suite) in suites {
        let binary_path = suite
            .get("binary-path")
            .and_then(Value::as_str)
            .ok_or_else(|| malformed(format!("`{binary_id}` has no `binary-path`")))?;
        let testcases = suite
            .get("testcases")
            .and_then(Value::as_object)
            .ok_or_else(|| malformed(format!("`{binary_id}` has no `testcases` object")))?;
        let mut selected = Vec::new();
        for (name, case) in testcases {
            let status = case
                .get("filter-match")
                .and_then(|matched| matched.get("status"))
                .and_then(Value::as_str)
                .ok_or_else(|| malformed(format!("`{binary_id} {name}` has no filter status")))?;
            let ignored = case
                .get("ignored")
                .and_then(Value::as_bool)
                .ok_or_else(|| malformed(format!("`{binary_id} {name}` has no `ignored` flag")))?;
            if status == "matches" && !ignored {
                selected.push(name.clone());
            }
        }
        if !selected.is_empty() {
            selected.sort();
            listed.push(ListedSuite {
                binary_id: binary_id.clone(),
                binary_path: PathBuf::from(binary_path),
                selected,
            });
        }
    }
    listed.sort_by(|a, b| a.binary_id.cmp(&b.binary_id));
    Ok(listed)
}

/// The binaries to export coverage from; empty, or without the profile's representative test, is
/// an error.
pub fn object_set(suites: &[ListedSuite], representative: &str) -> Result<Vec<PathBuf>, ListError> {
    if suites.is_empty() {
        return Err(malformed("the filter selects no test"));
    }
    if !suites
        .iter()
        .any(|suite| suite.selected.iter().any(|name| name == representative))
    {
        return Err(malformed(format!(
            "the representative test `{representative}` is not selected"
        )));
    }
    Ok(suites
        .iter()
        .map(|suite| suite.binary_path.clone())
        .collect())
}

/// Every selected test as `<binary-id> <test-name>`.
pub fn selected_tests(suites: &[ListedSuite]) -> Vec<String> {
    suites
        .iter()
        .flat_map(|suite| {
            suite
                .selected
                .iter()
                .map(move |name| format!("{} {name}", suite.binary_id))
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    /// `(name, filter status, ignored)`.
    pub(crate) type Case<'a> = (&'a str, &'a str, bool);

    /// A `nextest list` document from `(binary id, binary path, cases)`.
    pub(crate) fn listing(suites: &[(&str, &str, &[Case])]) -> String {
        let mut map = serde_json::Map::new();
        for (id, path, cases) in suites {
            let mut testcases = serde_json::Map::new();
            for (name, status, ignored) in *cases {
                testcases.insert(
                    (*name).to_owned(),
                    json!({ "kind": "test", "ignored": ignored, "filter-match": { "status": status } }),
                );
            }
            map.insert(
                (*id).to_owned(),
                json!({ "binary-id": id, "binary-path": path, "testcases": testcases }),
            );
        }
        json!({ "rust-suites": map }).to_string()
    }

    #[test]
    fn list_parses_selected_suites_only() {
        let text = listing(&[
            (
                "grax-wire::phase5_prop",
                "/b/phase5_prop",
                &[("wire_parity", "matches", false), ("x", "mismatch", false)],
            ),
            ("grax-wire::leaf", "/b/leaf", &[("leaf", "mismatch", false)]),
            (
                "grax-wire::regen",
                "/b/regen",
                &[("regenerate", "matches", true)],
            ),
            ("grax-wire", "/b/lib", &[("unit", "matches", false)]),
        ]);
        let suites = parse(&text).expect("parses");
        assert_eq!(
            suites
                .iter()
                .map(|s| s.binary_id.as_str())
                .collect::<Vec<_>>(),
            ["grax-wire", "grax-wire::phase5_prop"]
        );
        assert_eq!(
            selected_tests(&suites),
            ["grax-wire unit", "grax-wire::phase5_prop wire_parity"]
        );
        assert_eq!(
            object_set(&suites, "wire_parity").expect("objects"),
            [PathBuf::from("/b/lib"), PathBuf::from("/b/phase5_prop")]
        );
    }

    #[test]
    fn malformed_or_missing_fields_fail_closed() {
        for text in [
            "not json".to_owned(),
            json!({}).to_string(),
            json!({ "rust-suites": { "a": { "testcases": {} } } }).to_string(),
            json!({ "rust-suites": { "a": { "binary-path": "/a" } } }).to_string(),
            json!({ "rust-suites": { "a": { "binary-path": "/a", "testcases": { "t": { "ignored": false } } } } }).to_string(),
            json!({ "rust-suites": { "a": { "binary-path": "/a", "testcases": { "t": { "filter-match": { "status": "matches" } } } } } }).to_string(),
        ] {
            assert!(parse(&text).is_err(), "{text}");
        }
    }

    #[test]
    fn empty_object_set_fails() {
        let suites = parse(&listing(&[("a", "/a", &[("t", "mismatch", false)])])).expect("parses");
        assert!(object_set(&suites, "t")
            .expect_err("empty")
            .0
            .contains("selects no test"));
    }

    #[test]
    fn missing_representative_fails() {
        let suites = parse(&listing(&[("a", "/a", &[("t", "matches", false)])])).expect("parses");
        assert!(object_set(&suites, "other")
            .expect_err("absent")
            .0
            .contains("representative"));
    }
}
