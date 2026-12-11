//! The per-profile qualification artifact, `target/xtask-coverage/<profile>/artifact.json`.
//!
//! Every field is required and unknown fields are rejected at every level, with exactly one
//! exception: the two ADR-074 budget fields. Each carries one field-level `serde(default)`, so a
//! payload written before the budget existed decodes them as `None` -- no residue exception, the
//! conservative reading. They are the artifact's only `Option` fields, because serde decodes any
//! missing `Option` as `None` even without `default`.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::coverage::profile::Profile;

pub const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub schema_version: u32,
    /// `a5` or `a6`.
    pub profile: String,
    pub packages: Vec<String>,
    pub filter: String,
    /// The crates whose `src` files are measured.
    pub source_scope: Vec<String>,
    /// The compiled selection identity the run used.
    pub selection: String,
    /// The whole `rustc -vV` identity of the instrumenting toolchain.
    pub toolchain: String,
    pub instrumentation: String,
    /// The A5 `coverage-diff` base revision; empty for A6.
    pub baseline: String,
    pub thresholds: Thresholds,
    pub measurements: Measurements,
    /// What the producer computed; the policies ignore it and recompute.
    pub claimed_verdict: ClaimedVerdict,
    /// Every selected test as `<binary-id> <test-name>`.
    pub selected_tests: Vec<String>,
    pub receipts: Vec<Receipt>,
    pub source_commit: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Thresholds {
    /// Raw floor, percent of lines.
    pub min_lines: u32,
    /// Raw floor, percent of branches; `0` when branches are not gated (A5).
    pub min_branches: u32,
    /// ADR-074 residue budget, absolute uncovered lines.
    #[serde(default)]
    pub max_uncovered_lines: Option<u64>,
    /// ADR-074 residue budget, absolute uncovered branches.
    #[serde(default)]
    pub max_uncovered_branches: Option<u64>,
}

impl Thresholds {
    /// The one mapping from a profile's constants: no branch floor is written as `0`.
    pub fn for_profile(profile: &Profile) -> Self {
        Self {
            min_lines: profile.min_lines,
            min_branches: profile.min_branches.unwrap_or(0),
            max_uncovered_lines: profile.max_uncovered_lines,
            max_uncovered_branches: profile.max_uncovered_branches,
        }
    }

    /// The branch floor, `None` when branches are not gated.
    pub fn branch_floor(&self) -> Option<u32> {
        (self.min_branches != 0).then_some(self.min_branches)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Measurements {
    pub lines_covered: u64,
    pub lines_total: u64,
    pub branches_covered: u64,
    pub branches_total: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ClaimedVerdict {
    Pass,
    Fail,
}

/// One recorded command; `exit_code` is `-1` when the process did not exit normally.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub command: String,
    pub exit_code: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactError(pub String);

impl fmt::Display for ArtifactError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "artifact: {}", self.0)
    }
}

pub fn decode(text: &str) -> Result<Artifact, ArtifactError> {
    let artifact: Artifact =
        serde_json::from_str(text).map_err(|error| ArtifactError(error.to_string()))?;
    if artifact.schema_version != SCHEMA_VERSION {
        return Err(ArtifactError(format!(
            "schema_version {} is not {SCHEMA_VERSION}",
            artifact.schema_version
        )));
    }
    Ok(artifact)
}

pub fn encode(artifact: &Artifact) -> String {
    let mut text = serde_json::to_string_pretty(artifact).expect("an artifact always serializes");
    text.push('\n');
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn sample() -> Artifact {
        Artifact {
            schema_version: 1,
            profile: "a6".to_owned(),
            packages: vec!["grax-wire".to_owned()],
            filter: "all()".to_owned(),
            source_scope: vec!["grax-wire".to_owned()],
            selection: "profile=a6 packages=grax-wire".to_owned(),
            toolchain: "rustc 1.0.0-nightly\nhost: host".to_owned(),
            instrumentation: "lines+branches".to_owned(),
            baseline: String::new(),
            thresholds: Thresholds {
                min_lines: 100,
                min_branches: 100,
                max_uncovered_lines: Some(13),
                max_uncovered_branches: Some(3),
            },
            measurements: Measurements {
                lines_covered: 2160,
                lines_total: 2173,
                branches_covered: 229,
                branches_total: 232,
            },
            claimed_verdict: ClaimedVerdict::Fail,
            selected_tests: vec!["grax-wire::phase5_prop wire_parity".to_owned()],
            receipts: vec![Receipt {
                command: "cargo run -p xtask -- coverage --profile a6".to_owned(),
                exit_code: 1,
            }],
            source_commit: "0123456789abcdef0123456789abcdef01234567".to_owned(),
        }
    }

    fn value() -> Value {
        serde_json::from_str(&encode(&sample())).expect("json")
    }

    /// Every object-field path in `value`, descending into objects and array elements.
    fn field_paths(value: &Value, prefix: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
        match value {
            Value::Object(map) => {
                for (key, inner) in map {
                    prefix.push(key.clone());
                    out.push(prefix.clone());
                    field_paths(inner, prefix, out);
                    prefix.pop();
                }
            }
            Value::Array(items) => {
                for (index, inner) in items.iter().enumerate() {
                    prefix.push(index.to_string());
                    field_paths(inner, prefix, out);
                    prefix.pop();
                }
            }
            _ => {}
        }
    }

    fn at<'a>(value: &'a mut Value, path: &[String]) -> &'a mut Value {
        path.iter().fold(value, |node, key| match node {
            Value::Array(items) => &mut items[key.parse::<usize>().expect("index")],
            other => &mut other[key.as_str()],
        })
    }

    fn without(path: &[String]) -> Value {
        let mut value = value();
        let (last, parent) = path.split_last().expect("non-empty");
        at(&mut value, parent)
            .as_object_mut()
            .expect("object")
            .remove(last);
        value
    }

    #[test]
    fn thresholds_map_the_profile_constants() {
        use crate::coverage::profile::{A5, A6};
        let a5 = Thresholds::for_profile(&A5);
        assert_eq!(
            (a5.min_lines, a5.min_branches, a5.branch_floor()),
            (80, 0, None)
        );
        assert_eq!(
            (a5.max_uncovered_lines, a5.max_uncovered_branches),
            (None, None)
        );
        let a6 = Thresholds::for_profile(&A6);
        assert_eq!(a6, sample().thresholds);
        assert_eq!(a6.branch_floor(), Some(100));
    }

    #[test]
    fn artifact_round_trips() {
        let text = encode(&sample());
        assert_eq!(decode(&text).expect("decodes"), sample());
        assert!(text.contains("\"claimed_verdict\": \"FAIL\""));
        let mut legacy = sample();
        legacy.thresholds.max_uncovered_lines = None;
        legacy.thresholds.max_uncovered_branches = None;
        assert_eq!(decode(&encode(&legacy)).expect("decodes"), legacy);
    }

    #[test]
    fn each_budget_field_may_be_omitted() {
        let lines = ["thresholds".to_owned(), "max_uncovered_lines".to_owned()];
        let branches = ["thresholds".to_owned(), "max_uncovered_branches".to_owned()];
        let only_lines = decode(&without(&lines).to_string()).expect("decodes");
        assert_eq!(only_lines.thresholds.max_uncovered_lines, None);
        assert_eq!(only_lines.thresholds.max_uncovered_branches, Some(3));
        let only_branches = decode(&without(&branches).to_string()).expect("decodes");
        assert_eq!(only_branches.thresholds.max_uncovered_lines, Some(13));
        assert_eq!(only_branches.thresholds.max_uncovered_branches, None);
        let mut both = without(&lines);
        both["thresholds"]
            .as_object_mut()
            .expect("object")
            .remove("max_uncovered_branches");
        let both = decode(&both.to_string()).expect("decodes");
        assert_eq!(
            (
                both.thresholds.max_uncovered_lines,
                both.thresholds.max_uncovered_branches
            ),
            (None, None)
        );
    }

    #[test]
    fn every_other_field_is_required() {
        let mut paths = Vec::new();
        field_paths(&value(), &mut Vec::new(), &mut paths);
        assert!(paths.len() > 20, "{paths:?}");
        let mut optional = Vec::new();
        for path in &paths {
            if decode(&without(path).to_string()).is_ok() {
                optional.push(path.join("."));
            }
        }
        optional.sort();
        assert_eq!(
            optional,
            [
                "thresholds.max_uncovered_branches",
                "thresholds.max_uncovered_lines"
            ]
        );
    }

    #[test]
    fn unknown_fields_rejected_at_every_level() {
        for parent in [
            vec![],
            vec!["thresholds".to_owned()],
            vec!["measurements".to_owned()],
            vec!["receipts".to_owned(), "0".to_owned()],
        ] {
            let mut value = value();
            at(&mut value, &parent)
                .as_object_mut()
                .expect("object")
                .insert("extra".to_owned(), json!(1));
            let error = decode(&value.to_string()).expect_err("unknown field");
            assert!(
                error.0.contains("unknown field `extra`"),
                "{parent:?}: {error}"
            );
        }
    }

    #[test]
    fn malformed_and_wrong_version_rejected() {
        let mut wrong_version = value();
        wrong_version["schema_version"] = json!(2);
        let mut wrong_verdict = value();
        wrong_verdict["claimed_verdict"] = json!("QUALIFIED");
        let mut wrong_type = value();
        wrong_type["measurements"]["lines_total"] = json!("2173");
        let mut negative = value();
        negative["measurements"]["lines_covered"] = json!(-1);
        let mut null_floor = value();
        null_floor["thresholds"]["min_lines"] = Value::Null;
        for text in [
            String::new(),
            "{".to_owned(),
            "[]".to_owned(),
            wrong_version.to_string(),
            wrong_verdict.to_string(),
            wrong_type.to_string(),
            negative.to_string(),
            null_floor.to_string(),
        ] {
            assert!(decode(&text).is_err(), "{text}");
        }
        assert!(decode(&wrong_version.to_string())
            .expect_err("version")
            .0
            .contains("schema_version 2 is not 1"));
    }
}
