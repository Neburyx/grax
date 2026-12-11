//! Form B, the R-10 comparison: `perf-gate --r10 --before <dir> --after <dir>`.
//!
//! Owner decisions Q1 and Q2 (2026-12-11). Each directory holds the two `graxbench` reports the
//! defaults name, `imdb-load.json` and `grax-read.json`, read as `serde_json::Value` and navigated by
//! key (no serde decoder shape; only the canonical `store_*` memory keys are read).
//!
//! - **Metrics (Q1):** `imdb-load`'s `title_rate_per_sec` and `person_rate_per_sec` (the node phases)
//!   and `edge_rate_per_sec`, higher is better; `grax-read`'s `workloads.one_hop` and
//!   `workloads.two_hop` `p50_ms` and `p99_ms`, lower is better.
//! - **Tolerance:** 5%, compiled in. Higher-is-better is within tolerance when
//!   `after × 20 ≥ before × 19`; lower-is-better when `after × 20 ≤ before × 21`. Inclusive and
//!   one-sided: an improvement of any size passes.
//! - **Comparability** (this form's provenance check, workload identity only): each report pair's
//!   identity fields must be equal, compared key by key as JSON values.
//! - **Missing evidence:** an absent directory or file, unreadable or non-JSON content, a missing metric
//!   or identity field, or a metric that is not a finite, strictly positive number. The `before` side
//!   missing is `baseline unavailable` (Q2); both are exit 1, never a pass.

use std::fmt;
use std::path::Path;

use serde_json::Value;

/// Whether a larger value of a metric is better.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    HigherIsBetter,
    LowerIsBetter,
}

/// One compared report: its file, its identity fields and its metrics, as key paths.
struct ReportSpec {
    file: &'static str,
    identity: &'static [&'static [&'static str]],
    metrics: &'static [(&'static [&'static str], Direction)],
}

const REPORTS: [ReportSpec; 2] = [
    ReportSpec {
        file: "imdb-load.json",
        identity: &[
            &["dataset"],
            &["mode"],
            &["titles"],
            &["persons"],
            &["edges"],
            &["batch"],
            &["memory", "ceiling_mib"],
            &["memory", "store_cache_mib"],
            &["write_amplification", "device"],
        ],
        metrics: &[
            (&["title_rate_per_sec"], Direction::HigherIsBetter),
            (&["person_rate_per_sec"], Direction::HigherIsBetter),
            (&["edge_rate_per_sec"], Direction::HigherIsBetter),
        ],
    },
    ReportSpec {
        file: "grax-read.json",
        identity: &[
            &["transport"],
            &["dialect"],
            &["threads"],
            &["spec", "nodes"],
            &["memory", "ceiling_mib"],
            &["memory", "store_cache_mib"],
            &["workloads", "one_hop", "ops"],
            &["workloads", "two_hop", "ops"],
        ],
        metrics: &[
            (
                &["workloads", "one_hop", "p50_ms"],
                Direction::LowerIsBetter,
            ),
            (
                &["workloads", "one_hop", "p99_ms"],
                Direction::LowerIsBetter,
            ),
            (
                &["workloads", "two_hop", "p50_ms"],
                Direction::LowerIsBetter,
            ),
            (
                &["workloads", "two_hop", "p99_ms"],
                Direction::LowerIsBetter,
            ),
        ],
    },
];

/// The number of compared metrics.
pub const METRIC_COUNT: usize = 7;

/// One side's extracted values: per report, its identity values and its metrics.
#[derive(Debug, Clone, PartialEq)]
pub struct Side {
    identity: Vec<(String, Value)>,
    metrics: Vec<(String, Direction, f64)>,
}

/// Which side failed to load.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Which {
    Before,
    After,
}

/// Why the comparison cannot be made or did not pass its inputs.
#[derive(Debug, Clone, PartialEq)]
pub enum R10Error {
    /// The `before` side could not be read: the baseline is unavailable.
    BaselineUnavailable(String),
    /// The `after` side could not be read.
    MissingEvidence(String),
    /// An identity field differs between the sides.
    ProvenanceMismatch {
        field: String,
        before: Value,
        after: Value,
    },
}

impl fmt::Display for R10Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            R10Error::BaselineUnavailable(why) => write!(f, "baseline unavailable: {why}"),
            R10Error::MissingEvidence(why) => write!(f, "missing evidence: {why}"),
            R10Error::ProvenanceMismatch {
                field,
                before,
                after,
            } => write!(
                f,
                "provenance mismatch: {field} is {before} before but {after} after"
            ),
        }
    }
}

fn dotted(path: &[&str]) -> String {
    path.join(".")
}

fn lookup<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter().try_fold(value, |value, key| value.get(*key))
}

/// Read and extract one side; every failure is one line describing what is missing.
fn load_side(root: &Path, dir: &str) -> Result<Side, String> {
    let dir_path = root.join(dir);
    if !dir_path.is_dir() {
        return Err(format!("no report directory {dir:?}"));
    }
    let mut side = Side {
        identity: Vec::new(),
        metrics: Vec::new(),
    };
    for report in &REPORTS {
        let file = format!("{dir}/{}", report.file);
        let text = std::fs::read_to_string(dir_path.join(report.file))
            .map_err(|error| format!("cannot read {file:?}: {:?}", error.to_string()))?;
        let value: Value = serde_json::from_str(&text)
            .map_err(|error| format!("{file:?} is not JSON: {:?}", error.to_string()))?;
        for path in report.identity {
            let name = format!("{}:{}", report.file, dotted(path));
            let found = lookup(&value, path)
                .ok_or_else(|| format!("{file:?} has no identity field {}", dotted(path)))?;
            side.identity.push((name, found.clone()));
        }
        for (path, direction) in report.metrics {
            let name = format!("{}:{}", report.file, dotted(path));
            let number = lookup(&value, path)
                .and_then(Value::as_f64)
                .ok_or_else(|| format!("{file:?} has no numeric metric {}", dotted(path)))?;
            if !(number.is_finite() && number > 0.0) {
                return Err(format!(
                    "{file:?} metric {} is {number}, not a finite positive number",
                    dotted(path)
                ));
            }
            side.metrics.push((name, *direction, number));
        }
    }
    Ok(side)
}

/// Whether `after` is within the 5% tolerance of `before` in the metric's direction.
pub fn within_tolerance(direction: Direction, before: f64, after: f64) -> bool {
    match direction {
        Direction::HigherIsBetter => after * 20.0 >= before * 19.0,
        Direction::LowerIsBetter => after * 20.0 <= before * 21.0,
    }
}

/// One compared metric.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricRow {
    pub name: String,
    pub direction: Direction,
    pub before: f64,
    pub after: f64,
    pub within: bool,
}

/// The completed comparison.
#[derive(Debug, Clone, PartialEq)]
pub struct Comparison {
    pub rows: Vec<MetricRow>,
}

impl Comparison {
    pub fn passed(&self) -> bool {
        !self.rows.is_empty() && self.rows.iter().all(|row| row.within)
    }

    /// The deterministic report text.
    pub fn render(&self, before: &str, after: &str) -> String {
        let mut text = format!(
            "perf-gate r10: before {before:?}, after {after:?}, tolerance 5% (one-sided)\n"
        );
        for row in &self.rows {
            let direction = match row.direction {
                Direction::HigherIsBetter => "higher is better",
                Direction::LowerIsBetter => "lower is better",
            };
            let verdict = if row.within {
                "within tolerance"
            } else {
                "regression beyond 5%"
            };
            text.push_str(&format!(
                "perf-gate r10 {} ({direction}): before {}, after {}: {verdict}\n",
                row.name, row.before, row.after
            ));
        }
        let within = self.rows.iter().filter(|row| row.within).count();
        let total = self.rows.len();
        if self.passed() {
            text.push_str(&format!(
                "perf-gate r10: pass ({within}/{total} within tolerance)\n"
            ));
        } else {
            let regressions = self
                .rows
                .iter()
                .filter(|row| !row.within)
                .map(|row| row.name.as_str())
                .collect::<Vec<_>>();
            text.push_str(&format!(
                "perf-gate r10: fail ({within}/{total} within tolerance; regressions: {})\n",
                regressions.join(", ")
            ));
        }
        text
    }
}

/// Load both sides under `root`, check comparability, and compare every metric.
pub fn compare(root: &Path, before: &str, after: &str) -> Result<Comparison, R10Error> {
    let before_side = load_side(root, before).map_err(R10Error::BaselineUnavailable)?;
    let after_side = load_side(root, after).map_err(R10Error::MissingEvidence)?;
    for ((field, before_value), (_, after_value)) in
        before_side.identity.iter().zip(&after_side.identity)
    {
        if before_value != after_value {
            return Err(R10Error::ProvenanceMismatch {
                field: field.clone(),
                before: before_value.clone(),
                after: after_value.clone(),
            });
        }
    }
    let rows = before_side
        .metrics
        .iter()
        .zip(&after_side.metrics)
        .map(|((name, direction, before), (_, _, after))| MetricRow {
            name: name.clone(),
            direction: *direction,
            before: *before,
            after: *after,
            within: within_tolerance(*direction, *before, *after),
        })
        .collect();
    Ok(Comparison { rows })
}

#[cfg(test)]
pub(crate) mod fixtures {
    //! `graxbench`-shaped report fixtures.

    use serde_json::{json, Value};
    use std::path::Path;

    pub(crate) fn imdb_load() -> Value {
        json!({
            "dataset": "imdb",
            "engine": "grax",
            "mode": "ingest",
            "write_amplification": {"device": "disk3", "whole_load": {"ratio": 1.5}},
            "titles": 1000,
            "persons": 2000,
            "edges": 5000,
            "batch": 500,
            "memory": {"ceiling_mib": 11264, "store_cache_mib": 4096},
            "title_secs": 2.0,
            "title_rate_per_sec": 500.0,
            "person_secs": 4.0,
            "person_rate_per_sec": 500.0,
            "edge_secs": 10.0,
            "edge_rate_per_sec": 500.0
        })
    }

    pub(crate) fn grax_read() -> Value {
        let workload =
            |p50: f64, p99: f64| json!({"ops": 2000, "p50_ms": p50, "p99_ms": p99, "mean_ms": 1.0});
        json!({
            "engine": "grax",
            "transport": "embedded",
            "dialect": "gql",
            "threads": 1,
            "spec": {"nodes": 10_000_000},
            "memory": {"ceiling_mib": 11264, "store_cache_mib": 4096},
            "workloads": {
                "point_lookup": workload(0.1, 0.2),
                "one_hop": workload(1.0, 2.0),
                "two_hop": workload(4.0, 8.0)
            }
        })
    }

    /// Write a side's two reports under `root/dir`.
    pub(crate) fn write_side(root: &Path, dir: &str, imdb_load: &Value, grax_read: &Value) {
        let dir = root.join(dir);
        std::fs::create_dir_all(&dir).expect("report dir");
        std::fs::write(dir.join("imdb-load.json"), imdb_load.to_string()).expect("write");
        std::fs::write(dir.join("grax-read.json"), grax_read.to_string()).expect("write");
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::{grax_read, imdb_load, write_side};
    use super::*;
    use serde_json::json;
    use std::path::PathBuf;

    struct Root(PathBuf);

    impl Root {
        fn new(tag: &str) -> Root {
            let root = std::env::temp_dir()
                .join(format!("xtask-perf-gate-r10-{tag}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(&root).expect("root");
            Root(root)
        }
    }

    impl Drop for Root {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn the_tolerance_is_inclusive_one_sided_and_direction_aware() {
        use Direction::*;
        // Exactly representable boundaries: 95 and 105 against 100.
        assert!(within_tolerance(HigherIsBetter, 100.0, 95.0));
        assert!(!within_tolerance(HigherIsBetter, 100.0, 94.96875));
        assert!(within_tolerance(HigherIsBetter, 100.0, 1_000.0));
        assert!(within_tolerance(LowerIsBetter, 100.0, 105.0));
        assert!(!within_tolerance(LowerIsBetter, 100.0, 105.03125));
        assert!(within_tolerance(LowerIsBetter, 100.0, 0.5));
        // Binary fractions: 0.95 × 2 = 1.9 is not exact, so 1.90625 and 1.875 bracket it.
        assert!(within_tolerance(HigherIsBetter, 2.0, 1.90625));
        assert!(!within_tolerance(HigherIsBetter, 2.0, 1.875));
        assert!(within_tolerance(LowerIsBetter, 2.0, 2.09375));
        assert!(!within_tolerance(LowerIsBetter, 2.0, 2.125));
    }

    #[test]
    fn identical_sides_pass_every_metric() {
        let root = Root::new("same");
        write_side(&root.0, "before", &imdb_load(), &grax_read());
        write_side(&root.0, "after", &imdb_load(), &grax_read());
        let comparison = compare(&root.0, "before", "after").expect("compares");
        assert_eq!(comparison.rows.len(), METRIC_COUNT);
        assert!(comparison.passed());
        let names = comparison
            .rows
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            [
                "imdb-load.json:title_rate_per_sec",
                "imdb-load.json:person_rate_per_sec",
                "imdb-load.json:edge_rate_per_sec",
                "grax-read.json:workloads.one_hop.p50_ms",
                "grax-read.json:workloads.one_hop.p99_ms",
                "grax-read.json:workloads.two_hop.p50_ms",
                "grax-read.json:workloads.two_hop.p99_ms",
            ]
        );
    }

    #[test]
    fn a_regression_on_either_side_of_each_metric_family_fails() {
        let root = Root::new("regress");
        write_side(&root.0, "before", &imdb_load(), &grax_read());
        // The edge rate exactly at its boundary (475 = 500 × 0.95) and a two-hop p99 inside it
        // (8.25 against 8) pass; just past the boundaries, they fail.
        let mut load = imdb_load();
        load["edge_rate_per_sec"] = json!(475.0);
        let mut read = grax_read();
        read["workloads"]["two_hop"]["p99_ms"] = json!(8.25);
        write_side(&root.0, "after", &load, &read);
        let comparison = compare(&root.0, "before", "after").expect("compares");
        assert!(comparison.passed(), "{comparison:?}");
        load["edge_rate_per_sec"] = json!(474.0);
        read["workloads"]["one_hop"]["p50_ms"] = json!(1.0625);
        write_side(&root.0, "after", &load, &read);
        let comparison = compare(&root.0, "before", "after").expect("compares");
        assert!(!comparison.passed());
        let failed = comparison
            .rows
            .iter()
            .filter(|row| !row.within)
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            failed,
            [
                "imdb-load.json:edge_rate_per_sec",
                "grax-read.json:workloads.one_hop.p50_ms"
            ]
        );
        let text = comparison.render("before", "after");
        assert!(text.ends_with(
            "perf-gate r10: fail (5/7 within tolerance; regressions: imdb-load.json:edge_rate_per_sec, grax-read.json:workloads.one_hop.p50_ms)\n"
        ), "{text}");
        assert_eq!(text.lines().count(), 9);
    }

    #[test]
    fn the_report_text_is_golden() {
        let root = Root::new("golden");
        write_side(&root.0, "before", &imdb_load(), &grax_read());
        let mut read = grax_read();
        read["workloads"]["one_hop"]["p99_ms"] = json!(1.5);
        write_side(&root.0, "after", &imdb_load(), &read);
        let text = compare(&root.0, "before", "after")
            .expect("compares")
            .render("before", "after");
        assert_eq!(
            text,
            "perf-gate r10: before \"before\", after \"after\", tolerance 5% (one-sided)\n\
             perf-gate r10 imdb-load.json:title_rate_per_sec (higher is better): before 500, after 500: within tolerance\n\
             perf-gate r10 imdb-load.json:person_rate_per_sec (higher is better): before 500, after 500: within tolerance\n\
             perf-gate r10 imdb-load.json:edge_rate_per_sec (higher is better): before 500, after 500: within tolerance\n\
             perf-gate r10 grax-read.json:workloads.one_hop.p50_ms (lower is better): before 1, after 1: within tolerance\n\
             perf-gate r10 grax-read.json:workloads.one_hop.p99_ms (lower is better): before 2, after 1.5: within tolerance\n\
             perf-gate r10 grax-read.json:workloads.two_hop.p50_ms (lower is better): before 4, after 4: within tolerance\n\
             perf-gate r10 grax-read.json:workloads.two_hop.p99_ms (lower is better): before 8, after 8: within tolerance\n\
             perf-gate r10: pass (7/7 within tolerance)\n"
        );
    }

    #[test]
    fn each_identity_field_that_differs_is_a_provenance_mismatch() {
        let root = Root::new("identity");
        write_side(&root.0, "before", &imdb_load(), &grax_read());
        for report in &REPORTS {
            for path in report.identity {
                let (mut load, mut read) = (imdb_load(), grax_read());
                let target = if report.file == "imdb-load.json" {
                    &mut load
                } else {
                    &mut read
                };
                let mut slot = &mut *target;
                for key in *path {
                    slot = slot.get_mut(*key).expect("fixture field");
                }
                *slot = json!("changed");
                write_side(&root.0, "after", &load, &read);
                let error = compare(&root.0, "before", "after").expect_err("mismatch");
                let field = format!("{}:{}", report.file, dotted(path));
                assert!(
                    matches!(&error, R10Error::ProvenanceMismatch { field: f, .. } if *f == field),
                    "{field}: {error:?}"
                );
                assert!(!error.to_string().contains('\n'));
            }
        }
        // Keys outside the identity set, including other memory keys, are ignored.
        let (mut load, mut read) = (imdb_load(), grax_read());
        load["memory"]["other_cache_mib"] = json!(1);
        read["memory"]["other_cache_mib"] = json!(2);
        read["engine"] = json!("other");
        load["write_amplification"]["whole_load"] = json!({"ratio": 9.0});
        write_side(&root.0, "after", &load, &read);
        assert!(compare(&root.0, "before", "after")
            .expect("compares")
            .passed());
    }

    #[test]
    fn missing_inputs_are_missing_evidence_and_a_missing_before_is_baseline_unavailable() {
        let root = Root::new("missing");
        write_side(&root.0, "after", &imdb_load(), &grax_read());
        let error = compare(&root.0, "before", "after").expect_err("no before");
        assert!(
            matches!(error, R10Error::BaselineUnavailable(_)),
            "{error:?}"
        );
        assert!(error.to_string().starts_with("baseline unavailable: "));
        write_side(&root.0, "before", &imdb_load(), &grax_read());
        assert!(matches!(
            compare(&root.0, "before", "elsewhere"),
            Err(R10Error::MissingEvidence(_))
        ));
        type Spoil = fn(&Path);
        let cases: [(&str, Spoil); 4] = [
            ("absent file", |dir| {
                std::fs::remove_file(dir.join("grax-read.json")).expect("rm")
            }),
            ("non-JSON", |dir| {
                std::fs::write(dir.join("imdb-load.json"), "{").expect("w")
            }),
            ("non-UTF-8", |dir| {
                std::fs::write(dir.join("imdb-load.json"), [0xff]).expect("w")
            }),
            ("a directory", |dir| {
                std::fs::remove_file(dir.join("imdb-load.json")).expect("rm");
                std::fs::create_dir(dir.join("imdb-load.json")).expect("mkdir");
            }),
        ];
        for (case, spoil) in cases {
            let _ = std::fs::remove_dir_all(root.0.join("after"));
            write_side(&root.0, "after", &imdb_load(), &grax_read());
            spoil(&root.0.join("after"));
            let error = compare(&root.0, "before", "after").expect_err(case);
            assert!(
                matches!(error, R10Error::MissingEvidence(_)),
                "{case}: {error:?}"
            );
            assert!(!error.to_string().contains('\n'), "{case}");
            // The same spoiled directory as the before side is baseline unavailable.
            let error = compare(&root.0, "after", "before").expect_err(case);
            assert!(
                matches!(error, R10Error::BaselineUnavailable(_)),
                "{case}: {error:?}"
            );
        }
    }

    #[test]
    fn a_missing_field_or_a_non_positive_or_non_numeric_metric_is_missing_evidence() {
        let root = Root::new("fields");
        write_side(&root.0, "before", &imdb_load(), &grax_read());
        type Spoil = fn(&mut serde_json::Value, &mut serde_json::Value);
        let cases: [(&str, Spoil); 9] = [
            ("missing metric", |l, _| {
                l.as_object_mut()
                    .expect("object")
                    .remove("title_rate_per_sec");
            }),
            ("missing nested metric", |_, r| {
                r["workloads"]["two_hop"]
                    .as_object_mut()
                    .expect("object")
                    .remove("p99_ms");
            }),
            ("missing workload", |_, r| {
                r["workloads"]
                    .as_object_mut()
                    .expect("object")
                    .remove("one_hop");
            }),
            ("missing identity", |l, _| {
                l["write_amplification"]
                    .as_object_mut()
                    .expect("object")
                    .remove("device");
            }),
            ("zero", |l, _| l["edge_rate_per_sec"] = json!(0.0)),
            ("negative", |_, r| {
                r["workloads"]["one_hop"]["p50_ms"] = json!(-1.0)
            }),
            ("string", |l, _| l["person_rate_per_sec"] = json!("500")),
            ("null", |_, r| {
                r["workloads"]["two_hop"]["p50_ms"] = json!(null)
            }),
            ("not an object", |_, r| r["workloads"] = json!([1, 2])),
        ];
        for (case, spoil) in cases {
            let (mut load, mut read) = (imdb_load(), grax_read());
            spoil(&mut load, &mut read);
            write_side(&root.0, "after", &load, &read);
            let error = compare(&root.0, "before", "after").expect_err(case);
            assert!(
                matches!(error, R10Error::MissingEvidence(_)),
                "{case}: {error:?}"
            );
            // A zero before would otherwise let any after pass: it is baseline unavailable.
            let error = compare(&root.0, "after", "before").expect_err(case);
            assert!(
                matches!(error, R10Error::BaselineUnavailable(_)),
                "{case}: {error:?}"
            );
        }
    }
}
