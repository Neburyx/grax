//! `cargo xtask wire-contract`: H's wire evidence and the inherited descriptor, corpus and
//! producer/consumer witnesses, the prost feature rule, and a read-only guard over the committed
//! wire corpus.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

use crate::feature_policy::{
    cargo_stdout, check_pinned, parse_feature_tree, workspace_root, Violation, TREE_PREFIX_ARGS,
};

/// One cargo invocation of the stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Step {
    pub label: &'static str,
    pub args: &'static [&'static str],
}

#[rustfmt::skip]
pub const STEPS: [Step; 5] = [
    Step { label: "grax-wire clippy",
        args: &["clippy", "--locked", "-p", "grax-wire", "--all-targets", "--no-deps", "--", "-D", "warnings"] },
    Step { label: "grax-wire tests",
        args: &["nextest", "run", "--locked", "--profile", "default", "--no-fail-fast", "--no-tests=fail", "-p", "grax-wire", "-E", "all()"] },
    Step { label: "server fixture corpus",
        args: &["nextest", "run", "--locked", "--profile", "default", "--no-fail-fast", "--no-tests=fail", "-p", "grax-server", "--test", "phase5_fixture_corpus"] },
    Step { label: "testkit fixture discovery",
        args: &["nextest", "run", "--locked", "--profile", "default", "--no-fail-fast", "--no-tests=fail", "-p", "grax-testkit", "--test", "phase5_fixture_discovery"] },
    Step { label: "gRPC surface",
        args: &["nextest", "run", "--locked", "--profile", "default", "--no-fail-fast", "--no-tests=fail", "-p", "grax-server", "--test", "phase5_gate",
            "-E", "test(=phase5_gate::grpc_surface_is_run_schema_health_only)"] },
];

/// The committed wire corpus the stage must leave untouched, relative to the workspace root.
pub const CORPUS_DIR: &str = "crates/grax-wire/fixtures";

/// The prost feature graph query, after [`TREE_PREFIX_ARGS`].
pub const PROST_ARGS: [&str; 7] = [
    "--workspace",
    "-e",
    "features",
    "--target",
    "all",
    "-i",
    "prost",
];
pub const PROST_LABEL: &str = "prost-feature";
pub const PROST_FORBIDDEN: &str = "no-recursion-limit";
pub const PROST_FIXTURE: &str = "xtask/src/wire_contract/fixtures/prost-features.txt";
pub const PROST_BASE: &str = include_str!("wire_contract/fixtures/prost-features.txt");

/// How the stage reaches cargo; tests inject fakes so they never nest clippy or nextest.
pub trait Runner {
    /// Run a step to completion; `Err` when it cannot start or exits non-zero.
    fn status(&mut self, args: &[&str]) -> Result<(), Violation>;
    /// Run a query and return its stdout.
    fn stdout(&mut self, args: &[&str]) -> Result<String, Violation>;
}

/// Runs `$CARGO` (default `cargo`) at the workspace root, with the step's output inherited.
pub struct CargoRunner;

impl Runner for CargoRunner {
    fn status(&mut self, args: &[&str]) -> Result<(), Violation> {
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
        let status = Command::new(cargo)
            .args(args)
            .current_dir(workspace_root())
            .status()
            .map_err(|error| {
                Violation(format!("cannot run `cargo {}`: {error}", args.join(" ")))
            })?;
        if status.success() {
            Ok(())
        } else {
            Err(Violation(format!(
                "`cargo {}` failed ({status})",
                args.join(" ")
            )))
        }
    }

    fn stdout(&mut self, args: &[&str]) -> Result<String, Violation> {
        cargo_stdout(args)
    }
}

/// The prost features of every `prost` root section. The host unit that `prost-build` uses at build
/// time prints as its own section, so several sections are accepted when every root is `prost`.
pub fn prost_features(text: &str) -> Result<Vec<String>, Violation> {
    let nodes = parse_feature_tree(text)?;
    let roots: Vec<&str> = nodes
        .iter()
        .filter(|node| node.depth == 0)
        .map(|node| match &node.feature {
            Some(_) => "<feature line>",
            None => node.name.as_str(),
        })
        .collect();
    if roots.is_empty() || roots.iter().any(|root| *root != "prost") {
        return Err(Violation(format!(
            "incomplete graph evidence: `{PROST_LABEL}` query expected only `prost` roots, found {roots:?}"
        )));
    }
    let mut features: Vec<String> = nodes
        .iter()
        .filter(|node| node.name == "prost")
        .filter_map(|node| node.feature.clone())
        .collect();
    features.sort();
    features.dedup();
    Ok(features)
}

/// `no-recursion-limit` is forbidden, empty evidence is incomplete, and the projection must equal
/// its pinned base.
pub fn check_prost_features(features: &[String]) -> Vec<Violation> {
    if features.is_empty() {
        return vec![Violation(
            "incomplete graph evidence: no resolved prost feature".to_owned(),
        )];
    }
    let live: String = features
        .iter()
        .map(|feature| format!("{PROST_LABEL} {feature}\n"))
        .collect();
    let mut violations: Vec<Violation> = check_pinned(PROST_FIXTURE, PROST_BASE, &live)
        .into_iter()
        .collect();
    if features.iter().any(|feature| feature == PROST_FORBIDDEN) {
        violations.push(Violation(format!(
            "prost feature {PROST_FORBIDDEN} is enabled"
        )));
    }
    violations
}

/// Every regular file below `dir`, by path relative to it, with its bytes. A missing or empty
/// corpus, or any entry that is neither a regular file nor a directory (a symlink, a FIFO), is an
/// error: the guard must never pass vacuously or block on a special file.
pub fn snapshot(dir: &Path) -> Result<BTreeMap<String, Vec<u8>>, Violation> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) -> Result<(), String> {
        let entries = std::fs::read_dir(dir).map_err(|error| error.to_string())?;
        for entry in entries {
            let path = entry.map_err(|error| error.to_string())?.path();
            let kind = std::fs::symlink_metadata(&path)
                .map_err(|error| error.to_string())?
                .file_type();
            let relative = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .into_owned();
            if kind.is_dir() {
                walk(root, &path, out)?;
            } else if kind.is_file() {
                out.insert(
                    relative,
                    std::fs::read(&path).map_err(|error| error.to_string())?,
                );
            } else {
                return Err(format!(
                    "{relative} is neither a regular file nor a directory"
                ));
            }
        }
        Ok(())
    }
    let mut files = BTreeMap::new();
    walk(dir, dir, &mut files)
        .map_err(|error| Violation(format!("cannot read the corpus {}: {error}", dir.display())))?;
    if files.is_empty() {
        return Err(Violation(format!("the corpus {} is empty", dir.display())));
    }
    Ok(files)
}

/// The changes between two snapshots: added, removed and modified paths.
pub fn corpus_changes(
    before: &BTreeMap<String, Vec<u8>>,
    after: &BTreeMap<String, Vec<u8>>,
) -> Vec<Violation> {
    let mut changes = Vec::new();
    for (path, bytes) in after {
        match before.get(path) {
            None => changes.push(Violation(format!("the wire corpus gained {path}"))),
            Some(old) if old != bytes => {
                changes.push(Violation(format!("the wire corpus file {path} changed")))
            }
            Some(_) => {}
        }
    }
    for path in before.keys().filter(|path| !after.contains_key(*path)) {
        changes.push(Violation(format!("the wire corpus lost {path}")));
    }
    changes
}

/// Run every step in order, then the prost rule, between two snapshots of the corpus.
pub fn evaluate(runner: &mut dyn Runner, corpus: &Path) -> Vec<Violation> {
    let before = match snapshot(corpus) {
        Ok(files) => files,
        Err(violation) => return vec![violation],
    };
    let mut violations = Vec::new();
    for step in &STEPS {
        if let Err(error) = runner.status(step.args) {
            violations.push(Violation(format!("step `{}` failed: {error}", step.label)));
        }
    }
    let args: Vec<&str> = TREE_PREFIX_ARGS
        .iter()
        .chain(&PROST_ARGS)
        .copied()
        .collect();
    match runner.stdout(&args).and_then(|text| prost_features(&text)) {
        Ok(features) => violations.extend(check_prost_features(&features)),
        Err(violation) => violations.push(violation),
    }
    match snapshot(corpus) {
        Ok(after) => violations.extend(corpus_changes(&before, &after)),
        Err(violation) => violations.push(violation),
    }
    violations
}

/// The `wire-contract` stage; `true` when every step and check passes.
pub fn run() -> bool {
    let violations = evaluate(&mut CargoRunner, &workspace_root().join(CORPUS_DIR));
    for violation in &violations {
        eprintln!("wire-contract: {violation}");
    }
    if violations.is_empty() {
        println!("wire-contract: ok");
    }
    violations.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    const PROST_TREE: &str =
        "0prost v0.14.6\n1prost feature \"default\"\n1prost feature \"derive\"\n\
                              2prost feature \"default\" (*)\n1prost feature \"std\"\n\n\
                              0prost v0.14.6\n1prost-build v0.14.6 (*)\n";

    /// A scratch corpus under the system temp directory, removed on drop.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir()
                .join(format!("xtask-wire-contract-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(dir.join("nested")).expect("create scratch corpus");
            std::fs::write(dir.join("a.bin"), b"a").expect("write");
            std::fs::write(dir.join("nested/b.bin"), b"b").expect("write");
            Self(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Records every call; fails the steps whose labels it names; may mutate a corpus mid-stage.
    struct Fake {
        calls: Vec<String>,
        fail: Vec<&'static str>,
        tree: String,
        mutate: Option<PathBuf>,
    }

    impl Fake {
        fn passing() -> Self {
            Self {
                calls: Vec::new(),
                fail: Vec::new(),
                tree: PROST_TREE.to_owned(),
                mutate: None,
            }
        }
    }

    impl Runner for Fake {
        fn status(&mut self, args: &[&str]) -> Result<(), Violation> {
            self.calls.push(args.join(" "));
            if let Some(dir) = self.mutate.take() {
                std::fs::write(dir.join("a.bin"), b"changed").expect("mutate");
            }
            match STEPS.iter().find(|step| step.args == args) {
                Some(step) if self.fail.contains(&step.label) => {
                    Err(Violation("exit status: 101".to_owned()))
                }
                _ => Ok(()),
            }
        }

        fn stdout(&mut self, args: &[&str]) -> Result<String, Violation> {
            self.calls.push(args.join(" "));
            Ok(self.tree.clone())
        }
    }

    #[test]
    fn steps_are_pinned_in_order() {
        let lock = "--locked --profile default --no-fail-fast --no-tests=fail";
        assert_eq!(
            STEPS.map(|step| step.args.join(" ")),
            [
                "clippy --locked -p grax-wire --all-targets --no-deps -- -D warnings".to_owned(),
                format!("nextest run {lock} -p grax-wire -E all()"),
                format!("nextest run {lock} -p grax-server --test phase5_fixture_corpus"),
                format!("nextest run {lock} -p grax-testkit --test phase5_fixture_discovery"),
                format!(
                    "nextest run {lock} -p grax-server --test phase5_gate \
                     -E test(=phase5_gate::grpc_surface_is_run_schema_health_only)"
                ),
            ]
        );
    }

    #[test]
    fn all_steps_pass_with_a_fake_runner() {
        let scratch = Scratch::new("pass");
        let mut fake = Fake::passing();
        assert_eq!(evaluate(&mut fake, &scratch.0), Vec::new());
        let mut expected: Vec<String> = STEPS.iter().map(|step| step.args.join(" ")).collect();
        expected.push(
            "tree --locked --prefix depth --color never --workspace -e features --target all -i prost"
                .to_owned(),
        );
        assert_eq!(fake.calls, expected);
    }

    #[test]
    fn a_failing_step_fails_the_stage_and_names_it() {
        let scratch = Scratch::new("fail");
        let mut fake = Fake::passing();
        fake.fail = vec!["grax-wire tests", "gRPC surface"];
        assert_eq!(
            evaluate(&mut fake, &scratch.0),
            vec![
                Violation("step `grax-wire tests` failed: exit status: 101".to_owned()),
                Violation("step `gRPC surface` failed: exit status: 101".to_owned()),
            ]
        );
        assert_eq!(fake.calls.len(), STEPS.len() + 1, "later steps still run");
    }

    #[test]
    fn prost_base_passes() {
        let features = prost_features(PROST_TREE).expect("rooted");
        assert_eq!(features, ["default", "derive", "std"]);
        assert_eq!(check_prost_features(&features), Vec::new());
    }

    #[test]
    fn planted_no_recursion_limit_is_rejected() {
        let tree = format!("{PROST_TREE}1prost feature \"no-recursion-limit\"\n");
        let violations = check_prost_features(&prost_features(&tree).expect("rooted"));
        assert_eq!(
            violations.last(),
            Some(&Violation(
                "prost feature no-recursion-limit is enabled".to_owned()
            ))
        );
        assert_eq!(
            violations.len(),
            2,
            "the pinned base also differs: {violations:?}"
        );
    }

    #[test]
    fn empty_prost_evidence_is_incomplete() {
        let features = prost_features("0prost v0.14.6\n").expect("rooted");
        assert_eq!(
            check_prost_features(&features),
            vec![Violation(
                "incomplete graph evidence: no resolved prost feature".to_owned()
            )]
        );
    }

    #[test]
    fn prost_host_and_target_sections_union() {
        let tree =
            "0prost v0.14.6\n1prost feature \"std\"\n\n0prost v0.14.6\n1prost feature \"derive\"\n";
        assert_eq!(prost_features(tree).expect("rooted"), ["derive", "std"]);
    }

    #[test]
    fn prost_tree_with_another_root_is_incomplete() {
        for tree in [
            "0prost v0.14.6\n1prost feature \"std\"\n\n0tonic v0.14.9\n",
            "0prost v0.14.6\n\n0prost feature \"std\"\n",
        ] {
            let error = prost_features(tree).expect_err("not only prost roots");
            assert!(
                error
                    .0
                    .starts_with("incomplete graph evidence: `prost-feature`"),
                "{error}"
            );
        }
    }

    #[test]
    fn prost_drift_from_base_is_rejected() {
        let features = ["default", "std"].map(str::to_owned);
        let violations = check_prost_features(&features);
        assert_eq!(violations.len(), 1);
        assert!(violations[0].0.starts_with(&format!(
            "pinned resolution fixture {PROST_FIXTURE} no longer equals"
        )));
        assert!(violations[0]
            .0
            .contains("missing [\"prost-feature derive\"]"));
    }

    #[test]
    fn snapshot_diff_detects_add_remove_modify() {
        let scratch = Scratch::new("diff");
        let before = snapshot(&scratch.0).expect("snapshot");
        assert_eq!(before.keys().collect::<Vec<_>>(), ["a.bin", "nested/b.bin"]);
        std::fs::write(scratch.0.join("a.bin"), b"A").expect("modify");
        std::fs::remove_file(scratch.0.join("nested/b.bin")).expect("remove");
        std::fs::write(scratch.0.join("c.bin"), b"c").expect("add");
        let after = snapshot(&scratch.0).expect("snapshot");
        assert_eq!(
            corpus_changes(&before, &after),
            vec![
                Violation("the wire corpus file a.bin changed".to_owned()),
                Violation("the wire corpus gained c.bin".to_owned()),
                Violation("the wire corpus lost nested/b.bin".to_owned()),
            ]
        );
    }

    #[test]
    fn a_step_that_mutates_the_corpus_fails_the_stage() {
        let scratch = Scratch::new("mutate");
        let mut fake = Fake::passing();
        fake.mutate = Some(scratch.0.clone());
        assert_eq!(
            evaluate(&mut fake, &scratch.0),
            vec![Violation("the wire corpus file a.bin changed".to_owned())]
        );
    }

    #[test]
    fn missing_or_empty_corpus_fails_closed() {
        let scratch = Scratch::new("empty");
        let missing = scratch.0.join("absent");
        let mut fake = Fake::passing();
        let violations = evaluate(&mut fake, &missing);
        assert_eq!(violations.len(), 1);
        assert!(violations[0].0.starts_with("cannot read the corpus"));
        assert!(
            fake.calls.is_empty(),
            "no step runs without a corpus snapshot"
        );
        let empty = scratch.0.join("nested-empty");
        std::fs::create_dir(&empty).expect("create");
        assert!(snapshot(&empty).expect_err("empty").0.ends_with("is empty"));
    }

    #[cfg(unix)]
    #[test]
    fn special_entries_fail_the_snapshot_closed() {
        let scratch = Scratch::new("special");
        std::os::unix::fs::symlink(scratch.0.join("a.bin"), scratch.0.join("link.bin"))
            .expect("symlink");
        let error = snapshot(&scratch.0).expect_err("symlink rejected");
        assert!(
            error
                .0
                .ends_with("link.bin is neither a regular file nor a directory"),
            "{error}"
        );
    }

    #[test]
    fn committed_prost_base_is_the_only_wire_contract_fixture() {
        let dir = workspace_root().join("xtask/src/wire_contract/fixtures");
        let names: Vec<String> = std::fs::read_dir(dir)
            .expect("fixtures directory")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert_eq!(names, ["prost-features.txt"]);
        assert!(PROST_FIXTURE.ends_with("/prost-features.txt"));
    }
}
