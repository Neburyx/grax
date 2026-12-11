//! `cargo xtask coverage --profile <a5|a6>`: one locked, isolated, instrumented nextest run over the
//! profile's compiled selection, merged and exported over exactly the selected test binaries. Any
//! failure on the way is INCOMPLETE, which is never shown as a measurement.

use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::Value;

use super::args::{self, CoverageArgs};
use super::nextest_list;
use super::profile::{self, Channel, Instrumentation, Profile, ProfileId};
use super::summary::{self, RawVerdict, Summary};
use super::toolchain::{self, SystemProbe, Tools};

/// An inherited variable that would replace the instrumentation flags; removed from cargo steps.
/// `RUSTC`, `RUSTDOC` and the wrappers are set explicitly instead (an empty wrapper also overrides
/// a configured one).
pub const CLEARED_ENV: [&str; 1] = ["CARGO_ENCODED_RUSTFLAGS"];

/// One external command: program, arguments and the environment it sets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    pub program: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
}

fn quoted(word: &str) -> String {
    let plain = !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_./=:,+%@".contains(c));
    if plain {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', r"'\''"))
    }
}

impl Step {
    /// A shell-like rendering for evidence: `env -u …` for the cleared variables, then assignments.
    pub fn render(&self) -> String {
        let mut words: Vec<String> = Vec::new();
        if !self.env.is_empty() {
            words.push("env".to_owned());
            for name in CLEARED_ENV {
                words.push(format!("-u {name}"));
            }
            words.extend(self.env.iter().map(|(k, v)| format!("{k}={}", quoted(v))));
        }
        words.push(quoted(&self.program));
        words.extend(self.args.iter().map(|arg| quoted(arg)));
        words.join(" ")
    }
}

/// External effects of a run; injected in tests.
pub trait Runner {
    fn tools(&mut self, channel: Channel) -> Result<Tools, String>;
    /// Run to completion and return stdout; `Err` when it cannot start or exits non-zero.
    fn capture(&mut self, step: &Step) -> Result<String, String>;
    /// Run to completion with inherited output; `Err` when it cannot start or exits non-zero.
    fn run(&mut self, step: &Step) -> Result<(), String>;
}

/// The system runner: every step runs at the workspace root.
pub struct SystemRunner {
    pub root: PathBuf,
}

impl SystemRunner {
    fn command(&self, step: &Step) -> Command {
        let mut command = Command::new(&step.program);
        command.args(&step.args).current_dir(&self.root);
        if !step.env.is_empty() {
            for name in CLEARED_ENV {
                command.env_remove(name);
            }
            command.envs(step.env.iter().map(|(k, v)| (k, v)));
        }
        command
    }
}

impl Runner for SystemRunner {
    fn tools(&mut self, channel: Channel) -> Result<Tools, String> {
        toolchain::resolve(&mut SystemProbe, channel).map_err(|error| error.to_string())
    }

    fn capture(&mut self, step: &Step) -> Result<String, String> {
        let output = self
            .command(step)
            .stderr(Stdio::inherit())
            .output()
            .map_err(|error| format!("cannot run `{}`: {error}", step.render()))?;
        if !output.status.success() {
            return Err(format!("`{}` failed ({})", step.render(), output.status));
        }
        String::from_utf8(output.stdout)
            .map_err(|_| format!("`{}` printed non-UTF-8", step.render()))
    }

    fn run(&mut self, step: &Step) -> Result<(), String> {
        let status = self
            .command(step)
            .status()
            .map_err(|error| format!("cannot run `{}`: {error}", step.render()))?;
        if status.success() {
            Ok(())
        } else {
            Err(format!("`{}` failed ({status})", step.render()))
        }
    }
}

/// The per-profile files, all under `<root>/target/xtask-coverage/<profile>/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfilePaths {
    pub build: PathBuf,
    pub profraw: PathBuf,
    pub merged: PathBuf,
    /// The byproduct export (written from P3 on; cleared here).
    pub export: PathBuf,
}

impl ProfilePaths {
    pub fn new(root: &Path, id: ProfileId) -> Self {
        let base = root.join("target").join("xtask-coverage").join(id.name());
        Self {
            build: base.join("build"),
            profraw: base.join("profraw"),
            merged: base.join("merged.profdata"),
            export: base.join("export.json"),
        }
    }
}

/// The selection arguments shared by `nextest list` and `nextest run`; `targets` is the explicit
/// interim target list (S6), empty for the intended scope.
pub fn selection_args(profile: &Profile, targets: &[String]) -> Vec<String> {
    let mut args: Vec<String> = ["--locked", "--profile", "default", "--all-features"]
        .map(String::from)
        .to_vec();
    for package in profile.packages {
        args.extend(["-p".to_owned(), (*package).to_owned()]);
    }
    args.extend(targets.iter().cloned());
    args.extend(["-E".to_owned(), profile.filter.to_owned()]);
    args
}

/// `nextest run` with the selection; reused verbatim by the producers.
pub fn run_args(profile: &Profile, targets: &[String]) -> Vec<String> {
    let mut args = vec!["nextest".to_owned(), "run".to_owned()];
    args.extend(["--no-fail-fast", "--no-tests=fail"].map(String::from));
    args.extend(selection_args(profile, targets));
    args
}

pub fn list_args(profile: &Profile, targets: &[String]) -> Vec<String> {
    let mut args = vec!["nextest".to_owned(), "list".to_owned()];
    args.extend(["--message-format", "json"].map(String::from));
    args.extend(selection_args(profile, targets));
    args
}

/// `cargo metadata` for the explicit interim target list; no instrumentation is involved.
pub fn metadata_step(tools: &Tools) -> Step {
    Step {
        program: path_text(&tools.sysroot.join("bin").join("cargo")),
        args: ["metadata", "--locked", "--no-deps", "--format-version", "1"]
            .map(String::from)
            .to_vec(),
        env: Vec::new(),
    }
}

/// S6: with interim exclusions, `--lib --bins` plus every test target a default `nextest run`
/// selects (kind `test`, `test` not `false`), named one by one minus the excluded ones; without
/// exclusions, nothing (the intended scope). Examples are not compiled: the default run builds them
/// only as plain binaries, which explicit flags cannot request, and no example is ever measured. A
/// stale or ambiguous exclusion fails closed.
pub fn explicit_targets(profile: &Profile, metadata: &Value) -> Result<Vec<String>, String> {
    if profile.interim_exclusions.is_empty() {
        return Ok(Vec::new());
    }
    let packages = metadata
        .get("packages")
        .and_then(Value::as_array)
        .ok_or("metadata has no `packages` array")?;
    let mut tests: Vec<(&str, String)> = Vec::new();
    for name in profile.packages {
        let package = packages
            .iter()
            .find(|package| package.get("name").and_then(Value::as_str) == Some(name))
            .ok_or_else(|| format!("package `{name}` is not in the metadata"))?;
        let targets = package
            .get("targets")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("package `{name}` has no `targets` array"))?;
        for target in targets {
            let kinds = target
                .get("kind")
                .and_then(Value::as_array)
                .ok_or_else(|| format!("a `{name}` target has no `kind` array"))?;
            let tested = target.get("test").and_then(Value::as_bool) != Some(false);
            if tested && kinds.iter().any(|kind| kind.as_str() == Some("test")) {
                let target_name = target
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("a `{name}` test target has no name"))?;
                tests.push((name, target_name.to_owned()));
            }
        }
    }
    for excluded in profile.interim_exclusions {
        if !tests
            .iter()
            .any(|(package, target)| *package == excluded.package && target == excluded.target)
        {
            return Err(format!(
                "stale exclusion: `{}` has no test target `{}`",
                excluded.package, excluded.target
            ));
        }
        if let Some((other, _)) = tests
            .iter()
            .find(|(package, target)| *package != excluded.package && target == excluded.target)
        {
            return Err(format!(
                "excluded name `{}` is also a test target of `{other}`",
                excluded.target
            ));
        }
    }
    let mut names: Vec<String> = tests
        .into_iter()
        .map(|(_, target)| target)
        .filter(|target| {
            !profile
                .interim_exclusions
                .iter()
                .any(|excluded| excluded.target == target)
        })
        .collect();
    names.sort();
    names.dedup();
    let mut args = ["--lib", "--bins"].map(String::from).to_vec();
    for name in names {
        args.extend(["--test".to_owned(), name]);
    }
    Ok(args)
}

pub fn rustflags(profile: &Profile) -> &'static str {
    match profile.instrumentation {
        Instrumentation::Lines => "-C instrument-coverage",
        Instrumentation::LinesAndBranches => "-C instrument-coverage -Z coverage-options=branch",
    }
}

fn path_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// A cargo step bound to the probed toolchain: its own `cargo`, `rustc` and `rustdoc`.
pub fn cargo_step(
    profile: &Profile,
    tools: &Tools,
    paths: &ProfilePaths,
    args: Vec<String>,
) -> Step {
    let bin = tools.sysroot.join("bin");
    Step {
        program: path_text(&bin.join("cargo")),
        args,
        env: vec![
            ("RUSTC".to_owned(), path_text(&bin.join("rustc"))),
            ("RUSTDOC".to_owned(), path_text(&bin.join("rustdoc"))),
            ("RUSTC_WRAPPER".to_owned(), String::new()),
            ("RUSTC_WORKSPACE_WRAPPER".to_owned(), String::new()),
            ("RUSTFLAGS".to_owned(), rustflags(profile).to_owned()),
            ("CARGO_TARGET_DIR".to_owned(), path_text(&paths.build)),
            (
                "LLVM_PROFILE_FILE".to_owned(),
                path_text(&paths.profraw.join("%p-%8m.profraw")),
            ),
        ],
    }
}

/// Why a run produced no measurement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Incomplete(pub String);

impl fmt::Display for Incomplete {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

fn incomplete(stage: &str, why: impl fmt::Display) -> Incomplete {
    Incomplete(format!("{stage}: {why}"))
}

#[derive(Debug, Clone)]
pub struct Measurement {
    pub tools: Tools,
    /// [`profile::selection_identity`] of the profile measured.
    pub selection: String,
    /// The explicit target arguments (S6); empty for the intended scope.
    pub targets: Vec<String>,
    pub run: Step,
    pub objects: Vec<PathBuf>,
    pub selected_tests: Vec<String>,
    pub export: Value,
    /// The exact `llvm-cov export` stdout, as written to the byproduct and `--json-out`.
    pub export_text: String,
    pub summary: Summary,
    pub verdict: RawVerdict,
}

fn remove_file_if_present(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        // A missing parent (or a parent that is a file) means there is nothing to remove.
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(())
        }
        other => other,
    }
}

fn reset_dir(path: &Path) -> std::io::Result<()> {
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        other => other?,
    }
    fs::create_dir_all(path)
}

fn profraw_files(dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "profraw") && path.is_file() {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

/// The explicit interim target arguments (S6), read through `cargo metadata` only when the profile
/// has exclusions; the producers rebuild the same nextest argv with it.
pub fn resolve_selection(
    runner: &mut dyn Runner,
    tools: &Tools,
    profile: &Profile,
) -> Result<Vec<String>, Incomplete> {
    if profile.interim_exclusions.is_empty() {
        return Ok(Vec::new());
    }
    let text = runner
        .capture(&metadata_step(tools))
        .map_err(|why| incomplete("selection", why))?;
    let metadata: Value = serde_json::from_str(&text)
        .map_err(|why| incomplete("selection", format!("metadata is not JSON: {why}")))?;
    explicit_targets(profile, &metadata).map_err(|why| incomplete("selection", why))
}

/// A `--json-out` path: relative paths resolve against the workspace root, never the cwd.
pub fn resolve_output(root: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        root.join(path)
    }
}

fn write_output(path: &Path, text: &str) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, text)
}

/// Clear, preflight, select, list, run, merge, export, summarize, then write the byproduct (and
/// `json_out`): the first failure is INCOMPLETE and leaves no export behind.
pub fn measure(
    runner: &mut dyn Runner,
    root: &Path,
    profile: &Profile,
    json_out: Option<&Path>,
) -> Result<Measurement, Incomplete> {
    // Clear before anything can fail, so no failed run leaves an earlier export behind.
    let paths = ProfilePaths::new(root, profile.id);
    let outputs: Vec<PathBuf> = std::iter::once(paths.export.clone())
        .chain(json_out.map(|path| resolve_output(root, path)))
        .collect();
    outputs
        .iter()
        .try_for_each(|path| remove_file_if_present(path))
        .and_then(|()| remove_file_if_present(&paths.merged))
        .and_then(|()| reset_dir(&paths.profraw))
        .map_err(|why| incomplete("clear", why))?;
    let tools = runner
        .tools(profile.channel)
        .map_err(|why| incomplete("toolchain", why))?;

    let targets = resolve_selection(runner, &tools, profile)?;

    let list = cargo_step(profile, &tools, &paths, list_args(profile, &targets));
    let listing = runner
        .capture(&list)
        .map_err(|why| incomplete("list", why))?;
    let suites = nextest_list::parse(&listing).map_err(|why| incomplete("list", why))?;
    let objects = nextest_list::object_set(&suites, profile.representative_test)
        .map_err(|why| incomplete("list", why))?;
    // Listing runs the instrumented binaries too; only the test run's profile data may count.
    reset_dir(&paths.profraw).map_err(|why| incomplete("clear", why))?;

    let run = cargo_step(profile, &tools, &paths, run_args(profile, &targets));
    runner.run(&run).map_err(|why| incomplete("run", why))?;
    let raw = profraw_files(&paths.profraw).map_err(|why| incomplete("profile data", why))?;
    if raw.is_empty() {
        return Err(incomplete(
            "profile data",
            format!("no .profraw file in {}", paths.profraw.display()),
        ));
    }

    let mut merge_args = vec!["merge".to_owned(), "-sparse".to_owned()];
    merge_args.extend(raw.iter().map(|path| path_text(path)));
    merge_args.extend(["-o".to_owned(), path_text(&paths.merged)]);
    let merge = Step {
        program: path_text(&tools.llvm_profdata),
        args: merge_args,
        env: Vec::new(),
    };
    runner.run(&merge).map_err(|why| incomplete("merge", why))?;

    let export_step = Step {
        program: path_text(&tools.llvm_cov),
        args: export_args(&paths.merged, &objects),
        env: Vec::new(),
    };
    let text = runner
        .capture(&export_step)
        .map_err(|why| incomplete("export", why))?;
    let export: Value = serde_json::from_str(&text)
        .map_err(|why| incomplete("export", format!("not JSON: {why}")))?;
    let summary =
        summary::summarize(&export, root, profile).map_err(|why| incomplete("summary", why))?;
    let verdict =
        summary::raw_verdict(&summary.totals, profile).map_err(|why| incomplete("summary", why))?;

    if let Err(why) = outputs
        .iter()
        .try_for_each(|path| write_output(path, &text))
    {
        let mut message = why.to_string();
        for path in &outputs {
            if let Err(cleanup) = remove_file_if_present(path) {
                message.push_str(&format!(
                    "; and cannot remove {}: {cleanup}",
                    path.display()
                ));
            }
        }
        return Err(incomplete("write", message));
    }
    Ok(Measurement {
        tools,
        selection: profile::selection_identity(profile),
        targets,
        run,
        selected_tests: nextest_list::selected_tests(&suites),
        objects,
        export,
        export_text: text,
        summary,
        verdict,
    })
}

/// `llvm-cov export -instr-profile <merged> <first> -object <rest>…`: the full export, whose
/// per-line segments `coverage-diff` needs and whose per-file summaries the verdict reads.
pub fn export_args(merged: &Path, objects: &[PathBuf]) -> Vec<String> {
    let mut args = vec![
        "export".to_owned(),
        "-instr-profile".to_owned(),
        path_text(merged),
    ];
    for (index, object) in objects.iter().enumerate() {
        if index > 0 {
            args.push("-object".to_owned());
        }
        args.push(path_text(object));
    }
    args
}

fn ratio((covered, total): (u64, u64), uncovered: u64) -> String {
    format!("{covered}/{total} ({uncovered} uncovered)")
}

fn mark(pass: bool) -> &'static str {
    if pass {
        "pass"
    } else {
        "miss"
    }
}

fn excluded_text(profile: &Profile) -> String {
    if profile.interim_exclusions.is_empty() {
        "none".to_owned()
    } else {
        profile
            .interim_exclusions
            .iter()
            .map(|t| format!("{}/{}", t.package, t.target))
            .collect::<Vec<_>>()
            .join(",")
    }
}

fn compiled_tests(targets: &[String]) -> String {
    if targets.is_empty() {
        "all".to_owned()
    } else {
        targets
            .iter()
            .filter(|arg| *arg == "--test")
            .count()
            .to_string()
    }
}

/// The report of a completed run, one `coverage <profile>: …` line per fact.
pub fn report(profile: &Profile, measurement: &Measurement) -> Vec<String> {
    let name = profile.id.name();
    let totals = &measurement.summary.totals;
    let identity = measurement
        .tools
        .rustc_identity
        .lines()
        .next()
        .unwrap_or_default();
    let mut lines = vec![
        format!(
            "packages {}; filter {}; representative {}",
            profile.packages.join(","),
            profile.filter,
            profile.representative_test
        ),
        format!(
            "toolchain {identity}; llvm {}",
            measurement.tools.llvm_major
        ),
        format!("selection {}", measurement.selection),
        format!(
            "excluded targets {}; compiled test targets {}",
            excluded_text(profile),
            compiled_tests(&measurement.targets)
        ),
        format!("command {}", measurement.run.render()),
        format!(
            "objects {}; selected tests {}; in-scope files {}; excluded files {}",
            measurement.objects.len(),
            measurement.selected_tests.len(),
            measurement.summary.files.len(),
            measurement.summary.excluded
        ),
        format!("lines {}", ratio(totals.lines(), totals.uncovered_lines())),
        format!(
            "branches {}",
            ratio(totals.branches(), totals.uncovered_branches())
        ),
    ];
    let mut floors = vec![format!(
        "lines >= {}% {}",
        profile.min_lines,
        mark(measurement.verdict.lines_pass)
    )];
    if let (Some(min), Some(pass)) = (profile.min_branches, measurement.verdict.branches_pass) {
        floors.push(format!("branches >= {min}% {}", mark(pass)));
    }
    lines.push(format!(
        "raw verdict {} ({})",
        if measurement.verdict.pass {
            "PASS"
        } else {
            "FAIL"
        },
        floors.join(", ")
    ));
    lines
        .into_iter()
        .map(|line| format!("coverage {name}: {line}"))
        .collect()
}

/// Exit 0 raw PASS, 1 raw FAIL or INCOMPLETE, 2 usage error.
pub fn execute(
    runner: &mut dyn Runner,
    root: &Path,
    args: &[OsString],
) -> (i32, Vec<String>, Vec<String>) {
    let CoverageArgs {
        profile: id,
        json_out,
    } = match args::parse(args) {
        Ok(parsed) => parsed,
        Err(error) => return (2, Vec::new(), vec![format!("coverage: {error}")]),
    };
    let profile = profile::profile(id);
    match measure(runner, root, profile, json_out.as_deref()) {
        Ok(measurement) => {
            let code = if measurement.verdict.pass { 0 } else { 1 };
            (code, report(profile, &measurement), Vec::new())
        }
        Err(why) => (
            1,
            Vec::new(),
            vec![format!("coverage {}: INCOMPLETE: {why}", id.name())],
        ),
    }
}

pub fn run(args: &[OsString]) -> i32 {
    let root = crate::feature_policy::workspace_root();
    let (code, out, err) = execute(&mut SystemRunner { root: root.clone() }, &root, args);
    for line in out {
        println!("{line}");
    }
    for line in err {
        eprintln!("{line}");
    }
    code
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage::nextest_list::tests::listing;
    use crate::coverage::profile::{A5, A6};
    use serde_json::json;

    const STAGES: [&str; 7] = [
        "toolchain",
        "list",
        "run",
        "profile data",
        "merge",
        "export",
        "summary",
    ];

    fn tools(channel: &str) -> Tools {
        let sysroot = PathBuf::from(format!("/sys/{channel}"));
        let bin = sysroot.join("lib/rustlib/host/bin");
        Tools {
            rustc_identity: format!("rustc {channel}\nhost: host"),
            sysroot,
            host: "host".to_owned(),
            llvm_profdata: bin.join("llvm-profdata"),
            llvm_cov: bin.join("llvm-cov"),
            llvm_major: 20,
        }
    }

    fn export_text(
        root: &Path,
        crate_name: &str,
        lines: (u64, u64),
        branches: (u64, u64),
    ) -> String {
        let file = root.join("crates").join(crate_name).join("src/lib.rs");
        json!({ "type": "llvm.coverage.json.export", "data": [ { "files": [ {
            "filename": file.to_string_lossy(),
            "summary": {
                "lines": { "count": lines.1, "covered": lines.0 },
                "branches": { "count": branches.1, "covered": branches.0 } } } ] } ] })
        .to_string()
    }

    /// Scripted effects; `fail` names the stage that fails.
    struct Fake {
        fail: Option<&'static str>,
        listing: String,
        metadata: String,
        export: String,
        steps: Vec<Step>,
        /// At list time: (stale profraw present, stale merged present, stale byproduct present).
        stale_at_list: Option<(bool, bool, bool)>,
        preflights: usize,
    }

    impl Fake {
        fn new(root: &Path, profile: &Profile, lines: (u64, u64), branches: (u64, u64)) -> Self {
            let crate_name = profile.scope_crates[0];
            Self {
                fail: None,
                listing: listing(&[
                    (
                        "pkg::other",
                        "/b/other",
                        &[("unrelated", "mismatch", false)],
                    ),
                    (
                        "pkg::rep",
                        "/b/rep",
                        &[(profile.representative_test, "matches", false)],
                    ),
                    (
                        "pkg",
                        "/b/lib",
                        &[("unit", "matches", false), ("slow", "matches", true)],
                    ),
                ]),
                metadata: metadata(&[
                    ("grax", &["phase5_gate", "smoke"]),
                    ("grax-index", &["phase5_index"]),
                    ("grax-query", &["phase5_query", "phase6b_slice3", "smoke"]),
                    ("grax-server", &["phase5_gate"]),
                    (
                        "grax-storage",
                        &["phase_r_slice4b_closed_inventory", "phase5_store"],
                    ),
                    ("grax-traverse", &["phase5_walk"]),
                    ("grax-wire", &["phase5_prop"]),
                ]),
                export: export_text(root, crate_name, lines, branches),
                steps: Vec::new(),
                stale_at_list: None,
                preflights: 0,
            }
        }

        fn failing(&self, stage: &str) -> Result<(), String> {
            if self.fail == Some(stage) {
                Err(format!("injected {stage} failure"))
            } else {
                Ok(())
            }
        }
    }

    /// A `cargo metadata` document: each package with a lib, one example and its test targets.
    fn metadata(packages: &[(&str, &[&str])]) -> String {
        let packages: Vec<Value> = packages
            .iter()
            .map(|(name, tests)| {
                let mut targets = vec![
                    json!({ "name": name.replace('-', "_"), "kind": ["lib"] }),
                    json!({ "name": "demo", "kind": ["example"] }),
                ];
                targets.extend(
                    tests
                        .iter()
                        .map(|test| json!({ "name": test, "kind": ["test"] })),
                );
                // Not in the default selection, so never named.
                targets.push(json!({ "name": "manual", "kind": ["test"], "test": false }));
                json!({ "name": name, "targets": targets })
            })
            .collect();
        json!({ "packages": packages }).to_string()
    }

    fn profraw_dir(step: &Step) -> PathBuf {
        let pattern = &step
            .env
            .iter()
            .find(|(k, _)| k == "LLVM_PROFILE_FILE")
            .expect("set")
            .1;
        Path::new(pattern).parent().expect("dir").to_path_buf()
    }

    impl Runner for Fake {
        fn tools(&mut self, channel: Channel) -> Result<Tools, String> {
            self.preflights += 1;
            self.failing("toolchain")?;
            Ok(tools(match channel {
                Channel::Default => "default",
                Channel::Nightly => "nightly",
            }))
        }

        fn capture(&mut self, step: &Step) -> Result<String, String> {
            self.steps.push(step.clone());
            if step.args[0] == "metadata" {
                self.failing("selection")?;
                return Ok(self.metadata.clone());
            }
            if step.args[..2] == ["nextest", "list"] {
                let dir = profraw_dir(step);
                let base = dir.parent().expect("base");
                self.stale_at_list = Some((
                    dir.join("stale.profraw").exists(),
                    base.join("merged.profdata").exists(),
                    base.join("export.json").exists(),
                ));
                // Listing executes instrumented binaries; its profile data must not count.
                fs::write(dir.join("list.profraw"), b"list").expect("write");
                self.failing("list")?;
                Ok(self.listing.clone())
            } else {
                self.failing("export")?;
                Ok(self.export.clone())
            }
        }

        fn run(&mut self, step: &Step) -> Result<(), String> {
            self.steps.push(step.clone());
            if step.args.first().map(String::as_str) == Some("nextest") {
                let dir = profraw_dir(step);
                assert!(!dir.join("list.profraw").exists(), "listing data cleared");
                if self.fail != Some("profile data") {
                    fs::write(dir.join("1-1.profraw"), b"run").expect("write");
                }
                self.failing("run")
            } else {
                self.failing("merge")
            }
        }
    }

    fn temp_root(tag: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("xtask-cov-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("temp root");
        root
    }

    fn strings(words: &[&str]) -> Vec<String> {
        words.iter().map(|word| (*word).to_owned()).collect()
    }

    fn os(words: &[&str]) -> Vec<OsString> {
        words.iter().map(OsString::from).collect()
    }

    #[test]
    fn a6_steps_are_locked_and_instrumented() {
        let root = temp_root("a6");
        let mut fake = Fake::new(&root, &A6, (100, 100), (10, 10));
        let measured = measure(&mut fake, &root, &A6, None).expect("completes");
        let base = root.join("target/xtask-coverage/a6");
        let env = vec![
            ("RUSTC".to_owned(), "/sys/nightly/bin/rustc".to_owned()),
            ("RUSTDOC".to_owned(), "/sys/nightly/bin/rustdoc".to_owned()),
            ("RUSTC_WRAPPER".to_owned(), String::new()),
            ("RUSTC_WORKSPACE_WRAPPER".to_owned(), String::new()),
            (
                "RUSTFLAGS".to_owned(),
                "-C instrument-coverage -Z coverage-options=branch".to_owned(),
            ),
            (
                "CARGO_TARGET_DIR".to_owned(),
                path_text(&base.join("build")),
            ),
            (
                "LLVM_PROFILE_FILE".to_owned(),
                path_text(&base.join("profraw/%p-%8m.profraw")),
            ),
        ];
        let selection = [
            "--locked",
            "--profile",
            "default",
            "--all-features",
            "-p",
            "grax-wire",
            "-E",
            "all()",
        ];
        let mut list = strings(&["nextest", "list", "--message-format", "json"]);
        list.extend(strings(&selection));
        let mut run = strings(&["nextest", "run", "--no-fail-fast", "--no-tests=fail"]);
        run.extend(strings(&selection));
        let merged = path_text(&base.join("merged.profdata"));
        let expected = vec![
            Step {
                program: "/sys/nightly/bin/cargo".to_owned(),
                args: list,
                env: env.clone(),
            },
            Step {
                program: "/sys/nightly/bin/cargo".to_owned(),
                args: run,
                env,
            },
            Step {
                program: "/sys/nightly/lib/rustlib/host/bin/llvm-profdata".to_owned(),
                args: vec![
                    "merge".to_owned(),
                    "-sparse".to_owned(),
                    path_text(&base.join("profraw/1-1.profraw")),
                    "-o".to_owned(),
                    merged.clone(),
                ],
                env: Vec::new(),
            },
            Step {
                program: "/sys/nightly/lib/rustlib/host/bin/llvm-cov".to_owned(),
                args: strings(&[
                    "export",
                    "-instr-profile",
                    &merged,
                    "/b/lib",
                    "-object",
                    "/b/rep",
                ]),
                env: Vec::new(),
            },
        ];
        assert_eq!(fake.steps, expected);
        assert_eq!(measured.run, expected[1]);
        assert!(measured.verdict.pass);
        assert_eq!(measured.selected_tests.len(), 2);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a5_uses_default_toolchain_lines_only_and_profile_order() {
        let root = temp_root("a5");
        let mut fake = Fake::new(&root, &A5, (80, 100), (0, 0));
        let measured = measure(&mut fake, &root, &A5, None).expect("completes");
        assert_eq!(fake.steps[0], metadata_step(&tools("default")));
        let run = &fake.steps[2];
        assert_eq!(run.program, "/sys/default/bin/cargo");
        let packages: Vec<&str> = run
            .args
            .windows(2)
            .filter(|pair| pair[0] == "-p")
            .map(|pair| pair[1].as_str())
            .collect();
        assert_eq!(packages, A5.packages);
        assert_eq!(run.args[run.args.len() - 2..], ["-E", "binary(/^phase5_/)"]);
        assert!(run.args.contains(&"--all-features".to_owned()));
        assert!(run
            .env
            .contains(&("RUSTFLAGS".to_owned(), "-C instrument-coverage".to_owned())));
        assert!(
            path_text(&root.join("target/xtask-coverage/a5/build"))
                == run
                    .env
                    .iter()
                    .find(|(k, _)| k == "CARGO_TARGET_DIR")
                    .expect("set")
                    .1
        );
        assert!(measured.verdict.pass, "80% meets the A5 floor");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn stale_profraw_profdata_and_byproduct_are_cleared_first() {
        let root = temp_root("stale");
        let paths = ProfilePaths::new(&root, ProfileId::A6);
        fs::create_dir_all(&paths.profraw).expect("dir");
        fs::write(paths.profraw.join("stale.profraw"), b"old").expect("write");
        fs::write(&paths.merged, b"old").expect("write");
        fs::write(&paths.export, b"old").expect("write");
        let mut fake = Fake::new(&root, &A6, (100, 100), (10, 10));
        measure(&mut fake, &root, &A6, None).expect("completes");
        assert_eq!(fake.stale_at_list, Some((false, false, false)));
        assert!(!paths.profraw.join("stale.profraw").exists());
        assert_eq!(
            fs::read_to_string(&paths.export).expect("fresh byproduct"),
            fake.export,
            "the stale byproduct is replaced by this run's export"
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn export_argv_has_exactly_the_object_set() {
        let objects = [
            PathBuf::from("/b/a"),
            PathBuf::from("/b/b"),
            PathBuf::from("/b/c"),
        ];
        assert_eq!(
            export_args(Path::new("/m.profdata"), &objects),
            strings(&[
                "export",
                "-instr-profile",
                "/m.profdata",
                "/b/a",
                "-object",
                "/b/b",
                "-object",
                "/b/c"
            ])
        );
    }

    #[test]
    fn each_failing_stage_is_incomplete_without_a_measurement() {
        for stage in STAGES {
            let root = temp_root(&format!("fail-{}", stage.replace(' ', "-")));
            let paths = ProfilePaths::new(&root, ProfileId::A6);
            fs::create_dir_all(&paths.profraw).expect("dir");
            fs::write(paths.profraw.join("stale.profraw"), b"old").expect("write");
            fs::write(&paths.merged, b"old").expect("write");
            fs::write(&paths.export, b"old").expect("write");
            let mut fake = Fake::new(&root, &A6, (100, 100), (10, 10));
            if stage == "summary" {
                fake.export = export_text(&root, "grax-other", (1, 1), (1, 1));
            } else {
                fake.fail = Some(stage);
            }
            let (code, out, err) = execute(&mut fake, &root, &os(&["--profile", "a6"]));
            assert_eq!(code, 1, "{stage}");
            assert!(out.is_empty(), "{stage}: no measurement is shown: {out:?}");
            assert_eq!(err.len(), 1, "{stage}");
            assert!(
                err[0].starts_with(&format!("coverage a6: INCOMPLETE: {stage}: ")),
                "{stage}: {}",
                err[0]
            );
            assert!(
                !paths.export.exists(),
                "{stage}: no earlier export survives"
            );
            assert!(!paths.profraw.join("stale.profraw").exists(), "{stage}");
            assert!(
                !paths.merged.exists(),
                "{stage}: cleared, even before the preflight"
            );
            let _ = fs::remove_dir_all(&root);
        }
    }

    #[test]
    fn listing_without_the_representative_is_incomplete() {
        let root = temp_root("norep");
        let mut fake = Fake::new(&root, &A6, (100, 100), (10, 10));
        fake.listing = listing(&[("pkg", "/b/lib", &[("unit", "matches", false)])]);
        let error = measure(&mut fake, &root, &A6, None).expect_err("incomplete");
        assert!(
            error.0.starts_with("list: ") && error.0.contains("representative"),
            "{error}"
        );
        assert_eq!(fake.steps.len(), 1, "nothing runs after a failed list");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn completed_below_floor_exits_1_with_totals() {
        let root = temp_root("below");
        let mut fake = Fake::new(&root, &A6, (987, 1000), (97, 100));
        let (code, out, err) = execute(&mut fake, &root, &os(&["--profile", "a6"]));
        assert_eq!(code, 1);
        assert!(err.is_empty());
        assert!(out.iter().all(|line| line.starts_with("coverage a6: ")));
        assert!(
            out.contains(&"coverage a6: lines 987/1000 (13 uncovered)".to_owned()),
            "{out:?}"
        );
        assert!(
            out.contains(&"coverage a6: branches 97/100 (3 uncovered)".to_owned()),
            "{out:?}"
        );
        assert_eq!(
            out.last().expect("verdict"),
            "coverage a6: raw verdict FAIL (lines >= 100% miss, branches >= 100% miss)"
        );
        assert!(out.iter().any(|line| line
            .starts_with("coverage a6: packages grax-wire; filter all(); representative ")));
        assert!(out
            .iter()
            .any(|line| line.starts_with("coverage a6: command env -u CARGO_ENCODED_RUSTFLAGS")));
        assert!(!out.iter().any(|line| line.contains("INCOMPLETE")));
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn completed_pass_exits_0() {
        let root = temp_root("pass");
        let mut fake = Fake::new(&root, &A6, (1000, 1000), (100, 100));
        let (code, out, err) = execute(&mut fake, &root, &os(&["--profile", "a6"]));
        assert_eq!((code, err.is_empty()), (0, true));
        assert_eq!(
            out.last().expect("verdict"),
            "coverage a6: raw verdict PASS (lines >= 100% pass, branches >= 100% pass)"
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn usage_errors_exit_2_before_any_step() {
        let root = temp_root("usage");
        for args in [
            &[][..],
            &["--profile", "a7"],
            &["--profile", "a5", "--min-lines", "1"],
        ] {
            let mut fake = Fake::new(&root, &A6, (1, 1), (1, 1));
            let (code, out, err) = execute(&mut fake, &root, &os(args));
            assert_eq!(code, 2, "{args:?}");
            assert!(out.is_empty() && err.len() == 1, "{args:?}");
            assert!(fake.steps.is_empty() && fake.preflights == 0, "{args:?}");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn render_quotes_and_names_cleared_env() {
        let step = Step {
            program: "/c/cargo".to_owned(),
            args: strings(&["-E", "binary(/^phase5_/)"]),
            env: vec![("RUSTFLAGS".to_owned(), "-C instrument-coverage".to_owned())],
        };
        assert_eq!(
            step.render(),
            "env -u CARGO_ENCODED_RUSTFLAGS RUSTFLAGS='-C instrument-coverage' /c/cargo -E 'binary(/^phase5_/)'"
        );
    }

    #[test]
    fn system_commands_remove_overrides_and_set_the_step_env() {
        let runner = SystemRunner {
            root: PathBuf::from("/work"),
        };
        let tools = tools("nightly");
        let paths = ProfilePaths::new(Path::new("/work"), ProfileId::A6);
        let step = cargo_step(&A6, &tools, &paths, run_args(&A6, &[]));
        let command = runner.command(&step);
        let envs: Vec<(String, Option<String>)> = command
            .get_envs()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.map(|v| v.to_string_lossy().into_owned()),
                )
            })
            .collect();
        for name in CLEARED_ENV {
            assert!(envs.contains(&(name.to_owned(), None)), "{name} removed");
        }
        for (k, v) in &step.env {
            assert!(envs.contains(&(k.clone(), Some(v.clone()))), "{k} set");
        }
        assert!(envs.contains(&("RUSTC_WRAPPER".to_owned(), Some(String::new()))));
        assert_eq!(command.get_current_dir(), Some(Path::new("/work")));
        let merge = Step {
            program: "p".to_owned(),
            args: Vec::new(),
            env: Vec::new(),
        };
        assert_eq!(
            runner.command(&merge).get_envs().count(),
            0,
            "llvm tools inherit the env"
        );
    }
    #[test]
    fn explicit_targets_skip_exclusions() {
        let root = temp_root("targets");
        let fake = Fake::new(&root, &A5, (1, 1), (0, 0));
        let metadata: Value = serde_json::from_str(&fake.metadata).expect("json");
        assert_eq!(
            explicit_targets(&A5, &metadata).expect("targets"),
            strings(&[
                "--lib",
                "--bins",
                "--test",
                "phase5_gate",
                "--test",
                "phase5_index",
                "--test",
                "phase5_query",
                "--test",
                "phase5_store",
                "--test",
                "phase5_walk",
                "--test",
                "phase_r_slice4b_closed_inventory",
                "--test",
                "smoke",
            ])
        );
        assert_eq!(
            explicit_targets(&A6, &metadata).expect("none"),
            Vec::<String>::new()
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn explicit_targets_fail_closed() {
        let a5 = |extra: &[(&str, &[&str])]| {
            let mut packages: Vec<(&str, &[&str])> = vec![
                ("grax", &["phase5_gate"]),
                ("grax-index", &[]),
                ("grax-query", &["phase6b_slice3"]),
                ("grax-server", &[]),
                ("grax-storage", &["phase_r_slice4b_closed_inventory"]),
                ("grax-traverse", &[]),
            ];
            for (name, tests) in extra {
                packages.retain(|(existing, _)| existing != name);
                packages.push((name, tests));
            }
            serde_json::from_str::<Value>(&metadata(&packages)).expect("json")
        };
        assert!(explicit_targets(&A5, &a5(&[])).is_ok());
        let cases: Vec<(Value, &str)> = vec![
            (json!({}), "no `packages`"),
            (json!({ "packages": [] }), "`grax` is not in the metadata"),
            (json!({ "packages": [{ "name": "grax" }] }), "no `targets`"),
            (
                json!({ "packages": [{ "name": "grax", "targets": [{ "name": "x" }] }] }),
                "no `kind`",
            ),
            (
                a5(&[("grax-query", &["phase5_query"])]),
                "stale exclusion: `grax-query` has no test target `phase6b_slice3`",
            ),
            (
                a5(&[("grax-index", &["phase6b_slice3"])]),
                "excluded name `phase6b_slice3` is also a test target of `grax-index`",
            ),
        ];
        for (metadata, message) in cases {
            let error = explicit_targets(&A5, &metadata).expect_err(message);
            assert!(error.contains(message), "{error} / {message}");
        }
    }

    #[test]
    fn a5_argv_carries_explicit_targets() {
        let root = temp_root("a5-targets");
        let mut fake = Fake::new(&root, &A5, (80, 100), (0, 0));
        let measured = measure(&mut fake, &root, &A5, None).expect("completes");
        assert_eq!(fake.steps[0].args[0], "metadata");
        for step in &fake.steps[1..3] {
            let at = step
                .args
                .iter()
                .position(|arg| arg == "--lib")
                .expect("explicit");
            let filter = step
                .args
                .iter()
                .position(|arg| arg == "-E")
                .expect("filter");
            assert_eq!(step.args[at..filter], measured.targets[..]);
            assert!(!step.args.iter().any(|arg| arg == "phase6b_slice3"));
            assert!(step
                .args
                .iter()
                .any(|arg| arg == "phase_r_slice4b_closed_inventory"));
        }
        assert_eq!(measured.selection, profile::selection_identity(&A5));
        let mut again = Fake::new(&root, &A5, (80, 100), (0, 0));
        let (code, out, _) = execute(&mut again, &root, &os(&["--profile", "a5"]));
        assert_eq!(code, 0);
        assert!(out.contains(&format!(
            "coverage a5: selection {}",
            profile::selection_identity(&A5)
        )));
        assert!(
            out.contains(
                &"coverage a5: excluded targets grax-query/phase6b_slice3; compiled test targets 7"
                    .to_owned()
            ),
            "{out:?}"
        );
        let byproduct = ProfilePaths::new(&root, ProfileId::A5).export;
        for (fail, metadata) in [(Some("selection"), None), (None, Some("not json"))] {
            fs::write(&byproduct, b"old").expect("stale byproduct");
            let mut failing = Fake::new(&root, &A5, (80, 100), (0, 0));
            failing.fail = fail;
            if let Some(text) = metadata {
                failing.metadata = text.to_owned();
            }
            let error = measure(&mut failing, &root, &A5, None).expect_err("incomplete");
            assert!(error.0.starts_with("selection: "), "{error}");
            if metadata.is_some() {
                assert!(error.0.contains("metadata is not JSON"), "{error}");
            }
            assert_eq!(
                failing.steps.len(),
                1,
                "nothing builds after a failed selection"
            );
            assert!(!byproduct.exists(), "no export survives a failed selection");
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a6_has_no_metadata_step_and_reports_all_targets() {
        let root = temp_root("a6-targets");
        let mut fake = Fake::new(&root, &A6, (1, 1), (1, 1));
        let (code, out, _) = execute(&mut fake, &root, &os(&["--profile", "a6"]));
        assert_eq!(code, 0);
        assert!(fake.steps.iter().all(|step| step.args[0] != "metadata"));
        assert!(
            out.contains(
                &"coverage a6: excluded targets none; compiled test targets all".to_owned()
            ),
            "{out:?}"
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn completed_runs_write_the_byproduct_and_json_out() {
        for (tag, lines, code) in [("pass", (10, 10), 0), ("fail", (9, 10), 1)] {
            let root = temp_root(&format!("write-{tag}"));
            let mut fake = Fake::new(&root, &A6, lines, (1, 1));
            let (exit, _, err) = execute(
                &mut fake,
                &root,
                &os(&["--profile", "a6", "--json-out", "target/llvm-cov/out.json"]),
            );
            assert_eq!((exit, err.is_empty()), (code, true), "{tag}: {err:?}");
            let paths = ProfilePaths::new(&root, ProfileId::A6);
            for path in [paths.export.clone(), root.join("target/llvm-cov/out.json")] {
                let text = fs::read_to_string(&path).expect("written");
                assert_eq!(
                    text,
                    fake.export,
                    "{tag}: exact bytes at {}",
                    path.display()
                );
                let decoded: Value = serde_json::from_str(&text).expect("decodes");
                assert_eq!(
                    decoded,
                    serde_json::from_str::<Value>(&fake.export).expect("json")
                );
            }
            let _ = fs::remove_dir_all(&root);
        }
        assert_eq!(
            resolve_output(Path::new("/r"), Path::new("/abs/x.json")),
            PathBuf::from("/abs/x.json")
        );
        assert_eq!(
            resolve_output(Path::new("/r"), Path::new("a/x.json")),
            PathBuf::from("/r/a/x.json")
        );
    }

    #[test]
    fn json_out_is_cleared_with_the_byproduct() {
        let root = temp_root("json-out-clear");
        let out = root.join("target/llvm-cov/out.json");
        fs::create_dir_all(out.parent().expect("parent")).expect("dir");
        fs::write(&out, b"old").expect("write");
        for stage in ["toolchain", "run"] {
            fs::write(&out, b"old").expect("write");
            let mut fake = Fake::new(&root, &A6, (1, 1), (1, 1));
            fake.fail = Some(stage);
            let error = measure(
                &mut fake,
                &root,
                &A6,
                Some(Path::new("target/llvm-cov/out.json")),
            )
            .expect_err("incomplete");
            assert!(error.0.starts_with(&format!("{stage}: ")), "{error}");
            assert!(
                !out.exists(),
                "{stage}: a stale --json-out never survives a failed run"
            );
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn write_failure_is_incomplete_and_leaves_no_export() {
        let root = temp_root("write-fail");
        fs::write(root.join("blocker"), b"a file, not a directory").expect("write");
        let mut fake = Fake::new(&root, &A6, (1, 1), (1, 1));
        let (code, out, err) = execute(
            &mut fake,
            &root,
            &os(&["--profile", "a6", "--json-out", "blocker/out.json"]),
        );
        assert_eq!((code, out.is_empty()), (1, true));
        assert!(
            err[0].starts_with("coverage a6: INCOMPLETE: write: "),
            "{err:?}"
        );
        assert!(!ProfilePaths::new(&root, ProfileId::A6).export.exists());
        let _ = fs::remove_dir_all(&root);
    }
}
