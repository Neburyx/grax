//! S14: the added lines of the measured production sources between the base and `HEAD`, with
//! every other changed file recorded as an exclusion with its reason. Anything git reports that
//! this cannot interpret fails closed.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use super::backend_gated::{is_backend_gated, RouteScans};
use super::git_base::{git_stdout, resolve_commit};
use super::path_identity::RepoPath;
use super::scope_policy::{classify, Scope, BACKEND_GATED, DELETED, TEST_ONLY};
use super::test_only::is_test_only;
use crate::coverage::profile::Profile;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exclusion {
    pub path: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeSet {
    pub base: String,
    pub head: String,
    /// Every changed production file and its added (new-side) line numbers; possibly empty.
    pub added: BTreeMap<RepoPath, BTreeSet<u32>>,
    pub exclusions: Vec<Exclusion>,
}

const DIFF: [&str; 6] = [
    "diff",
    "--no-ext-diff",
    "--no-textconv",
    "--no-renames",
    "--no-color",
    "--diff-algorithm=myers",
];

/// The committed text of `path` at `commit` (the measured `HEAD`), never the working tree.
pub fn read_blob(root: &Path, commit: &str, path: &RepoPath) -> Result<String, String> {
    git_stdout(root, &["cat-file", "blob", &format!("{commit}:{path}")])
        .map_err(|why| format!("cannot read `{path}` at {commit}: {why}"))
}

/// Every file committed under `dir` at `commit`, recursively. A listed entry that is not a plain
/// file blob (a symlink or a submodule, say) is an `Err`, so the second-route scan never skips
/// what it cannot read.
pub fn list_blobs_under(root: &Path, commit: &str, dir: &str) -> Result<Vec<RepoPath>, String> {
    let listing = git_stdout(root, &["ls-tree", "-r", "-z", commit, "--", &literal(dir)])?;
    let mut found = Vec::new();
    for entry in listing.split('\0').filter(|entry| !entry.is_empty()) {
        let (meta, name) = entry
            .split_once('\t')
            .ok_or_else(|| format!("malformed `ls-tree` entry `{entry}`"))?;
        match meta.split(' ').collect::<Vec<_>>().as_slice() {
            ["100644" | "100755", "blob", _] => found.push(RepoPath::parse(name)?),
            _ => return Err(format!("`{name}` is not a plain file at {commit}")),
        }
    }
    Ok(found)
}

/// The committed text of `path` at `commit`: `Ok(None)` only when `ls-tree` lists nothing at that
/// path; an entry that is not a regular file blob (a symlink, a submodule or a tree), an unexpected
/// listing or any git failure is an `Err`, so the test-only proof can never mistake a failed read
/// for an absent file.
pub fn read_blob_if_present(
    root: &Path,
    commit: &str,
    path: &RepoPath,
) -> Result<Option<String>, String> {
    let spec = literal(path.as_str());
    let listing = git_stdout(root, &["ls-tree", "-z", commit, "--", &spec])?;
    if listing.is_empty() {
        return Ok(None);
    }
    let entries: Vec<&str> = listing.split('\0').filter(|e| !e.is_empty()).collect();
    let [entry] = entries.as_slice() else {
        return Err(format!(
            "`ls-tree` listed {} entries for `{path}`",
            entries.len()
        ));
    };
    let (meta, name) = entry
        .split_once('\t')
        .ok_or_else(|| format!("malformed `ls-tree` entry `{entry}`"))?;
    if name != path.as_str() {
        return Err(format!("`ls-tree` listed `{name}` for `{path}`"));
    }
    match meta.split(' ').collect::<Vec<_>>().as_slice() {
        ["100644" | "100755", "blob", _] => read_blob(root, commit, path).map(Some),
        [mode, kind, ..] => Err(format!(
            "`{path}` is a {kind} of mode {mode} at {commit}, not a regular file blob"
        )),
        _ => Err(format!("malformed `ls-tree` entry `{entry}`")),
    }
}

fn literal(path: &str) -> String {
    format!(":(literal){path}")
}

pub fn changed_lines(root: &Path, base_rev: &str, profile: &Profile) -> Result<ChangeSet, String> {
    let base = resolve_commit(root, base_rev)?;
    let head = resolve_commit(root, "HEAD")?;

    // The export measures the working tree; its line numbers match `HEAD` only when clean.
    let mut status = vec![
        "status".to_owned(),
        "--porcelain=v1".to_owned(),
        "-z".to_owned(),
        "--untracked-files=all".to_owned(),
        "--".to_owned(),
    ];
    status.extend(
        profile
            .scope_crates
            .iter()
            .map(|package| literal(&format!("crates/{package}/src"))),
    );
    let dirty = git_stdout(root, &status.iter().map(String::as_str).collect::<Vec<_>>())?;
    if !dirty.is_empty() {
        let first = dirty.split('\0').next().unwrap_or_default();
        return Err(format!(
            "uncommitted or untracked production sources (first: `{first}`); the export would not match HEAD"
        ));
    }

    let mut args: Vec<&str> = DIFF.to_vec();
    args.extend(["--name-status", "-z", &base, &head]);
    let names = git_stdout(root, &args)?;
    let mut added = BTreeMap::new();
    let mut exclusions = Vec::new();
    let mut routes = RouteScans::default();
    let mut fields = names.split('\0').filter(|field| !field.is_empty());
    while let Some(status) = fields.next() {
        let path = fields
            .next()
            .ok_or_else(|| format!("`git diff --name-status` ended after status `{status}`"))?;
        let repo_path = RepoPath::parse(path)?;
        match status {
            "D" => exclusions.push(Exclusion {
                path: path.to_owned(),
                reason: DELETED.to_owned(),
            }),
            "A" | "M" => match classify(&repo_path, profile) {
                Scope::Production => {
                    let mut read = |path: &RepoPath| read_blob_if_present(root, &head, path);
                    let mut list = |dir: &str| list_blobs_under(root, &head, dir);
                    // Any read or listing error leaves the file unproven: it stays production.
                    let reason = if is_test_only(&repo_path, &mut read) {
                        Some(TEST_ONLY)
                    } else if is_backend_gated(&repo_path, &mut read, &mut list, &mut routes) {
                        Some(BACKEND_GATED)
                    } else {
                        None
                    };
                    match reason {
                        Some(reason) => exclusions.push(Exclusion {
                            path: path.to_owned(),
                            reason: reason.to_owned(),
                        }),
                        None => {
                            added.insert(repo_path, BTreeSet::new());
                        }
                    }
                }
                Scope::Excluded(reason) => exclusions.push(Exclusion {
                    path: path.to_owned(),
                    reason: reason.to_owned(),
                }),
            },
            other => return Err(format!("unsupported diff status `{other}` for `{path}`")),
        }
    }

    if !added.is_empty() {
        let mut args: Vec<String> = DIFF.iter().map(|arg| (*arg).to_owned()).collect();
        args.extend(["--unified=0", "--src-prefix=a/", "--dst-prefix=b/"].map(String::from));
        args.extend([base.clone(), head.clone(), "--".to_owned()]);
        args.extend(added.keys().map(|path| literal(path.as_str())));
        let patch = git_stdout(root, &args.iter().map(String::as_str).collect::<Vec<_>>())?;
        let requested: BTreeSet<RepoPath> = added.keys().cloned().collect();
        for (path, lines) in parse_patch(&patch, &requested)? {
            added.insert(path, lines);
        }
    }
    Ok(ChangeSet {
        base,
        head,
        added,
        exclusions,
    })
}

/// An open hunk: the next new-side line, and the `+` and `-` lines its header still promises.
struct Hunk {
    next: u32,
    plus: u32,
    minus: u32,
}

fn range(text: &str, malformed: &dyn Fn() -> String) -> Result<(u32, u32), String> {
    let (start, count) = text.split_once(',').unwrap_or((text, "1"));
    let start: u32 = start.parse().map_err(|_| malformed())?;
    let count: u32 = count.parse().map_err(|_| malformed())?;
    Ok((start, count))
}

fn hunk_header(header: &str) -> Result<Hunk, String> {
    let malformed = || format!("malformed hunk header `{header}`");
    let rest = header.strip_prefix("@@ -").ok_or_else(malformed)?;
    let (old, rest) = rest.split_once(" +").ok_or_else(malformed)?;
    let (new, _) = rest.split_once(" @@").ok_or_else(malformed)?;
    let (_, minus) = range(old, &malformed)?;
    let (start, plus) = range(new, &malformed)?;
    start.checked_add(plus).ok_or_else(malformed)?;
    Ok(Hunk {
        next: start,
        plus,
        minus,
    })
}

/// The added lines per file of a `--unified=0` patch with `a/` and `b/` prefixes. A section for
/// a path outside `requested` fails closed. Hunk bodies are consumed by their header's counts,
/// so an added line whose text looks like a header is still an added line.
pub fn parse_patch(
    patch: &str,
    requested: &BTreeSet<RepoPath>,
) -> Result<BTreeMap<RepoPath, BTreeSet<u32>>, String> {
    let mut files: BTreeMap<RepoPath, BTreeSet<u32>> = BTreeMap::new();
    let mut current: Option<RepoPath> = None;
    let mut hunk: Option<Hunk> = None;
    for line in patch.lines() {
        if let Some(open) = hunk.as_mut().filter(|h| h.plus > 0 || h.minus > 0) {
            match line.as_bytes().first() {
                Some(b'+') if open.plus > 0 => {
                    let path = current.as_ref().expect("a hunk has a file");
                    files.get_mut(path).expect("inserted").insert(open.next);
                    open.next += 1;
                    open.plus -= 1;
                }
                Some(b'-') if open.minus > 0 => open.minus -= 1,
                Some(b'\\') => {}
                _ => {
                    return Err(format!(
                        "a hunk is missing {} added and {} removed line(s) at `{line}`",
                        open.plus, open.minus
                    ))
                }
            }
            continue;
        }
        if line.starts_with("diff --git ") {
            hunk = None;
            current = None;
        } else if line.starts_with("@@ ") {
            if current.is_none() {
                return Err(format!("a hunk outside a file section: `{line}`"));
            }
            hunk = Some(hunk_header(line)?);
        } else if hunk.is_some() {
            if !line.starts_with('\\') {
                return Err(format!("a hunk has more lines than its header: `{line}`"));
            }
        } else if line.starts_with("Binary files ") || line == "GIT binary patch" {
            return Err(format!("binary change to a production source: `{line}`"));
        } else if let Some(name) = line.strip_prefix("+++ ") {
            let name = name.strip_suffix('\t').unwrap_or(name);
            let path = name
                .strip_prefix("b/")
                .ok_or_else(|| format!("unexpected new-file header `{line}`"))?;
            let path = RepoPath::parse(path)?;
            if !requested.contains(&path) {
                return Err(format!("the patch has a section for unrequested `{path}`"));
            }
            if files.insert(path.clone(), BTreeSet::new()).is_some() {
                return Err(format!("two patch sections for `{path}`"));
            }
            current = Some(path);
        }
    }
    if let Some(open) = hunk.filter(|h| h.plus > 0 || h.minus > 0) {
        return Err(format!(
            "a hunk is missing {} added and {} removed line(s) at the end",
            open.plus, open.minus
        ));
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage::profile::A5;
    use crate::coverage_diff::scope_policy::{NOT_RUST, OUTSIDE_PACKAGES, OUTSIDE_SRC};
    use crate::coverage_diff::test_repo::TempRepo;
    use crate::feature_policy::BACKEND_FEATURE;

    fn lines(set: &BTreeSet<u32>) -> Vec<u32> {
        set.iter().copied().collect()
    }

    fn requested(paths: &[&str]) -> BTreeSet<RepoPath> {
        paths
            .iter()
            .map(|p| RepoPath::parse(p).expect("path"))
            .collect()
    }

    #[test]
    fn patch_parser() {
        let patch = "diff --git a/crates/grax/src/a.rs b/crates/grax/src/a.rs\n\
                     index 1..2 100644\n--- a/crates/grax/src/a.rs\n+++ b/crates/grax/src/a.rs\n\
                     @@ -2,0 +3,3 @@ fn f() {\n+x\n+++ looks like a header\n+--- so does this\n\
                     @@ -9 +11 @@\n--- old text\n+new\n\
                     @@ -20,3 +21,0 @@\n-a\n-b\n-c\n\\ No newline at end of file\n\
                     diff --git a/crates/grax/src/b c.rs b/crates/grax/src/b c.rs\n\
                     new file mode 100644\n--- /dev/null\n+++ b/crates/grax/src/b c.rs\t\n@@ -0,0 +1 @@\n+z\n";
        let both = requested(&["crates/grax/src/a.rs", "crates/grax/src/b c.rs"]);
        let files = parse_patch(patch, &both).expect("parses");
        let get = |p: &str| lines(&files[&RepoPath::parse(p).expect("path")]);
        assert_eq!(get("crates/grax/src/a.rs"), [3, 4, 5, 11]);
        assert_eq!(get("crates/grax/src/b c.rs"), [1]);
        let error = parse_patch(patch, &requested(&["crates/grax/src/a.rs"])).expect_err("extra");
        assert!(
            error.contains("unrequested `crates/grax/src/b c.rs`"),
            "{error}"
        );
        let x = requested(&["x.rs"]);
        for (bad, why) in [
            ("+++ b/x.rs\n@@ -1 +1,2 @@\n-a\n+a\n", "missing 1 added"),
            (
                "+++ b/x.rs\n@@ -1,2 +1 @@\n-a\n+a\n",
                "missing 0 added and 1 removed",
            ),
            (
                "+++ b/x.rs\n@@ -1 +1 @@\n-a\n+a\n+b\n",
                "more lines than its header",
            ),
            ("+++ b/x.rs\n@@ -1 +1 @@ \n-a\n+a\n", ""),
            ("+++ b/x.rs\n@@ bogus @@\n", "malformed hunk header"),
            (
                "+++ b/x.rs\n@@ -1 +4294967295,2 @@\n",
                "malformed hunk header",
            ),
            ("@@ -1 +1 @@\n+a\n", "outside a file section"),
            (
                "diff --git a/x.rs b/x.rs\nBinary files a/x.rs and b/x.rs differ\n",
                "binary",
            ),
            ("+++ \"b/odd\\303.rs\"\n", "unexpected new-file header"),
            ("+++ b/a\\b.rs\n", "backslash"),
            (
                "+++ b/x.rs\n@@ -1 +1 @@\n context\n",
                "missing 1 added and 1 removed",
            ),
        ] {
            match parse_patch(bad, &x) {
                Err(error) => assert!(error.contains(why), "{bad:?}: {error}"),
                Ok(files) => assert!(why.is_empty(), "{bad:?} parsed to {files:?}"),
            }
        }
    }

    #[test]
    fn changed_lines_of_a_temp_repo() {
        let repo = TempRepo::new("changes");
        repo.write(
            "crates/grax/src/lib.rs",
            "fn a() {}\nfn b() {}\nfn c() {}\n",
        );
        repo.write("crates/grax/src/gone.rs", "fn gone() {}\n");
        repo.write(
            "crates/grax-query/src/trim.rs",
            "fn keep() {}\nfn drop_me() {}\n",
        );
        let base = repo.commit("base");
        repo.write(
            "crates/grax/src/lib.rs",
            "fn a() {}\nfn b2() {}\nfn c() {}\nfn d() {}\n",
        );
        repo.write("crates/grax-index/src/new.rs", "fn n() {}\n");
        repo.write("crates/grax-index/src/empty.rs", "");
        repo.write("crates/grax-query/src/trim.rs", "fn keep() {}\n");
        repo.write("crates/grax/tests/t.rs", "fn t() {}\n");
        repo.write("crates/grax/src/notes.md", "notes\n");
        repo.write("crates/grax-wire/src/lib.rs", "fn w() {}\n");
        std::fs::remove_file(repo.path().join("crates/grax/src/gone.rs")).expect("rm");
        let head = repo.commit("head");

        let changes = changed_lines(repo.path(), &base[..10], &A5).expect("changes");
        assert_eq!(
            (changes.base.as_str(), changes.head.as_str()),
            (base.as_str(), head.as_str())
        );
        let added: Vec<(String, Vec<u32>)> = changes
            .added
            .iter()
            .map(|(path, set)| (path.to_string(), lines(set)))
            .collect();
        assert_eq!(
            added,
            [
                ("crates/grax-index/src/empty.rs".to_owned(), vec![]),
                ("crates/grax-index/src/new.rs".to_owned(), vec![1]),
                ("crates/grax-query/src/trim.rs".to_owned(), vec![]),
                ("crates/grax/src/lib.rs".to_owned(), vec![2, 4]),
            ]
        );
        let exclusions: Vec<(&str, &str)> = changes
            .exclusions
            .iter()
            .map(|e| (e.path.as_str(), e.reason.as_str()))
            .collect();
        assert_eq!(
            exclusions,
            [
                ("crates/grax-wire/src/lib.rs", OUTSIDE_PACKAGES),
                ("crates/grax/src/gone.rs", DELETED),
                ("crates/grax/src/notes.md", NOT_RUST),
                ("crates/grax/tests/t.rs", OUTSIDE_SRC),
            ]
        );
    }

    #[test]
    fn changed_lines_excludes_test_only_files() {
        let repo = TempRepo::new("testonly");
        repo.write("crates/grax/src/lib.rs", "pub mod live;\n");
        repo.write("crates/grax/src/live.rs", "pub fn f() {}\n");
        let base = repo.commit("base");
        repo.write(
            "crates/grax/src/lib.rs",
            "pub mod live;\n#[cfg(test)]\nmod checks;\n#[cfg(any(test, feature = \"x\"))]\nmod seam;\n",
        );
        repo.write("crates/grax/src/checks.rs", "fn t() {}\n");
        repo.write("crates/grax/src/seam.rs", "pub fn s() {}\n");
        repo.write("crates/grax/src/live.rs", "pub fn f() {}\npub fn g() {}\n");
        repo.commit("head");
        // The working tree no longer matters once committed: the proof reads HEAD.
        let changes = changed_lines(repo.path(), &base, &A5).expect("changes");
        let added: Vec<String> = changes.added.keys().map(ToString::to_string).collect();
        assert_eq!(
            added,
            [
                "crates/grax/src/lib.rs",
                "crates/grax/src/live.rs",
                "crates/grax/src/seam.rs"
            ]
        );
        assert!(changes
            .exclusions
            .iter()
            .any(|e| e.path == "crates/grax/src/checks.rs" && e.reason == TEST_ONLY));
    }

    #[test]
    fn changed_lines_excludes_only_files_gated_solely_on_the_backend_feature() {
        let engine = BACKEND_FEATURE;
        let repo = TempRepo::new("backendgate");
        repo.write("crates/grax/src/lib.rs", "pub mod kv;\n");
        repo.write("crates/grax/src/kv/mod.rs", "pub mod plain;\n");
        repo.write("crates/grax/src/kv/plain.rs", "pub fn f() {}\n");
        let base = repo.commit("base");
        repo.write(
            "crates/grax/src/kv/mod.rs",
            &format!(
                "pub mod plain;\n\
                 #[cfg(feature = \"backend-rocksdb\")]\nmod adapter;\n\
                 #[cfg(any(feature = \"backend-rocksdb\", unix))]\nmod mixed;\n\
                 #[cfg(feature = \"{engine}\")]\nmod other_engine;\n\
                 #[cfg(all(test, feature = \"backend-rocksdb\"))]\nmod checks;\n"
            ),
        );
        repo.write(
            "crates/grax/src/kv/plain.rs",
            "pub fn f() {}\npub fn g() {}\n",
        );
        repo.write("crates/grax/src/kv/adapter/mod.rs", "mod lease;\n");
        repo.write("crates/grax/src/kv/adapter/lease.rs", "pub fn l() {}\n");
        repo.write("crates/grax/src/kv/mixed.rs", "pub fn m() {}\n");
        repo.write("crates/grax/src/kv/other_engine.rs", "pub fn o() {}\n");
        repo.write("crates/grax/src/kv/checks.rs", "fn t() {}\n");
        repo.commit("head");

        let changes = changed_lines(repo.path(), &base, &A5).expect("changes");
        let added: Vec<String> = changes.added.keys().map(ToString::to_string).collect();
        assert_eq!(
            added,
            [
                "crates/grax/src/kv/mixed.rs",
                "crates/grax/src/kv/mod.rs",
                "crates/grax/src/kv/other_engine.rs",
                "crates/grax/src/kv/plain.rs",
            ],
            "only the proven files leave the changed set"
        );
        let exclusions: Vec<(&str, &str)> = changes
            .exclusions
            .iter()
            .map(|e| (e.path.as_str(), e.reason.as_str()))
            .collect();
        assert_eq!(
            exclusions,
            [
                ("crates/grax/src/kv/adapter/lease.rs", BACKEND_GATED),
                ("crates/grax/src/kv/adapter/mod.rs", BACKEND_GATED),
                ("crates/grax/src/kv/checks.rs", TEST_ONLY),
            ],
            "a combined `all(test, ..)` keeps the test-only reason"
        );
        assert_eq!(BACKEND_GATED, "gated solely on feature \"backend-rocksdb\"");
        assert_eq!(A5.min_lines, 80, "the exclusion never moves the floor");
    }

    #[test]
    fn a_second_route_anywhere_in_the_package_keeps_gated_files_in_production_scope() {
        let gate = "#[cfg(feature = \"backend-rocksdb\")]\nmod adapter;\n";
        let routes = [
            ("path", "#[path = \"kv/adapter/lease.rs\"]\nmod again;\n"),
            (
                "multi-line cfg_attr",
                "#[cfg_attr(\n    unix,\n    path = \"kv/adapter/lease.rs\"\n)]\nmod again;\n",
            ),
            (
                "multi-line include",
                "include!(concat!(\n    \"adapter/\",\n    \"lease.rs\"\n));\n",
            ),
            ("none", "pub fn quiet() {}\n"),
        ];
        for (name, sibling) in routes {
            let repo = TempRepo::new("secondroute");
            repo.write("crates/grax/src/lib.rs", "pub mod kv;\npub mod sibling;\n");
            repo.write("crates/grax/src/kv/mod.rs", "pub fn base() {}\n");
            repo.write("crates/grax/src/sibling.rs", "pub fn s() {}\n");
            let base = repo.commit("base");
            repo.write(
                "crates/grax/src/kv/mod.rs",
                &format!("{gate}pub fn base() {{}}\n"),
            );
            repo.write("crates/grax/src/kv/adapter/mod.rs", "mod lease;\n");
            repo.write("crates/grax/src/kv/adapter/lease.rs", "pub fn l() {}\n");
            repo.write("crates/grax/src/sibling.rs", sibling);
            repo.commit("head");

            let changes = changed_lines(repo.path(), &base, &A5).expect("changes");
            let added: Vec<String> = changes.added.keys().map(ToString::to_string).collect();
            if name == "none" {
                assert_eq!(
                    added,
                    ["crates/grax/src/kv/mod.rs", "crates/grax/src/sibling.rs"]
                );
                assert_eq!(
                    changes
                        .exclusions
                        .iter()
                        .map(|e| (e.path.as_str(), e.reason.as_str()))
                        .collect::<Vec<_>>(),
                    [
                        ("crates/grax/src/kv/adapter/lease.rs", BACKEND_GATED),
                        ("crates/grax/src/kv/adapter/mod.rs", BACKEND_GATED),
                    ],
                    "{name}"
                );
            } else {
                assert_eq!(
                    added,
                    [
                        "crates/grax/src/kv/adapter/lease.rs",
                        "crates/grax/src/kv/adapter/mod.rs",
                        "crates/grax/src/kv/mod.rs",
                        "crates/grax/src/sibling.rs",
                    ],
                    "{name}: another route leaves the gated files in scope"
                );
                assert!(changes.exclusions.is_empty(), "{name}");
            }
        }
    }

    type Files<'a> = &'a [(&'a str, &'a str)];

    /// Each case adds files to a repository whose head moves the adapter module behind the feature,
    /// and says whether the gated files then stay in production scope.
    fn assert_route_cases(tag: &str, cases: &[(&str, Files<'_>, bool)]) {
        let gate = "#[cfg(feature = \"backend-rocksdb\")]\nmod adapter;\n";
        for (name, extra, in_scope) in cases {
            let in_scope = *in_scope;
            let repo = TempRepo::new(tag);
            repo.write("crates/grax/src/lib.rs", "pub mod kv;\npub mod sibling;\n");
            repo.write("crates/grax/src/kv/mod.rs", "pub fn base() {}\n");
            repo.write("crates/grax/src/sibling.rs", "pub fn s() {}\n");
            let base = repo.commit("base");
            repo.write(
                "crates/grax/src/kv/mod.rs",
                &format!("{gate}pub fn base() {{}}\n"),
            );
            repo.write("crates/grax/src/kv/adapter/mod.rs", "mod lease;\n");
            repo.write("crates/grax/src/kv/adapter/lease.rs", "pub fn l() {}\n");
            for (path, text) in *extra {
                repo.write(path, text);
            }
            repo.commit("head");

            let changes = changed_lines(repo.path(), &base, &A5).expect("changes");
            let gated: Vec<&str> = [
                "crates/grax/src/kv/adapter/lease.rs",
                "crates/grax/src/kv/adapter/mod.rs",
            ]
            .into_iter()
            .filter(|path| {
                changes
                    .exclusions
                    .iter()
                    .any(|e| e.path == *path && e.reason == BACKEND_GATED)
            })
            .collect();
            if in_scope {
                assert!(gated.is_empty(), "{name}: still excluded: {gated:?}");
                assert!(changes.added.contains_key(
                    &RepoPath::parse("crates/grax/src/kv/adapter/lease.rs").unwrap()
                ));
            } else {
                assert_eq!(gated.len(), 2, "{name}: the gated files are excluded");
            }
        }
    }

    #[test]
    fn a_route_from_any_target_keeps_gated_files_in_production_scope() {
        assert_route_cases(
            "anyroute",
            &[
            ("no other route", &[], false),
            (
                "an integration target under tests/",
                &[(
                    "crates/grax/tests/it.rs",
                    "#[path = \"../src/kv/adapter/lease.rs\"]\nmod lease;\n",
                )],
                true,
            ),
            (
                "another package by a relative path",
                &[(
                    "crates/grax-index/src/lib.rs",
                    "#[path = \"../../grax/src/kv/adapter/lease.rs\"]\nmod lease;\n",
                )],
                true,
            ),
            (
                "an explicit test target in the manifest",
                &[(
                    "crates/grax/Cargo.toml",
                    "[package]\nname = \"grax\"\n\n[[test]]\nname = \"lease\"\npath = \"src/kv/adapter/lease.rs\"\n",
                )],
                true,
            ),
            (
                "an aliased include",
                &[(
                    "crates/grax/src/sibling.rs",
                    "use std::include as inc;\ninc!(\"kv/adapter/lease.rs\");\n",
                )],
                true,
            ),
            (
                "a multi-line include of a computed path",
                &[(
                    "crates/grax/src/sibling.rs",
                    "include!(concat!(\n    \"kv/adapter/\",\n    \"lease.rs\"\n));\n",
                )],
                true,
            ),
            (
                "an unreadable manifest target",
                &[("crates/grax/Cargo.toml", "[[bin]]\npath = NAME\n")],
                true,
            ),
            (
                "an unrelated resolvable path",
                &[
                    (
                        "crates/grax-index/src/lib.rs",
                        "#[path = \"worker.rs\"]\nmod worker;\n",
                    ),
                    ("crates/grax-index/src/worker.rs", "pub fn w() {}\n"),
                ],
                false,
            ),
            (
                "an unrelated manifest target",
                &[
                    (
                        "crates/grax-index/Cargo.toml",
                        "[[bin]]\nname = \"x\"\npath = \"src/main.rs\"\n",
                    ),
                    ("crates/grax-index/src/main.rs", "fn main() {}\n"),
                ],
                false,
            ),
            (
                "the generated include",
                &[(
                    "crates/grax/src/sibling.rs",
                    "mod pb {\n    include!(concat!(env!(\"OUT_DIR\"), \"/x.rs\"));\n}\n",
                )],
                false,
            ),
            (
                "a resolvable include of another file of the package",
                &[
                    (
                        "crates/grax/tests/it.rs",
                        "include!(\"../src/helper.rs\");\n",
                    ),
                    ("crates/grax/src/helper.rs", "pub fn h() {}\n"),
                ],
                false,
            ),
            ],
        );
    }

    #[test]
    fn a_manifest_form_or_an_onward_route_the_scan_cannot_clear_keeps_gated_files_in_scope() {
        assert_route_cases(
            "onwardroute",
            &[
            (
                "a single-quoted path key in a test target",
                &[(
                    "crates/grax/Cargo.toml",
                    "[[test]]\nname = \"t\"\n'path' = \"src/kv/adapter/lease.rs\"\n",
                )],
                true,
            ),
            (
                "a quoted build key",
                &[(
                    "crates/grax/Cargo.toml",
                    "[package]\nname = \"grax\"\n\"build\" = \"src/kv/adapter/lease.rs\"\n",
                )],
                true,
            ),
            (
                "a dotted library path",
                &[(
                    "crates/grax/Cargo.toml",
                    "[package]\nname = \"grax\"\nlib.path = \"src/kv/adapter/lease.rs\"\n",
                )],
                true,
            ),
            (
                "an inline library table",
                &[(
                    "crates/grax/Cargo.toml",
                    "lib = { path = \"src/kv/adapter/lease.rs\" }\n[package]\nname = \"grax\"\n",
                )],
                true,
            ),
            (
                "an unterminated manifest string",
                &[("crates/grax/Cargo.toml", "[package]\nname = \"grax\n")],
                true,
            ),
            (
                "an include of a file that includes the module",
                &[
                    ("crates/grax/src/sibling.rs", "include!(\"inner.inc\");\n"),
                    (
                        "crates/grax/src/inner.inc",
                        "include!(\"kv/adapter/lease.rs\");\n",
                    ),
                ],
                true,
            ),
            (
                "a differently cased spelling through an included file",
                &[
                    ("crates/grax/src/sibling.rs", "include!(\"inner.inc\");\n"),
                    (
                        "crates/grax/src/inner.inc",
                        "include!(\"kv/Adapter/LEASE.rs\");\n",
                    ),
                    ("crates/grax/src/kv/Adapter/LEASE.rs", "pub fn x() {}\n"),
                ],
                true,
            ),
            (
                "a generated include that climbs out of the build directory",
                &[(
                    "crates/grax/src/sibling.rs",
                    "include!(concat!(env!(\"OUT_DIR\"), \"/.\", \"./witness.rs\"));\n",
                )],
                true,
            ),
            (
                "an include of a file that is not committed",
                &[("crates/grax/src/sibling.rs", "include!(\"missing.inc\");\n")],
                true,
            ),
            (
                "an include of a committed file with no onward route",
                &[
                    ("crates/grax/src/sibling.rs", "include!(\"inner.inc\");\n"),
                    ("crates/grax/src/inner.inc", "pub fn x() {}\n"),
                ],
                false,
            ),
            ],
        );
    }

    #[test]
    fn a_target_file_that_declares_a_module_keeps_it_in_production_scope() {
        let test_target =
            "[package]\nname = \"grax\"\n\n[[test]]\nname = \"t\"\npath = \"src/kv/check.rs\"\n";
        assert_route_cases(
            "declares",
            &[
                (
                    "a test target declaring the directory module",
                    &[
                        ("crates/grax/Cargo.toml", test_target),
                        ("crates/grax/src/kv/check.rs", "mod adapter;\n"),
                    ],
                    true,
                ),
                (
                    "a differently cased declaration of the module",
                    &[
                        ("crates/grax/Cargo.toml", test_target),
                        ("crates/grax/src/kv/check.rs", "mod Adapter;\n"),
                    ],
                    true,
                ),
                (
                    "a declaration of a name that is not committed in any case",
                    &[
                        ("crates/grax/Cargo.toml", test_target),
                        ("crates/grax/src/kv/check.rs", "mod Adaptor;\n"),
                    ],
                    false,
                ),
                (
                    "an inline fallback with the module's name beside the gated declaration",
                    &[(
                        "crates/grax/src/kv/mod.rs",
                        "#[cfg(feature = \"backend-rocksdb\")]\nmod adapter;\n\
                         #[cfg(not(feature = \"backend-rocksdb\"))]\nmod adapter {\n    mod lease;\n}\n",
                    )],
                    true,
                ),
                (
                    "a differently cased inline fallback beside the gated declaration",
                    &[(
                        "crates/grax/src/kv/mod.rs",
                        "#[cfg(feature = \"backend-rocksdb\")]\nmod adapter;\n\
                         #[cfg(not(feature = \"backend-rocksdb\"))]\nmod Adapter {\n    mod lease;\n}\n",
                    )],
                    true,
                ),
                (
                    "an unrelated module of a similar name beside the gated declaration",
                    &[(
                        "crates/grax/src/kv/mod.rs",
                        "#[cfg(feature = \"backend-rocksdb\")]\nmod adapter;\nmod Adaptor {}\n",
                    )],
                    false,
                ),
                (
                    "a path attribute to a file that declares the module",
                    &[
                        (
                            "crates/grax/src/sibling.rs",
                            "#[path = \"kv/check.rs\"]\nmod check;\n",
                        ),
                        ("crates/grax/src/kv/check.rs", "mod adapter;\n"),
                    ],
                    true,
                ),
                (
                    "a test target declaring an unrelated committed module",
                    &[
                        ("crates/grax/Cargo.toml", test_target),
                        ("crates/grax/src/kv/check.rs", "mod other;\n"),
                        ("crates/grax/src/kv/other.rs", "pub fn o() {}\n"),
                    ],
                    false,
                ),
                (
                    "a test target declaring a module that is not committed",
                    &[
                        ("crates/grax/Cargo.toml", test_target),
                        ("crates/grax/src/kv/check.rs", "mod missing;\n"),
                    ],
                    false,
                ),
                (
                    "a test target with an inline module of the same name",
                    &[
                        ("crates/grax/Cargo.toml", test_target),
                        (
                            "crates/grax/src/kv/check.rs",
                            "mod adapter { pub fn f() {} }\n",
                        ),
                    ],
                    false,
                ),
            ],
        );
    }

    #[test]
    fn a_target_file_that_declares_a_file_style_module_keeps_it_in_production_scope() {
        for (declares, in_scope) in [(true, true), (false, false)] {
            let repo = TempRepo::new(if declares { "filestyle" } else { "filestyleno" });
            repo.write("crates/grax/src/lib.rs", "pub mod kv;\n");
            repo.write("crates/grax/src/kv/mod.rs", "pub fn base() {}\n");
            let base = repo.commit("base");
            repo.write(
                "crates/grax/src/kv/mod.rs",
                "#[cfg(feature = \"backend-rocksdb\")]\nmod adapter;\n",
            );
            repo.write("crates/grax/src/kv/adapter.rs", "mod lease;\n");
            repo.write("crates/grax/src/kv/adapter/lease.rs", "pub fn l() {}\n");
            if declares {
                repo.write(
                    "crates/grax/Cargo.toml",
                    "[package]\nname = \"grax\"\n\n[[test]]\nname = \"t\"\npath = \"src/kv/check.rs\"\n",
                );
                repo.write("crates/grax/src/kv/check.rs", "mod adapter;\n");
            }
            repo.commit("head");
            let changes = changed_lines(repo.path(), &base, &A5).expect("changes");
            let excluded = changes
                .exclusions
                .iter()
                .filter(|e| e.reason == BACKEND_GATED)
                .count();
            assert_eq!(excluded == 0, in_scope, "declares: {declares}, {excluded}");
            assert!(declares || excluded == 2);
        }
    }

    #[cfg(unix)]
    #[test]
    fn an_include_of_a_symlink_outside_the_scanned_roots_keeps_gated_files_in_scope() {
        let repo = TempRepo::new("symlinkroute");
        repo.write("crates/grax/src/lib.rs", "pub mod kv;\n");
        repo.write("crates/grax/src/kv/mod.rs", "pub fn base() {}\n");
        let base = repo.commit("base");
        repo.write(
            "crates/grax/src/kv/mod.rs",
            "#[cfg(feature = \"backend-rocksdb\")]\nmod adapter;\n",
        );
        repo.write("crates/grax/src/kv/adapter/mod.rs", "mod lease;\n");
        repo.write("crates/grax/src/kv/adapter/lease.rs", "pub fn l() {}\n");
        repo.write(
            "crates/grax/tests/it.rs",
            "include!(\"../../../link.rs\");\n",
        );
        std::os::unix::fs::symlink(
            "crates/grax/src/kv/adapter/lease.rs",
            repo.path().join("link.rs"),
        )
        .expect("symlink");
        let head = repo.commit("head");
        assert!(repo
            .git(&["ls-tree", &head, "link.rs"])
            .starts_with("120000 blob"));
        let changes = changed_lines(repo.path(), &base, &A5).expect("changes");
        assert!(
            !changes.exclusions.iter().any(|e| e.reason == BACKEND_GATED),
            "{:?}",
            changes.exclusions
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_is_not_read_as_a_regular_file() {
        let repo = TempRepo::new("symlinkread");
        repo.write("crates/grax/src/target.rs", "pub fn t() {}\n");
        std::os::unix::fs::symlink("crates/grax/src/target.rs", repo.path().join("link.rs"))
            .expect("symlink");
        let head = repo.commit("one");
        let path = |p: &str| RepoPath::parse(p).expect("path");
        assert!(
            read_blob_if_present(repo.path(), &head, &path("crates/grax/src/target.rs")).is_ok()
        );
        let error = read_blob_if_present(repo.path(), &head, &path("link.rs")).expect_err("link");
        assert!(error.contains("120000"), "{error}");
    }

    #[test]
    fn a_manifest_that_is_not_utf8_keeps_gated_files_in_production_scope() {
        let repo = TempRepo::new("manifestbytes");
        repo.write("crates/grax/src/lib.rs", "pub mod kv;\n");
        repo.write("crates/grax/src/kv/mod.rs", "pub fn base() {}\n");
        let base = repo.commit("base");
        repo.write(
            "crates/grax/src/kv/mod.rs",
            "#[cfg(feature = \"backend-rocksdb\")]\nmod adapter;\n",
        );
        repo.write("crates/grax/src/kv/adapter/mod.rs", "pub fn l() {}\n");
        std::fs::write(repo.root.join("crates/grax/Cargo.toml"), [0xff, 0xfe, b'[']).unwrap();
        repo.commit("head");
        let changes = changed_lines(repo.path(), &base, &A5).expect("changes");
        assert!(!changes.exclusions.iter().any(|e| e.reason == BACKEND_GATED));
    }

    #[test]
    fn listing_a_directory_distinguishes_files_from_what_it_cannot_read() {
        let repo = TempRepo::new("listing");
        repo.write("crates/grax/src/lib.rs", "pub fn f() {}\n");
        repo.write("crates/grax/src/kv/mod.rs", "pub fn g() {}\n");
        repo.write("crates/grax/src/kv/odd name.rs", "pub fn h() {}\n");
        repo.write("crates/grax-index/src/lib.rs", "pub fn i() {}\n");
        let head = repo.commit("one");
        let names = |dir: &str| -> Result<Vec<String>, String> {
            Ok(list_blobs_under(repo.path(), &head, dir)?
                .iter()
                .map(ToString::to_string)
                .collect())
        };
        assert_eq!(
            names("crates/grax/src"),
            Ok(vec![
                "crates/grax/src/kv/mod.rs".to_owned(),
                "crates/grax/src/kv/odd name.rs".to_owned(),
                "crates/grax/src/lib.rs".to_owned(),
            ])
        );
        assert_eq!(names("crates/grax/missing"), Ok(vec![]));
        assert!(list_blobs_under(repo.path(), &"0".repeat(40), "crates/grax/src").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn listing_a_directory_with_a_symlink_fails_closed() {
        let repo = TempRepo::new("listinglink");
        repo.write("crates/grax/src/lib.rs", "pub fn f() {}\n");
        std::os::unix::fs::symlink("lib.rs", repo.path().join("crates/grax/src/alias.rs"))
            .expect("symlink");
        let head = repo.commit("one");
        let error = list_blobs_under(repo.path(), &head, "crates/grax/src").expect_err("symlink");
        assert!(error.contains("not a plain file"), "{error}");
    }

    #[test]
    fn blob_reads_distinguish_absent_from_failure() {
        let repo = TempRepo::new("blobs");
        repo.write("crates/grax/src/lib.rs", "pub fn f() {}\n");
        let head = repo.commit("one");
        let path = |p: &str| RepoPath::parse(p).expect("path");
        assert_eq!(
            read_blob_if_present(repo.path(), &head, &path("crates/grax/src/lib.rs")),
            Ok(Some("pub fn f() {}\n".to_owned()))
        );
        assert_eq!(
            read_blob_if_present(repo.path(), &head, &path("crates/grax/src/none.rs")),
            Ok(None)
        );
        let tree = read_blob_if_present(repo.path(), &head, &path("crates/grax/src"));
        assert!(tree.expect_err("tree").contains("not a regular file blob"));
        assert!(read_blob_if_present(
            repo.path(),
            &"0".repeat(40),
            &path("crates/grax/src/lib.rs")
        )
        .is_err());
    }

    #[cfg(unix)]
    #[test]
    fn typechange_status_fails_closed() {
        let repo = TempRepo::new("typechange");
        repo.write("crates/grax/src/lib.rs", "fn a() {}\n");
        repo.write("crates/grax/src/target.rs", "fn t() {}\n");
        let base = repo.commit("base");
        std::fs::remove_file(repo.path().join("crates/grax/src/lib.rs")).expect("rm");
        std::os::unix::fs::symlink("target.rs", repo.path().join("crates/grax/src/lib.rs"))
            .expect("symlink");
        repo.commit("typechange");
        let error = changed_lines(repo.path(), &base, &A5).expect_err("T status");
        assert!(error.contains("unsupported diff status `T`"), "{error}");
    }

    #[test]
    fn dirty_production_tree_fails_closed() {
        let repo = TempRepo::new("dirty");
        repo.write("crates/grax/src/lib.rs", "fn a() {}\n");
        let base = repo.commit("base");
        repo.write("crates/grax/src/lib.rs", "fn a() {}\nfn b() {}\n");
        let error = changed_lines(repo.path(), &base, &A5).expect_err("modified");
        assert!(error.contains("uncommitted or untracked"), "{error}");
        repo.git(&["checkout", "--", "."]);
        repo.write("crates/grax/src/new.rs", "fn n() {}\n");
        assert!(changed_lines(repo.path(), &base, &A5).is_err(), "untracked");
        std::fs::remove_file(repo.path().join("crates/grax/src/new.rs")).expect("rm");
        repo.write("crates/grax/tests/scratch.rs", "fn s() {}\n");
        assert!(
            changed_lines(repo.path(), &base, &A5).is_ok(),
            "outside src/ is not checked"
        );
        assert!(changed_lines(repo.path(), "no-such-base", &A5).is_err());
    }
}
