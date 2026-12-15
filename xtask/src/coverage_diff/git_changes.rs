//! S14: the added lines of the measured production sources between the base and `HEAD`, with
//! every other changed file recorded as an exclusion with its reason. Anything git reports that
//! this cannot interpret fails closed.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use super::backend_gated::is_backend_gated;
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
                    // Any read error leaves the file unproven: it stays production.
                    let reason = if is_test_only(&repo_path, &mut read) {
                        Some(TEST_ONLY)
                    } else if is_backend_gated(&repo_path, &mut read) {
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

    const STORAGE: &str = "crates/grax-storage/src";

    #[test]
    fn changed_lines_excludes_only_listed_files_gated_solely_on_the_backend_feature() {
        let engine = BACKEND_FEATURE;
        let repo = TempRepo::new("backendgate");
        repo.write(&format!("{STORAGE}/lib.rs"), "pub mod kv;\n");
        repo.write(&format!("{STORAGE}/kv/mod.rs"), "pub mod plain;\n");
        repo.write(&format!("{STORAGE}/kv/plain.rs"), "pub fn f() {}\n");
        let base = repo.commit("base");
        repo.write(
            &format!("{STORAGE}/kv/mod.rs"),
            &format!(
                "pub mod plain;\n\
                 #[cfg(feature = \"backend-rocksdb\")]\nmod rocks_impl;\n\
                 #[cfg(feature = \"backend-rocksdb\")]\nmod unlisted;\n\
                 #[cfg(any(feature = \"backend-rocksdb\", unix))]\nmod mixed;\n\
                 #[cfg(feature = \"{engine}\")]\nmod other_engine;\n\
                 #[cfg(all(test, feature = \"backend-rocksdb\"))]\nmod checks;\n"
            ),
        );
        repo.write(
            &format!("{STORAGE}/kv/plain.rs"),
            "pub fn f() {}\npub fn g() {}\n",
        );
        repo.write(&format!("{STORAGE}/kv/rocks_impl/mod.rs"), "mod lease;\n");
        repo.write(
            &format!("{STORAGE}/kv/rocks_impl/lease.rs"),
            "pub fn l() {}\n",
        );
        repo.write(&format!("{STORAGE}/kv/unlisted.rs"), "pub fn u() {}\n");
        repo.write(&format!("{STORAGE}/kv/mixed.rs"), "pub fn m() {}\n");
        repo.write(&format!("{STORAGE}/kv/other_engine.rs"), "pub fn o() {}\n");
        repo.write(&format!("{STORAGE}/kv/checks.rs"), "fn t() {}\n");
        repo.commit("head");

        let changes = changed_lines(repo.path(), &base, &A5).expect("changes");
        let added: Vec<String> = changes.added.keys().map(ToString::to_string).collect();
        let kv = |name: &str| format!("{STORAGE}/kv/{name}");
        assert_eq!(
            added,
            [
                kv("mixed.rs"),
                kv("mod.rs"),
                kv("other_engine.rs"),
                kv("plain.rs"),
                kv("unlisted.rs"),
            ],
            "only the listed, proven files leave the changed set"
        );
        let exclusions: Vec<(&str, &str)> = changes
            .exclusions
            .iter()
            .map(|e| (e.path.as_str(), e.reason.as_str()))
            .collect();
        assert_eq!(
            exclusions,
            [
                (kv("checks.rs").as_str(), TEST_ONLY),
                (kv("rocks_impl/lease.rs").as_str(), BACKEND_GATED),
                (kv("rocks_impl/mod.rs").as_str(), BACKEND_GATED),
            ],
            "a combined `all(test, ..)` keeps the test-only reason"
        );
        assert_eq!(BACKEND_GATED, "gated solely on feature \"backend-rocksdb\"");
        assert_eq!(A5.min_lines, 80, "the exclusion never moves the floor");
    }

    /// Commits the adapter tree under `kv_mod` and `extra`, and returns the gated exclusions.
    fn gated_exclusions(tag: &str, kv_mod: &str, extra: &[(&str, &str)]) -> Vec<String> {
        let repo = TempRepo::new(tag);
        repo.write(&format!("{STORAGE}/lib.rs"), "pub mod kv;\n");
        repo.write(&format!("{STORAGE}/kv/mod.rs"), "pub fn base() {}\n");
        let base = repo.commit("base");
        repo.write(&format!("{STORAGE}/kv/mod.rs"), kv_mod);
        repo.write(&format!("{STORAGE}/kv/rocks_impl/mod.rs"), "mod lease;\n");
        repo.write(
            &format!("{STORAGE}/kv/rocks_impl/lease.rs"),
            "pub fn l() {}\n",
        );
        for (path, text) in extra {
            repo.write(path, text);
        }
        repo.commit("head");
        let changes = changed_lines(repo.path(), &base, &A5).expect("changes");
        changes
            .exclusions
            .iter()
            .filter(|e| e.reason == BACKEND_GATED)
            .map(|e| e.path.clone())
            .collect()
    }

    #[test]
    fn a_listed_file_is_excluded_only_on_an_exact_unopposed_declaration() {
        let both = [
            format!("{STORAGE}/kv/rocks_impl/lease.rs"),
            format!("{STORAGE}/kv/rocks_impl/mod.rs"),
        ];
        let gate = "#[cfg(feature = \"backend-rocksdb\")]";
        let off = "#[cfg(not(feature = \"backend-rocksdb\"))]";
        let excluded = |tag: &str, kv: String| {
            let mut found = gated_exclusions(tag, &kv, &[]);
            found.sort();
            found
        };
        assert_eq!(
            excluded("exact", format!("{gate}\nmod rocks_impl;\n")),
            both
        );
        // `compile_error!` declares nothing, as in the real parent file.
        assert_eq!(
            excluded(
                "compile_error",
                format!("compile_error!(\"no\");\n{gate}\nmod rocks_impl;\n")
            ),
            both
        );
        assert_eq!(
            excluded(
                "unrelated",
                format!("{gate}\nmod rocks_impl;\nmod Rocks_Implx {{}}\n")
            ),
            both
        );
        for (name, kv) in [
            (
                "lone mixed-case declaration",
                format!("{gate}\nmod Rocks_Impl;\n"),
            ),
            (
                "mixed-case inline competitor",
                format!("{gate}\nmod rocks_impl;\n{off}\nmod Rocks_Impl {{\n    mod lease;\n}}\n"),
            ),
            (
                "exact-case inline competitor",
                format!("{gate}\nmod rocks_impl;\n{off}\nmod rocks_impl {{\n    mod lease;\n}}\n"),
            ),
            (
                "mixed gating",
                "#[cfg(all(feature = \"backend-rocksdb\", unix))]\nmod rocks_impl;\n".to_owned(),
            ),
            ("no gating", "mod rocks_impl;\n".to_owned()),
            (
                "macro-declared competitor",
                format!(
                    "macro_rules! m {{ ($n:ident) => {{ mod $n; }} }}\n{gate}\nmod rocks_impl;\n{off}\nm!(rocks_impl);\n"
                ),
            ),
            (
                "macro invocation alone",
                format!("{gate}\nmod rocks_impl;\nm!(rocks_impl);\n"),
            ),
            (
                "redirected",
                format!("{gate}\n#[path = \"rocks_impl/mod.rs\"]\nmod rocks_impl;\n"),
            ),
        ] {
            assert_eq!(excluded("kept", kv), Vec::<String>::new(), "{name}");
        }
        // A manifest target naming the file keeps it in scope.
        let manifest = "[package]\nname = \"grax-storage\"\n\n[[test]]\nname = \"t\"\npath = \"src/kv/rocks_impl/lease.rs\"\n";
        assert_eq!(
            gated_exclusions(
                "manifest",
                &format!("{gate}\nmod rocks_impl;\n"),
                &[("crates/grax-storage/Cargo.toml", manifest)]
            ),
            Vec::<String>::new()
        );
        // A gated tree that is not listed stays in scope, whatever its chain.
        let repo = TempRepo::new("unlisted");
        repo.write(&format!("{STORAGE}/lib.rs"), "pub mod kv;\n");
        repo.write(&format!("{STORAGE}/kv/mod.rs"), "pub fn base() {}\n");
        let base = repo.commit("base");
        repo.write(
            &format!("{STORAGE}/kv/mod.rs"),
            &format!("{gate}\nmod other_tree;\n"),
        );
        repo.write(
            &format!("{STORAGE}/kv/other_tree/mod.rs"),
            "pub fn o() {}\n",
        );
        repo.commit("head");
        let changes = changed_lines(repo.path(), &base, &A5).expect("changes");
        assert!(changes.exclusions.iter().all(|e| e.reason != BACKEND_GATED));
        assert!(changes
            .added
            .contains_key(&RepoPath::parse(&format!("{STORAGE}/kv/other_tree/mod.rs")).unwrap()));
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
