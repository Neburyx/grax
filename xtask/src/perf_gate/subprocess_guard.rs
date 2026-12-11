//! No benchmark capability: every subprocess `perf_gate` can start runs git.
//!
//! The scan covers every Rust file under `xtask/src/perf_gate/` (found on disk, so uncommitted files
//! count) and the one helper the command spawns through, `coverage_diff/git_base.rs`. In expression
//! position, a path naming `Command` is allowed only as the callee of `Command::new("git")` with that
//! single string-literal argument; any other construction (another program, a computed program, a
//! `Command::new` taken as a value) is a finding. A `use` that renames `Command` is a finding, because
//! a renamed constructor would no longer name `Command`. So is `Command` named inside a macro body
//! (macro tokens are not parsed, so they cannot be checked shape by shape), as a qualified-self type
//! (`<Command>::new`), or in a type alias (which would let a second name construct it). Other type
//! positions (`-> Command`) do not spawn and are not counted. The guard covers the `Command`
//! constructor only; other spawn mechanisms (`exec` extensions, foreign calls, third-party crates) are
//! outside story S14's scope, and xtask's dependencies offer none to this module.

use std::path::Path;

use syn::visit::Visit;

use crate::feature_policy::workspace_root;

const PERF_GATE_DIR: &str = "xtask/src/perf_gate";
const GIT_HELPER: &str = "xtask/src/coverage_diff/git_base.rs";

/// Whether a type mentions `Command` anywhere.
fn type_names_command(ty: &syn::Type) -> bool {
    struct Mentions(bool);
    impl<'ast> Visit<'ast> for Mentions {
        fn visit_ident(&mut self, ident: &'ast syn::Ident) {
            self.0 |= ident == "Command";
        }
    }
    let mut mentions = Mentions(false);
    mentions.visit_type(ty);
    mentions.0
}

/// Whether a token stream (a macro body) holds the identifier `Command` at any depth.
fn tokens_name_command(tokens: proc_macro2::TokenStream) -> bool {
    tokens.into_iter().any(|token| match token {
        proc_macro2::TokenTree::Ident(ident) => ident == "Command",
        proc_macro2::TokenTree::Group(group) => tokens_name_command(group.stream()),
        _ => false,
    })
}

#[derive(Default)]
struct Spawns {
    findings: Vec<String>,
    git_calls: usize,
}

fn names_command(path: &syn::Path) -> bool {
    path.segments
        .iter()
        .any(|segment| segment.ident == "Command")
}

fn is_git_new(call: &syn::ExprCall) -> bool {
    let syn::Expr::Path(func) = &*call.func else {
        return false;
    };
    let segments = func.path.segments.iter().collect::<Vec<_>>();
    let constructor = matches!(
        segments.as_slice(),
        [.., command, new] if command.ident == "Command" && new.ident == "new"
    );
    let git = matches!(
        call.args.iter().collect::<Vec<_>>().as_slice(),
        [syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(program), .. })] if program.value() == "git"
    );
    constructor && git
}

impl<'ast> Visit<'ast> for Spawns {
    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        if let syn::Expr::Path(func) = &*call.func {
            if names_command(&func.path) {
                if is_git_new(call) {
                    self.git_calls += 1;
                } else {
                    self.findings
                        .push("a Command constructed for something other than git".to_owned());
                }
                for arg in &call.args {
                    self.visit_expr(arg);
                }
                return;
            }
        }
        syn::visit::visit_expr_call(self, call);
    }

    fn visit_expr_path(&mut self, path: &'ast syn::ExprPath) {
        if path
            .qself
            .as_ref()
            .is_some_and(|qself| type_names_command(&qself.ty))
        {
            self.findings
                .push("a Command named as a qualified-self type".to_owned());
        }
        if names_command(&path.path) {
            self.findings
                .push("a Command path used outside `Command::new(\"git\")`".to_owned());
        }
        syn::visit::visit_expr_path(self, path);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        if tokens_name_command(mac.tokens.clone()) {
            self.findings
                .push("a Command named inside a macro body".to_owned());
        }
        syn::visit::visit_macro(self, mac);
    }

    fn visit_item_type(&mut self, item: &'ast syn::ItemType) {
        if type_names_command(&item.ty) {
            self.findings
                .push(format!("a type alias `{}` for Command", item.ident));
        }
        syn::visit::visit_item_type(self, item);
    }

    fn visit_use_rename(&mut self, rename: &'ast syn::UseRename) {
        if rename.ident == "Command" {
            self.findings
                .push(format!("`Command` renamed to `{}`", rename.rename));
        }
        syn::visit::visit_use_rename(self, rename);
    }
}

/// The findings for one Rust source, each prefixed with its path, and its count of git spawns.
fn scan(path: &str, source: &str) -> (Vec<String>, usize) {
    let Ok(parsed) = syn::parse_file(source) else {
        return (vec![format!("{path}: does not parse")], 0);
    };
    let mut spawns = Spawns::default();
    spawns.visit_file(&parsed);
    let findings = spawns
        .findings
        .into_iter()
        .map(|finding| format!("{path}: {finding}"))
        .collect();
    (findings, spawns.git_calls)
}

/// The scanned files: every `.rs` under the perf-gate directory, sorted, then the git helper.
fn scanned(root: &Path) -> Vec<(String, String)> {
    let mut paths = std::fs::read_dir(root.join(PERF_GATE_DIR))
        .expect("the perf-gate directory")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
        .map(|path| {
            format!(
                "{PERF_GATE_DIR}/{}",
                path.file_name().expect("file name").to_string_lossy()
            )
        })
        .collect::<Vec<_>>();
    paths.sort();
    paths.push(GIT_HELPER.to_owned());
    paths
        .into_iter()
        .map(|path| {
            let text = std::fs::read_to_string(root.join(&path))
                .unwrap_or_else(|error| panic!("read {path}: {error}"));
            (path, text)
        })
        .collect()
}

#[test]
fn every_perf_gate_subprocess_runs_git() {
    let files = scanned(&workspace_root());
    assert!(
        files.len() > 20,
        "the scan sees the whole module: {}",
        files.len()
    );
    let mut findings = Vec::new();
    let mut git_calls = 0;
    for (path, text) in &files {
        let (found, calls) = scan(path, text);
        findings.extend(found);
        git_calls += calls;
    }
    assert!(findings.is_empty(), "{findings:#?}");
    // The one spawn the command reaches is the git helper's.
    assert_eq!(git_calls, 1);
}

#[test]
fn the_guard_fires_on_every_other_spawn_shape() {
    let command = "Command";
    for (case, text) in [
        (
            "another program",
            format!("fn f() {{ {command}::new(\"cargo\"); }}"),
        ),
        (
            "a qualified other program",
            format!("fn f() {{ std::process::{command}::new(\"sh\").status(); }}"),
        ),
        (
            "a computed program",
            format!("fn f(p: &str) {{ {command}::new(p); }}"),
        ),
        ("no argument", format!("fn f() {{ {command}::new(); }}")),
        (
            "the constructor as a value",
            format!("fn f() {{ let n = {command}::new; n(\"cargo\"); }}"),
        ),
        (
            "a renamed import",
            format!("use std::process::{command} as Spawn;"),
        ),
        (
            "a git call wrapping another",
            format!("fn f() {{ {command}::new({command}::new(\"x\")); }}"),
        ),
        ("unparseable", "fn (".to_owned()),
        (
            "inside vec!",
            format!("fn f() {{ let _ = vec![{command}::new(\"cargo\")]; }}"),
        ),
        (
            "inside assert!",
            format!("fn f() {{ assert!({command}::new(\"sh\").status().is_ok()); }}"),
        ),
        (
            "inside format!",
            format!(
                "fn f() {{ let _ = format!(\"{{:?}}\", {command}::new(\"cargo\").output()); }}"
            ),
        ),
        (
            "a git call inside a macro",
            format!("fn f() {{ drop(vec![{command}::new(\"git\")]); }}"),
        ),
        (
            "a qualified self",
            format!("fn f() {{ <{command}>::new(\"cargo\"); }}"),
        ),
        (
            "a qualified self through a path",
            format!("fn f() {{ <std::process::{command}>::new(\"cargo\"); }}"),
        ),
        (
            "a type alias",
            format!("type Spawn = std::process::{command};\nfn f() {{ Spawn::new(\"cargo\"); }}"),
        ),
    ] {
        let (findings, _) = scan("xtask/src/perf_gate/planted.rs", &text);
        assert!(!findings.is_empty(), "{case}: {text}");
    }
    // The allowed shape and a type position are clean.
    let allowed = format!(
        "use std::process::{command};\nfn git() -> {command} {{ {command}::new(\"git\") }}"
    );
    assert_eq!(
        scan("xtask/src/perf_gate/planted.rs", &allowed),
        (Vec::new(), 1)
    );
}
