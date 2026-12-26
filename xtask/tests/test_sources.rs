//! No test or bench compiles a file of a `src` folder into its own binary with `#[path]`: the
//! coverage export then holds that file twice and coverage fails, after every test has passed.

use std::fs;
use std::path::{Component, Path, PathBuf};

use syn::visit::{self, Visit};
use xtask::feature_policy::workspace_root;

/// The `#[path]` values of `text` that lead through a `src` folder.
fn borrowed_sources(text: &str) -> Vec<String> {
    struct Paths(Vec<String>);
    impl<'ast> Visit<'ast> for Paths {
        fn visit_attribute(&mut self, attribute: &'ast syn::Attribute) {
            let syn::Meta::NameValue(meta) = &attribute.meta else {
                return;
            };
            if let syn::Expr::Lit(syn::ExprLit {
                lit: syn::Lit::Str(value),
                ..
            }) = &meta.value
            {
                let value = value.value();
                if meta.path.is_ident("path")
                    && Path::new(&value)
                        .components()
                        .any(|part| part == Component::Normal("src".as_ref()))
                {
                    self.0.push(value);
                }
            }
        }
    }
    let file = syn::parse_file(text).expect("a source file parses");
    let mut paths = Paths(Vec::new());
    visit::visit_file(&mut paths, &file);
    paths.0
}

/// Every `.rs` file under `folder`, which need not be there.
fn rust_files(folder: &Path, files: &mut Vec<PathBuf>) {
    if !folder.exists() {
        return;
    }
    for entry in fs::read_dir(folder).expect("a readable folder") {
        let path = entry.expect("a readable entry").path();
        if path.is_dir() {
            rust_files(&path, files);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
}

#[test]
fn no_test_or_bench_compiles_a_source_file_again() {
    let mut files = Vec::new();
    for entry in fs::read_dir(workspace_root().join("crates")).expect("the crates folder") {
        let folder = entry.expect("a readable entry").path();
        rust_files(&folder.join("tests"), &mut files);
        rust_files(&folder.join("benches"), &mut files);
    }
    assert!(!files.is_empty(), "no test file was read");
    let found: Vec<String> = files
        .iter()
        .flat_map(|file| {
            let text = fs::read_to_string(file).expect("a readable file");
            borrowed_sources(&text)
                .into_iter()
                .map(move |path| format!("{}: {path}", file.display()))
        })
        .collect();
    assert!(found.is_empty(), "compiled a second time: {found:#?}");
}

#[test]
fn a_path_into_a_source_folder_is_found_at_any_depth() {
    let text = "#[path = \"../src/a.rs\"]\nmod a;\n\
                mod b { #[path = \"../../other/src/c.rs\"] mod c; }\n\
                #[path = \"support/mod.rs\"]\nmod support;\n\
                const TEXT: &str = \"#[path = \\\"../src/d.rs\\\"]\";\n";
    assert_eq!(
        borrowed_sources(text),
        ["../src/a.rs", "../../other/src/c.rs"]
    );
}
