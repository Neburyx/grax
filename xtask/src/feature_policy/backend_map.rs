//! The source-level check of the storage backend map (`kv/BACKEND_ADDITION.md`), for both
//! selections at once. It parses the `kv` sources with `syn`, so it never compiles either backend,
//! and fails when an obligation or a recorded binding names no implementation, or the map names one
//! that does not exist. It reads `cfg` attributes and does not evaluate them. What only the compiler
//! can prove (that a recorded type satisfies its trait, that an alias is that type) is checked by the
//! witnesses in `grax-storage` for the active selection.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use syn::{Attribute, Item, Meta, Type};

use super::{workspace_root, Violation, BACKEND_FEATURE, ROCKSDB_BACKEND_FEATURE};

const KV_DIR: &str = "crates/grax-storage/src/kv";
const MAP_FILE: &str = "BACKEND_ADDITION.md";
const MAP_HEADING: &str = "## Obligation map";

/// The sources the check reads: `kv` files by path relative to the `kv` directory, and the map.
pub struct Sources {
    pub files: Vec<(String, String)>,
    pub map: String,
}

struct Selection {
    column: usize,
    directory: &'static str,
    predicate: String,
}

fn selections() -> [Selection; 2] {
    [
        Selection {
            column: 2,
            directory: concat!("re", "db"),
            predicate: format!("feature=\"{BACKEND_FEATURE}\""),
        },
        Selection {
            column: 3,
            directory: "rocks_impl",
            predicate: format!(
                "all(feature=\"{ROCKSDB_BACKEND_FEATURE}\",not(feature=\"{BACKEND_FEATURE}\"))"
            ),
        },
    ]
}

struct Row {
    obligation: String,
    kind: String,
    cells: [Vec<String>; 2],
}

/// A name without spaces, backticks or generic arguments.
fn normalize(name: &str) -> String {
    let bare: String = name
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '`')
        .collect();
    bare.split('<').next().unwrap_or_default().to_owned()
}

fn parse_map(map: &str) -> Result<Vec<Row>, Violation> {
    let mut in_map = false;
    let mut rows = Vec::new();
    for line in map.lines() {
        if line.starts_with('#') {
            in_map = line == MAP_HEADING;
            continue;
        }
        if !in_map || !line.starts_with('|') {
            continue;
        }
        let cells: Vec<&str> = line
            .trim()
            .trim_matches('|')
            .split('|')
            .map(str::trim)
            .collect();
        if cells.len() != 4 {
            return Err(Violation(format!(
                "map row does not have four cells: {line}"
            )));
        }
        if cells[0] == "Obligation" || cells[0].chars().all(|c| c == '-') {
            continue;
        }
        let names = |cell: &str| -> Vec<String> {
            cell.split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(normalize)
                .collect()
        };
        rows.push(Row {
            obligation: normalize(cells[0]),
            kind: cells[1].to_owned(),
            cells: [names(cells[2]), names(cells[3])],
        });
    }
    if rows.is_empty() {
        return Err(Violation(format!(
            "{MAP_FILE} has no `{MAP_HEADING}` table"
        )));
    }
    Ok(rows)
}

/// The attribute's `cfg` predicate with whitespace removed, or `None` when it is not a `cfg`.
fn cfg_predicate(attr: &Attribute) -> Option<String> {
    if !attr.path().is_ident("cfg") {
        return None;
    }
    match &attr.meta {
        Meta::List(list) => Some(
            list.tokens
                .to_string()
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect(),
        ),
        _ => None,
    }
}

fn is_test_only(attrs: &[Attribute]) -> bool {
    attrs
        .iter()
        .filter_map(cfg_predicate)
        .any(|predicate| predicate == "test")
}

/// The path of a type with its generic arguments dropped, as `a::B`.
fn type_name(ty: &Type) -> String {
    match ty {
        Type::Path(path) => path
            .path
            .segments
            .iter()
            .map(|segment| segment.ident.to_string())
            .collect::<Vec<_>>()
            .join("::"),
        _ => "?".to_owned(),
    }
}

fn last_segment(name: &str) -> &str {
    name.rsplit("::").next().unwrap_or(name)
}

fn parse(path: &str, text: &str) -> Result<syn::File, Violation> {
    syn::parse_file(text).map_err(|error| Violation(format!("cannot parse kv/{path}: {error}")))
}

/// The files of `files` that are modules declared `#[cfg(test)]` by the `mod.rs`-style file
/// `declaring`, as paths relative to the `kv` directory.
fn test_only_modules(files: &[(String, String)], declaring: &str) -> BTreeSet<String> {
    let directory = declaring.strip_suffix("mod.rs").unwrap_or("");
    let Some((_, text)) = files.iter().find(|(path, _)| path == declaring) else {
        return BTreeSet::new();
    };
    let Ok(file) = syn::parse_file(text) else {
        return BTreeSet::new();
    };
    file.items
        .iter()
        .filter_map(|item| match item {
            Item::Mod(module) if module.content.is_none() && is_test_only(&module.attrs) => {
                Some(format!("{directory}{}.rs", module.ident))
            }
            _ => None,
        })
        .collect()
}

#[derive(Default)]
struct Neutral {
    traits: BTreeSet<String>,
    /// For each `Selected*` alias: every arm as (predicate, target type).
    aliases: BTreeMap<String, Vec<(String, String)>>,
}

fn neutral_declarations(files: &[(String, String)]) -> Result<Neutral, Violation> {
    let skipped = test_only_modules(files, "mod.rs");
    let mut found = Neutral::default();
    for (path, text) in files {
        if path.contains('/') || skipped.contains(path) {
            continue;
        }
        for item in parse(path, text)?.items {
            match item {
                Item::Trait(item) if !is_test_only(&item.attrs) => {
                    found.traits.insert(item.ident.to_string());
                }
                Item::Type(item)
                    if item.ident.to_string().starts_with("Selected")
                        && !is_test_only(&item.attrs) =>
                {
                    let predicate = item
                        .attrs
                        .iter()
                        .find_map(cfg_predicate)
                        .unwrap_or_default();
                    found
                        .aliases
                        .entry(item.ident.to_string())
                        .or_default()
                        .push((predicate, last_segment(&type_name(&item.ty)).to_owned()));
                }
                _ => {}
            }
        }
    }
    Ok(found)
}

#[derive(Default)]
struct Tree {
    defined: BTreeSet<String>,
    /// (trait, implementing type path) of every impl of a neutral trait.
    impls: BTreeSet<(String, String)>,
    inherent: BTreeMap<String, BTreeSet<String>>,
}

fn adapter_tree(
    files: &[(String, String)],
    directory: &str,
    traits: &BTreeSet<String>,
) -> Result<Tree, Violation> {
    let skipped = test_only_modules(files, &format!("{directory}/mod.rs"));
    let mut tree = Tree::default();
    for (path, text) in files {
        if !path.starts_with(&format!("{directory}/")) || skipped.contains(path) {
            continue;
        }
        for item in parse(path, text)?.items {
            match item {
                Item::Struct(item) if !is_test_only(&item.attrs) => {
                    tree.defined.insert(item.ident.to_string());
                }
                Item::Enum(item) if !is_test_only(&item.attrs) => {
                    tree.defined.insert(item.ident.to_string());
                }
                Item::Type(item) if !is_test_only(&item.attrs) => {
                    tree.defined.insert(item.ident.to_string());
                }
                Item::Impl(item) if !is_test_only(&item.attrs) => {
                    let target = type_name(&item.self_ty);
                    match &item.trait_ {
                        Some((_, path, _)) => {
                            let name = path
                                .segments
                                .last()
                                .map(|segment| segment.ident.to_string())
                                .unwrap_or_default();
                            if traits.contains(&name) {
                                tree.impls.insert((name, target));
                            }
                        }
                        None => {
                            let methods = tree.inherent.entry(target).or_default();
                            for member in item.items {
                                if let syn::ImplItem::Fn(method) = member {
                                    methods.insert(method.sig.ident.to_string());
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
    Ok(tree)
}

fn one_type<'a>(
    row: &Row,
    cell: &'a [String],
    selection: &Selection,
    out: &mut Vec<Violation>,
) -> Option<&'a str> {
    match cell {
        [name] => Some(name),
        _ => {
            out.push(Violation(format!(
                "`{}` must record exactly one type for the `{}` selection, found {cell:?}",
                row.obligation, selection.directory
            )));
            None
        }
    }
}

/// Every way the map and the sources disagree.
pub fn violations(sources: &Sources) -> Vec<Violation> {
    let mut out = Vec::new();
    let rows = match parse_map(&sources.map) {
        Ok(rows) => rows,
        Err(violation) => return vec![violation],
    };
    let neutral = match neutral_declarations(&sources.files) {
        Ok(neutral) => neutral,
        Err(violation) => return vec![violation],
    };

    let mapped = |kind: &str| -> BTreeSet<&str> {
        rows.iter()
            .filter(|row| row.kind == kind)
            .map(|row| row.obligation.as_str())
            .collect()
    };
    let declared_traits: BTreeSet<&str> = neutral.traits.iter().map(String::as_str).collect();
    let declared_aliases: BTreeSet<&str> = neutral.aliases.keys().map(String::as_str).collect();
    for (kind, declared) in [("trait", declared_traits), ("alias", declared_aliases)] {
        let mapped = mapped(kind);
        for name in declared.difference(&mapped) {
            out.push(Violation(format!(
                "{kind} `{name}` is declared but has no row"
            )));
        }
        for name in mapped.difference(&declared) {
            out.push(Violation(format!(
                "the map has a {kind} row `{name}` that is not declared"
            )));
        }
    }

    for selection in selections() {
        let tree = match adapter_tree(&sources.files, selection.directory, &neutral.traits) {
            Ok(tree) => tree,
            Err(violation) => {
                out.push(violation);
                continue;
            }
        };
        fn cell<'r>(row: &'r Row, selection: &Selection) -> &'r [String] {
            &row.cells[selection.column - 2]
        }
        let arm_type = |alias: &str| -> Option<String> {
            let arms = neutral.aliases.get(alias)?;
            let matching: Vec<_> = arms
                .iter()
                .filter(|(predicate, _)| *predicate == selection.predicate)
                .collect();
            (matching.len() == 1).then(|| matching[0].1.clone())
        };
        for row in &rows {
            match row.kind.as_str() {
                "alias" if neutral.aliases.contains_key(&row.obligation) => {
                    let arms = &neutral.aliases[&row.obligation];
                    if arms.len() != 2 || arm_type(&row.obligation).is_none() {
                        out.push(Violation(format!(
                            "alias `{}` must have exactly one arm per selection and none \
                             other; the `{}` selection has {arms:?}",
                            row.obligation, selection.directory
                        )));
                    }
                    let Some(name) = one_type(row, cell(row, &selection), &selection, &mut out)
                    else {
                        continue;
                    };
                    if arm_type(&row.obligation).is_some_and(|target| target != name) {
                        out.push(Violation(format!(
                            "alias `{}` selects another type than the recorded `{name}` for \
                             the `{}` selection",
                            row.obligation, selection.directory
                        )));
                    }
                    if !tree.defined.contains(name) {
                        out.push(Violation(format!(
                            "`{}` records `{name}`, which `{}/` does not define",
                            row.obligation, selection.directory
                        )));
                    }
                }
                "trait" if neutral.traits.contains(&row.obligation) => {
                    let recorded = cell(row, &selection);
                    if recorded.is_empty() {
                        out.push(Violation(format!(
                            "trait `{}` names no implementation for the `{}` selection",
                            row.obligation, selection.directory
                        )));
                    }
                    for name in recorded {
                        if !tree.impls.contains(&(row.obligation.clone(), name.clone())) {
                            out.push(Violation(format!(
                                "no `impl {} for {name}` in `{}/`",
                                row.obligation, selection.directory
                            )));
                        }
                    }
                    for (_, target) in tree.impls.iter().filter(|(t, _)| *t == row.obligation) {
                        if !recorded.contains(target) {
                            out.push(Violation(format!(
                                "`{}/` implements `{}` for `{target}`, which the map does not record",
                                selection.directory, row.obligation
                            )));
                        }
                    }
                }
                "inherent" => {
                    let Some((alias, method)) = row.obligation.split_once("::") else {
                        out.push(Violation(format!(
                            "inherent row `{}` is not `Alias::method`",
                            row.obligation
                        )));
                        continue;
                    };
                    let Some(name) = one_type(row, cell(row, &selection), &selection, &mut out)
                    else {
                        continue;
                    };
                    if arm_type(alias).as_deref() != Some(name) {
                        out.push(Violation(format!(
                            "`{}` records `{name}`, which alias `{alias}` does not select \
                             for the `{}` selection",
                            row.obligation, selection.directory
                        )));
                    }
                    if !tree
                        .inherent
                        .get(name)
                        .is_some_and(|methods| methods.contains(method))
                    {
                        out.push(Violation(format!(
                            "`{name}` has no inherent method `{method}` in `{}/`",
                            selection.directory
                        )));
                    }
                }
                "alias" | "trait" => {}
                other => out.push(Violation(format!(
                    "`{}` has the unknown kind `{other}`",
                    row.obligation
                ))),
            }
        }
    }
    out
}

fn read_tree(root: &Path, dir: &Path, files: &mut Vec<(String, String)>) -> Result<(), Violation> {
    let entries = std::fs::read_dir(dir)
        .map_err(|error| Violation(format!("cannot read {}: {error}", dir.display())))?;
    let mut paths: Vec<PathBuf> = entries
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .collect();
    paths.sort();
    for path in paths {
        if path.is_dir() {
            read_tree(root, &path, files)?;
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            let text = std::fs::read_to_string(&path)
                .map_err(|error| Violation(format!("cannot read {}: {error}", path.display())))?;
            let relative = path.strip_prefix(root).expect("under the kv directory");
            files.push((relative.to_string_lossy().replace('\\', "/"), text));
        }
    }
    Ok(())
}

pub fn live_sources() -> Result<Sources, Violation> {
    let kv = workspace_root().join(KV_DIR);
    let mut files = Vec::new();
    read_tree(&kv, &kv, &mut files)?;
    let map = std::fs::read_to_string(kv.join(MAP_FILE))
        .map_err(|error| Violation(format!("cannot read {KV_DIR}/{MAP_FILE}: {error}")))?;
    Ok(Sources { files, map })
}

/// The stage's findings over the live tree.
pub fn backend_map_violations() -> Vec<Violation> {
    match live_sources() {
        Ok(sources) => violations(&sources),
        Err(violation) => vec![violation],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROCKS_ARM: &str =
        "#[cfg(all(feature = \"backend-rocksdb\", not(feature = \"BACKEND\")))]";

    fn live() -> Sources {
        live_sources().expect("the kv sources and the map are readable")
    }

    fn rocks_arm() -> String {
        ROCKS_ARM.replace("BACKEND", BACKEND_FEATURE)
    }

    fn edited(sources: &Sources, path: &str, edit: impl Fn(&str) -> String) -> Sources {
        let files = sources
            .files
            .iter()
            .map(|(file, text)| {
                let text = if file == path {
                    edit(text)
                } else {
                    text.clone()
                };
                (file.clone(), text)
            })
            .collect();
        Sources {
            files,
            map: sources.map.clone(),
        }
    }

    /// The map with `edit` applied to the line of `obligation`'s row.
    fn map_edited(
        sources: &Sources,
        obligation: &str,
        edit: impl Fn(Vec<String>) -> Vec<String>,
    ) -> Sources {
        let prefix = format!("| `{obligation}` |");
        let map = sources
            .map
            .lines()
            .map(|line| {
                if line.starts_with(&prefix) {
                    let cells = line
                        .trim()
                        .trim_matches('|')
                        .split('|')
                        .map(|cell| cell.trim().to_owned())
                        .collect();
                    format!("| {} |", edit(cells).join(" | "))
                } else {
                    line.to_owned()
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        Sources {
            files: sources.files.clone(),
            map,
        }
    }

    fn rendered(found: &[Violation]) -> String {
        found
            .iter()
            .map(|each| each.0.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn expect(planted: &Sources, needle: &str) {
        let text = rendered(&violations(planted));
        assert!(text.contains(needle), "wanted `{needle}` in:\n{text}");
    }

    #[test]
    fn backend_map_matches_the_sources_for_both_selections() {
        assert_eq!(rendered(&violations(&live())), "");
        let rows = parse_map(&live().map).unwrap();
        let count = |kind: &str| rows.iter().filter(|row| row.kind == kind).count();
        assert_eq!(
            (count("trait"), count("alias"), count("inherent")),
            (12, 9, 6)
        );
    }

    #[test]
    fn backend_map_rejects_a_declared_obligation_without_a_row_and_a_row_without_a_declaration() {
        let sources = live();
        let undeclared = edited(&sources, "point.rs", |text| {
            format!("{text}\npub(crate) trait Planted {{}}\n")
        });
        expect(&undeclared, "trait `Planted` is declared but has no row");
        let alias = edited(&sources, "point.rs", |text| {
            format!("{text}\npub(crate) type SelectedPlanted = u8;\n")
        });
        expect(&alias, "alias `SelectedPlanted` is declared but has no row");
        let mut orphan = map_edited(&sources, "PointRead", |cells| cells);
        orphan.map = orphan.map.replace(
            "| `PointRead` | trait |",
            "| `Vanished` | trait | `A` | `B` |\n| `PointRead` | trait |",
        );
        expect(&orphan, "row `Vanished` that is not declared");
    }

    #[test]
    fn backend_map_rejects_a_missing_alias_arm_and_a_wrong_but_real_type() {
        let sources = live();
        let arm = rocks_arm();
        let target = "pub(crate) type SelectedDatabaseOwner";
        let missing = edited(&sources, "owner.rs", |text| {
            let at = text.find(target).unwrap();
            let start = text[..at].rfind(&arm).unwrap();
            format!("{}#[cfg(any())]\n{}", &text[..start], &text[at..])
        });
        expect(
            &missing,
            "alias `SelectedDatabaseOwner` must have exactly one arm",
        );

        let wrong = edited(&sources, "owner.rs", |text| {
            text.replace(
                "super::rocks_impl::RocksDatabaseOwner;",
                "super::rocks_impl::RocksDatabaseLifecycle;",
            )
        });
        expect(&wrong, "alias `SelectedDatabaseOwner` selects another type");
    }

    #[test]
    fn backend_map_rejects_bindings_that_name_no_implementation() {
        let sources = live();
        let unimplemented = edited(&sources, "rocks_impl/owner.rs", |text| {
            text.replace("impl DatabaseOwner for", "impl PlantedOwner for")
        });
        expect(
            &unimplemented,
            "no `impl DatabaseOwner for RocksDatabaseOwner`",
        );

        let missing_type = map_edited(&sources, "ValueGuard", |mut cells| {
            cells[3] = "`RocksNoSuchGuard`".to_owned();
            cells
        });
        expect(&missing_type, "no `impl ValueGuard for RocksNoSuchGuard`");

        let empty = map_edited(&sources, "DatabaseOwner", |mut cells| {
            cells[3].clear();
            cells
        });
        expect(&empty, "trait `DatabaseOwner` names no implementation");

        let first_selection = map_edited(&sources, "DatabaseLifecycle", |mut cells| {
            cells[2] = "`PlantedType`".to_owned();
            cells
        });
        expect(
            &first_selection,
            "no `impl DatabaseLifecycle for PlantedType`",
        );

        let wrong_real = map_edited(&sources, "DatabaseOwner", |mut cells| {
            cells[3] = "`RocksDatabaseLifecycle`".to_owned();
            cells
        });
        expect(
            &wrong_real,
            "no `impl DatabaseOwner for RocksDatabaseLifecycle`",
        );
    }

    #[test]
    fn backend_map_rejects_an_unrecorded_implementation_and_a_missing_inherent_method() {
        let sources = live();
        let unrecorded = edited(&sources, "rocks_impl/mod.rs", |text| {
            format!(
                "{text}\nimpl crate::kv::point::ValueGuard for RocksDatabaseOwner {{\n    \
                 fn as_bytes(&self) -> &[u8] {{\n        &[]\n    }}\n}}\n"
            )
        });
        expect(
            &unrecorded,
            "implements `ValueGuard` for `RocksDatabaseOwner`",
        );

        let method = edited(&sources, "rocks_impl/snapshot.rs", |text| {
            text.replace("pub(crate) fn into_txn(", "pub(crate) fn into_txn_gone(")
        });
        expect(&method, "has no inherent method `into_txn`");
    }
}
