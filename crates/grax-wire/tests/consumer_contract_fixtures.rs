//! The `all_cases` consumer mirror (division §3.9; story W6a-1, piece 1a-i): every call shape the
//! consumers apply to `all_cases`, at both of its paths (F1). The other fixture shapes are mirrored
//! by W1's `fixture_descriptor_shapes` and the W2–W5 decode and fold mirrors.

use std::collections::BTreeSet;
use std::path::PathBuf;

use grax_wire::fixtures::FixtureCase;
use syn::visit::{self, Visit};

#[test]
fn all_cases_call_shapes() {
    // grax-testkit/tests/phase5_fixture_discovery.rs:35, the crate-root path.
    let canonical: Vec<FixtureCase> = grax_wire::all_cases();
    // grax-server/tests/phase5_fixture_corpus.rs:40, the module path.
    let by_module: Vec<FixtureCase> = grax_wire::fixtures::all_cases();
    assert_eq!(canonical, by_module);

    // grax-server/tests/phase5_fixture_corpus.rs:106-110: `String == &str`.
    let id = "request.mode_read";
    let found = grax_wire::fixtures::all_cases()
        .into_iter()
        .find(|c| c.id == id)
        .unwrap_or_else(|| panic!("expected a checked-in fixture case with id {id}"));
    assert_eq!(found.path, "request/mode_read.json");

    // grax-testkit/tests/phase5_fixture_discovery.rs:36-47.
    let canonical_ids: BTreeSet<(&str, &str)> = canonical
        .iter()
        .map(|c| (c.id.as_str(), c.path.as_str()))
        .collect();
    assert_eq!(canonical_ids.len(), canonical.len());
    assert!(canonical_ids.contains(&(found.id.as_str(), found.path.as_str())));
}

// ---- coverage guard ---------------------------------------------------------------------------

/// Both paths of the one item: each must appear here in a value position.
const ITEMS: [&str; 2] = ["grax_wire::all_cases", "grax_wire::fixtures::all_cases"];

/// Every path in a value position, as its joined segments. Copied from
/// `tests/consumer_contract_consumer.rs` `ValueNames` (division §3.1 copy rule), changed to record
/// whole paths so that the two spellings of `all_cases` are told apart (division §3.9). `use` trees
/// and type positions are not visited, and `syn` leaves macro bodies unparsed.
#[derive(Default)]
struct ValuePaths(BTreeSet<String>);

impl ValuePaths {
    fn record(&mut self, path: &syn::Path) {
        let segments: Vec<String> = path.segments.iter().map(|s| s.ident.to_string()).collect();
        self.0.insert(segments.join("::"));
    }

    fn of(source: &str) -> BTreeSet<String> {
        let mut paths = ValuePaths::default();
        paths.visit_file(&syn::parse_file(source).expect("parses"));
        paths.0
    }
}

impl<'ast> Visit<'ast> for ValuePaths {
    fn visit_expr_path(&mut self, node: &'ast syn::ExprPath) {
        self.record(&node.path);
        visit::visit_expr_path(self, node);
    }

    fn visit_expr_struct(&mut self, node: &'ast syn::ExprStruct) {
        self.record(&node.path);
        visit::visit_expr_struct(self, node);
    }

    fn visit_pat_struct(&mut self, node: &'ast syn::PatStruct) {
        self.record(&node.path);
        visit::visit_pat_struct(self, node);
    }

    fn visit_pat_tuple_struct(&mut self, node: &'ast syn::PatTupleStruct) {
        self.record(&node.path);
        visit::visit_pat_tuple_struct(self, node);
    }
}

#[test]
fn mirror_names_all_cases_at_both_paths() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/consumer_contract_fixtures.rs");
    let source = std::fs::read_to_string(&path).expect("read this file");
    let found = ValuePaths::of(&source);
    for item in ITEMS {
        assert!(found.contains(item), "{item} is not mirrored");
    }
}

#[test]
fn value_position_collector_self_test() {
    let found = ValuePaths::of(
        "use grax_wire::Imported;\n\
         fn f(_: TypeOnly) -> Result<(), AlsoType> { assert!(InMacro(1)); Ok(()) }\n\
         fn g(o: Outcome) {\n\
             called(1);\n\
             a::b::nested(1);\n\
             let _ = Literal { a: 1 };\n\
             let Tuple(_) = o;\n\
             let _ = Enum::Unit;\n\
         }\n",
    );
    for absent in [
        "Imported",
        "grax_wire::Imported",
        "TypeOnly",
        "AlsoType",
        "InMacro",
        "Outcome",
        "nested",
        "b::nested",
        "Unit",
    ] {
        assert!(!found.contains(absent), "{absent} must not count");
    }
    for present in ["called", "a::b::nested", "Literal", "Tuple", "Enum::Unit"] {
        assert!(found.contains(present), "{present} must count");
    }
}
