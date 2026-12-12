//! Phase R Slice 4, sub-slice 4b, Story 2 (RDB-R-BR05, AC3): executable evidence for the closed
//! production bypass inventory. The sub-slice's own exclusion is explicit that "the audit cannot
//! close on source inspection alone" -- these are structural, re-runnable assertions over the
//! actual source, not a one-time manual read, following the same `include_str!` content-assertion
//! technique already established elsewhere in this crate (`kv/redb.rs`'s
//! `mutation_batch_contract_is_borrowing_static_and_uses_neutral_traversal`).

/// `IndexJobRead`'s own, fully-controlled method surface: the constructor plus the two reads
/// the closed audit found safe (Phase R Slice 5 sub-slice 5e Story 1 removed the earlier third read,
/// `index_definition`, once its sole caller was converted off `IndexJobRead` entirely). Unlike the
/// pre-holistic-review approach of trying to prove *no forbidden call exists anywhere reachable* on
/// a general-purpose `LocalRead` (an unbounded search space defeated in turn by UFCS, comments,
/// aliasing, and helper-function indirection -- see the sub-slice's own Deviation log), this list
/// bounds a small, self-authored `impl` block: verified below to be *exactly* this set, so a future
/// addition to `IndexJobRead` itself cannot silently widen its surface. The actual enforcement that
/// this sole remaining call site cannot read counter data is the Rust type system, not this test --
/// `IndexJobRead` (see its doc comment in `read.rs`) exposes no other method and no way to reach the
/// wrapped `SelectedLocalRead`, so a forbidden call written *any* way (dot-call, UFCS, through a
/// helper, through an alias) is a compile error, not a runtime-detectable pattern.
const INDEX_JOB_READ_METHOD_NAMES: &[&str] = &["new", "index_catalog", "index_job"];

/// The single internal free function that still builds an `IndexJobRead` (RDB-R-BR05's closed
/// production audit) constructs *only* that narrow type -- never `LocalRead` -- and
/// `IndexJobRead`'s own `impl` block in `read.rs` exposes exactly its documented three-item surface
/// (the constructor plus the two permitted reads), with no `Deref`/escape hatch to the wrapped
/// `SelectedLocalRead`. Together these two facts are what make the type-level guarantee actually
/// hold: it is not enough that `IndexJobRead` is narrow today if a call site could still reach
/// around it back to a `LocalRead`, and not enough that call sites use `IndexJobRead` if that
/// type could quietly grow a forbidden method later.
///
/// Was 5 functions/6 sites before Phase R Slice 5 sub-slice 5b Story 7 removed the raw
/// `maintain_prop_index_entry` (whose neutral `batch_maintain_prop_index_entry` counterpart reads
/// job status through the already-neutral `batch_lookup_index_job` instead of constructing
/// `IndexJobRead` at all) -- a reduction of the production inventory, not a widening. Was 4
/// functions/5 sites before Phase R Slice 5 sub-slice 5c Story 4 converted `apply_create_index` to
/// the selected write session, reading `index_definition`/`index_catalog` through the
/// already-neutral `crate::read::index_definition`/`index_catalog` free functions instead of
/// constructing `IndexJobRead` -- again a reduction, not a widening. Was 3 functions/4 sites before
/// Phase R Slice 5 sub-slice 5c Story 6 converted `apply_drop_index` the same way, closing 5c's
/// complete CREATE+DROP inventory -- the two remaining functions/three construction sites
/// (`apply_reclaim_failed_generation` twice, `run_index_job_segment_txn` once) belonged to later
/// sub-slices' own maintenance/backfill scope. Was 2 functions/3 sites (2 raw-backed, 1
/// session-backed) before Phase R Slice 5 sub-slice 5d Story 7 converted `run_index_job_segment_txn`'s
/// own site off the raw transaction, onto the selected write session's `local_read()` product
/// accessor. Phase R Slice 5 sub-slice 5e Story 1 then eliminated `IndexJobRead` from
/// `apply_reclaim_failed_generation` entirely -- mirroring 5c's own `apply_create_index`/
/// `apply_drop_index` precedent -- reading `crate::read::index_catalog`/`index_definition` and
/// `ddl_read_registered_job` directly instead of constructing this type, so the closed inventory
/// now stands at 1 function/1 site, entirely session-backed, and `index_definition` (whose sole
/// caller was `apply_reclaim_failed_generation`) is removed from `IndexJobRead`'s own surface: a
/// further reduction, not a widening.
#[test]
fn internal_index_job_sites_construct_the_type_limited_read_capability() {
    // `IndexJobRead`'s own impl block, derived from the source, must still equal exactly its
    // documented three-item surface -- catches a future addition before it could widen the
    // capability its sole remaining call site holds.
    // `read_rs_index_job_read_method_names` itself asserts there is exactly one impl block
    // mentioning `IndexJobRead` anywhere in the crate and that it is a plain inherent impl (never
    // a trait impl, which would rule out `Deref for IndexJobRead` too) before returning its
    // method names under any visibility modifier -- so this equality is the single check that
    // catches a second impl block, a trait impl, or a differently-visible method all at once.
    assert_eq!(
        INDEX_JOB_READ_METHOD_NAMES
            .iter()
            .map(|s| s.to_string())
            .collect::<std::collections::BTreeSet<_>>(),
        read_rs_index_job_read_method_names(),
        "INDEX_JOB_READ_METHOD_NAMES has drifted from read.rs's actual \
         `impl<'txn> IndexJobRead<'txn>` declarations -- if this is a deliberate widening, it \
         reopens exactly the bypass class this type exists to close by construction; update the \
         list only if the widening is itself audited and safe"
    );

    let source = include_str!("../src/db.rs");
    let enclosing_functions = ["run_index_job_segment_txn"];
    for name in enclosing_functions {
        let body = function_body(source, name);
        assert!(
            body.contains("IndexJobRead::new("),
            "expected `{name}` to construct the type-limited `IndexJobRead` -- if it no longer \
             does, update this inventory rather than deleting the check"
        );
        assert_eq!(
            bare_local_read_new_count(body),
            0,
            "function `{name}` constructs a general-purpose `LocalRead` instead of (or in \
             addition to) the type-limited `IndexJobRead` -- this reopens the counter/data-\
             staleness bypass sub-slice 4b closed; route this read through `IndexJobRead` instead"
        );
    }
    assert!(
        !function_body(source, "apply_reclaim_failed_generation").contains("IndexJobRead::new("),
        "expected `apply_reclaim_failed_generation` to no longer construct `IndexJobRead` at all \
         (Phase R Slice 5 sub-slice 5e Story 1 converted it to read through \
         `crate::read::index_catalog`/`index_definition` and `ddl_read_registered_job` directly) \
         -- if it constructs `IndexJobRead` again, restore it to `enclosing_functions` above \
         instead of silently dropping this assertion"
    );

    // Confirm the count matches the closed inventory exactly (1 function, 1 site:
    // `run_index_job_segment_txn`'s own, entirely session-backed) -- Phase R Slice 5 sub-slice 5e
    // Story 1 eliminated `apply_reclaim_failed_generation`'s two raw-backed sites entirely (it no
    // longer constructs `IndexJobRead` at all), reducing this inventory from 2 functions/3 sites to
    // 1 function/1 site -- the final state for this sub-slice: not a widening, and not a new
    // sole-caller investigation, just the production inventory now describing the reduced surface
    // truthfully. A change to this count is a signal the inventory itself needs re-auditing, not a
    // silent pass.
    let raw_backed_call_sites = source
        .matches("IndexJobRead::new(SelectedLocalRead::new(")
        .count();
    assert_eq!(
        raw_backed_call_sites, 0,
        "expected exactly 0 raw-transaction-backed IndexJobRead::new call sites -- sub-slice 5e \
         Story 1 converted apply_reclaim_failed_generation's own two off IndexJobRead entirely; \
         found {raw_backed_call_sites} -- re-audit sub-slice 4b's closed inventory before changing \
         this number"
    );
    let session_backed_call_sites = source
        .matches("IndexJobRead::new(session.local_read())")
        .count();
    assert_eq!(
        session_backed_call_sites, 1,
        "expected exactly 1 neutral-session-backed IndexJobRead::new call site \
         (run_index_job_segment_txn's own, converted by sub-slice 5d Story 7); found \
         {session_backed_call_sites}"
    );
    assert_eq!(
        raw_backed_call_sites + session_backed_call_sites,
        1,
        "expected exactly 1 total IndexJobRead::new call site (the closed inventory, reduced from \
         3 by sub-slice 5e Story 1's elimination of apply_reclaim_failed_generation's two \
         raw-backed sites)"
    );
    assert_eq!(
        bare_local_read_new_count(source),
        1,
        "expected exactly one bare `LocalRead::new(` call in db.rs -- `WriteTxn::local_read`'s own, \
         which passes explicit guard references; any other call site constructing a \
         general-purpose `LocalRead` directly needs its own audit"
    );
    let local_read_body = function_body(source, "local_read");
    assert!(
        !local_read_body.contains("IndexJobRead::new(")
            && local_read_body.contains("LocalRead::new("),
        "expected `WriteTxn::local_read` to be the one function containing the sole bare \
         `LocalRead::new(` call site counted above"
    );
}

/// The number of word-bounded occurrences of the bare identifier path `LocalRead::new(` in
/// `source` -- i.e. excludes `SelectedLocalRead::new(`, which contains `LocalRead::new(` as a
/// plain substring (the `d` immediately preceding it, from `Selected`, is an identifier
/// character, so it is not a genuine word boundary).
fn bare_local_read_new_count(source: &str) -> usize {
    let needle = "LocalRead::new(";
    source
        .match_indices(needle)
        .filter(|&(pos, _)| {
            pos == 0
                || !matches!(source.as_bytes()[pos - 1], b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_')
        })
        .count()
}

/// One `impl` block anywhere in the crate whose `Self` type resolves (after local type-alias
/// resolution) to `IndexJobRead`: whether it is a trait impl, and the name of every associated
/// item it declares (`fn`, `const`, `type`, a macro invocation, or any future `syn::ImplItem`
/// variant) -- not just `fn`s, so an associated `const` fn-pointer/closure item cannot silently
/// add a callable operation this inventory never enumerates.
struct MatchingImpl {
    file: std::path::PathBuf,
    is_trait_impl: bool,
    item_names: Vec<String>,
}

/// Parses every `.rs` file under `grax-storage/src/` as real Rust syntax (`syn`, not text
/// scanning) and returns every `impl` block whose `Self` type resolves to `IndexJobRead` --
/// resolving through any local `type Alias<..> = IndexJobRead<..>;` declaration first, so an
/// impl written on a type alias (`impl<'txn> Alias<'txn> { ... }`) still attributes its methods
/// to the real type, exactly as `rustc` does. This is what closes the specific evasion a
/// text/header-substring scan (which only recognized a header literally containing the string
/// `IndexJobRead`) could not: `rustc` attaches an alias's inherent impls to the underlying type
/// regardless of what name the impl header spells.
fn syn_based_matching_impls() -> Vec<MatchingImpl> {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_dir = manifest_dir.join("src");
    let mut files = Vec::new();
    collect_rs_files(&src_dir, &mut files);

    let parsed: Vec<(std::path::PathBuf, syn::File)> = files
        .into_iter()
        .map(|file| {
            let content = std::fs::read_to_string(&file)
                .unwrap_or_else(|e| panic!("failed to read {}: {e}", file.display()));
            let ast = syn::parse_file(&content)
                .unwrap_or_else(|e| panic!("failed to parse {} as Rust: {e}", file.display()));
            (file, ast)
        })
        .collect();

    // Pass 1: every local alias in the crate -- `type Alias<..> = Target<..>;` AND
    // `use path::Original as Alias;` (an ordinary, common Rust rename, not just a `type` alias;
    // Rust attaches an alias's inherent impls to the real underlying type either way) -- keyed by
    // *scope* (the file, plus every nested `mod { ... }`/function/method body/block/impl-body
    // chain within it, at any depth, via a full `syn::visit::Visit` traversal, not just
    // module-level items): two unrelated scopes using the same local alias name for different
    // targets must not collide in one flat map (a real bug found by holistic review round 7).
    // Each `(scope, name)` key maps to *every* target ever declared under it, not just the last
    // one written -- two mutually-exclusive `#[cfg]`-gated declarations can legally share a
    // lexical name (holistic review round 10); overwriting silently, rather than keeping every
    // candidate, could hide a real target behind an inactive/irrelevant one processed later.
    let mut alias_target: std::collections::HashMap<(Vec<String>, String), Vec<String>> =
        std::collections::HashMap::new();
    for (file, ast) in &parsed {
        let mut visitor = AliasVisitor {
            scope: vec![file.display().to_string()],
            scope_counter: 0,
            out: &mut alias_target,
        };
        syn::visit::visit_file(&mut visitor, ast);
    }
    // True if `name`, looked up starting at `scope` and walking outward through enclosing scopes
    // (mirroring Rust's own name resolution), could possibly resolve to `IndexJobRead` -- explores
    // *every* candidate target at each hop (not just one), so an unresolved ambiguity (two
    // `#[cfg]`-gated aliases sharing a name) is resolved permissively: if *any* branch reaches
    // `IndexJobRead`, this returns true, which is the conservative direction for a fail-closed
    // security check (a spurious match only adds a redundant, still-correct assertion; a missed
    // one would hide a real widening).
    let resolves_to_index_job_read = |scope: &[String], name: &str| -> bool {
        let name = unraw(name);
        if name == "IndexJobRead" {
            return true;
        }
        let mut seen = std::collections::HashSet::new();
        let mut frontier = vec![(scope.to_vec(), name)];
        while let Some((at_scope, current)) = frontier.pop() {
            if !seen.insert((at_scope.clone(), current.clone())) {
                continue;
            }
            let mut probe = at_scope.clone();
            loop {
                if let Some(targets) = alias_target.get(&(probe.clone(), current.clone())) {
                    for target in targets {
                        if unraw(target) == "IndexJobRead" {
                            return true;
                        }
                        frontier.push((probe.clone(), unraw(target)));
                    }
                }
                if probe.is_empty() {
                    break;
                }
                probe.pop();
            }
        }
        false
    };

    // Pass 2: every impl block anywhere in the crate (at any nesting depth, including inside a
    // function or method body -- Rust permits local `impl` items, closing the specific gap
    // holistic review round 8 demonstrated) whose resolved Self type is `IndexJobRead`, and every
    // unrecognized macro invocation anywhere in the crate -- both item-level (`syn::Item::Macro`)
    // and statement-level (`syn::Stmt::Macro`, e.g. a bare `widen!();` inside a function body,
    // closing the specific gap holistic review round 9 demonstrated) -- since either could, for
    // all `syn` can tell without expanding it, define or widen an `IndexJobRead` impl. `syn` never
    // expands macros, so this fails closed on anything not explicitly vetted rather than silently
    // trusting an opaque invocation.
    let mut matches = Vec::new();
    let mut unrecognized_macros = Vec::new();
    let mut body_violations = Vec::new();
    let mut struct_violations = Vec::new();
    for (file, ast) in &parsed {
        let mut visitor = ImplVisitor {
            file: file.clone(),
            scope: vec![file.display().to_string()],
            scope_counter: 0,
            resolves_to_index_job_read: &resolves_to_index_job_read,
            matches: &mut matches,
            unrecognized_macros: &mut unrecognized_macros,
            body_violations: &mut body_violations,
            struct_violations: &mut struct_violations,
        };
        syn::visit::visit_file(&mut visitor, ast);
    }
    assert!(
        unrecognized_macros.is_empty(),
        "found item- or statement-level macro invocation(s) not on the reviewed allowlist \
         (KNOWN_ITEM_MACRO_INVOCATIONS): {unrecognized_macros:?} -- `syn` cannot expand macros, so \
         an unrecognized invocation could define or widen an `IndexJobRead` impl undetectably; audit \
         the new invocation by hand and add it to the allowlist only once confirmed it defines no \
         impl block reachable by `IndexJobRead` (or any alias of it) -- and note a *local*
         `macro_rules!` definition sharing an allowlisted name (shadowing) is not itself detected;
         see `IndexJobRead`'s doc comment"
    );
    assert!(
        body_violations.is_empty(),
        "IndexJobRead's impl block does not structurally match its exact expected shape \
         (holistic reviews round 12-14: matching only associated-item *names*, only a body's \
         call-target *names*, or auditing only `ImplItem::Fn` items would each miss a different \
         way to widen this type -- an extra call smuggled into `new`, a same-named call whose \
         *argument* was swapped to read a different table, or a same-named associated `const` \
         standing in for a real function; one whole-shape structural comparison closes all \
         three at once): {body_violations:?}"
    );
    assert!(
        struct_violations.is_empty(),
        "IndexJobRead's `inner` field must stay module-private (no `pub`/`pub(crate)`/etc.) -- a \
         visible field would let any caller reach the wrapped SelectedLocalRead directly, \
         bypassing every method on this type: {struct_violations:?}"
    );
    matches
}

/// M9 (O1): the structural fingerprint that replaced the derived `PartialEq` keeps every
/// distinction the whole-impl comparison relies on -- formatting-only changes compare equal; each
/// evasion rounds 12-14 named, plus mutability, receiver, shorthand and visibility flips, does
/// not; and syntax it does not render fails closed.
#[test]
fn syn_shape_equates_formatting_only_variants_and_rejects_each_evasion() {
    let shape = |source: &str| {
        let parsed: syn::ItemImpl = syn::parse_str(source)
            .unwrap_or_else(|error| panic!("variant must parse: {error}\n{source}"));
        impl_items_shape(&parsed.items)
    };
    let variant = |from: &str, to: &str| {
        assert_eq!(
            EXPECTED_IMPL_ITEMS_SRC.matches(from).count(),
            1,
            "variant anchor `{from}` must occur exactly once"
        );
        EXPECTED_IMPL_ITEMS_SRC.replacen(from, to, 1)
    };
    let base = shape(EXPECTED_IMPL_ITEMS_SRC).expect("the expected impl is fingerprinted");

    let reflowed = EXPECTED_IMPL_ITEMS_SRC
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replacen("{ Self", "{ // a comment\n Self", 1);
    assert_eq!(
        shape(&reflowed),
        Ok(base.clone()),
        "whitespace and comments are cosmetic"
    );
    let no_trailing_comma = variant("generation: u32,\n    )", "generation: u32\n    )");
    assert_eq!(
        shape(&no_trailing_comma),
        Ok(base.clone()),
        "separators are cosmetic"
    );

    for (label, from, to) in [
        ("an extra call in new", "Self { inner }", "audit(); Self { inner }"),
        ("a swapped call argument", "CfId::IndexJobs", "CfId::Degree"),
        (
            "an item-kind change",
            "pub(crate) fn index_job(&self, job_id: u32) -> Result<Option<JobRecord>, StorageError> {\n        read_record(&self.inner, CfId::IndexJobs, LogicalValue::U32(job_id))\n    }",
            "pub(crate) const index_job: u32 = 0;",
        ),
        ("a signature change", "job_id: u32", "job_id: u64"),
        ("a &mut self receiver", "fn index_job(&self", "fn index_job(&mut self"),
        ("a by-value receiver", "fn index_job(&self", "fn index_job(self"),
        ("a non-shorthand field", "Self { inner }", "Self { inner: inner }"),
        ("a widened visibility", "pub(crate) fn new", "pub fn new"),
        ("a mutable binding", "job_id: u32", "mut job_id: u32"),
    ] {
        let changed = shape(&variant(from, to)).expect("variant is fingerprinted");
        assert_ne!(changed, base, "{label} must not compare equal");
    }

    assert!(
        shape(&variant("Self { inner }", "async {}; Self { inner }")).is_err(),
        "unrendered syntax must fail closed"
    );
}

/// Macro names this crate is already confirmed (by manual audit) to invoke at item *or statement*
/// level today, none of which define (or could define, for the generic ones) an `impl` block
/// attached to `IndexJobRead` specifically: `proptest!` (from the `proptest` crate) expands to
/// ordinary `#[test] fn` items only; `assert`/`assert_eq`/`assert_ne`/`debug_assert`/`panic` are
/// the standard library's own, never expanding to any item; `assert_not_impl`, `assert_ranges`,
/// and `insert_fixture` are local `macro_rules!` test helpers (`kv/redb.rs`, `kv/
/// ordering_tests.rs`) -- `assert_not_impl!` does expand to two `impl <LocalTrait> for T {}`
/// blocks, but they are for a fresh, macro-local trait and a *generic* `T`, never a concrete
/// `IndexJobRead`, so they can never resolve as a match; the other two expand only to ordinary
/// statements/expressions. A new item- or statement-level invocation of any other macro fails
/// this test until it is manually audited and added here. This matches by *name only* -- see
/// `IndexJobRead`'s doc comment for the local-shadowing caveat this implies.
const KNOWN_ITEM_MACRO_INVOCATIONS: &[&str] = &[
    "proptest",
    "assert",
    "assert_eq",
    "assert_ne",
    "debug_assert",
    "panic",
    "assert_not_impl",
    "assert_ranges",
    "insert_fixture",
];

struct AliasVisitor<'a> {
    scope: Vec<String>,
    /// Assigns each anonymous nested scope (a `{ ... }` block, or the body of an `impl` block)
    /// a distinct, stable segment -- stable in the sense that `AliasVisitor` and `ImplVisitor`
    /// both increment identically-triggered counters in the same, deterministic pre-order
    /// traversal `syn::visit::Visit`'s default dispatch always uses, so the *same* syntactic
    /// block gets the *same* scope path in both passes despite being two separate tree walks.
    scope_counter: usize,
    out: &'a mut std::collections::HashMap<(Vec<String>, String), Vec<String>>,
}

impl<'ast> syn::visit::Visit<'ast> for AliasVisitor<'_> {
    fn visit_item_type(&mut self, node: &'ast syn::ItemType) {
        if let Some(target) = type_final_segment_name(&node.ty) {
            self.out
                .entry((self.scope.clone(), unraw(&node.ident.to_string())))
                .or_default()
                .push(target);
        }
        syn::visit::visit_item_type(self, node);
    }

    fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
        collect_use_renames(&self.scope, &node.tree, self.out);
        syn::visit::visit_item_use(self, node);
    }

    fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
        self.scope.push(node.ident.to_string());
        syn::visit::visit_item_mod(self, node);
        self.scope.pop();
    }

    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        self.scope.push(format!("fn#{}", node.sig.ident));
        syn::visit::visit_item_fn(self, node);
        self.scope.pop();
    }

    fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
        self.scope.push(format!("implfn#{}", node.sig.ident));
        syn::visit::visit_impl_item_fn(self, node);
        self.scope.pop();
    }

    fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
        self.scope_counter += 1;
        self.scope.push(format!("implblock#{}", self.scope_counter));
        syn::visit::visit_item_impl(self, node);
        self.scope.pop();
    }

    fn visit_block(&mut self, node: &'ast syn::Block) {
        self.scope_counter += 1;
        self.scope.push(format!("block#{}", self.scope_counter));
        syn::visit::visit_block(self, node);
        self.scope.pop();
    }
}

/// `use path::Original as Alias;` binds `Alias` to `Original` in the *importing* scope -- an
/// ordinary Rust rename, not a new type; an inherent impl written on `Alias` still attaches to
/// whatever `Original` really is, exactly like a `type` alias. `UseTree::Glob` (`use path::*;`)
/// is intentionally not resolved here -- see `IndexJobRead`'s doc comment.
fn collect_use_renames(
    scope: &[String],
    tree: &syn::UseTree,
    out: &mut std::collections::HashMap<(Vec<String>, String), Vec<String>>,
) {
    match tree {
        syn::UseTree::Path(path) => collect_use_renames(scope, &path.tree, out),
        syn::UseTree::Rename(rename) => {
            out.entry((scope.to_vec(), unraw(&rename.rename.to_string())))
                .or_default()
                .push(rename.ident.to_string());
        }
        syn::UseTree::Group(group) => {
            for inner in &group.items {
                collect_use_renames(scope, inner, out);
            }
        }
        syn::UseTree::Name(_) | syn::UseTree::Glob(_) => {}
    }
}

/// Strips a raw-identifier prefix (`r#`) if present, so e.g. `r#IndexJobRead` and `IndexJobRead`
/// compare equal -- `syn::Ident::to_string()` preserves the `r#` prefix verbatim, and a raw
/// identifier naming the same type is otherwise legal, unremarkable Rust.
fn unraw(name: &str) -> String {
    name.strip_prefix("r#").unwrap_or(name).to_string()
}

/// M9 (O1): a structural fingerprint of `syn` syntax under the workspace's `["full", "visit"]`
/// features, standing in for the `extra-traits` `PartialEq` the audit no longer has. It renders a
/// bracketed pre-order serialization (`Tag(` ... `)`) of every tagged node; identifiers, literal
/// and macro token text, and tuple indices are length-prefixed so free text cannot alias
/// structure; and the token facts `syn::visit` never walks (`&`, `mut`, `ref`, a trailing `;`, a
/// field shorthand's missing `:`, a struct pattern's `..`, qualifiers, delimiters) are read from
/// their node fields. Separators (so trailing commas) and other presence-only punctuation with no
/// semantic effect (a leading `|`, an empty `<>` or `where`, a bound's parentheses) are not
/// rendered. Any syntax kind outside the rendered subset is reported through `unsupported`, and
/// every caller fails closed on it.
struct SynShape {
    out: String,
    unsupported: Option<String>,
}

impl SynShape {
    fn open(&mut self, tag: &str) {
        self.out.push_str(tag);
        self.out.push('(');
    }

    fn close(&mut self) {
        self.out.push(')');
    }

    fn text(&mut self, text: &str) {
        self.out.push_str(&format!("#{}:{text};", text.len()));
    }

    fn flag(&mut self, name: &str, set: bool) {
        if set {
            self.out.push_str(name);
            self.out.push(';');
        }
    }

    fn unsupported(&mut self, kind: &str) {
        self.unsupported.get_or_insert_with(|| kind.to_owned());
    }

    fn delimiter(&mut self, delimiter: &syn::MacroDelimiter) {
        self.out.push_str(match delimiter {
            syn::MacroDelimiter::Paren(_) => "()",
            syn::MacroDelimiter::Brace(_) => "{}",
            syn::MacroDelimiter::Bracket(_) => "[]",
        });
    }

    fn render(walk: impl FnOnce(&mut SynShape)) -> Result<String, String> {
        let mut shape = SynShape {
            out: String::new(),
            unsupported: None,
        };
        walk(&mut shape);
        match shape.unsupported {
            None => Ok(shape.out),
            Some(kind) => Err(kind),
        }
    }
}

fn impl_items_shape(items: &[syn::ImplItem]) -> Result<String, String> {
    SynShape::render(|shape| {
        for item in items {
            syn::visit::Visit::visit_impl_item(shape, item);
        }
    })
}

fn expr_shape(expr: &syn::Expr) -> Result<String, String> {
    SynShape::render(|shape| syn::visit::Visit::visit_expr(shape, expr))
}

impl<'ast> syn::visit::Visit<'ast> for SynShape {
    fn visit_item(&mut self, _: &'ast syn::Item) {
        self.unsupported("a nested item");
    }

    fn visit_impl_item(&mut self, node: &'ast syn::ImplItem) {
        let (tag, default) = match node {
            syn::ImplItem::Const(item) => ("ImplConst", item.defaultness.is_some()),
            syn::ImplItem::Fn(item) => ("ImplFn", item.defaultness.is_some()),
            syn::ImplItem::Type(item) => ("ImplType", item.defaultness.is_some()),
            syn::ImplItem::Macro(item) => ("ImplMacro", item.semi_token.is_some()),
            _ => return self.unsupported("an impl item outside const/fn/type/macro"),
        };
        self.open(tag);
        self.flag("default-or-semi", default);
        syn::visit::visit_impl_item(self, node);
        self.close();
    }

    fn visit_signature(&mut self, node: &'ast syn::Signature) {
        if node.abi.is_some() || node.variadic.is_some() {
            return self.unsupported("a signature with an ABI or variadic");
        }
        self.open("Sig");
        self.flag("const", node.constness.is_some());
        self.flag("async", node.asyncness.is_some());
        self.flag("unsafe", node.unsafety.is_some());
        syn::visit::visit_signature(self, node);
        self.close();
    }

    fn visit_fn_arg(&mut self, node: &'ast syn::FnArg) {
        self.open(match node {
            syn::FnArg::Receiver(_) => "Receiver",
            syn::FnArg::Typed(_) => "Typed",
        });
        syn::visit::visit_fn_arg(self, node);
        self.close();
    }

    fn visit_receiver(&mut self, node: &'ast syn::Receiver) {
        self.flag("&", node.reference.is_some());
        self.flag("mut", node.mutability.is_some());
        self.flag(":", node.colon_token.is_some());
        syn::visit::visit_receiver(self, node);
    }

    fn visit_return_type(&mut self, node: &'ast syn::ReturnType) {
        self.open(match node {
            syn::ReturnType::Default => "NoReturn",
            syn::ReturnType::Type(..) => "Return",
        });
        syn::visit::visit_return_type(self, node);
        self.close();
    }

    fn visit_visibility(&mut self, node: &'ast syn::Visibility) {
        match node {
            syn::Visibility::Public(_) => self.open("Pub"),
            syn::Visibility::Restricted(restricted) => {
                self.open("PubIn");
                self.flag("in", restricted.in_token.is_some());
            }
            syn::Visibility::Inherited => self.open("Private"),
        }
        syn::visit::visit_visibility(self, node);
        self.close();
    }

    fn visit_block(&mut self, node: &'ast syn::Block) {
        self.open("Block");
        syn::visit::visit_block(self, node);
        self.close();
    }

    fn visit_stmt(&mut self, node: &'ast syn::Stmt) {
        match node {
            syn::Stmt::Local(_) => self.open("Let"),
            syn::Stmt::Item(_) => self.open("ItemStmt"),
            syn::Stmt::Expr(_, semi) => {
                self.open("ExprStmt");
                self.flag(";", semi.is_some());
            }
            syn::Stmt::Macro(stmt) => {
                self.open("MacroStmt");
                self.flag(";", stmt.semi_token.is_some());
            }
        }
        syn::visit::visit_stmt(self, node);
        self.close();
    }

    fn visit_local_init(&mut self, node: &'ast syn::LocalInit) {
        self.open("Init");
        syn::visit::visit_local_init(self, node);
        self.close();
    }

    fn visit_expr(&mut self, node: &'ast syn::Expr) {
        let tag = match node {
            syn::Expr::Array(_) => "Array",
            syn::Expr::Assign(_) => "Assign",
            syn::Expr::Await(_) => "Await",
            syn::Expr::Binary(_) => "Binary",
            syn::Expr::Block(_) => "BlockExpr",
            syn::Expr::Break(_) => "Break",
            syn::Expr::Call(_) => "Call",
            syn::Expr::Cast(_) => "Cast",
            syn::Expr::Closure(_) => "Closure",
            syn::Expr::Continue(_) => "Continue",
            syn::Expr::Field(_) => "Field",
            syn::Expr::ForLoop(_) => "For",
            syn::Expr::Group(_) => "Group",
            syn::Expr::If(_) => "If",
            syn::Expr::Index(_) => "Index",
            syn::Expr::Let(_) => "LetExpr",
            syn::Expr::Lit(_) => "Lit",
            syn::Expr::Loop(_) => "Loop",
            syn::Expr::Macro(_) => "MacroExpr",
            syn::Expr::Match(_) => "Match",
            syn::Expr::MethodCall(_) => "MethodCall",
            syn::Expr::Paren(_) => "Paren",
            syn::Expr::Path(_) => "PathExpr",
            syn::Expr::Range(_) => "Range",
            syn::Expr::Reference(_) => "Ref",
            syn::Expr::Repeat(_) => "Repeat",
            syn::Expr::Return(_) => "Return",
            syn::Expr::Struct(_) => "Struct",
            syn::Expr::Try(_) => "Try",
            syn::Expr::Tuple(_) => "Tuple",
            syn::Expr::Unary(_) => "Unary",
            syn::Expr::Unsafe(_) => "Unsafe",
            syn::Expr::While(_) => "While",
            _ => return self.unsupported("an expression outside the fingerprinted subset"),
        };
        self.open(tag);
        match node {
            syn::Expr::Reference(reference) => self.flag("mut", reference.mutability.is_some()),
            syn::Expr::Closure(closure) => {
                self.flag("const", closure.constness.is_some());
                self.flag("static", closure.movability.is_some());
                self.flag("async", closure.asyncness.is_some());
                self.flag("move", closure.capture.is_some());
            }
            syn::Expr::Struct(structure) => self.flag("..", structure.dot2_token.is_some()),
            syn::Expr::MethodCall(call) => self.flag("turbofish", call.turbofish.is_some()),
            _ => {}
        }
        syn::visit::visit_expr(self, node);
        self.close();
    }

    fn visit_field_value(&mut self, node: &'ast syn::FieldValue) {
        self.open("FieldValue");
        self.flag(":", node.colon_token.is_some());
        syn::visit::visit_field_value(self, node);
        self.close();
    }

    fn visit_member(&mut self, node: &'ast syn::Member) {
        match node {
            syn::Member::Named(name) => self.visit_ident(name),
            syn::Member::Unnamed(index) => self.text(&index.index.to_string()),
        }
    }

    fn visit_arm(&mut self, node: &'ast syn::Arm) {
        self.open("Arm");
        syn::visit::visit_arm(self, node);
        self.close();
    }

    fn visit_pat(&mut self, node: &'ast syn::Pat) {
        let tag = match node {
            syn::Pat::Ident(_) => "PatIdent",
            syn::Pat::Lit(_) => "PatLit",
            syn::Pat::Macro(_) => "PatMacro",
            syn::Pat::Or(_) => "PatOr",
            syn::Pat::Paren(_) => "PatParen",
            syn::Pat::Path(_) => "PatPath",
            syn::Pat::Range(_) => "PatRange",
            syn::Pat::Reference(_) => "PatRef",
            syn::Pat::Rest(_) => "PatRest",
            syn::Pat::Slice(_) => "PatSlice",
            syn::Pat::Struct(_) => "PatStruct",
            syn::Pat::Tuple(_) => "PatTuple",
            syn::Pat::TupleStruct(_) => "PatTupleStruct",
            syn::Pat::Type(_) => "PatType",
            syn::Pat::Wild(_) => "PatWild",
            _ => return self.unsupported("a pattern outside the fingerprinted subset"),
        };
        self.open(tag);
        match node {
            syn::Pat::Ident(ident) => {
                self.flag("ref", ident.by_ref.is_some());
                self.flag("mut", ident.mutability.is_some());
            }
            syn::Pat::Reference(reference) => self.flag("mut", reference.mutability.is_some()),
            syn::Pat::Struct(structure) => self.flag("..", structure.rest.is_some()),
            _ => {}
        }
        syn::visit::visit_pat(self, node);
        self.close();
    }

    fn visit_field_pat(&mut self, node: &'ast syn::FieldPat) {
        self.open("FieldPat");
        self.flag(":", node.colon_token.is_some());
        syn::visit::visit_field_pat(self, node);
        self.close();
    }

    fn visit_type(&mut self, node: &'ast syn::Type) {
        let tag = match node {
            syn::Type::Array(_) => "TyArray",
            syn::Type::Group(_) => "TyGroup",
            syn::Type::ImplTrait(_) => "TyImpl",
            syn::Type::Infer(_) => "TyInfer",
            syn::Type::Macro(_) => "TyMacro",
            syn::Type::Never(_) => "TyNever",
            syn::Type::Paren(_) => "TyParen",
            syn::Type::Path(_) => "TyPath",
            syn::Type::Ptr(_) => "TyPtr",
            syn::Type::Reference(_) => "TyRef",
            syn::Type::Slice(_) => "TySlice",
            syn::Type::TraitObject(_) => "TyDyn",
            syn::Type::Tuple(_) => "TyTuple",
            _ => return self.unsupported("a type outside the fingerprinted subset"),
        };
        self.open(tag);
        match node {
            syn::Type::Ptr(pointer) => {
                self.flag("const", pointer.const_token.is_some());
                self.flag("mut", pointer.mutability.is_some());
            }
            syn::Type::Reference(reference) => self.flag("mut", reference.mutability.is_some()),
            syn::Type::TraitObject(object) => self.flag("dyn", object.dyn_token.is_some()),
            _ => {}
        }
        syn::visit::visit_type(self, node);
        self.close();
    }

    fn visit_path(&mut self, node: &'ast syn::Path) {
        self.open("Path");
        self.flag("::", node.leading_colon.is_some());
        syn::visit::visit_path(self, node);
        self.close();
    }

    fn visit_qself(&mut self, node: &'ast syn::QSelf) {
        self.open("QSelf");
        self.text(&node.position.to_string());
        self.flag("as", node.as_token.is_some());
        syn::visit::visit_qself(self, node);
        self.close();
    }

    fn visit_angle_bracketed_generic_arguments(
        &mut self,
        node: &'ast syn::AngleBracketedGenericArguments,
    ) {
        self.open("Generics");
        self.flag("::", node.colon2_token.is_some());
        syn::visit::visit_angle_bracketed_generic_arguments(self, node);
        self.close();
    }

    fn visit_parenthesized_generic_arguments(
        &mut self,
        node: &'ast syn::ParenthesizedGenericArguments,
    ) {
        self.open("FnGenerics");
        syn::visit::visit_parenthesized_generic_arguments(self, node);
        self.close();
    }

    fn visit_generic_argument(&mut self, node: &'ast syn::GenericArgument) {
        self.open(match node {
            syn::GenericArgument::Lifetime(_) => "ArgLifetime",
            syn::GenericArgument::Type(_) => "ArgType",
            syn::GenericArgument::Const(_) => "ArgConst",
            syn::GenericArgument::AssocType(_) => "ArgAssocType",
            syn::GenericArgument::AssocConst(_) => "ArgAssocConst",
            syn::GenericArgument::Constraint(_) => "ArgConstraint",
            _ => return self.unsupported("a generic argument outside the fingerprinted subset"),
        });
        syn::visit::visit_generic_argument(self, node);
        self.close();
    }

    fn visit_generic_param(&mut self, node: &'ast syn::GenericParam) {
        self.open(match node {
            syn::GenericParam::Lifetime(_) => "ParamLifetime",
            syn::GenericParam::Type(_) => "ParamType",
            syn::GenericParam::Const(_) => "ParamConst",
        });
        syn::visit::visit_generic_param(self, node);
        self.close();
    }

    fn visit_type_param_bound(&mut self, node: &'ast syn::TypeParamBound) {
        self.open(match node {
            syn::TypeParamBound::Trait(bound) => {
                if matches!(bound.modifier, syn::TraitBoundModifier::Maybe(_)) {
                    "BoundMaybe"
                } else {
                    "Bound"
                }
            }
            syn::TypeParamBound::Lifetime(_) => "BoundLifetime",
            _ => return self.unsupported("a bound outside the fingerprinted subset"),
        });
        syn::visit::visit_type_param_bound(self, node);
        self.close();
    }

    fn visit_where_predicate(&mut self, node: &'ast syn::WherePredicate) {
        self.open(match node {
            syn::WherePredicate::Lifetime(_) => "WhereLifetime",
            syn::WherePredicate::Type(_) => "WhereType",
            _ => return self.unsupported("a where predicate outside the fingerprinted subset"),
        });
        syn::visit::visit_where_predicate(self, node);
        self.close();
    }

    fn visit_attribute(&mut self, node: &'ast syn::Attribute) {
        self.open(match node.style {
            syn::AttrStyle::Outer => "Attr",
            syn::AttrStyle::Inner(_) => "InnerAttr",
        });
        match &node.meta {
            syn::Meta::Path(path) => self.visit_path(path),
            syn::Meta::List(list) => {
                self.visit_path(&list.path);
                self.delimiter(&list.delimiter);
                self.text(&list.tokens.to_string());
            }
            syn::Meta::NameValue(name_value) => {
                self.visit_path(&name_value.path);
                self.visit_expr(&name_value.value);
            }
        }
        self.close();
    }

    fn visit_macro(&mut self, node: &'ast syn::Macro) {
        self.open("Macro");
        self.visit_path(&node.path);
        self.delimiter(&node.delimiter);
        self.text(&node.tokens.to_string());
        self.close();
    }

    fn visit_lit(&mut self, node: &'ast syn::Lit) {
        let token = match node {
            syn::Lit::Str(lit) => lit.token().to_string(),
            syn::Lit::ByteStr(lit) => lit.token().to_string(),
            syn::Lit::CStr(lit) => lit.token().to_string(),
            syn::Lit::Byte(lit) => lit.token().to_string(),
            syn::Lit::Char(lit) => lit.token().to_string(),
            syn::Lit::Int(lit) => lit.token().to_string(),
            syn::Lit::Float(lit) => lit.token().to_string(),
            syn::Lit::Bool(lit) => lit.value.to_string(),
            _ => return self.unsupported("a literal outside the fingerprinted subset"),
        };
        self.text(&token);
    }

    fn visit_lifetime(&mut self, node: &'ast syn::Lifetime) {
        self.text(&format!("'{}", node.ident));
    }

    fn visit_ident(&mut self, node: &'ast syn::Ident) {
        self.text(&node.to_string());
    }

    fn visit_bin_op(&mut self, node: &'ast syn::BinOp) {
        let operator = match node {
            syn::BinOp::Add(_) => "+",
            syn::BinOp::Sub(_) => "-",
            syn::BinOp::Mul(_) => "*",
            syn::BinOp::Div(_) => "/",
            syn::BinOp::Rem(_) => "%",
            syn::BinOp::And(_) => "&&",
            syn::BinOp::Or(_) => "||",
            syn::BinOp::BitXor(_) => "^",
            syn::BinOp::BitAnd(_) => "&",
            syn::BinOp::BitOr(_) => "|",
            syn::BinOp::Shl(_) => "<<",
            syn::BinOp::Shr(_) => ">>",
            syn::BinOp::Eq(_) => "==",
            syn::BinOp::Lt(_) => "<",
            syn::BinOp::Le(_) => "<=",
            syn::BinOp::Ne(_) => "!=",
            syn::BinOp::Ge(_) => ">=",
            syn::BinOp::Gt(_) => ">",
            syn::BinOp::AddAssign(_) => "+=",
            syn::BinOp::SubAssign(_) => "-=",
            syn::BinOp::MulAssign(_) => "*=",
            syn::BinOp::DivAssign(_) => "/=",
            syn::BinOp::RemAssign(_) => "%=",
            syn::BinOp::BitXorAssign(_) => "^=",
            syn::BinOp::BitAndAssign(_) => "&=",
            syn::BinOp::BitOrAssign(_) => "|=",
            syn::BinOp::ShlAssign(_) => "<<=",
            syn::BinOp::ShrAssign(_) => ">>=",
            _ => return self.unsupported("an operator outside the fingerprinted subset"),
        };
        self.text(operator);
    }

    fn visit_un_op(&mut self, node: &'ast syn::UnOp) {
        let operator = match node {
            syn::UnOp::Deref(_) => "deref",
            syn::UnOp::Not(_) => "!",
            syn::UnOp::Neg(_) => "neg",
            _ => return self.unsupported("a unary operator outside the fingerprinted subset"),
        };
        self.text(operator);
    }

    fn visit_range_limits(&mut self, node: &'ast syn::RangeLimits) {
        self.text(match node {
            syn::RangeLimits::HalfOpen(_) => "..",
            syn::RangeLimits::Closed(_) => "..=",
        });
    }
}

struct ImplVisitor<'a> {
    file: std::path::PathBuf,
    scope: Vec<String>,
    /// See `AliasVisitor::scope_counter` -- must increment on the identical triggers so the same
    /// syntactic block/impl-body gets the same scope path in this pass as in `AliasVisitor`'s.
    scope_counter: usize,
    resolves_to_index_job_read: &'a dyn Fn(&[String], &str) -> bool,
    matches: &'a mut Vec<MatchingImpl>,
    unrecognized_macros: &'a mut Vec<(std::path::PathBuf, String)>,
    /// Holistic review rounds 12-13: matching only the *names* of `IndexJobRead`'s associated
    /// items would miss a method kept under its permitted name but whose *body* was changed --
    /// round 12's example added an extra call; round 13's example swapped a same-named call's
    /// *argument* (`CfId::IndexJobs` -> `CfId::Degree`), which a call-target-*name*-only check
    /// cannot see at all, since the call-name set is identical either way. Records one whole-block
    /// violation when the structural fingerprint (`impl_items_shape`) of the complete item list
    /// found for `IndexJobRead`'s actual impl block does not equal the one parsed from
    /// `EXPECTED_IMPL_ITEMS_SRC`, or uses syntax the fingerprint does not render -- covering item
    /// count, item kind, signature, and body all at once, not a per-method comparison.
    body_violations: &'a mut Vec<String>,
    /// Holistic review round 12: a `pub`/`pub(crate)` `inner` field would let any caller reach
    /// the wrapped `SelectedLocalRead` directly (`some_index_job_read.inner`), bypassing every
    /// method this type exposes -- the associated-item surface check alone cannot see this, since
    /// a struct field is not an associated item of its `impl` block.
    struct_violations: &'a mut Vec<String>,
}

/// `IndexJobRead`'s *entire* expected `impl` body, as literal Rust source text, compared
/// *structurally as one unit* (not method-by-method, which rounds 12-14 each found could still
/// be evaded piecemeal: an extra call hidden in a body a per-method check skipped, an argument
/// swap invisible to a call-name-only comparison, an associated `const` masquerading as a
/// same-named function a `Fn`-only body audit never even inspected) against the real impl
/// block's `items`, via their `SynShape` structural fingerprints (M9: under O1 the workspace's
/// `syn` has no `extra-traits`, so the derived `PartialEq` this once used is unavailable; the
/// fingerprint renders the same distinctions, failing closed on syntax it does not render) --
/// this is the reviewer's own suggested "cleanest bounded implementation": one
/// exact-shape comparison inherently enforces the right *count*, the right *kind* (only `Fn`,
/// never a same-named `const`/`type`), the right *signature*, and the right *body* for every
/// item at once, closing the whole category rather than one instance of it at a time. Wrapped in
/// a throwaway `impl Dummy { ... }` shell purely so `syn::parse_str` has a valid top-level item
/// to parse -- only its `.items` are ever compared; `Dummy`'s own name is irrelevant. Cosmetic
/// formatting/whitespace differences never matter (structural, not textual, comparison), but any
/// material change (a different argument, a swapped call target, an extra/missing/wrong-kind
/// item, anything) does not compare equal. Deliberately does not pin `index_catalog`/
/// `read_record`'s own bodies (the shared free functions these methods call): those are the same
/// primitives `LocalRead`'s own guarded trait impls already rely on (see `lib.rs`), a pre-existing
/// trust boundary this sub-slice's narrow-type redesign does not attempt to re-verify from
/// scratch. Phase R Slice 5 sub-slice 5e Story 1 removed the `index_definition` method from this
/// expected shape (narrowing it from four items to three) once its sole caller,
/// `apply_reclaim_failed_generation`, was converted to read through the already-neutral free
/// function `crate::read::index_definition` directly instead of constructing `IndexJobRead`.
const EXPECTED_IMPL_ITEMS_SRC: &str = "
impl Dummy {
    pub(crate) fn new(inner: SelectedLocalRead<'txn>) -> Self {
        Self { inner }
    }

    pub(crate) fn index_catalog(
        &self,
        index_id: u32,
        generation: u32,
    ) -> Result<Option<CatalogRow>, StorageError> {
        index_catalog(&self.inner, index_id, generation)
    }

    pub(crate) fn index_job(&self, job_id: u32) -> Result<Option<JobRecord>, StorageError> {
        read_record(&self.inner, CfId::IndexJobs, LogicalValue::U32(job_id))
    }
}
";

impl<'ast> syn::visit::Visit<'ast> for ImplVisitor<'_> {
    fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
        if let Some(self_name) = type_final_segment_name(&node.self_ty) {
            if (self.resolves_to_index_job_read)(&self.scope, &self_name) {
                self.matches.push(MatchingImpl {
                    file: self.file.clone(),
                    is_trait_impl: node.trait_.is_some(),
                    item_names: node.items.iter().map(impl_item_name).collect(),
                });
                let expected: syn::ItemImpl = syn::parse_str(EXPECTED_IMPL_ITEMS_SRC)
                    .unwrap_or_else(|e| panic!("failed to parse EXPECTED_IMPL_ITEMS_SRC: {e}"));
                let expected = impl_items_shape(&expected.items).unwrap_or_else(|kind| {
                    panic!("EXPECTED_IMPL_ITEMS_SRC must use only fingerprinted syntax: {kind}")
                });
                let actual = impl_items_shape(&node.items);
                if let Err(kind) = &actual {
                    self.body_violations.push(format!(
                        "IndexJobRead's impl block in {} uses syntax the structural fingerprint \
                         does not render ({kind}), so it cannot match its exact expected shape",
                        self.file.display()
                    ));
                } else if actual.as_ref() != Ok(&expected) {
                    self.body_violations.push(
                        "IndexJobRead's impl block does not structurally match its exact \
                         expected shape (wrong item count, wrong item kind, wrong signature, or \
                         wrong body for at least one item)"
                            .to_string(),
                    );
                }
            }
        }
        self.scope_counter += 1;
        self.scope.push(format!("implblock#{}", self.scope_counter));
        syn::visit::visit_item_impl(self, node);
        self.scope.pop();
    }

    fn visit_item_struct(&mut self, node: &'ast syn::ItemStruct) {
        if (self.resolves_to_index_job_read)(&self.scope, &unraw(&node.ident.to_string())) {
            for field in &node.fields {
                if !matches!(field.vis, syn::Visibility::Inherited) {
                    let vis = match &field.vis {
                        syn::Visibility::Public(_) => "pub".to_string(),
                        syn::Visibility::Restricted(r) => {
                            let path = r
                                .path
                                .segments
                                .iter()
                                .map(|s| s.ident.to_string())
                                .collect::<Vec<_>>()
                                .join("::");
                            format!("pub({path})")
                        }
                        syn::Visibility::Inherited => unreachable!(),
                    };
                    self.struct_violations.push(format!(
                        "field `{}` on IndexJobRead has visibility {vis}, expected fully private",
                        field
                            .ident
                            .as_ref()
                            .map(|i| i.to_string())
                            .unwrap_or_default(),
                    ));
                }
            }
        }
        syn::visit::visit_item_struct(self, node);
    }

    fn visit_item_macro(&mut self, node: &'ast syn::ItemMacro) {
        if node.ident.is_none() {
            if let Some(name) = node.mac.path.segments.last().map(|s| s.ident.to_string()) {
                if !KNOWN_ITEM_MACRO_INVOCATIONS.contains(&name.as_str()) {
                    self.unrecognized_macros.push((self.file.clone(), name));
                }
            }
        }
        syn::visit::visit_item_macro(self, node);
    }

    /// A bare macro invocation *statement* inside a block (`widen!();`) is a different AST node
    /// from an item-level invocation (`syn::Stmt::Macro`, not `syn::Item::Macro`) -- `syn` never
    /// represents a `macro_rules!` *definition* this way (that is always `Stmt::Item(Item::Macro
    /// { ident: Some(_), .. })`), so every `StmtMacro` reaching here is unambiguously an
    /// invocation, with no `ident`-based definition/invocation distinction needed.
    fn visit_stmt_macro(&mut self, node: &'ast syn::StmtMacro) {
        if let Some(name) = node.mac.path.segments.last().map(|s| s.ident.to_string()) {
            if !KNOWN_ITEM_MACRO_INVOCATIONS.contains(&name.as_str()) {
                self.unrecognized_macros.push((self.file.clone(), name));
            }
        }
        syn::visit::visit_stmt_macro(self, node);
    }

    fn visit_block(&mut self, node: &'ast syn::Block) {
        self.scope_counter += 1;
        self.scope.push(format!("block#{}", self.scope_counter));
        syn::visit::visit_block(self, node);
        self.scope.pop();
    }

    fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
        self.scope.push(node.ident.to_string());
        syn::visit::visit_item_mod(self, node);
        self.scope.pop();
    }

    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        self.scope.push(format!("fn#{}", node.sig.ident));
        syn::visit::visit_item_fn(self, node);
        self.scope.pop();
    }

    fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
        self.scope.push(format!("implfn#{}", node.sig.ident));
        syn::visit::visit_impl_item_fn(self, node);
        self.scope.pop();
    }
}

/// The name of a type's final path segment, unwrapping any `(Parens)`/`Group` nesting first (e.g.
/// `impl<'txn> (IndexJobRead<'txn>) { ... }` is legal Rust and must resolve the same as without
/// the parens), and normalized via `unraw` (`impl<'txn> r#IndexJobRead<'txn>` is equally legal).
fn type_final_segment_name(ty: &syn::Type) -> Option<String> {
    match ty {
        syn::Type::Path(type_path) => type_path
            .path
            .segments
            .last()
            .map(|s| unraw(&s.ident.to_string())),
        syn::Type::Paren(inner) => type_final_segment_name(&inner.elem),
        syn::Type::Group(inner) => type_final_segment_name(&inner.elem),
        _ => None,
    }
}

/// The name of one associated item, for every `syn::ImplItem` variant -- including a fallback for
/// any future/unrecognized variant (`syn::ImplItem` is non-exhaustive), which is intentionally
/// named so it can never coincide with a real identifier and therefore always fails the exact-set
/// equality check below rather than being silently skipped.
fn impl_item_name(item: &syn::ImplItem) -> String {
    match item {
        syn::ImplItem::Const(c) => c.ident.to_string(),
        syn::ImplItem::Fn(f) => f.sig.ident.to_string(),
        syn::ImplItem::Type(t) => t.ident.to_string(),
        syn::ImplItem::Macro(_) => "<macro invocation: unbounded, forbidden>".to_string(),
        _ => "<unrecognized associated item: forbidden>".to_string(),
    }
}

/// `IndexJobRead`'s real associated-item surface (constructor plus reads), resolved via `syn`
/// rather than text scanning: asserts there is exactly one impl block whose `Self` type resolves
/// to `IndexJobRead` anywhere in the crate (after alias resolution), that it is a plain inherent
/// impl (never a trait impl), and returns the name of every associated item it declares under any
/// visibility modifier and any `syn::ImplItem` kind.
fn read_rs_index_job_read_method_names() -> std::collections::BTreeSet<String> {
    let matches = syn_based_matching_impls();
    assert_eq!(
        matches.len(),
        1,
        "expected exactly one `impl` block whose Self type resolves to `IndexJobRead` anywhere \
         in the grax-storage crate (after local type-alias resolution); found {}: {:?} -- a \
         second block (inherent, trait, or written on a type alias) would silently widen this \
         type's method surface",
        matches.len(),
        matches
            .iter()
            .map(|m| m.file.display().to_string())
            .collect::<Vec<_>>()
    );
    let m = &matches[0];
    assert!(
        !m.is_trait_impl,
        "IndexJobRead's sole impl block must be a plain inherent impl, never a trait impl \
         (`impl SomeTrait for IndexJobRead`) -- found in {}",
        m.file.display()
    );
    m.item_names.iter().cloned().collect()
}

/// Blanks out `//` line comments and non-nested `/* ... */` block comments with spaces (preserving
/// line structure), leaving double-quoted string-literal contents untouched (so a comment marker
/// inside a string literal, e.g. `"// not a comment"`, is not stripped) -- run before
/// `collapse_call_whitespace` so a definition deliberately split by a comment (e.g.
/// `fn create_index/* x */(`) cannot evade the DDL-entry-point scan below.
/// Does not handle raw strings or nested block comments, which do not occur in the file this is
/// used against (the same limitation `matching_brace_end` below already documents).
fn strip_comments(source: &str) -> String {
    let chars: Vec<char> = source.chars().collect();
    let mut out = String::with_capacity(source.len());
    let mut i = 0;
    let mut in_string = false;
    let mut escaped = false;
    while i < chars.len() {
        let c = chars[i];
        if in_string {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if c == '"' {
            in_string = true;
            out.push(c);
            i += 1;
            continue;
        }
        if c == '/' && chars.get(i + 1) == Some(&'/') {
            while i < chars.len() && chars[i] != '\n' {
                out.push(' ');
                i += 1;
            }
            continue;
        }
        if c == '/' && chars.get(i + 1) == Some(&'*') {
            out.push(' ');
            out.push(' ');
            i += 2;
            while i < chars.len() && !(chars[i] == '*' && chars.get(i + 1) == Some(&'/')) {
                out.push(if chars[i] == '\n' { '\n' } else { ' ' });
                i += 1;
            }
            if i < chars.len() {
                out.push(' ');
                out.push(' ');
                i += 2;
            }
            continue;
        }
        out.push(c);
        i += 1;
    }
    out
}

/// `create_index`/`drop_index` and their `_named`/`_registered` convenience wrappers must stay
/// `Database`-level auto-commit methods, never exposed as a capturable `WriteTxn` method a caller
/// could reentrant-capture the way `WriteTxn::local_read`'s own doc comment describes for
/// `LocalRead`. This is the structural fact that makes `apply_create_index`/`apply_drop_index`
/// unreachable from an active `ingest()` interval at all.
#[test]
fn index_ddl_entry_points_remain_database_level_auto_commit_only() {
    // Same comment-stripping/whitespace-collapsing preprocessing as the inventory test above, so
    // a comment or extra whitespace between a name and its `(` cannot evade this exact-text check
    // either.
    let source = strip_comments(include_str!("../src/db.rs"));
    let source = collapse_call_whitespace(&source);
    let source = source.as_str();
    let database_impl_start = source
        .find("impl Database {")
        .expect("expected an `impl Database { ... }` block to exist");
    let writetxn_impl_start = source
        .find("impl<'db> WriteTxn<'db> {")
        .expect("expected an `impl<'db> WriteTxn<'db> { ... }` block to exist");
    assert!(
        database_impl_start < writetxn_impl_start,
        "expected `impl Database` to appear before `impl<'db> WriteTxn<'db>` in this file"
    );

    for needle in [
        "fn create_index(",
        "fn drop_index(",
        "fn create_index_named(",
        "fn drop_index_registered(",
    ] {
        let count = source.matches(needle).count();
        assert_eq!(
            count, 1,
            "expected exactly one `{needle}` definition (the `Database` auto-commit method); \
             found {count} -- a second definition may have added a capturable `WriteTxn` \
             equivalent that would need this sub-slice's guard"
        );
        let pos = source.find(needle).unwrap();
        assert!(
            database_impl_start < pos && pos < writetxn_impl_start,
            "`{needle}` must be defined strictly between `impl Database {{` and \
             `impl<'db> WriteTxn<'db> {{` -- i.e. actually within `impl Database`'s auto-commit \
             surface, not merely somewhere before the `WriteTxn` impl starts"
        );
    }
}

const SLICE8_NAMING_CHECKER_PATH: &str =
    "crates/grax-storage/tests/phase_r_slice4b_closed_inventory.rs";
const SLICE8_NAMING_INVENTORY_PATH: &str =
    "crates/grax-storage/tests/fixtures/phase_r_slice8_naming_inventory.tsv";
const SLICE8_NON_TEXT_SUFFIXES: &[&str] = &[".pb"];

/// Read the real tracked workspace surface. Read errors and newly introduced non-UTF-8 files fail
/// closed unless the path is explicitly classified above; no `filter_map` can silently shrink the
/// population. The checker source and inventory artifact are read but excluded from occurrence
/// derivation below, so neither can witness its own rows.
fn tracked_workspace_text() -> Vec<(String, String)> {
    let workspace = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("grax-storage must live under <workspace>/crates");
    let output = std::process::Command::new("git")
        .args([
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
        ])
        .current_dir(workspace)
        .output()
        .expect("git ls-files must run for the root-gated naming inventory");
    assert!(
        output.status.success(),
        "git ls-files failed for the root-gated naming inventory: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|raw| !raw.is_empty())
        .map(|raw| {
            let relative = std::str::from_utf8(raw)
                .expect("git emitted a non-UTF-8 tracked path")
                .to_owned();
            let bytes = std::fs::read(workspace.join(&relative)).unwrap_or_else(|error| {
                panic!("failed to read tracked path `{relative}`: {error}")
            });
            let text = match String::from_utf8(bytes) {
                Ok(text) => text,
                Err(error) => {
                    assert!(
                        SLICE8_NON_TEXT_SUFFIXES
                            .iter()
                            .any(|suffix| relative.ends_with(suffix)),
                        "unclassified non-UTF-8 tracked path `{relative}`: {error}"
                    );
                    String::new()
                }
            };
            (relative, text)
        })
        .collect()
}

/// Extract every ASCII identifier containing `redb`, case-insensitively. A bare `redb` immediately
/// following `.` is represented as the structured path spelling `.redb`, so path convention work
/// cannot be conflated with an ordinary prose/identifier occurrence.
fn slice8_redb_spellings(line: &str) -> Vec<String> {
    let bytes = line.as_bytes();
    let mut spellings = Vec::new();
    let mut cursor = 0;
    while cursor < bytes.len() {
        if bytes[cursor].is_ascii_alphanumeric() || bytes[cursor] == b'_' {
            let start = cursor;
            cursor += 1;
            while cursor < bytes.len()
                && (bytes[cursor].is_ascii_alphanumeric() || bytes[cursor] == b'_')
            {
                cursor += 1;
            }
            let spelling = &line[start..cursor];
            if spelling.contains("redb") || spelling.contains("Redb") || spelling.contains("REDB") {
                if spelling.eq_ignore_ascii_case("redb") && start > 0 && bytes[start - 1] == b'.' {
                    spellings.push(".redb".to_owned());
                } else {
                    spellings.push(spelling.to_owned());
                }
            }
        } else {
            cursor += 1;
        }
    }
    spellings
}

const IMDB_FINDINGS_PATH: &str = "docs/imdb-benchmark-findings.md";
const NEO4J_COMPARISON_PATH: &str = "docs/neo4j-comparison-findings.md";
const GOVERNED_CLAIM_SURFACE_PATH: &str = "bench/claim-surface-inventory.json";
const IMDB_FINDINGS_SELECTED_ENGINE_LINES: &[&str] = &[
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
];

/// Phase R Slice 8h6-C1: every engine-naming line of the IMDb findings, in file order.
///
/// Equality against this list fixes membership *and* multiplicity, so a removed retention, a
/// duplicated one, and a newly introduced occurrence all fail. It is the 24 retained `redb`
/// lines plus the one `history`-classed `imdb_incremental_redb420` line, which the story does
/// not own and must not disturb.
const IMDB_FINDINGS_ENGINE_LINES: &[&str] = &[
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "redacted",
];

/// Phase R Slice 8h6-C2: the five retained Neo4j-comparison lines whose subject is redb
/// itself.
///
/// Unlike the IMDb findings, this file carries no second engine spelling, so the retained set
/// and the complete engine-line set coincide. One constant therefore serves both the
/// classifier rule and the whole-ordered assertion; a sixth occurrence of any kind breaks
/// both at once.
const NEO4J_COMPARISON_SELECTED_ENGINE_LINES: &[&str] = &[
    "redacted",
    "redacted",
    "redacted",
    "redacted",
    "`OUT_ADJ`/`IN_ADJ` redb",
];

/// Phase R Slice 8h6 Story 1, division pin 13: the sentence the 8h6 text-only rule rewrote in the
/// governed record for `docs/imdb-benchmark-findings.md:514` (then key `d394bb2f…a1b954`).
///
/// 8h6 had to leave that record's hash, offsets, and key stale, because repairing the G8-7 claim
/// drift was outside its authority; its complete-record pin proved nothing else moved. That drift
/// is now repaired: the snapshot is regenerated from the live sweep, and the neutral sentence
/// carries no status trigger, so it yields no standing record at all. This fragment pins that the
/// regenerated snapshot holds no record for it -- stale or otherwise.
const IMDB_GOVERNED_RECORD: &[&str] = &[
    "Known blocker at the time of ranking: the reusable mutation batch borrows the selected write",
];

/// Phase R Slice 8h6 Story 2, division pin 6: the complete governed discovery record for the
/// neutralized `docs/neo4j-comparison-findings.md` sentence (line 390 when 8h6 pinned it with its
/// stale fields preserved). Since the claim-governance reconciliation regenerated the snapshot from
/// the live sweep, this pins the complete, self-consistent record for the same neutral sentence.
const NEO4J_GOVERNED_RECORD: &[&str] = &[
    "      {",
    "        \"candidate_sentence\": \"The selected embedded store is itself pinned by a locked ADR (P0B) for this workspace regardless, so this option is noted for completeness rather than as something available without first reopening that ADR.\",",
    "        \"key\": \"4f18c6d2fcc66ec2b584c18416b8ebce31cfe90fb3deba15a19efa8b84fbdaeb\",",
    "        \"line\": 413,",
    "        \"path\": \"docs/neo4j-comparison-findings.md\",",
    "        \"route\": \"review_required\",",
    "        \"sentence_end\": 29184,",
    "        \"sentence_ordinal\": 1,",
    "        \"sentence_sha256\": \"034279b5d6eab54ff87c5dff75b09aef791b14afa2dbb9a1c572a22f18886d7e\",",
    "        \"sentence_start\": 28976,",
    "        \"tier1\": \"prose\",",
    "        \"triggers\": [",
    "          \"status:available\"",
    "        ]",
    "      },",
];

/// The recorded text of one tracked workspace file, for assertions that must pin a file too large
/// to embed with `include_str!` -- the governed claim-evidence snapshot is 43 MB.
fn tracked_source<'a>(tracked: &'a [(String, String)], path: &str) -> &'a str {
    tracked
        .iter()
        .find(|(candidate, _)| candidate == path)
        .map(|(_, text)| text.as_str())
        .unwrap_or_else(|| panic!("{path} must be a tracked workspace file"))
}

const SPEC_INDEX_PATH: &str = "spec/README.md";
const DURABILITY_SPEC_PATH: &str = "spec/durability.md";
const PERF_CONTRACT_PATH: &str = "spec/perf-contract.md";

/// Phase R Slice 8h6-C3: the 13 retained durability-specification lines (15 occurrences) whose
/// subject is redb itself -- its storage model and version pin, its latched I/O-failure surface,
/// its `Immediate` and per-transaction repair settings, its copy-on-write amplification, its
/// measured post-`compact()` residual, and its open-time corruption checks.
///
/// The ENOSPC and `compact()` sentences were false against the pinned 4.2.0 sources and were
/// corrected in place before they were retained.
const DURABILITY_SPEC_SELECTED_ENGINE_LINES: &[&str] = &[
    "- **redb 4.x** — pure-Rust embedded, ACID, MVCC (single writer / many snapshot readers), **COW",
    "in redb 0.14.0 as unsound). The performance model is **cache-hit vs. file-read syscall**, not",
    "- **Pin the exact redb version** and define an **upgrade policy**. The redb *file-format* upgrade",
    "- **Known redb-inherited edge (the failure is handle-wide, not transaction-local):** a failed data",
    "write, `sync`, or `set_len`/file-growth call is returned by redb 4.2.0 as an `Err` — there is no",
    "panic path. redb then latches the I/O failure and, if a commit was in flight, discards its",
    "in-memory allocator state, so every later file access on the handle fails until reopen (redb's",
    "own error text says to close and re-open the database). **Consistency still holds** (redb's",
    "device** durability is **inherited from redb `Immediate`** (we do not hand-roll a WAL and do not",
    "redb 4.2.0 `set_quick_repair(true)` / `set_two_phase_commit(true)` are **per-`WriteTransaction`**",
    "**not** a promise about redb's physical COW amplification), and **`max_detach_relationships`**",
    "- **Measured redb trait (P1 `space_amp` gate):** after redb's in-place `compact()`, the file was",
    "Corruption detection is delegated to redb's open-time checks; Grax additionally exposes **file-growth",
];

/// Phase R Slice 8h6-C4: the five retained performance-contract lines -- measured redb layout
/// and file amplification, its non-mmap buffered I/O, its internal-only page invalidation, and
/// the snapshot adjacency cursor. The file-amplification row was corrected in agreement with
/// the durability specification before it was retained.
const PERF_CONTRACT_SELECTED_ENGINE_LINES: &[&str] = &[
    "| **Layout** amplification (redb-stored / logical) | **≤ 3× — MET (~1.06× measured, P1 `space_amp` gate)**; this is the metric that measures the B+E layout (E adds ~18–32% of logical — the space-for-`edges_between`-speed trade) |",
    "| On-disk **file** amplification | reported, **not** a layout figure: measured ~4× after in-place `compact()` (P1 `space_amp` gate) — residual redb free-page/region slack that compaction did not reclaim in that run, **not** evidence that `compact()` never returns slack; the reclaim path is ADR-063's offline copy-to-a-fresh-file — **whether that reclaims to ~framing is a P7 lifecycle-gate measurement** (deciding whether the deployed footprint is ~1.06× or ~4× at scale) |",
    "\"in-RAM vs larger-than-RAM\" (redb isn't mmap, ADR-055). Cold-cache numbers are reported separately.",
    "rather than pretending it can evict individual redb pages.",
    "redb cursor, and on the **write-transaction** backing it is the transaction-local streaming",
];

/// Phase R Slice 8h6 Story 3, division pin 9: the complete governed discovery record for
/// `spec/README.md:13`, regenerated from the live sweep for the same reason as
/// [`NEO4J_GOVERNED_RECORD`].
const SPEC_INDEX_GOVERNED_RECORD: &[&str] = &[
    "      {",
    "        \"candidate_sentence\": \"| [durability.md](durability.md) | storage model, `Immediate` durability, recovery mode, ACID (declared model), lifecycle (backup/compaction/migration), ownership, admission, bounded writes, provisional constants | P1, P3, P5, P7 |\",",
    "        \"key\": \"fc601eb3ae4f8a1c47e80ec6f9f3683ab4e73b464ac1c867a5ed1f9b63166dd7\",",
    "        \"line\": 13,",
    "        \"path\": \"spec/README.md\",",
    "        \"route\": \"review_required\",",
    "        \"sentence_end\": 1382,",
    "        \"sentence_ordinal\": 1,",
    "        \"sentence_sha256\": \"a646d9d64b72495929bc2b32931db8fdc279ff13c573cbd070ca8a9ce1d59dc9\",",
    "        \"sentence_start\": 1151,",
    "        \"tier1\": \"prose\",",
    "        \"triggers\": [",
    "          \"status:admission\"",
    "        ]",
    "      },",
];

const VALUE_SEMANTICS_PATH: &str = "spec/value-semantics.md";

/// Give one mechanically-derived occurrence exactly one owner/class. Specific product/schema
/// families precede the 8h product-facing vocabulary catchment. The checked TSV below pins the
/// complete `(path, spelling, class, count)` multiset, so a new spelling cannot silently enter 8h:
/// it changes the derived set and fails until reviewed and recorded.
/// Phase R Slice 8i-C3: every surviving live `.redb` literal, by exact path and trimmed line. The
/// adjacency microbenchmark writes a raw redb database; the lifecycle proof supplies a legacy-suffix
/// path whose suffix Grax does not interpret. Any other live `.redb` fails closed.
const SLICE8I_EXACT_DOT_REDB_CASES: [(&str, &str, &str); 2] = [
    (
        "bench/graxbench/src/bin/adjacency-key-ceiling.rs",
        "\"adj-key-ceiling-{}-{name}.redb\",",
        "raw-diagnostic",
    ),
    (
        "crates/grax-storage/tests/phase_r_slice7a_lifecycle.rs",
        "let path = parent.join(\"existing-database.redb\");",
        "caller-supplied-path",
    ),
];

/// Phase R Slice 8j-C1: every surviving live RD-014 one-release legacy result key, by exact path,
/// trimmed line, and spelling -- the emitters' dual names, the evidence tests' alias constants, and
/// the two governed readers' alias tables. Any other live occurrence fails closed.
const SLICE8J_GOVERNED_COMPAT_CASES: [(&str, &str, &str); 15] = [
    (
        "bench/graxbench/src/bin/db-space.rs",
        "\"redb_stored_bytes\": stored,",
        "redb_stored_bytes",
    ),
    (
        "bench/graxbench/src/bin/db-space.rs",
        "\"redb_stored_bytes\": stored_per_edge,",
        "redb_stored_bytes",
    ),
    (
        "bench/graxbench/src/bin/grax-edge-ceiling.rs",
        "\"memory\": {\"ceiling_mib\": ceiling_mib, \"store_cache_mib\": cache_mib, \"redb_cache_mib\": cache_mib},",
        "redb_cache_mib",
    ),
    (
        "bench/graxbench/src/bin/grax-load.rs",
        "\"memory\": {\"ceiling_mib\": budget.ceiling_mib, \"store_cache_mib\": budget.cache_mib, \"redb_cache_mib\": budget.cache_mib},",
        "redb_cache_mib",
    ),
    (
        "bench/graxbench/src/bin/grax-load.rs",
        "\"redb_stored_bytes\": stored,",
        "redb_stored_bytes",
    ),
    (
        "bench/graxbench/src/bin/grax-read.rs",
        "\"memory\": {\"ceiling_mib\": ceiling_mib, \"store_cache_mib\": cache_mib, \"redb_cache_mib\": cache_mib},",
        "redb_cache_mib",
    ),
    (
        "bench/graxbench/src/bin/imdb-incremental-unwind.rs",
        "\"memory\": {\"ceiling_mib\": ceiling_mib, \"store_cache_mib\": cache_mib, \"redb_cache_mib\": cache_mib},",
        "redb_cache_mib",
    ),
    (
        "bench/graxbench/src/bin/imdb-incremental.rs",
        "\"memory\": {\"ceiling_mib\": ceiling_mib, \"store_cache_mib\": cache_mib, \"redb_cache_mib\": cache_mib},",
        "redb_cache_mib",
    ),
    (
        "bench/graxbench/src/bin/imdb-read.rs",
        "\"memory\": {\"ceiling_mib\": ceiling_mib, \"store_cache_mib\": cache_mib, \"redb_cache_mib\": cache_mib},",
        "redb_cache_mib",
    ),
    (
        "bench/graxbench/tests/phase_r_slice7b_incremental_lifecycle.rs",
        "const LEGACY_LOGICAL_KEY: &str = \"redb_stored_bytes\";",
        "redb_stored_bytes",
    ),
    (
        "bench/graxbench/tests/phase_r_slice7c_benchmark_measurements.rs",
        "const LEGACY_LOGICAL_KEY: &str = \"redb_stored_bytes\";",
        "redb_stored_bytes",
    ),
    (
        "bench/graxbench/tests/phase_r_slice7c_benchmark_measurements.rs",
        "const LEGACY_CACHE_KEY: &str = \"redb_cache_mib\";",
        "redb_cache_mib",
    ),
    (
        "bench/py/assemble_report_artifact.py",
        "\"store_logical_bytes\": \"redb_stored_bytes\",",
        "redb_stored_bytes",
    ),
    (
        "bench/py/r16_package.py",
        "RESULT_FIELD_ALIASES = ((\"store_logical_bytes\", \"redb_stored_bytes\"),",
        "redb_stored_bytes",
    ),
    (
        "bench/py/r16_package.py",
        "MEMORY_CACHE_ALIAS = (\"store_cache_mib\", \"redb_cache_mib\")",
        "redb_cache_mib",
    ),
];

/// Phase R Slice 8k-C1: every surviving live governed one-release legacy key of the performance-
/// evidence metadata -- the producer's and the independent root reader's serde aliases, and one
/// focused compatibility-test constant beside each. Any other live occurrence fails closed.
const SLICE8K_GOVERNED_COMPAT_CASES: [(&str, &str, &str); 4] = [
    (
        "crates/grax-server/benches/phase5_protocol/metadata.rs",
        "#[serde(alias = \"redb_cache_bytes\")]",
        "redb_cache_bytes",
    ),
    (
        "crates/grax-server/tests/phase5_protocol.rs",
        "const LEGACY_CACHE_KEY: &str = \"redb_cache_bytes\";",
        "redb_cache_bytes",
    ),
    (
        "xtask/src/perf_gate/evidence.rs",
        "#[serde(alias = \"redb_cache_bytes\")]",
        "redb_cache_bytes",
    ),
    (
        "xtask/src/perf_gate/evidence.rs",
        "const LEGACY_CACHE_KEY: &str = \"redb_cache_bytes\";",
        "redb_cache_bytes",
    ),
];

/// Phase R Slice 8j: the governed one-release legacy result names that carry no engine spelling --
/// the two readers' physical-byte alias entries and the report's two legacy metric IDs -- by path,
/// exact token, and occurrence count.
const SLICE8J_GOVERNED_NON_REDB_ALIASES: [(&str, &str, usize); 4] = [
    (
        "bench/py/assemble_report_artifact.py",
        "store_file_bytes",
        1,
    ),
    ("bench/py/r16_package.py", "store_file_bytes", 1),
    ("bench/py/report_artifact.py", "storage.grax.file_bytes", 1),
    ("bench/py/report_artifact.py", "storage.grax.live_bytes", 1),
];

/// The Slice 8 compatibility removal trigger for RD-014's one-release interval. It stays `None` until
/// the first released Grax version that contains the Slice 8 canonical benchmark names, which is
/// then recorded here; before the next release the complete governed compatibility inventory is
/// removed together -- legacy emission, reader aliases, report-ID aliases, compatibility fixtures,
/// and all four governed sets. Stated assumption: the workspace package version, which this
/// crate inherits, is Grax's release identity.
const SLICE8_COMPAT_FIRST_RELEASE: Option<&str> = None;

/// Phase R Slice 8k-C1: the complete live compatibility-mechanism population the removal trigger
/// governs -- the two serde ingress aliases and the four governed Python alias tables.
const SLICE8_GOVERNED_COMPAT_MECHANISMS: [&str; 6] = [
    "bench/py/assemble_report_artifact.py: python table L2_FIELD_ALIASES",
    "bench/py/r16_package.py: python table MEMORY_CACHE_ALIAS",
    "bench/py/r16_package.py: python table RESULT_FIELD_ALIASES",
    "bench/py/report_artifact.py: python table LEGACY_SUPPLEMENTAL_FACTS",
    "crates/grax-server/benches/phase5_protocol/metadata.rs: serde alias \"redb_cache_bytes\"",
    "xtask/src/perf_gate/evidence.rs: serde alias \"redb_cache_bytes\"",
];

/// The reviewed pre-existing serde decoder shapes that could, in principle, accept a second input
/// form without an `alias`, with multiplicity: the record codec's borrowed/length-checked decoders,
/// the wire crate's hand-validated DTOs and plan document, the documented `default` readers that
/// let older wire and coverage payloads omit later fields, and one diff-report `flatten`. None is a Slice 8 /
/// RD-014 governed benchmark-name compatibility path; a new one anywhere in live Grax source fails
/// the mechanism inventory.
const SLICE8_REVIEWED_SERDE_DECODERS: [&str; 32] = [
    "bench/graxbench/tests/phase6b_diff.rs: serde flatten",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for BorrowedKey",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for BytesLen",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeBool",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeF64",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeI64",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for EdgeExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for LabelsExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ListExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for NodeExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for PropsExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for StrLen",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ValueExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ValueMapExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for VariantIdx",
    "crates/grax-wire/src/cell.rs: hand-written Deserialize for RawJson",
    "crates/grax-wire/src/cell.rs: hand-written Deserialize for WireCell",
    "crates/grax-wire/src/codec.rs: serde default",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityAdvertisement",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityId",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityMetadata",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireControlMetadata",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireNdjsonRecord",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireQueryHandle",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireResponseBody",
    "crates/grax-wire/src/dto.rs: serde default",
    "crates/grax-wire/src/dto.rs: serde default",
    "crates/grax-wire/src/plan.rs: hand-written Deserialize for WirePlanDocument",
    "crates/grax-wire/src/plan.rs: serde deserialize_with",
    "crates/grax-wire/src/value.rs: hand-written Deserialize for WireValue",
    "xtask/src/coverage_qualifier/artifact.rs: serde default",
    "xtask/src/coverage_qualifier/artifact.rs: serde default",
];

/// A pre-existing alias table that is not a schema-compatibility mechanism: R16's recovered-run
/// evidence reuses R15's committed provenance file under its own name.
const SLICE8_UNRELATED_ALIAS_TABLES: [&str; 1] =
    ["bench/py/r16_package.py: python table SOURCE_ALIASES"];

/// M9 (owner decision 2026-12-11): the root README's two lines that truthfully name the selected
/// engine -- three occurrences -- by exact trimmed line; any other README occurrence stays `8h`.
const README_SELECTED_ENGINE_LINES: [&str; 2] = [
    "The storage layer runs on [redb](https://github.com/cberner/redb). A move to RocksDB is planned;",
    "| `crates/grax-storage` | Catalog/storage traits, `ReadView`, `WriteGate`, redb backend |",
];

fn classify_slice8_redb_occurrence(path: &str, line: &str, spelling: &str) -> &'static str {
    if path.starts_with("plan/")
        || path.starts_with("spikes/")
        || path.starts_with("stress/results/")
    {
        return "history";
    }
    if path.starts_with(".claude/")
        || path.starts_with(".github/agents/")
        || path.starts_with("plugins/")
        || matches!(path, "CLAUDE.md" | "VERIFY-HANDOFF.md")
    {
        return "tooling-history";
    }
    if matches!(
        path,
        "bench/claim-surface-audit.json"
            | "bench/claim-surface-decisions.json"
            | "bench/claim-surface-inventory.json"
    ) {
        return "governed-evidence-snapshot";
    }
    if spelling == ".redb" {
        return SLICE8I_EXACT_DOT_REDB_CASES
            .iter()
            .find(|(case_path, case_line, _)| *case_path == path && *case_line == line.trim())
            .map(|(_, _, class)| *class)
            .unwrap_or_else(|| {
                panic!(
                    "unclassified live `.redb` path literal in {path}: {}",
                    line.trim()
                )
            });
    }
    let normalized = spelling.to_ascii_lowercase();
    if normalized.contains("redb_cache_mib")
        || normalized.contains("redb_stored_bytes")
        || normalized.contains("redb_cache_bytes")
    {
        let case = (path, line.trim(), spelling);
        if SLICE8J_GOVERNED_COMPAT_CASES.contains(&case)
            || SLICE8K_GOVERNED_COMPAT_CASES.contains(&case)
        {
            return "governed-schema-compat";
        }
        panic!(
            "unclassified live legacy key `{spelling}` in {path}: {}",
            line.trim()
        );
    }
    if matches!(
        path,
        "bench/py/slice1_artifact_admission.py"
            | "bench/graxbench/tests/phase0_slice1_artifact_admission.rs"
    ) {
        return "governed-schema";
    }
    if path == "bench/py/claim_audit.py" {
        return "tooling-history";
    }
    if path.ends_with("Cargo.lock") || path.ends_with("Cargo.toml") {
        return "dependency";
    }
    if path == "xtask/src/feature_policy.rs" {
        return "dependency";
    }
    // M9-5 (owner decision Q2): the README's two engine lines, pinned by exact trimmed text.
    if path == "README.md" && README_SELECTED_ENGINE_LINES.contains(&line.trim()) {
        return "selected-implementation";
    }
    if path.starts_with("crates/grax-storage/src/kv/redb/")
        || path == "crates/grax-storage/src/kv/BACKEND_ADDITION.md"
        || path.starts_with("crates/grax-storage/src/kv/")
    {
        return "selected-implementation";
    }
    if path == "bench/graxbench/src/bin/adjacency-key-ceiling.rs"
        || path == "crates/grax-query/tests/phase5_statement.rs"
            && (line.contains("redb::") || line.contains("use redb"))
    {
        return "raw-diagnostic";
    }
    if spelling == "RedbFaultBackend"
        || spelling == "REDB_SRC"
        || spelling.contains("raw_redb")
        || spelling.contains("selected_redb")
        || spelling == "create_reopen_and_existing_file_recreate_retain_redb_results"
        || path == "crates/grax-storage/src/db.rs" && line.contains("redb::")
    {
        return "selected-implementation";
    }
    // Slice 8h1-C3: the two raw-redb oracle lines of the ordinary-lifecycle FIFO proof. Function
    // membership is pinned by `assert_slice8h1_owner_construction`.
    if path == SLICE7A_LIFECYCLE_PATH && SLICE7A_RAW_ORACLE_LINES.contains(&line.trim()) {
        return "selected-implementation";
    }
    // Slice 8h1-C16: the two truthful raw-transaction facts in the `LocalRead`/`IndexJobRead` docs.
    // Item membership is pinned by `assert_slice8h1_local_reads`.
    if path == READ_RS_PATH && READ_RS_RAW_TRANSACTION_LINES.contains(&line.trim()) {
        return "selected-implementation";
    }
    // Slice 8h1-C20: the module-doc line locating the persisted layout in the selected
    // implementation. Module-doc membership is pinned by `assert_slice8h1_schema_identity`.
    if path == TABLES_RS_PATH && line.trim() == TABLES_RS_SELECTED_LAYOUT_LINE {
        return "selected-implementation";
    }
    // Slice 8h2-C2: the thirteen truthful selected-implementation lines of the DDL atomicity matrix
    // (fourteen occurrences). Item membership is pinned by `assert_slice8h2_ddl_evidence`.
    if path == DDL_EVIDENCE_PATH && DDL_SELECTED_ENGINE_LINES.contains(&line.trim()) {
        return "selected-implementation";
    }
    // Slice 8h2-C3: the scheduler's reopen-after-failed-commit recovery fact. Function membership
    // is pinned by `assert_slice8h2_scheduler_evidence`.
    if path == SCHEDULER_EVIDENCE_PATH && line.trim() == SCHEDULER_SELECTED_ENGINE_LINE {
        return "selected-implementation";
    }
    // Slice 8h2-C6: the selected implementation's own cross-process inode lock, the fact the
    // uniform busy contract maps. Module-doc membership is pinned by
    // `assert_slice8h2_cross_process_locking`.
    if path == MULTIPROCESS_EVIDENCE_PATH && line.trim() == MULTIPROCESS_SELECTED_ENGINE_LINE {
        return "selected-implementation";
    }
    // Slice 8h2-C9: the three measured physical findings of the selected engine. The
    // `redb_stored_bytes` line is not in this array, so it keeps its own class. Line membership
    // is pinned by `assert_slice8h2_space_amplification_evidence`.
    if path == SPACE_AMP_EVIDENCE_PATH && SPACE_AMP_SELECTED_ENGINE_LINES.contains(&line.trim()) {
        return "selected-implementation";
    }
    // The exact-spelling guard is load-bearing: this path also carries the `REDB_SRC` spelling,
    // and one pinned line carries both spellings at once, so a line-only rule would reclassify a
    // spelling this story does not own if an earlier rule were ever reordered away.
    // Slice 8h3-C10: the seven truthful selected-engine facts of the statement evidence — the
    // poisoned-handle observations and the exactly-one-adapter-commit proof. Item membership is
    // pinned by `assert_slice8h3_statement_evidence`.
    if path == STATEMENT_EVIDENCE_PATH
        && spelling == "redb"
        && STATEMENT_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h3-C10: the five prose lines describing the private raw-table oracle, joining the
    // oracle's own `redb::` / `use redb` code occurrences already claimed above.
    if path == STATEMENT_EVIDENCE_PATH
        && spelling == "redb"
        && STATEMENT_RAW_ORACLE_PROSE_LINES.contains(&line.trim())
    {
        return "raw-diagnostic";
    }
    // Slice 8h3-C15: the sole retained embedded-gate observation. Item membership is pinned by
    // `assert_slice8h3_embedded_gate_evidence`.
    if path == EMBEDDED_GATE_EVIDENCE_PATH
        && spelling == "redb"
        && line.trim() == EMBEDDED_GATE_SELECTED_ENGINE_LINE
    {
        return "selected-implementation";
    }
    // Slice 8h3-C11: the ten truthful selected-engine observations of the durable-failure
    // evidence. Line membership is pinned by `assert_slice8h3_durable_failure_evidence`.
    if path == DURABLE_FAILURE_EVIDENCE_PATH
        && spelling == "redb"
        && DURABLE_FAILURE_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h3-C18: the four cleanup-inventory occurrences, retained whole. Item membership is
    // pinned by `assert_slice8h3_cleanup_inventory_evidence`; this is a four-line rule, not a
    // path-wide exemption, so a fifth occurrence in the file stays unclassified and fails.
    if path == CLEANUP_INVENTORY_EVIDENCE_PATH
        && spelling == "redb"
        && CLEANUP_INVENTORY_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h4-C3: the six truthful selected-engine observations of the server's service
    // evidence — the mid-commit injection point, redb's panic tolerance, and redb 4.1.0's own
    // page-cache poison and close-time housekeeping behavior. Line membership is pinned by
    // `assert_slice8h4_service_evidence`; this is a six-line rule, not a path-wide exemption, so a
    // seventh occurrence in the file stays unclassified and fails.
    if path == SERVICE_EVIDENCE_PATH
        && spelling == "redb"
        && SERVICE_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h4-C4: the two truthful selected-engine observations of the Phase 5 fault gate --
    // when redb issues the fsync a durability-stage panic lands in, and redb's refusal of further
    // commits against a backend corrupted mid-fsync. The exact-spelling guard matters: the adjacent
    // `RedbFaultBackend` line is a different spelling an earlier rule owns. Line membership is
    // pinned by `assert_slice8h4_phase5_fault_gate_evidence`; this is a two-line rule, not a
    // path-wide exemption.
    if path == PHASE5_FAULT_GATE_EVIDENCE_PATH
        && spelling == "redb"
        && PHASE5_FAULT_GATE_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h4-C5: the one line of the service-wide shutdown proof whose subject is the engine's
    // own inode file lock, named only to set it aside -- an open attempted before the drops would
    // be refused earlier by Grax's process-local path registry. Pinned by
    // `assert_slice8h4_in_process_exclusivity_evidence`; a one-line rule.
    if path == IN_PROCESS_EXCLUSIVITY_EVIDENCE_PATH
        && spelling == "redb"
        && line.trim() == IN_PROCESS_EXCLUSIVITY_SELECTED_ENGINE_LINE
    {
        return "selected-implementation";
    }
    // Slice 8h4-C6: the three Phase 6 lifecycle-gate lines that name the engine's exclusive file
    // lock -- the superseded exclusive-reopen proof, and the two that justify copying only closed,
    // fully dropped stores. Pinned by `assert_slice8h4_phase6_lifecycle_gate_evidence`; a
    // three-line rule, not a path-wide exemption.
    if path == PHASE6_LIFECYCLE_GATE_EVIDENCE_PATH
        && spelling == "redb"
        && PHASE6_LIFECYCLE_GATE_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h4-C8: the one HF-4 witness line whose subject is the engine's own synchronous
    // `Durability::Immediate` commit -- the sole reason stopping the sample when `commit()` returns
    // bounds a complete fsync. Pinned by `assert_slice8h4_hf4_witness_evidence`; a one-line rule.
    if path == HF4_WITNESS_EVIDENCE_PATH
        && spelling == "redb"
        && line.trim() == HF4_WITNESS_SELECTED_ENGINE_LINE
    {
        return "selected-implementation";
    }
    // Slice 8h5-C2: the two `db-space` module-doc lines whose subject is the engine itself -- its
    // own coarse region-tier file growth, and its own unadjusted per-table statistics, which Grax
    // sums over the families it chooses to measure. Pinned by `assert_slice8h5_db_space_contract`.
    // The exact-spelling guard keeps this rule off the same file's `redb_stored_bytes` governed
    // compatibility keys.
    if path == DB_SPACE_DRIVER_PATH
        && spelling == "redb"
        && DB_SPACE_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h5-C3: the one `grax-edge-ceiling` line and the two `imdb-incremental` lines whose
    // subject is the engine itself -- its copy-on-write B-tree with an `uncommitted`-gated in-place
    // fast path, and its free-page reuse before growth. Both facts are load-bearing for the
    // measurements the files perform. Pinned by `assert_slice8h5_cow_in_place_analysis`. The
    // exact-spelling guard keeps these rules off the same files' `redb_cache_mib` compatibility key and the
    // `imdb_load_ingest_2m_redb420` published-artifact reference.
    if path == EDGE_CEILING_DRIVER_PATH
        && spelling == "redb"
        && EDGE_CEILING_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    if path == IMDB_INCREMENTAL_DRIVER_PATH
        && spelling == "redb"
        && IMDB_INCREMENTAL_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h6-C1: the 24 retained IMDb-findings occurrences. Every one is a source-verified
    // statement about redb itself -- its copy-on-write and dirty-page behavior, its single-writer
    // property, its write-buffer and split policy, its free-page reuse, its gated cursor
    // optimization, its version pin, and the nine-family core mutation batch the selected adapter
    // opens per edge. Whole-list membership is pinned by `assert_slice8h6_imdb_findings`. The
    // exact-spelling guard keeps this rule off the same file's `imdb_incremental_redb420`
    // published-artifact reference, which stays `history`.
    if path == IMDB_FINDINGS_PATH
        && spelling == "redb"
        && IMDB_FINDINGS_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h6-C2: the five retained Neo4j-comparison occurrences -- redb's file-growth policy and
    // the copy-on-write causal analysis of the edge-ingest collapse, plus the baseline adjacency
    // table encoding. The four occurrences that named redb as the Grax product database are gone,
    // so this is a five-line rule and not a path-wide exemption: a sixth occurrence in the file
    // stays unclassified and fails closed.
    if path == NEO4J_COMPARISON_PATH
        && spelling == "redb"
        && NEO4J_COMPARISON_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h6-C3: the 15 retained durability-specification occurrences. Every one is a
    // source-verified statement about redb itself; the six that named it as Grax's storage model or
    // handle are gone. Whole-list membership is pinned by
    // `assert_slice8h6_durability_specification`; a new occurrence stays unclassified.
    if path == DURABILITY_SPEC_PATH
        && spelling == "redb"
        && DURABILITY_SPEC_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    // Slice 8h6-C4: the five retained performance-contract occurrences, all measured or
    // implementation-specific redb facts. Pinned by `assert_slice8h6_performance_specification`.
    if path == PERF_CONTRACT_PATH
        && spelling == "redb"
        && PERF_CONTRACT_SELECTED_ENGINE_LINES.contains(&line.trim())
    {
        return "selected-implementation";
    }
    if spelling == "legacy_redb"
        || matches!(
            spelling,
            "imdb_incremental_redb420" | "imdb_load_ingest_2m_redb420"
        )
    {
        return "history";
    }
    if spelling == "checked_add_redb_plus_floors_overflow_is_rejected" {
        return "8g";
    }
    let lower_line = line.to_ascii_lowercase();
    if spelling.eq_ignore_ascii_case("redb")
        && (lower_line.contains("redb cache")
            || lower_line.contains("redb's page cache")
            || lower_line.contains("redb's user-space page-cache")
            || lower_line.contains("redb owns its page cache")
            || lower_line.contains("redb page-cache")
            || lower_line.contains("redb/os-page cache")
            || lower_line.contains("redb-cache"))
    {
        return "8g";
    }
    if spelling == "RedbCache" || normalized.contains("redb_cache") {
        return "8g";
    }
    "8h"
}

fn derive_slice8_naming_inventory(
    tracked: &[(String, String)],
) -> std::collections::BTreeMap<(String, String, String), usize> {
    let mut inventory = std::collections::BTreeMap::new();
    for (path, text) in tracked {
        if matches!(
            path.as_str(),
            SLICE8_NAMING_CHECKER_PATH | SLICE8_NAMING_INVENTORY_PATH
        ) {
            continue;
        }
        for line in text.lines() {
            for spelling in slice8_redb_spellings(line) {
                let class = classify_slice8_redb_occurrence(path, line, &spelling);
                *inventory
                    .entry((path.clone(), spelling, class.to_owned()))
                    .or_insert(0) += 1;
            }
        }
    }
    inventory
}

fn render_slice8_naming_inventory(
    inventory: &std::collections::BTreeMap<(String, String, String), usize>,
) -> String {
    let mut rendered = String::from("path\tspelling\tclass\tcount\n");
    for ((path, spelling, class), count) in inventory {
        rendered.push_str(&format!("{path}\t{spelling}\t{class}\t{count}\n"));
    }
    rendered
}

/// Phase R Slice 8h1-C1: the public-hidden stored-byte delegate is named after the
/// `LifecycleMeasurements::backend_stored_bytes` fact it projects, and every direct storage, facade,
/// and benchmark consumer moved with it. The removed spelling is built from literals so this checker
/// cannot witness it; historical plans and the governed claim snapshots may still quote it.
fn assert_slice8h1_stored_byte_delegate(tracked: &[(String, String)]) {
    let removed_delegate = ["redb_stored", "_bytes_for_test"].concat();
    let live_removed_delegate = tracked
        .iter()
        .filter(|(path, _)| {
            !path.starts_with("plan/")
                && !matches!(
                    path.as_str(),
                    SLICE8_NAMING_CHECKER_PATH
                        | SLICE8_NAMING_INVENTORY_PATH
                        | "bench/claim-surface-audit.json"
                        | "bench/claim-surface-decisions.json"
                        | "bench/claim-surface-inventory.json"
                )
        })
        .filter(|(_, text)| text.contains(&removed_delegate))
        .map(|(path, _)| path.as_str())
        .collect::<Vec<_>>();
    assert!(
        live_removed_delegate.is_empty(),
        "the removed stored-byte delegate spelling survives in live source: \
         {live_removed_delegate:?}"
    );

    let storage_db_source = include_str!("../src/db.rs");
    assert_eq!(
        storage_db_source
            .matches("pub fn backend_stored_bytes_for_test(&self) -> Result<u64, StorageError>")
            .count(),
        1
    );
    let delegate = method_body(storage_db_source, "backend_stored_bytes_for_test");
    assert!(delegate.contains("self.lifecycle_measurements()?.backend_stored_bytes"));
    assert!(delegate.contains("\"selected backend did not provide stored bytes\""));

    let measurements_source = include_str!("phase_r_slice7c_measurements.rs");
    assert!(measurements_source.contains("= Database::backend_stored_bytes_for_test;"));
    assert!(measurements_source.contains(
        "MeasurementAvailability::Available(database.backend_stored_bytes_for_test().unwrap())"
    ));
    let facade_storage_source = include_str!("../../grax/tests/phase5_storage.rs");
    assert!(facade_storage_source.contains("is_busy(db.backend_stored_bytes_for_test()),"));
    let db_space_proof =
        include_str!("../../../bench/graxbench/tests/phase_r_slice7b_incremental_lifecycle.rs");
    assert!(db_space_proof.contains("!adapter_source.contains(\"backend_stored_bytes_for_test\")"));
    let grax_load_proof =
        include_str!("../../../bench/graxbench/tests/phase_r_slice7c_benchmark_measurements.rs");
    assert!(grax_load_proof.contains("!source.contains(\"backend_stored_bytes_for_test\")"));
}

/// Phase R Slice 8h1-C2: the crate-private begin-write fault control is named for the neutral store
/// step it interrupts, and it still fires after write admission (the permit is already held) but
/// before the selected owner opens a session or the transaction registry records one.
fn assert_slice8h1_begin_write_fault_control() {
    let storage_db_source = include_str!("../src/db.rs");
    for removed in [
        ["fail_", "redb", "_begin_write"].concat(),
        ["arm_", "redb", "_begin_write_failure_for_test"].concat(),
        ["redb", "_begin_write_failure_after_"].concat(),
    ] {
        assert!(
            !storage_db_source.contains(&removed),
            "removed begin-write fault-control spelling `{removed}` survives"
        );
    }
    for (declaration, count) in [
        ("    fail_store_begin_write: AtomicBool,\n", 1),
        ("fail_store_begin_write: AtomicBool::new(false),", 1),
        (
            "#[cfg(test)]\n    pub(crate) fn arm_store_begin_write_failure_for_test(&self) {",
            1,
        ),
        (
            "fn store_begin_write_failure_after_permit_releases_permit_and_accounting() {",
            1,
        ),
        (
            "fn store_begin_write_failure_after_queued_grant_releases_all_resources() {",
            1,
        ),
        ("db.arm_store_begin_write_failure_for_test();", 2),
    ] {
        assert_eq!(
            storage_db_source.matches(declaration).count(),
            count,
            "begin-write fault-control shape `{declaration}`"
        );
    }
    for test in [
        "store_begin_write_failure_after_permit_releases_permit_and_accounting",
        "store_begin_write_failure_after_queued_grant_releases_all_resources",
    ] {
        assert_eq!(
            method_body(storage_db_source, test)
                .matches("db.arm_store_begin_write_failure_for_test();")
                .count(),
            1,
            "{test} arms the hook exactly once"
        );
    }

    let begin = method_body(storage_db_source, "begin_write_with_permit");
    let position = |needle: &str| {
        begin
            .find(needle)
            .unwrap_or_else(|| panic!("`begin_write_with_permit` lacks `{needle}`"))
    };
    let armed = position(".fail_store_begin_write\n            .swap(false, Ordering::AcqRel)");
    let released = position("drop(permit);");
    let diagnostic = position("\"injected store begin_write failure (test)\"");
    let session = position("self.core.owner.begin_write()?");
    let registered = position("self.core.txn_registry.register(TxnKind::Write, 0)?");
    assert!(armed < released && released < diagnostic && diagnostic < session);
    assert!(session < registered);
}

const SLICE7A_LIFECYCLE_PATH: &str = "crates/grax-storage/tests/phase_r_slice7a_lifecycle.rs";
const SLICE7A_RAW_ORACLE_LINES: [&str; 2] = [
    "let mut builder = redb::Builder::new();",
    "Ok(_) => panic!(\"expected raw redb FIFO operation to fail\"),",
];

const READ_RS_PATH: &str = "crates/grax-storage/src/read.rs";
const TABLES_RS_PATH: &str = "crates/grax-storage/src/tables.rs";
const TABLES_RS_SELECTED_LAYOUT_LINE: &str =
    "//! is private to the redb implementation (`kv/redb/definitions.rs`, Phase R Slice 5 sub-slice 5f";
const READ_RS_RAW_TRANSACTION_LINES: [&str; 2] = [
    "/// five functions) that had built one from a raw `&redb::WriteTransaction` with no `WriteTxn` to",
    "/// reads through some *other* route to the same underlying transaction. `redb::WriteTransaction`",
];

const DDL_EVIDENCE_PATH: &str = "crates/grax-storage/tests/phase5_ddl.rs";
const SCHEDULER_EVIDENCE_PATH: &str = "crates/grax-storage/tests/index_scheduler.rs";

/// The thirteen lines of the DDL atomicity matrix whose subject genuinely *is* the selected engine:
/// its `kv::redb` implementation identity, its documented whole-handle poisoning contract and the
/// reads/writes that contract refuses, and the armed fault's redb commit-write target. Line 270
/// carries two occurrences, so these thirteen lines account for fourteen.
const DDL_SELECTED_ENGINE_LINES: [&str; 13] = [
    "//! `Database::create_with_fault_plan_for_test` constructor and its canonical `kv::redb`",
    "/// failure, which redb intentionally poisons the whole handle after (\"Previous I/O error occurred.",
    "/// Please close and re-open the database\"), so these must not touch redb. Proves no scheduler wake",
    "/// cleanly (no redb I/O error, so the handle is *not* poisoned and stays fully usable): neither name",
    "/// scenario, where redb refuses these redb-backed reads/writes on the poisoned handle.",
    "/// the armed `FaultPlan` fails the redb commit's data write, so `create_index_named` returns an I/O",
    "// controlled write on the same handle must ACQUIRE the lane and then fail with the poisoned-redb",
    "Err(StorageError::Io(_)) => {} // acquired the released lane; poisoned redb refused begin_write",
    "// Acquiring the lane proves the permit was released, but on the poisoned handle redb must",
    "// refuse begin_write with Io; a success here means redb was not actually poisoned.",
    "\"scenario {tag}: expected Io from poisoned redb after acquiring the released lane, \\",
    "// The txn aborted cleanly (no redb poison): assert intact on this handle, then durably on reopen.",
    "/// limits), but the armed `FaultPlan` fails the redb commit's data write, so `drop_index_registered`",
];

const SCHEDULER_SELECTED_ENGINE_LINE: &str =
    "// backend rather than un-arming the same handle -- redb's own contract for a handle that has";

const MULTIPROCESS_EVIDENCE_PATH: &str = "crates/grax-storage/tests/multiprocess.rs";
const MULTIPROCESS_SELECTED_ENGINE_LINE: &str =
    "//! second open gets from the advisory `PathLock` (the selected redb implementation's own";

const SPACE_AMP_EVIDENCE_PATH: &str = "crates/grax-storage/tests/space_amp.rs";

/// The three space-amplification lines whose subject genuinely *is* the selected engine: the two
/// measured physical findings (B-tree framing overhead, free-page slack `compact()` does not
/// return) and the tripwire that exists only because that slack does not shrink.
const SPACE_AMP_SELECTED_ENGINE_LINES: [&str; 3] = [
    "//! On this host framing ≈ **1.06×** (redb stores the full B+E footprint with ~6% B-tree framing",
    "//! overhead — the layout is space-efficient, ≤3× with wide margin), while slack ≈ **3.96×** is redb",
    "/// Loose regression tripwire on the raw on-disk file (dominated by non-shrinking redb free-page",
];

const STATEMENT_EVIDENCE_PATH: &str = "crates/grax-query/tests/phase5_statement.rs";

/// The seven statement-evidence lines whose subject genuinely *is* the selected engine: the
/// poisoned-handle facts the permit-release proof depends on, and the adapter-commit facts of the
/// exactly-one-real-commit proof (ADR-041/048). Line membership is pinned by
/// `assert_slice8h3_statement_evidence`.
const STATEMENT_SELECTED_ENGINE_LINES: [&str; 7] = [
    "/// After a durable-commit failure poisons `db`'s underlying redb handle, prove the write lane's",
    "/// permit was released (not leaked) without issuing any redb-backed read/write on the poisoned handle",
    "Err(other) => panic!(\"expected Io from the poisoned redb handle, got {other:?}\"),",
    "/// `WriteTxn::commit` shape, funnels it through `commit_inner`, and moves the redb commit itself into",
    "/// source order, with exactly one real redb commit in the adapter (ADR-041/048).",
    "const REDB_SRC: &str = include_str!(\"../../grax-storage/src/kv/redb/mod.rs\");",
    "\"selected redb adapter must contain exactly one real durable commit\"",
];

/// The five prose lines that describe the private raw-table oracle. They join the oracle's own
/// `redb::` / `use redb` code occurrences, which the earlier raw-diagnostic rule already claims,
/// so the whole oracle — code and the prose explaining it — carries one family.
const STATEMENT_RAW_ORACLE_PROSE_LINES: [&str; 5] = [
    "/// Slice 05f5 review correction, finding 1: a private, test-local raw `redb` enumeration proving",
    "/// different `(label, prop)` pair. Opens the file directly with `redb` -- never through",
    "/// `grax_storage::Database` first, releasing the Grax path lock and redb handle, before calling this.",
    ".unwrap_or_else(|e| panic!(\"{context}: raw redb open failed: {e}\"));",
    ".unwrap_or_else(|e| panic!(\"{context}: raw redb begin_read failed: {e}\"));",
];

const DURABLE_FAILURE_EVIDENCE_PATH: &str = "crates/grax-query/tests/phase6d_slice1.rs";

const EMBEDDED_GATE_EVIDENCE_PATH: &str = "crates/grax/tests/embedded_gate.rs";

const CLEANUP_INVENTORY_EVIDENCE_PATH: &str =
    "crates/grax-testkit/tests/phase_r_slice7_cleanup_inventory.rs";

/// Every engine-bearing line of the Slice 7 cleanup inventory, in file order. All four name the
/// selected engine as the genuine subject and none can be neutralized: line 518 is a real on-disk
/// module path, and the other three are the span identifier, binding, and witness reference that
/// path is read into. Renaming any of them would make the file describe one thing by two names.
const CLEANUP_INVENTORY_SELECTED_ENGINE_LINES: [&str; 4] = [
    "\"redb/mod.rs::SelectedDatabaseLifecycle::destroy/existing-file-remove\",",
    "let redb =",
    "std::fs::read_to_string(root.join(\"crates/grax-storage/src/kv/redb/mod.rs\")).unwrap();",
    "&redb,",
];

/// The engine module whose real path `CLEANUP_INVENTORY_SELECTED_ENGINE_LINES[2]` opens. The
/// retention is only truthful while this file exists.
const CLEANUP_INVENTORY_ENGINE_MODULE: &str = "src/kv/redb/mod.rs";

const PUBLIC_ERROR_VECTORS_PATH: &str = "testkit/vectors/errors.json";

const SERVICE_EVIDENCE_PATH: &str = "crates/grax-server/src/service.rs";

/// Every engine-bearing line of the server's service evidence, in file order. Each names redb as
/// the genuine subject: the first two record *where in the engine* the S3o panic is injected and
/// why `join()` still returns cleanly, and the last four record redb 4.1.0's own poison-on-panic
/// and close-time housekeeping behavior, which is the finding a later `ReleaseBackend` story
/// inherits. Neutralizing any of them would make the statement false.
const SERVICE_SELECTED_ENGINE_LINES: [&str; 6] = [
    "/// novel panic-injection point (mid-`redb`-commit, not top-of-worker-tick-loop like the existing",
    "/// redb tolerates a panic during an open write transaction, so `join()` still returns cleanly with",
    "// proof. What follows is `redb` 4.1.0's OWN poison-on-panic behavior, orthogonal to that proof:",
    "// our backend deliberately panics INSIDE `StorageBackend::write` while `redb` holds its",
    "// that lock is left poisoned (std `Mutex` semantics) for the rest of the process. `redb::",
    "// later \"ReleaseBackend\" story — panics again here, in `redb`'s own code, on close. That is a",
];

const PHASE5_FAULT_GATE_EVIDENCE_PATH: &str = "crates/grax-server/src/phase5_gate.rs";

/// Every engine-bearing line of the Phase 5 fault gate, in file order, as `engine_lines_of` sees
/// them -- so the list is compared whole and neither an addition nor a deletion passes. The first
/// entry is the adjacent `RedbFaultBackend` spelling an earlier rule already owns; it is pinned
/// here because it and the line beneath it are one sentence, and the retained fact is
/// unintelligible without it.
const PHASE5_FAULT_GATE_ALL_ENGINE_LINES: [&str; 3] = [
    "/// The neutral `FaultPlan`'s durability-stage panic fires inside `RedbFaultBackend::sync_data()` --",
    "/// redb's fsync call, issued only as part of a REAL `WriteTransaction::commit()` under",
    "// is a REAL integrity event: redb correctly refuses further commits against this now-corrupted",
];

/// The two `redb`-spelled lines of the Phase 5 fault gate whose subject genuinely *is* the selected
/// engine: *when* redb issues the fsync a durability-stage panic lands in, and redb's own refusal to
/// accept further commits against a backend corrupted mid-fsync. Each is the reason its test injects
/// where it does and asserts what it does; generalizing either would destroy a round-2 review
/// finding.
const PHASE5_FAULT_GATE_SELECTED_ENGINE_LINES: [&str; 2] = [
    PHASE5_FAULT_GATE_ALL_ENGINE_LINES[1],
    PHASE5_FAULT_GATE_ALL_ENGINE_LINES[2],
];

const IN_PROCESS_EXCLUSIVITY_EVIDENCE_PATH: &str = "crates/grax-server/tests/phase5_gate.rs";

/// The single engine-bearing line of the service-wide shutdown proof. Its subject genuinely is the
/// engine: redb's inode file lock would itself refuse a second open of a live path, which P0B
/// Spike 0 confirmed holds same-process and not only cross-process. The paragraph names it only to
/// set it aside -- an open attempted while any clone is still live would be refused earlier, by the
/// typed `DatabaseBusy` that `grax-storage/src/lock.rs`'s process-local registry raises before the
/// backend is touched. The test attempts no such pre-drop open: its one `Database::open` runs after
/// all four drops and succeeds.
const IN_PROCESS_EXCLUSIVITY_SELECTED_ENGINE_LINE: &str =
    "// `DatabaseBusy` before the backend is touched at all. redb's own inode file lock would";

const PHASE6_LIFECYCLE_GATE_EVIDENCE_PATH: &str = "crates/grax-server/tests/phase6_gate.rs";

/// Every engine-bearing line of the Phase 6 lifecycle gate, in file order. All three name the
/// engine's exclusive file lock: the first records *which* superseded proof relied on an exclusive
/// reopen and why that was insufficient, and the last two are the reason the lineage fixture copies
/// only closed stores and drops every handle before doing so.
const PHASE6_LIFECYCLE_GATE_SELECTED_ENGINE_LINES: [&str; 3] = [
    "/// Round-2 review finding: an earlier version proved this by reopening the redb database exclusively",
    "/// **Why closed.** redb holds an exclusive file lock. A copy taken while any handle is live is both",
    "// (4) Drop every handle, releasing redb's exclusive lock.",
];

const HF4_WITNESS_EVIDENCE_PATH: &str = "crates/grax-server/benches/phase5_protocol/hf4.rs";

/// The single engine-bearing line of the HF-4 commit-latency witness. Its subject genuinely is the
/// engine: the sample stops the instant `commit()` returns, and that only bounds a full fsync
/// because the engine's own transaction commits synchronously under `Durability::Immediate`.
/// Generalizing it would leave the witness's timing boundary unjustified.
const HF4_WITNESS_SELECTED_ENGINE_LINE: &str =
    "//! after `commit()` RETURNS — `commit()` is synchronous and does not return until the underlying redb";

const DB_SPACE_DRIVER_PATH: &str = "bench/graxbench/src/bin/db-space.rs";
const SLICE7B_LIFECYCLE_PROOF_PATH: &str =
    "bench/graxbench/tests/phase_r_slice7b_incremental_lifecycle.rs";

/// The two `db-space` module-doc lines whose subject genuinely is the engine. The first attributes
/// coarse region-tier file growth to the engine's own allocator, which is the whole reason the tool
/// exists: file size cannot attribute space to a table. The second names the engine as the source
/// of the per-table statistics being summed — the numbers themselves are redb's `TableStats`, taken
/// unadjusted, even though the *aggregation* (which eleven of the twenty-four families to add) is
/// Grax's own choice and the sentence says so. Generalizing either would credit Grax with an
/// allocation strategy and a measurement it does not perform.
/// Pinned by `assert_slice8h5_db_space_contract`.
const DB_SPACE_SELECTED_ENGINE_LINES: [&str; 2] = [
    "//! `imdb-load`'s `db_bytes` is `fs::metadata().len()`, which redb grows in coarse region tiers —",
    "//! This sums redb's own unadjusted per-table `stored_bytes + metadata_bytes` over the eleven",
];

/// The complete ordered engine-line list `db-space.rs` keeps after story 2: the two retained
/// module-doc facts above, then the two `redb_stored_bytes` governed one-release compatibility
/// keys (Slice 8j). Comparing the whole ordered list fixes membership *and*
/// multiplicity, so neither a new occurrence nor a silently dropped governed key can pass.
const DB_SPACE_ALL_ENGINE_LINES: [&str; 4] = [
    DB_SPACE_SELECTED_ENGINE_LINES[0],
    DB_SPACE_SELECTED_ENGINE_LINES[1],
    "\"redb_stored_bytes\": stored,",
    "\"redb_stored_bytes\": stored_per_edge,",
];

/// The complete engine-line list the Slice 7b lifecycle proof keeps: the one governed compatibility
/// key constant (Slice 8j). Every bare engine spelling in the file is retired, so this list is what
/// proves the retirement is total without claiming the file is engine-free.
const SLICE7B_ALL_ENGINE_LINES: [&str; 1] =
    ["const LEGACY_LOGICAL_KEY: &str = \"redb_stored_bytes\";"];

const EDGE_CEILING_DRIVER_PATH: &str = "bench/graxbench/src/bin/grax-edge-ceiling.rs";
const IMDB_INCREMENTAL_DRIVER_PATH: &str = "bench/graxbench/src/bin/imdb-incremental.rs";
const GRAX_LOAD_DRIVER_PATH: &str = "bench/graxbench/src/bin/grax-load.rs";
const SLICE7C_MEASUREMENT_PROOF_PATH: &str =
    "bench/graxbench/tests/phase_r_slice7c_benchmark_measurements.rs";

/// The one `grax-edge-ceiling` line whose subject genuinely is the engine. redb's own `lib.rs`
/// describes the store as copy-on-write B+trees, and `btree_mutator.rs` gates the in-place branch
/// on `page_allocator.uncommitted(..)` — "already dirtied in the current transaction". That gate is
/// why a commit's cost tracks distinct touched leaves, which is the entire reason the 2x2 factorial
/// treats each direction's key locality as an independent factor.
const EDGE_CEILING_SELECTED_ENGINE_LINES: [&str; 1] = [
    "//! (`crates/grax-storage/src/tables.rs`). redb is a copy-on-write B-tree whose in-place fast path",
];

/// The complete ordered engine-line list `grax-edge-ceiling.rs` keeps: the retained analysis line,
/// then the dual-name compatibility memory binding (Slice 8j).
const EDGE_CEILING_ALL_ENGINE_LINES: [&str; 2] = [
    EDGE_CEILING_SELECTED_ENGINE_LINES[0],
    "\"memory\": {\"ceiling_mib\": ceiling_mib, \"store_cache_mib\": cache_mib, \"redb_cache_mib\": cache_mib},",
];

/// The two `imdb-incremental` lines whose subject genuinely is the engine. The first states the
/// same `uncommitted`-gated in-place fast path, to predict that locality pays only in combination
/// with batching — a prediction that is falsifiable only because it names the mechanism. The second
/// states that the allocator reuses freed pages before growing, which is why the file barely grows
/// at incremental volumes and why a measured constant replaces file growth as the amplification
/// denominator.
const IMDB_INCREMENTAL_SELECTED_ENGINE_LINES: [&str; 2] = [
    "//! The two axes are expected to interact rather than act independently: redb's in-place fast path",
    "// amplification denominator because at incremental volumes the FILE barely grows -- redb reuses",
];

/// The complete ordered engine-line list `imdb-incremental.rs` keeps: the first retained line, the
/// class-`history` artifact reference naming a published ingest report, the second retained line,
/// then the dual-name compatibility memory binding (Slice 8j).
const IMDB_INCREMENTAL_ALL_ENGINE_LINES: [&str; 4] = [
    IMDB_INCREMENTAL_SELECTED_ENGINE_LINES[0],
    "// (`imdb_load_ingest_2m_redb420.json`: 3.50 GiB db growth / 7,154,861 edges). Used as the",
    IMDB_INCREMENTAL_SELECTED_ENGINE_LINES[1],
    "\"memory\": {\"ceiling_mib\": ceiling_mib, \"store_cache_mib\": cache_mib, \"redb_cache_mib\": cache_mib},",
];

/// The complete ordered engine-line list `grax-load.rs` keeps after story 4: two governed
/// compatibility keys (Slice 8j) and no bare engine spelling. The fail-closed availability diagnostic no longer names one
/// engine in a sentence whose own second half already says "for selected backend".
const GRAX_LOAD_ALL_ENGINE_LINES: [&str; 2] = [
    "\"memory\": {\"ceiling_mib\": budget.ceiling_mib, \"store_cache_mib\": budget.cache_mib, \"redb_cache_mib\": budget.cache_mib},",
    "\"redb_stored_bytes\": stored,",
];

/// The complete ordered engine-line list the Slice 7c measurement proof keeps: its two governed
/// compatibility key constants (Slice 8j).
const SLICE7C_ALL_ENGINE_LINES: [&str; 2] = [
    "const LEGACY_LOGICAL_KEY: &str = \"redb_stored_bytes\";",
    "const LEGACY_CACHE_KEY: &str = \"redb_cache_mib\";",
];

/// The one embedded-gate line whose subject genuinely *is* the selected engine: redb poisons the
/// whole handle after a backend I/O failure, which is the entire reason the durable-state check in
/// the DDL pre-commit matrix runs against a freshly reopened handle rather than the failed one.
const EMBEDDED_GATE_SELECTED_ENGINE_LINE: &str =
    "// outcome and no durable job/catalog row. redb poisons the whole handle after a backend I/O";

/// Every engine-bearing line of `phase6d_slice1.rs` in file order, all ten of which name a
/// concrete selected-engine fact the durable-failure proof depends on: the real failure harness,
/// redb's own `commit_seq` advancement, the poisoned underlying handle, and the genuine read the
/// one-shot fault plan does not unpoison. Pinning the complete set makes a silently added or
/// dropped engine line fail rather than drift.
const DURABLE_FAILURE_SELECTED_ENGINE_LINES: [&str; 10] = [
    "//! `ApplySeek`/`Create` path (Stories 1-3) through a real redb failure harness. Proof-only, reason",
    "//! a mid-mutation logical-limit rollback and a durable redb commit failure each leave none of their",
    "/// would still call `WriteTxn::commit()` at the end (redb's own `commit_seq` advances on every",
    "/// After a durable-commit failure poisons `db`'s underlying redb handle, prove the write lane's",
    "/// permit was released (not leaked) without issuing any redb-backed read/write on the poisoned",
    "Err(other) => panic!(\"expected Io from the poisoned redb handle, got {other:?}\"),",
    "// Leg 3 (the reason-(b) fixture's own centerpiece): a durable redb commit failure leaves none of",
    "// product (a genuine redb read), and the fault plan's own one-shot self-clearing after the doomed",
    "// commit fires does not \"unpoison\" the underlying redb handle -- so `rel_type_id` must not be",
    "// Poisoned-handle-safe cleanup: none of these touch the poisoned redb handle for a read/write.",
];

/// Phase R Slice 8h1-C3: database-owner construction and create/open prose name no product engine,
/// the retained non-cache fixed floor is labelled by the store cache it is distinct from, and the
/// folded ordinary-lifecycle proof keeps only its raw-redb oracle lines as selected implementation.
fn assert_slice8h1_owner_construction() {
    let lifecycle_source = include_str!("phase_r_slice7a_lifecycle.rs");
    let fifo_proof = method_body(
        lifecycle_source,
        "fifo_create_and_open_match_raw_redb_without_replacing_the_fifo",
    );
    for raw_line in SLICE7A_RAW_ORACLE_LINES {
        let in_file = lifecycle_source
            .lines()
            .filter(|line| line.trim() == raw_line)
            .count();
        let in_fifo_proof = fifo_proof
            .lines()
            .filter(|line| line.trim() == raw_line)
            .count();
        assert_eq!(
            (in_file, in_fifo_proof),
            (1, 1),
            "raw oracle line `{raw_line}` must occur once, inside the FIFO raw-oracle proof"
        );
    }
    assert!(
        fifo_proof.contains("\"expected Grax FIFO operation to retain the underlying I/O error")
    );
    let schema_proof = method_body(
        lifecycle_source,
        "owner_and_schema_open_failures_release_provisional_admission",
    );
    assert!(schema_proof.contains("std::fs::write(&corrupt, b\"not a Grax database\")"));

    let storage_db_source = include_str!("../src/db.rs");
    for neutral in [
        "/// A durable Grax database over the selected storage engine (single writer / many snapshot\n",
        "Cloning does **not** reopen the backend, reacquire the path lock",
        "/// The shared, reference-counted database core. Owns the selected backend, the persisted",
        "review): the selected backend and shared implementation core are never public, and `Database`",
        "armed to fail via a backend-neutral [`FaultPlan`], with no caller-supplied backend type.",
        "// The raw selected-engine oracle call below is deliberately not adopted onto the generic",
    ] {
        assert_eq!(
            storage_db_source.matches(neutral).count(),
            1,
            "owner-construction wording `{neutral}`"
        );
    }
    let floor_proof = method_body(
        storage_db_source,
        "capacity_accessors_are_reservation_backed_and_distinct_under_custom_config",
    );
    assert!(floor_proof.contains(
        "db.fixed_floor_bytes(),\n            DICT_CACHE_BUDGET_BYTES,\n            \
        \"the non-store-cache fixed floor is the dict-cache reservation budget\""
    ));
}

const SPACE_REPORT_COMPONENTS: [&str; 8] = [
    "node_records",
    "edge_records",
    "b_adjacency",
    "e_pair_index",
    "degree_counters",
    "label_index",
    "stats_meta",
    "prop_index",
];

/// Phase R Slice 8h1-C4: the logical `SpaceReport` defines space amplification against the selected
/// backend's physical overhead without naming an engine or claiming physical bytes, and keeps
/// exactly its eight logical components and their total.
fn assert_slice8h1_space_report() {
    let storage_db_source = include_str!("../src/db.rs");
    let removed = ["(", "redb", " page/B-tree overhead"].concat();
    assert!(!storage_db_source.contains(&removed));
    let doc_start = storage_db_source
        .find("/// Per-component **logical** byte breakdown")
        .expect("SpaceReport doc");
    let struct_start = storage_db_source
        .find("pub struct SpaceReport {")
        .expect("SpaceReport declaration");
    let doc = &storage_db_source[doc_start..struct_start];
    assert!(doc.contains(
        "is the space amplification (the selected backend's physical storage overhead sits on \
         top and is\n/// not part of this report)."
    ));
    let open_brace = struct_start + "pub struct SpaceReport ".len();
    let declaration =
        &storage_db_source[struct_start..=matching_brace_end(storage_db_source, open_brace)];
    assert_eq!(declaration.matches(": u64,").count(), 8);
    let total = method_body(storage_db_source, "logical_total");
    for component in SPACE_REPORT_COMPONENTS {
        assert!(declaration.contains(&format!("    pub {component}: u64,\n")));
        assert!(total.contains(&format!("self.{component}")));
    }
}

/// Phase R Slice 8h1-C5: compaction is the backend's fixed-point work behind the neutral,
/// exclusive maintenance seam: busy unless the caller is the sole owner, and run on the retained
/// owner (so the canonical path lock is kept) rather than presented as a named-engine operation.
fn assert_slice8h1_compaction() {
    let storage_db_source = include_str!("../src/db.rs");
    let removed = ["(", "redb", " may need several passes)"].concat();
    assert!(!storage_db_source.contains(&removed));
    assert_eq!(
        storage_db_source
            .matches(
                "Runs `compact` to a\n    /// fixed point (the selected backend may need several \
                 passes).\n    #[doc(hidden)]\n    pub fn compact_for_test(&mut self)"
            )
            .count(),
        1
    );
    let compact = method_body(storage_db_source, "compact_for_test");
    assert!(compact.contains("self.maintain()?,\n            MaintenanceOutcome::WorkPerformed"));
    let maintain = method_body(storage_db_source, "maintain");
    assert!(maintain.contains("self.run_exclusive_maintenance_operation(DatabaseOwner::maintain)"));
    let exclusive = method_body(storage_db_source, "run_exclusive_maintenance_operation<T>");
    assert!(exclusive.contains("Arc::get_mut(&mut self.core).ok_or_else(|| StorageError::Busy {"));
    assert!(exclusive.contains("operation(&mut core.owner)"));
    assert_eq!(
        storage_db_source
            .matches("fn maintenance_terminals_keep_canonical_path_lock_and_live_owner() {")
            .count(),
        1
    );
}

/// Phase R Slice 8h1-C6: the owned snapshot product keeps both compile-fail escape guards (with
/// their `.graxdb` doctest paths and unchanged failing code) and the malformed
/// commit-sequence raw oracle, described through the selected snapshot/engine rather than as
/// product engine identity.
fn assert_slice8h1_snapshot_product() {
    let storage_db_source = include_str!("../src/db.rs");
    for removed in [
        ["raw-", "redb escape"].concat(),
        ["extract the ", "redb"].concat(),
        ["`'static` ", "redb range"].concat(),
        ["raw ", "redb handle"].concat(),
        ["private to the ", "redb implementation"].concat(),
        ["(", "redb identifies a table"].concat(),
    ] {
        assert!(
            !storage_db_source.contains(&removed),
            "removed snapshot-product wording `{removed}` survives"
        );
    }
    let doc_start = storage_db_source
        .find("/// An owned, counted read snapshot (durability.md §5; Slice 01).")
        .expect("SnapshotLease doc");
    let struct_start = storage_db_source
        .find("pub struct SnapshotLease {\n    snapshot: SelectedSnapshot<Arc<SnapshotPin>>,\n    commit_seq: u64,\n}")
        .expect("SnapshotLease keeps its private snapshot and commit_seq fields");
    let doc = &storage_db_source[doc_start..struct_start];
    assert_eq!(doc.matches("/// ```compile_fail\n").count(), 2);
    for guard in [
        "/// **Compile-time guard — no raw-transaction escape.** There is no public way to extract \
         the\n/// selected snapshot's transaction (no `Deref`",
        "/// let db = Database::create(\"/tmp/grax-slice01-cf-escape.graxdb\").unwrap();\n",
        "/// let _lease = view.lease(); // ERROR: `lease` is private — no raw-transaction escape \
         hatch\n",
        "/// **Compile-time guard — cursors are opaque.** A snapshot cursor cannot be destructured \
         to extract\n/// its `'static` selected-engine range",
        "/// let db = Database::create(\"/tmp/grax-slice01-cf-extract.graxdb\").unwrap();\n",
        "/// let NodeCursor { inner } = cursor; // ERROR: field `inner` of `NodeCursor` is private\n",
    ] {
        assert_eq!(doc.matches(guard).count(), 1, "snapshot escape guard `{guard}`");
    }

    let oracle = method_body(
        storage_db_source,
        "lease_snapshot_with_malformed_commit_seq_releases_the_provisional_slot_exactly_once",
    );
    for fact in [
        "through an independent raw selected-engine handle, bypassing `WriteSession` entirely.",
        "`META`'s `TableDefinition` is private to the selected implementation (Phase R Slice",
        "(the selected engine identifies a table by name and type,",
        "let raw = redb::Database::open(&path).unwrap();",
        "table.insert(M_COMMIT_SEQ, &b\"bad\"[..]).unwrap();",
    ] {
        assert_eq!(
            oracle.matches(fact).count(),
            1,
            "malformed commit-sequence oracle `{fact}`"
        );
    }
}

/// The exact source text of one item whose header ends in its opening brace (an `impl` block or a
/// struct), through the matching closing brace.
fn item_block<'a>(source: &'a str, header: &str) -> &'a str {
    assert_eq!(source.matches(header).count(), 1, "expected one `{header}`");
    assert!(header.ends_with('{'));
    let start = source.find(header).unwrap();
    &source[start..=matching_brace_end(source, start + header.len() - 1)]
}

/// Phase R Slice 8h1-C7: pin, lease, cursor, and close lifetime is described through the selected
/// snapshot's read transaction/range, and the release order that description relies on is pinned:
/// the selected snapshot and traversal release their engine resources before their retention
/// share, and the final `SnapshotPin` holder is the one and only registry unregister.
fn assert_slice8h1_snapshot_lifetime() {
    let storage_db_source = include_str!("../src/db.rs");
    let selected_source = include_str!("../src/kv/redb/mod.rs");
    for removed in [
        ["leaked ", "redb range"].concat(),
        ["own ", "redb resource"].concat(),
        ["carrying the ", "redb read transaction"].concat(),
        ["releases the ", "redb transaction"].concat(),
        ["releasing the ", "redb txn"].concat(),
        ["releases the ", "redb txn"].concat(),
    ] {
        assert!(
            !storage_db_source.contains(&removed),
            "removed lifetime wording `{removed}` survives"
        );
    }

    let ordered = |block: &str, steps: &[&str]| {
        let positions = steps
            .iter()
            .map(|step| {
                assert_eq!(block.matches(step).count(), 1, "`{step}` once in {block}");
                block.find(step).unwrap()
            })
            .collect::<Vec<_>>();
        assert!(
            positions.windows(2).all(|pair| pair[0] < pair[1]),
            "release order {steps:?} in {block}"
        );
    };
    ordered(
        item_block(selected_source, "impl<R> Drop for RedbSnapshot<R> {"),
        &["drop(self.txn.take());", "drop(self.retention.take());"],
    );
    ordered(
        item_block(selected_source, "impl<R> Drop for RedbTraversal<R> {"),
        &[
            "drop(self.entry.take());",
            "drop(self.range.take());",
            "drop(self.retention.take());",
        ],
    );

    let pin_drop = item_block(storage_db_source, "impl Drop for SnapshotPin {");
    assert_eq!(pin_drop.matches("unregister(").count(), 1);
    assert!(pin_drop.contains(
        "already released its own selected-engine resource (the lease's read transaction and each\n        \
         // cursor's range) *before* dropping its pin share"
    ));
    assert!(pin_drop.contains("self.owner.txn_registry.unregister(self.reg_id);"));
    assert_eq!(
        storage_db_source
            .matches("txn_registry.unregister(")
            .count(),
        1,
        "the final SnapshotPin holder is the only registry unregister"
    );

    for neutral in [
        "and the leaked selected range still pins the same\n/// snapshot.\npub(crate) struct \
         SnapshotPin {",
        "carrying the selected read transaction and a share of the\n/// `SnapshotPin` retention \
         token",
        "The selected snapshot's own `Drop` releases its read transaction\n/// **first**, then \
         drops the pin share",
        "(releasing the read transaction then unregistering the slot,\n/// via the lease's \
         `Drop`)",
        "drop the snapshot (which releases the read transaction and then\n    /// unregisters the \
         slot, in that order, via the lease's `Drop`)",
    ] {
        assert_eq!(
            storage_db_source.matches(neutral).count(),
            1,
            "lifetime wording `{neutral}`"
        );
    }
    assert!(storage_db_source
        .contains("pub struct SnapshotLease {\n    snapshot: SelectedSnapshot<Arc<SnapshotPin>>,"));
    assert!(method_body(storage_db_source, "close").contains("self.snapshot = None;"));
    assert!(
        item_block(storage_db_source, "impl Drop for ReadTxn {").contains("self.snapshot = None;")
    );
}

/// Phase R Slice 8h1-C8: staged mutation is described through the uncommitted write transaction.
/// The accumulator's new-key charge and `Batch::create_edge` both document that the edge's
/// structural writes are already staged before a counter error, and `create_edge` still returns the
/// only pre-structural `MissingEndpoint` error before that point and poisons after it.
fn assert_slice8h1_staged_mutation() {
    let storage_db_source = include_str!("../src/db.rs");
    for removed in [
        ["uncommitted ", "redb txn (see [`Batch`]"].concat(),
        ["uncommitted ", "redb txn needs its counters"].concat(),
        ["possibility — ", "redb"].concat(),
        ["uncommitted ", "redb txn (see `WriteTxn::ingest`"].concat(),
        ["uncommitted ", "redb txn: a checked-add"].concat(),
        ["inside the uncommitted ", "redb txn,"].concat(),
        ["raw ", "redb ranges"].concat(),
        ["raw ", "redb table access"].concat(),
    ] {
        assert!(
            !storage_db_source.contains(&removed),
            "removed staged-mutation wording `{removed}` survives"
        );
    }
    let position = |needle: &str| {
        assert_eq!(
            storage_db_source.matches(needle).count(),
            1,
            "staged-mutation wording `{needle}`"
        );
        storage_db_source.find(needle).unwrap()
    };

    let accumulator = position("impl EdgeCounterAccumulator {");
    let new_key_note = position(
        "classifies the resulting `StorageError::Resource` as `PoisonReason::CounterResourceFailed`,\n    \
         /// because by the time this is called this edge's structural writes have already landed in \
         the\n    /// uncommitted write transaction (see [`Batch`]'s own doc comment).\n    fn \
         charge_new_key(",
    );
    let flush_note = position(
        "already landed in the uncommitted write transaction needs its counters to land too",
    );
    let flush_io = position("possibility — backend\n    /// I/O, not just this function's own");
    let flush = position("fn flush(&mut self, tables: &mut impl MutationBatch)");
    let batch_note = position(
        "landed in the uncommitted write transaction (see `WriteTxn::ingest`'s own doc comment).",
    );
    let batch = position("pub struct Batch<'b, 'db> {");
    assert!(accumulator < new_key_note && new_key_note < flush_note);
    assert!(flush_note < flush_io && flush_io < flush && flush < batch_note && batch_note < batch);

    let batch_impl = item_block(storage_db_source, "impl Batch<'_, '_> {");
    let create_edge = method_body(batch_impl, "create_edge");
    let pre_structural = create_edge
        .find("Err(e @ StorageError::MissingEndpoint(_)) => return Err(e),")
        .expect("Batch::create_edge keeps its only pre-structural error arm");
    let staged_note = create_edge
        .find(
            "Every other error happens strictly AFTER this edge's structural writes already\n                \
             // landed in the uncommitted write transaction: a checked-add overflow",
        )
        .expect("Batch::create_edge documents structural-write-before-counter-error staging");
    let poisoned = create_edge
        .find("Some(PoisonReason::CounterFlushFailed(name))")
        .expect("Batch::create_edge poisons a post-structural counter overflow");
    assert!(pre_structural < staged_note && staged_note < poisoned);

    let ingest = method_body(storage_db_source, "ingest<F, T>");
    let prefix_note = ingest
        .find(
            "inside the uncommitted write\n        // transaction, and the caller may still choose",
        )
        .expect("ingest documents the staged prefix");
    let prefix_flush = ingest
        .find("batch.counters.flush(&mut batch.tables)")
        .expect("ingest flushes the staged prefix");
    assert!(prefix_note < prefix_flush);

    position(
        "instead of raw selected-engine\n/// ranges, then applies every incident edge through \
         [`batch_apply_delete_edge`] and the node\n/// through [`batch_apply_delete_node`] — no \
         engine-specific range delete, no policy change.\nfn batch_apply_detach_delete(",
    );
    position(
        "over `MutationBatch` instead of raw selected-engine\n/// table access, reusing the \
         already-neutral\n/// `batch_validate_online_encodability`/`batch_maintain_prop_index_entry`.\nfn \
         batch_apply_set_label(",
    );
}

/// Phase R Slice 8h1-C9: the successful terminal is one consuming durable commit with `Immediate`
/// durability, and its pre-commit cancellation boundary is checked exactly once, after the poison
/// check and before commit entry and the single selected-session commit.
fn assert_slice8h1_durable_terminal() {
    let storage_db_source = include_str!("../src/db.rs");
    let selected_source = include_str!("../src/kv/redb/mod.rs");
    for removed in [
        ["`commit_seq` in **one** ", "redb"].concat(),
        ["writes every table in **one** ", "redb"].concat(),
        ["Durability = ", "redb"].concat(),
        ["once ", "redb\n    /// commit/fsync"].concat(),
        ["starting ", "redb commit"].concat(),
        ["aborting the ", "redb txn"].concat(),
        ["Past this point ", "redb"].concat(),
    ] {
        assert!(
            !storage_db_source.contains(&removed),
            "removed durable-terminal wording `{removed}` survives"
        );
    }
    for neutral in [
        "the candidate `commit_seq` in **one** durable\n//! commit (ADR-036/052). Durability = \
         `Immediate` (fsync on commit).",
        "the Mutation Coordinator writes every table in **one** durable commit (ADR-036)",
        "immediately before durable commit begins in [`WriteTxn::commit`]; once the durable\n    \
         /// commit/fsync starts it is never interrupted or reinterpreted",
    ] {
        assert_eq!(
            storage_db_source.matches(neutral).count(),
            1,
            "durable-terminal wording `{neutral}`"
        );
    }

    assert_eq!(
        storage_db_source
            .matches("pub fn commit(mut self) -> Result<u64, StorageError>")
            .count(),
        1
    );
    assert!(method_body(storage_db_source, "commit").contains("self.commit_inner(|| Ok(()))"));
    let terminal = method_body(storage_db_source, "commit_inner");
    let steps = [
        "if let Some(reason) = self.poisoned.borrow().clone() {",
        "starting the durable commit. If\n        // cancelled or expired here, return the typed error \
         without starting durable commit —\n        // `self` drops, aborting the uncommitted write \
         transaction, so no mutation lands.",
        "if self.cancel.as_ref().is_some_and(|t| t.is_cancelled()) {",
        "if self.deadline.is_some_and(|d| d.is_expired()) {",
        "on_commit_entry()?;",
        ".commit()?;",
    ];
    let positions = steps
        .iter()
        .map(|step| {
            assert_eq!(
                terminal.matches(step).count(),
                1,
                "`{step}` once in commit_inner"
            );
            terminal.find(step).unwrap()
        })
        .collect::<Vec<_>>();
    assert!(
        positions.windows(2).all(|pair| pair[0] < pair[1]),
        "commit_inner order {steps:?}"
    );
    assert_eq!(
        selected_source
            .matches("txn.set_durability(redb::Durability::Immediate)")
            .count(),
        2,
        "both selected write-session begin paths keep Immediate durability"
    );
}

/// Phase R Slice 8h1-C10: the logical write caps, both counter poison variants, index-encoding
/// poison, and the cap-crossing `charge` terminal describe the uncommitted write transaction and the
/// selected backend's physical bytes rather than the engine; each note stays on its item, and
/// `charge` still poisons and returns `WriteTooLarge` before it records the crossing cost.
fn assert_slice8h1_poison_cap_terminal() {
    let storage_db_source = include_str!("../src/db.rs");
    for removed in [
        ["promise about ", "redb's"].concat(),
        ["physical ", "COW bytes"].concat(),
        ["uncommitted ", "redb"].concat(),
    ] {
        assert!(
            !storage_db_source.contains(&removed),
            "removed poison/cap wording `{removed}` survives"
        );
    }
    for item in [
        "not a promise about the\n/// selected backend's physical bytes. Provisional defaults match \
         `spec/durability.md` §8;\n/// configurable per \
         [`Database::create_with_limits`]/[`Database::open_with_limits`].\n#[derive(Clone, Copy, \
         Debug)]\npub struct WriteLimits {",
        "uncommitted write transaction without their counters having landed — the same \"poison,\n    \
         /// don't roll back the call's own writes, let `commit()` refuse\" contract every other \
         poison\n    /// reason uses.\n    CounterFlushFailed(&'static str),",
        "already landed in the uncommitted write\n    /// transaction. Unlike `MissingEndpoint`",
        "structurally exists but its counter contribution may be partial.\n    \
         CounterResourceFailed(grax_core::ResourceLimit),",
        "specific call already made stay in the uncommitted write transaction, but `commit()` \
         will\n    /// now refuse",
        "already landed in the uncommitted\n    /// write transaction, but `commit()` will refuse — \
         durability.md §5).\n    fn charge(&self, cost: WriteCost) -> Result<(), StorageError> {",
    ] {
        assert_eq!(
            storage_db_source.matches(item).count(),
            1,
            "poison/cap wording `{item}`"
        );
    }
    let index_note = storage_db_source
        .find("stay in the uncommitted write transaction, but `commit()` will")
        .unwrap();
    let index_poison = storage_db_source.find("fn poison_index_encoding(").unwrap();
    assert!(index_note < index_poison);
    assert!(method_body(storage_db_source, "poison_index_encoding")
        .contains("*self.poisoned.borrow_mut() = Some(poison);"));

    let charge = method_body(storage_db_source, "charge");
    let position = |needle: &str| {
        charge
            .find(needle)
            .unwrap_or_else(|| panic!("`charge` lacks `{needle}`"))
    };
    let mutation_cap = position("if new_mutations > self.limits.max_write_mutations");
    let byte_cap = position("|| new_bytes > self.limits.max_write_bytes");
    let poisoned = position("Some(PoisonReason::WriteTooLarge(reason.clone()));");
    let refused = position("return Err(StorageError::WriteTooLarge { reason });");
    let mutations_recorded = position("self.mutation_count.set(new_mutations);");
    let bytes_recorded = position("self.byte_count.set(new_bytes);");
    assert!(mutation_cap < byte_cap && byte_cap < poisoned);
    assert!(poisoned < refused && refused < mutations_recorded && refused < bytes_recorded);
}

/// Phase R Slice 8h1-C11: the effects contract names the durable commit point, and the only effects
/// dispatch is inside `commit_inner`, after the single selected-session commit, so a rolled-back or
/// failed commit returns before any dispatch.
fn assert_slice8h1_commit_effects() {
    let storage_db_source = include_str!("../src/db.rs");
    assert!(!storage_db_source.contains(&["atomic with the ", "redb commit"].concat()));
    let note = storage_db_source
        .find("a cache mutation cannot be made atomic with the durable commit; it")
        .expect("CommitEffects names the durable commit point");
    let effects = storage_db_source
        .find("#[derive(Debug, Clone, Default)]\npub struct CommitEffects {")
        .expect("CommitEffects declaration");
    assert!(note < effects);
    assert!(!storage_db_source[note..effects].contains("\n\n"));

    assert_eq!(storage_db_source.matches(".consume(").count(), 1);
    let terminal = method_body(storage_db_source, "commit_inner");
    let committed = terminal
        .find(".commit()?;")
        .expect("single selected-session commit");
    let dispatched = terminal
        .find("self.effects_sink.consume(CommitEffects {")
        .expect("effects are dispatched from commit_inner");
    assert!(committed < dispatched);
}

/// Phase R Slice 8h1-C12: dictionary lookup names the durable dictionary tables as the authority
/// and fallback, the cache-only lookup stays cache-only, and the `StoreCatalog` fast-path note stays
/// on its declaration. Catalog publication wording is separately owned and not asserted here.
fn assert_slice8h1_catalog_lookup() {
    let catalog_source = include_str!("../src/catalog.rs");
    for removed in [
        ["authoritative ", "redb dictionary tables"].concat(),
        ["never touches ", "redb"].concat(),
        ["avoids the ", "redb table read"].concat(),
    ] {
        assert!(
            !catalog_source.contains(&removed),
            "removed catalog-lookup wording `{removed}` survives"
        );
    }
    for item in [
        "interning during a `WriteTxn` writes the\n//!   authoritative durable dictionary tables \
         directly",
        "/// Cache-only lookup (never touches the durable tables). `None` means \"unknown to the \
         cache\",",
        "/// never panics before the durable fallback (Slice 04c).\n    pub fn get_id(&self, kind: \
         DictKind, name: &str) -> Option<u32> {\n        \
         lock_maps(self.maps(kind)).fwd.get(name).copied()\n    }",
        "a cache hit avoids the durable table read; a miss\n/// falls back to the durable \
         dictionary tables, so the cache can never become authoritative.\npub struct \
         StoreCatalog<'a, 't> {",
    ] {
        assert_eq!(
            catalog_source.matches(item).count(),
            1,
            "catalog-lookup wording `{item}`"
        );
    }
}

/// Phase R Slice 8h1-C13: dictionary publication is described as happening after the write
/// transaction's durable commit, and that ordering is pinned: the isolated `DictCache::publish` runs
/// after the single selected-session commit and before effects dispatch. The catalog source retires
/// its whole naming row.
fn assert_slice8h1_catalog_publication() {
    let catalog_source = include_str!("../src/catalog.rs");
    let storage_db_source = include_str!("../src/db.rs");
    assert!(
        !catalog_source.to_ascii_lowercase().contains("redb"),
        "catalog.rs must carry no engine spelling after 8h1-C12/C13"
    );
    assert!(catalog_source.contains(
        "it is called from `WriteTxn::commit` **after** the write\n//!   transaction has durably \
         committed and **before** the one post-commit scheduler wake"
    ));
    assert_eq!(
        catalog_source
            .matches(
                "publication operation, never around the durable commit / effects / the wake.\n    \
                 pub fn publish(&self, kind: DictKind, name: &str, id: u32) {"
            )
            .count(),
        1
    );
    assert!(catalog_source.contains(
        "This runs in\n    /// `WriteTxn::commit` after the write transaction has durably committed"
    ));
    assert!(method_body(catalog_source, "publish").contains("std::panic::catch_unwind("));

    assert!(!storage_db_source.contains(&["fired after ", "redb has durably"].concat()));
    let panic_note = storage_db_source
        .find("fired after the write\n    /// transaction has durably committed, using the crate-only")
        .expect("publication-panic proof names the durable commit point");
    let panic_proof = storage_db_source
        .find("fn injected_cache_publish_panic_is_isolated_and_leaves_cache_safely_behind(")
        .expect("publication-panic proof");
    assert!(panic_note < panic_proof);
    assert!(!storage_db_source[panic_note..panic_proof].contains("\n\n"));

    let terminal = method_body(storage_db_source, "commit_inner");
    let committed = terminal.find(".commit()?;").unwrap();
    let published = terminal.find("self.dict.publish(").unwrap();
    let dispatched = terminal.find("self.effects_sink.consume(").unwrap();
    assert!(committed < published && published < dispatched);
}

/// Phase R Slice 8h1-C14: the name-aware CREATE/DROP INDEX auto-commit primitives describe one write
/// transaction, and each still begins one write, registers inside it, commits exactly once, and
/// returns the registration only after that commit.
fn assert_slice8h1_ddl_primitives() {
    let storage_db_source = include_str!("../src/db.rs");
    for removed in [
        ["**one** ", "redb write transaction"].concat(),
        ["Slice 14c): in **one** ", "redb"].concat(),
    ] {
        assert!(
            !storage_db_source.contains(&removed),
            "removed DDL-primitive wording `{removed}` survives"
        );
    }
    for (note, primitive, registration) in [
        (
            "Slice 04a, ADR-041/048/060): in\n    /// **one** write transaction — a single `WriteGate` \
             acquisition —",
            "create_index_named",
            "w.create_index_named_impl(label, prop)?;",
        ),
        (
            "Slice 14c): in **one**\n    /// write transaction — a single `WriteGate` acquisition \
             —",
            "drop_index_registered",
            "w.drop_index_registered_impl(label, prop)?;",
        ),
    ] {
        let note_at = storage_db_source
            .find(note)
            .unwrap_or_else(|| panic!("`{primitive}` names one write transaction"));
        let declaration = storage_db_source
            .find(&format!("    pub fn {primitive}("))
            .unwrap();
        assert!(note_at < declaration);
        assert!(!storage_db_source[note_at..declaration].contains("\n\n"));
        let body = method_body(storage_db_source, primitive);
        let steps = [
            "let w = self.begin_write()?;",
            registration,
            "w.commit()?;",
            "Ok(registration)",
        ];
        let positions = steps
            .iter()
            .map(|step| {
                assert_eq!(body.matches(step).count(), 1, "`{step}` once in {primitive}");
                body.find(step).unwrap()
            })
            .collect::<Vec<_>>();
        assert!(
            positions.windows(2).all(|pair| pair[0] < pair[1]),
            "{primitive} order {steps:?}"
        );
    }
}

/// Phase R Slice 8h1-C15: the process-local path registry describes the selected backend's own file
/// lock and `DatabaseBusy` without naming the engine, keeps its `.graxdb` fixtures, and still
/// refuses a held canonical identity before registering it and releases it on drop.
fn assert_slice8h1_lock_identity() {
    let lock_source = include_str!("../src/lock.rs");
    let storage_db_source = include_str!("../src/db.rs");
    assert_eq!(lock_source.matches("join(\"database.graxdb\")").count(), 2);
    assert_engine_free("grax-storage/src/lock.rs", lock_source);
    assert_eq!(
        storage_db_source
            .matches("with_file_name(\"lock-symlink-alias.graxdb\")")
            .count(),
        1
    );
    for note in [
        "governor): the\n//! selected backend's own inode-based file lock already blocks",
        "re-locking what the selected backend already locks — it adds three things\n//! the backend \
         does not provide:",
        "instead of the backend's raw lock-acquisition\n//!    error;",
        "is rejected before even touching the\n//!    backend;",
    ] {
        assert_eq!(
            lock_source.matches(note).count(),
            1,
            "lock-identity wording `{note}`"
        );
    }

    let acquire = method_body(item_block(lock_source, "impl PathLock {"), "acquire");
    let steps = [
        "let canonical = target.lock_identity().to_path_buf();",
        "if map.contains_key(&canonical) {",
        "return Err(StorageError::DatabaseBusy { path: canonical });",
        "map.insert(",
    ];
    let positions = steps
        .iter()
        .map(|step| {
            assert_eq!(
                acquire.matches(step).count(),
                1,
                "`{step}` once in PathLock::acquire"
            );
            acquire.find(step).unwrap()
        })
        .collect::<Vec<_>>();
    assert!(
        positions.windows(2).all(|pair| pair[0] < pair[1]),
        "PathLock::acquire order {steps:?}"
    );
    assert!(item_block(lock_source, "impl Drop for PathLock {")
        .contains("registry().lock().unwrap().remove(&self.canonical);"));
}

/// Phase R Slice 8h1-C16: local write-backed reads describe the selected write transaction and a
/// typed ingest policy rather than a raw engine transaction. Only the two truthful raw-transaction
/// facts remain engine-named, each pinned inside its own item's documentation (`LocalRead`'s
/// historical audit note and `IndexJobRead`'s escape-boundary note). 8h1-C24 retired `read.rs`'s
/// former segment-ordering engine line, so these two selected-implementation facts are its only
/// engine lines.
fn assert_slice8h1_local_reads() {
    let read_source = include_str!("../src/read.rs");
    let storage_db_source = include_str!("../src/db.rs");
    let doc_of = |start: &str, declaration: &str| {
        let begin = read_source.find(start).expect("item doc start");
        let end = read_source.find(declaration).expect("item declaration");
        assert!(begin < end && !read_source[begin..end].contains("\n\n"));
        &read_source[begin..end]
    };
    let local_read_doc = doc_of(
        "/// A transaction-local read product borrowing one live write transaction.",
        "pub struct LocalRead<'txn> {",
    );
    let index_job_read_doc = doc_of(
        "/// A narrow, unguarded read capability limited to exactly the index/job-catalog surface the",
        "pub(crate) struct IndexJobRead<'txn> {",
    );
    for (raw_line, doc) in READ_RS_RAW_TRANSACTION_LINES
        .iter()
        .zip([local_read_doc, index_job_read_doc])
    {
        assert_eq!(
            read_source
                .lines()
                .filter(|line| line.trim() == *raw_line)
                .count(),
            1,
            "raw-transaction fact `{raw_line}` occurs once in read.rs"
        );
        assert_eq!(
            doc.lines().filter(|line| line.trim() == *raw_line).count(),
            1,
            "raw-transaction fact `{raw_line}` is pinned to its item"
        );
    }
    let engine_lines = read_source
        .lines()
        .filter(|line| line.to_ascii_lowercase().contains("redb"))
        .map(str::trim)
        .collect::<Vec<_>>();
    // 8h1-C24 retired `read.rs`'s last other engine line (its segment-ordering note).
    assert_eq!(
        engine_lines, READ_RS_RAW_TRANSACTION_LINES,
        "read.rs engine lines: {engine_lines:?}"
    );

    assert!(local_read_doc.contains(
        "even when the selected write transaction happens to\n/// provide stronger auto traits."
    ));
    assert!(read_source.contains("    _not_send_or_sync: PhantomData<Rc<()>>,\n"));
    let policy = method_body(read_source, "check_ingest_policy");
    assert!(policy.contains(
        "if self.ingest_active.get() {\n            return Err(StorageError::BulkIngestActive);"
    ));
    let policy_note = read_source
        .find("relying on whichever second table-open the active ingest batch happens to conflict with:")
        .expect("ingest policy note");
    assert!(
        policy_note
            < read_source
                .find("pub(crate) fn check_ingest_policy(&self)")
                .unwrap()
    );

    assert!(!storage_db_source.contains(&["whichever ", "redb table"].concat()));
    let local_read_note = storage_db_source
        .find("prior behavior of relying on whichever table happened to already be open inside")
        .expect("WriteTxn::local_read policy note");
    let local_read = storage_db_source
        .find("pub fn local_read(&self) -> LocalRead<'_> {")
        .expect("WriteTxn::local_read");
    assert!(local_read_note < local_read);
    assert!(!storage_db_source[local_read_note..local_read].contains("\n\n"));
}

/// Phase R Slice 8h1-C17: snapshot admission is described as reserve-before-open without naming the
/// engine, the fast pre-check paraphrases durability §5 instead of quoting it, and the pinned order
/// is reserve (cap-checked under one lock) -> open the selected snapshot -> record `commit_seq` ->
/// hand slot ownership to the pin.
fn assert_slice8h1_snapshot_admission() {
    let registry_source = include_str!("../src/registry.rs");
    let storage_db_source = include_str!("../src/db.rs");
    assert!(
        !registry_source.to_ascii_lowercase().contains("redb"),
        "registry.rs must carry no engine spelling after 8h1-C17"
    );
    let paraphrase =
        "(durability.md §5: exceeding `max_open_read_txns` returns `Busy` before\n    \
                      /// another snapshot is opened).";
    assert_eq!(registry_source.matches(paraphrase).count(), 1);
    let pre_check_doc = &registry_source[registry_source
        .find("/// Fast pre-check — not authoritative under races")
        .unwrap()
        ..registry_source
            .find("pub fn read_admission_would_block(&self) -> bool {")
            .unwrap()];
    assert!(
        !pre_check_doc.contains('"'),
        "the pre-check paraphrases rather than quotes §5"
    );
    assert!(method_body(registry_source, "read_admission_would_block")
        .contains("self.read_count.load(Ordering::Relaxed) >= self.max_open_read_txns"));
    assert!(registry_source.contains(
        "/// Reserve a read slot **before** a snapshot is opened (Slice 01 admission ordering,"
    ));
    assert!(registry_source
        .contains("can never transiently open more snapshots\n    /// than `max_open_read_txns`."));
    let reserve = method_body(registry_source, "reserve_read");
    let ordered = |body: &str, steps: &[&str], label: &str| {
        let positions = steps
            .iter()
            .map(|step| {
                assert_eq!(body.matches(step).count(), 1, "`{step}` once in {label}");
                body.find(step).unwrap()
            })
            .collect::<Vec<_>>();
        assert!(
            positions.windows(2).all(|pair| pair[0] < pair[1]),
            "{label} order {steps:?}"
        );
    };
    ordered(
        reserve,
        &[
            "let mut map = self.open.lock().unwrap();",
            "if self.read_count.load(Ordering::Relaxed) >= self.max_open_read_txns {",
            "return Err(StorageError::Busy {",
            "map.insert(",
            "self.read_count.fetch_add(1, Ordering::Relaxed);",
        ],
        "TxnRegistry::reserve_read",
    );

    for removed in [
        ["**before** touching ", "redb"].concat(),
        ["more ", "redb snapshots"].concat(),
        ["open the ", "redb snapshot"].concat(),
        ["opening a ", "redb snapshot"].concat(),
        ["*before* the ", "redb snapshot"].concat(),
    ] {
        assert!(
            !storage_db_source.contains(&removed),
            "removed admission wording `{removed}` survives"
        );
    }
    for note in [
        "slot **before** touching the\n    /// backend, so concurrent callers can never transiently \
         open more snapshots than the cap; (2)\n    /// open the selected snapshot;",
        "`max_open_read_txns` **before** opening a snapshot (fast pre-check)",
        "// A slot is reserved *before* the snapshot is opened;",
    ] {
        assert_eq!(
            storage_db_source.matches(note).count(),
            1,
            "admission wording `{note}`"
        );
    }
    ordered(
        method_body(storage_db_source, "lease_snapshot"),
        &[
            "self.core.txn_registry.reserve_read()?;",
            "self.core.owner.begin_read()?;",
            "self.core.txn_registry.record_commit_seq(reg_id, commit_seq);",
            "guard.into_pin(Arc::clone(&self.core));",
        ],
        "Database::lease_snapshot",
    );
}

/// Phase R Slice 8h1-C18: the encoded-key cap is explained through the selected backend's key limit
/// rather than the engine by name, and the cap itself and its final-encoded-length rejection are
/// unchanged.
fn assert_slice8h1_encoded_ordering() {
    let order_key_source = include_str!("../src/order_key.rs");
    assert!(
        !order_key_source.to_ascii_lowercase().contains("redb"),
        "order_key.rs must carry no engine spelling after 8h1-C18"
    );
    assert_eq!(
        order_key_source
            .matches(
                "confirmed against the\n/// selected backend's actual key limit in P0B). Measured \
                 on the **final encoded** bytes, not the\n/// source value's size.\npub const \
                 MAX_INDEX_KEY_BYTES: usize = 2048;"
            )
            .count(),
        1
    );
    assert!(method_body(order_key_source, "encode").contains(
        "if bytes.len() > MAX_INDEX_KEY_BYTES {\n        return Err(OrderKeyError::TooLarge {"
    ));
}

/// Phase R Slice 8h1-C19: the owned property-index/job result records say they hold no
/// selected-engine guard or borrow, and each note stays on its owned, derived-trait record.
fn assert_slice8h1_property_index_records() {
    let prop_index_source = include_str!("../src/prop_index.rs");
    assert!(
        !prop_index_source.to_ascii_lowercase().contains("redb"),
        "prop_index.rs must carry no engine spelling after 8h1-C19"
    );
    for (note, declaration) in [
        (
            "holds no selected-engine guard or borrow, and derives the ordinary owned",
            "#[derive(Clone, Debug, PartialEq)]\npub struct IndexRegistration {",
        ),
        (
            "plain owned domain values, no\n/// selected-engine guard or borrow.",
            "#[derive(Clone, Debug, PartialEq)]\npub struct IndexJobProjection {",
        ),
    ] {
        let note_at = prop_index_source.find(note).expect("record note");
        let declaration_at = prop_index_source
            .find(declaration)
            .expect("record declaration");
        assert!(note_at < declaration_at);
        assert!(!prop_index_source[note_at..declaration_at].contains("\n\n"));
    }
}

/// Phase R Slice 8h1-C20: the persisted schema, version, and tamper-seam descriptions no longer
/// conflate Grax identity with the engine's file format or write path. The one engine-named line
/// left in `tables.rs` is the module-doc fact locating the persisted layout in the selected
/// implementation, and that module really owns the table definitions.
fn assert_slice8h1_schema_identity() {
    let tables_source = include_str!("../src/tables.rs");
    let definitions_source = include_str!("../src/kv/redb/definitions.rs");
    let storage_db_source = include_str!("../src/db.rs");
    let module_doc = tables_source
        .lines()
        .take_while(|line| line.starts_with("//!"))
        .collect::<Vec<_>>();
    assert_eq!(
        module_doc
            .iter()
            .filter(|line| line.trim() == TABLES_RS_SELECTED_LAYOUT_LINE)
            .count(),
        1,
        "the selected-layout fact is in the tables.rs module doc"
    );
    let engine_lines = tables_source
        .lines()
        .filter(|line| line.to_ascii_lowercase().contains("redb"))
        .map(str::trim)
        .collect::<Vec<_>>();
    assert_eq!(engine_lines, [TABLES_RS_SELECTED_LAYOUT_LINE]);
    assert!(definitions_source.contains("TableDefinition"));
    assert!(
        tables_source.contains("P0B `spike-report.md`). The persisted table layout itself (B + E)")
    );
    assert!(tables_source.contains(
        "/// The Grax on-disk schema/codec version (distinct from the selected backend's file \
         format)."
    ));
    let version_note = tables_source
        .find("/// The Grax on-disk schema/codec version")
        .unwrap();
    let version = tables_source
        .find("pub const SCHEMA_VERSION: u32 = 2;")
        .expect("schema version 2 is unchanged");
    assert!(version_note < version);
    assert!(!tables_source[version_note..version].contains("\n\n"));

    assert!(!storage_db_source.contains(&["raw ", "redb write"].concat()));
    let seam_note = storage_db_source
        .find("cancellation with a raw backend\n    /// write.")
        .expect("tamper seam names a raw backend write");
    let seam = storage_db_source
        .find("pub fn tamper_schema_version_for_test(")
        .unwrap();
    assert!(seam_note < seam && !storage_db_source[seam_note..seam].contains("\n\n"));
    let body = method_body(storage_db_source, "tamper_schema_version_for_test");
    let steps = [
        "let w = self.begin_write()?;",
        "CfId::Meta,",
        "LogicalValue::Utf8(M_SCHEMA_VERSION),",
        "w.commit()?;",
    ];
    let positions = steps
        .iter()
        .map(|step| {
            assert_eq!(
                body.matches(step).count(),
                1,
                "`{step}` once in the tamper seam"
            );
            body.find(step).unwrap()
        })
        .collect::<Vec<_>>();
    assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(body.contains("w.session().blind_put("));
}

/// Phase R Slice 8h1-C21: the public `AdjCursor` export contract describes a live owned
/// selected-engine range rather than naming the engine, next to its unchanged opaque/pinned
/// ownership contract.
fn assert_slice8h1_adj_cursor_export() {
    let lib_source = include_str!("../src/lib.rs");
    assert!(
        !lib_source.to_ascii_lowercase().contains("redb"),
        "lib.rs must carry no engine spelling after 8h1-C21"
    );
    let note = lib_source
        .find("snapshot backing it is a live owned selected-engine range (no full materialization on the\n/// traversal hot path).")
        .expect("AdjCursor export note");
    let pinned = lib_source
        .find("/// **Opaque + pinned (Slice 01 review).** The snapshot backing owns the compile-time-selected neutral")
        .expect("AdjCursor opaque/pinned contract");
    let declaration = lib_source
        .find("pub struct AdjCursor {")
        .expect("AdjCursor");
    assert!(note < pinned && pinned < declaration);
    assert!(!lib_source[note..declaration].contains("\n\n"));
}

/// Shared by the 8h1 C22–C24 maintenance assertions: `steps` occur once each in `body`, in order.
fn assert_steps_in_order(body: &str, steps: &[&str], label: &str) {
    let positions = steps
        .iter()
        .map(|step| {
            assert_eq!(body.matches(step).count(), 1, "`{step}` once in {label}");
            body.find(step).unwrap()
        })
        .collect::<Vec<_>>();
    assert!(
        positions.windows(2).all(|pair| pair[0] < pair[1]),
        "{label} order {steps:?}"
    );
}

/// Phase R Slice 8h1-C22: due/reclamation catalog-state discovery is described through the selected
/// implementation, and its discovery shape is pinned: a fresh snapshot's advisory precheck, then
/// maintenance admission, then a fresh transactional rescan of `Failed` generations.
fn assert_slice8h1_reclamation_discovery() {
    let storage_db_source = include_str!("../src/db.rs");
    assert!(!storage_db_source.contains(
        &[
            "the ",
            "redb implementation\n/// knows only \"fixed 8-byte key"
        ]
        .concat()
    ));
    let note = storage_db_source
        .find(
            "— the selected\n/// implementation knows only \"fixed 8-byte key, bytes value, ascending \
             range,\" never `IndexState`",
        )
        .expect("catalog-state discovery note");
    let scan = storage_db_source
        .find("fn any_catalog_row_in_state(")
        .unwrap();
    assert!(note < scan && !storage_db_source[note..scan].contains("\n\n"));
    assert!(method_body(storage_db_source, "any_catalog_row_in_state")
        .contains("snapshot.traverse(CfId::IndexCatalog, TraversalBounds::UNBOUNDED)?"));
    assert_steps_in_order(
        method_body(storage_db_source, "reclaim_failed_generations_inner"),
        &[
            "let snapshot = self.snapshot_read()?;",
            "if !any_catalog_row_in_state(snapshot.lease(), IndexState::Failed)? {",
            "return Ok(Vec::new());",
            "self.begin_maintenance_write_maybe_controlled(cancel)?;",
            "Self::run_reclaim_admitted_phase(w)",
        ],
        "reclaim_failed_generations_inner",
    );
    assert!(method_body(storage_db_source, "run_reclaim_admitted_phase")
        .contains("scan_catalog_ids_by_state(&batch, IndexState::Failed)?"));
}

/// Phase R Slice 8h1-C23: terminal-history pruning counts terminal jobs through the selected
/// implementation's scan without naming the engine, counts only terminal jobs, and keeps the
/// advisory precheck -> maintenance admission -> fresh transactional rescan shape.
fn assert_slice8h1_terminal_pruning() {
    let storage_db_source = include_str!("../src/db.rs");
    assert!(
        !storage_db_source.contains(&["the ", "redb implementation knows only \"u32 key"].concat())
    );
    let note = storage_db_source
        .find(
            "— the selected implementation knows only \"u32\n/// key, bytes value, ascending range,\" \
             never `JobStatus` or terminality.",
        )
        .expect("terminal-history count note");
    let count = storage_db_source
        .find("fn terminal_index_job_count(snapshot: &SnapshotLease)")
        .unwrap();
    assert!(note < count && !storage_db_source[note..count].contains("\n\n"));
    let body = method_body(storage_db_source, "terminal_index_job_count");
    assert!(body.contains("snapshot.traverse(CfId::IndexJobs, TraversalBounds::UNBOUNDED)?"));
    assert!(body.contains("if job.status.is_terminal() {"));
    assert_steps_in_order(
        method_body(storage_db_source, "prune_index_job_history_inner"),
        &[
            "let snapshot = self.snapshot_read()?;",
            "if terminal_index_job_count(snapshot.lease())? <= u64::from(cap) {",
            "return Ok(0);",
            "self.begin_maintenance_write_maybe_controlled(cancel)?;",
            "Self::run_prune_admitted_phase(w, cap)",
        ],
        "prune_index_job_history_inner",
    );
    assert!(method_body(storage_db_source, "run_prune_admitted_phase")
        .contains("scan_terminal_index_job_ids(&batch)?"));
}

/// Phase R Slice 8h1-C24: one invariant across the read and dispatch seams — the segment executor's
/// fresh job/catalog reread through the type-limited `IndexJobRead` completes before either
/// dispatch arm opens its mutation batch — explained through the selected backend's table-open
/// restriction without naming the engine.
fn assert_slice8h1_segment_prebatch_ordering() {
    let storage_db_source = include_str!("../src/db.rs");
    let read_source = include_str!("../src/read.rs");
    assert!(!storage_db_source.contains(&["and ", "redb refuses two simultaneous opens"].concat()));
    assert!(!read_source.contains(&["redb", "'s \"table already opened\" error"].concat()));
    assert!(storage_db_source.contains(
        "fields, and the selected backend refuses two simultaneous opens of the same table within \
         one\n/// transaction — so the batch must not exist yet when either read runs."
    ));
    assert!(read_source.contains(
        "failed at runtime with\n/// the selected backend's \"table already opened\" error"
    ));
    let impl_note = read_source
        .find("the selected backend's \"table already opened\" error")
        .unwrap();
    let job_read_impl = read_source.find("impl<'txn> IndexJobRead<'txn> {").unwrap();
    assert!(impl_note < job_read_impl && !read_source[impl_note..job_read_impl].contains("\n\n"));
    assert!(
        item_block(read_source, "impl<'txn> IndexJobRead<'txn> {").contains("fn index_catalog(")
    );

    let segment = method_body(storage_db_source, "run_index_job_segment_txn");
    let (create_arm, drop_arm) = segment
        .split_once("JobKind::Drop => {")
        .expect("both dispatch arms");
    let reread = segment
        .find("let view = IndexJobRead::new(session.local_read());")
        .unwrap();
    let job = segment.find("view.index_job(job_id)?").unwrap();
    assert!(reread < job && job < create_arm.find("JobKind::Create => {").unwrap());
    assert_steps_in_order(
        create_arm,
        &[
            "create_segment_active_row(&view, job_id, &job)?",
            "session.mutation_batch()?;",
            "run_create_segment(&mut tables,",
        ],
        "run_index_job_segment_txn create arm",
    );
    assert_steps_in_order(
        drop_arm,
        &[
            "drop_segment_active_row(&view, job_id, &job)?",
            "session.mutation_batch()?;",
            "run_drop_segment(&mut tables,",
        ],
        "run_index_job_segment_txn drop arm",
    );
    for reread in ["create_segment_active_row", "drop_segment_active_row"] {
        let body = method_body(storage_db_source, reread);
        assert!(
            body.contains("view.index_catalog("),
            "{reread} rereads the catalog row"
        );
        assert!(!body.contains("mutation_batch("), "{reread} opens no batch");
    }
}

/// Every trimmed line of `source` that names the selected engine, case-insensitively, in file
/// order. Comparing this whole list against a pinned array fixes both membership and multiplicity,
/// so a new engine line cannot enter a closed evidence file unreviewed.
fn engine_lines_of(source: &str) -> Vec<&str> {
    source
        .lines()
        .map(str::trim)
        .filter(|line| line.to_ascii_lowercase().contains("redb"))
        .collect()
}

/// Phase R Slice 8h2-C1: the bulk-ingest read-policy proof describes the typed Grax policy that
/// replaced an incidental backend table-open conflict, so the historical contrast survives while
/// the file names no engine at all.
fn assert_slice8h2_bulk_ingest() {
    let ingest_source = include_str!("ingest_batch.rs");
    assert!(
        engine_lines_of(ingest_source).is_empty(),
        "ingest_batch.rs engine lines: {:?}",
        engine_lines_of(ingest_source)
    );
    let doc_start = ingest_source
        .find("/// The documented boundary on `WriteTxn::ingest`/`local_read`")
        .expect("ingest policy doc");
    let declaration = ingest_source
        .find(
            "fn ingest_captured_read_view_during_batch_fails_with_typed_policy_not_silently_stale(",
        )
        .expect("ingest policy test");
    assert!(doc_start < declaration);
    let doc = &ingest_source[doc_start..declaration];
    assert!(!doc.contains("\n\n"));
    assert_eq!(
        doc.matches(
            "incidental backend table-open conflict (that engine-message assertion is exactly \
             what this test used"
        )
        .count(),
        1,
        "the neutral historical contrast is pinned to the ingest policy proof"
    );
    assert!(doc.contains("`StorageError::BulkIngestActive` (RDB-R-BR05)"));
}

/// Phase R Slice 8h2-C2: the DDL atomicity matrix's four product terminals — the mutation-boundary
/// chain, the post-commit order, the durable-commit matrix leg, and the effects barrier — name no
/// engine, and the file's remaining engine lines are exactly the thirteen truthful selected facts,
/// each pinned to the item that owns it.
fn assert_slice8h2_ddl_evidence() {
    let ddl_source = include_str!("phase5_ddl.rs");
    assert_eq!(
        engine_lines_of(ddl_source),
        DDL_SELECTED_ENGINE_LINES,
        "phase5_ddl.rs engine lines"
    );
    for neutral in [
        "//! (`intern label → intern property key → register definition/catalog/job → durable commit`),",
        "//! **04c (post-commit cache/wake ordering):** the one successful order is `durable commit → dictionary",
        "// 4. Failure at the durable commit after every logical mutation was accepted.",
        "// At this barrier the durable commit has landed and the overlay has been published, so the retained",
    ] {
        assert_eq!(
            ddl_source
                .lines()
                .filter(|line| line.trim() == neutral)
                .count(),
            1,
            "neutral DDL terminal `{neutral}`"
        );
    }

    // The `kv::redb` implementation identity is a module-documentation fact, ahead of every item.
    let first_item_fn = ddl_source.find("\n    fn ").expect("first module item");
    assert!(
        ddl_source.find(DDL_SELECTED_ENGINE_LINES[0]).unwrap() < first_item_fn,
        "the `kv::redb` identity fact sits in the module documentation"
    );

    let doc_of = |declaration: &str| -> &str {
        let decl = ddl_source
            .find(declaration)
            .unwrap_or_else(|| panic!("declaration `{declaration}`"));
        let start = ddl_source[..decl].rfind("\n\n").map_or(0, |idx| idx + 2);
        &ddl_source[start..decl]
    };
    for (raw_line, declaration) in [
        (
            DDL_SELECTED_ENGINE_LINES[1],
            "fn assert_no_wake_or_leaked_writer(",
        ),
        (
            DDL_SELECTED_ENGINE_LINES[2],
            "fn assert_no_wake_or_leaked_writer(",
        ),
        (
            DDL_SELECTED_ENGINE_LINES[3],
            "fn assert_failed_attempt_left_handle_clean(",
        ),
        (
            DDL_SELECTED_ENGINE_LINES[4],
            "fn assert_failed_attempt_left_handle_clean(",
        ),
        (
            DDL_SELECTED_ENGINE_LINES[5],
            "fn run_commit_backend_failure_scenario(",
        ),
        (
            DDL_SELECTED_ENGINE_LINES[12],
            "fn run_drop_commit_backend_failure_scenario(",
        ),
    ] {
        assert_eq!(
            doc_of(declaration)
                .lines()
                .filter(|line| line.trim() == raw_line)
                .count(),
            1,
            "selected fact `{raw_line}` is pinned to the documentation of `{declaration}`"
        );
    }
    for (raw_line, owner) in [
        (
            DDL_SELECTED_ENGINE_LINES[6],
            "run_commit_backend_failure_scenario",
        ),
        (
            DDL_SELECTED_ENGINE_LINES[7],
            "run_commit_backend_failure_scenario",
        ),
        (
            DDL_SELECTED_ENGINE_LINES[8],
            "run_commit_backend_failure_scenario",
        ),
        (
            DDL_SELECTED_ENGINE_LINES[9],
            "run_commit_backend_failure_scenario",
        ),
        (
            DDL_SELECTED_ENGINE_LINES[10],
            "run_commit_backend_failure_scenario",
        ),
        (DDL_SELECTED_ENGINE_LINES[11], "run_drop_write_cap_scenario"),
    ] {
        assert_eq!(
            method_body(ddl_source, owner)
                .lines()
                .filter(|line| line.trim() == raw_line)
                .count(),
            1,
            "selected fact `{raw_line}` is pinned to `{owner}`"
        );
    }
}

/// Phase R Slice 8h2-C4: the crash gate's hard-abort model and single-commit atomicity are stated
/// as the Grax contracts they are — the Mutation Coordinator's one durable commit, not an engine
/// property — while the abort mechanics, ADR-036 ground truth, and disk-full leg are untouched and
/// the neutralization never drifts into a physical power-loss claim.
fn assert_slice8h2_crash_evidence() {
    let crash_source = include_str!("crash.rs");
    assert!(
        engine_lines_of(crash_source).is_empty(),
        "crash.rs engine lines: {:?}",
        engine_lines_of(crash_source)
    );
    for neutral in [
        "//! and **hard-aborts** (`process::abort()` — no destructors, no graceful database close, faithfully a",
        "//! Mutation Coordinator writes them all in one durable commit, so that commit is all-or-nothing).",
    ] {
        assert_eq!(
            crash_source
                .lines()
                .filter(|line| line.trim() == neutral)
                .count(),
            1,
            "neutral crash wording `{neutral}`"
        );
    }
    let lowered = crash_source.to_ascii_lowercase();
    assert!(
        !lowered.contains("power loss") && !lowered.contains("power-loss"),
        "the crash gate models a hard abort, never physical power-loss qualification"
    );
    for preserved in [
        "//! **Ground truth is the reopened, persisted state (`commit_seq` + data), never a log stream**",
        "//! left (a torn `create_edge` must leave zero of its adjacency/pair/degree/self-loop entries — the",
    ] {
        assert!(
            crash_source.contains(preserved),
            "crash.rs must keep `{preserved}`"
        );
    }
    assert_eq!(crash_source.matches("process::abort()").count(), 2);
    assert!(crash_source.contains("fn disk_full_mid_commit_leaves_consistent_db()"));
}

/// Phase R Slice 8h2-C5: the backfill cost is described as one index-entry insertion per entry
/// rather than an engine operation, with the segment commit policy, the workload constants, and the
/// suite's ignored status untouched by the wording edit.
fn assert_slice8h2_index_stress_evidence() {
    let stress_source = include_str!("stress_index.rs");
    assert!(
        engine_lines_of(stress_source).is_empty(),
        "stress_index.rs engine lines: {:?}",
        engine_lines_of(stress_source)
    );
    assert_eq!(
        stress_source
            .lines()
            .filter(|line| line.trim()
                == "//    This is the CREATE INDEX cost — a full label scan + per-node encode + one index insertion per entry,")
            .count(),
        1,
        "neutral backfill cost wording"
    );
    assert!(stress_source.contains(
        "//    committed segment by segment so it never holds one unbounded write open."
    ));
    let backfill = method_body(stress_source, "stress_index_backfill_throughput");
    assert!(backfill.contains("const N: u64 = 500_000;"));
    assert!(backfill.contains("const SEGMENT: u64 = 10_000;"));
    assert_eq!(
        stress_source.matches("#[ignore]").count(),
        8,
        "the stress rig stays entirely ignored"
    );
}

/// Phase R Slice 8h2-C6: the cross-process gate attributes the inode lock to the selected redb
/// implementation rather than letting the engine stand for Grax, keeping that truthful fact as the
/// file's only engine line, pinned to the module documentation, and weakening no part of the
/// uniform busy contract it maps onto.
fn assert_slice8h2_cross_process_locking() {
    let multiprocess_source = include_str!("multiprocess.rs");
    assert_eq!(
        engine_lines_of(multiprocess_source),
        [MULTIPROCESS_SELECTED_ENGINE_LINE],
        "multiprocess.rs engine lines"
    );
    let fact = multiprocess_source
        .find(MULTIPROCESS_SELECTED_ENGINE_LINE)
        .expect("selected inode-lock fact");
    let first_item = multiprocess_source
        .find("#![cfg(unix)]")
        .expect("crate attribute");
    assert!(
        fact < first_item,
        "the selected inode-lock fact sits in the module documentation"
    );
    assert!(multiprocess_source.contains(
        "//! cross-process inode lock is mapped to the uniform busy contract). The symlink-alias case is"
    ));
    assert!(multiprocess_source.contains("StorageError::DatabaseBusy"));
    assert!(multiprocess_source.contains("fn second_process_and_symlink_alias_get_database_busy("));
    assert!(multiprocess_source.contains("hold_db_child_entrypoint"));
}

/// Phase R Slice 8h2-C3: the failed-commit wake contract is stated as the product guarantee it is
/// ("the wake is emitted strictly after `commit()` returns Ok"), leaving redb's own
/// reopen-after-failed-commit contract as the file's single engine line, pinned inside the
/// transient-recovery proof whose recovery convention depends on it.
fn assert_slice8h2_scheduler_evidence() {
    let scheduler_source = include_str!("index_scheduler.rs");
    assert_eq!(
        engine_lines_of(scheduler_source),
        [SCHEDULER_SELECTED_ENGINE_LINE],
        "index_scheduler.rs engine lines"
    );
    assert_eq!(
        method_body(
            scheduler_source,
            "scheduler_backs_off_on_transient_failure_without_false_terminal_state_then_recovers",
        )
        .lines()
        .filter(|line| line.trim() == SCHEDULER_SELECTED_ENGINE_LINE)
        .count(),
        1,
        "the reopen-after-failed-commit contract is pinned to the transient-recovery proof"
    );
    for neutral in [
        "/// A write whose durable *commit* fails publishes NO post-commit wake: the wake is emitted strictly after",
        "// flags scheduler work inside the txn, but the durable commit fails, so `commit()` returns Err",
    ] {
        assert_eq!(
            scheduler_source
                .lines()
                .filter(|line| line.trim() == neutral)
                .count(),
            1,
            "neutral scheduler wording `{neutral}`"
        );
    }
}

/// Phase R Slice 8h2-C7: the record-size gate no longer borrows the engine's name for its proof
/// subject, while keeping the load-bearing claim that the comparison runs against a genuinely
/// persisted database rather than a synthetic size model.
fn assert_slice8h2_record_size_evidence() {
    let record_size_source = include_str!("phase5_record_size.rs");
    assert!(
        engine_lines_of(record_size_source).is_empty(),
        "phase5_record_size.rs retains no engine line"
    );
    for retained in [
        "//! end-to-end against a real persisted `Database`, comparing the peek result to the number",
        "peek_node_extra_bytes",
        "peek_edge_extra_bytes",
        "RowBatch::accounted_bytes_for",
    ] {
        assert!(
            record_size_source.contains(retained),
            "record-size evidence keeps `{retained}`"
        );
    }
}

/// Phase R Slice 8h2-C8: the unified lifecycle measurement proof names the backend-agnostic
/// contract it actually asserts. The neighbouring selected-physical proof and the stored-byte
/// delegate are explicitly out of scope and must survive the rename untouched.
fn assert_slice8h2_lifecycle_measurement_identity() {
    let measurements_source = include_str!("phase_r_slice7c_measurements.rs");
    assert!(measurements_source.contains(
        "fn unified_live_measurements_preserve_compatibility_values_and_backend_unavailability("
    ));
    assert!(
        !measurements_source.contains(
            "unified_live_measurements_preserve_compatibility_values_and_redb_unavailability"
        ),
        "the engine-named identifier is gone"
    );
    assert!(
        measurements_source.contains("fn selected_redb_physical_bytes_match_the_live_file_length(")
    );
    assert!(measurements_source.contains("backend_stored_bytes"));
}

/// Phase R Slice 8h2-C9: the space-amplification gate states what it measures in backend terms and
/// keeps only the three measured physical findings of the selected engine. The gate constants, the
/// four cases are unchanged by the wording edit; Slice 8j retired the last non-fact engine line.
fn assert_slice8h2_space_amplification_evidence() {
    let space_amp_source = include_str!("space_amp.rs");
    assert_eq!(
        engine_lines_of(space_amp_source),
        SPACE_AMP_SELECTED_ENGINE_LINES,
        "space_amp.rs engine lines"
    );
    for retired in [
        "redb's actually-stored bytes",
        "redb must report backend stored bytes",
        "redb_stored={stored}",
        "redb's stored footprint",
    ] {
        assert!(
            !space_amp_source.contains(retired),
            "retired space-amplification wording `{retired}`"
        );
    }
    for intact in [
        "const FRAMING_GATE: f64 = 3.0;",
        "const FILE_TRIPWIRE: f64 = 6.0;",
        "fn space_amplification_narrow(",
        "fn space_amplification_wide_props(",
        "fn space_amplification_supernode(",
        "fn space_amplification_property_index(",
    ] {
        assert!(
            space_amp_source.contains(intact),
            "space-amplification measurement contract keeps `{intact}`"
        );
    }
}

/// Phase R Slice 8h3-C10: the statement evidence neutralizes only its product-facing
/// durable-commit banner. The seven selected-engine facts, the five raw-oracle prose lines, and
/// the raw oracle's own code are all retained exactly, so the file carries no `8h` residue while
/// the checked raw-table diagnostic stays byte-identical.
fn assert_slice8h3_statement_evidence() {
    let statement_source = include_str!("../../grax-query/tests/phase5_statement.rs");
    assert!(
        !statement_source.contains("but the durable redb commit"),
        "the product-facing durable-commit banner is neutralized"
    );
    assert!(statement_source.contains("but the durable storage commit"));
    // Each retained line is pinned to the item that owns it, exactly once inside that item's own
    // documented boundary -- never by a file-wide `contains`, which would still hold after the line
    // moved to an unrelated proof. The boundary includes the doc block, so a documentation fact and
    // the code it documents cannot drift apart.
    for (owner, owned) in [
        (
            "assert_poisoned_write_lane_permit_released",
            &STATEMENT_SELECTED_ENGINE_LINES[0..3],
        ),
        (
            "assert_write_txn_commit_publishes_in_order",
            &STATEMENT_SELECTED_ENGINE_LINES[3..7],
        ),
    ] {
        let block = documented_fn(statement_source, owner);
        for line in owned {
            assert_eq!(
                block.matches(line).count(),
                1,
                "`{owner}` owns `{line}` exactly once"
            );
        }
    }
    let raw_oracle = documented_fn(statement_source, "assert_exact_ddl_table_contents");
    for line in &STATEMENT_RAW_ORACLE_PROSE_LINES {
        assert_eq!(
            raw_oracle.matches(line).count(),
            1,
            "the raw-table oracle owns `{line}` exactly once"
        );
    }
    // The raw oracle's executable surface is out of scope and must survive untouched.
    for intact in [
        "use redb::ReadableDatabase as _;",
        "use redb::ReadableTable as _;",
        "redb::TableDefinition::new(\"index_by_definition\");",
        "redb::TableDefinition::new(\"index_jobs\");",
        "redb::Database::open(path)",
    ] {
        assert!(
            raw_oracle.contains(intact),
            "the exact raw-table oracle keeps `{intact}`"
        );
    }
}

/// Phase R Slice 8h3-C11: the durable-failure evidence neutralizes its two product terms — the
/// one-commit assertion message and the per-table-write cost wording — while every engine-bearing
/// line that remains is a truthful selected observation the proof depends on. Comparing the whole
/// ordered list fixes membership, multiplicity, and order at once.
fn assert_slice8h3_durable_failure_evidence() {
    let durable_source = include_str!("../../grax-query/tests/phase6d_slice1.rs");
    assert_eq!(
        engine_lines_of(durable_source),
        DURABLE_FAILURE_SELECTED_ENGINE_LINES,
        "phase6d_slice1.rs engine lines"
    );
    for retired in [
        "exactly one redb commit",
        "not incrementally per redb table write",
    ] {
        assert!(
            !durable_source.contains(retired),
            "retired durable-failure wording `{retired}`"
        );
    }
    for intact in [
        "\"the whole composed set must commit in exactly one storage commit\"",
        "not incrementally per storage table write",
        "base_seq + 1,",
        "db.commit_seq().unwrap(),",
        "max_write_mutations: 10,",
    ] {
        assert!(
            durable_source.contains(intact),
            "durable-failure contract keeps `{intact}`"
        );
    }

    // Ordered whole-file equality above fixes multiplicity and order; these pin each line to the
    // item whose subject it actually is, so a retained fact cannot migrate into an unrelated proof
    // while the file-level list still matches.
    let module_docs = durable_source
        .lines()
        .take_while(|line| line.starts_with("//!"))
        .collect::<Vec<_>>()
        .join("\n");
    for line in &DURABLE_FAILURE_SELECTED_ENGINE_LINES[0..2] {
        assert_eq!(
            module_docs.matches(line).count(),
            1,
            "the module docs own `{line}` exactly once"
        );
    }
    for (owner, owned) in [
        ("run", &DURABLE_FAILURE_SELECTED_ENGINE_LINES[2..3]),
        (
            "assert_poisoned_write_lane_permit_released",
            &DURABLE_FAILURE_SELECTED_ENGINE_LINES[3..6],
        ),
        (
            "durable_commit_failure_leaves_no_relationship_set_and_cleans_up_the_poisoned_handle",
            &DURABLE_FAILURE_SELECTED_ENGINE_LINES[6..10],
        ),
    ] {
        let block = documented_fn(durable_source, owner);
        for line in owned {
            assert_eq!(
                block.matches(line).count(),
                1,
                "`{owner}` owns `{line}` exactly once"
            );
        }
    }
}

/// Phase R Slice 8h3-C15: the embedded gate neutralizes its uncommitted-transaction wording and
/// keeps exactly one engine-bearing line -- the post-I/O handle-poison fact -- owned by the DDL
/// pre-commit matrix that depends on it.
fn assert_slice8h3_embedded_gate_evidence() {
    let gate_source = include_str!("../../grax/tests/embedded_gate.rs");
    assert!(
        !gate_source.contains("uncommitted redb txn"),
        "the product-facing uncommitted-transaction wording is neutralized"
    );
    assert!(gate_source.contains("uncommitted write txn"));
    assert_eq!(
        engine_lines_of(gate_source),
        [EMBEDDED_GATE_SELECTED_ENGINE_LINE],
        "embedded_gate.rs engine lines"
    );
    let matrix = documented_fn(
        gate_source,
        "ddl_pre_commit_failure_matrix_exposes_no_outcome_or_job",
    );
    assert_eq!(
        matrix.matches(EMBEDDED_GATE_SELECTED_ENGINE_LINE).count(),
        1,
        "the DDL pre-commit matrix owns the handle-poison fact exactly once"
    );
    // The retained fact exists to explain these two neighbours; if they go, it is orphaned.
    for intact in [
        "Previous I/O error occurred. Please close and re-open the database",
        "state is confirmed on a freshly reopened (non-backend-injected) handle, not the poisoned one",
    ] {
        assert!(
            matrix.contains(intact),
            "the DDL pre-commit matrix keeps `{intact}`"
        );
    }
}

/// Phase R Slice 8h3: one focused assertion per criterion for the fourteen stories whose files
/// carry no retained engine fact. Each is invoked separately from the central naming test, so a
/// regression names the criterion that owns it rather than a bare fixture-count mismatch.
///
/// Two techniques, deliberately:
///
/// * **Retired wording** is pinned by `engine_lines_of(..).is_empty()`, strictly stronger than
///   naming the removed fragments because it also fails on a *new* occurrence the story never saw.
/// * **Preserved contract facts** are pinned as *consecutive multi-line blocks*, not as loose
///   substrings. A substring cannot express polarity or ordering -- `` `catch_unwind` `` matches
///   both "no `catch_unwind`" and "uses `catch_unwind`" -- whereas a block that includes the
///   preceding and following lines pins the negation, the clause order, and the surrounding
///   reasoning together.
fn assert_block(label: &str, source: &str, block: &[&str]) {
    let joined = block.join("\n");
    assert_eq!(
        source.matches(joined.as_str()).count(),
        1,
        "{label}: expected exactly one occurrence of the pinned block starting `{}`",
        block[0].trim()
    );
}

fn assert_engine_free(label: &str, source: &str) {
    assert!(
        engine_lines_of(source).is_empty(),
        "{label} carries no engine identity"
    );
}

/// C1: the label index describes snapshot isolation and a bounded prefix range, and still ties its
/// cost guarantee to the E-index one (ADR-017) rather than to a named engine's page behavior. The
/// asymptotic claim and its `not O(total nodes)` contrast are pinned together, because the
/// replacement is only as strong as the bound it states.
fn assert_slice8h3_label_index() {
    let label = "grax-index/src/label.rs";
    let source = include_str!("../../grax-index/src/label.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "//! **Correctness comes from the selected transaction view** — a [`grax_storage::SnapshotRead`] uses",
            "//! the store's MVCC snapshot isolation, while a [`grax_storage::LocalRead`] uses the live write",
            "//! transaction's read-your-own-writes view. No special coherence protocol is needed (the same",
            "//! reasoning as `prop_index`, see `phase-3-indexing.md`): `label_index` is maintained with",
            "//! node/label mutations, so a seek agrees with node data visible to that same product.",
            "//! Explicit-product callers preserve the corresponding backing behavior through the same generic",
            "//! core.",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "//! **Performance comes from the B-tree range itself, not from anything this module does**: a",
            "//! bounded prefix range over `[label,0]..=[label,MAX]` never iterates entries outside that prefix",
            "//! — `O(log N + nodes with this label)`, not `O(total nodes)` — the identical guarantee",
            "//! `Topology::edges_between` relies on for the E-index (ADR-017).",
        ],
    );

    let seek = "grax-index/tests/label_seek.rs";
    let seek_source = include_str!("../../grax-index/tests/label_seek.rs");
    assert_engine_free(seek, seek_source);
    assert_block(
        seek,
        seek_source,
        &[
            "/// The E-index (`edges_between`) proof pattern, applied to `label_index`: a seek for a rare label",
            "/// must not cost anywhere near what a full scan of a common label would, showing the bounded",
            "/// prefix range iterates only the requested label's entries rather than the whole table.",
        ],
    );
}

/// C2: index DDL still claims exactly one gate acquisition and one transaction, and still returns
/// the typed registration only *after* that commit succeeds -- the ordering is the contract, so
/// the block spans the clause that states it. Applies governed substitution G1.
fn assert_slice8h3_index_ddl() {
    let label = "grax-query/src/ddl.rs";
    let source = include_str!("../../grax-query/src/ddl.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "/// Execute a `CREATE INDEX` statement through the accepted storage-owned, name-aware registration",
            "/// (Phase 5 Slice 04d): [`Database::create_index_named`] resolves or interns both names, registers",
            "/// the ADR-060 generation/catalog/job, and durably commits — all in **one** `WriteGate` acquisition",
            "/// and **one** storage transaction — returning the typed [`grax_storage::IndexRegistration`] only",
            "/// after that commit succeeds. The [`DdlOutcome`] is built directly from that owned result.",
        ],
    );
}

/// C3: dispatch describes ordinary RAII cleanup and must **not** imply it catches panics. The
/// negation is the whole point of the criterion and a substring cannot carry it, so the block
/// includes the preceding "no" and the resources that RAII is claimed to release.
fn assert_slice8h3_dispatch() {
    let label = "grax-query/src/dispatch.rs";
    let source = include_str!("../../grax-query/src/dispatch.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "/// Acquisition always precedes bind/plan, so no class ever binds or plans before its selected",
            "/// transaction/view exists. On any error the acquired snapshot/`WriteTxn` local is dropped by",
            "/// ordinary RAII, releasing its read slot / write permit and aborting the uncommitted write — no",
            "/// `catch_unwind`, manual storage cleanup, or detached task.",
        ],
    );
}

/// C4: property evaluation keeps the `RefCatalog`/`DictCache` distinction that makes the lookup
/// unconditional on one path and cache-backed on the other, and keeps the lookup-then-hydrate
/// order its error precedence depends on. Both are pinned as blocks: the distinction is only
/// meaningful as a contrast, and the ordering claim is only meaningful with its consequence.
fn assert_slice8h3_eval() {
    let label = "grax-query/src/eval.rs";
    let source = include_str!("../../grax-query/src/eval.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "    // The catalog de-interning lookup stays inside the two branches that can actually use an",
            "    // interned id. It is not free on either path: the execution path's `RefCatalog` deliberately",
            "    // does not consult the shared `DictCache` (ADR-041 snapshot isolation -- see its type doc in",
            "    // `grax_storage::catalog`), so every call is an unconditional durable B-tree read via",
            "    // `dict_id_raw`; `WriteTxn::catalog`'s `StoreCatalog` takes a `DictCache` mutex and falls",
            "    // through to that same durable read on a miss. A map-valued base -- every `UNWIND $rows AS r`",
            "    // row -- reads its own surface-name keys and needs no interned id at all, yet previously paid",
            "    // that lookup once per property access.",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "    // Both entity branches keep the original lookup-then-hydrate order, so their error precedence",
            "    // is unchanged. A map or non-entity base no longer surfaces a dictionary-read error, which",
            "    // restores this module's own contract (see the module doc above): the only `Err` it surfaces",
            "    // is a storage read failure *while hydrating a referenced entity*, and a map or scalar base",
            "    // hydrates nothing.",
        ],
    );
}

/// C5: the non-poisoning partial-write example, and the mandatory rule it exists to justify. The
/// example without the rule would be an anecdote, so one block runs the whole paragraph -- from the
/// failure mode, through the special-casing trap that makes it dangerous, to `never call `commit`
/// after any `Err`` and the `execute_write_and_commit` recommendation that discharges it.
fn assert_slice8h3_execute_partial_write() {
    let label = "grax-query/src/execute.rs";
    let source = include_str!("../../grax-query/src/execute.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "/// **On `Err`, the caller must not call `write.commit()` — full stop, regardless of *why* it",
            "/// failed.** This is not merely \"commit would refuse anyway\": that only holds for a failure that",
            "/// poisoned the txn (a Coordinator cap/encoding failure, `WriteTxn::commit` self-checks and",
            "/// refuses). A statement can also fail **after some mutations already landed in the uncommitted",
            "/// write txn but *without* poisoning it** — e.g. a later `CREATE` node's own property expression",
            "/// errors (`TraverseError::NotAPropertyValue`) after an earlier node/edge in the *same* statement",
            "/// was already created — and `commit()` would then durably persist that partial write. A caller",
            "/// that only special-cases the poisoned path (trusting a `commit` retry to \"self-protect\") would",
            "/// silently keep a partial write. There is no way to fix this from inside `WriteTxn` alone (it",
            "/// would need every executor-level failure to poison it too, which this layer does not own) — so",
            "/// the safe pattern is: **never call `commit` after any `Err`**, no exceptions. Single-statement",
            "/// callers should prefer [`execute_write_and_commit`], which owns this discipline for them.",
        ],
    );
}

/// C6: the commit-entry callback contract -- exactly-once invocation, its position after storage's
/// final controls and immediately before the transaction is taken, the never-on-error clause, and
/// refusal aborting before the durable commit while propagating the callback's own `StorageError`.
/// Every one of those is an ordering or polarity claim, so the whole contract is one block.
fn assert_slice8h3_execute_commit_entry() {
    let label = "grax-query/src/execute.rs";
    let source = include_str!("../../grax-query/src/execute.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "/// Internal generalized execute/map/commit path that accepts a commit-entry callback",
            "/// (Phase 5 Slice 20.3-Q19). The callback is invoked exactly once by",
            "/// `WriteTxn::commit_with_fallible_entry` after storage's final controls pass and immediately before",
            "/// the underlying storage transaction is taken; it is never called on a pre-commit error or rollback",
            "/// path. Refusing (S3a-c Story 8) aborts before the durable commit and propagates the callback's own",
            "/// `StorageError`.",
        ],
    );
}

/// C7: traversal preflight describes a real persisted snapshot without engine branding, and keeps
/// the exact-sizing claim the criterion exists to protect -- "sizes to exactly what the hydrated
/// `ResultCell` accounts for" is the assertion's subject, not decoration.
fn assert_slice8h3_preflight() {
    let label = "grax-traverse/src/preflight.rs";
    let source = include_str!("../../grax-traverse/src/preflight.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "    /// Every `EvalCell` variant (including nested `List`/`Map` mixing refs and values, and",
            "    /// `NodeRef`/`EdgeRef` against a real persisted snapshot) sizes to exactly what the hydrated",
            "    /// `ResultCell` accounts for.",
        ],
    );
}

/// C8: the partial-rollback setup. The criterion is the *whole* causal chain -- `x` staged first,
/// `y` failing with `NotAPropertyValue`, that error being non-poisoning, and the blind-commit
/// danger that makes rollback mandatory. Pinned inside the owning test item, not file-wide.
fn assert_slice8h3_phase4_write() {
    let label = "grax-query/tests/phase4_write.rs";
    let source = include_str!("../../grax-query/tests/phase4_write.rs");
    assert_engine_free(label, source);
    let owner = documented_fn(
        source,
        "execute_write_and_commit_rolls_back_a_partial_nonpoisoning_failure",
    );
    assert_block(
        label,
        owner,
        &[
            "    // `CREATE (x:Ghost {ok: 1})-[:KNOWS]->(y:Ghost {bad: a})`: the node-creation loop processes `x`",
            "    // FIRST (its property is fine, so `create_node` actually runs and stages `x` in the uncommitted",
            "    // write txn) and only THEN `y` (whose `bad: a` property evaluates to a node -- no `Value`",
            "    // representation, `NotAPropertyValue`). This is a genuine partial write: `x` already landed",
            "    // before the failure, and `NotAPropertyValue` is a `grax-traverse` error, not a Coordinator",
            "    // cap/encoding failure -- it never poisons the `WriteTxn`. A caller that blindly called",
            "    // `commit()` here would durably persist `x` despite the statement failing overall.",
            "    // `execute_write_and_commit` must roll back instead, regardless of whether anything poisoned.",
        ],
    );
}

/// C9: all seven neutralized sink phrases plus the atomic, alias-free helper rename. Each phrase is
/// pinned as the consecutive block it belongs to rather than as a file-wide substring, so the
/// conclusion the neutralized wording leads to -- the reserve-before-hydrate accounting witness,
/// the two seam properties, the section's scope, the publicly-constructible-inputs argument, and
/// the read-release contract -- cannot be deleted while the phrase survives. The rename is pinned
/// by an exact occurrence count, so an alias reintroducing the old name would fail.
fn assert_slice8h3_phase5_sink() {
    let label = "grax-query/tests/phase5_sink.rs";
    let source = include_str!("../../grax-query/tests/phase5_sink.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "    //! **Slice 06b.3** adds the reserve-before-hydrate proofs over the real",
            "    //! `grax_traverse::{preflight_rows_extra_bytes_product, hydrate_reserved_rows_product}` primitives and the",
            "    //! `MaterializeResults::into_batch` fused loop against a persisted topology:",
            "    //! - `hydration_reserves_before_first_clone_or_allocation`: drives a real",
            "    //!   `MaterializeResults::into_batch` over a **single-row** fixture whose output mixes an entity",
            "    //!   ref and a deliberately large `Value::Str` cell. `into_batch` now grows one `OutputChannel`",
            "    //!   reservation incrementally, cell by cell, in the same fused pull loop that collects the rows,",
            "    //!   and calls `record_row` **after** that cell loop. With the governor capped so the row's fixed",
            "    //!   slot cost plus the entity cell fit but the large `Value` cell's own bytes do not, `into_batch`",
            "    //!   fails via `TraverseError::Resource` at the large cell's `try_grow` — *before* `record_row` — so",
            "    //!   the decisive, fix-only-observable witness is `profile.rows_for(op_id) == 0` (the pre-fix",
            "    //!   two-pass collect recorded the surviving row *before* reserving, so it would read `1`). A",
            "    //!   governor sized above the true total then succeeds and charges exactly",
            "    //!   `accounted_bytes_for(batch.rows())`.",
            "    //! - `hydration_failure_releases_full_reservation`: constructs a deliberately wrong `OutputChannel`",
            "    //!   `Reservation` directly (`governor.try_reserve(OutputChannel, true_total ± 1)`, `true_total`",
            "    //!   computed via the retained `preflight_rows_extra_bytes_product` utility) and hands it to",
            "    //!   `hydrate_reserved_rows_product`, tripping `from_reserved_rows`'s undercharge/overcharge panic; the full",
            "    //!   `OutputChannel` charge is released during unwind (counters return to baseline; no `RowBatch` is",
            "    //!   ever observable).",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "    //! **Slice 06c.3** adds `execute_into_sink_is_synchronous_and_borrowed`, the first test to drive the",
            "    //! now-`pub` `grax_query::execute_into_sink` end to end over a real persisted `Database` (inputs",
            "    //! built through the public `prepare_statement`/`PreparedStatement`, as in `phase4_exec.rs`). It",
            "    //! proves two seam properties with mechanical, non-doc evidence: (1) **synchronous, same-thread",
            "    //! delivery** — a test `ExecSink` records the thread `accept_rows` runs on plus a called-flag, both",
            "    //! asserted the instant the call returns, so any spawn/hand-off to another thread would fail the",
            "    //! assertion; and (2) **borrow-free output** — the delivered `RowBatch` is captured out of the sink",
            "    //! and then read (its hydrated `:Person` nodes and its retained `OutputChannel` charge) only *after*",
            "    //! the read transaction/topology/catalog/prepared-plan it was produced from have all been dropped at",
            "    //! the end of an inner scope, which both compiles (the batch keeps no borrow of them) and yields the",
            "    //! right hydrated data (hydration copied every entity into the owned batch). The",
            "    //! `RowBatch: Send + 'static` type-level fact is already proven above (the two",
            "    //! `assert_send_static::<RowBatch>()` blocks) and is deliberately not repeated here — the scope-drop",
            "    //! test is the seam-specific evidence those type assertions cannot give.",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "    // ------------------------------------------------------------------------------------------",
            "    // Slice 06b.3 — reserve-before-hydrate canonical tests (over the real grax-traverse primitives",
            "    // against a persisted topology).",
            "    // ------------------------------------------------------------------------------------------",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "    /// One mixed row of unhydrated `EvalCell`s against a real persisted snapshot: a labeled/propertied node",
            "    /// ref and an edge ref (so hydration performs real storage fetches that record profiling work), plus",
            "    /// scalar `Value::Str`/`Value::List` cells (so the same hydration pass also covers the value-clone",
            "    /// case). `n`/`e` must be live ids in the fixture snapshot.",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "    /// Slice 06c's fourth canonical test: the public [`execute_into_sink`] seam delivers its sole",
            "    /// [`RowBatch`] **synchronously, on the caller's own thread**, and that batch is an **owned,",
            "    /// borrow-free** carrier that outlives every short-lived borrowed input the call was handed.",
            "    ///",
            "    /// This is provable at all only because Slice 06c made `execute_into_sink` `pub` and [`ExecSink`] a",
            "    /// `pub` trait over publicly-constructible inputs: the `&PhysicalParsedStatement`/scopes are built",
            "    /// through the public `prepare_statement`/`PreparedStatement` over one real persisted",
            "    /// [`grax_storage::SnapshotRead`],",
            "    /// exactly as `phase4_exec.rs`'s fixtures do.",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "            // A second read snapshot backs execution; `topo` owns it, so dropping `topo` at block end",
            "            // releases the underlying read transaction.",
            "            let topo = StoreProductTopology::new(db.snapshot_read().unwrap());",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "            // The block evaluates to the sole delivered batch; `prepared`, `topo` (owning the exec",
            "            // `SnapshotRead` / read snapshot), `catalog`, `params`, `profile`, and `sink` all drop here as",
            "            // the block ends, releasing both snapshots, while the owned tuple is moved out.",
        ],
    );
    assert_eq!(
        source.matches("node_edge_fixture").count(),
        3,
        "{label} keeps the renamed fixture's definition and both call sites, with no alias"
    );
    assert!(
        source.contains("fn node_edge_fixture(db: &Database)"),
        "{label} keeps the renamed fixture as a real definition"
    );
}

/// C12: facade construction. `create` stays exclusive because the neutralized sentence is the
/// *reason* it must be -- an open-or-create would re-key a populated file -- so cause and
/// consequence are pinned together. The dependency fact is pinned as written: the invariant
/// `grax_no_longer_depends_on_redb_directly` forbids a direct edge to the concrete engine crate,
/// not a storage-backend dependency in general, and `grax` really does depend on `grax-storage`.
/// The by-value, non-generic, default-scheduler constructor shape is part of the same claim.
fn assert_slice8h3_facade_construction() {
    let label = "grax/src/db.rs";
    let source = include_str!("../../grax/src/db.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "    /// Create a brand-new database at `path`. **Fails if anything already exists at `path`** — the",
            "    /// underlying storage open-or-create would otherwise re-key an existing populated file (new",
            "    /// lineage UUID, allocators/counters reset) while leaving its graph tables in place, corrupting",
            "    /// it. The existence check makes `create` exclusive; use [`Database::open`] for an existing db.",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "    /// Build a facade [`Database`] over an already-constructed [`grax_storage::Database`] backend",
            "    /// (Phase 5 Slice 11a). A **non-generic** test constructor: it delegates to the private",
            "    /// [`Database::assemble`] with the default [`SchedulerConfig`], so a downstream test crate can wrap",
            "    /// a custom storage backend — e.g. one built via",
            "    /// `grax_storage::Database::create_with_fault_plan_for_test(..)` — in the full facade surface",
            "    /// without `grax` gaining a direct dependency on the concrete engine crate (the backend is",
            "    /// constructed on the caller's side and handed in by value). `#[doc(hidden)]`: it is a testing",
            "    /// seam, not part of the stable public API.",
        ],
    );
    assert!(
        !source.contains("without `grax` gaining a `redb` dependency"),
        "{label} no longer states the dependency fact in engine terms"
    );
}

/// C13: the rollback-only latch. The neutralized comment states *why* the latch is set, so the
/// block pins the rule, its justification, and the `self.failed = true` that enforces it -- a
/// comment surviving without the assignment would be the regression this criterion guards.
fn assert_slice8h3_facade_txn_latch() {
    let label = "grax/src/db.rs";
    let source = include_str!("../../grax/src/db.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "                // Executor contract: never commit after *any* execution error — a statement can",
            "                // fail after some mutations already landed in the uncommitted write txn.",
            "                self.failed = true;",
        ],
    );
}

/// C14: the unwind path. The neutralized noun sits inside the `AssertUnwindSafe` soundness
/// argument, so the block pins that argument whole -- which state is touched after the catch, that
/// the `SyncSender` and lease drops are the only ones, and the no-inconsistent-state conclusion --
/// together with the `catch_unwind` call the argument is about. The sanitization idiom is pinned
/// with the panic-containment predicates it concludes -- neither ending the stream as if it
/// completed cleanly nor routing the raw payload through grax's own logs -- since the idiom alone
/// says nothing about what is contained. Applies governed substitution G2.
fn assert_slice8h3_result_set() {
    let label = "grax/src/result_set.rs";
    let source = include_str!("../../grax/src/result_set.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "    // `AssertUnwindSafe` is sound: the only state touched AFTER the catch is immutable reads of",
            "    // `producer`'s `src`/`params` (via `log_panic`) and drops of the poison-free `SyncSender` and the",
            "    // read lease — no logically-inconsistent shared state can be observed across the unwind",
            "    // boundary (nothing this closure mutates is read again except through those infallible drops).",
            "    let result =",
            "        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| producer.drive(&mut sink)));",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "    // Isolate a producer-thread panic (finding #3, LIGHTER approach — no process panic hook, no",
            "    // thread-local). A panic while driving the query engine (real literals/params in scope) must",
            "    // never (a) end the stream as if it completed cleanly, nor (b) route the raw panic payload",
            "    // through grax's OWN logs. `catch_unwind` turns the unwind into a caught error we sanitize; the",
            "    // process-level stderr print of the panic is the HOST's panic hook (grax does not own it — a host",
            "    // wanting to suppress/redirect it installs its own process hook). Mirrors the production",
            "    // `catch_unwind` idiom in `grax_storage::catalog::DictCache::publish` (a `pub fn`, ADR-038-era):",
            "    // isolate, clean up, do not re-emit the payload.",
        ],
    );
}

/// C16: the snapshot-lifetime proofs. The file is engine-free (Slice 8j renamed its last engine
/// line, a diagnostic label). Each replacement is pinned with the
/// behavior it describes, as a complete paragraph rather than a lead line: the no-op consequence of
/// a second close, the exact admission count, the subprocess containment of the intentional leak,
/// and the counter's outside bracketing of the true snapshot lifetime.
fn assert_slice8h3_snapshot_lifetime_evidence() {
    let label = "grax/tests/phase5_storage.rs";
    let source = include_str!("../../grax/tests/phase5_storage.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "    /// Explicit close drops the read snapshot and frees the slot; a second close (and drop after close)",
            "    /// is a no-op (no underflow / double-unregister / panic); a closed handle exposes no usable view and",
            "    /// does not release the path lock; a freed slot is reusable.",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "    /// Blocker 1, full public inventory: with one lease held at `max_open_read_txns = 1`, **every**",
            "    /// public method that opens a read snapshot returns `Busy` and opens no extra read snapshot (the",
            "    /// registry count stays exactly one). If a new snapshot-producing method is added and not routed",
            "    /// through the counted lease, this test must be extended to cover it.",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "    /// Reviewer test (round 3): a safe `std::mem::forget(cursor)` must **fail closed** — the forgotten",
            "    /// cursor keeps its snapshot registration and path ownership permanently, rather than fail open",
            "    /// (freeing the slot while the leaked range still pins the snapshot). The intentional leak is",
            "    /// run in a **subprocess** so it dies with that child and never contaminates this test process; the",
            "    /// parent asserts the child observed the fail-closed behavior and exited cleanly.",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "            // Forgetting the cursor forgets its pin share too, so the slot must stay occupied forever and",
            "            // the leaked range keeps the same snapshot pinned (fail closed).",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "    /// Reviewer test 6 (corrected measurement): under real concurrent acquisition, the number of",
            "    /// **actually-open** storage snapshots never exceeds `max_open_read_txns` at any instant.",
            "    ///",
            "    /// The measure is the registry's own counter (`open_read_txn_count`), which brackets the true",
            "    /// snapshot lifetime *from the outside*: it is incremented in `reserve_read` **before** the storage",
            "    /// snapshot is opened and decremented at unregister **after** the snapshot's transaction is dropped",
            "    /// (`SnapshotLease::drop` does `drop(txn); unregister()` in that order). So at every instant it is",
            "    /// an *upper bound* on the number of open snapshots, and it is itself capped at `CAP` by the atomic",
            "    /// reservation — hence `count <= CAP` proves `open snapshots <= CAP`. (The previous version counted",
            "    /// with an ad-hoc counter incremented *after* open and decremented *before* drop, i.e. strictly",
            "    /// inside the snapshot's lifetime, which undercounts and cannot prove the bound.) A monitor thread",
            "    /// samples the registry counter in a tight loop; a `Barrier` forces genuine contention so the cap is",
            "    /// provably binding (`Busy` rejections occur).",
        ],
    );
}

/// C17: commit truth. The neutralized sentence is the banner that separates the two halves of the
/// suite, so the block pins the distinction itself -- every earlier case failing before the write
/// clause runs, versus this one failing with work already staged.
fn assert_slice8h3_commit_truth() {
    let label = "grax/tests/phase6b_slice4b_commit_truth.rs";
    let source = include_str!("../../grax/tests/phase6b_slice4b_commit_truth.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "// ================================================================================================",
            "// A failure that lands AFTER mutations have already been staged. Every case above fails while the",
            "// input-side `Eager` is still filling, i.e. before the write clause runs at all -- so none of them",
            "// exercises the harder half of C1: a partial write already sitting in the uncommitted write txn.",
            "// ================================================================================================",
        ],
    );
}

/// Phase R Slice 8h3-C18: the Slice 7 cleanup inventory keeps all four engine occurrences, because
/// each names the selected engine as the genuine subject -- one of them is a real on-disk path.
/// Each line is proved to sit exactly once inside the item that owns it, so a retained line that
/// migrated into an unrelated proof would fail here rather than pass on mere presence.
fn assert_slice8h3_cleanup_inventory_evidence() {
    let source = include_str!("../../grax-testkit/tests/phase_r_slice7_cleanup_inventory.rs");
    assert_eq!(
        engine_lines_of(source),
        CLEANUP_INVENTORY_SELECTED_ENGINE_LINES,
        "cleanup inventory engine lines"
    );

    let header = "const E_IMPLEMENTATION_SPANS: [&str; 7] = [";
    assert_eq!(source.matches(header).count(), 1, "one spans array");
    let start = source.find(header).unwrap();
    let spans = &source[start
        ..start
            + source[start..]
                .find("\n];")
                .expect("spans array is terminated")];
    assert_eq!(
        spans
            .matches(CLEANUP_INVENTORY_SELECTED_ENGINE_LINES[0])
            .count(),
        1,
        "the spans array owns the selected lifecycle span exactly once"
    );
    // The witness table indexes this span as `E_IMPLEMENTATION_SPANS[0]`, so its position is
    // load-bearing, not incidental.
    assert_eq!(
        spans
            .lines()
            .nth(1)
            .map(str::trim)
            .expect("spans array has a first element"),
        CLEANUP_INVENTORY_SELECTED_ENGINE_LINES[0],
        "the selected lifecycle span is element 0"
    );

    let witness = documented_fn(
        source,
        "selected_lifecycle_implementation_exception_set_remains_exactly_seven_d_spans",
    );
    for line in &CLEANUP_INVENTORY_SELECTED_ENGINE_LINES[1..] {
        assert_eq!(
            witness.matches(line).count(),
            1,
            "the seven-span witness owns `{line}` exactly once"
        );
    }

    assert!(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(CLEANUP_INVENTORY_ENGINE_MODULE)
            .is_file(),
        "the retained engine module path still resolves"
    );
}

/// Phase R Slice 8h3-C19: the public error vectors are neutralized without touching the contracts
/// they describe. No pre-existing Rust code loads `testkit/vectors/errors.json`, and the governed
/// inventory's `source_sha256` for it is stale by construction — Slice 8's claim-evidence rules are
/// text-only and never regenerate the seal — so before this assertion no passing check read this
/// file's live structure. The two records are located by their `condition` strings, which this story does not change, so
/// the anchor is independent of the text being verified.
fn assert_slice8h3_public_error_vectors() {
    let source = include_str!("../../../testkit/vectors/errors.json");
    assert!(
        !source.contains("redb"),
        "{PUBLIC_ERROR_VECTORS_PATH} carries no engine identity"
    );

    let parsed: serde_json::Value =
        serde_json::from_str(source).expect("public error vectors parse");
    let vectors = parsed["errors"]
        .as_array()
        .expect("public error vectors are an array");

    for (condition, error, phase, behavior) in [
        (
            "second process, or independent same-process, opens an already-open database",
            "DatabaseBusy",
            "P1",
            "maintenance drops the inner storage handle",
        ),
        (
            "open-snapshot admission would exceed max_open_read_txns",
            "Busy",
            "P1/P5",
            "returned before opening another read snapshot",
        ),
    ] {
        let matched: Vec<_> = vectors
            .iter()
            .filter(|v| v["condition"] == condition)
            .collect();
        assert_eq!(matched.len(), 1, "one vector for `{condition}`");
        let vector = matched[0];
        assert_eq!(vector["error"], error, "error identity of `{condition}`");
        assert_eq!(vector["phase"], phase, "phase of `{condition}`");
        assert!(
            vector["behavior"]
                .as_str()
                .is_some_and(|b| b.contains(behavior)),
            "neutralized behavior of `{condition}`"
        );
    }
}

/// Phase R Slice 8h4-C1: the server's commit-terminal runtime names no engine, while the three
/// contracts that boundary rests on survive whole. Each block runs through its declaration or its
/// concluding sentence, so the unpinned remainder of a paragraph cannot be deleted. `writer.rs` is
/// deliberately *not* asserted engine-free here: its injected-I/O hook occurrence belongs to C4.
fn assert_slice8h4_commit_terminal_runtime() {
    let http = "grax-server/src/http.rs";
    let http_source = include_str!("../../grax-server/src/http.rs");
    assert_engine_free(http, http_source);
    assert_block(
        http,
        http_source,
        &[
            "    /// S3a-c Story 8: a cause that won BEFORE the commit-entry boundary refuses the durable commit.",
            "    /// The write is held at the writer's `pre_drive` latch, a terminal is claimed on its live handle",
            "    /// through the same authority the production Story 10-11 causes use, and the commit-entry callback must then abort",
            "    /// before the durable commit — leaving the injected winner intact and the database unmodified.",
            "    #[tokio::test(flavor = \"current_thread\")]",
            "    async fn a_terminal_claimed_before_commit_entry_refuses_the_durable_write() {",
        ],
    );

    let lifecycle = "grax-server/src/lifecycle.rs";
    let lifecycle_source = include_str!("../../grax-server/src/lifecycle.rs");
    assert_engine_free(lifecycle, lifecycle_source);
    assert_block(
        lifecycle,
        lifecycle_source,
        &[
            "    /// Deliberately **unbounded**: no timeout, deadline, or retry budget (D8). A write that has passed",
            "    /// the storage pre-commit check must be allowed to finish the durable commit/fsync however long",
            "    /// that takes; a leaked registration must surface as a shutdown that never completes, never a",
            "    /// falsely completed barrier.",
            "    pub(crate) fn wait_for_class_drained(&self, class: WorkClass) {",
        ],
    );

    // The exactly-once re-check, the uninterruptible fsync interval, and the `Dispatch` contrast are
    // one argument: pinning only the first sentence would permit deleting the boundary it defines.
    assert_block(
        "grax-server/src/writer.rs",
        include_str!("../../grax-server/src/writer.rs"),
        &[
            "//! **The commit point (Slice 03, `PlainWrite` only).** For a `PlainWrite` job, the per-request",
            "//! cancel token + deadline are wired into `begin_write_controlled` (the deadline/cancel-aware gate",
            "//! wait) and into the drive (cooperative per-row observance, Slice 11a).",
            "//! [`grax_storage::WriteTxn::commit`] re-checks them **exactly once**, immediately before the durable",
            "//! commit; once fsync begins it is never interrupted (a durable success is never turned into a",
            "//! timeout/cancellation). For a `Dispatch` job (index DDL or a write-`PROFILE`), the token is only",
            "//! cancellable through Q17's queued-control callback: the engine exposes no controlled precommit",
            "//! boundary (Q18), so once it is entered it drains to its real result. Winning Q16a `Dequeued`",
            "//! transfers OWNERSHIP to this thread but is not yet that point — S3a-c Story 9 closes terminal",
            "//! control immediately before engine entry, and a cause that won before that closure (including one",
            "//! racing in after `Dequeued`) refuses the drain outright rather than being overwritten by it.",
        ],
    );
}

/// Phase R Slice 8h4-C2: the admin read owner's snapshot field is described by what it owns -- a
/// storage read transaction and a backend pin -- not by the engine behind it. The block spans the
/// three field *declarations* as well as their docs, because declaration order is drop order and
/// the wording's whole claim is that the snapshot precedes the `Database` clone.
fn assert_slice8h4_read_executor_snapshot_lifetime() {
    let label = "grax-server/src/read_executor.rs";
    let source = include_str!("../../grax-server/src/read_executor.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "    /// The whole non-stream admission bundle before conversion; only the growable `Query` reservation",
            "    /// after `into_query_reservation()`; `None` only once a successful result has exported it.",
            "    reservation: Option<AdminReservationState>,",
            "    /// The owned counted snapshot, absent until `snapshot_read()` succeeds. Its `SnapshotLease` owns the",
            "    /// storage read transaction and a backend pin, so it precedes the task's own `Database` clone.",
            "    snapshot: Option<SnapshotRead>,",
            "    /// The task's facade/backend clone; source of the storage borrow `snapshot_read()` uses.",
            "    db: Option<Database>,",
        ],
    );
}

/// Phase R Slice 8h4-C3: all six service-evidence occurrences are retained, because each states
/// something about redb rather than about Grax. The whole ordered engine-line list is compared, so
/// neither a new occurrence nor a silently deleted one passes, and each retained line is then
/// proved to live exactly once inside the reviewed block that gives it its meaning.
fn assert_slice8h4_service_evidence() {
    let source = include_str!("../../grax-server/src/service.rs");
    assert_eq!(
        engine_lines_of(source),
        SERVICE_SELECTED_ENGINE_LINES,
        "service evidence engine lines"
    );

    let injection = [
        "    /// S3o-AC2 (`plan/5/stories/20.2-s3o-stopscheduler-adapter.md` §5.2, §3): a real scheduler worker",
        "    /// panic during a maintenance write — injected at the narrowest existing cross-crate seam, since",
        "    /// the storage-private `trigger_worker_panic_for_test` cannot be called from this crate — becomes",
        "    /// the exact `ShutdownResult::Failed` slot-5 terminal failure through the PRODUCTION default",
        "    /// coordinator (`ExecutionService::start`), not a synthetic slot-5 closure. This is the flagged",
        "    /// novel panic-injection point (mid-`redb`-commit, not top-of-worker-tick-loop like the existing",
        "    /// `grax-storage` scheduler panic test): no grax-owned mutex is held across the commit call and",
        "    /// redb tolerates a panic during an open write transaction, so `join()` still returns cleanly with",
        "    /// the typed error rather than deadlocking or leaving the backend uncleanable.",
        "    #[tokio::test(flavor = \"current_thread\")]",
        "    async fn stop_scheduler_reports_real_worker_panic() {",
    ];
    assert_block("grax-server/src/service.rs", source, &injection);

    // The final `catch_unwind` line is inside the block on purpose: the paragraph's claim is that
    // the close-time panic is caught and discarded, and a block ending one line earlier would
    // permit deleting the very statement the prose promises.
    let teardown = [
        "        // Teardown-only note (S3o review finding, verified empirically): every S3o-AC2 assertion above",
        "        // has ALREADY passed by this point — the adapter's `begin_shutdown`+`join` proxying, the exact",
        "        // `ShutdownResult::Failed` value, and the complete nine-barrier trace are the story's real",
        "        // proof. What follows is `redb` 4.1.0's OWN poison-on-panic behavior, orthogonal to that proof:",
        "        // our backend deliberately panics INSIDE `StorageBackend::write` while `redb` holds its",
        "        // internal shared page-cache lock (`cached_file::LRUWriteCache`) for the maintenance commit, so",
        "        // that lock is left poisoned (std `Mutex` semantics) for the rest of the process. `redb::",
        "        // Database::drop` itself unconditionally runs its own internal close-time housekeeping",
        "        // (`ensure_allocator_state_table_and_trim`, a fresh internal read/write transaction) and",
        "        // `.lock().unwrap()`s that SAME now-poisoned mutex, so simply dropping this test's `db`/",
        "        // `service` after a real mid-commit panic — exactly the scenario S3o's own §6 defers to a",
        "        // later \"ReleaseBackend\" story — panics again here, in `redb`'s own code, on close. That is a",
        "        // real, useful discovery for whichever story eventually implements graceful backend release",
        "        // after a scheduler panic, but it is not an S3o slot-5 adapter defect, so it is caught and",
        "        // discarded here rather than failing an otherwise-fully-passing test on unrelated close-time",
        "        // housekeeping.",
        "        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {",
    ];
    assert_block("grax-server/src/service.rs", source, &teardown);

    for line in SERVICE_SELECTED_ENGINE_LINES {
        let owner = if injection.iter().any(|pinned| pinned.trim() == line) {
            injection.join("\n")
        } else {
            teardown.join("\n")
        };
        assert_eq!(
            owner.matches(line).count(),
            1,
            "the service evidence blocks own `{line}` exactly once"
        );
    }
}

/// Phase R Slice 8h4-C4: the Phase 5 fault gate names no engine where Grax is the subject, while
/// the two observations whose subject genuinely *is* redb survive inside the arguments that give
/// them meaning. `writer.rs` is asserted engine-free here rather than in C1, because C4 owns its
/// last occurrence -- the injected-I/O hook doc.
fn assert_slice8h4_phase5_fault_gate_evidence() {
    let writer = "grax-server/src/writer.rs";
    let writer_source = include_str!("../../grax-server/src/writer.rs");
    assert_engine_free(writer, writer_source);
    // Pinned through the field declaration: a neutral sentence detached from the field it describes
    // would satisfy a comment-only block while saying nothing.
    assert_block(
        writer,
        writer_source,
        &[
            "    /// A ONE-SHOT path-bearing storage error injected before the writer opens a transaction. Taking",
            "    /// this value returns `ServerWriteError::Query(grax::Error::Storage(StorageError::Io(..)))`",
            "    /// without running the drive or commit, leaving the store usable for the survival assertion.",
            "    pub(crate) inject_storage_io: Option<Arc<str>>,",
        ],
    );

    let gate = "grax-server/src/phase5_gate.rs";
    let gate_source = include_str!("../../grax-server/src/phase5_gate.rs");
    assert_eq!(
        engine_lines_of(gate_source),
        PHASE5_FAULT_GATE_ALL_ENGINE_LINES,
        "phase 5 fault gate engine lines"
    );

    // The "execution never starts" claim is about this request, so the block runs through it.
    assert_block(
        gate,
        gate_source,
        &[
            "    // Path: the one-shot hook returns a real grax::Error::Storage(StorageError::Io(path)) before the",
            "    // storage layer opens a write transaction. There is intentionally no drive/query-log event",
            "    // because execution never starts; the access event carries only the fixed IoError classification.",
            "    let path_request = wire_request(",
        ],
    );

    // Lines 8405-8421 are a single argument -- the rejected round-1 hook, the truthful injection
    // point, and the edge-6 conclusion -- and the first retained line is a subordinate clause in
    // it, so the whole paragraph plus the test it introduces is one block.
    let post_entry = [
        "/// Finding 1 (round 2 correction): a panic genuinely AFTER every survivor has already won Q16a",
        "/// edge 4 (commit-entry) -- during the real `w.commit()` fsync, not a synthetic hook inside the",
        "/// commit-entry callback -- must not strand them in `CommitEntered`. Every one of them must still",
        "/// finish, through edge 6 (Q19 §3.5's own documented caught-post-entry-panic path), never edge 5.",
        "///",
        "/// The neutral `FaultPlan`'s durability-stage panic fires inside `RedbFaultBackend::sync_data()` --",
        "/// redb's fsync call, issued only as part of a REAL `WriteTransaction::commit()` under",
        "/// `Durability::Immediate`, never during a transaction's own uncommitted page writes -- so a panic",
        "/// here models a genuine storage fault strictly AFTER `WriteTxn::commit_with_fallible_entry` has",
        "/// already taken the underlying transaction (`self.inner.take()`, `grax-storage/src/db.rs`) and",
        "/// begun the real commit, which is the ONLY truthful point code review round 2 accepts for this test",
        "/// (round 2, finding 1): by that point every survivor has already, definitively won Q16a edge 4, so",
        "/// there is no \"impossible\" `CommitEntered`-but-never-taken state to model, unlike the round-1 test",
        "/// hook this replaces (which panicked from inside `on_commit_entry` itself, before",
        "/// `commit_with_fallible_entry` ever calls `self.inner.take()`).",
        "#[tokio::test]",
        "async fn write_coalescing_a_panic_after_every_edge_4_win_still_finishes_every_survivor() {",
    ];
    assert_block(gate, gate_source, &post_entry);

    // The integrity-event paragraph runs through its concluding sentence, because the retained fact
    // is only load-bearing together with the refusal to assert a clean recovery that it justifies.
    let integrity = [
        "    // Unlike an IN-PROCESS panic during query execution (already covered by",
        "    // `write_coalescing_a_panicking_member_aborts_every_sibling_and_nothing_commits`, where the",
        "    // writer thread cleanly accepts more work afterward), a genuine storage-level fault mid-fsync",
        "    // is a REAL integrity event: redb correctly refuses further commits against this now-corrupted",
        "    // backend until the database is reopened and repaired. The sole writer thread itself is still",
        "    // alive and responsive -- it answers this next submission promptly with a clear, typed error",
        "    // rather than hanging or silently succeeding -- but \"the thread survives\" and \"the database is",
        "    // still writable\" are genuinely different properties, and this test's fault is specifically the",
        "    // kind that only breaks the second one. Asserting a clean recovery here would be re-asserting",
        "    // the SAME false premise this test exists to correct in its injection point.",
    ];
    assert_block(gate, gate_source, &integrity);

    for line in PHASE5_FAULT_GATE_SELECTED_ENGINE_LINES {
        let owner = if post_entry.iter().any(|pinned| pinned.trim() == line) {
            post_entry.join("\n")
        } else {
            integrity.join("\n")
        };
        assert_eq!(
            owner.matches(line).count(),
            1,
            "the phase 5 fault gate blocks own `{line}` exactly once"
        );
    }
}

/// Phase R Slice 8h4-C5: the service-wide shutdown proof keeps one engine fact, and the whole
/// ordered engine-line list is compared so no second occurrence can appear unnoticed. The pinned
/// block spans the four drops and the reopen rather than the prose alone: the claim is entirely
/// about that ordering, and a comment-only block would permit deleting the steps it justifies.
/// Pinning the whole corrected paragraph is also what stops the attribution regressing to the
/// pre-8h4 wording, which credited the typed `DatabaseBusy` to the engine rather than to Grax's
/// own process-local path registry.
fn assert_slice8h4_in_process_exclusivity_evidence() {
    let tests = "grax-server/tests/phase5_gate.rs";
    let source = include_str!("../../grax-server/tests/phase5_gate.rs");
    assert_eq!(
        engine_lines_of(source),
        [IN_PROCESS_EXCLUSIVITY_SELECTED_ENGINE_LINE],
        "in-process exclusivity engine lines"
    );

    let shutdown = [
        "        // 22b: `shutdown()` runs the full D7 ladder, including StopScheduler, which permanently stops",
        "        // THIS handle's scheduler (`Error::SchedulerStopped`'s own documented contract) -- unlike",
        "        // 22a-s22's partial task-abort teardown, which never fully stops the scheduler. A fresh",
        "        // `Database::open` handle (not a clone of the stopped one) is required to serve again; this",
        "        // proves the claim/writer/scheduler shares genuinely released, not that the SAME handle can be",
        "        // reused (a stricter, documented, unrelated restriction). Every remaining storage handle/clone",
        "        // must drop first: while `db`/`svc`/both adapters still hold live storage clones, Grax's",
        "        // process-local path registry (`grax-storage/src/lock.rs`) rejects the reopen with a typed",
        "        // `DatabaseBusy` before the backend is touched at all. redb's own inode file lock would",
        "        // refuse the second open too -- P0B Spike 0 confirmed it holds same-process, not just",
        "        // cross-process -- but the registry answers first, so it is never reached here.",
        "        drop(http_adapter);",
        "        drop(grpc_adapter);",
        "        drop(svc);",
        "        drop(db);",
        "        let reopened = TemporaryDatabase::create(&path, |path| Database::open(path))",
        "            .expect(\"reopen for the post-shutdown restart proof\");",
        "        let fresh = ExecutionService::start(reopened.clone(), ServerConfig::default())",
        "            .expect(\"a fresh handle starts once every share of the prior claim is gone\");",
    ];
    assert_block(tests, source, &shutdown);
    assert_eq!(
        shutdown
            .join("\n")
            .matches(IN_PROCESS_EXCLUSIVITY_SELECTED_ENGINE_LINE)
            .count(),
        1,
        "the shutdown block owns the in-process exclusivity fact exactly once"
    );

    // The registry is what actually answers, so the corrected paragraph must keep naming it; the
    // pre-8h4 attribution must not reappear anywhere in the file.
    assert!(
        !source.contains("redb's own in-process exclusivity"),
        "{tests}: the typed DatabaseBusy is Grax's, not the engine's"
    );
}

/// Phase R Slice 8h4-C6: all three Phase 6 lifecycle-gate occurrences are retained, each inside the
/// argument that makes it load-bearing -- the superseded exclusive-reopen proof, the fixture's
/// closed-copy rule, and the quiesce/drop/reopen ordering that releases the lock it names.
fn assert_slice8h4_phase6_lifecycle_gate_evidence() {
    let tests = "grax-server/tests/phase6_gate.rs";
    let source = include_str!("../../grax-server/tests/phase6_gate.rs");
    assert_eq!(
        engine_lines_of(source),
        PHASE6_LIFECYCLE_GATE_SELECTED_ENGINE_LINES,
        "phase 6 lifecycle gate engine lines"
    );

    // The rejected mechanism and the replacement that supersedes it are one argument, so the block
    // spans both paragraphs through the test they introduce.
    let startup = [
        "/// A **failed** startup joins the runtime thread before propagating — proven *deterministically*.",
        "///",
        "/// Round-2 review finding: an earlier version proved this by reopening the redb database exclusively",
        "/// after the panic. That only shows handles were released *by the time of observation*; a detached",
        "/// thread naturally finishes first, so the old bug could still pass under a different schedule. The",
        "/// mutation probe demonstrated one schedule, not a structural guarantee.",
        "///",
        "/// This instead injects a pre-readiness panic carrying [`UniquePreReadinessPayload`] and asserts that",
        "/// **exact payload** comes back out. `resume_unwind` of the original payload is only reachable through",
        "/// `handle.join()`, so observing it *is* the proof the handle was joined rather than dropped. No",
        "/// schedule can make a detached thread produce it.",
        "#[test]",
        "fn a_failed_startup_joins_the_thread_and_resumes_its_original_payload() {",
    ];
    assert_block(tests, source, &startup);

    let fixture = [
        "/// One deterministically seeded database, closed and quiesced, plus selected closed-store copies of",
        "/// it that all carry the **same lineage UUID**.",
        "///",
        "/// **Why a copy and not two fresh databases.** `crates/grax-storage/tests/lineage.rs` establishes",
        "/// (ADR-043/045) that the selected closed-store copy carries the same lineage UUID, so entities from",
        "/// the copy `same_entity`-compare equal to the original. Two freshly-created databases get",
        "/// **distinct** UUIDs, which would make every entity-bearing cell compare unequal — false inequality",
        "/// rather than the equivalent starting state AC7b-8 requires.",
        "///",
        "/// **Why closed.** redb holds an exclusive file lock. A copy taken while any handle is live is both",
        "/// racy and not a durable snapshot, which is why the spec forbids it outright. The ordering below is",
        "/// asserted step by step rather than assumed.",
        "struct LineageFixture {",
    ];
    assert_block(tests, source, &fixture);

    // Step (4)'s claim is only true while steps (3) and (5) bracket it in this order, so the block
    // spans the executable quiesce, the drops, and the exclusive reopen, not the comments alone.
    let ordering = [
        "            // (3) Quiesce, and *observe* it: `SchedulerState` distinguishes Stopped from Panicked, so",
        "            // this is a real witness rather than an assumption.",
        "            db.begin_shutdown();",
        "            db.join().expect(\"the index scheduler must join cleanly\");",
        "            assert_eq!(",
        "                db.scheduler_state(),",
        "                grax_storage::SchedulerState::Stopped,",
        "                \"the scheduler must be quiescent before the seed is copied\"",
        "            );",
        "",
        "            // (4) Drop every handle, releasing redb's exclusive lock.",
        "            drop(db);",
        "            (seed, lineage, ids)",
        "        };",
        "",
        "        // (5) Prove the file is genuinely closed BEFORE any copy is taken. A leaked handle surfaces",
        "        // here as an explicit failure rather than as a subtly bad copy later.",
        "        drop(",
        "            seed.open()",
        "                .expect(\"the seed must be fully closed before it is copied (exclusive reopen)\"),",
        "        );",
    ];
    assert_block(tests, source, &ordering);

    for (index, line) in PHASE6_LIFECYCLE_GATE_SELECTED_ENGINE_LINES
        .iter()
        .enumerate()
    {
        let owner = match index {
            0 => startup.join("\n"),
            1 => fixture.join("\n"),
            _ => ordering.join("\n"),
        };
        assert_eq!(
            owner.matches(line).count(),
            1,
            "the phase 6 lifecycle gate blocks own `{line}` exactly once"
        );
    }
}

/// Phase R Slice 8h4-C7: the deterministic benchmark dataset names no engine. Its point-lookup
/// paragraph is pinned whole, through both `use` declarations, so the neutral replacement stays
/// attached to the module it describes and neither of the two negative claims the sentence carries
/// -- not a full scan, not a claimed `O(1)` lookup -- can be dropped on its own.
fn assert_slice8h4_benchmark_dataset_evidence() {
    let dataset = "grax-server/benches/phase5_protocol/dataset.rs";
    let source = include_str!("../../grax-server/benches/phase5_protocol/dataset.rs");
    assert_engine_free(dataset, source);
    assert_block(
        dataset,
        source,
        &[
            "//! **Why point-lookup/one-hop reads are not run here:** this dataset's SHAPE covers both target access",
            "//! patterns (an `Online` index makes every node reachable by a point lookup via an ordered index seek —",
            "//! `grax-index`'s `prop_seek`, a storage range seek through the `PROP_INDEX` table, not a full scan and NOT",
            "//! a claimed `O(1)` lookup; every node has a real, uniform, moderate out-degree suitable for one-hop",
            "//! traversal) — but running those reads as a benchmark is later stories' job (S11's workload derivation;",
            "//! 21c-S24's HF-1 witness / a later story's HF-2 witness measurement legs). This story's own job is",
            "//! strictly construction determinism.",
            "",
            "use grax::{Database, LabelId, PropKeyId, PropMap, Value};",
            "use grax_storage::IndexReadProduct;",
        ],
    );
}

/// Phase R Slice 8h4-C8: the HF-4 commit-latency witness keeps its one engine fact, and the whole
/// ordered engine-line list is compared so no second occurrence can appear unnoticed. The pinned
/// block runs from the timing requirement it quotes through the scope disclaimer and on into the
/// module's own declarations, because the retained clause is what makes the timing boundary sound.
fn assert_slice8h4_hf4_witness_evidence() {
    let hf4 = "grax-server/benches/phase5_protocol/hf4.rs";
    let source = include_str!("../../grax-server/benches/phase5_protocol/hf4.rs");
    assert_eq!(
        engine_lines_of(source),
        [HF4_WITNESS_SELECTED_ENGINE_LINE],
        "hf4 witness engine lines"
    );

    let timing = [
        "//! **Timing genuinely covers the full commit through fsync completion (this story's own acceptance",
        "//! requirement — \"sample through commit completion so no cancellation/timeout can truncate the fsync",
        "//! interval\"):** each sample's `Instant` starts immediately before `begin_write()` and stops immediately",
        "//! after `commit()` RETURNS — `commit()` is synchronous and does not return until the underlying redb",
        "//! transaction's own `Durability::Immediate` fsync has completed, and this harness's own direct,",
        "//! single-threaded dispatch against `grax_storage::Database` has no cancellation token, deadline, or",
        "//! timeout mechanism anywhere in the call path that could interrupt or truncate that interval (unlike the",
        "//! SERVER's own bounded writer-lane dispatch, `crates/grax-server/src/writer.rs`, deliberately out of",
        "//! scope here — this witness measures the RAW storage-layer commit path directly, the same way",
        "//! `dataset.rs`/`hf3.rs` already do, never through the server's own admission/cancellation machinery).",
        "",
        "use grax::{Database, NodeId, PropMap, RelTypeId};",
        "use std::time::Instant;",
    ];
    assert_block(hf4, source, &timing);
    assert_eq!(
        timing
            .join("\n")
            .matches(HF4_WITNESS_SELECTED_ENGINE_LINE)
            .count(),
        1,
        "the hf4 timing block owns the synchronous-commit fact exactly once"
    );
}

/// Phase R Slice 8h4-C9: the oversized-dataset builder names no engine. The exact `logical_bytes`
/// formula and the disclaimer that it is not a physical on-disk footprint are one argument, so the
/// paragraph is pinned from its subject through that disclaimer.
fn assert_slice8h4_oversized_dataset_evidence() {
    let oversized = "grax-server/benches/phase5_protocol/larger_than_cache_dataset.rs";
    let source =
        include_str!("../../grax-server/benches/phase5_protocol/larger_than_cache_dataset.rs");
    assert_engine_free(oversized, source);
    assert_block(
        oversized,
        source,
        &[
            "//! **Why `logical_bytes` counts only the wide `payload` property:** the `key` property's own fixed",
            "//! ~8-byte-per-node cost, and any storage-layer page overhead, are NOT counted — `logical_bytes` is",
            "//! `node_count * payload_bytes_per_node` exactly, matching `spec/perf-contract.md`'s HF-6 wording (\"the",
            "//! working set\" — the deliberately oversized payload), not a physical on-disk footprint claim.",
            "//!",
        ],
    );
}

/// Slice 8h5-C1: the runner policy no longer names the engine, and its rationale stays bound to the
/// scheduling policy it explains. The policy pins are the point of this assertion -- the prose above
/// them justifies a capped group and a 60s slow-timeout, so a naming edit that quietly changed
/// `max-threads`, the timeout, or an override's filter membership would leave the rationale
/// plausible and the policy wrong.
fn assert_slice8h5_test_runner_policy() {
    let runner = ".config/nextest.toml";
    let source = include_str!("../../../.config/nextest.toml");
    assert_engine_free(runner, source);
    assert_block(
        runner,
        source,
        &[
            "# 2. `cpu-heavy` -- the workspace's genuinely expensive property/traversal tests (measured 12-28s of",
            "#    wall-clock CPU each under load, and disk-heavy too: `space_amp` drives durable commits at",
            "#    `Durability::Immediate`). Capped rather than serialised so total wall time stays close to",
            "#    unconstrained.",
        ],
    );
    assert_block(
        runner,
        source,
        &[
            "#    `grax-cli::phase6_snap` joined this group in Phase 6 Slice 8 sub-slice 8b (Story 2): its three",
            "#    canonical `ResultCell` snapshot witnesses each open a real temporary Grax database, matching",
            "#    every other member's real-storage/real-socket concurrency shape rather than the property tests'",
            "#    CPU shape specifically.",
        ],
    );
    assert_block(
        runner,
        source,
        &[
            "[profile.default]",
            "slow-timeout = { period = \"60s\", terminate-after = 3 }",
        ],
    );
    assert_block(
        runner,
        source,
        &[
            "[test-groups]",
            "pty-serial = { max-threads = 1 }",
            "cpu-heavy = { max-threads = 2 }",
        ],
    );
    assert_block(
        runner,
        source,
        &[
            "[[profile.default.overrides]]",
            "filter = 'binary_id(grax-cli::terminal_shell)'",
            "test-group = 'pty-serial'",
        ],
    );
    // Slice 8j gave this checker binary a 360s termination override because its per-file sweeps
    // spawned one `cargo metadata` subprocess per classified file. `cargo_metadata_packages` now runs
    // that subprocess once per test process, so the binary runs under the same default budget as
    // every other binary; a per-binary budget override for it must not come back unreviewed.
    assert!(
        !source.contains("binary_id(grax-storage::phase_r_slice4b_closed_inventory)"),
        "{runner}: the naming checker must run under the default termination budget"
    );
    assert_block(
        runner,
        source,
        &[
            "[[profile.default.overrides]]",
            "filter = '''",
            "    binary_id(grax-storage::space_amp)",
            "  + binary_id(grax-storage::prop_oracle)",
            "  + binary_id(grax-traverse::s5_closer)",
            "  + binary_id(grax-traverse::varlen)",
            "  + binary_id(grax-server::phase6_gate)",
            "  + binary_id(grax-cli::phase6_snap)",
            "  + binary_id(grax-cli::phase6_gate)",
            "'''",
            "test-group = 'cpu-heavy'",
        ],
    );
}

/// Slice 8h5-C2: the `db-space` producer and its Slice 7b proof were neutralized together, so no
/// intermediate state leaves a parser expecting a label the producer no longer prints. The two
/// module-doc facts about the engine's own growth policy and its own per-table statistics are
/// retained, and the `redb_stored_bytes` governed compatibility keys are pinned inside the same blocks as
/// the neutralized text -- so neither the label nor the key it accompanies can move unnoticed. The
/// report-schema, null-availability, copy, reset, and destroy pins carry the rest of the lifecycle
/// contract the renamed label sits inside, so a vocabulary edit cannot silently relax it.
fn assert_slice8h5_db_space_contract() {
    let driver = DB_SPACE_DRIVER_PATH;
    let driver_source = include_str!("../../../bench/graxbench/src/bin/db-space.rs");
    let proof = SLICE7B_LIFECYCLE_PROOF_PATH;
    let proof_source =
        include_str!("../../../bench/graxbench/tests/phase_r_slice7b_incremental_lifecycle.rs");

    assert_eq!(
        engine_lines_of(driver_source),
        DB_SPACE_ALL_ENGINE_LINES,
        "{driver}: the ordered engine-line list changed; classify every difference rather than \
         relaxing this comparison"
    );
    assert_eq!(
        engine_lines_of(proof_source),
        SLICE7B_ALL_ENGINE_LINES,
        "{proof}: the ordered engine-line list changed; every bare engine spelling is retired here \
         and only the governed compatibility keys remain"
    );

    assert_block(
        driver,
        driver_source,
        &[
            "//! Report a loaded database's **structural** footprint, not its file size.",
            "//!",
            "//! `imdb-load`'s `db_bytes` is `fs::metadata().len()`, which redb grows in coarse region tiers —",
            "//! two loads whose real footprints differ by a few hundred MiB can report byte-identical 2.00 GiB",
            "//! or 4.00 GiB file sizes, and a load that crosses a tier boundary appears to double. That makes",
            "//! file size useless for attributing space to a specific table.",
            "//!",
        ],
    );
    assert_block(
        driver,
        driver_source,
        &[
            "//! This sums redb's own unadjusted per-table `stored_bytes + metadata_bytes` over the eleven",
            "//! record, adjacency, index, and counter families Grax measures (so free/fragmented pages, region",
            "//! slack, and the dictionary/catalog/job families are all excluded) alongside the logical",
            "//! per-component breakdown, so a layout change's space effect can be measured directly.",
            "#![forbid(unsafe_code)]",
        ],
    );
    assert_block(
        driver,
        driver_source,
        &[
            "    let file_bytes = measurements.physical_bytes;",
            "    let stored = require_available(\"backend stored bytes\", measurements.backend_stored_bytes);",
            "    let store_live_bytes = optional_measurement(measurements.backend_live_bytes);",
            "    let store_wal_bytes = optional_measurement(measurements.wal_bytes);",
            "    let store_file_count = optional_measurement(measurements.store_file_count);",
            "    let rep = measurements.logical;",
            "    let (nodes, edges) = {",
            "        let v = storage.snapshot_read().expect(\"snapshot read\");",
            "        (",
            "            v.node_count().expect(\"node count\"),",
            "            v.edge_count().expect(\"edge count\"),",
            "        )",
            "    };",
            "",
            "    let stored_per_edge = stored as f64 / edges as f64;",
            "    let report = serde_json::json!({",
            "        \"db\": path,",
            "        \"nodes\": nodes,",
            "        \"edges\": edges,",
            "        \"store_physical_bytes\": file_bytes,",
            "        \"store_logical_bytes\": stored,",
            "        \"redb_stored_bytes\": stored,",
            "        \"store_live_bytes\": store_live_bytes,",
            "        \"store_wal_bytes\": store_wal_bytes,",
            "        \"store_file_count\": store_file_count,",
            "        \"logical\": {",
            "            \"node_records\": rep.node_records,",
            "            \"edge_records\": rep.edge_records,",
            "            \"b_adjacency\": rep.b_adjacency,",
            "            \"e_pair_index\": rep.e_pair_index,",
            "            \"degree_counters\": rep.degree_counters,",
            "            \"label_index\": rep.label_index,",
            "        },",
            "        \"per_edge\": {",
            "            \"store_physical_bytes\": file_bytes as f64 / edges as f64,",
            "            \"store_logical_bytes\": stored_per_edge,",
            "            \"redb_stored_bytes\": stored_per_edge,",
            "        },",
            "    });",
        ],
    );
    assert_block(
        driver,
        driver_source,
        &[
            "    eprintln!(",
            "        \"{path}: {nodes} nodes, {edges} edges | file {:.2} GiB | backend stored {:.2} GiB \\",
            "         ({:.0} B/edge) | E pair logical {:.0} MiB\",",
            "        file_bytes as f64 / (1u64 << 30) as f64,",
            "        stored as f64 / (1u64 << 30) as f64,",
            "        stored as f64 / edges as f64,",
            "        rep.e_pair_index as f64 / (1u64 << 20) as f64,",
            "    );",
        ],
    );
    assert_block(
        proof,
        proof_source,
        &[
            "    assert_eq!(",
            "        object_keys(&report),",
            "        [",
            "            \"db\",",
            "            \"edges\",",
            "            \"logical\",",
            "            \"nodes\",",
            "            \"per_edge\",",
            "            LEGACY_LOGICAL_KEY,",
            "            \"store_file_count\",",
            "            \"store_live_bytes\",",
            "            \"store_logical_bytes\",",
            "            \"store_physical_bytes\",",
            "            \"store_wal_bytes\"",
            "        ]",
            "    );",
            "    assert_eq!(report[\"nodes\"], 2);",
            "    assert_eq!(report[\"edges\"], 1);",
            "    assert_eq!(",
            "        object_keys(&report[\"logical\"]),",
            "        [",
            "            \"b_adjacency\",",
            "            \"degree_counters\",",
            "            \"e_pair_index\",",
            "            \"edge_records\",",
            "            \"label_index\",",
            "            \"node_records\"",
            "        ]",
            "    );",
            "    assert_eq!(",
            "        object_keys(&report[\"per_edge\"]),",
            "        [",
            "            LEGACY_LOGICAL_KEY,",
            "            \"store_logical_bytes\",",
            "            \"store_physical_bytes\"",
            "        ]",
            "    );",
            "    assert_eq!(",
            "        report[\"per_edge\"][\"store_logical_bytes\"],",
            "        report[\"per_edge\"][LEGACY_LOGICAL_KEY]",
            "    );",
            "    assert!(report[\"store_live_bytes\"].is_null());",
            "    assert!(report[\"store_wal_bytes\"].is_null());",
            "    assert!(report[\"store_file_count\"].is_null());",
            "    assert!(report[\"store_physical_bytes\"].as_u64().unwrap() > 0);",
        ],
    );
    assert_block(
        proof,
        proof_source,
        &[
            "    let MeasurementAvailability::Available(direct_stored) = direct.backend_stored_bytes else {",
            "        panic!(\"selected backend must report stored bytes\")",
            "    };",
            "    for key in [\"store_logical_bytes\", LEGACY_LOGICAL_KEY] {",
            "        assert_eq!(report[key], direct_stored);",
            "    }",
        ],
    );
    assert_block(
        proof,
        proof_source,
        &[
            "    graxbench::reset_closed_database(&base, &work).unwrap();",
            "",
            "    let reset =",
            "        OwnedTemporaryDatabase::create(&work_authority, |path| Database::open(path)).unwrap();",
            "    assert_eq!(reset.handle().database_id(), base_lineage);",
            "    let copied = reset",
            "        .handle()",
            "        .node(base_node)",
            "        .unwrap()",
            "        .expect(\"base node must survive\");",
            "    assert!(",
            "        matches!(copied.props.get(&PropKeyId(1)), Some(Value::Str(value)) if value == \"base\"),",
            "        \"copied node must retain the base payload\"",
            "    );",
            "    drop(reset);",
        ],
    );
    assert_block(
        proof,
        proof_source,
        &[
            "    let copied = Command::new(env!(\"CARGO_BIN_EXE_db-space\"))",
            "        .args([",
            "            \"copy\",",
            "            \"--source\",",
            "            source.to_str().unwrap(),",
            "            \"--destination\",",
            "            destination.to_str().unwrap(),",
            "        ])",
            "        .output()",
            "        .unwrap();",
            "    assert!(copied.status.success());",
            "    assert!(copied.stdout.is_empty() && copied.stderr.is_empty());",
            "    let copy = OwnedTemporaryDatabase::create(&destination_authority, |path| Database::open(path))",
            "        .unwrap();",
            "    assert_eq!(copy.handle().database_id(), lineage);",
            "    assert!(copy.handle().node(node).unwrap().is_some());",
            "    let copied_edge = copy",
            "        .handle()",
            "        .edge(edge)",
            "        .unwrap()",
            "        .expect(\"edge must survive copy\");",
            "    assert!(matches!(",
            "        copied_edge.props.get(&PropKeyId(2)),",
            "        Some(Value::Int(7))",
            "    ));",
            "    drop(copy);",
        ],
    );
    assert_block(
        proof,
        proof_source,
        &[
            "    for _ in 0..2 {",
            "        let destroyed = Command::new(env!(\"CARGO_BIN_EXE_db-space\"))",
            "            .args([\"destroy\", \"--db\", destination.to_str().unwrap()])",
            "            .output()",
            "            .unwrap();",
            "        assert!(destroyed.status.success());",
            "        assert!(destroyed.stdout.is_empty() && destroyed.stderr.is_empty());",
            "    }",
            "    assert!(!destination.exists());",
        ],
    );
    assert_block(
        proof,
        proof_source,
        &[
            "    let stored: Vec<&str> = fields[1].split_whitespace().collect();",
            "    assert_eq!(",
            "        [stored[0], stored[1], stored[3], stored[5]],",
            "        [\"backend\", \"stored\", \"GiB\", \"B/edge)\"]",
            "    );",
            "    assert!(stored[4].starts_with('('));",
            "    stored[2]",
            "        .parse::<f64>()",
            "        .expect(\"backend stored GiB must be numeric\");",
            "    stored[4]",
            "        .trim_start_matches('(')",
            "        .parse::<f64>()",
            "        .expect(\"bytes per edge must be numeric\");",
        ],
    );
}

/// Slice 8h5-C3: the copy-on-write / in-place-fast-path and free-page-reuse facts stay attributed to
/// the engine that exhibits them, and the workload they explain stays pinned to them. A retained
/// sentence explaining a measurement is worthless if the measurement can drift out from under it,
/// so the pins cover the whole chain the prose predicts -- the locality enums and the code that
/// acts on them, the arm table, the batch-size defaults, the cross-product execution, the speedup
/// baseline, and the report literals -- each as a complete construct with no editable fragment
/// boundary inside it.
fn assert_slice8h5_cow_in_place_analysis() {
    let edge_ceiling = EDGE_CEILING_DRIVER_PATH;
    let edge_ceiling_source = include_str!("../../../bench/graxbench/src/bin/grax-edge-ceiling.rs");
    let incremental = IMDB_INCREMENTAL_DRIVER_PATH;
    let incremental_source = include_str!("../../../bench/graxbench/src/bin/imdb-incremental.rs");

    assert_eq!(
        engine_lines_of(edge_ceiling_source),
        EDGE_CEILING_ALL_ENGINE_LINES,
        "{edge_ceiling}: the ordered engine-line list changed; classify every difference rather \
         than relaxing this comparison"
    );
    assert_eq!(
        engine_lines_of(incremental_source),
        IMDB_INCREMENTAL_ALL_ENGINE_LINES,
        "{incremental}: the ordered engine-line list changed; the two retained analysis lines, the \
         published-artifact reference, and the compatibility memory binding are the whole set"
    );

    assert_block(
        edge_ceiling,
        edge_ceiling_source,
        &[
            "//! **The 2x2 factorial (Core-P6B write-perf investigation).** Under schema v2 every `create_edge`",
            "//! writes three adjacency rows: `OUT_ADJ`/`OUT_PAIR` keyed by `src`, and `IN_ADJ` keyed by `dst`",
            "//! (`crates/grax-storage/src/tables.rs`). redb is a copy-on-write B-tree whose in-place fast path",
            "//! fires only for a page already dirtied in the current transaction, so a commit's cost tracks how",
            "//! many *distinct* leaves it touches — which makes each direction's key locality an independent",
            "//! factor. Crossing them separates the two:",
        ],
    );
    assert_block(
        edge_ceiling,
        edge_ceiling_source,
        &[
            "//! | arm | iteration order | destination rule | `OUT_ADJ`/`OUT_PAIR` keys | `IN_ADJ` keys |",
            "//! |---|---|---|---|---|",
            "//! | `both_sequential` | ascending `src` | `dst = src + 1` | sequential | sequential |",
            "//! | `out_sequential_in_random` | ascending `src` | `dst = hash(src)` | sequential | random |",
            "//! | `out_random_in_sequential` | permuted `src` | `dst = iteration index` | random | sequential |",
            "//! | `both_random` | permuted `src` | `dst = src + 1` | random | random |",
        ],
    );
    assert_block(
        edge_ceiling,
        edge_ceiling_source,
        &[
            "/// Which order the source nodes are visited in, which fixes `OUT_*` key locality (and, because",
            "/// `EdgeId`s allocate immediately before each insert, also the physical adjacency layout).",
            "#[derive(Clone, Copy, PartialEq, Eq)]",
            "enum Order {",
            "    /// `src` ascending: `OUT_*` inserts are right-edge appends.",
            "    Ascending,",
            "    /// `src` in a deterministic permutation: `OUT_*` inserts land at random positions.",
            "    Permuted,",
            "}",
            "",
            "/// How each edge's destination is chosen, which fixes `IN_*` key locality.",
            "#[derive(Clone, Copy, PartialEq, Eq)]",
            "enum DstRule {",
            "    /// `dst = (src + 1) % n` — tracks `src`, so `IN_*` locality mirrors the iteration order.",
            "    NextSrc,",
            "    /// `dst = hash(src) % n` — uniform, so `IN_*` inserts are random regardless of iteration order.",
            "    HashOfSrc,",
            "    /// `dst = ids[iteration index]` — ascending in visit order, so `IN_*` inserts are appends even",
            "    /// when `src` is permuted. This is the arm that isolates `OUT_*` locality on its own.",
            "    IterationIndex,",
            "}",
            "",
            "struct Arm {",
            "    name: &'static str,",
            "    order: Order,",
            "    dst: DstRule,",
            "    out_locality: &'static str,",
            "    in_locality: &'static str,",
            "}",
        ],
    );
    assert_block(
        edge_ceiling,
        edge_ceiling_source,
        &[
            "const ARMS: &[Arm] = &[",
            "    Arm {",
            "        name: \"both_sequential\",",
            "        order: Order::Ascending,",
            "        dst: DstRule::NextSrc,",
            "        out_locality: \"sequential\",",
            "        in_locality: \"sequential\",",
            "    },",
            "    Arm {",
            "        name: \"out_sequential_in_random\",",
            "        order: Order::Ascending,",
            "        dst: DstRule::HashOfSrc,",
            "        out_locality: \"sequential\",",
            "        in_locality: \"random\",",
            "    },",
            "    Arm {",
            "        name: \"out_random_in_sequential\",",
            "        order: Order::Permuted,",
            "        dst: DstRule::IterationIndex,",
            "        out_locality: \"random\",",
            "        in_locality: \"sequential\",",
            "    },",
            "    Arm {",
            "        name: \"both_random\",",
            "        order: Order::Permuted,",
            "        dst: DstRule::NextSrc,",
            "        out_locality: \"random\",",
            "        in_locality: \"random\",",
            "    },",
            "];",
        ],
    );
    assert_block(
        edge_ceiling,
        edge_ceiling_source,
        &[
            "fn main() {",
            "    let mut nodes = 10_000_000u64;",
            "    let mut node_batch = 100_000u64;",
            "    let mut edge_batch = 100_000u64;",
            "    let mut ceiling_mib = 11 * 1024usize;",
            "    let mut cache_mib = 4 * 1024usize;",
            "    let mut only: Option<String> = None;",
            "    let mut out: Option<String> = None;",
            "    let mut it = std::env::args().skip(1);",
            "    while let Some(k) = it.next() {",
            "        let mut v = || it.next().expect(\"missing value\");",
            "        match k.as_str() {",
            "            \"--nodes\" => nodes = v().parse().unwrap(),",
            "            \"--node-batch\" => node_batch = v().parse().unwrap(),",
            "            \"--edge-batch\" => edge_batch = v().parse().unwrap(),",
            "            \"--ceiling-mib\" => ceiling_mib = v().parse().unwrap(),",
            "            \"--cache-mib\" => cache_mib = v().parse().unwrap(),",
            "            \"--only\" => only = Some(v()),",
            "            \"--out\" => out = Some(v()),",
            "            other => panic!(\"unknown arg {other}\"),",
            "        }",
            "    }",
            "    let budget = Budget {",
            "        ceiling_mib,",
            "        cache_mib,",
            "    };",
            "    let spec = Spec::new(nodes, 1);",
            "",
            "    let mut arms = serde_json::Map::new();",
            "    let mut rates: Vec<(&str, f64)> = Vec::new();",
            "    for arm in ARMS {",
            "        if only.as_deref().is_some_and(|want| want != arm.name) {",
            "            continue;",
            "        }",
            "        eprintln!(\"=== arm {} ===\", arm.name);",
            "        let (edge_secs, node_secs) = run_edge_phase(&budget, &spec, node_batch, edge_batch, arm);",
            "        let rate = nodes as f64 / edge_secs;",
            "        eprintln!(",
            "            \"{}: {:.1}s edges, {:.0} edges/s (OUT {}, IN {})\",",
            "            arm.name, edge_secs, rate, arm.out_locality, arm.in_locality",
            "        );",
            "        rates.push((arm.name, rate));",
            "        arms.insert(",
            "            arm.name.to_owned(),",
            "            serde_json::json!({",
            "                \"out_locality\": arm.out_locality,",
            "                \"in_locality\": arm.in_locality,",
            "                \"node_secs\": node_secs,",
            "                \"edge_secs\": edge_secs,",
            "                \"edge_rate_per_sec\": rate,",
            "            }),",
            "        );",
            "    }",
            "",
            "    // Ratios against the slowest arm, so each direction's isolated contribution is directly",
            "    // readable rather than left to the reader to divide out.",
            "    let baseline = rates.iter().map(|(_, r)| *r).fold(f64::INFINITY, f64::min);",
            "    let speedups: serde_json::Map<String, serde_json::Value> = rates",
            "        .iter()",
            "        .map(|(name, r)| ((*name).to_owned(), serde_json::json!(r / baseline)))",
            "        .collect();",
            "",
            "    let report = serde_json::json!({",
            "        \"engine\": \"grax\",",
            "        \"phase\": \"edge-ceiling (isolated from node creation)\",",
            "        \"nodes\": nodes,",
            "        \"edges_per_arm\": nodes,",
            "        \"node_batch\": node_batch,",
            "        \"edge_batch\": edge_batch,",
            "        \"memory\": {\"ceiling_mib\": ceiling_mib, \"store_cache_mib\": cache_mib, \"redb_cache_mib\": cache_mib},",
            "        \"arms\": arms,",
            "        \"speedup_over_slowest_arm\": speedups,",
            "    });",
            "    let text = serde_json::to_string_pretty(&report).unwrap();",
            "    println!(\"{text}\");",
            "    if let Some(p) = out {",
            "        std::fs::write(p, text).unwrap();",
            "    }",
            "}",
        ],
    );
    assert_block(
        edge_ceiling,
        edge_ceiling_source,
        &[
            "/// A deterministic permutation of `0..n`, Fisher-Yates driven by the harness's own SplitMix64 so",
            "/// the arm is reproducible run to run (and identical across machines) without pulling in an RNG.",
            "fn permutation(n: u64, seed: u64) -> Vec<u64> {",
            "    let mut v: Vec<u64> = (0..n).collect();",
            "    let mut state = seed;",
            "    for i in (1..v.len()).rev() {",
            "        state = splitmix64(state);",
            "        let j = (state % (i as u64 + 1)) as usize;",
            "        v.swap(i, j);",
            "    }",
            "    v",
            "}",
        ],
    );
    assert_block(
        edge_ceiling,
        edge_ceiling_source,
        &[
            "/// Build a fresh database, load `spec.nodes` nodes (timed but reported separately), then time ONLY",
            "/// the edge-creation phase for `arm`. Every arm creates exactly `spec.nodes` edges — one per source",
            "/// node — so the arms differ *only* in key locality, never in work volume.",
            "fn run_edge_phase(",
            "    budget: &Budget,",
            "    spec: &Spec,",
            "    node_batch: u64,",
            "    edge_batch: u64,",
            "    arm: &Arm,",
            ") -> (f64, f64) {",
            "    // Canonicalize the OS temp-dir root before deriving the database path from it: on macOS,",
            "    // `std::env::temp_dir()` resolves under `/var`, itself a symlink to `/private/var`, which",
            "    // `destroy_database`'s own symlink-safety check rejects. Resolving once here keeps the",
            "    // derived path already-canonical; canonicalization runs outside the measured phase below.",
            "    let temp_root = std::fs::canonicalize(std::env::temp_dir())",
            "        .expect(\"canonicalize the OS temp directory root\");",
            "    let path = temp_root.join(format!(",
            "        \"grax-edge-ceiling-{}-{}.db\",",
            "        std::process::id(),",
            "        arm.name",
            "    ));",
            "    let owned = OwnedWorkTarget::create(path, |path| {",
            "        create_db(",
            "            &path.to_string_lossy(),",
            "            *budget,",
            "            load_limits(64_000_000, 8192),",
            "        )",
            "    });",
            "    let db = owned.handle();",
            "    let dict = intern(db);",
            "    let (node_secs, ids) = load_nodes_batch(db, &dict, spec, node_batch, false);",
            "",
            "    // The visit order fixes `OUT_*` locality; materialized up front so it is not part of the",
            "    // timed region.",
            "    let visit: Vec<u64> = match arm.order {",
            "        Order::Ascending => (0..spec.nodes).collect(),",
            "        Order::Permuted => permutation(spec.nodes, spec.seed ^ 0x9E37_79B9),",
            "    };",
            "",
            "    let span = edge_batch.max(1) as usize;",
            "    let t = Instant::now();",
            "    let mut i = 0usize;",
            "    while i < visit.len() {",
            "        let end = (i + span).min(visit.len());",
            "        let w = db.storage().begin_write().expect(\"begin write\");",
            "        w.ingest(|b| {",
            "            for (offset, &src) in visit[i..end].iter().enumerate() {",
            "                let dst = match arm.dst {",
            "                    DstRule::NextSrc => (src + 1) % spec.nodes,",
            "                    DstRule::HashOfSrc => hash2(spec.seed, 0xE_D6E, src) % spec.nodes,",
            "                    DstRule::IterationIndex => (i + offset) as u64 % spec.nodes,",
            "                };",
            "                b.create_edge(",
            "                    ids[src as usize],",
            "                    ids[dst as usize],",
            "                    dict.knows,",
            "                    PropMap::new(),",
            "                )?;",
            "            }",
            "            Ok(())",
            "        })",
            "        .expect(\"ingest edges\");",
            "        w.commit().expect(\"commit edges\");",
            "        i = end;",
            "        if i.is_multiple_of(span * 10) || i == visit.len() {",
            "            eprintln!(",
            "                \"  {} {i}/{} {:.0}/s\",",
            "                arm.name,",
            "                visit.len(),",
            "                i as f64 / t.elapsed().as_secs_f64()",
            "            );",
            "        }",
            "    }",
            "    let edge_secs = t.elapsed().as_secs_f64();",
            "",
            "    let verified_edges = db.storage().edge_count().expect(\"verify edge count\");",
            "    assert_eq!(verified_edges, spec.nodes, \"one edge per node expected\");",
            "",
            "    owned.close();",
            "    let _: Vec<NodeId> = ids;",
            "    (edge_secs, node_secs)",
            "}",
        ],
    );

    assert_block(
        incremental,
        incremental_source,
        &[
            "//! The two axes are expected to interact rather than act independently: redb's in-place fast path",
            "//! fires only for a page **already dirtied in the current transaction**, so a 1-edge transaction",
            "//! can never reuse a dirty page no matter how tight the working set. Locality should therefore pay",
            "//! only in combination with batching. Measuring the cross product is what tests that.",
            "#![forbid(unsafe_code)]",
        ],
    );
    assert_block(
        incremental,
        incremental_source,
        &[
            "fn main() {",
            "    let mut base = concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/../../data/imdb-42-ingest.db\").to_string();",
            "    let mut work = concat!(",
            "        env!(\"CARGO_MANIFEST_DIR\"),",
            "        \"/../../data/imdb-incremental.db\"",
            "    )",
            "    .to_string();",
            "    let mut arms: Vec<u64> = vec![1, 10, 100, 1000];",
            "    // `0` is a sentinel meaning \"the whole node space\" (the uniformly-random control).",
            "    let mut working_sets: Vec<u64> = vec![0];",
            "    let mut edges_per_arm = 20_000u64;",
            "    let mut ceiling_mib = 11 * 1024usize;",
            "    let mut cache_mib = 4 * 1024usize;",
            "    let mut device = \"nvme1n1\".to_string();",
            "    // Durable bytes one edge adds, measured on the bulk ingest run",
            "    // (`imdb_load_ingest_2m_redb420.json`: 3.50 GiB db growth / 7,154,861 edges). Used as the",
            "    // amplification denominator because at incremental volumes the FILE barely grows -- redb reuses",
            "    // freed pages -- so file growth is ~0 and useless as a denominator. Dividing by this reference",
            "    // reproduces the known 17.7x for the bulk arm, which is what validates the metric.",
            "    let mut durable_bytes_per_edge = 525.0f64;",
            "    let mut out: Option<String> = None;",
            "    let mut it = std::env::args().skip(1);",
            "    while let Some(k) = it.next() {",
            "        let mut v = || it.next().expect(\"missing value\");",
            "        match k.as_str() {",
            "            \"--base\" => base = v(),",
            "            \"--work\" => work = v(),",
            "            \"--arms\" => arms = v().split(',').map(|s| s.parse().unwrap()).collect(),",
            "            \"--working-sets\" => working_sets = v().split(',').map(|s| s.parse().unwrap()).collect(),",
            "            \"--edges-per-arm\" => edges_per_arm = v().parse().unwrap(),",
            "            \"--ceiling-mib\" => ceiling_mib = v().parse().unwrap(),",
            "            \"--cache-mib\" => cache_mib = v().parse().unwrap(),",
            "            \"--device\" => device = v(),",
            "            \"--durable-bytes-per-edge\" => durable_bytes_per_edge = v().parse().unwrap(),",
            "            \"--out\" => out = Some(v()),",
            "            other => panic!(\"unknown arg {other}\"),",
            "        }",
            "    }",
            "    let budget = Budget {",
            "        ceiling_mib,",
            "        cache_mib,",
            "    };",
            "",
            "    let base_bytes = grax_storage::database_physical_bytes(&base)",
            "        .unwrap_or_else(|e| panic!(\"base db {base}: {e}\"));",
            "    eprintln!(",
            "        \"base graph: {} ({:.2} GiB)\",",
            "        base,",
            "        base_bytes as f64 / (1u64 << 30) as f64",
            "    );",
            "",
            "    let mut results = serde_json::Map::new();",
            "    for &ws in &working_sets {",
            "        for &txn_edges in &arms {",
            "            // Fresh copy per arm, outside the counter window, so every arm sees the identical tree and",
            "            // the copy's own device writes are not attributed to the measurement.",
            "            graxbench::reset_closed_database(&base, &work)",
            "                .expect(\"reset work database from closed base\");",
            "",
            "            let db = graxbench::open_db(&work, budget);",
            "            let (node_count, edges_before) = {",
            "                let v = db.storage().snapshot_read().expect(\"snapshot read\");",
            "                (",
            "                    v.node_count().expect(\"node count\"),",
            "                    v.edge_count().expect(\"edge count\"),",
            "                )",
            "            };",
            "            let dict = graxbench::intern(&db);",
            "",
            "            // The hot subset. Chosen randomly across the whole id space rather than as a contiguous",
            "            // run, because nodes a live workload has \"recently touched\" were created at different times",
            "            // and are scattered through the key space -- a contiguous pool would flatter the result by",
            "            // making the adjacency pages artificially adjacent.",
            "            let pool_size = if ws == 0 {",
            "                node_count",
            "            } else {",
            "                ws.min(node_count)",
            "            };",
            "            let pool: Vec<u64> = (0..pool_size)",
            "                .map(|i| splitmix64(0x9001_0000_0000_0001u64 ^ i) % node_count + 1)",
            "                .collect();",
            "            let endpoints: Vec<(u64, u64)> = (0..edges_per_arm)",
            "                .map(|i| {",
            "                    let s = pool[(splitmix64(0x1CA5_EED0_0000_0001u64 ^ i) % pool_size) as usize];",
            "                    let d = pool[(splitmix64(0x1CB5_EED0_0000_0002u64 ^ i) % pool_size) as usize];",
            "                    (s, d)",
            "                })",
            "                .collect();",
            "",
            "            let before = read_counters(&work, &device).expect(\"read physical-I/O counters\");",
            "            let mut samples = Vec::with_capacity((edges_per_arm / txn_edges) as usize + 1);",
            "            let t0 = Instant::now();",
            "            let mut written = 0u64;",
            "            let mut i = 0usize;",
            "            while i < endpoints.len() {",
            "                let end = (i + txn_edges as usize).min(endpoints.len());",
            "                let t = Instant::now();",
            "                let w = db.storage().begin_write().expect(\"begin write\");",
            "                w.ingest(|b| {",
            "                    for &(s, d) in &endpoints[i..end] {",
            "                        b.create_edge(",
            "                            grax::NodeId(s),",
            "                            grax::NodeId(d),",
            "                            dict.knows,",
            "                            PropMap::new(),",
            "                        )?;",
            "                    }",
            "                    Ok(())",
            "                })",
            "                .expect(\"ingest\");",
            "                w.commit().expect(\"commit\");",
            "                samples.push(t.elapsed());",
            "                written += (end - i) as u64;",
            "                i = end;",
            "            }",
            "            let wall = t0.elapsed();",
            "            let after = read_counters(&work, &device).expect(\"read physical-I/O counters\");",
            "            let edges_after = db",
            "                .storage()",
            "                .snapshot_read()",
            "                .expect(\"snapshot read\")",
            "                .edge_count()",
            "                .expect(\"edge count\");",
            "            assert_eq!(",
            "                edges_after - edges_before,",
            "                written,",
            "                \"every attempted edge must have been created\"",
            "            );",
            "",
            "            let stats = Stats::from_samples(samples, wall, written);",
            "            let amp = phase_amplification(&format!(\"txn={txn_edges}\"), before, after)",
            "                .expect(\"compute write amplification\");",
            "            // Per-edge physical cost is the figure that matters for a live graph: bulk amortization is",
            "            // exactly what an incremental workload does not get.",
            "            let proc_bytes = amp[\"process_write_bytes\"].as_u64().unwrap_or(0);",
            "            let per_edge = proc_bytes as f64 / written as f64;",
            "            let amp_vs_durable = per_edge / durable_bytes_per_edge;",
            "            let ws_label = if ws == 0 {",
            "                \"all\".to_string()",
            "            } else {",
            "                ws.to_string()",
            "            };",
            "            eprintln!(",
            "                \"ws={ws_label:<9} txn={txn_edges:<5} {:>8.0} edges/s  p50 {:>7.3} ms  \\",
            "             {:>9.0} B/edge  {:>5.0}x amplification\",",
            "                written as f64 / wall.as_secs_f64(),",
            "                stats.p50_ms,",
            "                per_edge,",
            "                amp_vs_durable,",
            "            );",
            "",
            "            results.insert(",
            "                format!(\"ws={ws_label},txn={txn_edges}\"),",
            "                serde_json::json!({",
            "                    \"working_set\": if ws == 0 { node_count } else { ws },",
            "                    \"working_set_is_whole_graph\": ws == 0,",
            "                    \"txn_edges\": txn_edges,",
            "                    \"edges_written\": written,",
            "                    \"wall_secs\": wall.as_secs_f64(),",
            "                    \"edges_per_sec\": written as f64 / wall.as_secs_f64(),",
            "                    \"commits\": stats.ops,",
            "                    \"commit_p50_ms\": stats.p50_ms,",
            "                    \"commit_p90_ms\": stats.p90_ms,",
            "                    \"commit_p99_ms\": stats.p99_ms,",
            "                    \"commit_max_ms\": stats.max_ms,",
            "                    \"bytes_written_per_edge\": per_edge,",
            "                    \"amplification_vs_durable_bytes_per_edge\": amp_vs_durable,",
            "                    // Retained for completeness, but its `*_amplification` ratios are null at these",
            "                    // volumes: the file does not measurably grow, so the denominator is ~0.",
            "                    \"raw_counters\": amp,",
            "                }),",
            "            );",
            "            drop(db);",
            "            grax_storage::destroy_database(&work).expect(\"destroy closed work database\");",
            "        }",
            "    }",
            "",
            "    let report = serde_json::json!({",
            "        \"dataset\": \"imdb\",",
            "        \"measurement\": \"incremental edge writes into an already-large graph\",",
            "        \"base_db\": base,",
            "        \"base_db_bytes\": base_bytes,",
            "        \"edges_per_arm\": edges_per_arm,",
            "        \"durable_bytes_per_edge_reference\": durable_bytes_per_edge,",
            "        \"working_sets\": working_sets,",
            "        \"memory\": {\"ceiling_mib\": ceiling_mib, \"store_cache_mib\": cache_mib, \"redb_cache_mib\": cache_mib},",
            "        \"device\": device,",
            "        \"arms\": results,",
            "    });",
            "    let text = serde_json::to_string_pretty(&report).unwrap();",
            "    println!(\"{text}\");",
            "    if let Some(p) = out {",
            "        std::fs::write(p, text).unwrap();",
            "    }",
            "}",
        ],
    );
}

/// Slice 8h5-C4: `grax-load`'s fail-closed availability diagnostic and its Slice 7c proof were
/// neutralized together, so the producer and the test that asserts the producer measures what it
/// publishes never disagree. The measurement stays fail-closed -- the pinned `match` has no
/// defaulting arm, and the pinned site test still forbids a second measurement site, a raw
/// `fs::metadata` read, the test-only accessor, and `unwrap_or(0)`.
fn assert_slice8h5_grax_load_availability() {
    let loader = GRAX_LOAD_DRIVER_PATH;
    let loader_source = include_str!("../../../bench/graxbench/src/bin/grax-load.rs");
    let proof = SLICE7C_MEASUREMENT_PROOF_PATH;
    let proof_source =
        include_str!("../../../bench/graxbench/tests/phase_r_slice7c_benchmark_measurements.rs");

    assert_eq!(
        engine_lines_of(loader_source),
        GRAX_LOAD_ALL_ENGINE_LINES,
        "{loader}: the ordered engine-line list changed; every bare engine spelling is retired here \
         and only the governed compatibility keys remain"
    );
    assert_eq!(
        engine_lines_of(proof_source),
        SLICE7C_ALL_ENGINE_LINES,
        "{proof}: the ordered engine-line list changed; every bare engine spelling is retired here \
         and only the governed compatibility keys remain"
    );

    assert_block(
        loader,
        loader_source,
        &[
            "    let measurements = db",
            "        .storage()",
            "        .lifecycle_measurements()",
            "        .expect(\"lifecycle measurements\");",
            "    let file_bytes = measurements.physical_bytes;",
            "    let stored = match measurements.backend_stored_bytes {",
            "        MeasurementAvailability::Available(bytes) => bytes,",
            "        MeasurementAvailability::Unavailable => {",
            "            panic!(\"stored-byte measurement unavailable for selected backend\")",
            "        }",
            "    };",
        ],
    );
    assert_block(
        loader,
        loader_source,
        &[
            "    let report = serde_json::json!({",
            "        \"engine\": \"grax\",",
            "        \"phase\": \"load\",",
            "        \"node_mode\": node_mode,",
            "        \"phases\": phases,",
            "        \"edge_mode\": \"ingest-batch\",",
            "        \"edge_order\": edge_order.as_report_str(),",
            "        \"spec\": {\"nodes\": spec.nodes, \"edges\": spec.edges(), \"edges_per_node\": spec.edges_per_node,",
            "                 \"seed\": format!(\"{:#x}\", spec.seed)},",
            "        \"batch\": batch,",
            "        \"edge_batch\": edge_batch,",
            "        \"write_caps\": {\"max_mutations\": max_mutations, \"max_write_mib\": max_write_mib},",
            "        \"memory\": {\"ceiling_mib\": budget.ceiling_mib, \"store_cache_mib\": budget.cache_mib, \"redb_cache_mib\": budget.cache_mib},",
            "        \"node_secs\": node_secs,",
            "        \"index_secs\": index_secs,",
            "        \"edge_secs\": edge_secs,",
            "        \"id_recovery_secs\": id_recovery_secs,",
            "        \"total_secs\": total,",
            "        \"node_rate_per_sec\": spec.nodes as f64 / node_secs,",
            "        \"edge_rate_per_sec\": spec.edges() as f64 / edge_secs,",
            "        \"store_physical_bytes\": file_bytes,",
            "        \"store_logical_bytes\": stored,",
            "        \"redb_stored_bytes\": stored,",
            "        \"stored_bytes_per_element\": stored as f64 / (spec.nodes + spec.edges()) as f64,",
            "        \"verified\": {\"nodes\": verified_nodes, \"edges\": verified_edges},",
            "    });",
        ],
    );

    assert_block(
        proof,
        proof_source,
        &[
            "    assert_eq!(",
            "        object_keys(&report),",
            "        vec![",
            "            \"batch\",",
            "            \"edge_batch\",",
            "            \"edge_mode\",",
            "            \"edge_order\",",
            "            \"edge_rate_per_sec\",",
            "            \"edge_secs\",",
            "            \"engine\",",
            "            \"id_recovery_secs\",",
            "            \"index_secs\",",
            "            \"memory\",",
            "            \"node_mode\",",
            "            \"node_rate_per_sec\",",
            "            \"node_secs\",",
            "            \"phase\",",
            "            \"phases\",",
            "            LEGACY_LOGICAL_KEY,",
            "            \"spec\",",
            "            \"store_logical_bytes\",",
            "            \"store_physical_bytes\",",
            "            \"stored_bytes_per_element\",",
            "            \"total_secs\",",
            "            \"verified\",",
            "            \"write_caps\",",
            "        ]",
            "    );",
        ],
    );
    assert_block(
        proof,
        proof_source,
        &[
            "    let persisted: serde_json::Value =",
            "        serde_json::from_slice(&std::fs::read(&output_path).unwrap()).unwrap();",
            "    assert_eq!(persisted, report);",
        ],
    );
    assert_block(
        proof,
        proof_source,
        &[
            "    assert_eq!(",
            "        report[\"memory\"]",
            "            .as_object()",
            "            .unwrap()",
            "            .keys()",
            "            .collect::<Vec<_>>(),",
            "        [\"ceiling_mib\", LEGACY_CACHE_KEY, \"store_cache_mib\"]",
            "    );",
            "    for key in [\"store_cache_mib\", LEGACY_CACHE_KEY] {",
            "        assert_eq!(report[\"memory\"][key], 32);",
            "    }",
            "    let reported_physical = report[\"store_physical_bytes\"].as_u64().unwrap();",
            "    assert!(reported_physical > 0);",
            "    let database =",
            "        OwnedTemporaryDatabase::create(&database_authority, |path| Database::open(path)).unwrap();",
            "    let direct = database.handle().lifecycle_measurements().unwrap();",
            "    let MeasurementAvailability::Available(stored) = direct.backend_stored_bytes else {",
            "        panic!(\"selected backend must report stored bytes\")",
            "    };",
            "    for key in [\"store_logical_bytes\", LEGACY_LOGICAL_KEY] {",
            "        assert_eq!(report[key], stored);",
            "    }",
            "    assert!(stored > 0);",
            "    drop(database);",
        ],
    );
    assert_block(
        proof,
        proof_source,
        &[
            "    destroy_database(&database_path).unwrap();",
            "    database_authority.checked_cleanup().unwrap();",
            "    std::fs::remove_file(output_path).unwrap();",
        ],
    );
    assert_block(
        proof,
        proof_source,
        &[
            "fn grax_load_has_one_fail_closed_neutral_measurement_site() {",
            "    let source = include_str!(\"../src/bin/grax-load.rs\");",
            "    assert_eq!(source.matches(\".lifecycle_measurements()\").count(), 1);",
            "    assert!(!source.contains(\"std::fs::metadata(&db_path)\"));",
            "    assert!(!source.contains(\"backend_stored_bytes_for_test\"));",
            "    assert!(!source.contains(\"unwrap_or(0)\"));",
            "}",
        ],
    );
}

/// Slice 8h5-C5: the external concurrency driver is engine-free. Its edited sentence concluded a
/// claim about *Grax's* single-writer topology, not about the engine, so the engine's name was a
/// Grax fact wearing it. The file has no compiler and no test of its own beyond the Slice 7b bridge
/// check, so these pins are its only structural proof. Each one closes on the next **dedented**
/// line, because Python suite membership is indentation: without that anchor an indented statement
/// appended to a pinned suite would still leave every pinned line matching.
fn assert_slice8h5_external_concurrency_driver() {
    let driver = "bench/py/write_concurrency_http.py";
    let driver_source = include_str!("../../../bench/py/write_concurrency_http.py");
    assert_engine_free(driver, driver_source);

    assert_block(
        driver,
        driver_source,
        &[
            "\"\"\"Concurrent-writer measurement over Grax's HTTP transport (`grax-serve`'s `POST /query`).",
            "",
            "Every incremental-write number published so far in this investigation",
            "(`docs/imdb-benchmark-findings.md` SS8.10-8.12, `imdb-incremental[-unwind].rs`) came from ONE thread",
            "issuing writes one at a time, in-process, with zero network latency between commits. Grax's write",
            "path is architecturally single-writer regardless (`crates/grax-server/src/writer.rs`: one dedicated",
            "`grax-writer` OS thread draining a bounded FIFO queue through the shared storage `WriteGate`), so",
            "two physical commits never run at the same time no matter how many clients there are.",
            "",
            "Serialized does not mean one-write-per-commit, though. The writer lane drains opportunistically:",
            "`drain_coalescible_batch` pulls up to `max_write_batch_size` queued plain writes (shipped default",
            "32, `crates/grax-server/src/config.rs`) into ONE shared physical commit, so a deeper queue means",
            "fewer, larger commits rather than the same commits arriving sooner.",
            "",
            "So concurrency has two distinct routes to a higher rate, and this measurement does not separate",
            "them. (1) Idle-gap filling: an embedded single-threaded caller has no gap between one commit",
            "finishing and the next starting, while a real HTTP client does -- request marshalling, the network",
            "round trip, JSON parse -- and a single client's idle gap leaves the writer lane idle too, whereas",
            "several connections keep its queue non-empty. (2) Commit coalescing: a non-empty queue is also what",
            "lets the drain batch, amortizing one fsync over up to 32 writes. Both effects grow with N, so read",
            "the result as their combined effect, not as evidence for either alone; separately, comparing level",
            "1 against the embedded numbers shows how much overhead HTTP itself adds.",
        ],
    );
    assert_block(
        driver,
        driver_source,
        &[
            "Each concurrency level uses a FRESH copy of the base database (copied before the server starts, so",
            "its own write is not measured) and writes the same total edge count, split evenly across N",
            "connections, matching `imdb-incremental.rs`'s per-arm methodology: same tree size and volume at",
            "every N, so N is the only thing that varies.",
        ],
    );
    assert_block(
        driver,
        driver_source,
        &[
            "def run_one_level(host, port, endpoints, threads, rows_per_request):",
            "    \"\"\"Split `endpoints` evenly across `threads` HTTP connections, each issuing one write per",
            "    `rows_per_request`-sized chunk, and return (wall_secs, edges_written).\"\"\"",
            "    per_thread = [endpoints[i::threads] for i in range(threads)]",
            "    errors = []",
            "    written = [0] * threads",
            "",
            "    def worker(idx, my_endpoints):",
            "        conn = http.client.HTTPConnection(host, port, timeout=60)",
            "        try:",
            "            i = 0",
            "            while i < len(my_endpoints):",
            "                chunk = my_endpoints[i:i + rows_per_request]",
            "                rows = [{\"a\": a, \"b\": b} for a, b in chunk]",
            "                run_write(conn, STMT, rows)",
            "                written[idx] += len(chunk)",
            "                i += rows_per_request",
            "        except Exception as e:  # noqa: BLE001 -- surfaced to the main thread below",
            "            errors.append(e)",
            "        finally:",
            "            conn.close()",
            "",
            "    pool = [threading.Thread(target=worker, args=(i, e)) for i, e in enumerate(per_thread)]",
            "    t0 = time.perf_counter()",
            "    for t in pool:",
            "        t.start()",
            "    for t in pool:",
            "        t.join()",
            "    wall = time.perf_counter() - t0",
            "    if errors:",
            "        raise errors[0]",
            "    return wall, sum(written)",
            "",
            "",
            "def main(argv):",
        ],
    );
    assert_block(
        driver,
        driver_source,
        &[
            "def main(argv):",
            "    args = {",
            "        \"base-db\": None, \"work-db\": None, \"persons\": None, \"grax-serve-bin\": None,",
            "        \"lifecycle-bin\": None,",
            "        \"port\": \"8010\", \"edges-per-level\": \"20000\", \"rows-per-request\": \"1\",",
            "        \"levels\": \"1,2,4,8,16\", \"ceiling-mib\": \"11264\", \"cache-mib\": \"4096\",",
            "        \"out\": None,",
            "    }",
            "    it = iter(argv)",
            "    for k in it:",
            "        key = k.lstrip(\"-\")",
            "        if key not in args:",
            "            raise SystemExit(f\"unknown arg {k}\")",
            "        args[key] = next(it)",
            "    for required in (\"base-db\", \"work-db\", \"persons\", \"grax-serve-bin\", \"lifecycle-bin\"):",
            "        if not args[required]:",
            "            raise SystemExit(f\"--{required} is required\")",
            "",
            "    persons = first_column(args[\"persons\"])",
            "    log(f\"person pool: {len(persons):,}\")",
            "    rng = random.Random(SEED)",
            "    edges_per_level = int(args[\"edges-per-level\"])",
            "    endpoints_master = [",
            "        (persons[rng.randrange(len(persons))], persons[rng.randrange(len(persons))])",
            "        for _ in range(edges_per_level)",
            "    ]",
            "",
            "    levels = [int(x) for x in args[\"levels\"].split(\",\")]",
            "    rows_per_request = int(args[\"rows-per-request\"])",
            "    host, port = \"127.0.0.1\", int(args[\"port\"])",
            "    results = {}",
            "",
            "    for threads in levels:",
            "        copy_closed_database(args[\"lifecycle-bin\"], args[\"base-db\"], args[\"work-db\"])",
            "        proc = None",
            "        try:",
            "            proc = subprocess.Popen(",
            "                [args[\"grax-serve-bin\"], \"--db\", args[\"work-db\"], \"--port\", str(port),",
            "                 \"--ceiling-mib\", args[\"ceiling-mib\"], \"--cache-mib\", args[\"cache-mib\"],",
            "                 \"--read-concurrency\", str(max(16, threads)),",
            "                 \"--max-inflight-reads\", \"256\"],",
            "                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,",
            "            )",
            "            wait_for_server(host, port)",
            "            wall, written = run_one_level(host, port, endpoints_master, threads, rows_per_request)",
            "            rate = written / wall",
            "            log(f\"threads={threads:<3} {rate:>8.0f} edges/s  wall {wall:>7.2f}s  \"",
            "                f\"({rows_per_request} rows/request)\")",
            "            results[str(threads)] = {",
            "                \"threads\": threads, \"edges_written\": written, \"wall_secs\": wall,",
            "                \"edges_per_sec\": rate, \"rows_per_request\": rows_per_request,",
            "            }",
            "        finally:",
            "            if proc is not None:",
            "                proc.terminate()",
            "                try:",
            "                    proc.wait(timeout=10)",
            "                except subprocess.TimeoutExpired:",
            "                    proc.kill()",
            "                    proc.wait()",
            "            destroy_database(args[\"lifecycle-bin\"], args[\"work-db\"])",
            "",
            "    baseline = results.get(\"1\", {}).get(\"edges_per_sec\")",
            "    report = {",
            "        \"dataset\": \"imdb-rich\", \"transport\": \"http\", \"measurement\": \"concurrent writers\",",
            "        \"statement\": STMT, \"edges_per_level\": edges_per_level, \"levels\": levels,",
            "        \"results\": results,",
            "        \"speedup_over_1_writer\": (",
            "            {k: v[\"edges_per_sec\"] / baseline for k, v in results.items()} if baseline else None",
            "        ),",
            "    }",
            "    text = json.dumps(report, indent=2)",
            "    print(text)",
            "    if args[\"out\"]:",
            "        with open(args[\"out\"], \"w\") as f:",
            "            f.write(text)",
            "",
            "",
            "if __name__ == \"__main__\":",
            "    main(sys.argv[1:])",
        ],
    );
}

/// Phase R Slice 8h6-C1: the IMDb benchmark findings name no engine as Grax's product database.
///
/// The whole-ordered `engine_lines_of` comparison is the primary guard: it fixes the exact text,
/// order, and multiplicity of every engine-naming line, so a reintroduced product-facing claim, a
/// silently deleted retention, and a reworded retention all fail. The block pins then hold each
/// retained line inside its complete construct -- a whole paragraph, a whole table with its header
/// and every row, or a whole section through its next heading -- so the surrounding sentence that
/// makes the retention *about redb* cannot be gutted while the pinned line survives.
fn assert_slice8h6_imdb_findings(tracked: &[(String, String)]) {
    let label = "docs/imdb-benchmark-findings.md";
    let source = include_str!("../../../docs/imdb-benchmark-findings.md");
    assert_eq!(
        engine_lines_of(source),
        IMDB_FINDINGS_ENGINE_LINES,
        "redacted"
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "engines return identical answers.",
            "",
            "---",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "   considerably (§8).",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "redacted",
            "print, at tier B:",
            "",
            "redacted",
            "|---|---|---|",
            "| 100k – 500k | 24,887/s | 34,972/s |",
            "| 500k – 1M | 20,643/s | 34,543/s |",
            "| 1M – 2M | 18,212/s | 34,134/s |",
            "| 2M – 3M | 16,774/s | 33,504/s |",
            "| 3M – 4M | 15,444/s | 33,299/s |",
            "| 4M – 5M | 14,203/s | 32,708/s |",
            "| 5M – 6M | 13,974/s | 32,301/s |",
            "| 6M – 7M | 13,731/s | 32,576/s |",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "expensive.**",
            "",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "  `edges_between`).",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "  creation.",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "matters much.**",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "### 8.1 Ranked options",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "### 8.1 Ranked options",
            "",
            "redacted",
            "redacted",
            "",
            "redacted",
            "|---|---|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "### 8.3 Do not do these",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "  (`Cargo.toml:58`, ADR-002/055).",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "redacted",
            "",
            "redacted",
            "|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "tuning will flatten that curve.",
            "",
            "What landed, precisely:",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "and an edge base.",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "available.",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
            "|---|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
            "|---|---|---|---|---|---|",
            "redacted",
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "- 1.13 × 1.74 = 1.97 ✓.",
            "",
            "redacted",
            "choice:**",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "`bench/results/imdb_load_ingest_2m_amplification.json`.",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "which is what validates the metric.",
            "",
            "redacted",
            "|---|---|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "  §8.11.",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "but blocked behind G4-engine).",
            "",
            "redacted",
            "redacted",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "artificially neighbouring.",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "locality-independent.",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "batching.",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
            "|---|---|---|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "aside (see below).",
            "",
            "redacted",
            "redacted",
            "",
            "| | with `IN_PAIR` | without | Δ |",
            "|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "`IN_PAIR` slack.",
            "",
            "redacted",
            "",
            "redacted",
            "|---|---|---|",
            "redacted",
            "| without | 1.621 µs | **1.442 µs** |",
            "",
            "redacted",
            "redacted",
            "comparable to Neo4j:",
            "",
            "redacted",
            "|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
            "|---|---|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "no incremental-safe lever can.",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "`bench/results/{imdb_load_ingest_no_in_pair,imdb_rich_load_{with,no}_in_pair,imdb_rich_unwind_{with,no}_in_pair,pair_probe_{with,no}_in_pair}.json`.",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "",
            "```rust",
            "redacted",
            "redacted",
            "```",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "| arm | key | B/row | rows/s |",
            "|---|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "",
            "| component | B/edge | share |",
            "|---|---|---|",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "unmeasured and unproposed here.",
            "",
            "redacted",
            "redacted",
            "the figures quoted above).",
            "",
            "redacted",
        ],
    );
    let governed = tracked_source(tracked, GOVERNED_CLAIM_SURFACE_PATH);
    let rewritten = IMDB_GOVERNED_RECORD[0];
    assert_eq!(
        source.matches(rewritten).count(),
        1,
        "redacted"
    );
    assert!(
        !governed.contains(&format!("\"candidate_sentence\": \"{rewritten}")),
        "redacted"
    );
}

/// Phase R Slice 8h6-C2: the Neo4j comparison findings name no engine as Grax's product database.
///
/// Four occurrences that presented redb as Grax's storage identity were neutralized; the five that
/// remain analyze redb's own copy-on-write and file-growth behavior as the measured cause of the
/// edge-ingest collapse. The section pins cover both, so the neutralized replacements are held as
/// firmly as the retentions.
fn assert_slice8h6_neo4j_comparison_findings(tracked: &[(String, String)]) {
    let label = "docs/neo4j-comparison-findings.md";
    let source = include_str!("../../../docs/neo4j-comparison-findings.md");
    assert_eq!(
        engine_lines_of(source),
        NEO4J_COMPARISON_SELECTED_ENGINE_LINES,
        "redacted"
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
            "|---|---:|---:|",
            "redacted",
            "| index build | 12.1 s | 2.7 s |",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "`cap.legacy.load.offline_bulk_import`.",
            "",
            "redacted",
            "",
            "redacted",
            "|---|---:|---:|---:|",
            "redacted",
            "| one_hop | – | 0.129 ms | 0.640 ms |",
            "redacted",
            "redacted",
            "| degree | – | 0.118 ms | 0.355 ms |",
            "",
            "redacted",
            "redacted",
            "embedded number is ~58 µs.",
            "",
            "**Writes, p50 latency:**",
            "",
            "| leg | Grax | Neo4j | note |",
            "|---|---:|---:|---|",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "",
            "```rust",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "```",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "40M edges, at large batches).",
            "",
            "redacted",
            "redacted",
            "redacted",
            "below addresses.",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "new storage format.",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "`OUT_ADJ`/`IN_ADJ` redb",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "records, not two. That's",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "access pattern.",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "redacted",
            "",
            "redacted",
            "redacted",
            "first:",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "   still requires the log write.",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "redacted",
            "",
            "## 8. What's better where — summary",
        ],
    );
    assert_block(
        GOVERNED_CLAIM_SURFACE_PATH,
        tracked_source(tracked, GOVERNED_CLAIM_SURFACE_PATH),
        NEO4J_GOVERNED_RECORD,
    );
}

/// Phase R Slice 8h6-C3: the durability specification and its index name no engine as Grax's
/// storage model.
///
/// `spec/README.md` must carry no engine name at all; its whole specification table and its
/// governed record are pinned. For `spec/durability.md` the whole-ordered `engine_lines_of`
/// comparison fixes every retained line, and the section pins hold the `Immediate`, recovery,
/// ownership, admission, bounded-write, lifecycle, and corruption contracts around them.
fn assert_slice8h6_durability_specification(tracked: &[(String, String)]) {
    {
        let label = SPEC_INDEX_PATH;
        let source = include_str!("../../../spec/README.md");
        assert_engine_free(label, source);
        assert_block(
            label,
            source,
            &[
                "| Spec | Pins | Consumed by |",
                "|------|------|-------------|",
                "| [value-semantics.md](value-semantics.md) | the three `Value` regimes (predicate-eq / total-order / grouping-hash), unified exact numeric model (no `f64` coercion), null/missing/special-float rules, indexable types + collation + `max_index_key_bytes` | P0C `grax-core`, P3 `OrderKey`, P4 executor |",
                "| [resultcell-semantics.md](resultcell-semantics.md) | recursive `ResultCell`, entity identity (UUID-led), cross-category total order, cross-lineage, recursive normalization, max nesting depth | P0C `grax-core`, P2 `EvalCell`, P4, P5 wire |",
                "| [aggregate-semantics.md](aggregate-semantics.md) | the six aggregates and every edge case (null elimination, empty, promotion, overflow, `NaN`, mixed-type `min`/`max`, `collect`) | P4 |",
                "| [durability.md](durability.md) | storage model, `Immediate` durability, recovery mode, ACID (declared model), lifecycle (backup/compaction/migration), ownership, admission, bounded writes, provisional constants | P1, P3, P5, P7 |",
                "| [perf-contract.md](perf-contract.md) | hard floors vs aspirational targets, datasets, workloads, the per-`Database` memory budget | P0B (measures), every later perf gate |",
            ],
        );
    }
    let label = DURABILITY_SPEC_PATH;
    let source = include_str!("../../../spec/durability.md");
    assert_eq!(
        engine_lines_of(source),
        DURABILITY_SPEC_SELECTED_ENGINE_LINES,
        "spec/durability.md engine-naming lines are exactly the 13 verified redb retentions"
    );
    assert_block(
        label,
        source,
        &[
            "## 1. Storage engine (ADR-002/055)",
            "",
            "- **redb 4.x** — pure-Rust embedded, ACID, MVCC (single writer / many snapshot readers), **COW",
            "  B-trees over regular file I/O plus a configurable user-space page cache — NOT mmap** (mmap removed",
            "  in redb 0.14.0 as unsound). The performance model is **cache-hit vs. file-read syscall**, not",
            "  page-fault; the cache is part of process RSS and is a **fixed startup reservation** in the memory",
            "  governor (ADR-058, `perf-contract.md`).",
            "- **Pin the exact redb version** and define an **upgrade policy**. The redb *file-format* upgrade",
            "  toolchain is a **distinct contract** from Grax's own schema/codec migration (§6).",
            "- **Larger-than-RAM works** (a disk B-tree with a bounded cache); performance depends on the hot set",
            "  fitting the cache — measured in P0B, never assumed.",
            "",
            "## 2. Durability = selected-store `Immediate` (ADR-018)",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "## 2. Durability = selected-store `Immediate` (ADR-018)",
            "",
            "- `commit()` returns **only after fsync** — persisted-when-it-returns.",
            "- **Disk-full / I/O error** → the transaction **fails and the database stays consistent** (no partial",
            "  state). An `ENOSPC` or other I/O failure surfaces as an `Err(StorageError::Io)` — v1 has no distinct",
            "  `DiskFull` error (P1 crash gate: `disk_full_mid_commit_leaves_consistent_db`).",
            "  - **Known redb-inherited edge (the failure is handle-wide, not transaction-local):** a failed data",
            "    write, `sync`, or `set_len`/file-growth call is returned by redb 4.2.0 as an `Err` — there is no",
            "    panic path. redb then latches the I/O failure and, if a commit was in flight, discards its",
            "    in-memory allocator state, so every later file access on the handle fails until reopen (redb's",
            "    own error text says to close and re-open the database). **Consistency still holds** (redb's",
            "    on-reopen recovery restores a clean state; no corruption, no partial commit), so the *durability*",
            "    guarantee is intact; what differs is the **error surface**: the caller must reopen, not merely",
            "    retry. v1 documents it rather than papering over it.",
            "- **Crash model precision** — `SIGKILL` tests validate **process-crash** safety; **power-loss /",
            "  device** durability is **inherited from redb `Immediate`** (we do not hand-roll a WAL and do not",
            "  over-claim device-level guarantees).",
            "- **Recovery mode = full-repair on unclean open (default); `quick_repair` OFF (P0B-decided).** In",
            "  redb 4.2.0 `set_quick_repair(true)` / `set_two_phase_commit(true)` are **per-`WriteTransaction`**",
            "  settings (not a `Builder`/open option); the recovery strategy is chosen at open by what the file",
            "  contains. P0B measured `quick_repair` as ~**2× commit latency** (a second fsync) buying ~**3×",
            "  faster** recovery; since commits dominate crashes and commit latency is the hard floor (HF-4), v1",
            "  pays the cheaper commit and keeps `quick_repair` a documented **opt-in** for very large DBs whose",
            "  full-repair scan would blow the startup budget. `Durability::None` loses all un-fsynced commits on",
            "  crash (P0B: 0/200k survived) → **`Immediate` is mandatory** for user commits.",
            "",
            "## 3. ACID for the declared model (ADR-018)",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "## 4. Single-owner file ownership (ADR-063)",
            "",
            "- One Grax **lifetime OS advisory lock** + a **process-local canonical-path registry** guard a",
            "  database path. An independent same-process `open` or a second process gets **`DatabaseBusy`**;",
            "  clones/sessions share the original outer handle.",
            "- The lock is **retained while exclusive maintenance temporarily drops the inner store handle** (§6),",
            "  and a crash releases it via OS handle semantics (**no stale PID files**).",
            "- **Canonical-path / symlink** aliases are resolved so they cannot bypass the lock.",
            "- Opening a **hard-linked** database checks **`st_nlink > 1`** and returns `UnsupportedFile`, a",
            "  deliberately blunt rule that also deflects otherwise-benign transient hard links (a sidecar lock",
            "  cannot give a hard-linked file one portable identity).",
            "",
            "## 5. Transaction admission & bounded writes",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "### Open-snapshot admission",
            "- **`max_open_read_txns`** bounds concurrent storage read snapshots across **in-process and server**",
            "  callers; each open reserves a measured per-handle governor reservation. Exceeding it returns",
            "  **`Busy`** *before* opening another snapshot. (P5's `max_read_concurrency` cannot exceed it.)",
            "",
            "### Writer admission",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "### Bounded atomic writes (ADR-052/065)",
            "- **`max_write_mutations`**, **`max_write_bytes`** (deterministic *logical* encoded key/value bytes —",
            "  **not** a promise about redb's physical COW amplification), and **`max_detach_relationships`**",
            "  accumulate across an explicit multi-statement `WriteTxn`. Crossing a cap makes the txn",
            "  **rollback-only** (commit cannot preserve an earlier prefix).",
            "- **User statements stay atomic.** An oversized supernode `DETACH DELETE` is **preflighted** and",
            "  returns **`WriteTooLarge`** *before* it mutates the transaction (its self-loop counts once,",
            "  ADR-052); atomic segmentation of one statement is intentionally **not** implied.",
            "- **Eager-write buffer (ADR-065):** a single write statement buffers its entire matched read frontier",
            "  before mutating. That buffer is charged to the **governor query reservation** (like `Distinct`/sort",
            "  breakers, ADR-014/027) — **not** to `max_write_mutations`/`max_write_bytes`, which bound only the",
            "  *produced* mutations. A statement is therefore bounded by the eager buffer's reservation **and** the",
            "  mutation caps; an unbounded single-statement bulk update (`MATCH (n) SET …` over a whole large",
            "  graph) exceeds those bounds, so callers use batches (e.g. `SKIP`/`LIMIT` windows). This is a",
            "  documented v1 user-facing limit (also stated in P4).",
            "- **Maintenance jobs** (index build/drop) have a **separate bounded-batch contract** (ADR-060), one",
            "  bounded transaction per `WriteGate` acquisition.",
            "",
            "### In-process write-handle liveness",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "## 6. Storage lifecycle — exclusive maintenance (ADR-063)",
            "",
            "A **common exclusive-maintenance protocol** underlies backup/compaction/migration: reject new",
            "user txns/DDL, pause the P3 scheduler + cache builds, cancel queued scheduler gate waits, acquire the",
            "`WriteGate`, quiesce the scheduler/effect consumer, and **drain the transaction registry within",
            "`maintenance_drain_timeout`**. On timeout, reverse the steps (incl. the gate-held cache reset),",
            "restore admission, and return **`Busy { reason, oldest_snapshot_age?, current_write_age? }`** — never",
            "hang, never forcibly invalidate a retained Rust handle.",
            "",
            "- **Offline backup** — after a successful drain, close/drop the inner store handle for the **entire",
            "  file copy** into a **same-filesystem staging directory**, fsync files + directory, **atomically",
            "  rename**, fsync parent, then reopen (the outer advisory lock stays held throughout). Manifest",
            "  records **database UUID, `commit_seq`, Grax schema/codec version, selected-store version, size, checksum**;",
            "  restore verifies it before open. A momentary \"no writer active\" check is **insufficient** — hence",
            "  offline. (Online/hot backup + PITR remain deferred.)",
            "- **Compaction** — same exclusive state (no live txns/savepoints), exposes the selected store's compaction;",
            "  preflights/reports disk headroom, estimated fragmented bytes, blocking duration, cancellation",
            "  boundary, crash/reopen behavior, and whether more compaction remains.",
            "  - **Measured redb trait (P1 `space_amp` gate):** after redb's in-place `compact()`, the file was",
            "    observed at ~4× logical, vs ~1.06× layout framing. That residual is the measured outcome, **not**",
            "    evidence that `compact()` never returns slack: `compact()` relocates high pages into lower free",
            "    pages, drains the pages it frees, and shrinks the file where the layout allows. In-place",
            "    compaction is therefore **not shown** to reclaim the on-disk footprint to framing; the reclaim",
            "    path is the **offline backup/copy-to-a-fresh-file** above (the fresh file only materializes live",
            "    pages). **P7 must measure that the fresh-file copy actually reclaims to ~framing** — that is what",
            "    determines whether the deployed footprint at scale is ~1.06× or ~4× of logical. Operators: use",
            "    offline backup/copy for reclaim; in-place `compact()` did not reach framing in the P1 measurement.",
            "- **Migration** — ordinary `open` returns **`MigrationRequired`** for an old supported Grax schema",
            "  (never an automatic surprise). Explicit `grax migrate` / `open_with_migrate` requires a **verified",
            "  offline backup + free-space preflight**, then runs **registered, journaled,",
            "  `(from,to,state,watermark,generation)`, bounded, crash-resumable** steps. Unknown/downgrade refuses",
            "  clearly.",
            "  - **Current boundary:** schema version **2** removes the `in_pair` and `node_total_degree` tables.",
            "    Version 1 and version 2 must never be opened interchangeably: v2 rejects v1 with",
            "    `MigrationRequired`, while v2 metadata makes a v1 binary reject downgrade. No automatic or",
            "    in-place v1→v2 migration ships in this change; the explicit offline migration command remains a",
            "    P7 deliverable. Until then, operators must retain a verified v1 backup/export and build a fresh",
            "    v2 database through the supported ingest path. See `plan/schema-v2-migration.md`.",
            "",
            "## 7. Corruption / monitoring",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "## 7. Corruption / monitoring",
            "",
            "Corruption detection is delegated to redb's open-time checks; Grax additionally exposes **file-growth",
            "and oldest-snapshot-age** telemetry (a long-lived reader pins pages / grows the file — the registry",
            "reports its age, matured into metrics in P7).",
            "",
            "## 8. Provisional constants (defaults; configurable; confirmed in P0B)",
        ],
    );
    assert_block(
        GOVERNED_CLAIM_SURFACE_PATH,
        tracked_source(tracked, GOVERNED_CLAIM_SURFACE_PATH),
        SPEC_INDEX_GOVERNED_RECORD,
    );
}

/// Phase R Slice 8h6-C4: the performance specification keeps only measured or
/// implementation-specific redb facts, each pinned inside its complete table or section.
fn assert_slice8h6_performance_specification() {
    let label = PERF_CONTRACT_PATH;
    let source = include_str!("../../../spec/perf-contract.md");
    assert_eq!(
        engine_lines_of(source),
        PERF_CONTRACT_SELECTED_ENGINE_LINES,
        "spec/perf-contract.md engine-naming lines are exactly the five verified redb retentions"
    );
    assert_block(
        label,
        source,
        &[
            "| Workload | Aspirational |",
            "|----------|--------------|",
            "| 2-hop / 3-hop expansion, hot | p99 within a small multiple of `HF-2 × hops` |",
            "| Fixed & variable-length pattern match, hot | competitive with Neo4j on the pinned workload set (win or lose, published) |",
            "| Filtered scan (index seed + residual) | seek+filter beats full-scan by the selectivity ratio |",
            "| Mixed read/write | readers unaffected by a concurrent single writer (snapshot isolation) |",
            "| **Layout** amplification (redb-stored / logical) | **≤ 3× — MET (~1.06× measured, P1 `space_amp` gate)**; this is the metric that measures the B+E layout (E adds ~18–32% of logical — the space-for-`edges_between`-speed trade) |",
            "| On-disk **file** amplification | reported, **not** a layout figure: measured ~4× after in-place `compact()` (P1 `space_amp` gate) — residual redb free-page/region slack that compaction did not reclaim in that run, **not** evidence that `compact()` never returns slack; the reclaim path is ADR-063's offline copy-to-a-fresh-file — **whether that reclaims to ~framing is a P7 lifecycle-gate measurement** (deciding whether the deployed footprint is ~1.06× or ~4× at scale) |",
            "| Clean startup / post-crash recovery | seconds-scale at target DB sizes (recovery-mode dependent; P0B) |",
            "| Neo4j comparison | reported per release on the workload set — **an aspirational lens, never a v1 gate.** Core-P6B's R18/R28 name two narrow, real exceptions: R18 gates on Grax's *own* measured adjacency-throughput floors (defer/adopt/blocked), not on beating Neo4j; R28 gates the *completeness* of the published comparison (every declared-publishable cell has a real number), not its outcome. Neither requires Grax to win — this row's \"win or lose, published\" framing (above) still holds. |",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "## 3. Target datasets (P0B + P7 benchmarks use these)",
            "",
            "- **Sizes**: small (~1e5 nodes), medium (~1e7), large (~1e8+ edges).",
            "- **Degree distributions**: low / medium / **supernode** (max degree up to ~1e6) — the supernode case",
            "  drives `edges_between`, bounded `DETACH DELETE`, and the topology-cache decision.",
            "- **Cache residency**: **hot (working set fits the store cache)** vs **larger-than-cache** — *not*",
            "  \"in-RAM vs larger-than-RAM\" (redb isn't mmap, ADR-055). Cold-cache numbers are reported separately.",
            "- **Property width**: **narrow** vs **wide-property** nodes — property width drives inline-record",
            "  rewrite cost on `SET` (Q4), so both are measured.",
            "",
            "## 4. Per-`Database` memory budget (hard floor, ADR-058)",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "## 4. Per-`Database` memory budget (hard floor, ADR-058)",
            "",
            "The **sum** of engine-owned memory must stay under a **stated per-`Database` ceiling**:",
            "",
            "```",
            "store cache (fixed)  +  read-executor query reservations  +  output channels",
            "  +  topology cache (P7)  +  dictionaries  +  logging buffers   ≤  ceiling",
            "```",
            "",
            "- **Scope**: the governor is owned **per opened `Database`** (not a process-global static). \"Per-",
            "  `Database`\" = engine-wide across one database's subsystems. It is **process-wide only** when a host",
            "  **injects** one governor across several databases; otherwise `N` un-injected databases each hold",
            "  their own ceiling and **true process RSS scales with `N`** (a deployment must budget for that).",
            "- **Fixed vs elastic classes** (P0A fixes the policy; P0C implements the single RAII API,",
            "  `MemoryGovernor::try_reserve` → `Reservation`):",
            "  - **Fixed** (reserved at startup, not reclaimable by Grax): the configured **store cache maximum",
            "    plus measured overhead**, minimum dictionary/log buffers, server channel floors. An **impossible",
            "    configuration is rejected before the service opens**.",
            "  - **Elastic** (reserve-before-grow, checked, released on drop): per-query/operator buffers, output",
            "    channels, cache-build allocations, write-txn dictionary overlays, effect sets, eager-write",
            "    frontier buffers, bounded detach/job staging.",
            "- **Engine-owned only**: a result already handed to an embedding host is **host-owned** and outside",
            "  the ceiling; queued/server `RowBatch` memory remains **engine-owned and charged until",
            "  serialization/drop**. Because the selected store owns its block cache, Grax **reserves its configured maximum**",
            "  rather than pretending it can evict individual redb pages.",
            "- **Variable-length traversal is `O(depth)` on both storage backings.**",
            "  `VarLengthExpand`'s resumable DFS holds one neighbor cursor per current-path node, so its resident",
            "  state scales with **path depth, not the enumerated-path count** (DFS, never a BFS frontier). On the",
            "  **read-snapshot** backing `Topology::neighbors` is a *streaming*",
            "  redb cursor, and on the **write-transaction** backing it is the transaction-local streaming",
            "  `LocalAdjCursor`; neither path materializes a neighbor buffer, so RYOW-in-a-write traversal gets",
            "  the same streaming `O(depth)` bound as read-path queries.",
            "",
            "### 4a. Memory configuration — two knobs, conservative defaults (ADR-070)",
        ],
    );
    assert_block(
        label,
        source,
        &[
            "### 4a. Memory configuration — two knobs, conservative defaults (ADR-070)",
            "",
            "Two configurable numbers (`MemoryConfig`, set at open alongside `WriteLimits`), **not** one:",
            "- **`total_ceiling`** — the per-`Database` engine-owned RSS budget above (this hard floor). The",
            "  primary operator knob.",
            "- **`store_cache`** — the selected store's user-space block-cache size, a **fixed** line item in",
            "  the budget. **Modest by design** (see the caveat below), provisional default 256 MiB; defaults to a",
            "  fraction of `total_ceiling` if unset.",
            "",
            "**Startup validation, reject before serving** (`MemoryConfigInvalid`): `store_cache + fixed_floors ≤",
            "total_ceiling`, and the **concurrency-covering guard** `total_ceiling ≥ store_cache + fixed_floors +",
            "max_read_concurrency × min_per_query_budget`. That concurrency guard — not the cache size — is the",
            "real scalability check (storage validates the cache-fits-ceiling part; P5's `ServerConfig` adds the",
            "`max_read_concurrency` part). **Never auto-grab a fraction of host RAM** as a default (good-citizen",
            "etiquette *and*, per the caveat, the performant choice); any future auto-sizing targets",
            "`total_ceiling`, not the store cache, and is opt-in/server-only.",
            "",
            "> **Caveat — HF-5 bounds engine RSS, not total caching RAM; and a big store cache is not a perf win",
            "> here (ADR-070).** The selected adapter uses **buffered file I/O** (`std::fs::File`, not `O_DIRECT`; mmap removed in",
            "> 0.14.0, ADR-055), so the **OS page cache holds the file pages regardless** and `store_cache` is a",
            "> *second* cache on top → **double-caching**. Therefore (a) the ceiling bounds engine-owned RSS, not",
            "> the (uncontrollable, reclaimable) OS page cache; and (b) a large `store_cache` **starves** the OS",
            "> cache of RAM and double-stores pages — counterproductive at scale. The performant + scalable posture",
            "> is a **modest store cache + leave the bulk of RAM to the OS page cache**; the real levers are",
            "> physical-RAM provisioning (→ OS-cache hit rate), the concurrency budget, and the P7 topology cache.",
            "> Raise `store_cache` only if profiling shows a store-cache miss (not an OS-cache miss) is the",
            "> bottleneck (P0B Spike 0: cache size was an RSS knob, not a latency knob, when the file fit OS RAM).",
            "",
            "## 5. Workloads (goals measured per workload)",
        ],
    );
}

/// Phase R Slice 8h6-C5: value semantics names no engine, and the 8h family is closed by a
/// from-scratch audit that observes -- and never repairs -- every earlier owner.
///
/// The naming population is re-derived here from the tracked files; the reviewed TSV is not evidence
/// for this audit. The checker's own enumeration, self-exclusion, UTF-8 failure path, derivation,
/// exact-TSV comparison, live-class assertion, and call order are pinned from its own source, so the
/// closure cannot be satisfied by weakening the machinery that performs it.
fn assert_slice8h6_value_semantics_and_terminal_closure(tracked: &[(String, String)]) {
    assert_slice8h6_value_semantics();
    slice8h6_terminal_audit(tracked);
    slice8h6_terminal_self_pins(tracked);
}

/// Phase R Slice 8h6 Story 5: value semantics names no engine and its section 4 is pinned whole.
fn assert_slice8h6_value_semantics() {
    let label = VALUE_SEMANTICS_PATH;
    let source = include_str!("../../../spec/value-semantics.md");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "## 4. Indexable types (v1 restriction)",
            "",
            "v1 property indexes cover **scalar** types only: `Int`, `Float` (unified numeric, §2), `Bool`, and",
            "`String`.",
            "",
            "- **String collation = byte-order over UTF-8 (`memcmp`)**, explicitly **not** locale/Unicode",
            "  collation. `\"ab\" < \"abc\"` (a terminator, not a length prefix, preserves this — an `OrderKey` detail",
            "  fixed in P3).",
            "- **Maximum encoded key size = `max_index_key_bytes` (provisional default `2048`)**, measured on the",
            "  final encoded `OrderKey` bytes. Confirmed against the selected store's actual key limit in P0B. A value whose",
            "  encoded key would exceed the cap is treated as **unencodable** (below).",
            "- **`List`, `Map`, `Bytes` are not indexable in v1**, and an over-cap `String` is likewise",
            "  unencodable. Because DDL population is asynchronous (ADR-060), an unencodable value is handled by the",
            "  **catalog-state rule** (ADR-030): existing unencodable data makes the build job `FAILED`; a later",
            "  write against a `BUILDING` generation fails the job but permits the write, while against an `ONLINE`",
            "  generation it aborts the user transaction (`IndexEncodingError`).",
            "",
            "The total-order regime (§5 of `resultcell-semantics.md`, and the tag order below) is still defined for",
            "*non-indexable* values so that `ORDER BY`/`min`/`max` over `Bytes`/`List`/`Map` columns are",
            "well-defined — \"not indexable\" restricts *index keys*, not *ordering*.",
            "",
            "---",
            "",
            "## 5. The cross-type total order (for `Value`)",
        ],
    );
}

/// The from-scratch 8h terminal audit: no residual `8h` row, the exact permitted class set, the
/// unmoved later-family triples, load-bearing self-exclusion, and the sole `.pb` non-text
/// exclusion. Kept separate so [`slice8h6_terminal_self_pins`] can pin it whole from the checker's own
/// source; in turn it pins the C5 entry point, and with it the self-pins call.
fn slice8h6_terminal_audit(tracked: &[(String, String)]) {
    let inventory = derive_slice8_naming_inventory(tracked);
    let residual_8h = inventory
        .keys()
        .filter(|(_, _, class)| class == "8h")
        .collect::<Vec<_>>();
    assert!(
        residual_8h.is_empty(),
        "Slice 8h must have no residual row anywhere after terminal closure: {residual_8h:?}"
    );
    let classes = inventory
        .keys()
        .map(|(_, _, class)| class.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        classes.into_iter().collect::<Vec<_>>(),
        [
            "caller-supplied-path",
            "dependency",
            "governed-evidence-snapshot",
            "governed-schema",
            "governed-schema-compat",
            "history",
            "raw-diagnostic",
            "selected-implementation",
            "tooling-history",
        ],
        "the Slice 8 naming inventory must carry exactly the permitted classes after 8h closure"
    );
    let checker = tracked_source(tracked, SLICE8_NAMING_CHECKER_PATH);
    tracked_source(tracked, SLICE8_NAMING_INVENTORY_PATH);
    assert!(
        checker
            .lines()
            .any(|line| !slice8_redb_spellings(line).is_empty()),
        "the checker names the engine, so its self-exclusion is load-bearing"
    );
    for own in [SLICE8_NAMING_CHECKER_PATH, SLICE8_NAMING_INVENTORY_PATH] {
        assert!(
            !inventory.keys().any(|(path, _, _)| path == own),
            "{own} must be excluded from occurrence derivation"
        );
    }
    let removed_scan = ["text.contains(&", "removed"].concat();
    let scan_filter = [".filter(|(path, _)", "|"].concat();
    let scan_sites = checker
        .match_indices(&removed_scan)
        .map(|(at, _)| at)
        .collect::<Vec<_>>();
    assert!(
        !scan_sites.is_empty(),
        "the removed-name scans must be present"
    );
    for at in scan_sites {
        let filter = &checker[checker[..at]
            .rfind(&scan_filter)
            .expect("every removed-name scan filters its tracked paths")
            ..at];
        assert!(
            filter.contains("SLICE8_NAMING_CHECKER_PATH")
                && filter.contains("SLICE8_NAMING_INVENTORY_PATH"),
            "every removed-name scan must exclude the checker and the inventory"
        );
    }

    assert_eq!(SLICE8_NON_TEXT_SUFFIXES, [".pb"]);
    assert!(
        tracked
            .iter()
            .any(|(path, text)| path.ends_with(".pb") && text.is_empty()),
        "the sole non-UTF-8 exclusion must still be exercised by a tracked `.pb` file"
    );

    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "fn assert_slice8h6_value_semantics_and_terminal_closure(tracked: &[(String, String)]) {",
            "    assert_slice8h6_value_semantics();",
            "    slice8h6_terminal_audit(tracked);",
            "    slice8h6_terminal_self_pins(tracked);",
            "}",
        ],
    );
}

/// Pins the terminal closure's machinery from the checker's own source, each span a complete
/// construct: the enumeration and self-exclusion constants through `tracked_workspace_text`, the
/// derivation and rendering, the value-semantics check, the terminal audit, and the whole central
/// test (its tracked-input binding, call order, TSV comparison, and live-class assertion). This
/// function is the one construct that cannot pin itself; the audit pins the C5 entry point, and
/// so this function's call, and this function pins the audit.
fn slice8h6_terminal_self_pins(tracked: &[(String, String)]) {
    let checker = tracked_source(tracked, SLICE8_NAMING_CHECKER_PATH);
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "fn assert_slice8h6_value_semantics_and_terminal_closure(tracked: &[(String, String)]) {",
            "    assert_slice8h6_value_semantics();",
            "    slice8h6_terminal_audit(tracked);",
            "    slice8h6_terminal_self_pins(tracked);",
            "}",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8_NAMING_CHECKER_PATH: &str =",
            "    \"crates/grax-storage/tests/phase_r_slice4b_closed_inventory.rs\";",
            "const SLICE8_NAMING_INVENTORY_PATH: &str =",
            "    \"crates/grax-storage/tests/fixtures/phase_r_slice8_naming_inventory.tsv\";",
            "const SLICE8_NON_TEXT_SUFFIXES: &[&str] = &[\".pb\"];",
            "",
            "/// Read the real tracked workspace surface. Read errors and newly introduced non-UTF-8 files fail",
            "/// closed unless the path is explicitly classified above; no `filter_map` can silently shrink the",
            "/// population. The checker source and inventory artifact are read but excluded from occurrence",
            "/// derivation below, so neither can witness its own rows.",
            "fn tracked_workspace_text() -> Vec<(String, String)> {",
            "    let workspace = std::path::Path::new(env!(\"CARGO_MANIFEST_DIR\"))",
            "        .parent()",
            "        .and_then(std::path::Path::parent)",
            "        .expect(\"grax-storage must live under <workspace>/crates\");",
            "    let output = std::process::Command::new(\"git\")",
            "        .args([",
            "            \"ls-files\",",
            "            \"-z\",",
            "            \"--cached\",",
            "            \"--others\",",
            "            \"--exclude-standard\",",
            "        ])",
            "        .current_dir(workspace)",
            "        .output()",
            "        .expect(\"git ls-files must run for the root-gated naming inventory\");",
            "    assert!(",
            "        output.status.success(),",
            "        \"git ls-files failed for the root-gated naming inventory: {}\",",
            "        String::from_utf8_lossy(&output.stderr)",
            "    );",
            "    output",
            "        .stdout",
            "        .split(|byte| *byte == 0)",
            "        .filter(|raw| !raw.is_empty())",
            "        .map(|raw| {",
            "            let relative = std::str::from_utf8(raw)",
            "                .expect(\"git emitted a non-UTF-8 tracked path\")",
            "                .to_owned();",
            "            let bytes = std::fs::read(workspace.join(&relative)).unwrap_or_else(|error| {",
            "                panic!(\"failed to read tracked path `{relative}`: {error}\")",
            "            });",
            "            let text = match String::from_utf8(bytes) {",
            "                Ok(text) => text,",
            "                Err(error) => {",
            "                    assert!(",
            "                        SLICE8_NON_TEXT_SUFFIXES",
            "                            .iter()",
            "                            .any(|suffix| relative.ends_with(suffix)),",
            "                        \"unclassified non-UTF-8 tracked path `{relative}`: {error}\"",
            "                    );",
            "                    String::new()",
            "                }",
            "            };",
            "            (relative, text)",
            "        })",
            "        .collect()",
            "}",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "fn derive_slice8_naming_inventory(",
            "    tracked: &[(String, String)],",
            ") -> std::collections::BTreeMap<(String, String, String), usize> {",
            "    let mut inventory = std::collections::BTreeMap::new();",
            "    for (path, text) in tracked {",
            "        if matches!(",
            "            path.as_str(),",
            "            SLICE8_NAMING_CHECKER_PATH | SLICE8_NAMING_INVENTORY_PATH",
            "        ) {",
            "            continue;",
            "        }",
            "        for line in text.lines() {",
            "            for spelling in slice8_redb_spellings(line) {",
            "                let class = classify_slice8_redb_occurrence(path, line, &spelling);",
            "                *inventory",
            "                    .entry((path.clone(), spelling, class.to_owned()))",
            "                    .or_insert(0) += 1;",
            "            }",
            "        }",
            "    }",
            "    inventory",
            "}",
            "",
            "fn render_slice8_naming_inventory(",
            "    inventory: &std::collections::BTreeMap<(String, String, String), usize>,",
            ") -> String {",
            "    let mut rendered = String::from(\"path\\tspelling\\tclass\\tcount\\n\");",
            "    for ((path, spelling, class), count) in inventory {",
            "        rendered.push_str(&format!(\"{path}\\t{spelling}\\t{class}\\t{count}\\n\"));",
            "    }",
            "    rendered",
            "}",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "fn assert_slice8h6_value_semantics() {",
            "    let label = VALUE_SEMANTICS_PATH;",
            "    let source = include_str!(\"../../../spec/value-semantics.md\");",
            "    assert_engine_free(label, source);",
            "    assert_block(",
            "        label,",
            "        source,",
            "        &[",
            "            \"## 4. Indexable types (v1 restriction)\",",
            "            \"\",",
            "            \"v1 property indexes cover **scalar** types only: `Int`, `Float` (unified numeric, §2), `Bool`, and\",",
            "            \"`String`.\",",
            "            \"\",",
            "            \"- **String collation = byte-order over UTF-8 (`memcmp`)**, explicitly **not** locale/Unicode\",",
            "            \"  collation. `\\\"ab\\\" < \\\"abc\\\"` (a terminator, not a length prefix, preserves this — an `OrderKey` detail\",",
            "            \"  fixed in P3).\",",
            "            \"- **Maximum encoded key size = `max_index_key_bytes` (provisional default `2048`)**, measured on the\",",
            "            \"  final encoded `OrderKey` bytes. Confirmed against the selected store's actual key limit in P0B. A value whose\",",
            "            \"  encoded key would exceed the cap is treated as **unencodable** (below).\",",
            "            \"- **`List`, `Map`, `Bytes` are not indexable in v1**, and an over-cap `String` is likewise\",",
            "            \"  unencodable. Because DDL population is asynchronous (ADR-060), an unencodable value is handled by the\",",
            "            \"  **catalog-state rule** (ADR-030): existing unencodable data makes the build job `FAILED`; a later\",",
            "            \"  write against a `BUILDING` generation fails the job but permits the write, while against an `ONLINE`\",",
            "            \"  generation it aborts the user transaction (`IndexEncodingError`).\",",
            "            \"\",",
            "            \"The total-order regime (§5 of `resultcell-semantics.md`, and the tag order below) is still defined for\",",
            "            \"*non-indexable* values so that `ORDER BY`/`min`/`max` over `Bytes`/`List`/`Map` columns are\",",
            "            \"well-defined — \\\"not indexable\\\" restricts *index keys*, not *ordering*.\",",
            "            \"\",",
            "            \"---\",",
            "            \"\",",
            "            \"## 5. The cross-type total order (for `Value`)\",",
            "        ],",
            "    );",
            "}",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "fn slice8h6_terminal_audit(tracked: &[(String, String)]) {",
            "    let inventory = derive_slice8_naming_inventory(tracked);",
            "    let residual_8h = inventory",
            "        .keys()",
            "        .filter(|(_, _, class)| class == \"8h\")",
            "        .collect::<Vec<_>>();",
            "    assert!(",
            "        residual_8h.is_empty(),",
            "        \"Slice 8h must have no residual row anywhere after terminal closure: {residual_8h:?}\"",
            "    );",
            "    let classes = inventory",
            "        .keys()",
            "        .map(|(_, _, class)| class.as_str())",
            "        .collect::<std::collections::BTreeSet<_>>();",
            "    assert_eq!(",
            "        classes.into_iter().collect::<Vec<_>>(),",
            "        [",
            "            \"caller-supplied-path\",",
            "            \"dependency\",",
            "            \"governed-evidence-snapshot\",",
            "            \"governed-schema\",",
            "            \"governed-schema-compat\",",
            "            \"history\",",
            "            \"raw-diagnostic\",",
            "            \"selected-implementation\",",
            "            \"tooling-history\",",
            "        ],",
            "        \"the Slice 8 naming inventory must carry exactly the permitted classes after 8h closure\"",
            "    );",
            "    let checker = tracked_source(tracked, SLICE8_NAMING_CHECKER_PATH);",
            "    tracked_source(tracked, SLICE8_NAMING_INVENTORY_PATH);",
            "    assert!(",
            "        checker",
            "            .lines()",
            "            .any(|line| !slice8_redb_spellings(line).is_empty()),",
            "        \"the checker names the engine, so its self-exclusion is load-bearing\"",
            "    );",
            "    for own in [SLICE8_NAMING_CHECKER_PATH, SLICE8_NAMING_INVENTORY_PATH] {",
            "        assert!(",
            "            !inventory.keys().any(|(path, _, _)| path == own),",
            "            \"{own} must be excluded from occurrence derivation\"",
            "        );",
            "    }",
            "    let removed_scan = [\"text.contains(&\", \"removed\"].concat();",
            "    let scan_filter = [\".filter(|(path, _)\", \"|\"].concat();",
            "    let scan_sites = checker",
            "        .match_indices(&removed_scan)",
            "        .map(|(at, _)| at)",
            "        .collect::<Vec<_>>();",
            "    assert!(",
            "        !scan_sites.is_empty(),",
            "        \"the removed-name scans must be present\"",
            "    );",
            "    for at in scan_sites {",
            "        let filter = &checker[checker[..at]",
            "            .rfind(&scan_filter)",
            "            .expect(\"every removed-name scan filters its tracked paths\")",
            "            ..at];",
            "        assert!(",
            "            filter.contains(\"SLICE8_NAMING_CHECKER_PATH\")",
            "                && filter.contains(\"SLICE8_NAMING_INVENTORY_PATH\"),",
            "            \"every removed-name scan must exclude the checker and the inventory\"",
            "        );",
            "    }",
            "",
            "    assert_eq!(SLICE8_NON_TEXT_SUFFIXES, [\".pb\"]);",
            "    assert!(",
            "        tracked",
            "            .iter()",
            "            .any(|(path, text)| path.ends_with(\".pb\") && text.is_empty()),",
            "        \"the sole non-UTF-8 exclusion must still be exercised by a tracked `.pb` file\"",
            "    );",
            "",
            "    assert_block(",
            "        SLICE8_NAMING_CHECKER_PATH,",
            "        checker,",
            "        &[",
            "            \"fn assert_slice8h6_value_semantics_and_terminal_closure(tracked: &[(String, String)]) {\",",
            "            \"    assert_slice8h6_value_semantics();\",",
            "            \"    slice8h6_terminal_audit(tracked);\",",
            "            \"    slice8h6_terminal_self_pins(tracked);\",",
            "            \"}\",",
            "        ],",
            "    );",
            "}",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "#[test]",
            "fn slice8_catalog_name_is_closed_and_residual_families_have_one_owner() {",
            "    let tracked = tracked_workspace_text();",
            "    let removed_catalog = [\"Redb\", \"Catalog\"].concat();",
            "    let live_removed = tracked",
            "        .iter()",
            "        .filter(|(path, _)| {",
            "            !path.starts_with(\"plan/\")",
            "                && !matches!(",
            "                    path.as_str(),",
            "                    SLICE8_NAMING_CHECKER_PATH",
            "                        | SLICE8_NAMING_INVENTORY_PATH",
            "                        | \"bench/claim-surface-audit.json\"",
            "                        | \"bench/claim-surface-decisions.json\"",
            "                        | \"bench/claim-surface-inventory.json\"",
            "                )",
            "        })",
            "        .filter(|(_, text)| text.contains(&removed_catalog))",
            "        .map(|(path, _)| path.as_str())",
            "        .collect::<Vec<_>>();",
            "    assert!(",
            "        live_removed.is_empty(),",
            "        \"the removed catalog product spelling survives outside classified planning/history: \\",
            "         {live_removed:?}\"",
            "    );",
            "",
            "    let catalog_source = include_str!(\"../src/catalog.rs\");",
            "    assert!(catalog_source.contains(\"pub struct StoreCatalog<'a, 't>\"));",
            "    let lib_source = include_str!(\"../src/lib.rs\");",
            "    assert!(lib_source.contains(\"RefCatalog, StoreCatalog\"));",
            "",
            "    let removed_graph_stats = [\"Redb\", \"GraphStats\"].concat();",
            "    let live_removed_graph_stats = tracked",
            "        .iter()",
            "        .filter(|(path, _)| {",
            "            !path.starts_with(\"plan/\")",
            "                && !matches!(",
            "                    path.as_str(),",
            "                    SLICE8_NAMING_CHECKER_PATH",
            "                        | SLICE8_NAMING_INVENTORY_PATH",
            "                        | \"bench/claim-surface-audit.json\"",
            "                        | \"bench/claim-surface-decisions.json\"",
            "                        | \"bench/claim-surface-inventory.json\"",
            "                )",
            "        })",
            "        .filter(|(_, text)| text.contains(&removed_graph_stats))",
            "        .map(|(path, _)| path.as_str())",
            "        .collect::<Vec<_>>();",
            "    assert!(",
            "        live_removed_graph_stats.is_empty(),",
            "        \"the removed graph-statistics product spelling survives outside classified \\",
            "         planning/history: {live_removed_graph_stats:?}\"",
            "    );",
            "    let stats_source = include_str!(\"../src/stats.rs\");",
            "    assert!(stats_source.contains(\"pub struct StoreGraphStats<'a, R: QueryReadProduct>\"));",
            "    assert!(lib_source.contains(\"pub use stats::StoreGraphStats;\"));",
            "",
            "    let removed_cursor = [\"Redb\", \"Cursor\"].concat();",
            "    let live_removed_cursor = tracked",
            "        .iter()",
            "        .filter(|(path, _)| {",
            "            !path.starts_with(\"plan/\")",
            "                && !matches!(",
            "                    path.as_str(),",
            "                    SLICE8_NAMING_CHECKER_PATH",
            "                        | SLICE8_NAMING_INVENTORY_PATH",
            "                        | \"bench/claim-surface-audit.json\"",
            "                        | \"bench/claim-surface-decisions.json\"",
            "                        | \"bench/claim-surface-inventory.json\"",
            "                )",
            "        })",
            "        .filter(|(_, text)| text.contains(&removed_cursor))",
            "        .map(|(path, _)| path.as_str())",
            "        .collect::<Vec<_>>();",
            "    assert!(",
            "        live_removed_cursor.is_empty(),",
            "        \"the removed topology cursor product spelling survives outside classified \\",
            "         planning/history: {live_removed_cursor:?}\"",
            "    );",
            "    let topology_source = include_str!(\"../../grax-topology/src/lib.rs\");",
            "    assert!(topology_source.contains(\"pub struct StoreCursor<'t, C = grax_storage::AdjCursor>\"));",
            "",
            "    let removed_neighbor_qualified = [\"Neighbors::\", \"Redb\"].concat();",
            "    let removed_neighbor_payload = [\"Redb\", \"(Box<StoreCursor\"].concat();",
            "    let live_removed_neighbor_variant = tracked",
            "        .iter()",
            "        .filter(|(path, _)| {",
            "            !path.starts_with(\"plan/\")",
            "                && !matches!(",
            "                    path.as_str(),",
            "                    SLICE8_NAMING_CHECKER_PATH",
            "                        | SLICE8_NAMING_INVENTORY_PATH",
            "                        | \"bench/claim-surface-audit.json\"",
            "                        | \"bench/claim-surface-decisions.json\"",
            "                        | \"bench/claim-surface-inventory.json\"",
            "                )",
            "        })",
            "        .filter(|(_, text)| {",
            "            text.contains(&removed_neighbor_qualified) || text.contains(&removed_neighbor_payload)",
            "        })",
            "        .map(|(path, _)| path.as_str())",
            "        .collect::<Vec<_>>();",
            "    assert!(",
            "        live_removed_neighbor_variant.is_empty(),",
            "        \"the removed neighbor-stream variant survives outside classified planning/history: \\",
            "         {live_removed_neighbor_variant:?}\"",
            "    );",
            "    assert!(topology_source.contains(\"Store(Box<StoreCursor<'t, C>>)\"));",
            "    assert!(topology_source.contains(\"Neighbors::Store(cur) => cur.next()\"));",
            "    assert!(topology_source.contains(\"Ok(Neighbors::Store(Box::new(StoreCursor {\"));",
            "",
            "    let removed_topology_product = [\"Redb\", \"ProductTopology\"].concat();",
            "    let live_removed_topology_product = tracked",
            "        .iter()",
            "        .filter(|(path, _)| {",
            "            !path.starts_with(\"plan/\")",
            "                && !matches!(",
            "                    path.as_str(),",
            "                    SLICE8_NAMING_CHECKER_PATH",
            "                        | SLICE8_NAMING_INVENTORY_PATH",
            "                        | \"bench/claim-surface-audit.json\"",
            "                        | \"bench/claim-surface-decisions.json\"",
            "                        | \"bench/claim-surface-inventory.json\"",
            "                )",
            "        })",
            "        .filter(|(_, text)| text.contains(&removed_topology_product))",
            "        .map(|(path, _)| path.as_str())",
            "        .collect::<Vec<_>>();",
            "    assert!(",
            "        live_removed_topology_product.is_empty(),",
            "        \"the removed topology product spelling survives outside classified planning/history: \\",
            "         {live_removed_topology_product:?}\"",
            "    );",
            "    assert!(topology_source",
            "        .contains(\"pub struct StoreProductTopology<R: grax_storage::TopologyReadProduct>\"));",
            "    assert!(topology_source.contains(",
            "        \"impl<R: grax_storage::TopologyReadProduct> Topology for StoreProductTopology<R>\"",
            "    ));",
            "    let removed_selector_qualified = [\"TopologyImpl::\", \"Redb\"].concat();",
            "    let removed_selector_payload = [\"Redb\", \"(StoreProductTopology\"].concat();",
            "    let removed_selector_constructor = [\"TopologyImpl::\", \"redb\"].concat();",
            "    let removed_selector_definition = [\"fn \", \"redb\"].concat();",
            "    let live_removed_selector = tracked",
            "        .iter()",
            "        .filter(|(path, _)| {",
            "            !path.starts_with(\"plan/\")",
            "                && !matches!(",
            "                    path.as_str(),",
            "                    SLICE8_NAMING_CHECKER_PATH",
            "                        | SLICE8_NAMING_INVENTORY_PATH",
            "                        | \"bench/claim-surface-audit.json\"",
            "                        | \"bench/claim-surface-decisions.json\"",
            "                        | \"bench/claim-surface-inventory.json\"",
            "                )",
            "        })",
            "        .filter(|(_, text)| {",
            "            text.contains(&removed_selector_qualified)",
            "                || text.contains(&removed_selector_payload)",
            "                || text.contains(&removed_selector_constructor)",
            "        })",
            "        .map(|(path, _)| path.as_str())",
            "        .collect::<Vec<_>>();",
            "    assert!(",
            "        live_removed_selector.is_empty(),",
            "        \"the removed topology selector family survives outside classified planning/history: \\",
            "         {live_removed_selector:?}\"",
            "    );",
            "    assert!(topology_source.contains(\"Store(StoreProductTopology<R>)\"));",
            "    assert!(!topology_source.contains(&removed_selector_definition));",
            "    assert!(topology_source.contains(\"pub fn store(read: R) -> Self\"));",
            "    assert!(topology_source.contains(\"pub fn store_with_governor(\"));",
            "    assert!(topology_source.contains(\"Self::Store(StoreProductTopology::new(read))\"));",
            "    assert!(topology_source.contains(\"Self::Store(topology) => topology.read()\"));",
            "    assert!(topology_source.contains(\"Self::Store(topology) => topology.neighbors(n, d, t)\"));",
            "    let facade_source = include_str!(\"../../grax/src/db.rs\");",
            "    assert_eq!(facade_source.matches(\"TopologyImpl::store(\").count(), 8);",
            "    let query_dispatch_source = include_str!(\"../../grax-query/src/dispatch.rs\");",
            "    assert_eq!(",
            "        query_dispatch_source",
            "            .matches(\"TopologyImpl::store(\")",
            "            .count(),",
            "        2",
            "    );",
            "    let testkit_gate_source = include_str!(\"../../grax-testkit/tests/phase0c_gate.rs\");",
            "    assert!(testkit_gate_source.contains(\"TopologyImpl::Store(StoreProductTopology::new(\"));",
            "    let traverse_builder_source = include_str!(\"../../grax-traverse/src/builder.rs\");",
            "    assert!(traverse_builder_source",
            "        .contains(\"T: PlanTopology + ?Sized = StoreProductTopology<SnapshotRead>\"));",
            "    let query_execute_source = include_str!(\"../../grax-query/src/execute.rs\");",
            "    assert!(query_execute_source.contains(\"topology: &'t StoreProductTopology<R>\"));",
            "",
            "    let removed_cache_owner = [\"Redb\", \"Cache\"].concat();",
            "    let live_removed_cache_owner = tracked",
            "        .iter()",
            "        .filter(|(path, _)| {",
            "            !path.starts_with(\"plan/\")",
            "                && !matches!(",
            "                    path.as_str(),",
            "                    SLICE8_NAMING_CHECKER_PATH",
            "                        | SLICE8_NAMING_INVENTORY_PATH",
            "                        | \"bench/claim-surface-audit.json\"",
            "                        | \"bench/claim-surface-decisions.json\"",
            "                        | \"bench/claim-surface-inventory.json\"",
            "                )",
            "        })",
            "        .filter(|(_, text)| text.contains(&removed_cache_owner))",
            "        .map(|(path, _)| path.as_str())",
            "        .collect::<Vec<_>>();",
            "    assert!(",
            "        live_removed_cache_owner.is_empty(),",
            "        \"the removed memory-owner variant survives outside classified planning/history: \\",
            "         {live_removed_cache_owner:?}\"",
            "    );",
            "    let resource_source = include_str!(\"../../grax-core/src/resource.rs\");",
            "    assert!(resource_source.contains(\"StoreCache,\"));",
            "    assert!(resource_source.contains(\"MemoryOwner::StoreCache\"));",
            "",
            "    let storage_db_source = include_str!(\"../src/db.rs\");",
            "    let removed_memory_field = [\"pub \", \"redb_cache: usize\"].concat();",
            "    let removed_memory_constant = [\"DEFAULT_\", \"REDB_CACHE\"].concat();",
            "    let removed_memory_read = [\"memory.\", \"redb_cache\"].concat();",
            "    assert!(!storage_db_source.contains(&removed_memory_field));",
            "    assert!(!storage_db_source.contains(&removed_memory_constant));",
            "    assert!(!storage_db_source.contains(&removed_memory_read));",
            "    assert!(storage_db_source.contains(\"pub store_cache: usize\"));",
            "    assert!(storage_db_source.contains(\"pub const DEFAULT_STORE_CACHE: usize = 256 << 20\"));",
            "    assert!(storage_db_source.contains(\"store_cache: total_ceiling / 4\"));",
            "    assert!(storage_db_source.contains(\"MemoryOwner::StoreCache, memory.store_cache\"));",
            "    let removed_observation = [\"pub fn \", \"redb_cache_bytes\"].concat();",
            "    assert!(!storage_db_source.contains(&removed_observation));",
            "    assert!(storage_db_source.contains(\"pub fn block_cache_bytes(&self) -> usize\"));",
            "",
            "    let facade_db_source = include_str!(\"../../grax/src/db.rs\");",
            "    let removed_capacity_field = [\"pub \", \"redb_cache: usize\"].concat();",
            "    let removed_capacity_read = [\"capacity.\", \"redb_cache\"].concat();",
            "    assert!(!facade_db_source.contains(&removed_capacity_field));",
            "    assert!(!facade_db_source.contains(&removed_capacity_read));",
            "    assert!(facade_db_source.contains(\"pub store_cache: usize\"));",
            "    assert!(facade_db_source.contains(\"store_cache: self.inner.storage.block_cache_bytes()\"));",
            "",
            "    let server_config_source = include_str!(\"../../grax-server/src/config.rs\");",
            "    let removed_server_read = [\"cap.\", \"redb_cache\"].concat();",
            "    assert!(!server_config_source.contains(&removed_server_read));",
            "    assert!(server_config_source.contains(\"cap\\n            .store_cache\"));",
            "",
            "    assert_slice8h1_stored_byte_delegate(&tracked);",
            "    assert_slice8h1_begin_write_fault_control();",
            "    assert_slice8h1_owner_construction();",
            "    assert_slice8h1_space_report();",
            "    assert_slice8h1_compaction();",
            "    assert_slice8h1_snapshot_product();",
            "    assert_slice8h1_snapshot_lifetime();",
            "    assert_slice8h1_staged_mutation();",
            "    assert_slice8h1_durable_terminal();",
            "    assert_slice8h1_poison_cap_terminal();",
            "    assert_slice8h1_commit_effects();",
            "    assert_slice8h1_catalog_lookup();",
            "    assert_slice8h1_catalog_publication();",
            "    assert_slice8h1_ddl_primitives();",
            "    assert_slice8h1_lock_identity();",
            "    assert_slice8h1_local_reads();",
            "    assert_slice8h1_snapshot_admission();",
            "    assert_slice8h1_encoded_ordering();",
            "    assert_slice8h1_property_index_records();",
            "    assert_slice8h1_schema_identity();",
            "    assert_slice8h1_adj_cursor_export();",
            "    assert_slice8h1_reclamation_discovery();",
            "    assert_slice8h1_terminal_pruning();",
            "    assert_slice8h1_segment_prebatch_ordering();",
            "",
            "    assert_slice8h2_bulk_ingest();",
            "    assert_slice8h2_ddl_evidence();",
            "    assert_slice8h2_scheduler_evidence();",
            "    assert_slice8h2_crash_evidence();",
            "    assert_slice8h2_index_stress_evidence();",
            "    assert_slice8h2_cross_process_locking();",
            "    assert_slice8h2_record_size_evidence();",
            "    assert_slice8h2_lifecycle_measurement_identity();",
            "    assert_slice8h2_space_amplification_evidence();",
            "",
            "    assert_slice8h3_statement_evidence();",
            "    assert_slice8h3_durable_failure_evidence();",
            "    assert_slice8h3_embedded_gate_evidence();",
            "    assert_slice8h3_label_index();",
            "    assert_slice8h3_index_ddl();",
            "    assert_slice8h3_dispatch();",
            "    assert_slice8h3_eval();",
            "    assert_slice8h3_execute_partial_write();",
            "    assert_slice8h3_execute_commit_entry();",
            "    assert_slice8h3_preflight();",
            "    assert_slice8h3_phase4_write();",
            "    assert_slice8h3_phase5_sink();",
            "    assert_slice8h3_facade_construction();",
            "    assert_slice8h3_facade_txn_latch();",
            "    assert_slice8h3_result_set();",
            "    assert_slice8h3_snapshot_lifetime_evidence();",
            "    assert_slice8h3_commit_truth();",
            "    assert_slice8h3_cleanup_inventory_evidence();",
            "    assert_slice8h3_public_error_vectors();",
            "",
            "    assert_slice8h4_commit_terminal_runtime();",
            "    assert_slice8h4_read_executor_snapshot_lifetime();",
            "    assert_slice8h4_service_evidence();",
            "    assert_slice8h4_phase5_fault_gate_evidence();",
            "    assert_slice8h4_in_process_exclusivity_evidence();",
            "    assert_slice8h4_phase6_lifecycle_gate_evidence();",
            "    assert_slice8h4_benchmark_dataset_evidence();",
            "    assert_slice8h4_hf4_witness_evidence();",
            "    assert_slice8h4_oversized_dataset_evidence();",
            "    assert_slice8h5_test_runner_policy();",
            "    assert_slice8h5_db_space_contract();",
            "    assert_slice8h5_cow_in_place_analysis();",
            "    assert_slice8h5_grax_load_availability();",
            "    assert_slice8h5_external_concurrency_driver();",
            "    assert_slice8h6_imdb_findings(&tracked);",
            "    assert_slice8h6_neo4j_comparison_findings(&tracked);",
            "    assert_slice8h6_durability_specification(&tracked);",
            "    assert_slice8h6_performance_specification();",
            "    assert_slice8h6_value_semantics_and_terminal_closure(&tracked);",
            "    assert_slice8i_temporary_target_convention();",
            "    assert_slice8i_product_paths();",
            "    assert_slice8i_terminal_path_classification(&tracked);",
            "    assert_slice8j_terminal_schema_classification(&tracked);",
            "    assert_slice8k_terminal_closure(&tracked);",
            "",
            "    let inventory = derive_slice8_naming_inventory(&tracked);",
            "    let rendered = render_slice8_naming_inventory(&inventory);",
            "    let expected = include_str!(\"fixtures/phase_r_slice8_naming_inventory.tsv\");",
            "    if rendered != expected {",
            "        let actual_lines = rendered.lines().collect::<Vec<_>>();",
            "        let expected_lines = expected.lines().collect::<Vec<_>>();",
            "        let first_difference = actual_lines",
            "            .iter()",
            "            .zip(&expected_lines)",
            "            .position(|(actual, expected)| actual != expected)",
            "            .unwrap_or_else(|| actual_lines.len().min(expected_lines.len()));",
            "        panic!(",
            "            \"the mechanically derived Slice 8 naming occurrence multiset drifted at line {}: \\",
            "             actual={:?}, expected={:?}; classify and review every changed row rather than \\",
            "             broadening an exception\",",
            "            first_difference + 1,",
            "            actual_lines.get(first_difference),",
            "            expected_lines.get(first_difference)",
            "        );",
            "    }",
            "",
            "    let live_classes = inventory",
            "        .keys()",
            "        .filter(|(path, _, _)| !path.starts_with(\"plan/\"))",
            "        .map(|(_, _, class)| class.as_str())",
            "        .collect::<std::collections::BTreeSet<_>>();",
            "    assert!(",
            "        !live_classes.contains(\"8g\"),",
            "        \"Slice 8g must have no live residual spelling after capacity closure\"",
            "    );",
            "    assert!(",
            "        !live_classes.contains(\"8h\"),",
            "        \"Slice 8h must have no live residual spelling after terminal closure\"",
            "    );",
            "    assert!(",
            "        !live_classes.contains(\"8i\"),",
            "        \"Slice 8i must have no live residual spelling after path closure\"",
            "    );",
            "    assert!(",
            "        !live_classes.contains(\"8j\"),",
            "        \"Slice 8j must have no live residual spelling after schema closure\"",
            "    );",
            "    for owner in [",
            "        \"8a\", \"8b\", \"8c\", \"8d\", \"8e\", \"8f\", \"8g\", \"8h\", \"8i\", \"8j\", \"8k\",",
            "    ] {",
            "        assert!(",
            "            !live_classes.contains(owner),",
            "            \"Slice 8 residual owner {owner} must have no live spelling after Slice 8 closure\"",
            "        );",
            "    }",
            "}",
        ],
    );
}

/// Phase R Slice 8i-C1: the shared temporary-target authority reserves a `.graxdb` child. The
/// constant has exactly one consumer, so every owner and process consumer receives the convention
/// through the reserved path rather than rebuilding it, and the authority's own test pins the
/// basename by literal.
fn assert_slice8i_temporary_target_convention() {
    let temporary = "grax-testkit/src/temporary.rs";
    let temporary_source = include_str!("../../grax-testkit/src/temporary.rs");
    assert_engine_free(temporary, temporary_source);
    for (fact, count) in [
        ("const DATABASE_CHILD_NAME: &str = \"database.graxdb\";", 1),
        ("DATABASE_CHILD_NAME", 2),
        ("canonical.join(DATABASE_CHILD_NAME)", 1),
    ] {
        assert_eq!(
            temporary_source.matches(fact).count(),
            count,
            "{temporary}: `{fact}`"
        );
    }
    assert_block(
        temporary,
        temporary_source,
        &[
            "        let authority = TemporaryDatabaseTarget::reserve(\"confined\").unwrap();",
            "        assert!(!authority.path().exists());",
            "        assert_eq!(",
            "            authority.path().file_name(),",
            "            Some(std::ffi::OsStr::new(\"database.graxdb\"))",
            "        );",
        ],
    );
    let shell_state = "grax-cli/src/shell_state.rs";
    let shell_state_source = include_str!("../../grax-cli/src/shell_state.rs");
    assert_engine_free(shell_state, shell_state_source);
    assert_block(
        shell_state,
        shell_state_source,
        &[
            "    /// Round 2 review finding: a plain `#[should_panic]` test never reaches its own trailing",
            "    /// cleanup (the panic unwinds past it), leaking this test's real temp `.graxdb` file on every",
            "    /// successful run. Uses `std::panic::catch_unwind` instead, so the cleanup below always runs",
        ],
    );
}

/// Phase R Slice 8i-C2: caller-authored CLI paths, the two compile-fail doctests, and the redacted
/// diagnostic path use `.graxdb`, and `db.rs` keeps no `.redb` literal.
fn assert_slice8i_product_paths() {
    for (label, source, literals) in [
        (
            "grax-cli/src/application.rs",
            include_str!("../../grax-cli/src/application.rs"),
            &[
                "\":open /tmp/some/db.graxdb\",",
                "\"grax-cli-s1b-s5-{}-{}-{}.graxdb\",",
            ][..],
        ),
        (
            "grax-cli/tests/application_entry.rs",
            include_str!("../../grax-cli/tests/application_entry.rs"),
            &["[\"open\", \"/tmp/does-not-matter.graxdb\"]"][..],
        ),
        (
            "grax-cli/tests/support/database.rs",
            include_str!("../../grax-cli/tests/support/database.rs"),
            &["\"grax-cli-phase6-{}-{}-{}.graxdb\","][..],
        ),
        (
            "grax-cli/tests/terminal_shell.rs",
            include_str!("../../grax-cli/tests/terminal_shell.rs"),
            &["\"grax-cli-s2b-s1-{}-{}-{}.graxdb\","][..],
        ),
        (
            "grax-storage/tests/phase5_error.rs",
            include_str!("phase5_error.rs"),
            &["PathBuf::from(\"/secret/path/db-773a.graxdb\")"][..],
        ),
    ] {
        assert_engine_free(label, source);
        for literal in literals {
            assert_eq!(source.matches(literal).count(), 1, "{label}: `{literal}`");
        }
    }
    let storage_db_source = include_str!("../src/db.rs");
    for doctest in [
        "/// let db = Database::create(\"/tmp/grax-slice01-cf-escape.graxdb\").unwrap();",
        "/// let db = Database::create(\"/tmp/grax-slice01-cf-extract.graxdb\").unwrap();",
    ] {
        assert_eq!(storage_db_source.matches(doctest).count(), 1, "`{doctest}`");
    }
    assert_eq!(
        storage_db_source.matches(".redb").count(),
        0,
        "db.rs keeps no `.redb` path literal"
    );
}

/// Paths whose text is history, tooling history, a governed evidence snapshot, or the checker and
/// inventory themselves -- never a live product, test, or benchmark surface.
fn slice8_non_live_path(path: &str) -> bool {
    [
        "plan/",
        "spikes/",
        "stress/results/",
        ".claude/",
        ".github/agents/",
        "plugins/",
    ]
    .iter()
    .any(|prefix| path.starts_with(prefix))
        || matches!(
            path,
            "CLAUDE.md"
                | "VERIFY-HANDOFF.md"
                | "bench/claim-surface-audit.json"
                | "bench/claim-surface-decisions.json"
                | "bench/claim-surface-inventory.json"
                | SLICE8_NAMING_CHECKER_PATH
                | SLICE8_NAMING_INVENTORY_PATH
        )
}

/// Phase R Slice 8i-C3: final path classification. The live `.graxdb` convention is derived from
/// the tracked workspace and matches its exact per-path map; the only surviving live `.redb`
/// literals are the two exact cases; and a `.redb` anywhere else panics in the classifier, including
/// under path-wide rules that precede no `.redb` handling any more.
fn assert_slice8i_terminal_path_classification(tracked: &[(String, String)]) {
    let non_live = slice8_non_live_path;
    let mut graxdb = std::collections::BTreeMap::new();
    for (path, text) in tracked.iter().filter(|(path, _)| !non_live(path)) {
        let count = text
            .match_indices(".graxdb")
            .filter(|(at, _)| {
                !text[at + ".graxdb".len()..]
                    .starts_with(|next: char| next.is_ascii_alphanumeric() || next == '_')
            })
            .count();
        if count > 0 {
            graxdb.insert(path.as_str(), count);
        }
    }
    assert_eq!(
        graxdb,
        std::collections::BTreeMap::from([
            ("crates/grax-cli/src/application.rs", 2),
            ("crates/grax-cli/src/shell_state.rs", 1),
            ("crates/grax-cli/tests/application_entry.rs", 1),
            ("crates/grax-cli/tests/support/database.rs", 1),
            ("crates/grax-cli/tests/terminal_shell.rs", 1),
            ("crates/grax-storage/src/db.rs", 3),
            ("crates/grax-storage/src/kv/lifecycle.rs", 1),
            ("crates/grax-storage/src/lock.rs", 2),
            ("crates/grax-storage/tests/phase5_error.rs", 1),
            ("crates/grax-storage/tests/phase_r_slice7b_lifecycle.rs", 8),
            (
                "crates/grax-storage/tests/phase_r_slice7c_measurements.rs",
                1
            ),
            ("crates/grax-testkit/src/temporary.rs", 2),
            ("crates/grax-topology/tests/support/mod.rs", 2),
            ("crates/grax-traverse/tests/stress_traverse.rs", 1),
        ]),
        "the live `.graxdb` path convention (path -> occurrences)"
    );

    let surviving = derive_slice8_naming_inventory(tracked)
        .into_iter()
        .filter(|((path, spelling, _), _)| spelling == ".redb" && !non_live(path))
        .map(|((path, _, class), count)| (path, class, count))
        .collect::<Vec<_>>();
    assert_eq!(
        surviving,
        [
            (
                "bench/graxbench/src/bin/adjacency-key-ceiling.rs".to_owned(),
                "raw-diagnostic".to_owned(),
                1
            ),
            (
                "crates/grax-storage/tests/phase_r_slice7a_lifecycle.rs".to_owned(),
                "caller-supplied-path".to_owned(),
                1
            ),
        ],
        "the surviving live `.redb` literals are exactly the two exact cases"
    );
    for (path, line, class) in SLICE8I_EXACT_DOT_REDB_CASES {
        let source = tracked_source(tracked, path);
        assert_eq!(
            source
                .lines()
                .filter(|candidate| candidate.trim() == line)
                .count(),
            1,
            "{path}: exact `.redb` case `{line}`"
        );
        assert_eq!(classify_slice8_redb_occurrence(path, line, ".redb"), class);
    }
    for (path, line) in [
        (
            "crates/grax-storage/src/kv/redb/mod.rs",
            "let path = dir.join(\"store.redb\");",
        ),
        (
            "crates/grax-storage/src/kv/lifecycle.rs",
            "let path = dir.join(\"database.redb\");",
        ),
        (
            "bench/graxbench/src/bin/adjacency-key-ceiling.rs",
            "let other = dir.join(\"other.redb\");",
        ),
        (
            "crates/grax-storage/tests/phase_r_slice7a_lifecycle.rs",
            "let path = parent.join(\"another-database.redb\");",
        ),
        (
            "crates/grax-storage/Cargo.toml",
            "path = \"fixtures/store.redb\"",
        ),
        (
            "crates/grax-storage/src/kv/BACKEND_ADDITION.md",
            "open `store.redb` directly",
        ),
    ] {
        assert!(
            std::panic::catch_unwind(|| classify_slice8_redb_occurrence(path, line, ".redb"))
                .is_err(),
            "a new live `.redb` in {path} must fail closed"
        );
    }

    let checker = tracked_source(tracked, SLICE8_NAMING_CHECKER_PATH);
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8I_EXACT_DOT_REDB_CASES: [(&str, &str, &str); 2] = [",
            "    (",
            "        \"bench/graxbench/src/bin/adjacency-key-ceiling.rs\",",
            "        \"\\\"adj-key-ceiling-{}-{name}.redb\\\",\",",
            "        \"raw-diagnostic\",",
            "    ),",
            "    (",
            "        \"crates/grax-storage/tests/phase_r_slice7a_lifecycle.rs\",",
            "        \"let path = parent.join(\\\"existing-database.redb\\\");\",",
            "        \"caller-supplied-path\",",
            "    ),",
            "];",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "    if spelling == \".redb\" {",
            "        return SLICE8I_EXACT_DOT_REDB_CASES",
            "            .iter()",
            "            .find(|(case_path, case_line, _)| *case_path == path && *case_line == line.trim())",
            "            .map(|(_, _, class)| *class)",
            "            .unwrap_or_else(|| {",
            "                panic!(",
            "                    \"unclassified live `.redb` path literal in {path}: {}\",",
            "                    line.trim()",
            "                )",
            "            });",
            "    }",
        ],
    );
    let history_rule = checker
        .find("        return \"history\";\n    }\n    if path.starts_with(\".claude/\")")
        .expect("the history rule opens the classifier");
    let dot_redb_rule = checker
        .find("    if spelling == \".redb\" {\n        return SLICE8I_EXACT_DOT_REDB_CASES")
        .unwrap();
    let first_live_rule = checker
        .find("        \"bench/py/slice1_artifact_admission.py\"\n            | \"bench/graxbench/tests/phase0_slice1_artifact_admission.rs\"")
        .unwrap();
    assert!(
        history_rule < dot_redb_rule && dot_redb_rule < first_live_rule,
        "the exact `.redb` rule follows only the non-live classes and precedes every path-wide rule"
    );
}

/// Phase R Slice 8j-C1: terminal cumulative-inventory closure for the governed result schema. The
/// surviving RD-014 legacy result keys are exactly the allowlisted compatibility lines, any other
/// live occurrence panics in the classifier, and the non-redb legacy names survive only at the
/// governed readers' alias entries (`store_file_bytes`) and the report's legacy-ID map.
fn assert_slice8j_terminal_schema_classification(tracked: &[(String, String)]) {
    let inventory = derive_slice8_naming_inventory(tracked);
    let compat = inventory
        .iter()
        .filter(|((_, _, class), _)| class == "governed-schema-compat")
        .map(|((path, _, _), count)| (path.as_str(), *count))
        .collect::<Vec<_>>();
    let metadata_path = |path: &str| {
        SLICE8K_GOVERNED_COMPAT_CASES
            .iter()
            .any(|(case, _, _)| *case == path)
    };
    for (label, rows, expected) in [
        (
            "Slice 8j result/report",
            compat
                .iter()
                .filter(|(path, _)| !metadata_path(path))
                .collect::<Vec<_>>(),
            (11, 14, 15),
        ),
        (
            "Slice 8k metadata",
            compat
                .iter()
                .filter(|(path, _)| metadata_path(path))
                .collect::<Vec<_>>(),
            (3, 3, 4),
        ),
        ("governed", compat.iter().collect::<Vec<_>>(), (14, 17, 19)),
    ] {
        let paths = rows
            .iter()
            .map(|(path, _)| *path)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            (
                paths.len(),
                rows.len(),
                rows.iter().map(|(_, count)| *count).sum::<usize>()
            ),
            expected,
            "{label} governed-schema-compat (paths, rows, occurrences)"
        );
    }
    for (path, line, spelling) in SLICE8J_GOVERNED_COMPAT_CASES {
        assert_eq!(
            tracked_source(tracked, path)
                .lines()
                .filter(|candidate| candidate.trim() == line)
                .count(),
            1,
            "{path}: exact compatibility line `{line}`"
        );
        assert_eq!(
            classify_slice8_redb_occurrence(path, line, spelling),
            "governed-schema-compat"
        );
    }
    for (path, line, spelling) in [
        (
            "crates/grax-storage/src/db.rs",
            "\"redb_stored_bytes\": stored,",
            "redb_stored_bytes",
        ),
        (
            "bench/graxbench/src/bin/grax-write.rs",
            "\"memory\": {\"ceiling_mib\": ceiling_mib, \"redb_cache_mib\": cache_mib},",
            "redb_cache_mib",
        ),
        (
            "bench/graxbench/src/bin/db-space.rs",
            "\"redb_stored_bytes\": stored_again,",
            "redb_stored_bytes",
        ),
        (
            "bench/py/new_reader.py",
            "LEGACY = \"redb_stored_bytes\"",
            "redb_stored_bytes",
        ),
        (
            "crates/grax-storage/src/kv/redb/mod.rs",
            "let redb_cache_mib = 1;",
            "redb_cache_mib",
        ),
    ] {
        assert!(
            std::panic::catch_unwind(|| classify_slice8_redb_occurrence(path, line, spelling))
                .is_err(),
            "a new live `{spelling}` in {path} must fail closed"
        );
    }

    let is_ident = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    let mut legacy = std::collections::BTreeMap::new();
    for (path, text) in tracked
        .iter()
        .filter(|(path, _)| !slice8_non_live_path(path))
    {
        let bytes = text.as_bytes();
        for name in [
            "store_file_bytes",
            "store_sst_count",
            "\"file_bytes\"",
            "'file_bytes'",
            "storage.grax.file_bytes",
            "storage.grax.live_bytes",
        ] {
            let count = text
                .match_indices(name)
                .filter(|(at, _)| {
                    let end = at + name.len();
                    !((*at > 0 && is_ident(bytes[at - 1]))
                        || (end < bytes.len() && is_ident(bytes[end])))
                })
                .count();
            if count > 0 {
                legacy.insert((path.as_str(), name), count);
            }
        }
    }
    assert_eq!(
        legacy,
        SLICE8J_GOVERNED_NON_REDB_ALIASES
            .iter()
            .map(|(path, name, count)| ((*path, *name), *count))
            .collect::<std::collections::BTreeMap<_, _>>(),
        "non-redb legacy result names survive only as governed reader and report-ID aliases"
    );

    let checker = tracked_source(tracked, SLICE8_NAMING_CHECKER_PATH);
    assert_block(SLICE8_NAMING_CHECKER_PATH, checker, &[
            "const SLICE8J_GOVERNED_COMPAT_CASES: [(&str, &str, &str); 15] = [",
            "    (",
            "        \"bench/graxbench/src/bin/db-space.rs\",",
            "        \"\\\"redb_stored_bytes\\\": stored,\",",
            "        \"redb_stored_bytes\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/src/bin/db-space.rs\",",
            "        \"\\\"redb_stored_bytes\\\": stored_per_edge,\",",
            "        \"redb_stored_bytes\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/src/bin/grax-edge-ceiling.rs\",",
            "        \"\\\"memory\\\": {\\\"ceiling_mib\\\": ceiling_mib, \\\"store_cache_mib\\\": cache_mib, \\\"redb_cache_mib\\\": cache_mib},\",",
            "        \"redb_cache_mib\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/src/bin/grax-load.rs\",",
            "        \"\\\"memory\\\": {\\\"ceiling_mib\\\": budget.ceiling_mib, \\\"store_cache_mib\\\": budget.cache_mib, \\\"redb_cache_mib\\\": budget.cache_mib},\",",
            "        \"redb_cache_mib\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/src/bin/grax-load.rs\",",
            "        \"\\\"redb_stored_bytes\\\": stored,\",",
            "        \"redb_stored_bytes\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/src/bin/grax-read.rs\",",
            "        \"\\\"memory\\\": {\\\"ceiling_mib\\\": ceiling_mib, \\\"store_cache_mib\\\": cache_mib, \\\"redb_cache_mib\\\": cache_mib},\",",
            "        \"redb_cache_mib\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/src/bin/imdb-incremental-unwind.rs\",",
            "        \"\\\"memory\\\": {\\\"ceiling_mib\\\": ceiling_mib, \\\"store_cache_mib\\\": cache_mib, \\\"redb_cache_mib\\\": cache_mib},\",",
            "        \"redb_cache_mib\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/src/bin/imdb-incremental.rs\",",
            "        \"\\\"memory\\\": {\\\"ceiling_mib\\\": ceiling_mib, \\\"store_cache_mib\\\": cache_mib, \\\"redb_cache_mib\\\": cache_mib},\",",
            "        \"redb_cache_mib\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/src/bin/imdb-read.rs\",",
            "        \"\\\"memory\\\": {\\\"ceiling_mib\\\": ceiling_mib, \\\"store_cache_mib\\\": cache_mib, \\\"redb_cache_mib\\\": cache_mib},\",",
            "        \"redb_cache_mib\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/tests/phase_r_slice7b_incremental_lifecycle.rs\",",
            "        \"const LEGACY_LOGICAL_KEY: &str = \\\"redb_stored_bytes\\\";\",",
            "        \"redb_stored_bytes\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/tests/phase_r_slice7c_benchmark_measurements.rs\",",
            "        \"const LEGACY_LOGICAL_KEY: &str = \\\"redb_stored_bytes\\\";\",",
            "        \"redb_stored_bytes\",",
            "    ),",
            "    (",
            "        \"bench/graxbench/tests/phase_r_slice7c_benchmark_measurements.rs\",",
            "        \"const LEGACY_CACHE_KEY: &str = \\\"redb_cache_mib\\\";\",",
            "        \"redb_cache_mib\",",
            "    ),",
            "    (",
            "        \"bench/py/assemble_report_artifact.py\",",
            "        \"\\\"store_logical_bytes\\\": \\\"redb_stored_bytes\\\",\",",
            "        \"redb_stored_bytes\",",
            "    ),",
            "    (",
            "        \"bench/py/r16_package.py\",",
            "        \"RESULT_FIELD_ALIASES = ((\\\"store_logical_bytes\\\", \\\"redb_stored_bytes\\\"),\",",
            "        \"redb_stored_bytes\",",
            "    ),",
            "    (",
            "        \"bench/py/r16_package.py\",",
            "        \"MEMORY_CACHE_ALIAS = (\\\"store_cache_mib\\\", \\\"redb_cache_mib\\\")\",",
            "        \"redb_cache_mib\",",
            "    ),",
            "];",
    ]);
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "    let normalized = spelling.to_ascii_lowercase();",
            "    if normalized.contains(\"redb_cache_mib\")",
            "        || normalized.contains(\"redb_stored_bytes\")",
            "        || normalized.contains(\"redb_cache_bytes\")",
            "    {",
            "        let case = (path, line.trim(), spelling);",
            "        if SLICE8J_GOVERNED_COMPAT_CASES.contains(&case)",
            "            || SLICE8K_GOVERNED_COMPAT_CASES.contains(&case)",
            "        {",
            "            return \"governed-schema-compat\";",
            "        }",
            "        panic!(",
            "            \"unclassified live legacy key `{spelling}` in {path}: {}\",",
            "            line.trim()",
            "        );",
            "    }",
        ],
    );
    let dot_redb_rule = checker
        .find("    if spelling == \".redb\" {\n        return SLICE8I_EXACT_DOT_REDB_CASES")
        .unwrap();
    let compat_rule = checker
        .find("    if normalized.contains(\"redb_cache_mib\")\n        || normalized.contains(\"redb_stored_bytes\")\n        || normalized.contains(\"redb_cache_bytes\")\n    {")
        .unwrap();
    let first_live_rule = checker
        .find("        \"bench/py/slice1_artifact_admission.py\"\n            | \"bench/graxbench/tests/phase0_slice1_artifact_admission.rs\"")
        .unwrap();
    assert!(
        dot_redb_rule < compat_rule && compat_rule < first_live_rule,
        "the compatibility rule follows only the non-live classes and precedes every path-wide rule"
    );
}

/// The one Slice 8k `syn` visitor: every identifier a node carries (a public surface's names, never
/// its docs) and every top-level `alias` inside a `#[serde(..)]` attribute (a compatibility
/// mechanism). Attributes are not recursed into, so doc text never becomes an identifier.
#[derive(Default)]
struct Slice8Tokens {
    idents: Vec<String>,
    serde_aliases: Vec<String>,
    serde_decoders: Vec<String>,
    /// Local names the file binds to serde's `Deserialize` trait (`use serde::Deserialize as X`).
    deserialize_names: std::collections::BTreeSet<String>,
    /// Every `use` binding in the file at any module depth, flattened to (path, leaf, rename).
    use_bindings: Vec<(Vec<String>, String, Option<String>)>,
}

const SLICE8_SERDE_DECODER_SHAPES: [&str; 11] = [
    "default",
    "skip",
    "skip_deserializing",
    "untagged",
    "flatten",
    "deserialize_with",
    "with",
    "other",
    "from",
    "try_from",
    "remote",
];

/// One `use` tree flattened to its bindings: the path leading to each leaf, the leaf, and its
/// rename.
fn slice8_flatten_use(
    tree: &syn::UseTree,
    path: &mut Vec<String>,
    bindings: &mut Vec<(Vec<String>, String, Option<String>)>,
) {
    match tree {
        syn::UseTree::Path(segment) => {
            path.push(segment.ident.to_string());
            slice8_flatten_use(&segment.tree, path, bindings);
            path.pop();
        }
        syn::UseTree::Name(name) => bindings.push((path.clone(), name.ident.to_string(), None)),
        syn::UseTree::Rename(rename) => bindings.push((
            path.clone(),
            rename.ident.to_string(),
            Some(rename.rename.to_string()),
        )),
        syn::UseTree::Group(group) => {
            for tree in &group.items {
                slice8_flatten_use(tree, path, bindings);
            }
        }
        syn::UseTree::Glob(_) => {}
    }
}

/// Every local name the file binds to serde's `Deserialize` trait under a rename, resolving the
/// serde crate's own local names first: `serde` and, to a fixed point, each crate-root rename of
/// one (`use serde as s; use s::de::Deserialize as D`).
fn slice8_deserialize_names(
    bindings: &[(Vec<String>, String, Option<String>)],
) -> std::collections::BTreeSet<String> {
    let mut roots = std::collections::BTreeSet::from(["serde".to_owned()]);
    loop {
        let before = roots.len();
        for (path, leaf, rename) in bindings {
            if let (true, Some(rename)) = (path.is_empty() && roots.contains(leaf), rename) {
                roots.insert(rename.clone());
            }
        }
        if roots.len() == before {
            break;
        }
    }
    bindings
        .iter()
        .filter(|(path, leaf, _)| {
            leaf == "Deserialize" && path.first().is_some_and(|root| roots.contains(root))
        })
        .filter_map(|(_, _, rename)| rename.clone())
        .collect()
}

impl<'ast> syn::visit::Visit<'ast> for Slice8Tokens {
    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        self.idents.push(ident.to_string());
    }

    fn visit_item_use(&mut self, item: &'ast syn::ItemUse) {
        slice8_flatten_use(&item.tree, &mut Vec::new(), &mut self.use_bindings);
        syn::visit::visit_item_use(self, item);
    }

    fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
        let deserialize = item.trait_.as_ref().is_some_and(|(_, path, _)| {
            path.segments.last().is_some_and(|segment| {
                segment.ident == "Deserialize"
                    || self.deserialize_names.contains(&segment.ident.to_string())
            })
        });
        if deserialize {
            if let syn::Type::Path(self_ty) = &*item.self_ty {
                if let Some(last) = self_ty.path.segments.last() {
                    self.serde_decoders
                        .push(format!("hand-written Deserialize for {}", last.ident));
                }
            }
        }
        syn::visit::visit_item_impl(self, item);
    }

    fn visit_attribute(&mut self, attr: &'ast syn::Attribute) {
        self.visit_serde_meta(&attr.meta);
    }
}

impl Slice8Tokens {
    /// Read one attribute meta: a `serde(..)` list directly, and a `cfg_attr(pred, ..)` list by
    /// parsing its predicate and attributes as real metas (recursively), so a predicate string such
    /// as `feature = "serde"` is never mistaken for the attribute it guards.
    fn visit_serde_meta(&mut self, meta: &syn::Meta) {
        let syn::Meta::List(list) = meta else {
            return;
        };
        if list.path.is_ident("cfg_attr") {
            let nested = list.parse_args_with(
                syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
            );
            if let Ok(nested) = nested {
                for meta in nested.iter().skip(1) {
                    self.visit_serde_meta(meta);
                }
            }
            return;
        }
        if !list.path.is_ident("serde") {
            return;
        }
        let tokens = list
            .tokens
            .clone()
            .into_iter()
            .map(|token| token.to_string())
            .collect::<Vec<_>>();
        for window in tokens.windows(3) {
            if window[0] == "alias" && window[1] == "=" {
                self.serde_aliases.push(window[2].clone());
            }
        }
        // Decoder shapes that can accept a second input form without an `alias`.
        for (at, token) in tokens.iter().enumerate() {
            let starts_entry = at == 0 || tokens[at - 1] == ",";
            if starts_entry && SLICE8_SERDE_DECODER_SHAPES.contains(&token.as_str()) {
                self.serde_decoders.push(format!("serde {token}"));
            }
        }
    }
}

/// A Rust token rendering with every string literal (including raw strings) removed, so only
/// identifier-shaped tokens outside literals remain.
fn slice8_strip_string_literals(text: &str) -> String {
    let chars = text.chars().collect::<Vec<_>>();
    let mut kept = String::new();
    let mut at = 0;
    while at < chars.len() {
        let raw_hashes = if chars[at] == 'r' {
            let hashes = chars[at + 1..].iter().take_while(|c| **c == '#').count();
            (chars.get(at + 1 + hashes) == Some(&'"')).then_some(hashes)
        } else {
            None
        };
        if let Some(hashes) = raw_hashes {
            let close = std::iter::once('"')
                .chain(std::iter::repeat_n('#', hashes))
                .collect::<String>();
            let body_start = at + hashes + 2;
            let rest = chars[body_start..].iter().collect::<String>();
            at = body_start
                + rest.find(&close).map_or(rest.chars().count(), |end| {
                    rest[..end].chars().count() + close.chars().count()
                });
            kept.push(' ');
        } else if chars[at] == '"' {
            at += 1;
            while at < chars.len() && chars[at] != '"' {
                at += if chars[at] == '\\' { 2 } else { 1 };
            }
            at += 1;
            kept.push(' ');
        } else {
            kept.push(chars[at]);
            at += 1;
        }
    }
    kept
}

fn slice8_names_engine(name: &str) -> bool {
    name.contains("redb") || name.contains("Redb") || name.contains("REDB")
}

/// Every engine-naming identifier on one item's bare-`pub` surface: the item's own name and generics,
/// a `pub use` tree (segments, renames, and glob prefixes), a public signature, public struct and
/// union fields, enum variants and their named fields, trait supertraits and items (signatures,
/// associated-type bounds and defaults, constants), public type aliases and constants, inherent
/// `pub` methods, constants, and types, every trait impl's trait path, self type, and associated
/// items, public foreign items, `pub extern crate` renames, and `#[macro_export]` macro names and
/// body identifiers. Doc attributes are never read:
/// retained truthful public docs are governed line-exactly by the Slice 8 inventory instead.
fn slice8_public_surface_engine_names(item: &syn::Item) -> Vec<String> {
    let mut names = slice8_public_surface_names(item);
    names.retain(|name| slice8_names_engine(name));
    names
}

/// The same bare-`pub`/escaping surface, measured against resolved engine names as well: an item
/// that escapes the crate-private selected implementation may not name the engine under any
/// spelling -- a lexical engine name, or a neutral alias, import, or re-import of an engine item.
fn slice8_escaping_engine_names(
    item: &syn::Item,
    engine_names: &std::collections::BTreeSet<String>,
) -> Vec<String> {
    let mut names = slice8_public_surface_names(item);
    names.retain(|name| slice8_names_engine(name) || engine_names.contains(name));
    names
}

/// Every identifier on one item's bare-`pub`/escaping surface (see
/// [`slice8_public_surface_engine_names`]).
fn slice8_public_surface_names(item: &syn::Item) -> Vec<String> {
    use syn::visit::Visit;
    let public = |vis: &syn::Visibility| matches!(vis, syn::Visibility::Public(_));
    let mut collect = Slice8Tokens::default();
    match item {
        syn::Item::Use(item) if public(&item.vis) => collect.visit_use_tree(&item.tree),
        syn::Item::Fn(item) if public(&item.vis) => collect.visit_signature(&item.sig),
        syn::Item::Struct(item) if public(&item.vis) => {
            collect.visit_ident(&item.ident);
            collect.visit_generics(&item.generics);
            for field in item.fields.iter().filter(|field| public(&field.vis)) {
                if let Some(ident) = &field.ident {
                    collect.visit_ident(ident);
                }
                collect.visit_type(&field.ty);
            }
        }
        syn::Item::Enum(item) if public(&item.vis) => {
            collect.visit_ident(&item.ident);
            collect.visit_generics(&item.generics);
            for variant in &item.variants {
                collect.visit_ident(&variant.ident);
                for field in &variant.fields {
                    if let Some(ident) = &field.ident {
                        collect.visit_ident(ident);
                    }
                    collect.visit_type(&field.ty);
                }
            }
        }
        syn::Item::Union(item) if public(&item.vis) => {
            collect.visit_ident(&item.ident);
            collect.visit_generics(&item.generics);
            for field in item.fields.named.iter().filter(|field| public(&field.vis)) {
                if let Some(ident) = &field.ident {
                    collect.visit_ident(ident);
                }
                collect.visit_type(&field.ty);
            }
        }
        syn::Item::Trait(item) if public(&item.vis) => {
            collect.visit_ident(&item.ident);
            collect.visit_generics(&item.generics);
            for bound in &item.supertraits {
                collect.visit_type_param_bound(bound);
            }
            for trait_item in &item.items {
                match trait_item {
                    syn::TraitItem::Fn(method) => collect.visit_signature(&method.sig),
                    syn::TraitItem::Type(ty) => {
                        collect.visit_ident(&ty.ident);
                        collect.visit_generics(&ty.generics);
                        for bound in &ty.bounds {
                            collect.visit_type_param_bound(bound);
                        }
                        if let Some((_, default)) = &ty.default {
                            collect.visit_type(default);
                        }
                    }
                    syn::TraitItem::Const(constant) => {
                        collect.visit_ident(&constant.ident);
                        collect.visit_type(&constant.ty);
                    }
                    _ => {}
                }
            }
        }
        syn::Item::Type(item) if public(&item.vis) => {
            collect.visit_ident(&item.ident);
            collect.visit_generics(&item.generics);
            collect.visit_type(&item.ty);
        }
        syn::Item::Const(item) if public(&item.vis) => {
            collect.visit_ident(&item.ident);
            collect.visit_type(&item.ty);
        }
        syn::Item::Static(item) if public(&item.vis) => {
            collect.visit_ident(&item.ident);
            collect.visit_type(&item.ty);
        }
        syn::Item::Mod(item) if public(&item.vis) => collect.visit_ident(&item.ident),
        syn::Item::ExternCrate(item) if public(&item.vis) => {
            collect.visit_ident(&item.ident);
            if let Some((_, rename)) = &item.rename {
                collect.visit_ident(rename);
            }
        }
        syn::Item::Macro(item)
            if item
                .attrs
                .iter()
                .any(|attr| attr.path().is_ident("macro_export")) =>
        {
            if let Some(ident) = &item.ident {
                collect.visit_ident(ident);
            }
            let body = slice8_strip_string_literals(&item.mac.tokens.to_string());
            collect.idents.extend(
                body.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .filter(|token| !token.is_empty())
                    .map(str::to_owned),
            );
        }
        syn::Item::ForeignMod(item) => {
            for foreign in &item.items {
                match foreign {
                    syn::ForeignItem::Fn(function) if public(&function.vis) => {
                        collect.visit_signature(&function.sig)
                    }
                    syn::ForeignItem::Static(stat) if public(&stat.vis) => {
                        collect.visit_ident(&stat.ident);
                        collect.visit_type(&stat.ty);
                    }
                    syn::ForeignItem::Type(ty) if public(&ty.vis) => collect.visit_ident(&ty.ident),
                    _ => {}
                }
            }
        }
        syn::Item::Impl(item) if item.trait_.is_some() => {
            collect.visit_generics(&item.generics);
            if let Some((_, trait_path, _)) = &item.trait_ {
                collect.visit_path(trait_path);
            }
            collect.visit_type(&item.self_ty);
            for impl_item in &item.items {
                match impl_item {
                    syn::ImplItem::Fn(method) => collect.visit_signature(&method.sig),
                    syn::ImplItem::Const(constant) => {
                        collect.visit_ident(&constant.ident);
                        collect.visit_type(&constant.ty);
                    }
                    syn::ImplItem::Type(ty) => {
                        collect.visit_ident(&ty.ident);
                        collect.visit_type(&ty.ty);
                    }
                    _ => {}
                }
            }
        }
        syn::Item::Impl(item) => {
            let has_public_member = item.items.iter().any(|impl_item| match impl_item {
                syn::ImplItem::Fn(method) => public(&method.vis),
                syn::ImplItem::Const(constant) => public(&constant.vis),
                syn::ImplItem::Type(ty) => public(&ty.vis),
                _ => false,
            });
            if has_public_member {
                collect.visit_generics(&item.generics);
                collect.visit_type(&item.self_ty);
            }
            for impl_item in &item.items {
                match impl_item {
                    syn::ImplItem::Fn(method) if public(&method.vis) => {
                        collect.visit_signature(&method.sig)
                    }
                    syn::ImplItem::Const(constant) if public(&constant.vis) => {
                        collect.visit_ident(&constant.ident);
                        collect.visit_type(&constant.ty);
                    }
                    syn::ImplItem::Type(ty) if public(&ty.vis) => {
                        collect.visit_ident(&ty.ident);
                        collect.visit_type(&ty.ty);
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    collect.idents
}

/// Every name a `use` tree binds to the external engine crate or to one of its items, under its
/// rename when one is given: `use raw_engine::X [as Y]`, a crate-root rename (`use raw_engine as
/// raw`), and a group `self` rename (`use raw_engine::{self as raw}`). `engine` is the engine's
/// Cargo-local crate name, so a renamed dependency is resolved too.
fn slice8_engine_use_names(
    tree: &syn::UseTree,
    engine: &str,
    under_engine: bool,
    names: &mut std::collections::BTreeSet<String>,
) {
    match tree {
        syn::UseTree::Path(path) => slice8_engine_use_names(
            &path.tree,
            engine,
            under_engine || path.ident == engine,
            names,
        ),
        syn::UseTree::Name(name) if under_engine && name.ident != "self" => {
            names.insert(name.ident.to_string());
        }
        syn::UseTree::Rename(rename) if under_engine || rename.ident == engine => {
            names.insert(rename.rename.to_string());
        }
        syn::UseTree::Group(group) => {
            for tree in &group.items {
                slice8_engine_use_names(tree, engine, under_engine, names);
            }
        }
        _ => {}
    }
}

/// Every name the selected implementation binds to the engine, to one fixed point over three
/// sources: `use` bindings (an engine-crate path, or a re-import of a name already resolved --
/// `use self::A as B`), `extern crate <engine> as <name>`, and type aliases whose right-hand side
/// names a resolved name anywhere.
fn slice8_resolve_engine_names(
    bindings: &[(Vec<String>, String, Option<String>)],
    extern_renames: &[(String, String)],
    aliases: &[(String, Vec<String>)],
    engine_crate: &str,
) -> std::collections::BTreeSet<String> {
    let mut names = std::collections::BTreeSet::new();
    loop {
        let before = names.len();
        for (crate_name, rename) in extern_renames {
            if crate_name == engine_crate {
                names.insert(rename.clone());
            }
        }
        for (path, leaf, rename) in bindings {
            let engine_path = path
                .iter()
                .any(|segment| segment == engine_crate || names.contains(segment));
            let bound = rename.as_ref().unwrap_or(leaf);
            if leaf != "self" && (engine_path || names.contains(leaf)) {
                names.insert(bound.clone());
            } else if leaf == "self" && engine_path {
                if let Some(rename) = rename {
                    names.insert(rename.clone());
                }
            }
            if path.is_empty() && leaf == engine_crate {
                if let Some(rename) = rename {
                    names.insert(rename.clone());
                }
            }
        }
        slice8_engine_type_aliases(aliases, engine_crate, &mut names);
        if names.len() == before {
            return names;
        }
    }
}

/// Adds every type alias whose right-hand side names the engine crate or an engine name anywhere --
/// through references, generics, tuples, or another such alias, to a fixed point -- to the engine
/// names. A type alias creates no new type, so an impl on it targets the engine's type.
fn slice8_engine_type_aliases(
    aliases: &[(String, Vec<String>)],
    engine_crate: &str,
    engine_names: &mut std::collections::BTreeSet<String>,
) {
    loop {
        let mut grew = false;
        for (alias, rhs) in aliases {
            let engine = rhs
                .iter()
                .any(|ident| ident == engine_crate || engine_names.contains(ident));
            if engine && engine_names.insert(alias.clone()) {
                grew = true;
            }
        }
        if !grew {
            return;
        }
    }
}

/// The engine type an impl targets through a neutral imported name: any self-type path segment that
/// is an engine alias -- the name itself, a leading crate alias (`raw::Database`), or a sibling
/// module's alias (`definitions::RawDatabase`). The reviewed crate-private-trait
/// impl is written against the engine's real crate path, never an alias, so no alias is exempt.
fn slice8_impl_on_engine_alias(
    item: &syn::Item,
    engine_names: &std::collections::BTreeSet<String>,
) -> Option<String> {
    let syn::Item::Impl(item) = item else {
        return None;
    };
    // Every identifier of the self type, so references, generics, and tuples count too.
    let mut self_ty = Slice8Tokens::default();
    syn::visit::Visit::visit_type(&mut self_ty, &item.self_ty);
    self_ty
        .idents
        .iter()
        .any(|ident| engine_names.contains(ident))
        .then(|| self_ty.idents.join("::"))
}

/// Product-package Cargo features whose name carries the engine (a forbidden feature alias).
fn slice8_engine_named_features(
    packages: &[serde_json::Value],
    product_packages: &[&str],
) -> Vec<String> {
    let mut hits = Vec::new();
    for package in packages {
        let name = package["name"].as_str().unwrap_or_default();
        if !product_packages.contains(&name) {
            continue;
        }
        for feature in package["features"]
            .as_object()
            .into_iter()
            .flat_map(|map| map.keys())
        {
            if slice8_names_engine(feature) {
                hits.push(format!("{name} feature {feature}"));
            }
        }
    }
    hits
}

/// Whether one logical Python statement binds `name` other than by its own `def`: as an assignment,
/// augmented, annotated, or walrus target (including inside a destructuring pattern), an import or
/// `as` target, a loop variable, or through `global`, `nonlocal`, or `del`.
fn slice8_python_statement_binds(statement: &str, name: &str) -> bool {
    let is_ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let mentions = |text: &str| {
        text.match_indices(name).any(|(at, _)| {
            let end = at + name.len();
            !text[..at].ends_with(is_ident) && !text[end..].starts_with(is_ident)
        })
    };
    if !mentions(statement) || statement.starts_with(&format!("def {name}(")) {
        return false;
    }
    if ["import ", "from ", "global ", "nonlocal ", "del "]
        .iter()
        .any(|keyword| statement.starts_with(keyword))
        || statement.contains(&format!(" as {name}"))
        || statement.contains(&format!("{name} :="))
    {
        return true;
    }
    if let Some(targets) = statement
        .strip_prefix("for ")
        .and_then(|rest| rest.split(" in ").next())
    {
        if mentions(targets) {
            return true;
        }
    }
    // The target list of an assignment is everything before the first top-level `=` that is not
    // part of a comparison; keyword arguments sit inside brackets and never reach depth zero.
    let bytes = statement.as_bytes();
    let mut depth = 0_i32;
    for (at, c) in statement.char_indices() {
        match c {
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => depth -= 1,
            '=' if depth == 0 => {
                let before = if at > 0 { bytes[at - 1] } else { b' ' };
                if bytes.get(at + 1) == Some(&b'=') || b"=!<>".contains(&before) {
                    continue;
                }
                let target = statement[..at]
                    .trim_end_matches(['+', '-', '*', '/', '%', '&', '|', '^', '@', ' ']);
                return mentions(target.split(':').next().unwrap_or(target));
            }
            _ => {}
        }
    }
    false
}

/// Python source as logical statements, each with whether it starts at column zero: bracketed and
/// backslash-continued lines are joined, `;` separates statements, and comments and the contents of
/// string literals never split or end one.
fn slice8_python_statements(text: &str) -> Vec<(String, bool)> {
    let chars = text.chars().collect::<Vec<_>>();
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut column_zero = true;
    let mut line_start = true;
    let mut depth = 0_i32;
    let mut at = 0;
    let mut flush = |current: &mut String, column_zero: bool| {
        let statement = current.trim();
        if !statement.is_empty() {
            statements.push((statement.to_owned(), column_zero));
        }
        current.clear();
    };
    while at < chars.len() {
        let c = chars[at];
        if line_start && current.trim().is_empty() && (c == ' ' || c == '\t') {
            column_zero = false;
            at += 1;
            continue;
        }
        line_start = false;
        match c {
            '#' => {
                while at < chars.len() && chars[at] != '\n' {
                    at += 1;
                }
                continue;
            }
            '"' | '\'' => {
                let triple = chars.get(at + 1) == Some(&c) && chars.get(at + 2) == Some(&c);
                let width = if triple { 3 } else { 1 };
                current.extend(&chars[at..at + width]);
                at += width;
                while at < chars.len() {
                    if chars[at] == '\\' {
                        current.extend(chars[at..(at + 2).min(chars.len())].iter());
                        at += 2;
                        continue;
                    }
                    let closes = if triple {
                        chars[at..].starts_with(&[c, c, c])
                    } else {
                        chars[at] == c
                    };
                    if closes {
                        current.extend(&chars[at..at + width]);
                        at += width;
                        break;
                    }
                    current.push(chars[at]);
                    at += 1;
                }
                continue;
            }
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => depth -= 1,
            '\\' if chars.get(at + 1) == Some(&'\n') => {
                current.push(' ');
                at += 2;
                continue;
            }
            '\n' if depth <= 0 => {
                flush(&mut current, column_zero);
                column_zero = true;
                line_start = true;
                at += 1;
                continue;
            }
            '\n' => {
                current.push(' ');
                at += 1;
                continue;
            }
            ';' if depth <= 0 => {
                flush(&mut current, column_zero);
                column_zero = false;
                at += 1;
                continue;
            }
            _ => {}
        }
        current.push(c);
        at += 1;
    }
    flush(&mut current, column_zero);
    statements
}

/// Every live compatibility mechanism, independent of the names it maps, with multiplicity: each
/// top-level `alias` inside a Rust `#[serde(..)]` attribute, and every definition, annotated
/// definition, redefinition, item assignment, augmented assignment, or mutating method call on a
/// Python table whose name declares an alias or legacy mapping. A neutral second alias, a new
/// table, or a post-definition mutation changes this population even though no engine spelling
/// moves. The governed ingress code that consumes these tables is pinned whole by
/// [`assert_slice8k_governed_ingress_pins`], so a hand-written fallback cannot bypass them either.
fn slice8_compat_mechanisms<'a>(
    files: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Vec<String> {
    let mut mechanisms = Vec::new();
    for (path, text) in files {
        // Vendored third-party crates are not Grax schema code.
        if slice8_non_live_path(path) || path.starts_with("third_party/") {
            continue;
        }
        if path.ends_with(".rs") && (text.contains("serde") || text.contains("Deserialize")) {
            let parsed = syn::parse_file(text)
                .unwrap_or_else(|error| panic!("failed to parse `{path}`: {error}"));
            let mut uses = Slice8Tokens::default();
            syn::visit::Visit::visit_file(&mut uses, &parsed);
            let deserialize_names = slice8_deserialize_names(&uses.use_bindings);
            // A rename of serde's trait is recorded where it is made, so a sibling that implements
            // it under the neutral name -- never spelling serde -- still fails the inventory.
            for name in &deserialize_names {
                mechanisms.push(format!("{path}: serde Deserialize renamed {name}"));
            }
            let mut tokens = Slice8Tokens {
                deserialize_names,
                ..Slice8Tokens::default()
            };
            syn::visit::Visit::visit_file(&mut tokens, &parsed);
            for alias in tokens.serde_aliases {
                mechanisms.push(format!("{path}: serde alias {alias}"));
            }
            for decoder in tokens.serde_decoders {
                mechanisms.push(format!("{path}: {decoder}"));
            }
        }
        if path.ends_with(".py") {
            for (statement, column_zero) in slice8_python_statements(text) {
                let line = statement.as_str();
                let bytes = line.as_bytes();
                let mut at = 0;
                while at < bytes.len() {
                    if !(bytes[at].is_ascii_uppercase() || bytes[at] == b'_')
                        || at > 0
                            && (bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_')
                    {
                        at += 1;
                        continue;
                    }
                    let end = at
                        + line[at..]
                            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                            .unwrap_or(line.len() - at);
                    let name = &line[at..end];
                    let table = name
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
                        && (name.contains("ALIAS") || name.starts_with("LEGACY_"));
                    if table {
                        let rest = line[end..].trim_start();
                        // Skip every consecutive index group (`T[a][b]`), bracket-matched.
                        let mut after_index = None;
                        let mut cursor = rest;
                        while let Some(inner) = cursor.strip_prefix('[') {
                            let mut depth = 1;
                            let Some(close) = inner.char_indices().find_map(|(offset, c)| {
                                depth += match c {
                                    '[' | '(' | '{' => 1,
                                    ']' | ')' | '}' => -1,
                                    _ => 0,
                                };
                                (depth == 0).then_some(offset)
                            }) else {
                                break;
                            };
                            cursor = inner[close + 1..].trim_start();
                            after_index = Some(cursor);
                        }
                        let assigns = |text: &str| text.starts_with('=') && !text.starts_with("==");
                        let kind = if column_zero && at == 0 && assigns(rest) {
                            Some("python table")
                        } else if assigns(rest) || (at == 0 && rest.starts_with(':')) {
                            Some("python redefinition")
                        } else if after_index.is_some_and(|after| {
                            assigns(after)
                                || ["|=", "+=", "-=", "&="]
                                    .iter()
                                    .any(|op| after.starts_with(op))
                        }) {
                            Some("python item assignment")
                        } else if ["|=", "+=", "-=", "&=", "^="]
                            .iter()
                            .any(|op| rest.starts_with(op))
                        {
                            Some("python augmented assignment")
                        } else if [
                            ".update(",
                            ".setdefault(",
                            ".pop(",
                            ".popitem(",
                            ".clear(",
                            ".append(",
                            ".extend(",
                            ".insert(",
                            ".add(",
                            ".discard(",
                            ".remove(",
                            ".__setitem__(",
                        ]
                        .iter()
                        .any(|call| rest.starts_with(call))
                        {
                            Some("python mutation")
                        } else {
                            None
                        };
                        if let Some(kind) = kind {
                            mechanisms.push(format!("{path}: {kind} {name}"));
                        }
                    }
                    at = end;
                }
            }
        }
    }
    mechanisms.sort();
    mechanisms
}

/// Live files outside the exact Phase 0 admission schema that name a producing engine.
fn slice8_engine_identity_hits<'a>(
    files: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Vec<String> {
    let is_ident = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    let mut hits = Vec::new();
    for (path, text) in files {
        if slice8_non_live_path(path)
            || matches!(
                path,
                "bench/py/slice1_artifact_admission.py"
                    | "bench/graxbench/tests/phase0_slice1_artifact_admission.rs"
            )
        {
            continue;
        }
        let bytes = text.as_bytes();
        for token in ["storage_engine", "storage.grax.engine"] {
            let bounded = text.match_indices(token).any(|(at, _)| {
                let end = at + token.len();
                !((at > 0 && is_ident(bytes[at - 1]))
                    || (end < bytes.len() && is_ident(bytes[end])))
            });
            if bounded {
                hits.push(format!("{path}: {token}"));
            }
        }
    }
    hits
}

/// Phase R Slice 8k-C1: the compatibility removal trigger, checked against the real workspace
/// version by equality rather than semver ordering. While the version is `0.1.0` -- the owner's
/// deliberate unreleased version (M9, 2026-12-11) -- nothing has been released; a moved version
/// must be recorded as the first release, and a version past it requires every governed
/// compatibility set to be empty. The decision is [`slice8_compat_trigger_decision`].
fn assert_slice8_compat_removal_trigger() {
    let version = env!("CARGO_PKG_VERSION");
    let governed = [
        SLICE8J_GOVERNED_COMPAT_CASES.len(),
        SLICE8K_GOVERNED_COMPAT_CASES.len(),
        SLICE8J_GOVERNED_NON_REDB_ALIASES.len(),
        SLICE8_GOVERNED_COMPAT_MECHANISMS.len(),
    ]
    .iter()
    .sum::<usize>();
    if let Err(message) =
        slice8_compat_trigger_decision(version, SLICE8_COMPAT_FIRST_RELEASE, governed)
    {
        panic!("{message}");
    }
}

/// M9-7: the removal trigger's pure decision. With no recorded first release, only the unreleased
/// version `0.1.0` passes; with one recorded, the version must equal it unless every governed
/// compatibility set is already empty.
fn slice8_compat_trigger_decision(
    version: &str,
    first_release: Option<&str>,
    governed: usize,
) -> Result<(), String> {
    match first_release {
        None if version == "0.1.0" => Ok(()),
        None => Err(format!(
            "a released version exists: record it as SLICE8_COMPAT_FIRST_RELEASE (version {version})"
        )),
        Some(first_release) if version == first_release || governed == 0 => Ok(()),
        Some(first_release) => Err(format!(
            "version {version} differs from the recorded first release {first_release}: remove the \
             complete governed compatibility inventory"
        )),
    }
}

/// Phase R Slice 8k-C1: the complete governed compatibility ingress, pinned whole -- the R16
/// reload validator and its resolver, the report assembler's field resolver and supplemental
/// reader, the supplemental-fact validator, both metadata structs' serde headers through the
/// aliased field, and the root reader's direct decoder. Together with the mechanism inventory this
/// makes a hand-written fallback in governed ingress fail closure: any added branch changes a pin.
/// Neither metadata struct may carry a hand-written `Deserialize` impl, which would bypass serde's
/// shared-slot duplicate rejection.
fn assert_slice8k_governed_ingress_pins(tracked: &[(String, String)]) {
    assert_block(
        "bench/py/r16_package.py",
        tracked_source(tracked, "bench/py/r16_package.py"),
        &[
            "def resolve_alias(document: dict, canonical: str, legacy: str, context: str) -> object:",
            "    \"\"\"One fact under its canonical name, its legacy name, or both with the identical value.\"\"\"",
            "    present = [document[name] for name in (canonical, legacy) if name in document]",
            "    if not present:",
            "        raise PackageError(f\"{context} lacks {canonical}\")",
            "    # Type identity too: 1 == 1.0 == True in Python.",
            "    if len(present) == 2 and (type(present[0]) is not type(present[1])",
            "                              or present[0] != present[1]):",
            "        raise PackageError(f\"{context} {canonical} and {legacy} disagree\")",
            "    return present[0]",
        ],
    );
    assert_block(
        "bench/py/r16_package.py",
        tracked_source(tracked, "bench/py/r16_package.py"),
        &[
            "def validate_reload(value: object, engine: str) -> None:",
            "    frozen_spec = {\"nodes\": 10_000_000, \"edges\": 40_000_000, \"edges_per_node\": 4}",
            "    if not isinstance(value, dict) or value.get(\"engine\") != engine \\",
            "            or value.get(\"phase\") != \"load\" or value.get(\"phases\") != \"all\" \\",
            "            or value.get(\"batch\") != 10_000 or value.get(\"verified\") != {",
            "                \"nodes\": 10_000_000, \"edges\": 40_000_000}:",
            "        raise PackageError(\"R16 reload identity or verified counts are not frozen\")",
            "    spec = value.get(\"spec\")",
            "    if engine == \"grax\":",
            "        expected = {\"engine\", \"phase\", \"node_mode\", \"phases\", \"edge_mode\", \"spec\",",
            "                    \"batch\", \"edge_batch\", \"write_caps\", \"memory\", \"node_secs\",",
            "                    \"index_secs\", \"edge_secs\", \"id_recovery_secs\", \"total_secs\",",
            "                    \"node_rate_per_sec\", \"edge_rate_per_sec\", \"stored_bytes_per_element\",",
            "                    \"verified\"}",
            "        aliased = {name for pair in RESULT_FIELD_ALIASES for name in pair}",
            "        if not expected <= set(value) <= expected | aliased:",
            "            raise PackageError(\"R16 Grax reload mode, caps, or Spec::FULL shape is not exact\")",
            "        resolved = {canonical: resolve_alias(value, canonical, legacy, \"R16 Grax reload\")",
            "                    for canonical, legacy in RESULT_FIELD_ALIASES}",
            "        memory = value[\"memory\"]",
            "        if not isinstance(memory, dict) or memory.get(\"ceiling_mib\") != 11_264 \\",
            "                or not set(memory) - {\"ceiling_mib\"} \\",
            "                or not set(memory) - {\"ceiling_mib\"} <= set(MEMORY_CACHE_ALIAS) \\",
            "                or resolve_alias(memory, *MEMORY_CACHE_ALIAS, \"R16 Grax reload memory\") != 4_096:",
            "            raise PackageError(\"R16 Grax reload mode, caps, or Spec::FULL shape is not exact\")",
            "        if value[\"node_mode\"] != \"batch\" \\",
            "                or value[\"edge_mode\"] != \"ingest-batch (no query-language path exists)\" \\",
            "                or value[\"edge_batch\"] != 10_000 \\",
            "                or value[\"write_caps\"] != {\"max_mutations\": 16_000_000,",
            "                                           \"max_write_mib\": 2_048} \\",
            "                or spec != {**frozen_spec, \"seed\": \"0x5eed123456789abc\"}:",
            "            raise PackageError(\"R16 Grax reload mode, caps, or Spec::FULL shape is not exact\")",
            "        positive = (\"node_secs\", \"index_secs\", \"edge_secs\", \"total_secs\",",
            "                    \"node_rate_per_sec\", \"edge_rate_per_sec\", \"stored_bytes_per_element\")",
            "        if any(not finite_number(value[name]) for name in positive) \\",
            "                or any(not finite_number(fact) for fact in resolved.values()) \\",
            "                or not finite_number(value[\"id_recovery_secs\"], positive=False):",
            "            raise PackageError(\"R16 Grax reload measurements are invalid\")",
            "    else:",
            "        expected = {\"engine\", \"phase\", \"node_mode\", \"edge_mode\", \"phases\", \"spec\",",
            "                    \"batch\", \"node_secs\", \"index_secs\", \"edge_secs\", \"total_secs\",",
            "                    \"node_rate_per_sec\", \"edge_rate_per_sec\", \"store_bytes\", \"tx_log_bytes\",",
            "                    \"verified\"}",
            "        if set(value) != expected or value[\"node_mode\"] != \"unwind\" \\",
            "                or value[\"edge_mode\"] != \"unwind-key\" or spec != frozen_spec:",
            "            raise PackageError(\"R16 Neo4j reload mode or frozen dataset shape is not exact\")",
            "        positive = (\"node_secs\", \"index_secs\", \"edge_secs\", \"total_secs\",",
            "                    \"node_rate_per_sec\", \"edge_rate_per_sec\", \"store_bytes\")",
            "        if any(not finite_number(value[name]) for name in positive) \\",
            "                or not finite_number(value[\"tx_log_bytes\"], positive=False):",
            "            raise PackageError(\"R16 Neo4j reload measurements are invalid\")",
        ],
    );
    assert_block(
        "bench/py/assemble_report_artifact.py",
        tracked_source(tracked, "bench/py/assemble_report_artifact.py"),
        &[
            "def _result_field(document: object, filename: str, field: str) -> object:",
            "    \"\"\"The field under its canonical name, its legacy name, or both with the identical value.\"\"\"",
            "    names = (field, L2_FIELD_ALIASES[field]) if field in L2_FIELD_ALIASES else (field,)",
            "    if not isinstance(document, dict) or not any(name in document for name in names):",
            "        raise AssemblyError(f\"{filename} lacks registered field {field}\")",
            "    present = [document[name] for name in names if name in document]",
            "    # Type identity too: 1 == 1.0 == True in Python.",
            "    if len(present) == 2 and (type(present[0]) is not type(present[1])",
            "                              or present[0] != present[1]):",
            "        raise AssemblyError(f\"{filename} {field} and {names[1]} disagree\")",
            "    return present[0]",
        ],
    );
    assert_block(
        "bench/py/assemble_report_artifact.py",
        tracked_source(tracked, "bench/py/assemble_report_artifact.py"),
        &[
            "def supplemental_facts(results_dir: Path) -> list[dict[str, object]]:",
            "    \"\"\"Copy the closed supplemental fields; never carry arbitrary source prose into the report.\"\"\"",
            "    documents = {}",
            "    values = {}",
            "    for fact_id, (filename, field) in SUPPLEMENTAL_SOURCES.items():",
            "        path = results_dir / filename",
            "        template = SUPPLEMENTAL_FACTS[fact_id]",
            "        if not path.is_file() and template[\"nullable\"]:",
            "            values[fact_id] = None",
            "            continue",
            "        if filename not in documents:",
            "            documents[filename] = _bounded_document(path, filename)",
            "        values[fact_id] = _result_field(documents[filename], filename, field)",
            "    parity = _bounded_document(results_dir / \"parity.json\", \"parity.json\")",
            "    if not isinstance(parity, dict) or set(parity) != {\"checks\", \"failures\"} \\",
            "            or type(parity[\"checks\"]) is not int or not isinstance(parity[\"failures\"], list):",
            "        raise AssemblyError(\"parity result is malformed\")",
            "    values[\"parity.checks\"] = parity[\"checks\"]",
            "    values[\"parity.failures\"] = len(parity[\"failures\"])",
            "    return [{\"fact_id\": fact_id, \"value\": values[fact_id]}",
            "            for fact_id in sorted(SUPPLEMENTAL_FACTS)]",
        ],
    );
    assert_block(
        "bench/py/report_artifact.py",
        tracked_source(tracked, "bench/py/report_artifact.py"),
        &[
            "def validate_supplemental(entries):",
            "    \"\"\"Validate R22 facts that are intentionally outside R28's measurement tuple.\"\"\"",
            "    if not isinstance(entries, list) or not len(SUPPLEMENTAL_FACTS) <= len(entries) \\",
            "            <= len(SUPPLEMENTAL_FACTS) + len(LEGACY_SUPPLEMENTAL_FACTS):",
            "        raise ArtifactError(\"supplemental inventory is not the complete registered set\")",
            "    supplied = {}",
            "    seen = set()",
            "    for entry in entries:",
            "        if not isinstance(entry, dict):",
            "            raise ArtifactError(\"supplemental fact fields are not exact\")",
            "        raw_fields = {\"fact_id\", \"value\"}",
            "        canonical_fields = raw_fields | {",
            "            \"section\", \"label\", \"unit\", \"note\", \"value_kind\", \"nullable\", \"render_template\",",
            "        }",
            "        if set(entry) not in (raw_fields, canonical_fields):",
            "            raise ArtifactError(\"supplemental fact fields are not exact\")",
            "        fact_id = entry[\"fact_id\"]",
            "        if fact_id in LEGACY_SUPPLEMENTAL_FACTS:",
            "            canonical_id, presentation = LEGACY_SUPPLEMENTAL_FACTS[fact_id]",
            "            template = {**SUPPLEMENTAL_FACTS[canonical_id], **presentation}",
            "        elif fact_id in SUPPLEMENTAL_FACTS:",
            "            canonical_id, template = fact_id, SUPPLEMENTAL_FACTS[fact_id]",
            "        else:",
            "            raise ArtifactError(\"supplemental fact identity is not registered\")",
            "        if fact_id in seen:",
            "            raise ArtifactError(\"duplicate supplemental fact identity\")",
            "        seen.add(fact_id)",
            "        if set(entry) == canonical_fields \\",
            "                and any(entry[field] != expected for field, expected in template.items()):",
            "            raise ArtifactError(\"supplemental presentation metadata differs from its registry\")",
            "        value = entry[\"value\"]",
            "        if value is None:",
            "            if not template[\"nullable\"]:",
            "                raise ArtifactError(\"required supplemental fact value is null\")",
            "        elif template[\"value_kind\"] == \"integer\":",
            "            if type(value) is not int or value < 0:",
            "                raise ArtifactError(\"supplemental fact value is not a non-negative integer\")",
            "        elif type(value) not in (int, float) or not math.isfinite(value) or value < 0:",
            "            raise ArtifactError(\"supplemental fact value is not a non-negative finite number\")",
            "        if canonical_id in supplied:",
            "            # Type identity too: 1 == 1.0 == True in Python.",
            "            if type(supplied[canonical_id]) is not type(value) or supplied[canonical_id] != value:",
            "                raise ArtifactError(\"legacy and canonical supplemental facts disagree\")",
            "            continue",
            "        supplied[canonical_id] = value",
            "    if set(supplied) != set(SUPPLEMENTAL_FACTS):",
            "        raise ArtifactError(\"supplemental fact registry coverage is incomplete\")",
            "    return [",
            "        {\"fact_id\": fact_id, \"value\": supplied[fact_id], **SUPPLEMENTAL_FACTS[fact_id]}",
            "        for fact_id in sorted(SUPPLEMENTAL_FACTS)",
            "    ]",
        ],
    );
    assert_block(
        "crates/grax-server/benches/phase5_protocol/metadata.rs",
        tracked_source(tracked, "crates/grax-server/benches/phase5_protocol/metadata.rs"),
        &[
            "#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]",
            "#[serde(deny_unknown_fields)]",
            "pub(crate) struct ReproducibilityMetadata {",
            "    pub(crate) seed: u64,",
            "    pub(crate) dataset_node_count: usize,",
            "    pub(crate) dataset_edge_count: usize,",
            "    /// Reads the governed one-release legacy key too (Phase R Slice 8k, RD-014); removal is gated by",
            "    /// the naming checker's `SLICE8_COMPAT_FIRST_RELEASE` trigger.",
            "    #[serde(alias = \"redb_cache_bytes\")]",
            "    pub(crate) store_cache_bytes: usize,",
        ],
    );
    assert_block(
        "xtask/src/perf_gate/evidence.rs",
        tracked_source(tracked, "xtask/src/perf_gate/evidence.rs"),
        &[
            "#[serde(deny_unknown_fields)]",
            "pub struct ReproducibilityMetadata {",
            "    pub seed: u64,",
            "    pub dataset_node_count: usize,",
            "    pub dataset_edge_count: usize,",
            "    /// Reads the governed one-release legacy key too (Phase R Slice 8k, RD-014); removal is gated by",
            "    /// the naming checker's `SLICE8_COMPAT_FIRST_RELEASE` trigger.",
            "    #[serde(alias = \"redb_cache_bytes\")]",
            "    pub store_cache_bytes: usize,",
        ],
    );
    assert_block(
        "xtask/src/perf_gate/evidence.rs",
        tracked_source(tracked, "xtask/src/perf_gate/evidence.rs"),
        &[
            "pub fn decode_bundle(json: &str) -> Result<Vec<Observation>, serde_json::Error> {",
            "    serde_json::from_str(json)",
            "}",
        ],
    );
    for (statement, binds) in [
        ("validate_reload = wrap(validate_reload)", true),
        ("helper, validate_reload = pair", true),
        ("from wrappers import (helper, validate_reload)", true),
        ("import wrappers as validate_reload", true),
        ("validate_reload: object = wrap", true),
        ("validate_reload += 1", true),
        ("for validate_reload in handlers: pass", true),
        ("result = validate_reload(value, \"grax\")", false),
        ("if validate_reload == other: pass", false),
        ("check(engine=validate_reload)", false),
        ("def validate_reload(value, engine):", false),
    ] {
        assert_eq!(
            slice8_python_statement_binds(statement, "validate_reload"),
            binds,
            "`{statement}` binding analysis"
        );
    }
    let decorated =
        slice8_python_statements("@wrap\ndef validate_reload(value, engine):\n    pass");
    assert!(decorated[0].0.starts_with('@') && decorated[1].0.starts_with("def validate_reload("));
    // Each pinned Python function is its file's only definition, undecorated and never rebound, so
    // a later definition or a wrapper cannot replace or preprocess the pinned body at call time.

    for (path, function) in [
        ("bench/py/r16_package.py", "resolve_alias"),
        ("bench/py/r16_package.py", "validate_reload"),
        ("bench/py/assemble_report_artifact.py", "_result_field"),
        ("bench/py/assemble_report_artifact.py", "supplemental_facts"),
        ("bench/py/report_artifact.py", "validate_supplemental"),
    ] {
        let statements = slice8_python_statements(tracked_source(tracked, path));
        let definitions = statements
            .iter()
            .filter(|(statement, _)| {
                statement.starts_with(&format!("def {function}("))
                    || statement.starts_with(&format!("async def {function}("))
            })
            .count();
        let decorated = statements.windows(2).any(|pair| {
            pair[0].0.starts_with('@')
                && (pair[1].0.starts_with(&format!("def {function}("))
                    || pair[1].0.starts_with(&format!("async def {function}(")))
        });
        let rebindings = statements
            .iter()
            .filter(|(statement, _)| slice8_python_statement_binds(statement, function))
            .count();
        assert!(!decorated, "{path}: `{function}` must not be decorated");
        assert_eq!(
            (definitions, rebindings),
            (1, 0),
            "{path}: `{function}` must have exactly one definition and no rebinding"
        );
    }
    for path in [
        "crates/grax-server/benches/phase5_protocol/metadata.rs",
        "xtask/src/perf_gate/evidence.rs",
    ] {
        assert!(
            !tracked_source(tracked, path).contains("Deserialize<'de> for ReproducibilityMetadata"),
            "{path} must keep the derived deserializer"
        );
    }
}

/// Phase R Slice 8k-C1: terminal Slice 8 closure beyond the lexical inventory, which already
/// classifies every live engine spelling. (a) No bare-`pub` product surface or product-crate Cargo
/// feature carries an engine name. (b) No live file outside the exact Phase 0 admission schema
/// names a producing engine. (c) The governed compatibility rows are exactly the union of the Slice
/// 8j and 8k sets. Every check is proven able to fire by a synthetic fixture, and the removal
/// trigger is checked against the real workspace version.
fn assert_slice8k_terminal_closure(tracked: &[(String, String)]) {
    // The selected implementation is a crate-private module, so its ordinary items are unreachable
    // from outside the crate. Two item kinds escape that privacy and are still read there: exported
    // macros (hoisted to the crate root) and impls whose self type is not one of the module's own
    // crate-private types. The only exempt impl on an external engine type is the reviewed
    // `PointRead for redb::WriteTransaction`, whose trait is crate-private.
    let kv_source = tracked_source(tracked, "crates/grax-storage/src/kv/mod.rs");
    assert_eq!(kv_source.matches("pub(crate) mod redb;").count(), 1);
    assert!(!kv_source.contains("pub mod redb") && !kv_source.contains("pub use redb"));
    assert_eq!(
        tracked_source(tracked, "crates/grax-storage/src/kv/point.rs")
            .matches("pub(crate) trait PointRead {")
            .count(),
        1,
        "the exempted engine-type impl implements a crate-private trait"
    );
    let kv_redb_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/kv/redb");
    let engine_crate = redb_local_key_for("grax-storage");
    let mut kv_redb_types = std::collections::BTreeSet::new();
    for (crate_name, entries) in product_crate_entry_files() {
        if crate_name != "grax-storage" {
            continue;
        }
        for entry in &entries {
            walk_product_module_graph(entry, &mut |file, _cfg_test, item| {
                if file.starts_with(&kv_redb_dir) {
                    if let syn::Item::Struct(syn::ItemStruct { ident, .. })
                    | syn::Item::Enum(syn::ItemEnum { ident, .. })
                    | syn::Item::Union(syn::ItemUnion { ident, .. }) = item
                    {
                        kv_redb_types.insert(ident.to_string());
                    }
                }
            });
        }
    }
    let escapes_kv_redb = |item: &syn::Item| match item {
        syn::Item::Macro(item) => item
            .attrs
            .iter()
            .any(|attr| attr.path().is_ident("macro_export")),
        syn::Item::Impl(item) => match &*item.self_ty {
            syn::Type::Path(path) => {
                let segments = path
                    .path
                    .segments
                    .iter()
                    .map(|segment| segment.ident.to_string())
                    .collect::<Vec<_>>();
                let trait_name = item.trait_.as_ref().and_then(|(_, trait_path, _)| {
                    trait_path
                        .segments
                        .last()
                        .map(|segment| segment.ident.to_string())
                });
                if segments.first() == Some(&engine_crate) {
                    // The one reviewed impl of a crate-private trait on the external engine's type.
                    !(trait_name.as_deref() == Some("PointRead")
                        && segments == [engine_crate.as_str(), "WriteTransaction"])
                } else {
                    segments
                        .last()
                        .is_some_and(|last| !kv_redb_types.contains(last))
                }
            }
            _ => true,
        },
        _ => false,
    };
    // Names a kv/redb file binds to the external engine crate or its items: an impl on such a name
    // targets the engine's type under a neutral spelling, so it is reported directly.
    // One set for the whole module tree: a `pub(super)` alias or import in one file is reachable
    // from its siblings, so an impl in any kv/redb file is checked against every engine name.
    let mut bindings = Vec::new();
    let mut extern_renames = Vec::new();
    let mut aliases = Vec::new();
    for (crate_name, entries) in product_crate_entry_files() {
        if crate_name != "grax-storage" {
            continue;
        }
        for entry in &entries {
            walk_product_module_graph(entry, &mut |file, cfg_test, item| {
                if cfg_test || !file.starts_with(&kv_redb_dir) {
                    return;
                }
                match item {
                    syn::Item::Use(item) => {
                        slice8_flatten_use(&item.tree, &mut Vec::new(), &mut bindings)
                    }
                    syn::Item::ExternCrate(item) => {
                        if let Some((_, rename)) = &item.rename {
                            extern_renames.push((item.ident.to_string(), rename.to_string()));
                        }
                    }
                    syn::Item::Type(alias) => {
                        let mut rhs = Slice8Tokens::default();
                        syn::visit::Visit::visit_type(&mut rhs, &alias.ty);
                        aliases.push((alias.ident.to_string(), rhs.idents));
                    }
                    _ => {}
                }
            });
        }
    }
    let engine_names =
        slice8_resolve_engine_names(&bindings, &extern_renames, &aliases, &engine_crate);
    let mut public_offenders = Vec::new();
    for (_crate_name, entries) in product_crate_entry_files() {
        for entry in &entries {
            walk_product_module_graph(entry, &mut |file, cfg_test, item| {
                if !cfg_test && file.starts_with(&kv_redb_dir) {
                    if let Some(name) = slice8_impl_on_engine_alias(item, &engine_names) {
                        public_offenders.push(format!("{}: impl on {name}", file.display()));
                    }
                }
                if !cfg_test && !file.starts_with(&kv_redb_dir) {
                    for name in slice8_public_surface_engine_names(item) {
                        public_offenders.push(format!("{}: {name}", file.display()));
                    }
                } else if !cfg_test && escapes_kv_redb(item) {
                    for name in slice8_escaping_engine_names(item, &engine_names) {
                        public_offenders.push(format!("{}: {name}", file.display()));
                    }
                }
            });
        }
    }
    public_offenders.extend(slice8_engine_named_features(
        &cargo_metadata_packages(),
        &product_packages(),
    ));
    assert!(
        public_offenders.is_empty(),
        "a public product surface names the engine: {public_offenders:?}"
    );
    for fixture in [
        "pub use crate::store::RedbStore as Store;",
        "pub use crate::redb::*;",
        "pub fn open(handle: RedbHandle) {}",
        "pub struct Snapshot { pub redb_view: u8 }",
        "pub enum Backend { Redb }",
        "pub trait Open { fn open(&self) -> RedbHandle; }",
        "pub struct Db; impl Db { pub fn open_redb(&self) {} }",
        "pub enum Handle { Open { redb_handle: u8 } }",
        "pub union Raw { pub redb_word: u64 }",
        "pub trait Store: RedbBackend {}",
        "pub trait Store { type Backend: RedbBackend; }",
        "pub struct Db; impl Db { pub const REDB_PAGE: usize = 4096; }",
        "#[macro_export] macro_rules! open_redb { () => {}; }",
        "extern \"C\" { pub fn redb_open(); }",
        "pub type Store<B = RedbBackend> = B;",
        "pub extern crate backend as redb_backend;",
        "pub struct Db; impl Db { pub type Backend = RedbBackend; }",
        "impl Store for Database { type Backend = redb::Database; }",
        "#[macro_export] macro_rules! open { () => { $crate::redb::open() }; }",
        "pub struct Store<B>(B); impl Store<redb::Database> { pub fn open() {} }",
    ] {
        let parsed = syn::parse_file(fixture).unwrap();
        assert!(
            parsed
                .items
                .iter()
                .any(|item| !slice8_public_surface_engine_names(item).is_empty()),
            "the public-surface check must fire on `{fixture}`"
        );
    }
    for (engine, source, expected) in [
        (
            "redb",
            "use redb::Database as RawDatabase;\npub trait Open {}\nimpl Open for RawDatabase {}",
            "RawDatabase",
        ),
        (
            "redb",
            "use redb as raw;\nimpl crate::Open for raw::Database {}",
            "raw::Database",
        ),
        (
            "redb",
            "use redb::{self as raw};\nimpl crate::Open for raw::Database {}",
            "raw::Database",
        ),
        (
            "engine_renamed",
            "use engine_renamed::Database as D;\nimpl crate::Open for D {}",
            "D",
        ),
    ] {
        let parsed = syn::parse_file(source).unwrap();
        let mut engine_names = std::collections::BTreeSet::new();
        for item in &parsed.items {
            if let syn::Item::Use(item) = item {
                slice8_engine_use_names(&item.tree, engine, false, &mut engine_names);
            }
        }
        assert_eq!(
            parsed
                .items
                .iter()
                .filter_map(|item| slice8_impl_on_engine_alias(item, &engine_names))
                .collect::<Vec<_>>(),
            [expected],
            "an impl on an engine type under a neutral name must be detected: {source}"
        );
    }
    // The resolver and the escaping-surface check together: an escaping item may not name the
    // engine through an import, a chained neutral re-import, an `extern crate` rename, or a
    // reference self type.
    for (source, escaping, alias_impl) in [
        (
            "use redb::ReadableDatabase;\nimpl crate::Database { pub fn leak<T: ReadableDatabase>(&self, _: T) {} }",
            true,
            false,
        ),
        (
            "use redb::ReadableDatabase as A;\nuse self::A as B;\nimpl crate::Database { pub fn leak<T: B>(&self, _: T) {} }",
            true,
            false,
        ),
        (
            "use redb::Database as R;\nimpl crate::Open for &R {}",
            true,
            true,
        ),
        (
            "extern crate redb as raw;\nimpl crate::Open for raw::Database {}",
            true,
            true,
        ),
        (
            "use crate::kv::point::PointRead;\nimpl crate::Database { pub fn open(&self) -> u8 { 0 } }",
            false,
            false,
        ),
    ] {
        let parsed = syn::parse_file(source).unwrap();
        let mut bindings = Vec::new();
        let mut extern_renames = Vec::new();
        for item in &parsed.items {
            match item {
                syn::Item::Use(item) => slice8_flatten_use(&item.tree, &mut Vec::new(), &mut bindings),
                syn::Item::ExternCrate(item) => {
                    if let Some((_, rename)) = &item.rename {
                        extern_renames.push((item.ident.to_string(), rename.to_string()));
                    }
                }
                _ => {}
            }
        }
        let names = slice8_resolve_engine_names(&bindings, &extern_renames, &[], "redb");
        let found_escaping = parsed
            .items
            .iter()
            .any(|item| !slice8_escaping_engine_names(item, &names).is_empty());
        let found_alias_impl = parsed
            .items
            .iter()
            .any(|item| slice8_impl_on_engine_alias(item, &names).is_some());
        assert_eq!(
            (found_escaping, found_alias_impl),
            (escaping, alias_impl),
            "engine-name resolution over `{source}`"
        );
    }
    // Two modules: a sibling's `pub(super)` engine alias, consumed by a qualified impl elsewhere.
    let definitions = syn::parse_file("pub(super) type RawDatabase = redb::Database;").unwrap();
    let parent = syn::parse_file("impl crate::Open for definitions::RawDatabase {}").unwrap();
    let mut cross_module_names = std::collections::BTreeSet::new();
    let cross_module_aliases = definitions
        .items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Type(alias) => {
                let mut rhs = Slice8Tokens::default();
                syn::visit::Visit::visit_type(&mut rhs, &alias.ty);
                Some((alias.ident.to_string(), rhs.idents))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    slice8_engine_type_aliases(&cross_module_aliases, "redb", &mut cross_module_names);
    assert_eq!(
        parent
            .items
            .iter()
            .filter_map(|item| slice8_impl_on_engine_alias(item, &cross_module_names))
            .collect::<Vec<_>>(),
        ["definitions::RawDatabase"],
        "a sibling module's engine alias must be detected on a qualified impl"
    );
    for (source, expected) in [
        ("type Raw = redb::Database;", vec!["Raw"]),
        ("type Raw<'a> = &'a redb::Database;", vec!["Raw"]),
        ("type Boxed = Box<redb::Database>;", vec!["Boxed"]),
        ("type Pair = (u8, redb::Database);", vec!["Pair"]),
        (
            "type Inner = redb::Database;\ntype Outer = Vec<Inner>;",
            vec!["Inner", "Outer"],
        ),
        ("type Neutral = Box<u8>;", vec![]),
    ] {
        let parsed = syn::parse_file(source).unwrap();
        let aliases = parsed
            .items
            .iter()
            .filter_map(|item| match item {
                syn::Item::Type(alias) => {
                    let mut rhs = Slice8Tokens::default();
                    syn::visit::Visit::visit_type(&mut rhs, &alias.ty);
                    Some((alias.ident.to_string(), rhs.idents))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let mut engine_names = std::collections::BTreeSet::new();
        slice8_engine_type_aliases(&aliases, "redb", &mut engine_names);
        assert_eq!(
            engine_names.into_iter().collect::<Vec<_>>(),
            expected,
            "engine type aliases in `{source}`"
        );
    }
    let private = syn::parse_file(
        "pub(crate) struct RedbStore; struct RedbInner; \
         /// Backed by redb.\npub struct Store { inner: RedbInner }",
    )
    .unwrap();
    assert!(private
        .items
        .iter()
        .all(|item| slice8_public_surface_engine_names(item).is_empty()));
    let literal_only = syn::parse_file(
        "#[macro_export] macro_rules! open { () => { panic!(\"no redb here\", r#\"Redb\"#) }; }",
    )
    .unwrap();
    assert!(
        literal_only
            .items
            .iter()
            .all(|item| slice8_public_surface_engine_names(item).is_empty()),
        "string literals inside an exported macro are not identifiers"
    );
    assert!(slice8_names_engine("redb-backend") && !slice8_names_engine("fault-injection"));

    let identity_hits = slice8_engine_identity_hits(
        tracked
            .iter()
            .map(|(path, text)| (path.as_str(), text.as_str())),
    );
    assert!(
        identity_hits.is_empty(),
        "a live surface names a producing engine: {identity_hits:?}"
    );
    for (path, text) in [
        (
            "crates/grax-server/src/health.rs",
            "let storage_engine = \"x\";",
        ),
        (
            "bench/graxbench/src/bin/grax-load.rs",
            "\"storage.grax.engine\": engine,",
        ),
    ] {
        assert!(
            !slice8_engine_identity_hits([(path, text)]).is_empty(),
            "the engine-identity check must fire on {path}"
        );
    }

    let mut expected_compat = std::collections::BTreeMap::new();
    for (path, _, spelling) in SLICE8J_GOVERNED_COMPAT_CASES
        .iter()
        .chain(SLICE8K_GOVERNED_COMPAT_CASES.iter())
    {
        *expected_compat.entry((*path, *spelling)).or_insert(0) += 1;
    }
    let derived_compat = derive_slice8_naming_inventory(tracked)
        .into_iter()
        .filter(|((_, _, class), _)| class == "governed-schema-compat")
        .map(|((path, spelling, _), count)| ((path, spelling), count))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        derived_compat
            .iter()
            .map(|((path, spelling), count)| ((path.as_str(), spelling.as_str()), *count))
            .collect::<std::collections::BTreeMap<_, _>>(),
        expected_compat,
        "the governed compatibility rows are exactly the Slice 8j and 8k sets"
    );
    for (path, line, spelling) in SLICE8K_GOVERNED_COMPAT_CASES {
        assert_eq!(
            tracked_source(tracked, path)
                .lines()
                .filter(|candidate| candidate.trim() == line)
                .count(),
            1,
            "{path}: exact compatibility line `{line}`"
        );
        assert_eq!(
            classify_slice8_redb_occurrence(path, line, spelling),
            "governed-schema-compat"
        );
    }
    for (path, line, spelling) in [
        (
            "crates/grax/src/config.rs",
            "pub redb_cache_bytes: usize,",
            "redb_cache_bytes",
        ),
        (
            "crates/grax-server/src/health.rs",
            "\"redb_cache_bytes\": cache,",
            "redb_cache_bytes",
        ),
        (
            "crates/grax-wire/src/lib.rs",
            "pub redb_cache_bytes: u64,",
            "redb_cache_bytes",
        ),
        (
            "xtask/src/perf_gate/evidence.rs",
            "let redb_cache_bytes = 1;",
            "redb_cache_bytes",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "#[serde(alias = \"redb_cache_bytes\")]",
            "redb_cache_bytes",
        ),
        (
            "crates/grax-storage/src/kv/redb/mod.rs",
            "let redb_cache_bytes = 1;",
            "redb_cache_bytes",
        ),
        (
            "crates/grax-storage/Cargo.toml",
            "redb_cache_bytes = 1",
            "redb_cache_bytes",
        ),
        (
            "xtask/src/perf_gate/witness_metadata.rs",
            "let raw_redb_cache_bytes = 1;",
            "raw_redb_cache_bytes",
        ),
    ] {
        assert!(
            std::panic::catch_unwind(|| classify_slice8_redb_occurrence(path, line, spelling))
                .is_err(),
            "a new live `{spelling}` in {path} must fail closed"
        );
    }

    let mechanisms = slice8_compat_mechanisms(
        tracked
            .iter()
            .map(|(path, text)| (path.as_str(), text.as_str())),
    );
    let mut expected_mechanisms = SLICE8_GOVERNED_COMPAT_MECHANISMS
        .iter()
        .chain(SLICE8_UNRELATED_ALIAS_TABLES.iter())
        .chain(SLICE8_REVIEWED_SERDE_DECODERS.iter())
        .map(|mechanism| (*mechanism).to_owned())
        .collect::<Vec<_>>();
    expected_mechanisms.sort();
    assert_eq!(
        mechanisms, expected_mechanisms,
        "the live compatibility mechanisms are exactly the governed set, the unrelated table, and \
         the reviewed pre-existing decoders"
    );
    for (path, text) in [
        (
            "crates/grax-server/benches/phase5_protocol/metadata.rs",
            "struct M {\n    #[serde(alias = \"cache_bytes\")]\n    store_cache_bytes: usize,\n}",
        ),
        (
            "crates/grax/src/config.rs",
            "struct C {\n    #[serde(rename = \"cache\", alias = \"cache_size\")]\n    cache: usize,\n}",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "#[derive(Deserialize)]\n#[serde(untagged)]\nenum Cache { Now(u64), Then { size: u64 } }",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "impl<'de> Deserialize<'de> for Cache { fn deserialize<D>(d: D) -> Result<Self, D::Error> { todo!() } }",
        ),
        (
            "crates/grax/src/config.rs",
            "struct C { #[serde(deserialize_with = \"either_name\")] cache: u64 }",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "#[cfg_attr(feature = \"compat\", serde(untagged))]\nenum Cache { Now(u64), Then(u64) }",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "#[cfg_attr(feature = \"serde\", serde(untagged))]\nenum Cache { Now(u64), Then(u64) }",
        ),
        (
            "xtask/src/perf_gate/codec_names.rs",
            "pub(crate) use serde::{Deserialize as Decode, Deserializer as De};",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "struct C { #[cfg_attr(feature = \"serde\", serde(default))] cache: u64 }",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "struct C { #[cfg_attr(all(unix, feature = \"serde\"), cfg_attr(test, serde(alias = \"cache_size\")))] cache: u64 }",
        ),

        (
            "xtask/src/perf_gate/new_reader.rs",
            "use serde::Deserialize as Decode;\nimpl<'de> Decode<'de> for Cache { fn deserialize<D>(d: D) -> Result<Self, D::Error> { todo!() } }",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "use serde::{de::Deserialize as Decode};\nimpl<'de> Decode<'de> for Cache {}",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "mod inner {\n    use serde::Deserialize as Decode;\n    impl<'de> Decode<'de> for Cache {}\n}",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "use serde as s;\nuse s::Deserialize as Decode;\nimpl<'de> Decode<'de> for Cache {}",
        ),
        (
            "crates/grax-wire/src/new_dto.rs",
            "struct Old { #[serde(default)] added_later: u64 }",
        ),
        ("bench/py/new_reader.py", "CACHE_ALIASES = {\"a\": \"b\"}"),
        ("bench/py/new_reader.py", "LEGACY_KEYS = (\"a\",)"),
        (
            "bench/py/new_reader.py",
            "L2_FIELD_ALIASES: dict[str, str] = {}",
        ),
        ("bench/py/new_reader.py", "def f():\n    L2_FIELD_ALIASES = {}"),
        ("bench/py/new_reader.py", "L2_FIELD_ALIASES[\"cache\"] = \"size\""),
        ("bench/py/new_reader.py", "L2_FIELD_ALIASES |= {\"cache\": \"size\"}"),
        ("bench/py/new_reader.py", "L2_FIELD_ALIASES.update(cache=\"size\")"),
        ("bench/py/new_reader.py", "x = 1; MEMORY_CACHE_ALIAS += (\"cache\",)"),
        (
            "bench/py/new_reader.py",
            "L2_FIELD_ALIASES[\n    \"store_cache_mib\"\n] = \"cache_size\"",
        ),
        (
            "bench/py/new_reader.py",
            "LEGACY_SUPPLEMENTAL_FACTS[\"a\"][\"b\"] = 1",
        ),
        (
            "crates/grax-server/benches/phase5_protocol/metadata.rs",
            "struct M {\n    #[cfg_attr(feature = \"compat\", serde(alias = \"cache_size\"))]\n    store_cache_bytes: usize,\n}",
        ),
    ] {
        assert!(
            !slice8_compat_mechanisms([(path, text)]).is_empty(),
            "the mechanism inventory must detect `{text}` in {path}"
        );
    }
    for read_only in [
        "if LEGACY_KEYS == 1:",
        "names = (field, L2_FIELD_ALIASES[field]) if field in L2_FIELD_ALIASES else (field,)",
        "for canonical, legacy in RESULT_FIELD_ALIASES:",
    ] {
        assert!(
            slice8_compat_mechanisms([("bench/py/x.py", read_only)]).is_empty(),
            "`{read_only}` only reads a table"
        );
    }
    let duplicate = "L2_FIELD_ALIASES = {}\nL2_FIELD_ALIASES = {}";
    assert_eq!(
        slice8_compat_mechanisms([("bench/py/x.py", duplicate)]).len(),
        2,
        "a redefinition keeps its multiplicity"
    );
    for package in cargo_metadata_packages() {
        for dependency in package["dependencies"].as_array().into_iter().flatten() {
            assert!(
                dependency["name"] != "serde" || dependency["rename"].is_null(),
                "{} renames serde, which the Deserialize-import resolution does not follow",
                package["name"]
            );
        }
    }
    let feature_fixture = serde_json::json!([
        {"name": "grax-storage", "features": {"redb-backend": [], "fault-injection": []}},
        {"name": "graxbench", "features": {"redb": []}},
    ]);
    assert_eq!(
        slice8_engine_named_features(feature_fixture.as_array().unwrap(), &["grax-storage"]),
        ["grax-storage feature redb-backend"]
    );
    assert_block(
        "bench/py/r16_package.py",
        tracked_source(tracked, "bench/py/r16_package.py"),
        &[
            "RESULT_FIELD_ALIASES = ((\"store_logical_bytes\", \"redb_stored_bytes\"),",
            "                        (\"store_physical_bytes\", \"store_file_bytes\"))",
            "MEMORY_CACHE_ALIAS = (\"store_cache_mib\", \"redb_cache_mib\")",
        ],
    );
    assert_block(
        "bench/py/assemble_report_artifact.py",
        tracked_source(tracked, "bench/py/assemble_report_artifact.py"),
        &[
            "L2_FIELD_ALIASES = {",
            "    \"store_logical_bytes\": \"redb_stored_bytes\",",
            "    \"store_physical_bytes\": \"store_file_bytes\",",
            "}",
        ],
    );
    assert_block(
        "bench/py/report_artifact.py",
        tracked_source(tracked, "bench/py/report_artifact.py"),
        &[
            "LEGACY_SUPPLEMENTAL_FACTS = {",
            "    \"storage.grax.file_bytes\": (\"storage.grax.physical_bytes\", {",
            "        \"label\": \"Grax on-disk file bytes\", \"note\": \"allocated file footprint\"}),",
            "    \"storage.grax.live_bytes\": (\"storage.grax.logical_bytes\", {",
            "        \"label\": \"Grax live bytes\", \"note\": \"live-data footprint\"}),",
            "}",
        ],
    );

    let checker = tracked_source(tracked, SLICE8_NAMING_CHECKER_PATH);
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8K_GOVERNED_COMPAT_CASES: [(&str, &str, &str); 4] = [",
            "    (",
            "        \"crates/grax-server/benches/phase5_protocol/metadata.rs\",",
            "        \"#[serde(alias = \\\"redb_cache_bytes\\\")]\",",
            "        \"redb_cache_bytes\",",
            "    ),",
            "    (",
            "        \"crates/grax-server/tests/phase5_protocol.rs\",",
            "        \"const LEGACY_CACHE_KEY: &str = \\\"redb_cache_bytes\\\";\",",
            "        \"redb_cache_bytes\",",
            "    ),",
            "    (",
            "        \"xtask/src/perf_gate/evidence.rs\",",
            "        \"#[serde(alias = \\\"redb_cache_bytes\\\")]\",",
            "        \"redb_cache_bytes\",",
            "    ),",
            "    (",
            "        \"xtask/src/perf_gate/evidence.rs\",",
            "        \"const LEGACY_CACHE_KEY: &str = \\\"redb_cache_bytes\\\";\",",
            "        \"redb_cache_bytes\",",
            "    ),",
            "];",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8J_GOVERNED_NON_REDB_ALIASES: [(&str, &str, usize); 4] = [",
            "    (",
            "        \"bench/py/assemble_report_artifact.py\",",
            "        \"store_file_bytes\",",
            "        1,",
            "    ),",
            "    (\"bench/py/r16_package.py\", \"store_file_bytes\", 1),",
            "    (\"bench/py/report_artifact.py\", \"storage.grax.file_bytes\", 1),",
            "    (\"bench/py/report_artifact.py\", \"storage.grax.live_bytes\", 1),",
            "];",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "/// The Slice 8 compatibility removal trigger for RD-014's one-release interval. It stays `None` until",
            "/// the first released Grax version that contains the Slice 8 canonical benchmark names, which is",
            "/// then recorded here; before the next release the complete governed compatibility inventory is",
            "/// removed together -- legacy emission, reader aliases, report-ID aliases, compatibility fixtures,",
            "/// and all four governed sets. Stated assumption: the workspace package version, which this",
            "/// crate inherits, is Grax's release identity.",
            "const SLICE8_COMPAT_FIRST_RELEASE: Option<&str> = None;",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "fn assert_slice8_compat_removal_trigger() {",
            "    let version = env!(\"CARGO_PKG_VERSION\");",
            "    let governed = [",
            "        SLICE8J_GOVERNED_COMPAT_CASES.len(),",
            "        SLICE8K_GOVERNED_COMPAT_CASES.len(),",
            "        SLICE8J_GOVERNED_NON_REDB_ALIASES.len(),",
            "        SLICE8_GOVERNED_COMPAT_MECHANISMS.len(),",
            "    ]",
            "    .iter()",
            "    .sum::<usize>();",
            "    if let Err(message) =",
            "        slice8_compat_trigger_decision(version, SLICE8_COMPAT_FIRST_RELEASE, governed)",
            "    {",
            "        panic!(\"{message}\");",
            "    }",
            "}",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "fn slice8_compat_trigger_decision(",
            "    version: &str,",
            "    first_release: Option<&str>,",
            "    governed: usize,",
            ") -> Result<(), String> {",
            "    match first_release {",
            "        None if version == \"0.1.0\" => Ok(()),",
            "        None => Err(format!(",
            "            \"a released version exists: record it as SLICE8_COMPAT_FIRST_RELEASE (version {version})\"",
            "        )),",
            "        Some(first_release) if version == first_release || governed == 0 => Ok(()),",
            "        Some(first_release) => Err(format!(",
            "            \"version {version} differs from the recorded first release {first_release}: remove the \\",
            "             complete governed compatibility inventory\"",
            "        )),",
            "    }",
            "}",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8_GOVERNED_COMPAT_MECHANISMS: [&str; 6] = [",
            "    \"bench/py/assemble_report_artifact.py: python table L2_FIELD_ALIASES\",",
            "    \"bench/py/r16_package.py: python table MEMORY_CACHE_ALIAS\",",
            "    \"bench/py/r16_package.py: python table RESULT_FIELD_ALIASES\",",
            "    \"bench/py/report_artifact.py: python table LEGACY_SUPPLEMENTAL_FACTS\",",
            "    \"crates/grax-server/benches/phase5_protocol/metadata.rs: serde alias \\\"redb_cache_bytes\\\"\",",
            "    \"xtask/src/perf_gate/evidence.rs: serde alias \\\"redb_cache_bytes\\\"\",",
            "];",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8_UNRELATED_ALIAS_TABLES: [&str; 1] =",
            "    [\"bench/py/r16_package.py: python table SOURCE_ALIASES\"];",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8_REVIEWED_SERDE_DECODERS: [&str; 32] = [",
            "    \"bench/graxbench/tests/phase6b_diff.rs: serde flatten\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for BorrowedKey\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for BytesLen\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeBool\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeF64\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeI64\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for EdgeExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for LabelsExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ListExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for NodeExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for PropsExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for StrLen\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ValueExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ValueMapExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for VariantIdx\",",
            "    \"crates/grax-wire/src/cell.rs: hand-written Deserialize for RawJson\",",
            "    \"crates/grax-wire/src/cell.rs: hand-written Deserialize for WireCell\",",
            "    \"crates/grax-wire/src/codec.rs: serde default\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityAdvertisement\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityId\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityMetadata\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireControlMetadata\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireNdjsonRecord\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireQueryHandle\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireResponseBody\",",
            "    \"crates/grax-wire/src/dto.rs: serde default\",",
            "    \"crates/grax-wire/src/dto.rs: serde default\",",
            "    \"crates/grax-wire/src/plan.rs: hand-written Deserialize for WirePlanDocument\",",
            "    \"crates/grax-wire/src/plan.rs: serde deserialize_with\",",
            "    \"crates/grax-wire/src/value.rs: hand-written Deserialize for WireValue\",",
            "    \"xtask/src/coverage_qualifier/artifact.rs: serde default\",",
            "    \"xtask/src/coverage_qualifier/artifact.rs: serde default\",",
            "];",
        ],
    );
    assert_slice8k_governed_ingress_pins(tracked);
    assert_slice8_compat_removal_trigger();
}

/// M9-5: the README's engine occurrences classify by exact line only -- the two pinned lines
/// are the live README's only lines carrying the spelling, and any other wording stays `8h`.
#[test]
fn readme_engine_occurrences_classify_by_exact_line_only() {
    let spelling = "redb";
    for line in README_SELECTED_ENGINE_LINES {
        assert_eq!(
            classify_slice8_redb_occurrence("README.md", line, spelling),
            "selected-implementation"
        );
    }
    let changed = README_SELECTED_ENGINE_LINES[0].replacen("runs on", "now runs on", 1);
    assert_ne!(changed, README_SELECTED_ENGINE_LINES[0]);
    for line in [changed, format!("Grax keeps its data in {spelling}.")] {
        assert_eq!(
            classify_slice8_redb_occurrence("README.md", &line, spelling),
            "8h"
        );
    }
    let workspace = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .unwrap();
    let readme = std::fs::read_to_string(workspace.join("README.md")).unwrap();
    let live = readme
        .lines()
        .map(str::trim)
        .filter(|line| line.to_ascii_lowercase().contains(spelling))
        .collect::<Vec<_>>();
    assert_eq!(live, README_SELECTED_ENGINE_LINES);
}

/// M9-7: the removal trigger's decision over the branches the live tree cannot reach -- a moved
/// version with no recorded release, and a version past a recorded release with governed sets left.
#[test]
fn slice8_compat_trigger_decision_rejects_each_unreached_branch() {
    assert_eq!(slice8_compat_trigger_decision("0.1.0", None, 13), Ok(()));
    for moved in ["0.0.0", "0.1.1", "0.2.0", "1.0.0"] {
        let error = slice8_compat_trigger_decision(moved, None, 13).unwrap_err();
        assert!(
            error.contains("record it as SLICE8_COMPAT_FIRST_RELEASE"),
            "{error}"
        );
    }
    assert_eq!(
        slice8_compat_trigger_decision("0.1.0", Some("0.1.0"), 13),
        Ok(())
    );
    let error = slice8_compat_trigger_decision("0.2.0", Some("0.1.0"), 1).unwrap_err();
    assert!(
        error.contains("differs from the recorded first release"),
        "{error}"
    );
    assert_eq!(
        slice8_compat_trigger_decision("0.2.0", Some("0.1.0"), 0),
        Ok(())
    );
}

/// Phase R Slice 8a: the owning catalog rename and initial cumulative residual-name inventory are
/// one executable boundary. The removed spelling is constructed from two literals so this checker
/// cannot satisfy its own search. Every live occurrence is derived from the tracked workspace,
/// exclusively classified, and compared to the reviewed exact multiset artifact.
#[test]
fn slice8_catalog_name_is_closed_and_residual_families_have_one_owner() {
    let tracked = tracked_workspace_text();
    let removed_catalog = ["Redb", "Catalog"].concat();
    let live_removed = tracked
        .iter()
        .filter(|(path, _)| {
            !path.starts_with("plan/")
                && !matches!(
                    path.as_str(),
                    SLICE8_NAMING_CHECKER_PATH
                        | SLICE8_NAMING_INVENTORY_PATH
                        | "bench/claim-surface-audit.json"
                        | "bench/claim-surface-decisions.json"
                        | "bench/claim-surface-inventory.json"
                )
        })
        .filter(|(_, text)| text.contains(&removed_catalog))
        .map(|(path, _)| path.as_str())
        .collect::<Vec<_>>();
    assert!(
        live_removed.is_empty(),
        "the removed catalog product spelling survives outside classified planning/history: \
         {live_removed:?}"
    );

    let catalog_source = include_str!("../src/catalog.rs");
    assert!(catalog_source.contains("pub struct StoreCatalog<'a, 't>"));
    let lib_source = include_str!("../src/lib.rs");
    assert!(lib_source.contains("RefCatalog, StoreCatalog"));

    let removed_graph_stats = ["Redb", "GraphStats"].concat();
    let live_removed_graph_stats = tracked
        .iter()
        .filter(|(path, _)| {
            !path.starts_with("plan/")
                && !matches!(
                    path.as_str(),
                    SLICE8_NAMING_CHECKER_PATH
                        | SLICE8_NAMING_INVENTORY_PATH
                        | "bench/claim-surface-audit.json"
                        | "bench/claim-surface-decisions.json"
                        | "bench/claim-surface-inventory.json"
                )
        })
        .filter(|(_, text)| text.contains(&removed_graph_stats))
        .map(|(path, _)| path.as_str())
        .collect::<Vec<_>>();
    assert!(
        live_removed_graph_stats.is_empty(),
        "the removed graph-statistics product spelling survives outside classified \
         planning/history: {live_removed_graph_stats:?}"
    );
    let stats_source = include_str!("../src/stats.rs");
    assert!(stats_source.contains("pub struct StoreGraphStats<'a, R: QueryReadProduct>"));
    assert!(lib_source.contains("pub use stats::StoreGraphStats;"));

    let removed_cursor = ["Redb", "Cursor"].concat();
    let live_removed_cursor = tracked
        .iter()
        .filter(|(path, _)| {
            !path.starts_with("plan/")
                && !matches!(
                    path.as_str(),
                    SLICE8_NAMING_CHECKER_PATH
                        | SLICE8_NAMING_INVENTORY_PATH
                        | "bench/claim-surface-audit.json"
                        | "bench/claim-surface-decisions.json"
                        | "bench/claim-surface-inventory.json"
                )
        })
        .filter(|(_, text)| text.contains(&removed_cursor))
        .map(|(path, _)| path.as_str())
        .collect::<Vec<_>>();
    assert!(
        live_removed_cursor.is_empty(),
        "the removed topology cursor product spelling survives outside classified \
         planning/history: {live_removed_cursor:?}"
    );
    let topology_source = include_str!("../../grax-topology/src/lib.rs");
    assert!(topology_source.contains("pub struct StoreCursor<'t, C = grax_storage::AdjCursor>"));

    let removed_neighbor_qualified = ["Neighbors::", "Redb"].concat();
    let removed_neighbor_payload = ["Redb", "(Box<StoreCursor"].concat();
    let live_removed_neighbor_variant = tracked
        .iter()
        .filter(|(path, _)| {
            !path.starts_with("plan/")
                && !matches!(
                    path.as_str(),
                    SLICE8_NAMING_CHECKER_PATH
                        | SLICE8_NAMING_INVENTORY_PATH
                        | "bench/claim-surface-audit.json"
                        | "bench/claim-surface-decisions.json"
                        | "bench/claim-surface-inventory.json"
                )
        })
        .filter(|(_, text)| {
            text.contains(&removed_neighbor_qualified) || text.contains(&removed_neighbor_payload)
        })
        .map(|(path, _)| path.as_str())
        .collect::<Vec<_>>();
    assert!(
        live_removed_neighbor_variant.is_empty(),
        "the removed neighbor-stream variant survives outside classified planning/history: \
         {live_removed_neighbor_variant:?}"
    );
    assert!(topology_source.contains("Store(Box<StoreCursor<'t, C>>)"));
    assert!(topology_source.contains("Neighbors::Store(cur) => cur.next()"));
    assert!(topology_source.contains("Ok(Neighbors::Store(Box::new(StoreCursor {"));

    let removed_topology_product = ["Redb", "ProductTopology"].concat();
    let live_removed_topology_product = tracked
        .iter()
        .filter(|(path, _)| {
            !path.starts_with("plan/")
                && !matches!(
                    path.as_str(),
                    SLICE8_NAMING_CHECKER_PATH
                        | SLICE8_NAMING_INVENTORY_PATH
                        | "bench/claim-surface-audit.json"
                        | "bench/claim-surface-decisions.json"
                        | "bench/claim-surface-inventory.json"
                )
        })
        .filter(|(_, text)| text.contains(&removed_topology_product))
        .map(|(path, _)| path.as_str())
        .collect::<Vec<_>>();
    assert!(
        live_removed_topology_product.is_empty(),
        "the removed topology product spelling survives outside classified planning/history: \
         {live_removed_topology_product:?}"
    );
    assert!(topology_source
        .contains("pub struct StoreProductTopology<R: grax_storage::TopologyReadProduct>"));
    assert!(topology_source.contains(
        "impl<R: grax_storage::TopologyReadProduct> Topology for StoreProductTopology<R>"
    ));
    let removed_selector_qualified = ["TopologyImpl::", "Redb"].concat();
    let removed_selector_payload = ["Redb", "(StoreProductTopology"].concat();
    let removed_selector_constructor = ["TopologyImpl::", "redb"].concat();
    let removed_selector_definition = ["fn ", "redb"].concat();
    let live_removed_selector = tracked
        .iter()
        .filter(|(path, _)| {
            !path.starts_with("plan/")
                && !matches!(
                    path.as_str(),
                    SLICE8_NAMING_CHECKER_PATH
                        | SLICE8_NAMING_INVENTORY_PATH
                        | "bench/claim-surface-audit.json"
                        | "bench/claim-surface-decisions.json"
                        | "bench/claim-surface-inventory.json"
                )
        })
        .filter(|(_, text)| {
            text.contains(&removed_selector_qualified)
                || text.contains(&removed_selector_payload)
                || text.contains(&removed_selector_constructor)
        })
        .map(|(path, _)| path.as_str())
        .collect::<Vec<_>>();
    assert!(
        live_removed_selector.is_empty(),
        "the removed topology selector family survives outside classified planning/history: \
         {live_removed_selector:?}"
    );
    assert!(topology_source.contains("Store(StoreProductTopology<R>)"));
    assert!(!topology_source.contains(&removed_selector_definition));
    assert!(topology_source.contains("pub fn store(read: R) -> Self"));
    assert!(topology_source.contains("pub fn store_with_governor("));
    assert!(topology_source.contains("Self::Store(StoreProductTopology::new(read))"));
    assert!(topology_source.contains("Self::Store(topology) => topology.read()"));
    assert!(topology_source.contains("Self::Store(topology) => topology.neighbors(n, d, t)"));
    let facade_source = include_str!("../../grax/src/db.rs");
    assert_eq!(facade_source.matches("TopologyImpl::store(").count(), 8);
    let query_dispatch_source = include_str!("../../grax-query/src/dispatch.rs");
    assert_eq!(
        query_dispatch_source
            .matches("TopologyImpl::store(")
            .count(),
        2
    );
    let testkit_gate_source = include_str!("../../grax-testkit/tests/phase0c_gate.rs");
    assert!(testkit_gate_source.contains("TopologyImpl::Store(StoreProductTopology::new("));
    let traverse_builder_source = include_str!("../../grax-traverse/src/builder.rs");
    assert!(traverse_builder_source
        .contains("T: PlanTopology + ?Sized = StoreProductTopology<SnapshotRead>"));
    let query_execute_source = include_str!("../../grax-query/src/execute.rs");
    assert!(query_execute_source.contains("topology: &'t StoreProductTopology<R>"));

    let removed_cache_owner = ["Redb", "Cache"].concat();
    let live_removed_cache_owner = tracked
        .iter()
        .filter(|(path, _)| {
            !path.starts_with("plan/")
                && !matches!(
                    path.as_str(),
                    SLICE8_NAMING_CHECKER_PATH
                        | SLICE8_NAMING_INVENTORY_PATH
                        | "bench/claim-surface-audit.json"
                        | "bench/claim-surface-decisions.json"
                        | "bench/claim-surface-inventory.json"
                )
        })
        .filter(|(_, text)| text.contains(&removed_cache_owner))
        .map(|(path, _)| path.as_str())
        .collect::<Vec<_>>();
    assert!(
        live_removed_cache_owner.is_empty(),
        "the removed memory-owner variant survives outside classified planning/history: \
         {live_removed_cache_owner:?}"
    );
    let resource_source = include_str!("../../grax-core/src/resource.rs");
    assert!(resource_source.contains("StoreCache,"));
    assert!(resource_source.contains("MemoryOwner::StoreCache"));

    let storage_db_source = include_str!("../src/db.rs");
    let removed_memory_field = ["pub ", "redb_cache: usize"].concat();
    let removed_memory_constant = ["DEFAULT_", "REDB_CACHE"].concat();
    let removed_memory_read = ["memory.", "redb_cache"].concat();
    assert!(!storage_db_source.contains(&removed_memory_field));
    assert!(!storage_db_source.contains(&removed_memory_constant));
    assert!(!storage_db_source.contains(&removed_memory_read));
    assert!(storage_db_source.contains("pub store_cache: usize"));
    assert!(storage_db_source.contains("pub const DEFAULT_STORE_CACHE: usize = 256 << 20"));
    assert!(storage_db_source.contains("store_cache: total_ceiling / 4"));
    assert!(storage_db_source.contains("MemoryOwner::StoreCache, memory.store_cache"));
    let removed_observation = ["pub fn ", "redb_cache_bytes"].concat();
    assert!(!storage_db_source.contains(&removed_observation));
    assert!(storage_db_source.contains("pub fn block_cache_bytes(&self) -> usize"));

    let facade_db_source = include_str!("../../grax/src/db.rs");
    let removed_capacity_field = ["pub ", "redb_cache: usize"].concat();
    let removed_capacity_read = ["capacity.", "redb_cache"].concat();
    assert!(!facade_db_source.contains(&removed_capacity_field));
    assert!(!facade_db_source.contains(&removed_capacity_read));
    assert!(facade_db_source.contains("pub store_cache: usize"));
    assert!(facade_db_source.contains("store_cache: self.inner.storage.block_cache_bytes()"));

    let server_config_source = include_str!("../../grax-server/src/config.rs");
    let removed_server_read = ["cap.", "redb_cache"].concat();
    assert!(!server_config_source.contains(&removed_server_read));
    assert!(server_config_source.contains("cap\n            .store_cache"));

    assert_slice8h1_stored_byte_delegate(&tracked);
    assert_slice8h1_begin_write_fault_control();
    assert_slice8h1_owner_construction();
    assert_slice8h1_space_report();
    assert_slice8h1_compaction();
    assert_slice8h1_snapshot_product();
    assert_slice8h1_snapshot_lifetime();
    assert_slice8h1_staged_mutation();
    assert_slice8h1_durable_terminal();
    assert_slice8h1_poison_cap_terminal();
    assert_slice8h1_commit_effects();
    assert_slice8h1_catalog_lookup();
    assert_slice8h1_catalog_publication();
    assert_slice8h1_ddl_primitives();
    assert_slice8h1_lock_identity();
    assert_slice8h1_local_reads();
    assert_slice8h1_snapshot_admission();
    assert_slice8h1_encoded_ordering();
    assert_slice8h1_property_index_records();
    assert_slice8h1_schema_identity();
    assert_slice8h1_adj_cursor_export();
    assert_slice8h1_reclamation_discovery();
    assert_slice8h1_terminal_pruning();
    assert_slice8h1_segment_prebatch_ordering();

    assert_slice8h2_bulk_ingest();
    assert_slice8h2_ddl_evidence();
    assert_slice8h2_scheduler_evidence();
    assert_slice8h2_crash_evidence();
    assert_slice8h2_index_stress_evidence();
    assert_slice8h2_cross_process_locking();
    assert_slice8h2_record_size_evidence();
    assert_slice8h2_lifecycle_measurement_identity();
    assert_slice8h2_space_amplification_evidence();

    assert_slice8h3_statement_evidence();
    assert_slice8h3_durable_failure_evidence();
    assert_slice8h3_embedded_gate_evidence();
    assert_slice8h3_label_index();
    assert_slice8h3_index_ddl();
    assert_slice8h3_dispatch();
    assert_slice8h3_eval();
    assert_slice8h3_execute_partial_write();
    assert_slice8h3_execute_commit_entry();
    assert_slice8h3_preflight();
    assert_slice8h3_phase4_write();
    assert_slice8h3_phase5_sink();
    assert_slice8h3_facade_construction();
    assert_slice8h3_facade_txn_latch();
    assert_slice8h3_result_set();
    assert_slice8h3_snapshot_lifetime_evidence();
    assert_slice8h3_commit_truth();
    assert_slice8h3_cleanup_inventory_evidence();
    assert_slice8h3_public_error_vectors();

    assert_slice8h4_commit_terminal_runtime();
    assert_slice8h4_read_executor_snapshot_lifetime();
    assert_slice8h4_service_evidence();
    assert_slice8h4_phase5_fault_gate_evidence();
    assert_slice8h4_in_process_exclusivity_evidence();
    assert_slice8h4_phase6_lifecycle_gate_evidence();
    assert_slice8h4_benchmark_dataset_evidence();
    assert_slice8h4_hf4_witness_evidence();
    assert_slice8h4_oversized_dataset_evidence();
    assert_slice8h5_test_runner_policy();
    assert_slice8h5_db_space_contract();
    assert_slice8h5_cow_in_place_analysis();
    assert_slice8h5_grax_load_availability();
    assert_slice8h5_external_concurrency_driver();
    assert_slice8h6_imdb_findings(&tracked);
    assert_slice8h6_neo4j_comparison_findings(&tracked);
    assert_slice8h6_durability_specification(&tracked);
    assert_slice8h6_performance_specification();
    assert_slice8h6_value_semantics_and_terminal_closure(&tracked);
    assert_slice8i_temporary_target_convention();
    assert_slice8i_product_paths();
    assert_slice8i_terminal_path_classification(&tracked);
    assert_slice8j_terminal_schema_classification(&tracked);
    assert_slice8k_terminal_closure(&tracked);

    let inventory = derive_slice8_naming_inventory(&tracked);
    let rendered = render_slice8_naming_inventory(&inventory);
    let expected = include_str!("fixtures/phase_r_slice8_naming_inventory.tsv");
    if rendered != expected {
        let actual_lines = rendered.lines().collect::<Vec<_>>();
        let expected_lines = expected.lines().collect::<Vec<_>>();
        let first_difference = actual_lines
            .iter()
            .zip(&expected_lines)
            .position(|(actual, expected)| actual != expected)
            .unwrap_or_else(|| actual_lines.len().min(expected_lines.len()));
        panic!(
            "the mechanically derived Slice 8 naming occurrence multiset drifted at line {}: \
             actual={:?}, expected={:?}; classify and review every changed row rather than \
             broadening an exception",
            first_difference + 1,
            actual_lines.get(first_difference),
            expected_lines.get(first_difference)
        );
    }

    let live_classes = inventory
        .keys()
        .filter(|(path, _, _)| !path.starts_with("plan/"))
        .map(|(_, _, class)| class.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert!(
        !live_classes.contains("8g"),
        "Slice 8g must have no live residual spelling after capacity closure"
    );
    assert!(
        !live_classes.contains("8h"),
        "Slice 8h must have no live residual spelling after terminal closure"
    );
    assert!(
        !live_classes.contains("8i"),
        "Slice 8i must have no live residual spelling after path closure"
    );
    assert!(
        !live_classes.contains("8j"),
        "Slice 8j must have no live residual spelling after schema closure"
    );
    for owner in [
        "8a", "8b", "8c", "8d", "8e", "8f", "8g", "8h", "8i", "8j", "8k",
    ] {
        assert!(
            !live_classes.contains(owner),
            "Slice 8 residual owner {owner} must have no live spelling after Slice 8 closure"
        );
    }
}

/// Every concrete type defined by `crate::kv::redb` itself (Phase R Slice 5 sub-slice 5g Story 3),
/// by exact name, collected via a real scan of `kv/redb/mod.rs` before writing this list (not
/// guessed): `grep -nE '^\s*(pub(\(crate\))?\s+)?(struct|enum)\s+Redb' crates/grax-storage/src/kv/
/// redb/mod.rs`. **Deliberately an exact-name allowlist, not a `"Redb"`-prefix pattern**: this
/// codebase has an unrelated, pre-existing, cross-crate-public `Redb*` naming family from Phase 4
/// (`StoreCatalog`, `StoreGraphStats`, `StoreCursor`, `StoreProductTopology`, `StoreCache`, ...),
/// confirmed to collide with a naive prefix match the first time this test actually ran against
/// real code -- those types are unrelated to sub-slice 5g's `kv::redb` neutral-seam implementation
/// and must never be flagged. Every name here is `pub(crate)` or fully private (confirmed by the
/// same scan), so by Rust's own privacy rules none of them can ever be *named* from outside
/// `grax-storage` regardless of this check -- the real, structurally possible risk this check
/// closes is a reference from **within** `grax-storage`, outside `kv/redb/**`, that bypasses the
/// neutral seam's `Selected*` type aliases.
const KV_REDB_CONCRETE_TYPE_NAMES: &[&str] = &[
    "RedbWriteSession",
    "RedbLocalRead",
    "RedbMutationBatch",
    "RedbWriteValueGuard",
    "RedbBorrowingTraversal",
    "RedbBorrowingRange",
    "RedbBorrowingEntry",
    "RedbLocalTraversalTable",
    "RedbLocalTraversalOwner",
    "RedbLocalTraversal",
    "RedbTraversal",
    "RedbTraversalRange",
    "RedbTraversalEntry",
    "RedbSnapshot",
    "RedbValueGuard",
    "RedbInitializationSession",
    "RedbDatabaseLifecycle",
    "RedbDatabaseOwner",
];

/// Collects every local name a `use` item binds that traces back to the *external* `redb` crate
/// (Phase R Slice 5 sub-slice 5g Story 3) -- `use redb::X;` binds `X`; `use redb::X as Y;` binds
/// `Y`; `use redb::{X, Y as Z};` binds both. `redb` is recognized as the external crate root only in
/// the *depth-0* position of each top-level/group branch -- a deeper occurrence of that name (e.g. a
/// hypothetical `use foo::redb::Bar;`) would be a different local module, not the crate, and must not
/// be conflated with it. Recurses through a *root-level* `UseTree::Group` (e.g.
/// `use {redb::StorageBackend};`, valid Rust syntax with no shared prefix) branch-by-branch, each
/// re-evaluated at depth 0 independently -- Phase R Slice 6 sub-slice 6f, holistic review round 2
/// finding 2: the prior version required the *entire* `item_use.tree` to be a `UseTree::Path` whose
/// root segment matched `redb_crate_name`, so a root-grouped import returned immediately without
/// collecting anything, even though `redb::StorageBackend` was one of its branches. A bare `use`
/// item's path is unambiguous under 2018+ path-resolution rules: `use redb_crate_name::X` (no
/// `crate::`/`super::`/`self::` qualifier) always names the external crate; a reference to
/// `crate::kv::redb` (the coincidentally-named local module this crate defines) always carries an
/// explicit qualifier. `redb_crate_name` is not hardcoded to the literal string `"redb"`
/// (holistic-review finding: a Cargo-level rename, e.g. `raw = { package = "redb" }`, would otherwise
/// silently defeat this entire check while `cargo_manifests_preserve_one_way_dependency_direction`'s
/// resolved-package-name check kept working -- an asymmetry that would leave the source-side half of
/// the boundary looking rename-proof when it wasn't) -- callers resolve it once via
/// `redb_local_key_for` and pass it in. Panics if the tree contains `use <redb_crate_name>::*;`
/// anywhere within a redb-rooted import: an unresolvable glob cannot be safely enumerated, and none
/// exists anywhere in the audited population today (confirmed by `grep` before writing this
/// function), so this is a real, actionable invariant, not a defensive-only check.
fn collect_redb_derived_names(
    item_use: &syn::ItemUse,
    redb_crate_name: &str,
    file: &std::path::Path,
    out: &mut std::collections::HashSet<String>,
) {
    fn walk(
        tree: &syn::UseTree,
        depth: usize,
        redb_crate_name: &str,
        file: &std::path::Path,
        out: &mut std::collections::HashSet<String>,
    ) {
        match tree {
            syn::UseTree::Path(p) => {
                let seg = unraw(&p.ident.to_string());
                if depth == 0 {
                    if seg == redb_crate_name {
                        walk(&p.tree, depth + 1, redb_crate_name, file, out);
                    }
                    // depth == 0 and seg != redb_crate_name: not redb-rooted at all, discard this
                    // whole branch without descending into it.
                } else {
                    walk(&p.tree, depth + 1, redb_crate_name, file, out);
                }
            }
            syn::UseTree::Name(name) => {
                if depth > 0 {
                    out.insert(unraw(&name.ident.to_string()));
                }
            }
            syn::UseTree::Rename(rename) => {
                if depth > 0 {
                    // `use redb::SomeTrait as _;` (a common redb idiom, bringing a trait's methods
                    // into scope without binding a nameable local identifier) must not insert the
                    // literal `"_"` as a "derived name" -- `_` can never be referenced anywhere else
                    // *as* that import, so treating it as one causes exactly the kind of
                    // macro-token/path-segment false positive an ordinary wildcard pattern
                    // (`Foo(_)`) would otherwise trigger (Phase R Slice 6 sub-slice 6f Story 2,
                    // round 1 review finding, surfaced once this helper's own caller started
                    // recursing into nested/function-local `use` items).
                    let renamed = unraw(&rename.rename.to_string());
                    if renamed != "_" {
                        out.insert(renamed);
                    }
                }
            }
            syn::UseTree::Group(group) => {
                for inner in &group.items {
                    walk(inner, depth, redb_crate_name, file, out);
                }
            }
            syn::UseTree::Glob(_) => {
                if depth > 0 {
                    panic!(
                        "`{}` imports `redb::` via an unresolvable glob (`use redb::*;` or nested) \
                         -- this cannot be safely enumerated by sub-slice 5g's audit; replace it \
                         with explicit named imports before this file can be audited",
                        file.display()
                    );
                }
                // depth == 0 (`use *;`) is not valid Rust syntax; nothing to do.
            }
        }
    }
    walk(&item_use.tree, 0, redb_crate_name, file, out);
}

/// Detects an "external redb path" anywhere it is forbidden (Phase R Slice 5 sub-slice 5g Story 3):
/// a direct or aliased reference to the external `redb` crate, an unreviewed concrete
/// `KV_REDB_CONCRETE_TYPE_NAMES` reference, a raw escape method call
/// (`open_table`/`legacy_redb`/`into_raw`), or -- since `syn` cannot expand a macro to see what it
/// produces (confirmed in Story 2b: `visit_token_stream`'s default body is empty) -- a mention of
/// any of the same forbidden names inside a macro's own argument tokens (holistic-review finding:
/// Story 2b built `macro_tokens_mention_ident` and proved it via dedicated fixtures, but no pass
/// ever wired it into this population-wide scan, leaving macro token content entirely unchecked
/// against real code until now). `redb_derived_names` is precomputed once per file
/// (Story 3's own file-scoped, not block-scoped, alias tracking -- conservative in the fail-closed
/// direction, matching `collect_use_renames`'s own established scoping precedent: it can only ever
/// over-flag an unrelated same-named local item in a different scope, never let a real violation
/// through). The generic caller-supplied-backend hook this visitor once exempted here
/// (`Database::create_with_backend_for_test`) is fully removed as of Phase R Slice 6 sub-slice 6e's
/// second pass (its last two callers, FI-10 and FI-11, both converted onto the neutral `FaultPlan`
/// seam) -- there is no longer any function whose body legitimately needs a `redb::StorageBackend`
/// exemption in `db.rs`, so this visitor carries no such carve-out.
/// `permit_selected_alias` is `true` only while visiting one of the five files that declare the
/// neutral seam's own reviewed `type Selected... = ...Redb...;` backend-selection points
/// (`kv/owner.rs`, `kv/write.rs`, `kv/batch.rs`, `kv/lifecycle.rs`, `kv/mod.rs`, formalized by
/// `BACKEND_ADDITION.md`); `visit_item_type` checks that exact structural shape before descending,
/// so only the reviewed alias form is exempted, never the whole file. **Known fail-closed
/// boundary** (review finding): only `visit_item_type` (module-level `type` items) is checked here,
/// not `ImplItemType`/`TraitItemType`
/// (an associated `type` inside an `impl`/`trait` block, e.g. `kv/redb/mod.rs`'s own internal
/// associated types) -- today's nine `Selected*` aliases are all module-level, confirmed by
/// inspection, so this doesn't miss anything, but a *future* `Selected*` alias written as an
/// associated type would be wrongly flagged rather than silently exempted, which is the safe
/// direction (a false positive to fix, never a missed violation).
struct RedbBoundaryVisitor<'a> {
    file: std::path::PathBuf,
    /// The local key `grax-storage`'s manifest actually binds the `redb` package to (resolved via
    /// `redb_local_key_for`, not hardcoded -- see `collect_redb_derived_names`'s doc comment for
    /// why a Cargo-level rename must not silently defeat this check).
    redb_crate_name: &'a str,
    redb_derived_names: &'a std::collections::HashSet<String>,
    permit_selected_alias: bool,
    /// Function names whose own body is skipped entirely rather than descended into (Phase R Slice 6
    /// sub-slice 6f Story 2) -- an item-scoped exception, not a whole-file one. Used only for
    /// `grax-query/tests/phase5_statement.rs`'s own unrelated, already-reviewed raw
    /// `redb::TableDefinition`/`redb::Database::open` diagnostic
    /// (`assert_exact_ddl_table_contents`), which is not a fault-injection consumer and predates this
    /// visitor's use for that purpose. Empty everywhere else, including this visitor's original call
    /// site.
    permit_fn_names: &'a [&'static str],
    offenders: &'a mut Vec<(std::path::PathBuf, String)>,
}

impl RedbBoundaryVisitor<'_> {
    fn record(&mut self, what: String) {
        self.offenders.push((self.file.clone(), what));
    }
}

impl<'ast> syn::visit::Visit<'ast> for RedbBoundaryVisitor<'_> {
    fn visit_item_type(&mut self, node: &'ast syn::ItemType) {
        if self.permit_selected_alias
            && unraw(&node.ident.to_string()).starts_with("Selected")
            && type_final_segment_name(&node.ty)
                .as_deref()
                .is_some_and(|name| KV_REDB_CONCRETE_TYPE_NAMES.contains(&name))
        {
            // The neutral seam's own reviewed backend-selection point -- deliberately not
            // descending into `node.ty`: its own concrete-type reference is exactly what this
            // structural exception permits.
            return;
        }
        syn::visit::visit_item_type(self, node);
    }

    /// Skips a function's entire body without descending into it when its name is in
    /// `permit_fn_names` (Phase R Slice 6 sub-slice 6f Story 2) -- mirroring `visit_item_type`'s own
    /// "skip and return without descending" shape for `permit_selected_alias` above. Empty everywhere
    /// except this visitor's one Story-2 call site scanning `phase5_statement.rs`.
    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        if self
            .permit_fn_names
            .contains(&unraw(&node.sig.ident.to_string()).as_str())
        {
            return;
        }
        syn::visit::visit_item_fn(self, node);
    }

    /// Flags a `use` statement rooted at the external `redb` crate directly, regardless of what local
    /// name (if any) it binds (Phase R Slice 6 sub-slice 6f Story 2, round 2 review finding). Without
    /// this, a `use redb::SomeTrait as _;` import -- a real, legitimate idiom this very population
    /// uses (`grax-query/tests/phase5_statement.rs`'s own diagnostic) -- binds no nameable local
    /// identifier, so nothing in `visit_path`'s own bare-reference matching could ever catch a
    /// subsequent ordinary method call the import brought into scope (e.g. `value.begin_read()`) if
    /// the import itself were the only forbidden thing about the code. Recurses into every branch of
    /// a top-level `UseTree::Group` (e.g. `use {redb::ReadableDatabase as _};`, valid Rust syntax with
    /// no shared prefix) -- round 3 review finding; a non-recursing check would miss a redb-rooted
    /// branch nested inside such a group. Skipped naturally for a permitted function's own body via
    /// `visit_item_fn`'s own short-circuit above, since `syn` traversal never reaches a function-local
    /// `use` once its containing `ItemFn` returns early.
    fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
        fn contains_redb_root(tree: &syn::UseTree, redb_crate_name: &str) -> bool {
            match tree {
                syn::UseTree::Path(p) => unraw(&p.ident.to_string()) == redb_crate_name,
                syn::UseTree::Name(n) => unraw(&n.ident.to_string()) == redb_crate_name,
                syn::UseTree::Rename(r) => unraw(&r.ident.to_string()) == redb_crate_name,
                syn::UseTree::Group(g) => g
                    .items
                    .iter()
                    .any(|inner| contains_redb_root(inner, redb_crate_name)),
                syn::UseTree::Glob(_) => false,
            }
        }
        if contains_redb_root(&node.tree, self.redb_crate_name) {
            self.record(format!(
                "import rooted at the external redb crate: use {}::..",
                self.redb_crate_name
            ));
        }
        syn::visit::visit_item_use(self, node);
    }

    /// `extern crate redb as raw;` (or the unrenamed `extern crate redb;`) binds a local alias
    /// through a different AST item from `use` -- Phase R Slice 6 sub-slice 6f, holistic review
    /// round 1 finding 2: without this, such a declaration would neither be flagged here nor tracked
    /// by `collect_redb_derived_names_recursive`'s own alias set (which this override's sibling fix
    /// on `collect_redb_derived_names_recursive` closes separately), so a subsequent `raw::..` path
    /// could evade every check that resolves aliases only through `use`.
    fn visit_item_extern_crate(&mut self, node: &'ast syn::ItemExternCrate) {
        if unraw(&node.ident.to_string()) == self.redb_crate_name {
            self.record(format!(
                "extern crate declaration rooted at the external redb crate: extern crate {}",
                self.redb_crate_name
            ));
        }
        syn::visit::visit_item_extern_crate(self, node);
    }

    fn visit_path(&mut self, node: &'ast syn::Path) {
        let segments: Vec<String> = node
            .segments
            .iter()
            .map(|s| unraw(&s.ident.to_string()))
            .collect();
        if let Some(first) = segments.first() {
            if first == self.redb_crate_name || self.redb_derived_names.contains(first) {
                self.record(format!("external redb path: {}", segments.join("::")));
            }
        }
        if segments
            .iter()
            .any(|s| KV_REDB_CONCRETE_TYPE_NAMES.contains(&s.as_str()))
        {
            self.record(format!(
                "unreviewed concrete kv::redb type path: {}",
                segments.join("::")
            ));
        }
        syn::visit::visit_path(self, node);
    }

    fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
        let method = unraw(&node.method.to_string());
        if matches!(method.as_str(), "open_table" | "legacy_redb" | "into_raw") {
            self.record(format!("raw escape method call: {method}"));
        }
        syn::visit::visit_expr_method_call(self, node);
    }

    /// `syn` never expands a macro's own tokens, so a `redb`/`Redb*`/aliased-redb mention smuggled
    /// as a macro *argument* (e.g. `thread_local! { static X: RefCell<redb::Database> = ...; }`) is
    /// otherwise invisible to every other override on this visitor -- a real, live-blast-radius gap
    /// this pass closes, reusing Story 2b's own `macro_tokens_mention_ident` mechanism rather than
    /// inventing a second one. Uses the string-literal-excluding
    /// `macro_tokens_mention_ident_outside_string_literals` variant, not the bare function directly:
    /// wiring the bare version into real code immediately (and correctly) caught real, legitimate
    /// `.redb` *filename* strings inside `format!(...)` calls in `grax/src/db.rs` and
    /// `grax-query/src/dispatch.rs` (AC3's own named Slice 8 naming work) as false positives --
    /// exactly the string-literal asymmetry Story 2b's own doc comment already flagged as a risk of
    /// wiring this into real code rather than only fixtures.
    fn visit_macro(&mut self, node: &'ast syn::Macro) {
        let tokens_text = node.tokens.to_string();
        if macro_tokens_mention_ident_outside_string_literals(&tokens_text, self.redb_crate_name) {
            self.record(format!(
                "macro token mentions the external redb crate: {tokens_text}"
            ));
        }
        for name in KV_REDB_CONCRETE_TYPE_NAMES {
            if macro_tokens_mention_ident_outside_string_literals(&tokens_text, name) {
                self.record(format!(
                    "macro token mentions unreviewed concrete kv::redb type `{name}`: {tokens_text}"
                ));
            }
        }
        for name in self.redb_derived_names {
            if macro_tokens_mention_ident_outside_string_literals(&tokens_text, name) {
                self.record(format!(
                    "macro token mentions redb-derived alias `{name}`: {tokens_text}"
                ));
            }
        }
        syn::visit::visit_macro(self, node);
    }
}

/// No production source anywhere in the audited population (all ten product crates -- previously
/// only seven, excluding `grax-core`, `grax-wire`, and `grax-storage`'s own non-`kv/redb/**` source
/// entirely) may reference the external `redb` crate, an unreviewed concrete `Redb*` implementation
/// type, or a raw escape method (RDB-R-BR05's closed production inventory, Phase R Slice 5
/// sub-slice 5g Story 3, AC1-AC6) -- this must fail closed against a *future* regression, not just
/// describe today's state. `#[cfg(test)]`-ancestored code (Story 2a's own ancestry tracking) is
/// exempt everywhere, replacing this test's previous two hand-maintained file/module exemptions
/// (`grax-server/src/phase5_gate.rs`, `grax-server/src/service.rs`'s `phase5_tests` module) with one
/// general mechanism -- both files' own real content still resolves to `cfg_test = true` under it.
#[test]
fn no_production_source_outside_grax_storage_uses_redb_directly() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let workspace_crates_dir = manifest_dir
        .parent()
        .expect("grax-storage's Cargo.toml must live under a `crates/` directory");

    let selected_alias_files: std::collections::HashSet<std::path::PathBuf> = [
        "grax-storage/src/kv/owner.rs",
        "grax-storage/src/kv/write.rs",
        "grax-storage/src/kv/batch.rs",
        "grax-storage/src/kv/lifecycle.rs",
        "grax-storage/src/kv/mod.rs",
    ]
    .into_iter()
    .map(|rel| workspace_crates_dir.join(rel))
    .collect();
    let kv_redb_dir = workspace_crates_dir.join("grax-storage/src/kv/redb");
    let redb_crate_name = redb_local_key_for("grax-storage");

    let mut offenders = Vec::new();
    for (_crate_name, entries) in product_crate_entry_files() {
        for entry in &entries {
            // Pass A: collect every file's own redb-derived local names before scanning any file
            // for violations -- a `use` binding applies to its whole containing scope regardless
            // of where it appears textually within that scope.
            let mut redb_derived_by_file: std::collections::HashMap<
                std::path::PathBuf,
                std::collections::HashSet<String>,
            > = std::collections::HashMap::new();
            walk_product_module_graph(entry, &mut |file, _cfg_test, item| {
                if let syn::Item::Use(u) = item {
                    collect_redb_derived_names(
                        u,
                        &redb_crate_name,
                        file,
                        redb_derived_by_file.entry(file.to_path_buf()).or_default(),
                    );
                }
            });

            // Pass B: the real scan, skipping `#[cfg(test)]`-ancestored items and `kv/redb/**`.
            walk_product_module_graph(entry, &mut |file, cfg_test, item| {
                if cfg_test || file.starts_with(&kv_redb_dir) {
                    return;
                }
                let empty = std::collections::HashSet::new();
                let redb_derived_names = redb_derived_by_file.get(file).unwrap_or(&empty);
                let mut visitor = RedbBoundaryVisitor {
                    file: file.to_path_buf(),
                    redb_crate_name: &redb_crate_name,
                    redb_derived_names,
                    permit_selected_alias: selected_alias_files.contains(file),
                    permit_fn_names: &[],
                    offenders: &mut offenders,
                };
                syn::visit::Visit::visit_item(&mut visitor, item);
            });
        }
    }

    let offenders: std::collections::BTreeSet<_> = offenders.into_iter().collect();
    assert!(
        offenders.is_empty(),
        "production source outside grax-storage's selected implementation must never reference the \
         external redb crate, an unreviewed concrete Redb* type, or a raw escape method (RDB-R-BR05's \
         closed production inventory); found: {offenders:?}"
    );
}

/// Phase R Slice 7a boundary: raw database-target validation remains split between neutral target
/// resolution and the selected adapter, while server bootstrap consumes only the neutral kind
/// probe. Slice 6's generic fault seam is pinned by its dedicated exact signature/caller tests.
#[test]
fn slice7a_path_validation_is_confined_to_the_selected_lifecycle_boundary() {
    let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let crates = manifest.parent().unwrap();
    let read = |relative: &str| {
        std::fs::read_to_string(crates.join(relative))
            .unwrap_or_else(|error| panic!("read {relative}: {error}"))
    };

    let storage_src = crates.join("grax-storage/src");
    let server_src = crates.join("grax-server/src");
    let mut storage_files = Vec::new();
    collect_rs_files(&storage_src, &mut storage_files);
    let mut production_files = storage_files.clone();
    collect_rs_files(&server_src, &mut production_files);

    let relative = |path: &std::path::Path| {
        path.strip_prefix(crates)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/")
    };
    let files_containing = |needle: &str| -> std::collections::BTreeSet<String> {
        production_files
            .iter()
            .filter(|path| std::fs::read_to_string(path).unwrap().contains(needle))
            .map(|path| relative(path))
            .collect()
    };
    let lifecycle_file = "grax-storage/src/kv/lifecycle.rs".to_owned();
    let redb_file = "grax-storage/src/kv/redb/mod.rs".to_owned();
    let fault_file = "grax-storage/src/kv/redb/fault.rs".to_owned();
    let lib_file = "grax-storage/src/lib.rs".to_owned();
    let server_path_file = "grax-server/src/bootstrap/path.rs".to_owned();

    fn primitive(name: &str) -> Option<&'static str> {
        match name {
            "metadata" => Some("metadata"),
            "symlink_metadata" => Some("symlink_metadata"),
            "is_file" => Some("is_file"),
            "is_dir" => Some("is_dir"),
            "nlink" => Some("nlink"),
            "OpenOptions" => Some("OpenOptions"),
            "MetadataExt" => Some("MetadataExt"),
            "fstat" => Some("fstat"),
            "statat" => Some("statat"),
            "openat" => Some("openat"),
            "RootHandle" => Some("RootHandle"),
            "DirectoryHandle" => Some("DirectoryHandle"),
            _ => None,
        }
    }

    #[derive(Default)]
    struct PrimitiveVisitor {
        found: std::collections::BTreeSet<&'static str>,
    }
    impl<'ast> syn::visit::Visit<'ast> for PrimitiveVisitor {
        fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
            if let Some(kind) = primitive(&unraw(&node.method.to_string())) {
                self.found.insert(kind);
            }
            syn::visit::visit_expr_method_call(self, node);
        }

        fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
            if let syn::Expr::Path(path) = node.func.as_ref() {
                if let Some(segment) = path.path.segments.last() {
                    if let Some(kind) = primitive(&unraw(&segment.ident.to_string())) {
                        self.found.insert(kind);
                    }
                }
            }
            syn::visit::visit_expr_call(self, node);
        }

        fn visit_path(&mut self, path: &'ast syn::Path) {
            for segment in &path.segments {
                if let Some(kind) = primitive(&unraw(&segment.ident.to_string())) {
                    self.found.insert(kind);
                }
            }
            syn::visit::visit_path(self, path);
        }

        fn visit_item_use(&mut self, item: &'ast syn::ItemUse) {
            fn walk(tree: &syn::UseTree, found: &mut std::collections::BTreeSet<&'static str>) {
                match tree {
                    syn::UseTree::Name(name) => {
                        if let Some(kind) = primitive(&unraw(&name.ident.to_string())) {
                            found.insert(kind);
                        }
                    }
                    syn::UseTree::Rename(rename) => {
                        // Record the original primitive even when the local binding is disguised.
                        if let Some(kind) = primitive(&unraw(&rename.ident.to_string())) {
                            found.insert(kind);
                        }
                    }
                    syn::UseTree::Path(path) => {
                        if let Some(kind) = primitive(&unraw(&path.ident.to_string())) {
                            found.insert(kind);
                        }
                        walk(&path.tree, found);
                    }
                    syn::UseTree::Group(group) => {
                        for tree in &group.items {
                            walk(tree, found);
                        }
                    }
                    syn::UseTree::Glob(_) => {}
                }
            }
            walk(&item.tree, &mut self.found);
            syn::visit::visit_item_use(self, item);
        }

        fn visit_macro(&mut self, mac: &'ast syn::Macro) {
            let tokens = mac.tokens.to_string();
            for name in [
                "metadata",
                "symlink_metadata",
                "is_file",
                "is_dir",
                "nlink",
                "OpenOptions",
                "MetadataExt",
                "fstat",
                "statat",
                "openat",
                "RootHandle",
                "DirectoryHandle",
            ] {
                if macro_tokens_mention_ident_outside_string_literals(&tokens, name) {
                    self.found.insert(primitive(name).unwrap());
                }
            }
            syn::visit::visit_macro(self, mac);
        }
    }

    let macro_fixture = syn::parse_file(
        "fn escape(path: &std::path::Path) { wrapper!(std::fs::metadata(path).unwrap().is_file()); }",
    )
    .unwrap();
    let mut macro_fixture_visitor = PrimitiveVisitor::default();
    syn::visit::Visit::visit_file(&mut macro_fixture_visitor, &macro_fixture);
    assert!(macro_fixture_visitor.found.contains("metadata"));
    assert!(macro_fixture_visitor.found.contains("is_file"));

    let mut primitive_files: std::collections::BTreeMap<
        &'static str,
        std::collections::BTreeSet<String>,
    > = std::collections::BTreeMap::new();
    for path in &storage_files {
        let source = std::fs::read_to_string(path).unwrap();
        let syntax = syn::parse_file(&source)
            .unwrap_or_else(|error| panic!("parse {}: {error}", path.display()));
        let mut visitor = PrimitiveVisitor::default();
        syn::visit::Visit::visit_file(&mut visitor, &syntax);
        for kind in visitor.found {
            primitive_files
                .entry(kind)
                .or_default()
                .insert(relative(path));
        }
    }

    for (kind, expected) in [
        (
            "metadata",
            std::collections::BTreeSet::from([
                lifecycle_file.clone(),
                redb_file.clone(),
                fault_file.clone(),
            ]),
        ),
        (
            "is_file",
            std::collections::BTreeSet::from([lifecycle_file.clone()]),
        ),
        (
            "is_dir",
            std::collections::BTreeSet::from([lifecycle_file.clone()]),
        ),
        (
            "OpenOptions",
            std::collections::BTreeSet::from([lifecycle_file.clone(), redb_file.clone()]),
        ),
        (
            "MetadataExt",
            std::collections::BTreeSet::from([lifecycle_file.clone(), redb_file.clone()]),
        ),
        (
            "nlink",
            std::collections::BTreeSet::from([redb_file.clone()]),
        ),
        (
            "fstat",
            std::collections::BTreeSet::from([lifecycle_file.clone()]),
        ),
        (
            "statat",
            std::collections::BTreeSet::from([lifecycle_file.clone()]),
        ),
        (
            "openat",
            std::collections::BTreeSet::from([lifecycle_file.clone()]),
        ),
        (
            "RootHandle",
            std::collections::BTreeSet::from([lifecycle_file.clone()]),
        ),
        (
            "DirectoryHandle",
            std::collections::BTreeSet::from([lifecycle_file.clone()]),
        ),
        (
            "symlink_metadata",
            std::collections::BTreeSet::from([lifecycle_file.clone()]),
        ),
    ] {
        assert_eq!(
            primitive_files.remove(kind).unwrap_or_default(),
            expected,
            "raw target-validation primitive `{kind}` changed production ownership"
        );
    }
    assert!(
        primitive_files.is_empty(),
        "unreviewed raw target-validation primitives remain: {primitive_files:?}"
    );

    assert_eq!(
        files_containing("selected_database_accepts_existing_target_kind"),
        std::collections::BTreeSet::from([
            lifecycle_file.clone(),
            lib_file.clone(),
            server_path_file.clone(),
        ]),
        "selected target-kind probe must have exactly its definition, re-export, and server consumer"
    );
    assert_eq!(
        files_containing("DatabaseTargetKind"),
        std::collections::BTreeSet::from([
            lifecycle_file.clone(),
            redb_file.clone(),
            lib_file,
            server_path_file.clone(),
        ]),
        "target-kind policy gained an unreviewed production consumer"
    );

    let lifecycle = read("grax-storage/src/kv/lifecycle.rs");
    assert!(lifecycle.contains("resolve_portable_target"));
    assert!(lifecycle.contains("selected_database_accepts_existing_target_kind"));

    let redb = read("grax-storage/src/kv/redb/mod.rs");
    for required in ["reject_hardlink", "validate_redb_file_open", ".nlink()"] {
        assert!(
            redb.contains(required),
            "redb lifecycle missing `{required}`"
        );
    }

    let server = read("grax-server/src/bootstrap/path.rs");
    let delegator = body_only(&server, "validate_existing_target");
    assert!(delegator.contains("validate_existing_target_with"));
    assert!(delegator.contains("selected_database_accepts_existing_target_kind"));
    assert!(!delegator.contains("metadata"));
    let validator = body_only(&server, "validate_existing_target_with");
    assert_eq!(validator.matches("accepts_kind(kind)").count(), 1);
    assert!(validator.contains("DatabaseTargetKind::File"));
    assert!(validator.contains("DatabaseTargetKind::Directory"));
    assert!(validator.contains("DatabaseTargetKind::Other"));
}

#[test]
fn slice7c_physical_measurement_is_an_exact_selected_lifecycle_obligation() {
    let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let lifecycle_source = std::fs::read_to_string(manifest.join("src/kv/lifecycle.rs")).unwrap();
    let redb_source = std::fs::read_to_string(manifest.join("src/kv/redb/mod.rs")).unwrap();
    let lifecycle = syn::parse_file(&lifecycle_source).unwrap();
    let redb = syn::parse_file(&redb_source).unwrap();
    let expected = std::collections::BTreeSet::from([
        "accepts_existing_target_kind".to_owned(),
        "copy_closed".to_owned(),
        "create_copy_attempt".to_owned(),
        "destroy".to_owned(),
        "physical_bytes".to_owned(),
        "resolve_target".to_owned(),
        "validate_copy_source".to_owned(),
        "validate_create".to_owned(),
        "validate_open".to_owned(),
    ]);

    let trait_item = lifecycle
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Trait(item) if item.ident == "DatabaseLifecycle" => Some(item),
            _ => None,
        })
        .expect("DatabaseLifecycle trait");
    let trait_methods: std::collections::BTreeSet<_> = trait_item
        .items
        .iter()
        .filter_map(|item| match item {
            syn::TraitItem::Fn(method) => Some(method.sig.ident.to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(trait_methods, expected);

    let selected_impl = redb
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Impl(item)
                if item
                    .trait_
                    .as_ref()
                    .and_then(|(_, path, _)| path.segments.last())
                    .is_some_and(|segment| segment.ident == "DatabaseLifecycle")
                    && matches!(
                        item.self_ty.as_ref(),
                        syn::Type::Path(path)
                            if path.path.segments.last().is_some_and(|segment| segment.ident == "RedbDatabaseLifecycle")
                    ) =>
            {
                Some(item)
            }
            _ => None,
        })
        .expect("selected RedbDatabaseLifecycle impl");
    let impl_methods: std::collections::BTreeSet<_> = selected_impl
        .items
        .iter()
        .filter_map(|item| match item {
            syn::ImplItem::Fn(method) => Some(method.sig.ident.to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(impl_methods, expected);

    let physical = selected_impl
        .items
        .iter()
        .find_map(|item| match item {
            syn::ImplItem::Fn(method) if method.sig.ident == "physical_bytes" => Some(method),
            _ => None,
        })
        .expect("selected physical_bytes implementation");
    assert_eq!(physical.block.stmts.len(), 1);
    let syn::Stmt::Expr(syn::Expr::Call(call), None) = &physical.block.stmts[0] else {
        panic!("physical_bytes must be one direct neutral delegation");
    };
    let syn::Expr::Path(callee) = call.func.as_ref() else {
        panic!("physical_bytes delegate must be a path call");
    };
    assert_eq!(
        callee.path.segments.last().unwrap().ident,
        "measure_target_physical_bytes"
    );
    assert_eq!(call.args.len(), 1);

    assert_eq!(
        lifecycle_source
            .matches("SelectedDatabaseLifecycle::physical_bytes(&target)")
            .count(),
        1,
        "the public measurement must delegate exactly once through the selected lifecycle"
    );
}

#[test]
fn selected_database_owner_obligations_and_raw_maintenance_are_exact() {
    let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let owner_source = std::fs::read_to_string(manifest.join("src/kv/owner.rs")).unwrap();
    let redb_source = std::fs::read_to_string(manifest.join("src/kv/redb/mod.rs")).unwrap();
    let owner = syn::parse_file(&owner_source).unwrap();
    let redb = syn::parse_file(&redb_source).unwrap();
    let expected = std::collections::BTreeSet::from([
        "backend_measurements".to_owned(),
        "begin_read".to_owned(),
        "begin_write".to_owned(),
        "create".to_owned(),
        "maintain".to_owned(),
        "open".to_owned(),
    ]);

    let trait_item = owner
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Trait(item) if item.ident == "DatabaseOwner" => Some(item),
            _ => None,
        })
        .expect("DatabaseOwner trait");
    let trait_methods: std::collections::BTreeSet<_> = trait_item
        .items
        .iter()
        .filter_map(|item| match item {
            syn::TraitItem::Fn(method) => Some(method.sig.ident.to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(trait_methods, expected);

    let selected_impl = redb
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Impl(item)
                if item
                    .trait_
                    .as_ref()
                    .and_then(|(_, path, _)| path.segments.last())
                    .is_some_and(|segment| segment.ident == "DatabaseOwner")
                    && matches!(
                        item.self_ty.as_ref(),
                        syn::Type::Path(path)
                            if path.path.segments.last().is_some_and(|segment| segment.ident == "RedbDatabaseOwner")
                    ) =>
            {
                Some(item)
            }
            _ => None,
        })
        .expect("selected RedbDatabaseOwner impl");
    let impl_methods: std::collections::BTreeSet<_> = selected_impl
        .items
        .iter()
        .filter_map(|item| match item {
            syn::ImplItem::Fn(method) => Some(method.sig.ident.to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(impl_methods, expected);

    let mut storage_files = Vec::new();
    collect_rs_files(&manifest.join("src"), &mut storage_files);
    let raw_compact_sites: Vec<_> = storage_files
        .iter()
        .flat_map(|path| {
            let source = std::fs::read_to_string(path).unwrap();
            source
                .match_indices(".compact()")
                .map(move |(offset, _)| (path.clone(), offset))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        raw_compact_sites.len(),
        1,
        "raw backend compact ownership changed: {raw_compact_sites:?}"
    );
    assert_eq!(raw_compact_sites[0].0, manifest.join("src/kv/redb/mod.rs"));
    assert_eq!(
        redb_source
            .matches("self.inner.compact().map_err(io)")
            .count(),
        1,
        "selected adapter must own exactly one raw compact call with the reviewed error mapping"
    );

    let measurements = selected_impl
        .items
        .iter()
        .find_map(|item| match item {
            syn::ImplItem::Fn(method) if method.sig.ident == "backend_measurements" => Some(method),
            _ => None,
        })
        .expect("selected backend_measurements implementation");
    assert_eq!(measurements.block.stmts.len(), 1);
    let syn::Stmt::Expr(syn::Expr::Call(call), None) = &measurements.block.stmts[0] else {
        panic!("backend_measurements must be one direct selected-adapter delegation");
    };
    let syn::Expr::Path(callee) = call.func.as_ref() else {
        panic!("backend_measurements delegate must be a path call");
    };
    assert_eq!(
        callee.path.segments.last().unwrap().ident,
        "redb_backend_measurements"
    );
    assert_eq!(call.args.len(), 1);
}

#[test]
fn slice7d_public_maintenance_delegate_and_immediate_consumers_are_exact() {
    let db_source = include_str!("../src/db.rs");
    let maintain = method_body(db_source, "maintain");
    assert_eq!(
        maintain
            .matches("run_exclusive_maintenance_operation")
            .count(),
        1
    );
    assert_eq!(maintain.matches("DatabaseOwner::maintain").count(), 1);

    let compatibility = method_body(db_source, "compact_for_test");
    assert_eq!(compatibility.matches("self.maintain()?").count(), 1);
    for forbidden in [
        "run_exclusive_maintenance_operation",
        "DatabaseOwner::maintain",
        "owner.maintain",
    ] {
        assert!(
            !compatibility.contains(forbidden),
            "compatibility delegate bypassed public maintenance through `{forbidden}`"
        );
    }

    for (name, source) in [
        ("space_amp", include_str!("space_amp.rs")),
        ("stress_index", include_str!("stress_index.rs")),
    ] {
        assert_eq!(
            source.matches("db.maintain().unwrap()").count(),
            1,
            "{name} must contain its one immediate semantic maintenance call"
        );
        assert!(
            !source.contains("db.compact_for_test()"),
            "{name} retained the compatibility maintenance call"
        );
    }
}

#[test]
fn slice7c_measurement_consumers_and_metadata_exemptions_are_closed() {
    #[derive(Default)]
    struct Calls {
        physical: usize,
        lifecycle: usize,
        read_counters: usize,
        enclosing: Vec<String>,
        metadata_sites: std::collections::BTreeMap<String, usize>,
        symlink_metadata_sites: std::collections::BTreeMap<String, usize>,
        file: String,
    }

    fn count_token_ident(tokens: &str, wanted: &str) -> usize {
        let chars: Vec<_> = tokens.chars().collect();
        let mut count = 0;
        let mut index = 0;
        while index < chars.len() {
            if chars[index] == '"' {
                index += 1;
                while index < chars.len() {
                    if chars[index] == '\\' {
                        index += 2;
                    } else if chars[index] == '"' {
                        index += 1;
                        break;
                    } else {
                        index += 1;
                    }
                }
            } else if chars[index] == '_' || chars[index].is_alphabetic() {
                let start = index;
                index += 1;
                while index < chars.len() && (chars[index] == '_' || chars[index].is_alphanumeric())
                {
                    index += 1;
                }
                let ident = chars[start..index].iter().collect::<String>();
                let mut following = index;
                while following < chars.len() && chars[following].is_whitespace() {
                    following += 1;
                }
                if ident == wanted && following < chars.len() && chars[following] == '(' {
                    count += 1;
                }
            } else {
                index += 1;
            }
        }
        count
    }

    fn compact(text: &str) -> String {
        text.chars()
            .filter(|character| !character.is_whitespace())
            .collect()
    }

    fn token_call_sites(tokens: &str, wanted: &str) -> Vec<String> {
        let chars: Vec<_> = tokens.chars().collect();
        let mut sites = Vec::new();
        let mut index = 0;
        while index < chars.len() {
            if chars[index] == '"' {
                index += 1;
                while index < chars.len() {
                    if chars[index] == '\\' {
                        index += 2;
                    } else if chars[index] == '"' {
                        index += 1;
                        break;
                    } else {
                        index += 1;
                    }
                }
                continue;
            }
            if chars[index] != '_' && !chars[index].is_alphabetic() {
                index += 1;
                continue;
            }
            let ident_start = index;
            index += 1;
            while index < chars.len() && (chars[index] == '_' || chars[index].is_alphanumeric()) {
                index += 1;
            }
            if chars[ident_start..index].iter().collect::<String>() != wanted {
                continue;
            }
            let mut open = index;
            while open < chars.len() && chars[open].is_whitespace() {
                open += 1;
            }
            if open == chars.len() || chars[open] != '(' {
                continue;
            }
            let mut depth = 1;
            let mut close = open + 1;
            while close < chars.len() && depth != 0 {
                match chars[close] {
                    '(' => depth += 1,
                    ')' => depth -= 1,
                    _ => {}
                }
                close += 1;
            }
            assert_eq!(depth, 0, "unbalanced macro call to {wanted}");
            let mut start = ident_start;
            let mut before = ident_start;
            while before > 0 && chars[before - 1].is_whitespace() {
                before -= 1;
            }
            if before > 0 && chars[before - 1] == '.' {
                start = before - 1;
                while start > 0
                    && (chars[start - 1].is_alphanumeric()
                        || chars[start - 1] == '_'
                        || chars[start - 1] == '.'
                        || chars[start - 1].is_whitespace())
                {
                    start -= 1;
                }
            }
            sites.push(compact(&chars[start..close].iter().collect::<String>()));
            index = close;
        }
        sites
    }

    fn simple_expr(expr: &syn::Expr, at: &str) -> String {
        match expr {
            syn::Expr::Path(path) => path
                .path
                .segments
                .iter()
                .map(|segment| unraw(&segment.ident.to_string()))
                .collect::<Vec<_>>()
                .join("::"),
            syn::Expr::Field(field) => {
                let member = match &field.member {
                    syn::Member::Named(identifier) => unraw(&identifier.to_string()),
                    syn::Member::Unnamed(index) => index.index.to_string(),
                };
                format!("{}.{member}", simple_expr(&field.base, at))
            }
            syn::Expr::Reference(reference) => format!("&{}", simple_expr(&reference.expr, at)),
            syn::Expr::Paren(paren) => format!("({})", simple_expr(&paren.expr, at)),
            other => expr_shape(other).unwrap_or_else(|kind| {
                panic!("{at}: call-site argument uses unfingerprinted syntax `{kind}`")
            }),
        }
    }

    impl Calls {
        fn at(&self) -> String {
            format!(
                "{}:{}",
                self.file,
                self.enclosing
                    .last()
                    .map(String::as_str)
                    .unwrap_or("<module>")
            )
        }

        fn site(&self, call: String) -> String {
            format!(
                "{}:{call}",
                self.enclosing
                    .last()
                    .map(String::as_str)
                    .unwrap_or("<module>")
            )
        }

        fn record_metadata(&mut self, site: String) {
            *self.metadata_sites.entry(site).or_default() += 1;
        }

        fn record_symlink_metadata(&mut self, site: String) {
            *self.symlink_metadata_sites.entry(site).or_default() += 1;
        }
    }

    impl<'ast> syn::visit::Visit<'ast> for Calls {
        fn visit_item_fn(&mut self, item: &'ast syn::ItemFn) {
            self.enclosing.push(unraw(&item.sig.ident.to_string()));
            syn::visit::visit_item_fn(self, item);
            self.enclosing.pop();
        }

        fn visit_impl_item_fn(&mut self, item: &'ast syn::ImplItemFn) {
            self.enclosing.push(unraw(&item.sig.ident.to_string()));
            syn::visit::visit_impl_item_fn(self, item);
            self.enclosing.pop();
        }

        fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
            let is_cfg_test = item.attrs.iter().any(|attribute| {
                attribute.path().is_ident("cfg")
                    && attribute
                        .meta
                        .require_list()
                        .is_ok_and(|list| list.tokens.to_string() == "test")
            });
            if !is_cfg_test {
                syn::visit::visit_item_mod(self, item);
            }
        }

        fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
            if let syn::Expr::Path(path) = node.func.as_ref() {
                if let Some(segment) = path.path.segments.last() {
                    match unraw(&segment.ident.to_string()).as_str() {
                        "database_physical_bytes" => self.physical += 1,
                        "read_counters" => self.read_counters += 1,
                        "metadata" => {
                            let arguments = node
                                .args
                                .iter()
                                .map(|argument| simple_expr(argument, &self.at()))
                                .collect::<Vec<_>>()
                                .join(",");
                            let site = self.site(format!("metadata({arguments})"));
                            self.record_metadata(site);
                        }
                        "symlink_metadata" => {
                            let arguments = node
                                .args
                                .iter()
                                .map(|argument| simple_expr(argument, &self.at()))
                                .collect::<Vec<_>>()
                                .join(",");
                            let site = self.site(format!("symlink_metadata({arguments})"));
                            self.record_symlink_metadata(site);
                        }
                        _ => {}
                    }
                }
            }
            syn::visit::visit_expr_call(self, node);
        }

        fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
            match unraw(&node.method.to_string()).as_str() {
                "lifecycle_measurements" => self.lifecycle += 1,
                "metadata" => {
                    let site = self.site(format!(
                        "{}.metadata()",
                        simple_expr(&node.receiver, &self.at())
                    ));
                    self.record_metadata(site);
                }
                "symlink_metadata" => {
                    let site = self.site(format!(
                        "{}.symlink_metadata()",
                        simple_expr(&node.receiver, &self.at())
                    ));
                    self.record_symlink_metadata(site);
                }
                _ => {}
            }
            syn::visit::visit_expr_method_call(self, node);
        }

        fn visit_macro(&mut self, mac: &'ast syn::Macro) {
            let tokens = mac.tokens.to_string();
            self.physical += count_token_ident(&tokens, "database_physical_bytes");
            self.lifecycle += count_token_ident(&tokens, "lifecycle_measurements");
            self.read_counters += count_token_ident(&tokens, "read_counters");
            for call in token_call_sites(&tokens, "metadata") {
                let site = self.site(call);
                self.record_metadata(site);
            }
            for call in token_call_sites(&tokens, "symlink_metadata") {
                let site = self.site(call);
                self.record_symlink_metadata(site);
            }
            syn::visit::visit_macro(self, mac);
        }
    }

    let workspace = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let roots = [
        workspace.join("bench/graxbench/src"),
        workspace.join("bench/graxbench/examples"),
        workspace.join("crates/grax-storage/benches"),
        workspace.join("crates/grax-storage/tests"),
    ];
    let mut files = Vec::new();
    for root in &roots {
        collect_rs_files(root, &mut files);
    }
    let mut by_file = std::collections::BTreeMap::new();
    for file in files {
        let source = std::fs::read_to_string(&file).unwrap();
        let parsed = syn::parse_file(&source)
            .unwrap_or_else(|error| panic!("parse {}: {error}", file.display()));
        let relative = file
            .strip_prefix(workspace)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let mut calls = Calls {
            file: relative.clone(),
            ..Calls::default()
        };
        syn::visit::Visit::visit_file(&mut calls, &parsed);
        by_file.insert(relative, calls);
    }

    let nonzero_map = |field: fn(&Calls) -> usize| {
        by_file
            .iter()
            .filter_map(|(file, calls)| {
                let count = field(calls);
                (count != 0).then(|| (file.clone(), count))
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };

    const THIS_INVENTORY: &str = "crates/grax-storage/tests/phase_r_slice4b_closed_inventory.rs";
    let mut physical = nonzero_map(|calls| calls.physical);
    physical.remove(THIS_INVENTORY);
    physical.remove("crates/grax-storage/tests/phase_r_slice7c_measurements.rs");
    assert_eq!(
        physical,
        std::collections::BTreeMap::from([
            (
                "bench/graxbench/src/bin/imdb-incremental-unwind.rs".to_owned(),
                1
            ),
            ("bench/graxbench/src/bin/imdb-incremental.rs".to_owned(), 1),
            (
                "bench/graxbench/src/bin/imdb-load-rich-unwind.rs".to_owned(),
                1
            ),
            ("bench/graxbench/src/bin/imdb-load-rich.rs".to_owned(), 1),
            ("bench/graxbench/src/bin/imdb-load-unwind.rs".to_owned(), 1),
            ("bench/graxbench/src/bin/imdb-load.rs".to_owned(), 1),
            ("bench/graxbench/src/lib.rs".to_owned(), 1),
            ("crates/grax-storage/tests/stress_report.rs".to_owned(), 1),
        ]),
        "selected physical-measurement consumer inventory changed"
    );

    let mut lifecycle = nonzero_map(|calls| calls.lifecycle);
    lifecycle.remove(THIS_INVENTORY);
    lifecycle.remove("crates/grax-storage/tests/phase_r_slice7c_measurements.rs");
    assert_eq!(
        lifecycle,
        std::collections::BTreeMap::from([
            ("bench/graxbench/src/bin/db-space.rs".to_owned(), 1),
            ("bench/graxbench/src/bin/grax-load.rs".to_owned(), 1),
            (
                "crates/grax-storage/tests/phase_r_slice7d_maintenance.rs".to_owned(),
                3
            ),
            ("crates/grax-storage/tests/space_amp.rs".to_owned(), 1),
            ("crates/grax-storage/tests/stress_index.rs".to_owned(), 4),
        ]),
        "unified lifecycle-report consumer inventory changed"
    );

    let mut counter_callers = nonzero_map(|calls| calls.read_counters);
    counter_callers.remove(THIS_INVENTORY);
    assert_eq!(
        counter_callers,
        std::collections::BTreeMap::from([
            (
                "bench/graxbench/src/bin/adjacency-key-ceiling.rs".to_owned(),
                2
            ),
            (
                "bench/graxbench/src/bin/imdb-incremental-unwind.rs".to_owned(),
                2
            ),
            ("bench/graxbench/src/bin/imdb-incremental.rs".to_owned(), 2),
            (
                "bench/graxbench/src/bin/imdb-load-rich-unwind.rs".to_owned(),
                7
            ),
            ("bench/graxbench/src/bin/imdb-load-rich.rs".to_owned(), 7),
            ("bench/graxbench/src/bin/imdb-load-unwind.rs".to_owned(), 5),
            ("bench/graxbench/src/bin/imdb-load.rs".to_owned(), 5),
        ]),
        "physical-write counter caller inventory or sampling counts changed"
    );

    let site_map = |field: fn(&Calls) -> &std::collections::BTreeMap<String, usize>| {
        by_file
            .iter()
            .filter_map(|(file, calls)| {
                let sites = field(calls);
                (!sites.is_empty()).then(|| (file.clone(), sites.clone()))
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let sites = |values: &[&str]| {
        values
            .iter()
            .map(|value| ((*value).to_owned(), 1))
            .collect::<std::collections::BTreeMap<_, _>>()
    };

    let mut metadata = site_map(|calls| &calls.metadata_sites);
    metadata.remove(THIS_INVENTORY);
    assert_eq!(
        metadata,
        std::collections::BTreeMap::from([
            ("bench/graxbench/src/bin/gen-csv.rs".to_owned(), sites(&["main:metadata(&edges_path)", "main:metadata(&nodes_path)"])),
            ("bench/graxbench/src/bin/grax-read.rs".to_owned(), sites(&["read_bounded:file.metadata()"])),
            ("bench/graxbench/src/bin/grax-write.rs".to_owned(), sites(&["read_bounded:file.metadata()"])),
            (
                "crates/grax-storage/tests/phase_r_slice7c_measurements.rs".to_owned(),
                sites(&[
                    "directory_measurement_does_not_follow_an_external_alias:metadata(&outside)",
                    "live_measurements_use_the_admitted_canonical_target_behind_an_ancestor_alias:metadata(&canonical_path)",
                    "selected_redb_physical_bytes_match_the_live_file_length:metadata(&path)",
                    "windows_directory_measurement_does_not_follow_an_external_reparse_point:metadata(&outside)",
                ])
            ),
        ]),
        "an executable metadata call site, enclosing symbol, or measured expression is unclassified or changed"
    );
    let mut symlink_metadata = site_map(|calls| &calls.symlink_metadata_sites);
    symlink_metadata.remove(THIS_INVENTORY);
    assert_eq!(
        symlink_metadata,
        std::collections::BTreeMap::from([
            (
                "crates/grax-storage/tests/phase_r_slice7a_lifecycle.rs".to_owned(),
                sites(&["fifo_create_and_open_match_raw_redb_without_replacing_the_fifo:symlink_metadata(&grax)"])
            ),
            (
                "crates/grax-storage/tests/phase_r_slice7b_lifecycle.rs".to_owned(),
                sites(&[
                    "selected_copy_refuses_same_alias_and_wrong_kind_endpoints:alias.symlink_metadata()",
                    "selected_copy_refuses_same_alias_and_wrong_kind_endpoints:fifo.symlink_metadata()",
                    "selected_destroy_alias_of_a_live_database_reports_the_canonical_busy_identity:alias.symlink_metadata()",
                    "selected_destroy_refuses_fifo_without_replacing_or_unlinking_it:fifo.symlink_metadata()",
                    "selected_destroy_refuses_symlink_and_hardlink_spellings_without_unlinking_them:symlink_path.symlink_metadata()",
                ])
            ),
        ]),
        "an executable symlink-metadata call site, enclosing symbol, or measured expression is unclassified or changed"
    );

    let lifecycle_source =
        std::fs::read_to_string(workspace.join("crates/grax-storage/src/kv/lifecycle.rs")).unwrap();
    let lifecycle_ast = syn::parse_file(&lifecycle_source).unwrap();
    let signature = lifecycle_ast
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Fn(function) if function.sig.ident == "database_physical_bytes" => {
                assert!(matches!(function.vis, syn::Visibility::Public(_)));
                Some(&function.sig)
            }
            _ => None,
        })
        .expect("public database_physical_bytes function");
    assert!(signature.generics.params.is_empty());
    assert!(signature.generics.where_clause.is_none());
    assert_eq!(signature.inputs.len(), 1);
    let syn::FnArg::Typed(argument) = signature.inputs.first().unwrap() else {
        panic!("database_physical_bytes must have one typed path argument");
    };
    let syn::Type::ImplTrait(path_type) = argument.ty.as_ref() else {
        panic!("database_physical_bytes path must remain argument-position impl Trait");
    };
    assert_eq!(path_type.bounds.len(), 1);
    let syn::TypeParamBound::Trait(bound) = path_type.bounds.first().unwrap() else {
        panic!("database_physical_bytes path bound must remain AsRef<Path>");
    };
    let as_ref = bound.path.segments.last().unwrap();
    assert_eq!(as_ref.ident, "AsRef");
    let syn::PathArguments::AngleBracketed(arguments) = &as_ref.arguments else {
        panic!("database_physical_bytes AsRef bound must retain Path argument");
    };
    assert_eq!(arguments.args.len(), 1);
    let Some(syn::GenericArgument::Type(syn::Type::Path(path))) = arguments.args.first() else {
        panic!("database_physical_bytes AsRef bound must retain Path argument");
    };
    assert_eq!(path.path.segments.last().unwrap().ident, "Path");
    let syn::ReturnType::Type(_, output) = &signature.output else {
        panic!("database_physical_bytes must return Result<u64, StorageError>");
    };
    let syn::Type::Path(output) = output.as_ref() else {
        panic!("database_physical_bytes must return Result<u64, StorageError>");
    };
    let result = output.path.segments.last().unwrap();
    assert_eq!(result.ident, "Result");
    let syn::PathArguments::AngleBracketed(arguments) = &result.arguments else {
        panic!("database_physical_bytes must return Result<u64, StorageError>");
    };
    let output_types = arguments
        .args
        .iter()
        .map(|argument| match argument {
            syn::GenericArgument::Type(syn::Type::Path(path)) => {
                path.path.segments.last().unwrap().ident.to_string()
            }
            other => panic!(
                "unexpected database_physical_bytes result argument: {}",
                match other {
                    syn::GenericArgument::Lifetime(_) => "a lifetime",
                    syn::GenericArgument::Type(_) => "a non-path type",
                    syn::GenericArgument::Const(_) => "a const",
                    syn::GenericArgument::AssocType(_) => "an associated type",
                    syn::GenericArgument::AssocConst(_) => "an associated const",
                    syn::GenericArgument::Constraint(_) => "a constraint",
                    _ => "an unknown generic argument",
                }
            ),
        })
        .collect::<Vec<_>>();
    assert_eq!(output_types, ["u64", "StorageError"]);

    let read = |relative: &str| std::fs::read_to_string(workspace.join(relative)).unwrap();
    let counter = read("bench/graxbench/src/lib.rs");
    assert!(counter.contains("let db_bytes = read_database_bytes(db_path)?;"));
    assert!(counter.contains("device_write_bytes: device_sectors * 512,\n        db_bytes,"));
    assert!(counter.contains("after.db_bytes.checked_sub(before.db_bytes)"));
    for relative in [
        "bench/graxbench/src/bin/imdb-load.rs",
        "bench/graxbench/src/bin/imdb-load-unwind.rs",
        "bench/graxbench/src/bin/imdb-load-rich.rs",
        "bench/graxbench/src/bin/imdb-load-rich-unwind.rs",
    ] {
        assert!(read(relative).contains("\"db_bytes\": file_bytes"));
    }
    for relative in [
        "bench/graxbench/src/bin/imdb-incremental.rs",
        "bench/graxbench/src/bin/imdb-incremental-unwind.rs",
    ] {
        assert!(read(relative).contains("\"base_db_bytes\": base_bytes"));
    }
    let db_space = read("bench/graxbench/src/bin/db-space.rs");
    for binding in [
        "\"store_physical_bytes\": file_bytes,",
        "\"store_logical_bytes\": stored,",
        "\"redb_stored_bytes\": stored,",
        "let stored_per_edge = stored as f64 / edges as f64;",
        "\"store_physical_bytes\": file_bytes as f64 / edges as f64",
        "\"store_logical_bytes\": stored_per_edge,",
        "\"redb_stored_bytes\": stored_per_edge,",
    ] {
        assert!(
            db_space.contains(binding),
            "missing db-space binding {binding}"
        );
    }
    let grax_load = read("bench/graxbench/src/bin/grax-load.rs");
    for binding in [
        "\"store_physical_bytes\": file_bytes,",
        "\"store_logical_bytes\": stored,",
        "\"redb_stored_bytes\": stored,",
        "\"stored_bytes_per_element\": stored as f64 / (spec.nodes + spec.edges()) as f64",
    ] {
        assert!(
            grax_load.contains(binding),
            "missing grax-load binding {binding}"
        );
    }
}

/// The one-way product-layer dependency direction (Story 1's `PRODUCT_LAYER_ORDER`, over the
/// complete ten-crate/seven-layer graph -- previously only a six-crate subset), the closed
/// non-shipping-package boundary (`grax-testkit`/`xtask`/`graxbench`, previously unchecked
/// structurally), and the `redb`-only-for-`grax-storage` boundary (Phase R Slice 5 sub-slice 5g
/// Story 4, AC7-AC10), all hold in Cargo's own *resolved* dependency graph -- queried via `cargo
/// metadata`, never by hand-parsing `Cargo.toml`. This is deliberately not a manifest-text or even
/// manifest-TOML-structure check: `cargo metadata` already resolves `.workspace = true` inheritance
/// (including a dependency renamed at the *workspace* level, e.g. `[workspace.dependencies] raw =
/// { package = "redb" }` plus a member's `raw.workspace = true`), inline-table compactness/
/// formatting, and every `[target.'<cfg-expr>'.dependencies]` table (`grax-server`'s manifest
/// already has one, for `rustix`) -- so no TOML-syntax-level trick can hide a dependency from this
/// check the way even a real TOML parser over the raw manifest text still could (a workspace-level
/// rename is invisible from a member manifest alone).
#[test]
fn cargo_manifests_preserve_one_way_dependency_direction() {
    let packages = cargo_metadata_packages();

    let layer_of: std::collections::HashMap<&str, usize> = PRODUCT_LAYER_ORDER
        .iter()
        .enumerate()
        .flat_map(|(i, layer)| layer.iter().map(move |name| (*name, i)))
        .collect();

    for crate_name in product_packages() {
        let this_layer = layer_of[crate_name];
        let deps = normal_dependency_names(&packages, crate_name);
        for dep in &deps {
            if let Some(&dep_layer) = layer_of.get(dep.as_str()) {
                assert!(
                    dep_layer < this_layer,
                    "`{crate_name}` (layer {this_layer}) must not have a normal dependency on \
                     product crate `{dep}` (layer {dep_layer}) -- a product dependency must \
                     strictly decrease in layer index, rejecting both same-layer and \
                     reverse/upward edges in one relational check"
                );
            }
            assert!(
                !NON_SHIPPING_PACKAGES.contains(&dep.as_str()),
                "`{crate_name}` must never have a normal dependency on non-shipping package \
                 `{dep}`; found: {deps:?}"
            );
            if dep == "redb" {
                assert_eq!(
                    crate_name, "grax-storage",
                    "only grax-storage may have a normal dependency resolving to the `redb` \
                     package; found on `{crate_name}`"
                );
            }
        }
    }

    let traverse_deps = normal_dependency_names(&packages, "grax-traverse");
    assert!(
        traverse_deps.iter().any(|d| d == "grax-storage"),
        "grax-traverse must depend on grax-storage; found: {traverse_deps:?}"
    );

    let query_deps = normal_dependency_names(&packages, "grax-query");
    assert!(
        query_deps.iter().any(|d| d == "grax-traverse"),
        "grax-query must depend on grax-traverse; found: {query_deps:?}"
    );
    assert!(
        query_deps.iter().any(|d| d == "grax-storage"),
        "grax-query must depend on grax-storage; found: {query_deps:?}"
    );
}

/// Run `cargo metadata --no-deps` (restricting output to workspace member packages, not the full
/// external graph) and return its `packages` array.
///
/// The subprocess runs at most once per test process and every caller receives its own copy of the
/// same parsed result. The workspace's manifests do not change while a test binary runs, so this is
/// the same answer every call used to recompute; what it removes is one `cargo` subprocess per
/// classified file in the per-file sweeps below (`owning_product_crate(&product_crate_dirs(), ..)`,
/// `redb_local_key_for_or_literal`), which was the bulk of this binary's wall time and made it
/// scale with host load.
fn cargo_metadata_packages() -> Vec<serde_json::Value> {
    static PACKAGES: std::sync::OnceLock<Vec<serde_json::Value>> = std::sync::OnceLock::new();
    PACKAGES
        .get_or_init(|| {
            let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
            let output = std::process::Command::new(env!("CARGO"))
                .args(["metadata", "--format-version=1", "--no-deps"])
                .current_dir(manifest_dir)
                .output()
                .expect("failed to run `cargo metadata`");
            assert!(
                output.status.success(),
                "`cargo metadata` failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let value: serde_json::Value = serde_json::from_slice(&output.stdout)
                .unwrap_or_else(|e| panic!("`cargo metadata` produced invalid JSON: {e}"));
            value["packages"]
                .as_array()
                .expect("metadata.packages must be an array")
                .clone()
        })
        .clone()
}

/// The permitted Phase 5 internal-crate layer order (Phase R Slice 5 sub-slice 5g Story 1),
/// mirroring `xtask::feature_policy::LAYER_ORDER` exactly. Kept as an independent copy rather than a
/// cross-crate import: `xtask` is build tooling, not a product dependency any shipped crate --
/// including this test target -- should draw a normal or dev dependency from. If xtask's own layer
/// order ever changes, this copy must be updated too;
/// `workspace_membership_matches_the_closed_product_and_nonshipping_classification` below fails
/// immediately if the two lists' *combined membership* (this list plus `NON_SHIPPING_PACKAGES`)
/// ever stops matching the real workspace, catching the most likely class of drift (an
/// added/removed/renamed crate) even though it cannot detect a layer *reordering* that doesn't
/// change membership.
const PRODUCT_LAYER_ORDER: [&[&str]; 7] = [
    &["grax-core"],
    &["grax-wire", "grax-storage"],
    &["grax-topology"],
    &["grax-traverse", "grax-index"],
    &["grax-query"],
    &["grax"],
    &["grax-server", "grax-cli"],
];

/// M9-8: the Windows platform shim, a one-member classification outside both the layer order and
/// the non-shipping roots. It mirrors `xtask::feature_policy::SHIM`, and its boundary is pinned by
/// `windows_platform_shim_boundary_is_pinned`; the owner excluded its restoration.
const WINDOWS_PLATFORM_SHIM: &str = "fence-windows";

/// Recognized non-shipping tooling/test/benchmark roots, outside the layer order entirely.
const NON_SHIPPING_PACKAGES: [&str; 3] = ["grax-testkit", "xtask", "graxbench"];

fn product_packages() -> Vec<&'static str> {
    PRODUCT_LAYER_ORDER
        .iter()
        .flat_map(|layer| layer.iter().copied())
        .collect()
}

/// Every product crate's `(name, manifest directory)` pair, derived from Cargo metadata (Phase R
/// Slice 6 sub-slice 6f Story 1) -- the shared basis for both directory discovery
/// ([`all_product_crate_source_and_test_dirs`]) and file-to-crate classification
/// ([`owning_product_crate`]), so both stay consistent and `cargo metadata` is invoked at most once
/// per test rather than once per file. Covers all ten product crates (`PRODUCT_LAYER_ORDER`'s full
/// membership), not just the four that happen to host a fault-injection consumer today -- a consumer
/// appearing inside a product crate no prior sub-slice anticipated is still discovered.
fn product_crate_dirs() -> Vec<(String, std::path::PathBuf)> {
    let packages = cargo_metadata_packages();
    let products: std::collections::BTreeSet<&str> = product_packages().into_iter().collect();
    let mut out = Vec::new();
    for package in &packages {
        let name = package["name"]
            .as_str()
            .expect("package name must be a string");
        if !products.contains(name) {
            continue;
        }
        let manifest_path = std::path::Path::new(
            package["manifest_path"]
                .as_str()
                .expect("manifest_path must be a string"),
        );
        let crate_dir = manifest_path
            .parent()
            .expect("Cargo.toml must have a parent directory")
            .to_path_buf();
        out.push((name.to_string(), crate_dir));
    }
    out
}

/// Every `src`/`tests` directory that exists on disk for the given product crates (Phase R Slice 6
/// sub-slice 6f Story 1) -- a Cargo-metadata-derived population, not a fixed four/five-directory
/// literal.
fn all_product_crate_source_and_test_dirs(
    crate_dirs: &[(String, std::path::PathBuf)],
) -> Vec<std::path::PathBuf> {
    let mut dirs = Vec::new();
    for (_, crate_dir) in crate_dirs {
        for sub in ["src", "tests"] {
            let dir = crate_dir.join(sub);
            if dir.is_dir() {
                dirs.push(dir);
            }
        }
    }
    dirs.sort();
    dirs
}

/// Every `.rs` file that is genuinely part of a product crate's compiled module graph or a
/// Cargo-classified integration-test target (Phase R Slice 6 sub-slice 6f Story 1, round 1/round 2
/// review findings: population discovery must be Cargo-target classification, not a directory glob,
/// and every included target root -- not just each crate's assumed `lib.rs`/`main.rs` -- must itself
/// be walked via the module/cfg-aware [`walk_product_module_graph`], since an out-of-line module
/// reached from an integration test target (e.g. `tests/foo.rs`'s own `mod common;`) is otherwise
/// invisible. A directory glob cannot distinguish a real Cargo target from an unrelated file, and
/// cannot follow a custom `path = "..."` target override; this derivation can, and no longer assumes
/// [`product_crate_entry_files`]'s own `lib.rs`/`main.rs` naming convention -- every product-kind
/// target `cargo metadata` itself resolves (via [`is_product_target_kind`]) is walked from its own
/// `src_path`, in addition to every `kind == ["test"]` integration-test target. `#[cfg(test)]`-
/// ancestored code is deliberately included (unlike the production-source audit) -- this population
/// must include fault-injection code, which lives inside `#[cfg(test)]`.
fn all_product_crate_classified_files() -> Vec<std::path::PathBuf> {
    let packages = cargo_metadata_packages();
    let products: std::collections::BTreeSet<&str> = product_packages().into_iter().collect();
    let mut roots = Vec::new();

    for package in &packages {
        let name = package["name"]
            .as_str()
            .expect("package name must be a string");
        if !products.contains(name) {
            continue;
        }
        for target in package["targets"]
            .as_array()
            .expect("package.targets must be an array")
        {
            let kinds: Vec<&str> = target["kind"]
                .as_array()
                .expect("target.kind must be an array")
                .iter()
                .map(|k| k.as_str().expect("target kind must be a string"))
                .collect();
            let is_relevant = kinds == ["test"] || kinds.iter().any(|k| is_product_target_kind(k));
            if is_relevant {
                let src_path = target["src_path"]
                    .as_str()
                    .expect("target.src_path must be a string");
                roots.push(std::path::PathBuf::from(src_path));
            }
        }
    }

    let mut files = std::collections::BTreeSet::new();
    for root in &roots {
        files.extend(walk_product_module_graph(root, &mut |_, _, _| {}));
    }
    files.into_iter().collect()
}

/// The result of scanning a file population for real call-expression invocations of one associated
/// function name, distinguishing genuine consumer calls from calls excluded by qualifier (Phase R
/// Slice 6 sub-slice 6f Story 1/2, round 2 review finding: an excluded qualifier must itself be
/// pinned to an exact expected occurrence count and location, not silently accepted at any count).
struct CallConsumerScan {
    /// Files containing at least one real, non-excluded call.
    consumers: std::collections::BTreeSet<std::path::PathBuf>,
    /// Per-file count of calls that matched `fn_name` but were excluded by qualifier.
    excluded_occurrences: std::collections::BTreeMap<std::path::PathBuf, usize>,
}

/// Every file (from a given file list, not a directory) containing a real `syn::ExprCall` whose
/// callee path's last segment is `fn_name`, separately tracking calls whose callee path's
/// second-to-last segment is exactly `exclude_qualifier` (Phase R Slice 6 sub-slice 6f Story 1/2,
/// round 1 review finding: constructor discovery must be call-site-specific, not path-presence).
/// Unlike [`find_path_segment_consumers`] (which matches ANY path mention -- a `use` import, a type
/// reference, or a call -- and cannot distinguish a real invocation from a non-called reference), this
/// matches only an actual call expression, and can precisely exclude one specific *different* method
/// that happens to share the same final path segment (e.g.
/// `SelectedDatabaseOwner::create_with_fault_plan_for_test`, the neutral constructor's own internal
/// delegation inside `db.rs`) without excluding the whole file or crate it lives in -- a second,
/// unrelated real consumer added later in the same file is still caught as a genuine consumer.
/// `excluded_occurrences` lets the caller separately pin the excluded qualifier to an exact expected
/// count and location (round 2 review finding), rather than silently excluding an unbounded number of
/// matching calls.
fn find_call_consumers_excluding_qualifier(
    files: &[std::path::PathBuf],
    fn_name: &str,
    exclude_qualifier: Option<&str>,
) -> CallConsumerScan {
    struct Finder<'a> {
        fn_name: &'a str,
        exclude_qualifier: Option<&'a str>,
        file: &'a std::path::Path,
        found: bool,
        excluded_count: usize,
    }
    impl<'a> Finder<'a> {
        fn record_call(&mut self, segments: &[String]) {
            if segments.last().map(String::as_str) == Some(self.fn_name) {
                let qualifier = if segments.len() >= 2 {
                    Some(segments[segments.len() - 2].as_str())
                } else {
                    None
                };
                let excluded = matches!(
                    (qualifier, self.exclude_qualifier),
                    (Some(q), Some(x)) if q == x
                );
                if excluded {
                    self.excluded_count += 1;
                } else {
                    self.found = true;
                }
            }
        }
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
            if let Some(path) = callee_path(&node.func) {
                let segments: Vec<String> = path
                    .segments
                    .iter()
                    .map(|s| unraw(&s.ident.to_string()))
                    .collect();
                self.record_call(&segments);
            }
            syn::visit::visit_expr_call(self, node);
        }
        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            if let Some(exprs) = try_parse_macro_as_expr_list(node) {
                for expr in &exprs {
                    self.visit_expr(expr);
                }
            } else {
                let tokens_text = node.tokens.to_string();
                if macro_tokens_mention_ident_outside_string_literals(&tokens_text, self.fn_name) {
                    panic_on_unparseable_macro_mention(self.file, self.fn_name, &tokens_text);
                }
            }
        }
    }

    let mut consumers = std::collections::BTreeSet::new();
    let mut excluded_occurrences = std::collections::BTreeMap::new();
    for file in files {
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let mut finder = Finder {
            fn_name,
            exclude_qualifier,
            file,
            found: false,
            excluded_count: 0,
        };
        syn::visit::Visit::visit_file(&mut finder, &parsed);
        if finder.found {
            consumers.insert(file.clone());
        }
        if finder.excluded_count > 0 {
            excluded_occurrences.insert(file.clone(), finder.excluded_count);
        }
    }
    CallConsumerScan {
        consumers,
        excluded_occurrences,
    }
}

/// Classifies a file discovered under [`all_product_crate_source_and_test_dirs`]'s own directories
/// back to its owning product crate name, by longest-matching manifest-directory prefix (Phase R
/// Slice 6 sub-slice 6f Story 1).
fn owning_product_crate<'a>(
    crate_dirs: &'a [(String, std::path::PathBuf)],
    file: &std::path::Path,
) -> &'a str {
    crate_dirs
        .iter()
        .filter(|(_, dir)| file.starts_with(dir))
        .max_by_key(|(_, dir)| dir.components().count())
        .map(|(name, _)| name.as_str())
        .unwrap_or_else(|| {
            panic!(
                "`{}` is not under any known product crate directory",
                file.display()
            )
        })
}

/// Cargo target-kind classification (Phase R Slice 5 sub-slice 5g Story 1): fails closed on any
/// kind neither arm names, so a future Cargo target kind cannot silently become a product exemption
/// (or a silently-ignored product target) by omission.
fn is_product_target_kind(kind: &str) -> bool {
    match kind {
        "lib" | "bin" | "custom-build" | "proc-macro" | "cdylib" | "staticlib" | "dylib"
        | "rlib" => true,
        "test" | "example" | "bench" => false,
        other => panic!(
            "unrecognized cargo target kind `{other}` -- classify it as product or non-product in \
             `is_product_target_kind` before sub-slice 5g's audit can proceed"
        ),
    }
}

/// The complete workspace membership (Phase R Slice 5 sub-slice 5g Story 1, AC2) must equal exactly
/// the 10 product packages (across `PRODUCT_LAYER_ORDER`'s 7 layers) plus the 3 recognized
/// non-shipping roots and the Windows platform shim (M9-8) -- an added, removed, or renamed
/// workspace member fails until this classification is reviewed and updated, rather than silently
/// becoming (or ceasing to be) an audited product package.
#[test]
fn workspace_membership_matches_the_closed_product_and_nonshipping_classification() {
    let packages = cargo_metadata_packages();
    let actual: std::collections::BTreeSet<String> = packages
        .iter()
        .map(|p| {
            p["name"]
                .as_str()
                .expect("package.name must be a string")
                .to_owned()
        })
        .collect();

    let mut expected: std::collections::BTreeSet<String> =
        product_packages().into_iter().map(str::to_owned).collect();
    expected.extend(NON_SHIPPING_PACKAGES.iter().map(|s| s.to_string()));
    expected.insert(WINDOWS_PLATFORM_SHIM.to_owned());

    assert_eq!(
        actual, expected,
        "workspace membership diverged from the closed product/nonshipping classification -- an \
         added, removed, or renamed crate must be reviewed and reflected in PRODUCT_LAYER_ORDER, \
         NON_SHIPPING_PACKAGES or WINDOWS_PLATFORM_SHIM before this audit can proceed"
    );
}

/// M9-8: the Windows platform shim's boundary. Its only inbound workspace edge is `grax-storage`'s
/// normal dependency under `cfg(windows)`, it has no workspace dependencies of its own, it stays a
/// single-`lib` placeholder, and its name equals xtask feature-policy's `SHIM` (read as text).
#[test]
fn windows_platform_shim_boundary_is_pinned() {
    let workspace = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .unwrap();
    let policy = std::fs::read_to_string(workspace.join("xtask/src/feature_policy.rs")).unwrap();
    let shim_line = format!("pub const SHIM: &str = \"{WINDOWS_PLATFORM_SHIM}\";");
    assert_eq!(
        policy
            .lines()
            .filter(|line| line.trim() == shim_line)
            .count(),
        1,
        "xtask feature-policy's SHIM must name the same Windows platform shim"
    );

    let packages = cargo_metadata_packages();
    let members: std::collections::BTreeSet<&str> = packages
        .iter()
        .map(|p| p["name"].as_str().expect("package.name must be a string"))
        .collect();
    let shim = packages
        .iter()
        .find(|p| p["name"] == WINDOWS_PLATFORM_SHIM)
        .expect("`cargo metadata` must report the Windows platform shim");
    let targets: Vec<(&str, Vec<&str>)> = shim["targets"]
        .as_array()
        .expect("package.targets must be an array")
        .iter()
        .map(|target| {
            let kinds = target["kind"]
                .as_array()
                .expect("target.kind must be an array")
                .iter()
                .map(|kind| kind.as_str().expect("target kind must be a string"))
                .collect();
            (
                target["name"]
                    .as_str()
                    .expect("target.name must be a string"),
                kinds,
            )
        })
        .collect();
    assert_eq!(targets, [("fence_windows", vec!["lib"])]);
    let own_workspace_deps: Vec<&str> = shim["dependencies"]
        .as_array()
        .expect("package.dependencies must be an array")
        .iter()
        .filter_map(|dep| dep["name"].as_str())
        .filter(|name| members.contains(name))
        .collect();
    assert!(own_workspace_deps.is_empty(), "{own_workspace_deps:?}");

    let mut inbound = Vec::new();
    for package in &packages {
        for dep in package["dependencies"]
            .as_array()
            .expect("package.dependencies must be an array")
        {
            if dep["name"] == WINDOWS_PLATFORM_SHIM {
                inbound.push((
                    package["name"].as_str().unwrap_or_default().to_owned(),
                    dep["kind"].clone(),
                    dep["target"].clone(),
                    dep["optional"].clone(),
                ));
            }
        }
    }
    assert_eq!(
        inbound,
        [(
            "grax-storage".to_owned(),
            serde_json::Value::Null,
            serde_json::Value::from("cfg(windows)"),
            serde_json::Value::from(false),
        )]
    );
}

/// `graxbench`'s exact product-adjacent target shape (Phase R Slice 5 sub-slice 5g Story 1) -- its
/// one `lib`, 16 `bin`, and one `example` target, by name -- and its normal dependency on `redb` are
/// pinned. Any new bin/lib/example target or dependency-shape change fails until reviewed, so a new
/// entry point cannot silently inherit the `adjacency-key-ceiling` exception Story 5 pins by name.
/// `graxbench`'s 20 `test` targets are deliberately excluded from this comparison (via
/// `is_graxbench_shape_relevant_kind`, not a separate allowlist) -- routine test additions carry no
/// redb-boundary risk and are already uniformly classified as non-product by criterion 2 regardless
/// of count. `example` targets, though also non-product under criterion 2's general boundary, are
/// deliberately included here: this comparison pins graxbench's product-*adjacent* shape, and an
/// example can hold raw `redb` usage exactly like a bin can.
#[test]
fn graxbench_product_adjacent_target_and_dependency_shape_is_pinned() {
    let packages = cargo_metadata_packages();
    let graxbench = packages
        .iter()
        .find(|p| p["name"] == "graxbench")
        .expect("`cargo metadata` must report a `graxbench` package");

    let actual: std::collections::BTreeSet<(String, &'static str)> = graxbench["targets"]
        .as_array()
        .expect("package.targets must be an array")
        .iter()
        .flat_map(|target| {
            let name = target["name"]
                .as_str()
                .expect("target.name must be a string")
                .to_owned();
            target["kind"]
                .as_array()
                .expect("target.kind must be an array")
                .iter()
                .map(move |kind| {
                    let kind = kind.as_str().expect("target.kind entries must be strings");
                    (
                        name.clone(),
                        if is_graxbench_shape_relevant_kind(kind) {
                            kind_label(kind)
                        } else {
                            "non-product"
                        },
                    )
                })
        })
        .filter(|(_, label)| *label != "non-product")
        .collect();

    let expected: std::collections::BTreeSet<(String, &'static str)> = [
        ("graxbench", "lib"),
        ("adjacency-key-ceiling", "bin"),
        ("db-space", "bin"),
        ("gen-csv", "bin"),
        ("grax-edge-ceiling", "bin"),
        ("grax-load", "bin"),
        ("grax-read", "bin"),
        ("grax-serve", "bin"),
        ("grax-write", "bin"),
        ("imdb-incremental", "bin"),
        ("imdb-incremental-unwind", "bin"),
        ("imdb-load", "bin"),
        ("imdb-load-rich", "bin"),
        ("imdb-load-rich-unwind", "bin"),
        ("imdb-load-unwind", "bin"),
        ("imdb-read", "bin"),
        ("pair-probe", "bin"),
        ("probe-edge-creation", "example"),
    ]
    .into_iter()
    .map(|(name, kind)| (name.to_owned(), kind))
    .collect();

    assert_eq!(
        actual, expected,
        "graxbench's product-adjacent target shape changed -- a new bin/lib/example target must be \
         reviewed before it can be trusted the same way `adjacency-key-ceiling`'s own redb usage is"
    );

    let deps = normal_dependency_names(&packages, "graxbench");
    assert!(
        deps.iter().any(|d| d == "redb"),
        "graxbench must keep its normal redb dependency (adjacency-key-ceiling needs it to write \
         raw rows into tables Grax does not define); found: {deps:?}"
    );
}

/// Kinds relevant to `graxbench`'s pinned product-adjacent shape (Story 1 criterion 3): every
/// product kind per `is_product_target_kind`, plus `example` -- criterion 3 deliberately also pins
/// `graxbench`'s example target by name, unlike criterion 2's general product/non-product boundary
/// (where examples are non-product). Calling `is_product_target_kind` on every kind graxbench
/// reports still exercises its fail-closed panic for an unrecognized kind.
fn is_graxbench_shape_relevant_kind(kind: &str) -> bool {
    is_product_target_kind(kind) || kind == "example"
}

/// Maps a raw Cargo target-kind string already confirmed shape-relevant (via
/// `is_graxbench_shape_relevant_kind`) to a stable label used only by the pinned-shape comparison
/// above (collapses `lib`/`rlib`/`cdylib`/etc. variants that don't occur in this workspace today
/// into `"lib"`, since the pinned expectation only needs to distinguish "library" from "binary" from
/// "example" for `graxbench` specifically).
fn kind_label(kind: &str) -> &'static str {
    match kind {
        "lib" | "rlib" | "cdylib" | "staticlib" | "dylib" | "proc-macro" => "lib",
        "bin" => "bin",
        "custom-build" => "custom-build",
        "example" => "example",
        other => {
            unreachable!(
                "is_graxbench_shape_relevant_kind already classified `{other}` as relevant"
            )
        }
    }
}

/// The resolved *package* names (never a local rename) of every **normal** dependency (`kind ==
/// null` in `cargo metadata`'s own vocabulary -- excludes `"dev"`/`"build"`) the named workspace
/// member declares, across every target (`target` may be a platform `cfg` string or `null`;
/// normal-dependency status does not depend on which).
fn normal_dependency_names(packages: &[serde_json::Value], crate_name: &str) -> Vec<String> {
    let package = packages
        .iter()
        .find(|p| p["name"] == crate_name)
        .unwrap_or_else(|| panic!("`cargo metadata` has no package named `{crate_name}`"));
    package["dependencies"]
        .as_array()
        .expect("package.dependencies must be an array")
        .iter()
        .filter(|dep| dep["kind"].is_null())
        .map(|dep| {
            dep["name"]
                .as_str()
                .expect("dependency.name must be a string")
                .to_string()
        })
        .collect()
}

/// A product crate's real `.rs` file (Phase R Slice 5 sub-slice 5g Story 2a) declares this item's
/// attributes, whatever `syn::Item` variant it is. A wildcard arm returns `&[]` for any variant
/// `syn::Item`'s `#[non_exhaustive]` enum might add later -- finding no attributes grants no
/// `#[cfg(test)]` exemption, which fails closed (conservatively still production) rather than
/// silently exempting an item this function doesn't recognize.
fn item_attrs(item: &syn::Item) -> &[syn::Attribute] {
    match item {
        syn::Item::Const(i) => &i.attrs,
        syn::Item::Enum(i) => &i.attrs,
        syn::Item::ExternCrate(i) => &i.attrs,
        syn::Item::Fn(i) => &i.attrs,
        syn::Item::ForeignMod(i) => &i.attrs,
        syn::Item::Impl(i) => &i.attrs,
        syn::Item::Macro(i) => &i.attrs,
        syn::Item::Mod(i) => &i.attrs,
        syn::Item::Static(i) => &i.attrs,
        syn::Item::Struct(i) => &i.attrs,
        syn::Item::Trait(i) => &i.attrs,
        syn::Item::TraitAlias(i) => &i.attrs,
        syn::Item::Type(i) => &i.attrs,
        syn::Item::Union(i) => &i.attrs,
        syn::Item::Use(i) => &i.attrs,
        _ => &[],
    }
}

/// `true` only for the one reviewed test-exemption form, a bare `#[cfg(test)]` (Phase R Slice 5
/// sub-slice 5g Story 2a). Any other cfg expression that merely *mentions* `test`
/// (`#[cfg(not(test))]`, `#[cfg(any(test, feature = "x"))]`, ...) returns `false` and is therefore
/// treated conservatively as still-production by every caller of this function -- the sub-slice's
/// own fail-closed requirement for cfg-boundary exemptions.
fn is_exact_cfg_test(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        if !attr.path().is_ident("cfg") {
            return false;
        }
        // `parse_nested_meta` invokes the closure once per comma-separated predicate inside
        // `cfg(..)`. Counting them (not just tracking the last) rejects a hypothetical
        // multi-predicate `#[cfg(test, other)]` -- not valid Rust today (`cfg` takes exactly one
        // predicate), so unreachable in practice, but a fail-closed audit should not depend on that
        // remaining true by accident of a last-write-wins bug.
        let mut nested_count = 0;
        let mut is_bare_test = false;
        let parsed = attr.parse_nested_meta(|meta| {
            nested_count += 1;
            is_bare_test = meta.path.is_ident("test") && meta.input.is_empty();
            Ok(())
        });
        parsed.is_ok() && nested_count == 1 && is_bare_test
    })
}

/// Resolves an out-of-line `mod mod_name;` declaration (Phase R Slice 5 sub-slice 5g Story 2a),
/// returning the resolved file plus rustc's own post-resolution directory state for it (`new_path`,
/// `new_pending_relative` -- see [`ModuleGraphWalker`]'s doc comment for what these mean and the six
/// empirical `rustc --edition 2021 --crate-type lib` fixtures that pinned this exact model, after two
/// earlier, simpler models each failed a fixture this pass didn't originally write).
///
/// - A `#[path = "..."]` override is joined against `path` directly (`path.join(s.value())`),
///   **ignoring any pending relative segment** -- this is what makes `#[path]` at the very top of a
///   *flat* out-of-line file (e.g. inside `bootstrap.rs`, itself `src/bootstrap.rs`) resolve against
///   `src/`, not `src/bootstrap/` (`bootstrap`'s still-pending, not-yet-folded segment). The new
///   state is `new_path = resolved.parent()`, `new_pending_relative = None` -- per Rust's own "a
///   `#[path]` file is treated as though it were a `mod.rs`" rule, its own further un-annotated
///   children resolve relative to *its own* real parent directory, no deferred fold.
/// - Absent an override, the fallback tries `children_dir/mod_name.rs` (flat) then
///   `children_dir/mod_name/mod.rs` (nested), where `children_dir` is `path` with any pending
///   relative already folded in (the caller computes this via
///   [`ModuleGraphWalker::current_children_dir`]). The flat form defers the fold one level further
///   (`new_path = children_dir` unchanged, `new_pending_relative = Some(mod_name)`); the nested form
///   folds immediately (`new_path = children_dir.join(mod_name)`, `new_pending_relative = None`),
///   matching how a real `mod.rs` behaves.
///
/// Panics naming both fallback candidates if neither exists and no override is present -- an
/// unresolvable module declaration must be fixed or given a reviewed `#[path]` attribute before
/// sub-slice 5g's audit can proceed, not silently skipped. Also panics if a `#[path]` override names
/// a file that does not exist, rather than deferring to `enter_file`'s generic read failure.
fn resolve_mod_file_path(
    attrs: &[syn::Attribute],
    path: &std::path::Path,
    children_dir: &std::path::Path,
    mod_name: &str,
) -> (std::path::PathBuf, std::path::PathBuf, Option<String>) {
    for attr in attrs {
        if attr.path().is_ident("path") {
            if let syn::Meta::NameValue(nv) = &attr.meta {
                if let syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(s),
                    ..
                }) = &nv.value
                {
                    let resolved = path.join(s.value());
                    if !resolved.is_file() {
                        panic!(
                            "`#[path = \"{}\"]` on `mod {mod_name};` under `{}` does not name a real \
                             file (resolved to `{}`) -- fix the override before sub-slice 5g's audit \
                             can proceed",
                            s.value(),
                            path.display(),
                            resolved.display()
                        );
                    }
                    let new_path = resolved
                        .parent()
                        .unwrap_or_else(|| {
                            panic!("`{}` has no parent directory", resolved.display())
                        })
                        .to_path_buf();
                    return (resolved, new_path, None);
                }
            }
        }
    }
    let flat = children_dir.join(format!("{mod_name}.rs"));
    if flat.is_file() {
        return (flat, children_dir.to_path_buf(), Some(mod_name.to_string()));
    }
    let nested = children_dir.join(mod_name).join("mod.rs");
    if nested.is_file() {
        return (nested, children_dir.join(mod_name), None);
    }
    panic!(
        "cannot resolve `mod {mod_name};` under `{}` to `{}`, `{}`, or a `#[path]` override -- fix \
         the module declaration or add a reviewed `#[path]` attribute before sub-slice 5g's audit \
         can proceed",
        children_dir.display(),
        flat.display(),
        nested.display()
    );
}

/// Walks a product crate's module graph (Phase R Slice 5 sub-slice 5g Story 2a), following
/// out-of-line `mod x;` declarations (crossing into the resolved file) and inline `mod x { .. }`
/// declarations (recursing in place), while tracking `#[cfg(test)]` ancestry (via
/// [`is_exact_cfg_test`]) down to every individual **item** at any nesting depth. Overrides only
/// `visit_item`: non-`Mod` items fall through to `syn::visit::visit_item`'s full default recursion
/// (function bodies, impls, nested items, macros, ...), so a later consumer's own
/// path/type/macro-focused `Visit` composes with this walker rather than needing to re-implement
/// file-crossing and cfg-ancestry itself.
///
/// **Directory-resolution model, mirroring rustc's own `Directory { path, ownership }` (verified
/// empirically against real `rustc --edition 2021 --crate-type lib` over six disposable fixtures, in
/// this pass's own scratch directory -- not assumed from prose, which cost two earlier, simpler
/// models a real bug each):** `path_stack` tracks the base directory a `#[path]` override resolves
/// against; `pending_relative_stack` tracks a *deferred* module-name segment that only a *flat*
/// out-of-line file (`name.rs`, not `name/mod.rs`) leaves un-folded. The two forms of resolution
/// therefore agree everywhere **except** right at the top of a freshly-entered flat file, where
/// `#[path]` uses `path` directly (ignoring the pending segment) while an ordinary child folds it in
/// first (see [`current_children_dir`](Self::current_children_dir)). Crossing *any* inline `mod {
/// .. }` immediately folds a pending segment into `path_stack` and clears it -- from that point on,
/// until the next flat-file crossing, both forms agree.
///
/// **Known scope boundary, deliberately not covered by this walker:** `#[cfg(test)]` on a
/// *statement* (e.g. `grax-cli/src/remote_backend.rs`'s `#[cfg(test)]
/// fire_after_first_body_byte_hook_for_test();`), a struct-expression *field*
/// (`RemoteRequestOwner::new`'s `#[cfg(test)] shutdown_call_count_for_test: ...`), or an *impl/trait
/// item* (`embedded_backend.rs`'s `with_transaction`, `statement_control.rs`'s several `#[cfg(test)]`
/// methods) is invisible to this walker -- all real, confirmed-by-grep patterns in the product
/// population, contrary to this pass's original assumption that every `#[cfg(test)]` use gates a
/// `mod`. Extending ancestry tracking to that granularity is a distinct, non-trivial mechanism
/// (overriding `visit_stmt`/`visit_expr_call`/`visit_field_value`/`visit_impl_item_fn` and similar,
/// each needing its own falsification fixtures) that would push this already-architectural solo pass
/// past a reviewable size; it is deferred to whichever later pass (Story 3, Pass 4, or beyond) first
/// needs to scan inside a function body, impl, or struct expression for a forbidden pattern that
/// could legitimately appear in test-only code. Until then, such a statement/field/impl-item is
/// reported with its *enclosing item's* ancestry (i.e. conservatively as production, never as
/// spuriously exempted) -- fail-closed, not a hole.
struct ModuleGraphWalker<'a> {
    file_stack: Vec<std::path::PathBuf>,
    path_stack: Vec<std::path::PathBuf>,
    pending_relative_stack: Vec<Option<String>>,
    cfg_test_stack: Vec<bool>,
    visited_files: std::collections::BTreeSet<std::path::PathBuf>,
    on_item: &'a mut dyn FnMut(&std::path::Path, bool, &syn::Item),
}

impl ModuleGraphWalker<'_> {
    fn current_file(&self) -> std::path::PathBuf {
        self.file_stack
            .last()
            .expect("file_stack always has the entry file")
            .clone()
    }

    fn current_path(&self) -> std::path::PathBuf {
        self.path_stack
            .last()
            .expect("path_stack always has the entry path")
            .clone()
    }

    fn current_pending_relative(&self) -> Option<String> {
        self.pending_relative_stack
            .last()
            .expect("pending_relative_stack always has a root frame")
            .clone()
    }

    /// The real directory an *ordinary* (non-`#[path]`) out-of-line child resolves against: `path`
    /// with any pending flat-file segment folded in. A `#[path]` override instead uses
    /// [`current_path`](Self::current_path) directly, ignoring the pending segment -- see
    /// [`resolve_mod_file_path`]'s doc comment.
    fn current_children_dir(&self) -> std::path::PathBuf {
        match self.current_pending_relative() {
            Some(name) => self.current_path().join(name),
            None => self.current_path(),
        }
    }

    fn current_cfg_test(&self) -> bool {
        *self
            .cfg_test_stack
            .last()
            .expect("cfg_test_stack always has a root frame")
    }

    /// `new_path`/`new_pending_relative` are the post-resolution directory state for `path` (see
    /// [`resolve_mod_file_path`]'s doc comment for how each branch computes them) -- computed by the
    /// caller since the correct values differ by how `path` was reached.
    fn enter_file(
        &mut self,
        path: &std::path::Path,
        new_path: std::path::PathBuf,
        new_pending_relative: Option<String>,
        cfg_test: bool,
    ) {
        self.visited_files.insert(path.to_path_buf());
        self.file_stack.push(path.to_path_buf());
        self.path_stack.push(new_path);
        self.pending_relative_stack.push(new_pending_relative);
        self.cfg_test_stack.push(cfg_test);

        let source = std::fs::read_to_string(path)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", path.display()));
        syn::visit::visit_file(self, &parsed);

        self.cfg_test_stack.pop();
        self.pending_relative_stack.pop();
        self.path_stack.pop();
        self.file_stack.pop();
    }
}

impl<'ast> syn::visit::Visit<'ast> for ModuleGraphWalker<'_> {
    fn visit_item(&mut self, item: &'ast syn::Item) {
        let this_cfg_test = self.current_cfg_test() || is_exact_cfg_test(item_attrs(item));
        let current_file = self.current_file();
        (self.on_item)(&current_file, this_cfg_test, item);

        let syn::Item::Mod(m) = item else {
            syn::visit::visit_item(self, item);
            return;
        };

        let mod_name = unraw(&m.ident.to_string());
        match &m.content {
            Some(_) => {
                // Any inline crossing immediately folds a pending flat-file segment into
                // `path_stack` (mirroring rustc's own directory-folding rule) and extends by this
                // inline module's own name.
                let folded = self.current_children_dir().join(&mod_name);
                self.path_stack.push(folded);
                self.pending_relative_stack.push(None);
                self.cfg_test_stack.push(this_cfg_test);
                syn::visit::visit_item_mod(self, m);
                self.cfg_test_stack.pop();
                self.pending_relative_stack.pop();
                self.path_stack.pop();
            }
            None => {
                let path = self.current_path();
                let children_dir = self.current_children_dir();
                let (resolved, new_path, new_pending_relative) =
                    resolve_mod_file_path(&m.attrs, &path, &children_dir, &mod_name);
                self.enter_file(&resolved, new_path, new_pending_relative, this_cfg_test);
            }
        }
    }
}

/// The sole entry point into [`ModuleGraphWalker`]: walks every item reachable from `entry`,
/// invoking `on_item(file, cfg_test, item)` once per item, and returns every file actually visited.
/// The crate root is inherently "already folded" (like a real `mod.rs`), so it starts with no
/// pending relative segment.
fn walk_product_module_graph(
    entry: &std::path::Path,
    on_item: &mut dyn FnMut(&std::path::Path, bool, &syn::Item),
) -> std::collections::BTreeSet<std::path::PathBuf> {
    let mut walker = ModuleGraphWalker {
        file_stack: Vec::new(),
        path_stack: Vec::new(),
        pending_relative_stack: Vec::new(),
        cfg_test_stack: Vec::new(),
        visited_files: std::collections::BTreeSet::new(),
        on_item,
    };
    let entry_dir = entry
        .parent()
        .unwrap_or_else(|| panic!("`{}` has no parent directory", entry.display()))
        .to_path_buf();
    walker.enter_file(entry, entry_dir, None, false);
    walker.visited_files
}

/// The ten product crates' `src/` roots and entry file(s) (Phase R Slice 5 sub-slice 5g Story 1's
/// closed population). `grax-cli` is the one crate with two independent entry points (`lib.rs` and
/// `main.rs`); every other product crate ships only a library.
fn product_crate_entry_files() -> Vec<(&'static str, Vec<std::path::PathBuf>)> {
    let workspace_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("grax-storage's manifest dir has a parent")
        .parent()
        .expect("crates/ has a parent")
        .to_path_buf();
    product_packages()
        .into_iter()
        .map(|name| {
            let src = workspace_root.join("crates").join(name).join("src");
            let mut entries = vec![src.join("lib.rs")];
            let main_rs = src.join("main.rs");
            if main_rs.is_file() {
                entries.push(main_rs);
            }
            (name, entries)
        })
        .collect()
}

/// Phase R Slice 5 sub-slice 5g Story 2a, AC1: every `.rs` file under a product crate's `src/` tree
/// must be reachable by following that crate's own module graph from its entry file(s) -- a file
/// that exists on disk but is never `mod`-included anywhere is invisible to every AST-based redb
/// check this sub-slice performs, so it fails here by name instead.
#[test]
fn product_module_graphs_reach_every_source_file_with_no_unclassified_survivor() {
    for (crate_name, entries) in product_crate_entry_files() {
        let mut visited = std::collections::BTreeSet::new();
        for entry in &entries {
            visited.extend(walk_product_module_graph(entry, &mut |_, _, _| {}));
        }

        let src_dir = entries[0]
            .parent()
            .expect("entry file has a parent directory")
            .to_path_buf();
        let mut on_disk = Vec::new();
        collect_rs_files(&src_dir, &mut on_disk);
        let on_disk: std::collections::BTreeSet<_> = on_disk.into_iter().collect();

        assert_eq!(
            visited, on_disk,
            "`{crate_name}`'s module graph does not reach exactly the `.rs` files under its `src/` \
             tree -- an unresolved `mod` declaration or an unclassified file must be fixed before \
             sub-slice 5g's audit can proceed"
        );
    }
}

/// Removes a fixture's temp directory on drop -- including on an assertion panic, since `Drop` runs
/// during unwinding -- so a failing test doesn't leak temp directories the way a success-path-only
/// `remove_dir_all` call would (Phase R Slice 5 sub-slice 5g Story 2a).
struct FixtureDirGuard(std::path::PathBuf);

impl Drop for FixtureDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Writes `contents` to a fresh temp file under a fresh temp directory unique to this test process
/// and invocation (Phase R Slice 5 sub-slice 5g Story 2a's falsification fixtures) and returns its
/// path plus a guard that removes the directory on drop, so fixtures are walked through the real,
/// disk-backed `walk_product_module_graph` entry point rather than a parallel in-memory-only
/// shortcut.
fn write_fixture_file(tag: &str, contents: &str) -> (std::path::PathBuf, FixtureDirGuard) {
    let dir = std::env::temp_dir().join(format!(
        "grax-storage-5g-p2-fixture-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("failed to create fixture directory");
    let path = dir.join("lib.rs");
    std::fs::write(&path, contents).expect("failed to write fixture file");
    (path, FixtureDirGuard(dir))
}

/// Writes an additional file at `relative_path` (e.g. `"tests.rs"` or `"a/inline_holder/renamed.rs"`
/// -- intermediate directories are created as needed) under a fixture directory already created by
/// [`write_fixture_file`] -- used only by fixtures that need a second, out-of-line file to prove
/// cross-file behavior.
fn write_fixture_sibling(dir_guard: &FixtureDirGuard, relative_path: &str, contents: &str) {
    let target = dir_guard.0.join(relative_path);
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent).expect("failed to create fixture sibling directory");
    }
    std::fs::write(target, contents).expect("failed to write fixture sibling file");
}

/// Phase R Slice 5 sub-slice 5g Story 2a, AC2/AC3: `#[cfg(test)]` ancestry propagates down through
/// multiple inline-module levels to an item with no attribute of its own, and across an out-of-line
/// `mod tests;` file boundary (the real pattern used by e.g. `grax-server/src/lib.rs`'s `#[cfg(test)]
/// mod phase5_gate;` and `grax-storage/src/kv/redb/mod.rs`'s `#[cfg(test)] mod ordering_tests;`); a
/// sibling item outside any `#[cfg(test)]` ancestor's subtree is unaffected; and cfg expressions
/// that merely mention `test` without being the exact bare form grant no exemption at all.
#[test]
fn module_graph_walker_bounds_nested_cfg_test_ancestry_and_rejects_lookalike_cfg_forms() {
    let (path, guard) = write_fixture_file(
        "nested-cfg-test",
        r#"
        #[cfg(test)]
        mod outer {
            mod inner {
                fn deeply_nested_test_fn() {}
            }
        }

        mod sibling {
            fn production_fn() {}
        }

        #[cfg(not(test))]
        mod lookalike_not_test {
            fn not_test_fn() {}
        }

        #[cfg(any(test, feature = "x"))]
        mod lookalike_any_test {
            fn any_test_fn() {}
        }

        #[cfg(test)]
        mod cross_file_tests;
        "#,
    );
    write_fixture_sibling(
        &guard,
        "cross_file_tests.rs",
        "fn cross_file_test_fn() {}\n",
    );

    let mut cfg_test_by_fn = std::collections::BTreeMap::new();
    walk_product_module_graph(&path, &mut |_, cfg_test, item| {
        if let syn::Item::Fn(f) = item {
            cfg_test_by_fn.insert(f.sig.ident.to_string(), cfg_test);
        }
    });

    assert_eq!(
        cfg_test_by_fn.get("deeply_nested_test_fn"),
        Some(&true),
        "an item nested two inline-module levels under a #[cfg(test)] ancestor must be exempted \
         without carrying its own attribute"
    );
    assert_eq!(
        cfg_test_by_fn.get("production_fn"),
        Some(&false),
        "a sibling item outside the #[cfg(test)] ancestor's subtree must not be exempted"
    );
    assert_eq!(
        cfg_test_by_fn.get("not_test_fn"),
        Some(&false),
        "#[cfg(not(test))] must grant no exemption -- it is not the exact reviewed bare form"
    );
    assert_eq!(
        cfg_test_by_fn.get("any_test_fn"),
        Some(&false),
        "#[cfg(any(test, feature = \"x\"))] must grant no exemption -- it is not the exact reviewed \
         bare form"
    );
    assert_eq!(
        cfg_test_by_fn.get("cross_file_test_fn"),
        Some(&true),
        "an item in a file reached via an out-of-line `#[cfg(test)] mod cross_file_tests;` \
         declaration must be exempted -- ancestry must cross the file boundary, not just inline \
         nesting within one file"
    );
}

/// A minimal `syn::visit::Visit` that collects every identifier reached by full default recursion,
/// used only by this pass's falsification fixtures to prove comments and string-literal contents
/// never become identifiers (Phase R Slice 5 sub-slice 5g Story 2a, AC4).
#[derive(Default)]
struct IdentCollector {
    idents: Vec<String>,
}

impl<'ast> syn::visit::Visit<'ast> for IdentCollector {
    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        self.idents.push(unraw(&ident.to_string()));
    }
}

/// Phase R Slice 5 sub-slice 5g Story 2a, AC4: a `redb`-mentioning `//` comment and a
/// `redb`-mentioning string literal are both non-events to the AST -- `"redb"` never appears among
/// the identifiers a full-recursion visitor collects from either. A positive-control fixture
/// (`use redb::Database;`) does produce `"redb"`, proving the negative assertions above are
/// meaningful rather than vacuously true (e.g. because the collector itself were broken).
#[test]
fn module_graph_walker_treats_comments_and_string_literals_as_non_events() {
    let (negative, _negative_guard) = write_fixture_file(
        "comment-and-string",
        r#"
        // redb::Database should never be treated as a path reference -- this is just a comment.
        fn foo() {
            let s = "redb::Database";
            let _ = s;
        }
        "#,
    );
    let mut negative_idents = Vec::new();
    walk_product_module_graph(&negative, &mut |_, _, item| {
        let mut collector = IdentCollector::default();
        syn::visit::Visit::visit_item(&mut collector, item);
        negative_idents.extend(collector.idents);
    });
    assert!(
        !negative_idents.iter().any(|i| i == "redb"),
        "a `redb` mention inside a comment or string literal must never appear as a collected \
         identifier, got: {negative_idents:?}"
    );

    let (positive, _positive_guard) =
        write_fixture_file("positive-control", "use redb::Database;\n");
    let mut positive_idents = Vec::new();
    walk_product_module_graph(&positive, &mut |_, _, item| {
        let mut collector = IdentCollector::default();
        syn::visit::Visit::visit_item(&mut collector, item);
        positive_idents.extend(collector.idents);
    });
    assert!(
        positive_idents.iter().any(|i| i == "redb"),
        "the positive-control fixture must produce `redb` as a collected identifier, or the \
         negative assertion above would be vacuously true; got: {positive_idents:?}"
    );
}

/// Phase R Slice 5 sub-slice 5g Story 2a, AC4: an aliased import (`use ... as SomethingElse;`) is
/// still resolvable back to its real imported *last path segment* via the pre-existing
/// `collect_use_renames` helper, proving this story's walker composes with that pre-existing
/// alias-resolution infrastructure. **Scope note, not overclaimed:** `collect_use_renames` records
/// only the renamed segment's own identifier (`RedbThing`), not the full prefixed path
/// (`some::real::path::RedbThing`) -- so this proves a rename to an unrelated local name is still
/// traceable back to its real segment *when that segment's own name is what a later consumer scans
/// for* (e.g. `RedbThing`, or `redb` itself as in `use redb::Database as D;`, where the immediate
/// segment being renamed is `Database`, not `redb` -- Story 3, Pass 4, would need the full path
/// prefix for that case, which this helper does not retain).
#[test]
fn module_graph_walker_composes_with_existing_use_rename_resolution() {
    let (path, _guard) = write_fixture_file(
        "alias-import",
        "use some::real::path::RedbThing as NotRedbAtAll;\n",
    );

    let mut renames = std::collections::HashMap::new();
    walk_product_module_graph(&path, &mut |_, _, item| {
        if let syn::Item::Use(u) = item {
            collect_use_renames(&[], &u.tree, &mut renames);
        }
    });

    let resolved = renames.get(&(Vec::new(), "NotRedbAtAll".to_string()));
    assert_eq!(
        resolved,
        Some(&vec!["RedbThing".to_string()]),
        "the alias `NotRedbAtAll` must resolve back to its real imported segment `RedbThing`, got: \
         {renames:?}"
    );
}

/// Phase R Slice 5 sub-slice 5g Story 2a: a `#[path]` override nested inside an *inline* `mod { .. }`
/// block, itself inside a *flat* out-of-line file (not `mod.rs`), resolves against the accumulated
/// `<flat file's module name>/<inline module name>/` directory -- **not** the flat file's own real
/// parent directory, unlike a top-level `#[path]` in that same flat file (see
/// [`ModuleGraphWalker`]'s doc comment for why these two cases differ). This was a real bug found by
/// review (round 1, finding 4) in an earlier version of this pass's directory-tracking model;
/// confirmed against real `rustc --edition 2021 --crate-type lib` before being fixed here, and now
/// pinned as executable evidence so a future refactor of this walker cannot silently regress it.
#[test]
fn module_graph_walker_resolves_path_override_nested_in_inline_mod_within_a_flat_file() {
    let (path, guard) = write_fixture_file("path-in-inline-in-flat", "mod a;\n");
    write_fixture_sibling(
        &guard,
        "a.rs",
        r#"
        mod inline_holder {
            #[path = "renamed.rs"]
            mod c;
            pub use c::g;
        }
        "#,
    );
    // Per the accumulated-directory model: crate root has no pending relative, `mod a;` (flat) defers
    // "a", then the inline `mod inline_holder` folds it in and extends by its own name -- so `c`'s
    // `#[path]` override must resolve against `<fixture dir>/a/inline_holder/renamed.rs`, not
    // `<fixture dir>/inline_holder/renamed.rs` (which an earlier, buggy model produced).
    write_fixture_sibling(&guard, "a/inline_holder/renamed.rs", "pub fn g() {}\n");

    let visited = walk_product_module_graph(&path, &mut |_, _, _| {});

    let expected_target = guard.0.join("a/inline_holder/renamed.rs");
    assert!(
        visited.contains(&expected_target),
        "expected the walker to reach `{}` (the correct accumulated-directory resolution), but it \
         visited: {visited:?}",
        expected_target.display()
    );
}

/// Every macro invocation name found across the whole audited production population by manual audit
/// before this test existed (Phase R Slice 5 sub-slice 5g Story 2b), derived via a temporary scratch
/// scan (see the pass's own plan document deviation log) and cross-referenced against real call
/// sites: `open`/`open_extended`/`borrowed`/`fixed8`/`scalar`/`stored_bytes`/`utf8`/`prior`/`insert`
/// are local `macro_rules!` macros defined and used in `kv/redb/mod.rs` (the selected implementation
/// file); `apply` is a local `macro_rules!` in `grax-server/bootstrap/resolver.rs`; `params` is a
/// local `macro_rules!` in `grax/src/lib.rs`; `id_newtype`/`schema_registry`/
/// `all_wire_error_codes_exhaustive` are other local `macro_rules!` invocations; `assert_not_impl`/
/// `assert_ranges`/`insert_fixture` are the pre-existing precedent's own local `macro_rules!` test
/// helpers (see `KNOWN_ITEM_MACRO_INVOCATIONS`'s doc comment); `join`/`select`/`pin` are `tokio::`
/// macros; `debug`/`info`/`warn`/`event`/`info_span` are `tracing::` macros; the rest are genuinely
/// standard-library or third-party macros (`cfg`, `proptest`, `prop_oneof`, `json`, `vec`,
/// `format`, ...).
/// Extends the narrower, pre-existing `KNOWN_ITEM_MACRO_INVOCATIONS` (scoped only to
/// `IndexJobRead`'s own concern, left untouched) workspace-wide. `syn` cannot expand a macro to see
/// what it produces, so a new, unrecognized invocation anywhere in the audited
/// population fails until manually audited and added here.
const KNOWN_MACRO_INVOCATIONS: &[&str] = &[
    "all_wire_error_codes_exhaustive",
    "apply",
    "assert",
    "assert_eq",
    "assert_ne",
    "assert_not_impl",
    "assert_ranges",
    "borrowed",
    "cfg",
    "concat",
    "debug",
    "debug_assert",
    "debug_assert_eq",
    "env",
    "eprint",
    "eprintln",
    "event",
    "fixed8",
    "format",
    "format_args",
    "id_newtype",
    "include",
    "include_bytes",
    "include_str",
    "info",
    "info_span",
    "insert",
    "insert_fixture",
    "join",
    "json",
    "matches",
    "open",
    "open_extended",
    "panic",
    "params",
    "pin",
    "prior",
    "prop_oneof",
    "proptest",
    "scalar",
    "schema_registry",
    "select",
    "stored_bytes",
    "thread_local",
    "unimplemented",
    "unreachable",
    "utf8",
    "vec",
    "warn",
    "write",
    "writeln",
];

/// Records every macro invocation reached, at *any* of `syn`'s seven macro-bearing `visit_*_macro`
/// AST positions (item, impl item, trait item, foreign item, statement, expression, and type
/// position -- pattern position has no `visit_pat_macro` of its own: `Pat::Macro` is a `PatMacro`
/// alias for `ExprMacro` and routes through `visit_expr_macro`, confirmed against the vendored
/// `syn-2.0.119` source), whose last path segment is not on `KNOWN_MACRO_INVOCATIONS` (Phase R Slice
/// 5 sub-slice 5g Story 2b). Overriding the single shared `visit_macro` leaf (every
/// position-specific `visit_*_macro` delegates to it) covers all of them uniformly, rather than
/// overriding each `visit_*_macro` method individually and risking missing one (round-1 review
/// finding: an initial version overrode only `visit_item_macro`/`visit_stmt_macro`/
/// `visit_expr_macro`, silently leaving impl/trait/foreign items and types unchecked).
///
/// A `macro_rules! name { .. }` *definition* must never itself be flagged. **Filtering by the
/// literal path string `"macro_rules"` alone is unsound** (round-2 review finding, confirmed by a
/// compiling `rustc` counterexample): `use some_macro as macro_rules; macro_rules!();` is a genuine
/// *invocation* whose resolved path also happens to be the literal `macro_rules`, and a
/// name-string filter would wrongly skip it. The structurally correct signal is
/// `syn::ItemMacro::ident: Option<Ident>` (`Some` names the macro being *defined*; a genuine
/// invocation's `ident` is always `None` -- matching the pre-existing `ImplVisitor::
/// visit_item_macro` precedent). **This guarantee comes from rustc's grammar, not from `syn`
/// itself**: `syn`'s own `ItemMacro` parser (`item.rs`) imposes no constraint that a *path* between
/// `!` and an *ident* must be `macro_rules` -- confirmed by inspecting the parser source directly,
/// not assumed. What actually rules it out is that `rustc` rejects `name! other_name { .. }` for any
/// `name` other than the literal `macro_rules` keyword-like form (verified against real `rustc`:
/// `expected one of '(', '[', or '{', found ...`) -- so the guarantee holds for any code that
/// compiles, which is what this audited population is. `ident` is only visible from
/// `visit_item_macro`, one level above the shared `visit_macro` leaf this visitor otherwise relies
/// on for full-position coverage.
/// `in_macro_rules_definition` bridges the two: `visit_item_macro` sets it for the duration of
/// visiting a definition's `mac.tokens` (their contents can *not* smuggle a violation `syn` would
/// ever look inside, per the sub-slice's own non-expansion-ceiling premise) and `visit_macro` skips
/// the check only while it's set, checking every invocation -- including one that resolves to the
/// literal path `macro_rules` via an alias -- everywhere else.
struct MacroInvocationVisitor<'a> {
    file: std::path::PathBuf,
    in_macro_rules_definition: bool,
    unrecognized: &'a mut Vec<(std::path::PathBuf, String)>,
}

impl<'ast> syn::visit::Visit<'ast> for MacroInvocationVisitor<'_> {
    fn visit_item_macro(&mut self, node: &'ast syn::ItemMacro) {
        let was_definition = self.in_macro_rules_definition;
        self.in_macro_rules_definition = node.ident.is_some();
        syn::visit::visit_item_macro(self, node);
        self.in_macro_rules_definition = was_definition;
    }

    fn visit_macro(&mut self, node: &'ast syn::Macro) {
        if !self.in_macro_rules_definition {
            if let Some(name) = node
                .path
                .segments
                .last()
                .map(|s| unraw(&s.ident.to_string()))
            {
                if !KNOWN_MACRO_INVOCATIONS.contains(&name.as_str()) {
                    self.unrecognized.push((self.file.clone(), name));
                }
            }
        }
        syn::visit::visit_macro(self, node);
    }
}

/// Phase R Slice 5 sub-slice 5g Story 2b, AC1/AC2: no macro invocation anywhere in the audited
/// production population (all ten product crates, walked via Story 2a's
/// `walk_product_module_graph`) may be unrecognized -- `syn` cannot expand a macro to prove it
/// defines or references nothing forbidden, so this is the only fail-closed check available at
/// workspace scope, extending the pre-existing `IndexJobRead`-scoped precedent.
#[test]
fn no_unrecognized_macro_invocation_exists_anywhere_in_the_audited_production_population() {
    let mut unrecognized = Vec::new();
    for (_crate_name, entries) in product_crate_entry_files() {
        for entry in &entries {
            walk_product_module_graph(entry, &mut |file, _cfg_test, item| {
                let mut visitor = MacroInvocationVisitor {
                    file: file.to_path_buf(),
                    in_macro_rules_definition: false,
                    unrecognized: &mut unrecognized,
                };
                syn::visit::Visit::visit_item(&mut visitor, item);
            });
        }
    }
    // `walk_product_module_graph`'s own `on_item` fires once per item at every nesting depth (it is
    // the mechanism that lets it track `#[cfg(test)]` ancestry per item -- see `ModuleGraphWalker`'s
    // doc comment), so a macro inside a nested item (e.g. a `Stmt::Item` defined inside a function
    // body) is found once by this callback's own recursive sub-scan of its enclosing item, and again
    // when the walker separately fires `on_item` for that nested item itself. Deduplicating here
    // keeps the failure message naming each real offender once, regardless of nesting depth.
    let unrecognized: std::collections::BTreeSet<_> = unrecognized.into_iter().collect();
    assert!(
        unrecognized.is_empty(),
        "found macro invocation(s) not on the reviewed allowlist (KNOWN_MACRO_INVOCATIONS): \
         {unrecognized:?} -- `syn` cannot expand macros, so an unrecognized invocation could \
         reference or produce anything undetectably; audit the new invocation by hand and add it to \
         the allowlist only once confirmed it introduces no raw redb reference or boundary crossing"
    );
}

/// Detects a bare identifier `needle` appearing anywhere inside a macro's own re-serialized argument
/// tokens (Phase R Slice 5 sub-slice 5g Story 2b) -- the only fail-closed way to catch a dependency
/// reference smuggled as a macro *argument*, since `syn` never expands or otherwise interprets a
/// macro's token stream (confirmed against the vendored `syn-2.0.119` source:
/// `gen/visit.rs`'s default `visit_token_stream` body is empty, so nothing inside a macro's tokens is
/// ever visited by the AST walker above). Operates on `tokens.to_string()` (a `TokenStream`'s
/// `Display` re-serialization) rather than naming `proc_macro2::TokenStream`/`TokenTree` directly,
/// since `proc-macro2` is not a direct dependency of this test target (confirmed via `cargo tree`) --
/// avoiding an otherwise-unnecessary manifest change. Splits on any non-identifier character (keeping
/// only alphanumerics and `_`) so a match is always a whole identifier-like word, never a bare
/// substring of an unrelated, longer identifier (the same false-positive class this file's own
/// closed-inventory checks have hit before -- see 5f's `stat_inc_gen`/`batch_stat_inc_gen`
/// deviation). **Unlike Story 2a's AST-level scan, a string-literal *contents* here is not a
/// non-event**: `Display` re-serializes a `Lit::Str`'s contents verbatim (no surrounding quotes
/// removed from the split's perspective, since `"` is itself a split boundary), so
/// `format!("{}.redb", x)`'s literal text would match `needle = "redb"` too. This is a deliberate,
/// fail-closed asymmetry, not an oversight: a macro's tokens are opaque to `syn`, so there is no way
/// to know whether a given string literal is ordinary data or gets re-parsed as code by whatever the
/// macro expands to (some procedural macros do exactly that, e.g. `sql!("SELECT redb FROM ...")`
/// -- a hypothetical this workspace has no example of, but the check cannot assume otherwise).
fn macro_tokens_mention_ident(tokens_display: &str, needle: &str) -> bool {
    tokens_display
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .any(|word| !word.is_empty() && word == needle)
}

/// Blanks the *contents* of every double-quoted string literal in `source` -- replacing each
/// interior ASCII byte with a space, leaving the quote characters, everything outside them, and any
/// non-ASCII byte untouched (so a multi-byte UTF-8 sequence can never be partially overwritten into
/// invalid UTF-8) -- reusing the same in-string/escaped-quote tracking `matching_brace_end` already
/// established elsewhere in this file (Phase R Slice 5 sub-slice 5g, holistic-review finding).
fn blank_ascii_string_literal_contents(source: &str) -> String {
    let mut out: Vec<u8> = source.as_bytes().to_vec();
    let mut in_string = false;
    let mut escaped = false;
    for byte in &mut out {
        if in_string {
            if escaped {
                escaped = false;
            } else if *byte == b'\\' {
                escaped = true;
            } else if *byte == b'"' {
                in_string = false;
            } else if byte.is_ascii() {
                *byte = b' ';
            }
        } else if *byte == b'"' {
            in_string = true;
        }
    }
    String::from_utf8(out)
        .expect("only ASCII bytes were ever replaced, so UTF-8 validity is preserved")
}

/// Like [`macro_tokens_mention_ident`], but blanks string-literal contents first (Phase R Slice 5
/// sub-slice 5g, holistic-review finding). Real, legitimate `.redb` *filename* strings appear inside
/// `format!(...)`-style macro calls in production code today (`grax/src/db.rs`,
/// `grax-query/src/dispatch.rs`) -- AC3 explicitly requires these are never misreported as an engine-
/// path finding, which `macro_tokens_mention_ident`'s own deliberate string-content scanning (see its
/// doc comment) would otherwise do the moment it is applied to real code rather than to Story 2b's
/// own controlled fixtures. This function is what `RedbBoundaryVisitor::visit_macro` actually uses;
/// `macro_tokens_mention_ident` itself is unchanged and still proven by its own fixtures exactly as
/// Story 2b originally established.
fn macro_tokens_mention_ident_outside_string_literals(tokens_display: &str, needle: &str) -> bool {
    macro_tokens_mention_ident(&blank_ascii_string_literal_contents(tokens_display), needle)
}

/// Phase R Slice 5 sub-slice 5g, holistic-review finding: a `.redb` *filename* string inside a
/// macro's own tokens (the real, legitimate pattern in `grax/src/db.rs`/`grax-query/src/dispatch.rs`,
/// AC3's own named Slice 8 naming work) must never be flagged, while a genuine bare `redb` token
/// outside any string literal still must be.
#[test]
fn macro_tokens_mention_ident_outside_string_literals_ignores_dotredb_filenames_but_not_bare_tokens(
) {
    assert!(
        !macro_tokens_mention_ident_outside_string_literals(
            "\"grax-2c-s3-{}-{}-{}.redb\" , std :: process :: id ()",
            "redb"
        ),
        "a `.redb` filename string must never be treated as a `redb` crate mention"
    );
    assert!(
        macro_tokens_mention_ident_outside_string_literals(
            "redb :: Database :: open (path)",
            "redb"
        ),
        "a genuine bare `redb` token outside any string literal must still be detected"
    );
}

/// Phase R Slice 5 sub-slice 5g Story 2b, AC3: proves the macro-ceiling mechanism's own fail-closed
/// behavior on a small fixture, without touching the real `KNOWN_MACRO_INVOCATIONS` -- an
/// unrecognized invocation is flagged.
#[test]
fn macro_ceiling_fixture_detects_an_unrecognized_macro_invocation() {
    let (path, _guard) = write_fixture_file(
        "unrecognized-macro-invocation",
        "fn foo() { totally_unrecognized_macro_name!(); }\n",
    );

    let mut unrecognized = Vec::new();
    walk_product_module_graph(&path, &mut |file, _cfg_test, item| {
        let mut visitor = MacroInvocationVisitor {
            file: file.to_path_buf(),
            in_macro_rules_definition: false,
            unrecognized: &mut unrecognized,
        };
        syn::visit::Visit::visit_item(&mut visitor, item);
    });

    assert!(
        unrecognized
            .iter()
            .any(|(_, name)| name == "totally_unrecognized_macro_name"),
        "expected `totally_unrecognized_macro_name!()` to be flagged as unrecognized, got: \
         {unrecognized:?}"
    );
}

/// Phase R Slice 5 sub-slice 5g Story 2b, AC2: a `macro_rules!` *definition* of an unrecognized name
/// is never itself flagged -- only a genuine invocation is checked.
#[test]
fn macro_ceiling_fixture_ignores_a_macro_rules_definition_of_an_unrecognized_name() {
    let (path, _guard) = write_fixture_file(
        "macro-rules-definition",
        "macro_rules! totally_unrecognized_macro_name { () => {}; }\n",
    );

    let mut unrecognized = Vec::new();
    walk_product_module_graph(&path, &mut |file, _cfg_test, item| {
        let mut visitor = MacroInvocationVisitor {
            file: file.to_path_buf(),
            in_macro_rules_definition: false,
            unrecognized: &mut unrecognized,
        };
        syn::visit::Visit::visit_item(&mut visitor, item);
    });

    assert!(
        unrecognized.is_empty(),
        "a macro_rules! definition item must never itself be flagged as an unrecognized \
         invocation, got: {unrecognized:?}"
    );
}

/// Phase R Slice 5 sub-slice 5g Story 2b, AC2 (round-2 review finding): a *genuine invocation* whose
/// resolved path also happens to be the literal `macro_rules` -- reachable via `use path as
/// macro_rules;` (confirmed to compile under real `rustc` during review) -- must still be flagged.
/// An earlier version of `MacroInvocationVisitor` filtered by the literal path string
/// `"macro_rules"` rather than the structural `ItemMacro::ident` distinction, which would have
/// wrongly skipped exactly this case at every position, not just item position.
#[test]
fn macro_ceiling_fixture_flags_an_invocation_whose_resolved_path_is_the_literal_macro_rules() {
    let (path, _guard) = write_fixture_file(
        "macro-rules-aliased-invocation",
        "use some::real::path::forbidden_smuggled_macro as macro_rules;\n\
         fn foo() { macro_rules!(); }\n",
    );

    let mut unrecognized = Vec::new();
    walk_product_module_graph(&path, &mut |file, _cfg_test, item| {
        let mut visitor = MacroInvocationVisitor {
            file: file.to_path_buf(),
            in_macro_rules_definition: false,
            unrecognized: &mut unrecognized,
        };
        syn::visit::Visit::visit_item(&mut visitor, item);
    });

    assert!(
        unrecognized.iter().any(|(_, name)| name == "macro_rules"),
        "an invocation whose resolved path is the literal `macro_rules` (via an alias import, not \
         a real macro_rules! definition) must still be flagged as unrecognized, got: {unrecognized:?}"
    );
}

/// A bare macro invocation statement (`assert!(..);`) parses as `syn::Stmt::Macro`, not
/// `syn::Stmt::Expr(syn::Expr::Macro(..), ..)` -- matching the pre-existing `ImplVisitor::
/// visit_stmt_macro` precedent's own doc comment. A macro invocation used as a value
/// (`let x = assert!(..)`, or the tail expression of a block with no trailing `;`) is the
/// `Expr::Macro` form instead; this helper covers both so a fixture's exact statement style doesn't
/// silently change which case it's testing.
fn stmt_macro(stmt: &syn::Stmt) -> Option<&syn::Macro> {
    match stmt {
        syn::Stmt::Macro(m) => Some(&m.mac),
        syn::Stmt::Expr(syn::Expr::Macro(m), _) => Some(&m.mac),
        _ => None,
    }
}

/// Phase R Slice 5 sub-slice 5g Story 2b, AC3: `macro_tokens_mention_ident` detects a direct mention
/// and does not false-positive on an unrelated token stream (a real negative control, not merely the
/// absence of a failure).
#[test]
fn macro_tokens_mention_ident_detects_a_direct_mention_and_not_an_unrelated_one() {
    let (positive, _positive_guard) = write_fixture_file(
        "macro-tokens-direct-mention",
        "fn foo() { assert!(redb::Database::is_ok()); }\n",
    );
    let mut positive_hit = false;
    walk_product_module_graph(&positive, &mut |_, _, item| {
        if let syn::Item::Fn(f) = item {
            for stmt in &f.block.stmts {
                if let Some(mac) = stmt_macro(stmt) {
                    positive_hit |= macro_tokens_mention_ident(&mac.tokens.to_string(), "redb");
                }
            }
        }
    });
    assert!(
        positive_hit,
        "expected `assert!(redb::Database::is_ok())`'s tokens to mention `redb`"
    );

    let (negative, _negative_guard) = write_fixture_file(
        "macro-tokens-unrelated",
        "fn foo() { assert!(SomeUnrelatedThing::is_ok()); }\n",
    );
    let mut negative_hit = false;
    walk_product_module_graph(&negative, &mut |_, _, item| {
        if let syn::Item::Fn(f) = item {
            for stmt in &f.block.stmts {
                if let Some(mac) = stmt_macro(stmt) {
                    negative_hit |= macro_tokens_mention_ident(&mac.tokens.to_string(), "redb");
                }
            }
        }
    });
    assert!(
        !negative_hit,
        "an unrelated token stream must never be reported as mentioning `redb`"
    );

    // Deliberate asymmetry with Story 2a's AST-level scan (see this function's own doc comment): a
    // string literal's *contents* inside a macro's tokens are NOT a non-event here, because `syn`
    // cannot know whether the macro re-parses that string as code.
    let (string_literal, _string_literal_guard) = write_fixture_file(
        "macro-tokens-string-literal-mention",
        r#"fn foo() { let _ = format!("{}.redb", 1); }"#,
    );
    let mut string_literal_hit = false;
    walk_product_module_graph(&string_literal, &mut |_, _, item| {
        if let syn::Item::Fn(f) = item {
            for stmt in &f.block.stmts {
                if let syn::Stmt::Local(local) = stmt {
                    if let Some(init) = &local.init {
                        if let syn::Expr::Macro(m) = &*init.expr {
                            string_literal_hit |=
                                macro_tokens_mention_ident(&m.mac.tokens.to_string(), "redb");
                        }
                    }
                }
            }
        }
    });
    assert!(
        string_literal_hit,
        "a `redb` mention inside a macro's own string-literal argument must be detected -- unlike \
         Story 2a's AST-level scan, a macro's opaque tokens give no guarantee the string isn't \
         re-parsed as code by whatever the macro expands to"
    );
}

/// Phase R Slice 5 sub-slice 5g Story 2b, AC3: demonstrates the two-step composition a later
/// consumer needs to catch an *aliased* dependency reference smuggled into macro arguments --
/// `macro_tokens_mention_ident` alone only sees the local alias name as it appears in the tokens
/// (`NotRedbAtAll`, not `RedbThing`), so catching the real origin requires combining it with Story
/// 2a's pre-existing `collect_use_renames` alias map.
#[test]
fn macro_tokens_mention_ident_composes_with_existing_use_rename_resolution() {
    let (path, _guard) = write_fixture_file(
        "macro-tokens-aliased-mention",
        "use some::real::path::RedbThing as NotRedbAtAll;\n\
         fn foo() { assert!(NotRedbAtAll::probe()); }\n",
    );

    let mut renames = std::collections::HashMap::new();
    let mut tokens_mention_alias = false;
    walk_product_module_graph(&path, &mut |_, _, item| match item {
        syn::Item::Use(u) => collect_use_renames(&[], &u.tree, &mut renames),
        syn::Item::Fn(f) => {
            for stmt in &f.block.stmts {
                if let Some(mac) = stmt_macro(stmt) {
                    tokens_mention_alias |=
                        macro_tokens_mention_ident(&mac.tokens.to_string(), "NotRedbAtAll");
                }
            }
        }
        _ => {}
    });

    assert!(
        tokens_mention_alias,
        "expected the macro's own tokens to mention the local alias `NotRedbAtAll`"
    );
    let resolved = renames.get(&(Vec::new(), "NotRedbAtAll".to_string()));
    assert_eq!(
        resolved,
        Some(&vec!["RedbThing".to_string()]),
        "expected `NotRedbAtAll` to resolve back to its real imported segment `RedbThing`, got: \
         {renames:?}"
    );
}

/// Find the index of the `}` that matches the `{` at `open_brace_pos`, counting braces over a
/// copy of `source` with double-quoted string-literal *contents* blanked out first, so a `{}`
/// inside e.g. a `format!("...")` string cannot be miscounted as a structural brace. Handles
/// escaped quotes (`\"`); does not handle raw strings (`r"..."`) or char literals containing a
/// quote, which do not occur in the file this is used against.
fn matching_brace_end(source: &str, open_brace_pos: usize) -> usize {
    let mut masked: Vec<u8> = source.as_bytes().to_vec();
    let mut in_string = false;
    let mut escaped = false;
    let mut i = 0;
    while i < masked.len() {
        let b = masked[i];
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            } else if b == b'{' || b == b'}' {
                masked[i] = b'.';
            }
        } else if b == b'"' {
            in_string = true;
        }
        i += 1;
    }

    assert_eq!(masked[open_brace_pos], b'{');
    let mut depth: i32 = 0;
    let mut i = open_brace_pos;
    loop {
        match masked[i] {
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return i;
                }
            }
            _ => {}
        }
        i += 1;
        assert!(
            i < masked.len(),
            "unbalanced braces starting at {open_brace_pos}"
        );
    }
}

/// Extract a method or function's *body only* (from its own opening `{` through the matching
/// closing brace), skipping past its signature entirely -- unlike [`method_body`]/[`function_body`],
/// which both include the signature line.
fn body_only<'a>(source: &'a str, name: &str) -> &'a str {
    let needle = format!("fn {name}");
    let start = source
        .find(&needle)
        .unwrap_or_else(|| panic!("function `{name}` not found in db.rs"));
    let open_brace = start
        + source[start..]
            .find('{')
            .unwrap_or_else(|| panic!("no opening brace found for function `{name}`"));
    let close_brace = matching_brace_end(source, open_brace);
    &source[open_brace..=close_brace]
}

fn collect_rs_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    let entries = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("failed to read directory {}: {e}", dir.display()));
    for entry in entries {
        let entry = entry.unwrap_or_else(|e| {
            panic!(
                "failed to read a directory entry under {}: {e}",
                dir.display()
            )
        });
        let path = entry.path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

/// Collapse any run of whitespace sitting directly between an identifier character and a
/// following `(` into nothing, so `.node (`, `apply_create_index (`, or an identifier's `(`
/// split across a line break are textually indistinguishable from their unspaced form for this
/// file's substring-presence and reachability checks -- legal Rust `rustfmt` would normally
/// reformat away, but which this test must not silently rely on a separate formatting check to
/// forbid. Operates over `char`s (not bytes) so it does not corrupt the file's many non-ASCII
/// doc-comment characters (e.g. em dashes).
fn collapse_call_whitespace(source: &str) -> String {
    let chars: Vec<char> = source.chars().collect();
    let mut out = String::with_capacity(source.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            let prev_is_identish = out
                .chars()
                .last()
                .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
            let mut j = i;
            while j < chars.len() && chars[j].is_whitespace() {
                j += 1;
            }
            if prev_is_identish && j < chars.len() && chars[j] == '(' {
                i = j;
                continue;
            }
        }
        out.push(c);
        i += 1;
    }
    out
}

/// Extract one free function's source text: from its `fn <name>(` to the next top-level `fn `/
/// `pub fn ` boundary (free functions in this module are not indented), a close enough bound for
/// a pure content-presence/absence assertion.
fn function_body<'a>(source: &'a str, name: &str) -> &'a str {
    let needle = format!("fn {name}(");
    let start = source
        .find(&needle)
        .unwrap_or_else(|| panic!("function `{name}` not found in db.rs"));
    let rest = &source[start..];
    let end = ["\nfn ", "\npub fn "]
        .iter()
        .filter_map(|marker| rest[1..].find(marker))
        .min()
        .map(|i| i + 1)
        .unwrap_or(rest.len());
    &rest[..end]
}

/// Extract one item's exclusive region: its contiguous leading comment/attribute header through
/// the line before the next sibling item at the same indentation (a comment, attribute, or `fn`
/// line). A banner comment heading an item therefore belongs to that item's region. Two
/// distinct items never share a region, so "line L occurs exactly once in `documented_fn(src, f)`"
/// is a real ownership claim.
///
/// [`method_body`] cannot serve here twice over: it starts at the `fn` signature, so every
/// doc-comment line is outside the slice it returns, and it bounds the end with
/// [`matching_brace_end`], whose brace masking understands only `"`-delimited strings -- a `'"'`
/// character literal or a lone quote in a `//` comment desynchronizes it. Both occur in the
/// statement evidence this pins, so region bounds are taken from indentation instead.
fn documented_fn<'a>(source: &'a str, name: &str) -> &'a str {
    let needle = format!("fn {name}(");
    assert_eq!(
        source.matches(&needle).count(),
        1,
        "expected exactly one `{name}` definition"
    );
    let sig = source.find(&needle).expect("checked above");
    let mut start = source[..sig].rfind('\n').map_or(0, |i| i + 1);
    let indent = " ".repeat(sig - start);
    while start > 0 {
        let prev = source[..start - 1].rfind('\n').map_or(0, |i| i + 1);
        let line = &source[prev..start - 1];
        let head = line.trim_start();
        // Blank lines continue the walk (a banner block is usually separated from the `#[test]`
        // it heads); any real code line stops it, so a region never reaches into a sibling body.
        if !head.is_empty() && !head.starts_with("//") && !head.starts_with("#[") {
            break;
        }
        start = prev;
    }
    let end = ["//", "#[", "fn "]
        .iter()
        .filter_map(|kind| source[sig..].find(&format!("\n{indent}{kind}")))
        .min()
        .map_or(source.len(), |i| sig + i);
    &source[start..end]
}

/// Extract one function or method's exact source text -- from its `fn <name>(` through its own
/// matching closing brace, found via [`matching_brace_end`]'s string-literal-aware brace counting.
/// Unlike [`function_body`] (which only bounds correctly for a *free*, unindented function, by
/// scanning for the next top-level `fn `/`pub fn ` line), this also correctly bounds an *indented*
/// method inside an `impl` block (e.g. `Database::due_index_jobs`), whose next sibling method
/// shares that same indentation rather than starting a line at column zero.
fn method_body<'a>(source: &'a str, name: &str) -> &'a str {
    let needle = format!("fn {name}(");
    let start = source
        .find(&needle)
        .unwrap_or_else(|| panic!("function `{name}` not found in db.rs"));
    let open_brace = start
        + source[start..]
            .find('{')
            .unwrap_or_else(|| panic!("no opening brace found for function `{name}`"));
    let close_brace = matching_brace_end(source, open_brace);
    &source[start..=close_brace]
}

/// Phase R Slice 5 sub-slice 5d Story 7: mechanical, re-runnable evidence that the complete
/// scheduler-facing segment call chain -- discovery, dispatch, and both segment bodies -- contains
/// no raw redb type/path, `legacy_redb` escape hatch, or `open_table` call. This is 5d-scoped
/// evidence for this sub-slice's own two acceptance criteria (mechanical closed-boundary
/// checkability; a reviewer can describe an additive second backend without touching this call
/// chain's own graph/index semantics), not an early claim of sub-slice 5g's whole-production audit.
/// `apply_reclaim_failed_generation`/terminal-pruning are now covered by their own separate 5e-scoped
/// test, `phase_r_slice5e_reclamation_and_pruning_call_chain_is_free_of_raw_redb_surface`, below;
/// database bootstrap and final adapter isolation were closed by sub-slice 5f's own
/// `phase_r_slice5f_bootstrap_and_adapter_isolation_is_free_of_raw_redb_surface`, further below --
/// 5g retains only the independent whole-production mechanical proof.
#[test]
fn phase_r_slice5d_segment_call_chain_is_free_of_raw_redb_surface() {
    let source = include_str!("../src/db.rs");
    let markers = ["redb::", ".legacy_redb(", ".open_table("];
    for name in [
        "due_index_jobs",
        "run_index_job_segment_inner",
        "run_index_job_segment_txn",
        "run_create_segment",
        "run_drop_segment",
    ] {
        let body = method_body(source, name);
        for marker in markers {
            assert!(
                !body.contains(marker),
                "expected `{name}` to contain no raw redb surface, but found `{marker}` -- this \
                 function is sub-slice 5d's own closed segment call chain (discovery, dispatch, \
                 and both segment bodies); if a real change reintroduces raw redb access here, \
                 either fix it or, if this check itself needs updating, re-audit sub-slice 5d's \
                 own closed inventory first"
            );
        }
    }
}

/// Phase R Slice 5 sub-slice 5e: mechanical, re-runnable evidence that the complete
/// failed-generation reclamation and terminal-job-history pruning call chain contains no raw redb
/// type/path, raw transaction accessor, `legacy_redb` escape hatch, `open_table` call, or persisted
/// table-definition constant. This is 5e-scoped evidence for this sub-slice's own acceptance
/// criteria (a neutral surface limited to reusable family/range/mutation mechanics, with no
/// reclaim-or-prune policy method implemented by redb), not an early claim of sub-slice 5g's
/// whole-production audit -- database bootstrap and final adapter isolation were closed by
/// sub-slice 5f, and the mechanical AST/dependency inventory over the complete production surface
/// remains 5g.
/// `run_reclaim_admitted_phase`/`run_prune_admitted_phase` are the two private admitted-phase
/// helpers Story 1/2 factored out of `reclaim_failed_generations_inner`/
/// `prune_index_job_history_inner` themselves (a deviation from the pass plan's own named function
/// list, recorded because they are part of the same call chain and must not become an unchecked
/// gap in this inventory).
#[test]
fn phase_r_slice5e_reclamation_and_pruning_call_chain_is_free_of_raw_redb_surface() {
    let source = include_str!("../src/db.rs");
    let markers = [
        "redb::",
        ".legacy_redb(",
        ".open_table(",
        ".txn()",
        ".w()",
        "INDEX_CATALOG",
        "INDEX_JOBS",
    ];
    for name in [
        "reclaim_failed_generations_inner",
        "run_reclaim_admitted_phase",
        "prune_index_job_history_inner",
        "run_prune_admitted_phase",
    ] {
        let body = method_body(source, name);
        for marker in markers {
            assert!(
                !body.contains(marker),
                "expected `{name}` to contain no raw redb surface, but found `{marker}` -- this \
                 function is sub-slice 5e's own closed reclamation/pruning call chain; if a real \
                 change reintroduces raw redb access here, either fix it or, if this check itself \
                 needs updating, re-audit sub-slice 5e's own closed inventory first"
            );
        }
    }
    for name in [
        "any_catalog_row_in_state",
        "scan_catalog_ids_by_state",
        "apply_reclaim_failed_generation",
        "terminal_index_job_count",
        "scan_terminal_index_job_ids",
        "ddl_remove_index_job",
    ] {
        let body = function_body(source, name);
        for marker in markers {
            assert!(
                !body.contains(marker),
                "expected `{name}` to contain no raw redb surface, but found `{marker}` -- this \
                 function is sub-slice 5e's own closed reclamation/pruning call chain; if a real \
                 change reintroduces raw redb access here, either fix it or, if this check itself \
                 needs updating, re-audit sub-slice 5e's own closed inventory first"
            );
        }
    }
}

/// Phase R Slice 5 sub-slice 5f Story 2: mechanical, re-runnable evidence that the
/// `WriteTxn::w()`/`RedbWriteSession::legacy_redb()` raw-transaction escape hatch is gone entirely
/// -- not merely unused by the specific call sites 5f Story 2 converted. Neither the method
/// definition nor any lexical reference to its name survives in either file. This is narrower than
/// 5f's own eventual whole-bootstrap closed-inventory test (Story 6b, which covers the remaining
/// raw database/snapshot/session-acquisition surface); it exists now because Story 2 is the story
/// that actually removes this specific escape hatch, and the independently-green rule requires each
/// story's own claim to be checked at its own landing point, not deferred to a later story's larger
/// sweep.
#[test]
fn write_txn_no_longer_holds_a_raw_transaction_escape_hatch() {
    let db_source = include_str!("../src/db.rs");
    assert!(
        !db_source.contains("fn w("),
        "expected WriteTxn::w() to be removed entirely by sub-slice 5f Story 2"
    );
    let redb_source = include_str!("../src/kv/redb/mod.rs");
    assert!(
        !redb_source.contains("legacy_redb"),
        "expected RedbWriteSession::legacy_redb() to be removed entirely by sub-slice 5f Story 2"
    );
}

/// Phase R Slice 5 sub-slice 5f Story 5: mechanical, re-runnable evidence that the persisted redb
/// table layout is isolated to the redb implementation -- the neutral schema module defines no
/// `TableDefinition` and imports no `redb` symbol, while the redb implementation's own private
/// definitions module holds the complete 24-family set.
#[test]
fn table_definitions_exist_only_in_the_redb_implementation() {
    let tables_source = include_str!("../src/tables.rs");
    assert!(
        !tables_source.contains("TableDefinition<") && !tables_source.contains("TableDefinition::"),
        "expected tables.rs to define no TableDefinition after sub-slice 5f Story 5"
    );
    assert!(
        !tables_source.contains("use redb"),
        "expected tables.rs to import no redb symbol after sub-slice 5f Story 5"
    );

    let definitions_source = include_str!("../src/kv/redb/definitions.rs");
    for name in [
        "META",
        "NODES",
        "EDGES",
        "LABEL_FWD",
        "LABEL_REV",
        "RELTYPE_FWD",
        "RELTYPE_REV",
        "PROPKEY_FWD",
        "PROPKEY_REV",
        "OUT_ADJ",
        "IN_ADJ",
        "OUT_PAIR",
        "LABEL_INDEX",
        "DEGREE",
        "STAT_LABEL_COUNT",
        "STAT_RELTYPE_COUNT",
        "SELF_LOOP_DEGREE",
        "INDEX_BY_DEFINITION",
        "INDEX_CATALOG",
        "PROP_INDEX",
        "INDEX_NEXT_GENERATION",
        "STAT_INDEX_ENTRY_COUNT",
        "STAT_INDEX_DISTINCT_COUNT",
        "INDEX_JOBS",
    ] {
        assert!(
            definitions_source.contains(&format!("pub(super) const {name}: TableDefinition")),
            "expected kv/redb/definitions.rs to privately define {name}"
        );
    }
}

/// Phase R Slice 5 sub-slice 5f Story 6b: mechanical, re-runnable evidence that database bootstrap
/// (create/open/initialize), snapshot/write-session/compaction acquisition, and the two remaining
/// property-index methods contain no raw redb type/path, raw transaction accessor, `legacy_redb`
/// escape hatch, or `open_table` call -- closing the whole-database-bootstrap-and-final-adapter-
/// isolation half of 5f's own acceptance criteria (5g's own separate, independent whole-production
/// mechanical audit is unaffected by, and does not rely on, this sub-slice-scoped test).
#[test]
fn phase_r_slice5f_bootstrap_and_adapter_isolation_is_free_of_raw_redb_surface() {
    let source = include_str!("../src/db.rs");
    let markers = ["redb::", ".legacy_redb(", ".open_table(", ".txn()", ".w()"];

    for name in [
        "create_with_config",
        "open_with_config",
        "assemble",
        "compact_for_test",
        "tamper_schema_version_for_test",
        "lease_snapshot",
        "begin_write_with_permit",
        "local_read",
        "prop_index_insert",
        "prop_index_remove",
    ] {
        let body = method_body(source, name);
        for marker in markers {
            assert!(
                !body.contains(marker),
                "expected `{name}` to contain no raw redb surface, but found `{marker}` -- this \
                 function is sub-slice 5f's own closed bootstrap/adapter-isolation call chain; if a \
                 real change reintroduces raw redb access here, either fix it or, if this check \
                 itself needs updating, re-audit sub-slice 5f's own closed inventory first"
            );
        }
    }
    for name in ["initialize_fresh_database", "write_fresh_meta"] {
        let body = function_body(source, name);
        for marker in markers {
            assert!(
                !body.contains(marker),
                "expected `{name}` to contain no raw redb surface, but found `{marker}` -- this \
                 function is sub-slice 5f's own closed bootstrap/adapter-isolation call chain; if a \
                 real change reintroduces raw redb access here, either fix it or, if this check \
                 itself needs updating, re-audit sub-slice 5f's own closed inventory first"
            );
        }
    }

    assert_eq!(
        source.matches("redb::StorageBackend").count(),
        0,
        "expected zero `redb::StorageBackend` occurrences in db.rs -- Phase R Slice 6 sub-slice 6e's \
         second pass removed `create_with_backend_for_test`, db.rs's own former sole pinned \
         exception; a nonzero count means a new one was introduced"
    );

    // "legacy_redb" is deliberately not checked against db.rs here -- it never lived as code in
    // this file (only ever in kv/redb/mod.rs, checked separately below); db.rs legitimately still
    // mentions the word in one historical doc comment describing the escape hatch's removal.
    //
    // Every entry is prefixed with `fn ` (matching the raw function's own declaration, generic
    // parameters and all) rather than the bare name: several raw helpers share a suffix with an
    // unrelated, still-live neutral counterpart (`stat_inc_gen`/`batch_stat_inc_gen`,
    // `apply_prop_index_insert`/`batch_apply_prop_index_insert`), so a bare-substring check would
    // false-positive against code this sub-slice is not deleting.
    for deleted in [
        "fn w(",
        "fn busy_or_io",
        "fn put_u64",
        "fn put_u128",
        "fn get_u64",
        "fn get_u128",
        "fn stat_inc_gen",
        "fn stat_dec_gen",
        "fn apply_prop_index_insert",
        "fn apply_prop_index_remove",
        "fn init_tables",
        "fn validate_all_families",
        "fn into_raw",
    ] {
        assert!(
            !source.contains(deleted),
            "expected `{deleted}` to no longer exist anywhere in db.rs after sub-slice 5f"
        );
    }

    // `busy_or_io` moved into kv/redb/mod.rs (Story 6a) rather than being deleted -- it is
    // intentionally *not* in this list. Only names that used to live in kv/redb/mod.rs and were
    // genuinely removed belong here.
    let redb_source = include_str!("../src/kv/redb/mod.rs");
    for deleted in ["legacy_redb", "fn validate_all_families", "fn into_raw"] {
        assert!(
            !redb_source.contains(deleted),
            "expected `{deleted}` to no longer exist anywhere in kv/redb/mod.rs after sub-slice 5f"
        );
    }
}

/// Every `.rs` file under any of `dirs` (via `collect_rs_files`, recursive into subdirectories)
/// containing a `syn::Path` whose *last* segment
/// is exactly `segment_name` (Phase R Slice 5 sub-slice 5g Story 5) -- used to find every real,
/// AST-level call site of an associated function (`Type::method(..)`, reached via `syn::Path`, not
/// `syn::ExprMethodCall`) across locations `walk_product_module_graph` cannot reach on its own
/// (`tests/*.rs` integration-test targets are separate Cargo targets, never `mod`-included from any
/// crate's `lib.rs`/`main.rs`).
fn find_path_segment_consumers(
    dirs: &[std::path::PathBuf],
    segment_name: &str,
) -> std::collections::BTreeSet<std::path::PathBuf> {
    struct Finder<'a> {
        segment_name: &'a str,
        found: bool,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_path(&mut self, node: &'ast syn::Path) {
            // Checked at *any* segment position, not just the last: this helper is reused both for
            // an associated-function/method name (always the last segment, e.g.
            // `create_with_backend_for_test`) and for the external `redb` crate itself (always the
            // *first* segment of a bare, unqualified reference, e.g. `redb::Database`) -- a single
            // "any position" check correctly covers both without needing a position parameter.
            if node
                .segments
                .iter()
                .any(|s| unraw(&s.ident.to_string()) == self.segment_name)
            {
                self.found = true;
            }
            syn::visit::visit_path(self, node);
        }

        fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
            // `syn::UseTree` never produces a `syn::Path` node (confirmed against the vendored
            // source: `visit_item_use` routes through `visit_use_tree`/`visit_use_path`/
            // `visit_use_name`, never `visit_path`), so `use redb::Database;` alone -- with no
            // further bare `redb::`-prefixed reference anywhere else in the file -- would otherwise
            // evade `visit_path`'s check entirely (round-1 review finding). Only the *outermost*
            // segment matters here, matching Story 3's own `collect_redb_derived_names` precedent:
            // a deeper occurrence of the name would be a different, unrelated item.
            let root = match &node.tree {
                syn::UseTree::Path(path) => Some(&path.ident),
                syn::UseTree::Name(name) => Some(&name.ident),
                syn::UseTree::Rename(rename) => Some(&rename.ident),
                syn::UseTree::Group(_) | syn::UseTree::Glob(_) => None,
            };
            if root.is_some_and(|ident| unraw(&ident.to_string()) == self.segment_name) {
                self.found = true;
            }
            syn::visit::visit_item_use(self, node);
        }
    }

    let mut consumers = std::collections::BTreeSet::new();
    for dir in dirs {
        let mut files = Vec::new();
        collect_rs_files(dir, &mut files);
        for file in files {
            let source = std::fs::read_to_string(&file)
                .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
            let parsed: syn::File = syn::parse_file(&source)
                .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
            let mut finder = Finder {
                segment_name,
                found: false,
            };
            syn::visit::Visit::visit_file(&mut finder, &parsed);
            if finder.found {
                consumers.insert(file);
            }
        }
    }
    consumers
}

/// Same as [`find_path_segment_consumers`], but for a real *method call* (`receiver.method(..)`,
/// `syn::ExprMethodCall`) rather than an associated-function `syn::Path` -- a structurally different
/// AST node (Phase R Slice 5 sub-slice 5g Story 5). Needed for `into_txn` (`probe.into_txn()`),
/// unlike `create_with_backend_for_test` (`Database::create_with_backend_for_test(..)`).
fn find_method_call_consumers(
    dirs: &[std::path::PathBuf],
    method_name: &str,
) -> std::collections::BTreeSet<std::path::PathBuf> {
    struct Finder<'a> {
        method_name: &'a str,
        found: bool,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
            if unraw(&node.method.to_string()) == self.method_name {
                self.found = true;
            }
            syn::visit::visit_expr_method_call(self, node);
        }
    }

    let mut consumers = std::collections::BTreeSet::new();
    for dir in dirs {
        let mut files = Vec::new();
        collect_rs_files(dir, &mut files);
        for file in files {
            let source = std::fs::read_to_string(&file)
                .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
            let parsed: syn::File = syn::parse_file(&source)
                .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
            let mut finder = Finder {
                method_name,
                found: false,
            };
            syn::visit::Visit::visit_file(&mut finder, &parsed);
            if finder.found {
                consumers.insert(file);
            }
        }
    }
    consumers
}

/// Counts every real, AST-level occurrence of an associated-function `syn::Path` whose last segment
/// is exactly `segment_name`, within one file (Phase R Slice 6 sub-slice 6a) -- the counting
/// counterpart to [`find_path_segment_consumers`]'s per-file presence check. Needed where "exactly
/// one call site" (not merely "at least one") is the property under test, e.g. proving a shared
/// setup helper stays the sole caller of a neutral constructor rather than regressing to two.
fn count_path_segment_occurrences_in_file(file: &std::path::Path, segment_name: &str) -> usize {
    struct Counter<'a> {
        segment_name: &'a str,
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter<'_> {
        fn visit_path(&mut self, node: &'ast syn::Path) {
            if node
                .segments
                .iter()
                .any(|s| unraw(&s.ident.to_string()) == self.segment_name)
            {
                self.count += 1;
            }
            syn::visit::visit_path(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter {
        segment_name,
        count: 0,
    };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// Attempts to parse a macro's own token stream as a comma-separated list of ordinary Rust
/// expressions (Phase R Slice 6 sub-slice 6f, holistic review round 4 finding 1) -- the shape every
/// std call-like macro (`assert!`, `assert_eq!`, `assert_ne!`, `debug_assert!`, `vec!`, `format!`,
/// `println!`, `write!`, ...) and most custom ones share. Returns `None` if the tokens do not parse
/// this way (e.g. `matches!`'s own pattern argument, which is not a valid `Expr`) -- every caller
/// below fails closed on that case (panicking if the raw tokens still mention the name being
/// searched for) rather than silently treating an unparseable macro as "nothing to see here."
fn try_parse_macro_as_expr_list(mac: &syn::Macro) -> Option<Vec<syn::Expr>> {
    syn::parse::Parser::parse2(
        syn::punctuated::Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated,
        mac.tokens.clone(),
    )
    .ok()
    .map(|p| p.into_iter().collect())
}

/// The path of an expression's own callee, resolving through a parenthesized or grouped wrapper
/// (`(Type::method)(..)`, valid Rust syntax) to the real underlying path (Phase R Slice 6 sub-slice
/// 6f, holistic review round 4 finding 1) -- a call counter checking only a direct `Expr::Path`
/// callee misses this form entirely.
fn callee_path(expr: &syn::Expr) -> Option<&syn::Path> {
    match expr {
        syn::Expr::Path(p) => Some(&p.path),
        syn::Expr::Paren(p) => callee_path(&p.expr),
        syn::Expr::Group(g) => callee_path(&g.expr),
        _ => None,
    }
}

/// Panics with a message explaining that `file` contains a macro invocation whose own tokens
/// mention `method_name` but do not parse as a comma-separated expression list (Phase R Slice 6
/// sub-slice 6f, holistic review round 4 finding 1) -- the shared fail-closed behavior every exact
/// vocabulary-method call-recognition helper in this file now uses for an unparseable-but-mentioning
/// macro, rather than silently under-counting.
fn panic_on_unparseable_macro_mention(
    file: &std::path::Path,
    method_name: &str,
    tokens_text: &str,
) -> ! {
    panic!(
        "`{}` contains a macro invocation whose own tokens mention `{method_name}` but do not \
         parse as a comma-separated expression list -- this must be reviewed manually rather than \
         silently miscounted: {tokens_text}",
        file.display()
    );
}

/// Whether any macro invocation anywhere in `file` mentions `ident` in its own token text, outside
/// a string literal (Phase R Slice 6 sub-slice 6f, holistic review round 4 finding 2) -- `syn`
/// cannot expand a macro to see what it produces, so a macro-generated declaration or call
/// containing a forbidden identifier is otherwise invisible to every AST-path-based check. General
/// purpose (not method-call-specific): used both for the removed legacy hook's own name and for
/// `StorageBackend` inside the one reviewed bridge file.
fn file_mentions_ident_in_any_macro(file: &std::path::Path, ident: &str) -> bool {
    struct Finder<'a> {
        ident: &'a str,
        found: bool,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            let tokens_text = node.tokens.to_string();
            if macro_tokens_mention_ident_outside_string_literals(&tokens_text, self.ident) {
                self.found = true;
            }
            syn::visit::visit_macro(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut finder = Finder {
        ident,
        found: false,
    };
    syn::visit::Visit::visit_file(&mut finder, &parsed);
    finder.found
}

/// Counts every real call occurrence named `method_name`, within one file (Phase R Slice 6
/// sub-slice 6a) -- the counting counterpart to [`find_method_call_consumers`]'s per-file presence
/// check. Recognizes ordinary dot-call syntax (`receiver.method(..)`), fully-qualified UFCS syntax
/// (`Type::method(receiver, ..)`, matched by the callee path's own last segment -- Phase R Slice 6
/// sub-slice 6f, holistic review round 2 finding 1), a parenthesized/grouped UFCS callee
/// (`(Type::method)(..)` -- round 4 finding 1, via [`callee_path`]), and a call embedded inside any
/// macro whose own tokens parse as a comma-separated expression list (round 4 finding 1, via
/// [`try_parse_macro_as_expr_list`], recursing through nested macros the same way) -- confirmed
/// empirically necessary: `grax-storage/tests/phase5_gate.rs`'s and
/// `grax-server/src/phase5_gate.rs`'s own real `blocked_commit_arrivals()` calls include one each
/// wrapped in `assert!(wait_until(|| ..), "..")`, invisible to a purely AST-based dot/UFCS scan.
/// Fails closed (panics) if a macro's own tokens mention `method_name` but do not parse this way,
/// rather than silently under-counting.
fn count_method_call_occurrences_in_file(file: &std::path::Path, method_name: &str) -> usize {
    struct Counter<'a> {
        method_name: &'a str,
        file: &'a std::path::Path,
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter<'_> {
        fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
            if unraw(&node.method.to_string()) == self.method_name {
                self.count += 1;
            }
            syn::visit::visit_expr_method_call(self, node);
        }
        fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
            if callee_path(&node.func).is_some_and(|p| {
                p.segments
                    .last()
                    .is_some_and(|s| unraw(&s.ident.to_string()) == self.method_name)
            }) {
                self.count += 1;
            }
            syn::visit::visit_expr_call(self, node);
        }
        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            if let Some(exprs) = try_parse_macro_as_expr_list(node) {
                for expr in &exprs {
                    self.visit_expr(expr);
                }
            } else {
                let tokens_text = node.tokens.to_string();
                if macro_tokens_mention_ident_outside_string_literals(
                    &tokens_text,
                    self.method_name,
                ) {
                    panic_on_unparseable_macro_mention(self.file, self.method_name, &tokens_text);
                }
            }
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter {
        method_name,
        file,
        count: 0,
    };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// The subset of `files` containing a real, AST-level occurrence -- dot-call, UFCS call, a *bare*
/// path reference (e.g. `let arm = FaultPlan::arm_next_commit_failure;`, taking the associated
/// function as a value rather than calling it directly), or a macro-token mention -- of *any* name
/// in `method_names` (Phase R Slice 6 sub-slice 6f, holistic review round 1 finding 1, round 2
/// finding 1, round 3 finding 2) -- parses each file exactly once and checks membership per node,
/// rather than calling [`count_method_call_occurrences_in_file`] once per method name per file (an
/// `O(files * methods)` reparse cost this avoids). Deliberately over-inclusive for this population-
/// *discovery* purpose (a boolean presence check, unlike an exact-count helper): the bare-path-
/// reference check also matches the ordinary UFCS callee path (redundant with the `visit_expr_call`
/// check below), and the macro-token check cannot distinguish a genuine call from mere textual
/// mention -- both are safe here, since `found` only ever needs to become `true`, never an exact
/// count.
fn find_files_calling_any_method(
    files: &[std::path::PathBuf],
    method_names: &std::collections::BTreeSet<&str>,
) -> std::collections::BTreeSet<std::path::PathBuf> {
    struct Finder<'a> {
        method_names: &'a std::collections::BTreeSet<&'a str>,
        found: bool,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
            if self
                .method_names
                .contains(unraw(&node.method.to_string()).as_str())
            {
                self.found = true;
            }
            syn::visit::visit_expr_method_call(self, node);
        }
        fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
            if let syn::Expr::Path(p) = &*node.func {
                if p.path.segments.last().is_some_and(|s| {
                    self.method_names
                        .contains(unraw(&s.ident.to_string()).as_str())
                }) {
                    self.found = true;
                }
            }
            syn::visit::visit_expr_call(self, node);
        }
        fn visit_expr_path(&mut self, node: &'ast syn::ExprPath) {
            if node.path.segments.last().is_some_and(|s| {
                self.method_names
                    .contains(unraw(&s.ident.to_string()).as_str())
            }) {
                self.found = true;
            }
            syn::visit::visit_expr_path(self, node);
        }
        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            let tokens_text = node.tokens.to_string();
            for &name in self.method_names.iter() {
                if macro_tokens_mention_ident_outside_string_literals(&tokens_text, name) {
                    self.found = true;
                }
            }
            syn::visit::visit_macro(self, node);
        }
    }
    let mut out = std::collections::BTreeSet::new();
    for file in files {
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let mut finder = Finder {
            method_names,
            found: false,
        };
        syn::visit::Visit::visit_file(&mut finder, &parsed);
        if finder.found {
            out.insert(file.clone());
        }
    }
    out
}

/// Exact count, within one file, of a *bare* path reference to `method_name` -- a path whose last
/// segment is `method_name`, used as a value rather than as the direct callee of an `ExprCall`
/// (Phase R Slice 6 sub-slice 6f, holistic review round 3 finding 2). Deliberately excludes the
/// ordinary UFCS-call form (`Type::method_name(receiver, ..)`, already exactly accounted for by
/// [`count_method_call_occurrences_in_file`]'s own `visit_expr_call` branch): `visit_expr_call` is
/// overridden here to visit only a call's *arguments*, never descending into its own `func` callee
/// path via the default traversal, so a genuine UFCS call is never double-counted as a "bare"
/// reference. What remains -- e.g. `let arm = FaultPlan::arm_next_commit_failure;` taking the
/// associated function as a value -- is exactly what a caller uses to prove *zero* such references
/// exist within an already-known consumer file (its call counts are exact only if there is nothing
/// else referencing the same method name).
fn count_bare_path_references_to_method(file: &std::path::Path, method_name: &str) -> usize {
    struct Counter<'a> {
        method_name: &'a str,
        file: &'a std::path::Path,
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter<'_> {
        fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
            // Unconditionally skip `node.func` -- this already correctly excludes a
            // parenthesized/grouped UFCS callee (`(Type::method)(..)`), not just a direct
            // `Expr::Path` one, since it never descends into `func` at all regardless of shape.
            for arg in &node.args {
                self.visit_expr(arg);
            }
        }
        fn visit_expr_path(&mut self, node: &'ast syn::ExprPath) {
            if node
                .path
                .segments
                .last()
                .is_some_and(|s| unraw(&s.ident.to_string()) == self.method_name)
            {
                self.count += 1;
            }
            syn::visit::visit_expr_path(self, node);
        }
        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            if let Some(exprs) = try_parse_macro_as_expr_list(node) {
                for expr in &exprs {
                    self.visit_expr(expr);
                }
            } else {
                let tokens_text = node.tokens.to_string();
                if macro_tokens_mention_ident_outside_string_literals(
                    &tokens_text,
                    self.method_name,
                ) {
                    panic_on_unparseable_macro_mention(self.file, self.method_name, &tokens_text);
                }
            }
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter {
        method_name,
        file,
        count: 0,
    };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// Counts every real, AST-level occurrence of a *qualified* two-segment associated-function path
/// `type_name::fn_name(..)` (e.g. `FaultPlan::new`), within one file (Phase R Slice 6 sub-slice 6a).
/// Deliberately path-aware, unlike [`count_path_segment_occurrences_in_file`]: a bare last-segment
/// match on `"new"` alone would also count every unrelated `Arc::new`/`AtomicUsize::new` call in the
/// same file, so this instead requires the last two segments to be exactly `[type_name, fn_name]` in
/// order.
fn count_qualified_path_occurrences_in_file(
    file: &std::path::Path,
    type_name: &str,
    fn_name: &str,
) -> usize {
    struct Counter<'a> {
        type_name: &'a str,
        fn_name: &'a str,
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter<'_> {
        fn visit_path(&mut self, node: &'ast syn::Path) {
            let segments: Vec<String> = node
                .segments
                .iter()
                .map(|s| unraw(&s.ident.to_string()))
                .collect();
            if segments.len() >= 2 {
                let last_two = &segments[segments.len() - 2..];
                if last_two == [self.type_name, self.fn_name] {
                    self.count += 1;
                }
            }
            syn::visit::visit_path(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter {
        type_name,
        fn_name,
        count: 0,
    };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// Counts every real, AST-level occurrence of a *qualified* three-segment path `a::b::c` (e.g.
/// `redb::Database::open`), within one file (Phase R Slice 6 sub-slice 6b). Path-aware for the same
/// reason as [`count_qualified_path_occurrences_in_file`]: a bare last-segment match on `"open"`
/// alone would also count every unrelated `Database::open` call in the same file -- and this file's
/// own `phase5_statement.rs` consumer calls the neutral `grax_storage`-re-exported `Database::open`
/// (a different type) seven times elsewhere, which a two-segment or substring check could not tell
/// apart from the one raw `redb::Database::open` diagnostic call.
fn count_three_segment_qualified_path_occurrences_in_file(
    file: &std::path::Path,
    seg1: &str,
    seg2: &str,
    seg3: &str,
) -> usize {
    struct Counter<'a> {
        seg1: &'a str,
        seg2: &'a str,
        seg3: &'a str,
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter<'_> {
        fn visit_path(&mut self, node: &'ast syn::Path) {
            let segments: Vec<String> = node
                .segments
                .iter()
                .map(|s| unraw(&s.ident.to_string()))
                .collect();
            if segments.len() >= 3 {
                let last_three = &segments[segments.len() - 3..];
                if last_three == [self.seg1, self.seg2, self.seg3] {
                    self.count += 1;
                }
            }
            syn::visit::visit_path(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter {
        seg1,
        seg2,
        seg3,
        count: 0,
    };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// Every `impl redb::StorageBackend for <Type>` occurrence across the given directories, as
/// (file, implementing type name) pairs (Phase R Slice 6 sub-slice 6a). Distinguishes multiple
/// implementations inside the same file, unlike [`find_path_segment_consumers`]'s per-file
/// deduplication -- needed historically because `grax-server/src/service.rs` and `.../phase5_gate.rs`
/// each defined *two* distinct fault-injection backends before FI-08/FI-09 converted, and
/// `.../phase5_gate.rs` alone defined a second, later one (`PanicOnSyncBackend`/FI-11) before FI-11
/// converted in 6e's second pass. Both files now have zero remaining implementations -- the closed
/// universe's own `redb::StorageBackend` implementation count is permanently zero. The same-file-
/// multiple-impl granularity remains load-bearing for the general case (a reintroduced implementation
/// in either file must still be individually distinguishable, not merged into a single per-file
/// presence check).
fn find_storage_backend_impls(
    dirs: &[std::path::PathBuf],
) -> std::collections::BTreeSet<(std::path::PathBuf, String)> {
    struct Finder<'a> {
        file: &'a std::path::Path,
        found: &'a mut std::collections::BTreeSet<(std::path::PathBuf, String)>,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
            if let Some((_, trait_path, _)) = &node.trait_ {
                let is_storage_backend = trait_path
                    .segments
                    .last()
                    .is_some_and(|s| unraw(&s.ident.to_string()) == "StorageBackend");
                if is_storage_backend {
                    if let syn::Type::Path(type_path) = &*node.self_ty {
                        if let Some(seg) = type_path.path.segments.last() {
                            self.found
                                .insert((self.file.to_path_buf(), unraw(&seg.ident.to_string())));
                        }
                    }
                }
            }
            syn::visit::visit_item_impl(self, node);
        }
    }

    let mut impls = std::collections::BTreeSet::new();
    for dir in dirs {
        let mut files = Vec::new();
        collect_rs_files(dir, &mut files);
        for file in files {
            let source = std::fs::read_to_string(&file)
                .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
            let parsed: syn::File = syn::parse_file(&source)
                .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
            let mut finder = Finder {
                file: &file,
                found: &mut impls,
            };
            syn::visit::Visit::visit_file(&mut finder, &parsed);
        }
    }
    impls
}

/// Exact per-operation counts inside one named function's own body, plus any violation found
/// alongside them (Phase R Slice 6 sub-slice 6f Story 5, round 1/round 2/round 3 review findings).
/// Unlike a permit-by-category check, the caller compares every one of these counts against an
/// exact expected multiset -- so an operation *disappearing* (e.g. the diagnostic silently stops
/// calling `open_table`) is caught exactly as loudly as one *appearing* that shouldn't. The two
/// underscore-renamed-import counts are tracked per exact trait name, not combined into one total
/// (round 3 review finding): a combined total cannot distinguish
/// `use redb::{ReadableDatabase as _, ReadableTable as _};` (both permitted) from
/// `use redb::{ReadableDatabase as _, StorageBackend as _};` (one permitted, one forbidden) --
/// both produce the same total of two.
#[derive(Debug, Default, PartialEq, Eq)]
struct DiagnosticScopeRedbCounts {
    table_definition_paths: usize,
    database_open_paths: usize,
    open_table_calls: usize,
    readable_database_as_underscore_imports: usize,
    readable_table_as_underscore_imports: usize,
    violations: Vec<String>,
}

/// Scoped, item-level audit of one named function's own body, counting exactly the reviewed
/// diagnostic's own real redb operations -- a `TableDefinition` reference at any path position
/// (covering both the bare type, `redb::TableDefinition<..>`, and the associated-function call,
/// `redb::TableDefinition::new(..)`), a `Database::open` qualified path, the `open_table` raw escape
/// method (this diagnostic's own deliberate raw-table read, confirmed by direct inspection of its
/// real body -- unlike every other consumer in the closed population, this file's dev dependency
/// exists *because* it needs this exact raw operation), and exactly the two specific
/// `use redb::ReadableDatabase as _;` / `use redb::ReadableTable as _;` underscore-renamed trait
/// imports (needed to bring `.begin_read()`/`.open_table()`/`.iter()` into scope) -- and separately
/// flagging every other redb-rooted path, `StorageBackend` mention, any other redb-rooted import
/// leaf (a different trait name, a non-underscore rename, a bare name, or a glob -- each leaf of a
/// `use` tree is inspected individually, including every branch of a `UseTree::Group`, so a group
/// mixing one permitted and one forbidden leaf cannot hide the forbidden one behind the permitted
/// one; round 3 review finding), `legacy_redb`/`into_raw` raw escape method call, or a macro-hidden
/// mention of the redb crate, an unreviewed concrete `Redb*` type, a redb-derived alias, or the
/// `StorageBackend`/`legacy_redb`/`into_raw` vocabulary (mirroring `RedbBoundaryVisitor::visit_macro`'s
/// own checks plus that explicitly forbidden vocabulary; round 3 review finding -- without this, a
/// macro-hidden mention inside this exempted function would evade both this audit and the outer
/// visitor, which skips the function's body entirely) as a violation (Phase R Slice 6 sub-slice 6f
/// Story 5, round 1/round 2/round 3 review findings). `grax-query/tests/phase5_statement.rs`'s own
/// item-scoped `RedbBoundaryVisitor` exemption elsewhere in this file skips
/// `assert_exact_ddl_table_contents`'s entire body -- proving the *rest* of the file is clean, but
/// proving nothing about what is actually inside that one exempted function, including a
/// `use redb::StorageBackend as _;`-style import. `RedbBoundaryVisitor` itself *does* have its own
/// `visit_item_use` override (added in round 2 for the population at large), but never reaches one
/// declared inside an exempted function's body: its `visit_item_fn` override returns without
/// descending whenever the function name is in `permit_fn_names`, so `syn`'s traversal never visits
/// that function's own local `use` statements at all (round 3 review finding correcting an earlier,
/// inaccurate claim that `RedbBoundaryVisitor` lacked a `visit_item_use` override outright -- the
/// real gap is the skip-and-return, not a missing override). This is the complementary, narrower
/// check: it visits *inside* the named function (unlike the broader exemption, which never does),
/// and its own caller asserts every one of the returned counts against an exact expected value, not
/// merely that no violation was found.
fn audit_diagnostic_scope_redb_use(
    file: &std::path::Path,
    fn_name: &str,
    redb_crate_name: &str,
    redb_derived_names: &std::collections::HashSet<String>,
) -> DiagnosticScopeRedbCounts {
    /// One leaf of a `use` tree that is rooted at the external redb crate, keeping the *complete*
    /// path from (and including) the crate-root position up to but excluding the leaf's own
    /// identifier -- e.g. for `use redb::inner::{ReadableDatabase as _, StorageBackend};`, two
    /// leaves: `{path_prefix: ["redb", "inner"], name: "ReadableDatabase", rename: Some("_")}` and
    /// `{path_prefix: ["redb", "inner"], name: "StorageBackend", rename: None}` -- both correctly
    /// distinguished from the *direct* `redb::ReadableDatabase as _` leaf
    /// (`path_prefix: ["redb"]`), since only the direct, no-intermediate-segment form is one of the
    /// two permitted paths (round 4 review finding: round 3's version discarded every intermediate
    /// segment, so a nested `redb::inner::ReadableDatabase as _` was wrongly classified identical to
    /// the permitted direct form). A bare root import/rename (`use redb;` / `use redb as _;`) is its
    /// own distinct leaf with an *empty* `path_prefix` and `name == redb_crate_name` -- never
    /// confusable with a permitted leaf, since neither `"ReadableDatabase"` nor `"ReadableTable"`
    /// equals the crate's own name. `redb` is recognized as the external crate root only in the
    /// depth-0 position of each top-level/group branch (round 4 review finding: round 3's version
    /// set its root flag from a `seg == redb_crate_name` check performed at *every* depth, so a
    /// wholly unrelated local module happening to be named `redb` nested under some other crate root,
    /// e.g. `use foo::redb::ReadableDatabase as _;`, was wrongly treated as the external crate).
    struct RedbUseLeaf {
        path_prefix: Vec<String>,
        name: String,
        rename: Option<String>,
    }
    fn collect_redb_use_leaves(tree: &syn::UseTree, redb_crate_name: &str) -> Vec<RedbUseLeaf> {
        fn walk(
            tree: &syn::UseTree,
            depth: usize,
            prefix: &mut Vec<String>,
            redb_crate_name: &str,
            out: &mut Vec<RedbUseLeaf>,
        ) {
            match tree {
                syn::UseTree::Path(p) => {
                    let seg = unraw(&p.ident.to_string());
                    // At depth 0, `redb` is recognized as the crate root only in the leading
                    // position of this particular branch; a non-matching depth-0 segment (e.g.
                    // `foo` in `foo::redb::..`) means this whole branch is not redb-rooted at all,
                    // so it is discarded without ever descending into it -- `redb` appearing at a
                    // *deeper* position is a local module, not the external crate.
                    if depth > 0 || seg == redb_crate_name {
                        prefix.push(seg);
                        walk(&p.tree, depth + 1, prefix, redb_crate_name, out);
                        prefix.pop();
                    }
                }
                syn::UseTree::Name(n) => {
                    let seg = unraw(&n.ident.to_string());
                    if depth > 0 || seg == redb_crate_name {
                        out.push(RedbUseLeaf {
                            path_prefix: prefix.clone(),
                            name: seg,
                            rename: None,
                        });
                    }
                }
                syn::UseTree::Rename(r) => {
                    let seg = unraw(&r.ident.to_string());
                    if depth > 0 || seg == redb_crate_name {
                        out.push(RedbUseLeaf {
                            path_prefix: prefix.clone(),
                            name: seg,
                            rename: Some(unraw(&r.rename.to_string())),
                        });
                    }
                }
                syn::UseTree::Group(g) => {
                    // A group does not itself consume a path segment -- every item in it shares
                    // the same depth and prefix as the group itself (this also correctly handles a
                    // root-level group with no shared prefix, e.g. `use {redb::Foo, other::Bar};`,
                    // since each item is independently re-evaluated at depth 0).
                    for item in &g.items {
                        walk(item, depth, prefix, redb_crate_name, out);
                    }
                }
                syn::UseTree::Glob(_) => {
                    if depth > 0 {
                        out.push(RedbUseLeaf {
                            path_prefix: prefix.clone(),
                            name: "*".to_string(),
                            rename: None,
                        });
                    }
                    // A depth-0 glob (`use *;`) is not valid Rust syntax; nothing to record.
                }
            }
        }
        let mut out = Vec::new();
        let mut prefix = Vec::new();
        walk(tree, 0, &mut prefix, redb_crate_name, &mut out);
        out
    }

    struct Finder<'a> {
        fn_name: &'a str,
        redb_crate_name: &'a str,
        redb_derived_names: &'a std::collections::HashSet<String>,
        in_scope: bool,
        counts: DiagnosticScopeRedbCounts,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            let name = unraw(&node.sig.ident.to_string());
            let was_in_scope = self.in_scope;
            if name == self.fn_name {
                self.in_scope = true;
            }
            syn::visit::visit_item_fn(self, node);
            self.in_scope = was_in_scope;
        }
        fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
            if self.in_scope {
                for leaf in collect_redb_use_leaves(&node.tree, self.redb_crate_name) {
                    // Permitted only for the *direct* path (no intermediate segment between the
                    // crate root and the leaf -- `path_prefix.len() == 1`, i.e. exactly
                    // `[redb_crate_name]`), matching one of the two exact reviewed traits renamed
                    // to `_`. A bare root import (`path_prefix` empty, `name == redb_crate_name`)
                    // and any nested/renamed/globbed/other-named leaf all fall through to the
                    // violation arm.
                    match (
                        leaf.path_prefix.len(),
                        leaf.name.as_str(),
                        leaf.rename.as_deref(),
                    ) {
                        (1, "ReadableDatabase", Some("_")) => {
                            self.counts.readable_database_as_underscore_imports += 1;
                        }
                        (1, "ReadableTable", Some("_")) => {
                            self.counts.readable_table_as_underscore_imports += 1;
                        }
                        _ => {
                            let mut full_path = leaf.path_prefix.clone();
                            full_path.push(leaf.name.clone());
                            self.counts.violations.push(format!(
                                "disallowed redb-rooted import leaf inside `{}`: {}{}",
                                self.fn_name,
                                full_path.join("::"),
                                leaf.rename
                                    .as_deref()
                                    .map(|r| format!(" as {r}"))
                                    .unwrap_or_default(),
                            ));
                        }
                    }
                }
            }
            syn::visit::visit_item_use(self, node);
        }
        /// A `extern crate redb;`/`extern crate redb as raw;` declared inside the exempted
        /// function adds unreviewed redb use without changing any of the exact operation counts
        /// above, and without ever being caught by `visit_item_use` (an entirely different AST
        /// item) -- Phase R Slice 6 sub-slice 6f, holistic review round 4 finding 3.
        fn visit_item_extern_crate(&mut self, node: &'ast syn::ItemExternCrate) {
            if self.in_scope && unraw(&node.ident.to_string()) == self.redb_crate_name {
                self.counts.violations.push(format!(
                    "extern crate declaration rooted at the external redb crate inside `{}`",
                    self.fn_name
                ));
            }
            syn::visit::visit_item_extern_crate(self, node);
        }
        fn visit_path(&mut self, node: &'ast syn::Path) {
            if self.in_scope {
                let segments: Vec<String> = node
                    .segments
                    .iter()
                    .map(|s| unraw(&s.ident.to_string()))
                    .collect();
                let is_redb_rooted = segments.first().is_some_and(|s| {
                    s == self.redb_crate_name || self.redb_derived_names.contains(s)
                }) || segments.iter().any(|s| {
                    KV_REDB_CONCRETE_TYPE_NAMES.contains(&s.as_str()) || s == "StorageBackend"
                });
                if is_redb_rooted {
                    // `TableDefinition` is checked at *any* segment position, not just the last --
                    // it appears both as a bare type (`redb::TableDefinition<..>`, last segment) and
                    // as an associated-function call (`redb::TableDefinition::new(..)`, second-to-
                    // last segment) in this diagnostic's own real body.
                    let is_table_definition = segments.iter().any(|s| s == "TableDefinition");
                    let is_database_open = segments.len() >= 2
                        && segments[segments.len() - 2] == "Database"
                        && segments.last().map(String::as_str) == Some("open");
                    if is_table_definition {
                        self.counts.table_definition_paths += 1;
                    } else if is_database_open {
                        self.counts.database_open_paths += 1;
                    } else {
                        self.counts.violations.push(format!(
                            "disallowed redb-rooted path inside `{}`: {}",
                            self.fn_name,
                            segments.join("::")
                        ));
                    }
                }
            }
            syn::visit::visit_path(self, node);
        }
        fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
            if self.in_scope {
                let method = unraw(&node.method.to_string());
                // `open_table` is this diagnostic's own deliberate raw-table read (confirmed by
                // direct inspection of its real body) -- permitted here, unlike the general
                // population where all three of these are forbidden.
                if method == "open_table" {
                    self.counts.open_table_calls += 1;
                } else if matches!(method.as_str(), "legacy_redb" | "into_raw") {
                    self.counts.violations.push(format!(
                        "raw escape method call inside `{}`: {method}",
                        self.fn_name
                    ));
                }
            }
            syn::visit::visit_expr_method_call(self, node);
        }
        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            if self.in_scope {
                let tokens_text = node.tokens.to_string();
                if macro_tokens_mention_ident_outside_string_literals(
                    &tokens_text,
                    self.redb_crate_name,
                ) {
                    self.counts.violations.push(format!(
                        "macro token mentions the external redb crate inside `{}`: {tokens_text}",
                        self.fn_name
                    ));
                }
                for name in KV_REDB_CONCRETE_TYPE_NAMES {
                    if macro_tokens_mention_ident_outside_string_literals(&tokens_text, name) {
                        self.counts.violations.push(format!(
                            "macro token mentions unreviewed concrete kv::redb type `{name}` \
                             inside `{}`: {tokens_text}",
                            self.fn_name
                        ));
                    }
                }
                for name in self.redb_derived_names {
                    if macro_tokens_mention_ident_outside_string_literals(&tokens_text, name) {
                        self.counts.violations.push(format!(
                            "macro token mentions redb-derived alias `{name}` inside `{}`: \
                             {tokens_text}",
                            self.fn_name
                        ));
                    }
                }
                for name in ["StorageBackend", "legacy_redb", "into_raw"] {
                    if macro_tokens_mention_ident_outside_string_literals(&tokens_text, name) {
                        self.counts.violations.push(format!(
                            "macro token mentions forbidden identifier `{name}` inside `{}`: \
                             {tokens_text}",
                            self.fn_name
                        ));
                    }
                }
            }
            syn::visit::visit_macro(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut finder = Finder {
        fn_name,
        redb_crate_name,
        redb_derived_names,
        in_scope: false,
        counts: DiagnosticScopeRedbCounts::default(),
    };
    syn::visit::Visit::visit_file(&mut finder, &parsed);
    finder.counts
}

/// Every `(file, alias)` pair where a `use redb::StorageBackend as <alias>;`-style import renames the
/// `StorageBackend` trait to something other than its own name, across the given files (Phase R Slice
/// 6 sub-slice 6f Story 2, round 1 review finding) -- [`find_storage_backend_impls`] matches `impl ...
/// for X` only by the trait path's literal `"StorageBackend"` last segment, so a renamed import could
/// otherwise hide an implementation from it. Rather than teach that widely-reused helper to resolve
/// aliases (risking every one of its other, pre-existing callers), this closes the evasion at its
/// source: the rename itself is forbidden to exist at all outside the reviewed bridge's own file.
fn find_storage_backend_trait_aliases(
    files: &[std::path::PathBuf],
) -> std::collections::BTreeSet<(std::path::PathBuf, String)> {
    fn walk(
        tree: &syn::UseTree,
        file: &std::path::Path,
        out: &mut std::collections::BTreeSet<(std::path::PathBuf, String)>,
    ) {
        match tree {
            syn::UseTree::Path(p) => walk(&p.tree, file, out),
            syn::UseTree::Rename(r) if unraw(&r.ident.to_string()) == "StorageBackend" => {
                let alias = unraw(&r.rename.to_string());
                if alias != "StorageBackend" {
                    out.insert((file.to_path_buf(), alias));
                }
            }
            syn::UseTree::Group(g) => {
                for inner in &g.items {
                    walk(inner, file, out);
                }
            }
            _ => {}
        }
    }

    struct Finder<'a> {
        file: &'a std::path::Path,
        found: &'a mut std::collections::BTreeSet<(std::path::PathBuf, String)>,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
            walk(&node.tree, self.file, self.found);
            syn::visit::visit_item_use(self, node);
        }
    }

    let mut found = std::collections::BTreeSet::new();
    for file in files {
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let mut finder = Finder {
            file,
            found: &mut found,
        };
        syn::visit::Visit::visit_file(&mut finder, &parsed);
    }
    found
}

/// Every `redb`-derived local name a file's `use` imports bind, recursing into nested modules (Phase
/// R Slice 6 sub-slice 6f Story 2, round 1 review finding) -- unlike a flat scan of only
/// `parsed.items`, this also finds a `use redb::...` import declared inside a `mod { .. }` block
/// (e.g. a `#[cfg(test)] mod tests { use redb::StorageBackend; .. }`), which
/// [`RedbBoundaryVisitor`]'s own `redb_derived_names` must know about to catch a reference to it
/// anywhere in the same file.
fn collect_redb_derived_names_recursive(
    parsed: &syn::File,
    redb_crate_name: &str,
    file: &std::path::Path,
) -> std::collections::HashSet<String> {
    struct Finder<'a> {
        redb_crate_name: &'a str,
        file: &'a std::path::Path,
        found: std::collections::HashSet<String>,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
            collect_redb_derived_names(node, self.redb_crate_name, self.file, &mut self.found);
            syn::visit::visit_item_use(self, node);
        }
        /// `extern crate redb as raw;` binds a local alias exactly like a renamed `use` import, but
        /// through an entirely different AST item -- Phase R Slice 6 sub-slice 6f, holistic review
        /// round 1 finding 2: without this, such an alias could hide subsequent `raw::..` paths from
        /// every check that resolves aliases only through `collect_redb_derived_names`'s own
        /// `use`-only scan.
        fn visit_item_extern_crate(&mut self, node: &'ast syn::ItemExternCrate) {
            if unraw(&node.ident.to_string()) == self.redb_crate_name {
                if let Some((_, rename)) = &node.rename {
                    self.found.insert(unraw(&rename.to_string()));
                }
            }
            syn::visit::visit_item_extern_crate(self, node);
        }
    }
    let mut finder = Finder {
        redb_crate_name,
        file,
        found: std::collections::HashSet::new(),
    };
    syn::visit::Visit::visit_file(&mut finder, parsed);
    finder.found
}

/// Recursively checks whether any string value OR object key inside a `serde_json::Value` contains
/// `needle` as a substring (Phase R Slice 6 sub-slice 6f Story 2, round 1/round 2 review findings:
/// the old hook's absence must be proven in manifest configuration too, not just Rust source, and a
/// Cargo feature name is itself an object *key* -- not just a value -- while a dependency requirement
/// like `dep:create_with_backend_for_test` would only ever *contain*, not equal, the removed hook's
/// name). Operates on Cargo metadata's own resolved JSON, which is itself derived from each crate's
/// manifest -- consistent with this file's established preference for metadata-based checks over
/// raw-TOML-text ones.
fn json_value_contains_string(value: &serde_json::Value, needle: &str) -> bool {
    match value {
        serde_json::Value::String(s) => s.contains(needle),
        serde_json::Value::Array(items) => {
            items.iter().any(|v| json_value_contains_string(v, needle))
        }
        serde_json::Value::Object(map) => map
            .iter()
            .any(|(k, v)| k.contains(needle) || json_value_contains_string(v, needle)),
        _ => false,
    }
}

/// Counts every real, AST-level struct *declaration* named `name`, within one file (Phase R Slice 6
/// sub-slice 6d). Unlike [`count_path_segment_occurrences_in_file`], which only visits `syn::Path`
/// nodes, a struct's own declared identifier is an `Ident`, not a `Path` -- a reintroduced
/// `struct GatedBackend { .. }` with no further reference anywhere else in the file would pass a
/// path-segment check undetected. This visits `syn::ItemStruct` directly (recursing into nested
/// modules, mirroring [`find_storage_backend_impls`]'s own visitor shape), so a reintroduced
/// declaration is caught regardless of whether anything ever references it afterward.
fn count_struct_declarations_in_file(file: &std::path::Path, name: &str) -> usize {
    struct Counter<'a> {
        name: &'a str,
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter<'_> {
        fn visit_item_struct(&mut self, node: &'ast syn::ItemStruct) {
            if unraw(&node.ident.to_string()) == self.name {
                self.count += 1;
            }
            syn::visit::visit_item_struct(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter { name, count: 0 };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// Counts every real, AST-level free-function, inherent/trait-impl-method, OR trait-method-signature
/// *declaration* named `name`, within one file (Phase R Slice 6 sub-slice 6e). Visits `syn::ItemFn`
/// (a bare `fn` at module scope), `syn::ImplItemFn` (a method declared inside an `impl` block), and
/// `syn::TraitItemFn` (a method signature declared inside a `trait` block, with or without a default
/// body) -- a removed hook like `create_with_backend_for_test` was declared as the second form
/// (`impl Database { .. }`), which a naive `visit_item_fn`-only scan would silently miss (the exact
/// gap an earlier version of the now-removed redb-boundary visitor's own exception hit, and fixed,
/// for the same reason); the third form closes the remaining gap a reviewer round caught (a
/// reintroduction on, say, `DatabaseOwner` or another trait would otherwise evade this check
/// entirely, since a trait method signature is neither an `ItemFn` nor an `ImplItemFn`). Recurses
/// into nested modules, so a reintroduced declaration anywhere in the file is caught regardless of
/// whether anything ever calls it afterward.
fn count_fn_declarations_in_file(file: &std::path::Path, name: &str) -> usize {
    struct Counter<'a> {
        name: &'a str,
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter<'_> {
        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            if unraw(&node.sig.ident.to_string()) == self.name {
                self.count += 1;
            }
            syn::visit::visit_item_fn(self, node);
        }
        fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
            if unraw(&node.sig.ident.to_string()) == self.name {
                self.count += 1;
            }
            syn::visit::visit_impl_item_fn(self, node);
        }
        fn visit_trait_item_fn(&mut self, node: &'ast syn::TraitItemFn) {
            if unraw(&node.sig.ident.to_string()) == self.name {
                self.count += 1;
            }
            syn::visit::visit_trait_item_fn(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter { name, count: 0 };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// Counts every real, AST-level *struct-literal construction* (`Name { .. }` / `Name { .. }.into()`
/// etc., i.e. a `syn::ExprStruct` whose path's final segment is `name`), within one file (Phase R
/// Slice 6 sub-slice 6d, pass 3). Deliberately narrower than
/// [`count_path_segment_occurrences_in_file`], which also counts non-construction path references
/// (a `use`, a type annotation, or an `impl Trait for Name` line) -- this instead isolates exactly
/// the remaining *legacy construction sites*, which is what a transitional half-converted-obligation
/// audit needs to distinguish from the type's own still-legitimate `impl` line.
fn count_struct_literal_expressions_in_file(file: &std::path::Path, name: &str) -> usize {
    struct Counter<'a> {
        name: &'a str,
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter<'_> {
        fn visit_expr_struct(&mut self, node: &'ast syn::ExprStruct) {
            if node
                .path
                .segments
                .last()
                .is_some_and(|s| unraw(&s.ident.to_string()) == self.name)
            {
                self.count += 1;
            }
            syn::visit::visit_expr_struct(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter { name, count: 0 };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// Counts every real, AST-level *free/associated-function call expression* (`fn_name(..)` or
/// `path::to::fn_name(..)`, i.e. a `syn::ExprCall` whose callee path's final segment is `fn_name`),
/// within one file (Phase R Slice 6 sub-slice 6d, pass 3). Deliberately narrower than
/// [`count_path_segment_occurrences_in_file`], which also counts non-call path references (a `use`,
/// a type annotation, or a signature reference) -- "how many sites call X" needs a call-expression-
/// specific count, not merely a path-segment count that happens to coincide with it today. Uses the
/// same shared mechanism [`count_method_call_occurrences_in_file`] and its three siblings do (Phase
/// R Slice 6 sub-slice 6f, holistic review round 5 finding 1 -- this function was the one counting
/// mechanism the round 4 fix missed): [`callee_path`] resolves a parenthesized/grouped callee, and
/// `visit_macro` recurses into a successfully-[`try_parse_macro_as_expr_list`]-parsed macro's own
/// expressions, failing closed via [`panic_on_unparseable_macro_mention`] if the target name is
/// mentioned inside a macro that does not parse this way.
fn count_call_expressions_in_file(file: &std::path::Path, fn_name: &str) -> usize {
    struct Counter<'a> {
        fn_name: &'a str,
        file: &'a std::path::Path,
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter<'_> {
        fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
            if callee_path(&node.func).is_some_and(|p| {
                p.segments
                    .last()
                    .is_some_and(|s| unraw(&s.ident.to_string()) == self.fn_name)
            }) {
                self.count += 1;
            }
            syn::visit::visit_expr_call(self, node);
        }
        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            if let Some(exprs) = try_parse_macro_as_expr_list(node) {
                for expr in &exprs {
                    self.visit_expr(expr);
                }
            } else {
                let tokens_text = node.tokens.to_string();
                if macro_tokens_mention_ident_outside_string_literals(&tokens_text, self.fn_name) {
                    panic_on_unparseable_macro_mention(self.file, self.fn_name, &tokens_text);
                }
            }
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter {
        fn_name,
        file,
        count: 0,
    };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// Counts every real, AST-level string-literal occurrence exactly equal to `value` (a `syn::LitStr`
/// whose own parsed value matches), within one file (Phase R Slice 6 sub-slice 6e). Deliberately
/// AST-based rather than a raw text search, so a string appearing only inside a comment or a
/// differently-quoted/escaped equivalent is never miscounted.
fn count_string_literal_occurrences_in_file(file: &std::path::Path, value: &str) -> usize {
    struct Counter<'a> {
        value: &'a str,
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter<'_> {
        fn visit_lit_str(&mut self, node: &'ast syn::LitStr) {
            if node.value() == self.value {
                self.count += 1;
            }
            syn::visit::visit_lit_str(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter { value, count: 0 };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// The workspace's `crates/` directory, computed the same way every other helper in this file does
/// (`CARGO_MANIFEST_DIR`'s parent).
fn workspace_crates_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("grax-storage's Cargo.toml must live under a `crates/` directory")
        .to_path_buf()
}

/// Phase R Slice 5 sub-slice 5g Story 5, AC1/AC3: `Database::create_with_backend_for_test`'s real
/// consumer set, across the whole workspace (not just product crates -- `tests/*.rs` integration
/// targets sit outside every product crate's own module graph), is closed -- a new caller anywhere
/// fails until reviewed and added. The hook itself is now removed (Phase R Slice 6 sub-slice 6e's
/// second pass): the consumer set is therefore permanently the empty set -- nothing can ever call a
/// method that no longer exists. This test's own continued existence past the hook's removal is
/// deliberate, proving that permanent closure rather than being retired.
///
/// **Reduced from nine files to eight in Phase R Slice 6 sub-slice 6a** (`phase5_ddl.rs`/FI-01
/// converted), **eight to seven in 6b's first pass** (`grax/tests/embedded_gate.rs`/FI-02
/// converted), **seven to six in 6b's second pass** (`grax-query/tests/phase6d_slice1.rs`/FI-03
/// converted), **six to five in 6b's third pass**
/// (`grax-query/tests/phase5_statement.rs`/FI-04 converted -- this file's *unrelated* raw
/// `redb::TableDefinition`/`redb::Database::open` DDL-cardinality diagnostic remains and is not what
/// this test's own scan, which matches only the specific method-name pattern, detects), **five to
/// four in 6c's first pass** (`grax-storage/tests/crash.rs`/FI-05 converted), **four to three in
/// 6c's second pass** (`grax-storage/tests/index_scheduler.rs`/FI-06 converted), **three to two in
/// 6d's first pass** (`grax-storage/tests/phase5_gate.rs`/FI-07 converted, `grax-server/src/service.rs`
/// and `grax-server/src/phase5_gate.rs` unchanged through the rest of 6d since each still hosted a
/// residual FI-10/FI-11 call), **two to one in 6e's first pass**
/// (`grax-server/src/service.rs`/FI-10 converted -- that file's own `SchedulerPanicBackend` call is
/// gone), **and one to zero in 6e's second pass** (`grax-server/src/phase5_gate.rs`/FI-11 converted,
/// and the hook itself -- `Database::create_with_backend_for_test` and
/// `RedbDatabaseOwner::create_with_backend_for_test` -- removed entirely). All eleven converted
/// states are tracked instead by `fault_injection_inventory_reports_fi01_fi11_converted_and_zero_
/// legacy`, below.
#[test]
fn create_with_backend_for_test_has_exactly_the_reviewed_consumer_set() {
    let crates_dir = workspace_crates_dir();
    let dirs = [
        crates_dir.join("grax-storage/src"),
        crates_dir.join("grax-storage/tests"),
        crates_dir.join("grax-query/tests"),
        crates_dir.join("grax-server/src"),
        crates_dir.join("grax/tests"),
    ];
    let consumers = find_path_segment_consumers(&dirs, "create_with_backend_for_test");

    assert_eq!(
        consumers,
        std::collections::BTreeSet::new(),
        "`Database::create_with_backend_for_test`'s consumer set changed -- the hook itself no \
         longer exists, so any match here means either a stray textual reference or (impossibly, \
         since the symbol was removed) a new caller; either way it must be reviewed. `grax-storage/\
         src` is included in this scan (unlike its pre-removal form, which only needed to watch \
         downstream consumers) so a reintroduced call site inside the crate that once owned the hook \
         is caught too, not just a reintroduced call from outside it"
    );

    // A workspace build proves there is no unresolved *call* to a deleted function, but says nothing
    // about a *declaration* with zero callers -- an unused `fn`/method is a warning, not a compile
    // error, and clippy's own `-D warnings` dead-code lint does not fire for `pub`/`pub(crate)` items
    // it cannot prove are unreachable from outside the crate. Scan every `.rs` file under
    // `grax-storage/src` directly for a reintroduced declaration, regardless of whether anything
    // calls it.
    let mut src_files = Vec::new();
    collect_rs_files(&crates_dir.join("grax-storage/src"), &mut src_files);
    for file in &src_files {
        assert_eq!(
            count_fn_declarations_in_file(file, "create_with_backend_for_test"),
            0,
            "`{}` declares a function/method named `create_with_backend_for_test` -- both known \
             former declarations (`Database::create_with_backend_for_test` in `db.rs`, \
             `RedbDatabaseOwner::create_with_backend_for_test` in `kv/redb/mod.rs`) were removed in \
             Phase R Slice 6 sub-slice 6e's second pass; a reintroduced declaration anywhere in this \
             crate must be reviewed",
            file.display()
        );
    }
}

/// Phase R Slice 6 sub-slices 6a-6e (complete): the closed fault-injection conversion inventory, at
/// implementation identity, not just caller-file, granularity. FI-01 through FI-11 are ALL converted
/// obligations; zero `redb::StorageBackend` implementations remain anywhere in the closed universe.
/// A reintroduced implementation, a moved/renamed consumer, or a second FI-01/../FI-11 conversion
/// mode all fail until reviewed.
#[test]
fn fault_injection_inventory_reports_fi01_fi11_converted_and_zero_legacy() {
    let crates_dir = workspace_crates_dir();
    let fi01 = crates_dir.join("grax-storage/tests/phase5_ddl.rs");
    let fi02 = crates_dir.join("grax/tests/embedded_gate.rs");
    let fi03 = crates_dir.join("grax-query/tests/phase6d_slice1.rs");
    let fi04 = crates_dir.join("grax-query/tests/phase5_statement.rs");
    let fi05 = crates_dir.join("grax-storage/tests/crash.rs");
    let fi06 = crates_dir.join("grax-storage/tests/index_scheduler.rs");
    let fi07 = crates_dir.join("grax-storage/tests/phase5_gate.rs");
    let fi08 = crates_dir.join("grax-server/src/service.rs");
    let fi09 = crates_dir.join("grax-server/src/phase5_gate.rs");

    // FI-01 through FI-11 use exactly the new neutral constructor, and only they do -- scanned
    // across the complete four-directory consumer universe, not just each one's own crate, so a
    // neutral caller appearing anywhere else would be caught too. This is now the CLOSED nine-file
    // universe (fi08/fi10 share one file, fi09/fi11 share another) -- there is no later sub-slice
    // left to defer a new caller to.
    let dirs = [
        crates_dir.join("grax-storage/tests"),
        crates_dir.join("grax-query/tests"),
        crates_dir.join("grax-server/src"),
        crates_dir.join("grax/tests"),
    ];
    let fault_plan_callers = find_path_segment_consumers(&dirs, "create_with_fault_plan_for_test");
    let expected_fault_plan_callers: std::collections::BTreeSet<std::path::PathBuf> = [
        fi01.clone(),
        fi02.clone(),
        fi03.clone(),
        fi04.clone(),
        fi05.clone(),
        fi06.clone(),
        fi07.clone(),
        fi08.clone(),
        fi09.clone(),
    ]
    .into_iter()
    .collect();
    assert_eq!(
        fault_plan_callers, expected_fault_plan_callers,
        "`Database::create_with_fault_plan_for_test`'s consumer set changed -- Phase R Slice 6 \
         sub-slices 6a-6e convert exactly FI-01 through FI-11 (FI-08/FI-10 share `fi08`'s own file, \
         FI-09/FI-11 share `fi09`'s own file) -- this is the closed, permanent nine-file universe; \
         a new caller anywhere else must be reviewed before it can be added"
    );

    // FI-10's own exact-count assertions -- one named-thread commit-panic configuration call, one
    // arm site, one neutral constructor call (in addition to FI-08's own existing one in the same
    // file), one `FaultPlan::new()` (in addition to FI-08's own), and zero remaining
    // `SchedulerPanicBackend` surface of any kind.
    assert_eq!(
        count_method_call_occurrences_in_file(&fi08, "configure_panic_on_commit_for_named_thread"),
        1,
        "FI-10 must configure the named-thread commit panic from exactly one AST-level site"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi08, "arm_commit_panic"),
        1,
        "FI-10's single scenario must arm the commit panic exactly once"
    );
    assert_eq!(
        count_string_literal_occurrences_in_file(&fi08, "grax-index-scheduler"),
        1,
        "FI-10 must reference the exact real scheduler-worker thread name \
         (`grax_storage::scheduler`'s own `\"grax-index-scheduler\"`) from exactly one AST-level \
         string literal -- a different count means the target thread name changed or was duplicated"
    );
    assert_eq!(
        count_struct_declarations_in_file(&fi08, "SchedulerPanicBackend"),
        0,
        "the `SchedulerPanicBackend` struct declaration must have zero remaining AST-level \
         declarations -- the entire local scheduler-panic backend implementation is removed"
    );
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi08, "SchedulerPanicBackend"),
        0,
        "FI-10's local `SchedulerPanicBackend` type must have zero remaining AST-level references \
         of any kind (a use, a type annotation, a struct literal, or its own former `impl` line)"
    );
    assert_eq!(
        count_call_expressions_in_file(&fi08, "create_with_backend_for_test"),
        0,
        "the old (backend-based) constructor must have zero remaining AST-level call expressions \
         in this file -- FI-10 was its last caller here"
    );

    // FI-11's own exact-count assertions -- one durability-stage-panic configuration call, one arm
    // site, one neutral constructor call (in addition to FI-09's own existing one in the same file),
    // one `FaultPlan::new()` (in addition to FI-09's own), and zero remaining `PanicOnSyncBackend`
    // surface of any kind.
    assert_eq!(
        count_method_call_occurrences_in_file(&fi09, "configure_panic_at_durability_stage"),
        1,
        "FI-11 must configure the durability-stage panic from exactly one AST-level site"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi09, "arm_panic_at_durability_stage"),
        1,
        "FI-11's single scenario must arm the durability-stage panic exactly once"
    );
    assert_eq!(
        count_struct_declarations_in_file(&fi09, "PanicOnSyncBackend"),
        0,
        "the `PanicOnSyncBackend` struct declaration must have zero remaining AST-level \
         declarations -- the entire local durability-stage-panic backend implementation is removed"
    );
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi09, "PanicOnSyncBackend"),
        0,
        "FI-11's local `PanicOnSyncBackend` type must have zero remaining AST-level references of \
         any kind (a use, a type annotation, a struct literal, or its own former `impl` line)"
    );
    assert_eq!(
        count_call_expressions_in_file(&fi09, "create_with_backend_for_test"),
        0,
        "the old (backend-based) constructor must have zero remaining AST-level call expressions \
         anywhere -- FI-11 was its last caller in the entire closed universe, and the hook itself \
         (`Database::create_with_backend_for_test`) is now removed"
    );

    // FI-09's own exact-count assertions -- eight calls to the shared `open_gated_backend` helper
    // (one per FI-09 site), eight arm sites, and zero remaining `GatedBackend` surface of any kind.
    // `create_with_fault_plan_for_test`/`FaultPlan::new` counts are shared with FI-11 (both now
    // live in this same file), so they are checked as a combined total of two, immediately below.
    assert_eq!(
        count_call_expressions_in_file(&fi09, "create_with_fault_plan_for_test"),
        2,
        "FI-09 and FI-11 together must call the neutral constructor from exactly two AST-level \
         call expressions in this file (one each); an unexpected count means one of the two \
         conversions changed"
    );
    assert_eq!(
        count_call_expressions_in_file(&fi09, "open_gated_backend"),
        8,
        "exactly eight AST-level call expressions must invoke the shared FI-09 neutral setup \
         helper `open_gated_backend` -- one per FI-09 site; an unexpected count means a site \
         regressed to direct construction or a duplicate call was introduced"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi09, "arm_blocked_commit"),
        8,
        "FI-09's eight consuming sites must each arm the blocked-commit barrier exactly once"
    );
    assert_eq!(
        count_qualified_path_occurrences_in_file(&fi09, "FaultPlan", "new"),
        2,
        "FI-09 and FI-11 together must construct exactly two `FaultPlan`s in this file (one each); \
         an unexpected count means one of the two conversions changed"
    );
    assert_eq!(
        count_struct_declarations_in_file(&fi09, "GatedBackend"),
        0,
        "FI-09's local `GatedBackend` struct must have zero remaining AST-level declarations -- \
         the entire local blocking-backend implementation is removed once all eight sites convert"
    );
    assert_eq!(
        count_struct_literal_expressions_in_file(&fi09, "GatedBackend"),
        0,
        "FI-09 must have zero remaining `GatedBackend {{ .. }}` struct-literal construction sites"
    );
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi09, "GatedBackend"),
        0,
        "FI-09's local `GatedBackend` type must have zero remaining AST-level references of any \
         kind (a use, a type annotation, a struct literal, or its own former `impl` line)"
    );

    // FI-08's own exact-count assertions -- one neutral constructor call (the shared
    // `open_gated_backend` helper), two blocking arm sites, two blocking-wait sites (one per
    // consumer). `create_with_fault_plan_for_test`/`FaultPlan::new` counts are shared with FI-10
    // (both now live in this same file), so they are checked as a combined total of two, immediately
    // below, rather than duplicated per-FI here.
    assert_eq!(
        count_call_expressions_in_file(&fi08, "create_with_fault_plan_for_test"),
        2,
        "FI-08 and FI-10 together must call the neutral constructor from exactly two AST-level \
         call expressions in this file (one each); an unexpected count means one of the two \
         conversions changed"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi08, "arm_blocked_commit"),
        2,
        "FI-08's two consuming tests must each arm the blocked-commit barrier exactly once"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi08, "wait_until_blocked_commit_arrived"),
        2,
        "FI-08's two consuming tests must each use the genuine blocking-wait observation exactly \
         once -- this story's own discipline forbids the polling-counter style"
    );
    assert_eq!(
        count_qualified_path_occurrences_in_file(&fi08, "FaultPlan", "new"),
        2,
        "FI-08 and FI-10 together must construct exactly two `FaultPlan`s in this file (one each); \
         an unexpected count means one of the two conversions changed"
    );
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi08, "GatedBackend"),
        0,
        "FI-08's local `GatedBackend` type must have zero remaining path-level references (a use, a \
         type annotation, or a struct-literal expression) in `service.rs`"
    );
    assert_eq!(
        count_struct_declarations_in_file(&fi08, "GatedBackend"),
        0,
        "FI-08's local `GatedBackend` struct must have zero remaining AST-level declarations in \
         `service.rs` -- a path-segment check alone cannot see a struct's own declared identifier, \
         so a reintroduced `struct GatedBackend {{ .. }}` with no further reference elsewhere would \
         otherwise pass undetected"
    );

    // FI-07's own exact-count assertions -- one neutral constructor call, one blocking arm, one
    // `FaultPlan::new()`.
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi07, "create_with_fault_plan_for_test"),
        1,
        "FI-07 must call the neutral constructor from exactly one AST-level site; a second call \
         site would violate AC1's \"exactly one ... constructor\" requirement"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi07, "arm_blocked_commit"),
        1,
        "FI-07's single scenario must arm the blocked-commit barrier exactly once"
    );
    assert_eq!(
        count_qualified_path_occurrences_in_file(&fi07, "FaultPlan", "new"),
        1,
        "FI-07 must construct exactly one `FaultPlan`; a second `FaultPlan::new()` call site would \
         violate AC1's \"exactly one ... builder\" requirement"
    );

    // FI-05's own exact-count assertions -- one neutral constructor call, one byte-budget arm, one
    // `FaultPlan::new()`.
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi05, "create_with_fault_plan_for_test"),
        1,
        "FI-05 must call the neutral constructor from exactly one AST-level site; a second call \
         site would violate AC1's \"exactly one ... constructor\" requirement"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi05, "arm_no_space_after_bytes"),
        1,
        "FI-05's single scenario must arm the no-space budget exactly once"
    );
    assert_eq!(
        count_qualified_path_occurrences_in_file(&fi05, "FaultPlan", "new"),
        1,
        "FI-05 must construct exactly one `FaultPlan`; a second `FaultPlan::new()` call site would \
         violate AC1's \"exactly one ... builder\" requirement"
    );

    // FI-06's own exact-count assertions -- one neutral constructor call (the shared `open_backend`
    // helper), three arm sites (one per consuming test), one `FaultPlan::new()`.
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi06, "create_with_fault_plan_for_test"),
        1,
        "FI-06 must call the neutral constructor from exactly one AST-level site (the shared \
         `open_backend` helper); a second call site would violate AC1's \"exactly one ... \
         constructor\" requirement"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi06, "arm_intermittent_commit_failure"),
        3,
        "FI-06's three consuming tests must each arm the plan exactly once; an unexpected count \
         means one of the three consumers changed"
    );
    assert_eq!(
        count_qualified_path_occurrences_in_file(&fi06, "FaultPlan", "new"),
        1,
        "FI-06 must construct exactly one `FaultPlan` (inside the shared `open_backend` helper); a \
         second `FaultPlan::new()` call site would violate AC1's \"exactly one ... builder\" \
         requirement"
    );

    // Exactly one call site for the neutral constructor, exactly one arm site, and exactly one
    // `FaultPlan::new()` in FI-03's own file -- both of its two consumer tests (success and
    // failure) share the one `open_backend` helper, but only the failure test arms.
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi03, "create_with_fault_plan_for_test"),
        1,
        "FI-03 must call the neutral constructor from exactly one AST-level site (the shared \
         `open_backend` helper); a second call site would violate AC1's \"exactly one ... \
         constructor\" requirement"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi03, "arm_next_commit_failure"),
        1,
        "FI-03's failure-path test must arm the plan exactly once, and its success-path test must \
         not arm it at all; an unexpected count means one of the two consumers changed"
    );
    assert_eq!(
        count_qualified_path_occurrences_in_file(&fi03, "FaultPlan", "new"),
        1,
        "FI-03 must construct exactly one `FaultPlan` (inside the shared `open_backend` helper); a \
         second `FaultPlan::new()` call site would violate AC1's \"exactly one ... builder\" \
         requirement"
    );

    // FI-04's own exact-count assertions -- three legs (plain-write, PROFILE-write, and the 05f5
    // matrix's own Commit leg) share the one `open_backend_05f4` helper and each arms with its own
    // unique payload, never the plain no-payload variant.
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi04, "create_with_fault_plan_for_test"),
        1,
        "FI-04 must call the neutral constructor from exactly one AST-level site (the shared \
         `open_backend_05f4` helper); a second call site would violate AC1's \"exactly one ... \
         constructor\" requirement"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi04, "arm_next_commit_failure_with_payload"),
        3,
        "FI-04's three commit-failure legs must each arm with their own unique payload exactly \
         once; an unexpected count means one of the three consumers changed"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi04, "arm_next_commit_failure"),
        0,
        "FI-04 must exclusively use the payload-carrying arm variant, never the plain default-\
         payload one -- its redaction proof depends on scanning for each leg's own unique payload \
         string"
    );
    assert_eq!(
        count_qualified_path_occurrences_in_file(&fi04, "FaultPlan", "new"),
        1,
        "FI-04 must construct exactly one `FaultPlan` (inside the shared `open_backend_05f4` \
         helper); a second `FaultPlan::new()` call site would violate AC1's \"exactly one ... \
         builder\" requirement"
    );

    // FI-01's and FI-02's own exact-count assertions are unchanged by this pass (it touches neither
    // `phase5_ddl.rs` nor `embedded_gate.rs`) -- re-asserted here so this single test remains the
    // one place the cumulative FI-01+FI-02+FI-03+FI-04 state is checked together.
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi01, "create_with_fault_plan_for_test"),
        1,
        "FI-01 must still call the neutral constructor from exactly one AST-level site (the shared \
         setup helper)"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi01, "arm_next_commit_failure"),
        2,
        "FI-01's two scenarios (create-path, drop-path) must each still arm the plan exactly once"
    );
    assert_eq!(
        count_qualified_path_occurrences_in_file(&fi01, "FaultPlan", "new"),
        1,
        "FI-01 must still construct exactly one `FaultPlan` (inside the shared setup helper)"
    );
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi02, "create_with_fault_plan_for_test"),
        1,
        "FI-02 must still call the neutral constructor from exactly one AST-level site"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi02, "arm_next_commit_failure"),
        1,
        "FI-02's single scenario must still arm the plan exactly once"
    );
    assert_eq!(
        count_qualified_path_occurrences_in_file(&fi02, "FaultPlan", "new"),
        1,
        "FI-02 must still construct exactly one `FaultPlan`"
    );

    // Zero remaining `redb::StorageBackend` implementations anywhere in the closed universe.
    let impls = find_storage_backend_impls(&dirs);
    assert_eq!(
        impls,
        std::collections::BTreeSet::new(),
        "zero `redb::StorageBackend` implementations must remain across the closed universe -- a \
         reintroduced implementation, a moved/renamed consumer, or an unreviewed new one must be \
         reviewed before this closed set can be updated"
    );

    // Stronger than the impl-only check above: zero AST-level occurrences of the `StorageBackend`
    // path segment at all, catching a stray `use redb::StorageBackend`, a trait-bound reference, or
    // any other non-`impl` mention that `find_storage_backend_impls` (which visits only `impl ...
    // for` items) cannot see.
    for (label, file) in [
        ("FI-01 (`phase5_ddl.rs`)", &fi01),
        ("FI-02 (`embedded_gate.rs`)", &fi02),
        ("FI-03 (`phase6d_slice1.rs`)", &fi03),
        ("FI-04 (`phase5_statement.rs`)", &fi04),
        ("FI-05 (`crash.rs`)", &fi05),
        ("FI-06 (`index_scheduler.rs`)", &fi06),
        ("FI-07 (`phase5_gate.rs`)", &fi07),
        ("FI-08/FI-10 (`service.rs`)", &fi08),
        ("FI-09/FI-11 (`phase5_gate.rs`)", &fi09),
    ] {
        assert_eq!(
            count_path_segment_occurrences_in_file(file, "StorageBackend"),
            0,
            "{label} must have zero remaining AST-level references to `StorageBackend` of any \
             kind (import, trait bound, or impl) -- found one"
        );
    }
}

/// **Permanent closure** -- Phase R Slice 6 sub-slice 6d, Pass 4 (Story 9). Supersedes Pass 3's own
/// transitional four-converted/four-legacy checkpoint (Story 7): FI-09's remaining four "FI-09B"
/// sites (`plain_write_arbitration_distinguishes_precommit_from_irrevocable_commit` Row C,
/// `shutdown_finishes_inflight_commit_but_cancels_precommit_work`, `run_lifecycle_committing_case`,
/// `administrative_termination_after_commit_entry_cannot_interrupt_fsync`) now also use the neutral
/// `FaultPlan` seam via the shared `open_gated_backend` helper, and the local `GatedBackend`/
/// `WriteBarrier` implementation is removed entirely. FI-09 is therefore now a fully closed
/// obligation, proven here at the same AST-level, falsifiable granularity as every other FI in this
/// inventory.
#[test]
fn fault_injection_inventory_reports_fi09_fully_converted_and_the_local_blocking_backend_removed() {
    let crates_dir = workspace_crates_dir();
    let fi09 = crates_dir.join("grax-server/src/phase5_gate.rs");

    assert_eq!(
        count_call_expressions_in_file(&fi09, "create_with_fault_plan_for_test"),
        2,
        "FI-09 and FI-11 together must call the neutral constructor from exactly two AST-level \
         call expressions in this file (one each -- FI-09's own `open_gated_backend` helper, plus \
         FI-11's own site, converted in 6e's second pass)"
    );
    assert_eq!(
        count_qualified_path_occurrences_in_file(&fi09, "FaultPlan", "new"),
        2,
        "FI-09 and FI-11 together must construct exactly two `FaultPlan`s in this file (one each)"
    );
    assert_eq!(
        count_call_expressions_in_file(&fi09, "open_gated_backend"),
        8,
        "exactly eight AST-level call expressions must invoke the shared FI-09 neutral setup \
         helper `open_gated_backend` -- one per FI-09 site (four FI-09A, four FI-09B); an \
         unexpected count means a site regressed to direct construction or a duplicate call was \
         introduced"
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&fi09, "arm_blocked_commit"),
        8,
        "all eight FI-09 sites must arm the blocked-commit barrier exactly once each"
    );
    assert_eq!(
        count_struct_declarations_in_file(&fi09, "GatedBackend"),
        0,
        "the `GatedBackend` struct declaration must be fully removed now that all eight FI-09 \
         sites have converted -- a path-segment check alone cannot see a struct's own declared \
         identifier, so a reintroduced `struct GatedBackend {{ .. }}` with no further reference \
         elsewhere would otherwise pass undetected"
    );
    assert_eq!(
        count_struct_literal_expressions_in_file(&fi09, "GatedBackend"),
        0,
        "zero `GatedBackend {{ .. }}` struct-literal construction sites must remain -- all eight \
         FI-09 sites (four FI-09A, four FI-09B) now share the one neutral helper"
    );
    assert_eq!(
        count_path_segment_occurrences_in_file(&fi09, "GatedBackend"),
        0,
        "zero remaining AST-level path references to `GatedBackend` of any kind (a use, a type \
         annotation, a struct literal, or its own former `impl` line) -- the entire local \
         blocking-backend implementation, including its `impl redb::StorageBackend` block, is \
         removed"
    );
    assert_eq!(
        count_call_expressions_in_file(&fi09, "create_with_backend_for_test"),
        0,
        "the old (backend-based) constructor must have zero remaining AST-level call expressions \
         in this file -- FI-11 converted in 6e's second pass, and the hook itself is now removed"
    );

    let dirs = [
        crates_dir.join("grax-storage/tests"),
        crates_dir.join("grax-query/tests"),
        crates_dir.join("grax-server/src"),
        crates_dir.join("grax/tests"),
    ];
    let impls = find_storage_backend_impls(&dirs);
    assert!(
        !impls.contains(&(fi09.clone(), "GatedBackend".to_string())),
        "FI-09's `GatedBackend` must no longer implement `redb::StorageBackend` -- all eight sites \
         are converted and the local implementation is removed"
    );
    assert!(
        !impls.contains(&(fi09.clone(), "PanicOnSyncBackend".to_string())),
        "FI-11's `PanicOnSyncBackend` must no longer implement `redb::StorageBackend` -- it \
         converted in 6e's second pass and the local implementation is removed"
    );
}

/// Phase R Slice 6 sub-slices 6a-6e (complete), AC3 ("the plan is inactive by default,
/// deterministic when armed, and contains no unused capability ahead of its consumer"): `FaultPlan`'s
/// own closed, PERMANENT six-family method/field surface, checked directly against its source rather
/// than by code-review alone. 6b adds the optional-payload variant of the same one-shot commit-
/// failure capability (not a new capability), alongside FI-04, its own first real caller. 6c's first
/// pass adds the persistent semantic no-space byte budget, alongside FI-05, its own first real
/// caller; 6c's second pass adds the persistent intermittent commit failure, alongside FI-06, its
/// own first real caller -- a plain armed-forever boolean, deliberately with no probability/seed/
/// counter surface (RD-009: FI-06 is the sole intermittent consumer in the entire Slice 6 closed
/// inventory and never needs one). 6d's first pass adds the persistent blocked-commit barrier's
/// `arm`/`release`/counter-poll surface, alongside FI-07, its own first real caller; 6d's second pass
/// adds the blocking-wait observation (`wait_until_blocked_commit_arrived`), alongside FI-08, its own
/// first real caller. 6e's first pass adds the one-shot named-thread commit panic
/// (`configure_panic_on_commit_for_named_thread`/`arm_commit_panic`/`check_commit_panic`), alongside
/// FI-10, its own first real caller; 6e's second (and final) pass adds the one-shot durability-stage
/// panic (`configure_panic_at_durability_stage`/`arm_panic_at_durability_stage`/`check_panic_at_
/// durability_stage`), alongside FI-11, its own first real caller -- closing the six-family surface.
/// A method/field added here beyond these six families, ahead of a real caller, fails closed.
#[test]
fn fault_plan_exposes_all_six_fault_families() {
    let source = include_str!("../src/kv/fault.rs");
    let parsed: syn::File = syn::parse_file(source).expect("kv/fault.rs must parse");

    let mut fault_plan_methods = std::collections::BTreeSet::new();
    let mut fault_state_fields = std::collections::BTreeSet::new();
    for item in &parsed.items {
        match item {
            syn::Item::Impl(item_impl) => {
                let is_fault_plan = matches!(
                    &*item_impl.self_ty,
                    syn::Type::Path(p) if p.path.segments.last().is_some_and(|s| unraw(&s.ident.to_string()) == "FaultPlan")
                );
                if is_fault_plan {
                    for impl_item in &item_impl.items {
                        if let syn::ImplItem::Fn(f) = impl_item {
                            fault_plan_methods.insert(unraw(&f.sig.ident.to_string()));
                        }
                    }
                }
            }
            syn::Item::Struct(item_struct)
                if unraw(&item_struct.ident.to_string()) == "FaultState" =>
            {
                for field in &item_struct.fields {
                    if let Some(ident) = &field.ident {
                        fault_state_fields.insert(unraw(&ident.to_string()));
                    }
                }
            }
            _ => {}
        }
    }

    let expected_methods: std::collections::BTreeSet<String> = [
        "new",
        "arm_next_commit_failure",
        "arm_next_commit_failure_with_payload",
        "take_commit_failure",
        "arm_no_space_after_bytes",
        "check_no_space_budget",
        "arm_intermittent_commit_failure",
        "check_intermittent_failure",
        "arm_blocked_commit",
        "release_blocked_commit",
        "blocked_commit_arrivals",
        "wait_until_blocked_commit_arrived",
        "wait_if_blocked",
        "configure_panic_on_commit_for_named_thread",
        "arm_commit_panic",
        "check_commit_panic",
        "configure_panic_at_durability_stage",
        "arm_panic_at_durability_stage",
        "check_panic_at_durability_stage",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    assert_eq!(
        fault_plan_methods, expected_methods,
        "`FaultPlan`'s method surface changed -- this is the closed, permanent six-family surface \
         (commit failure, no-space budget, intermittent commit failure, blocked-commit barrier, \
         named-thread commit panic, durability-stage panic); a new method here would be an \
         unreviewed seventh capability"
    );

    let expected_fields: std::collections::BTreeSet<String> = [
        "commit_failure_payload",
        "no_space_remaining_bytes",
        "intermittent_commit_failure_armed",
        "blocked_commit",
        "blocked_commit_cv",
        "commit_panic",
        "commit_panic_armed",
        "commit_panic_fired",
        "durability_stage_panic_payload",
        "durability_stage_panic_armed",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    assert_eq!(
        fault_state_fields, expected_fields,
        "`FaultState`'s field set changed -- this is the closed, permanent six-family field set; an \
         added field would be an unreviewed seventh capability"
    );
}

/// Phase R Slice 6 sub-slice 6a: the internal adapter delegate,
/// `RedbDatabaseOwner::create_with_fault_plan_for_test` (`kv/redb/mod.rs`), has exactly one caller --
/// `Database::create_with_fault_plan_for_test` itself (`db.rs`) -- within `grax-storage/src`.
#[test]
fn redb_database_owner_create_with_fault_plan_for_test_has_exactly_one_caller() {
    let crates_dir = workspace_crates_dir();
    let consumers = find_path_segment_consumers(
        &[crates_dir.join("grax-storage/src")],
        "create_with_fault_plan_for_test",
    );
    let expected: std::collections::BTreeSet<std::path::PathBuf> =
        [crates_dir.join("grax-storage/src/db.rs")]
            .into_iter()
            .collect();
    assert_eq!(
        consumers, expected,
        "exactly one file under grax-storage/src may reference `create_with_fault_plan_for_test` -- \
         today that is `db.rs`'s own `Database::create_with_fault_plan_for_test` calling the \
         adapter delegate `RedbDatabaseOwner::create_with_fault_plan_for_test` (reached through the \
         neutral `SelectedDatabaseOwner` alias); any other file naming either (this scan cannot \
         distinguish which) must be reviewed before this pin can be widened; found: {consumers:?}"
    );
}

/// The resolved *package* names of every **dev** dependency (`kind == "dev"` in `cargo metadata`'s
/// own vocabulary) the named workspace member declares (Phase R Slice 5 sub-slice 5g Story 5) --
/// the dev-dependency counterpart to the pre-existing `normal_dependency_names`.
fn dev_dependency_names(packages: &[serde_json::Value], crate_name: &str) -> Vec<String> {
    let package = packages
        .iter()
        .find(|p| p["name"] == crate_name)
        .unwrap_or_else(|| panic!("`cargo metadata` has no package named `{crate_name}`"));
    package["dependencies"]
        .as_array()
        .expect("package.dependencies must be an array")
        .iter()
        .filter(|dep| dep["kind"] == "dev")
        .map(|dep| {
            dep["name"]
                .as_str()
                .expect("dependency.name must be a string")
                .to_string()
        })
        .collect()
}

/// The *local* identifier `crate_name`'s manifest binds the `redb` package to -- ordinarily `"redb"`
/// itself, but a Cargo-level rename (`raw = { package = "redb" }`) would make the local key `"raw"`
/// while `cargo metadata`'s resolved `name` field (what `normal_dependency_names` reads) stays
/// `"redb"` (Phase R Slice 5 sub-slice 5g, holistic-review finding). Story 3's source-side scan
/// (`collect_redb_derived_names`, `RedbBoundaryVisitor`) greps *source code* for this local key, not
/// the resolved package name, so it must resolve the same rename `cargo metadata` already tracks --
/// otherwise a rename would silently defeat the source-side half of the boundary while
/// `cargo_manifests_preserve_one_way_dependency_direction`'s resolved-name check kept working,
/// leaving the source-side half looking rename-proof when it wasn't. Panics if `crate_name` has no
/// normal-or-dev dependency named `redb` at all (a real precondition failure, not a case to paper
/// over with a default).
fn redb_local_key_for(crate_name: &str) -> String {
    let packages = cargo_metadata_packages();
    let package = packages
        .iter()
        .find(|p| p["name"] == crate_name)
        .unwrap_or_else(|| panic!("`cargo metadata` has no package named `{crate_name}`"));
    let dep = package["dependencies"]
        .as_array()
        .expect("package.dependencies must be an array")
        .iter()
        .find(|dep| dep["name"] == "redb")
        .unwrap_or_else(|| panic!("`{crate_name}` has no dependency resolving to `redb`"));
    match dep["rename"].as_str() {
        Some(rename) => rename.to_string(),
        None => "redb".to_string(),
    }
}

/// Like [`redb_local_key_for`], but returns the literal `"redb"` instead of panicking when the named
/// crate has no `redb` dependency at all (Phase R Slice 6 sub-slice 6f Story 2) -- `grax` has had zero
/// `redb` dependency (neither normal nor dev) since 6b, but `grax/tests/embedded_gate.rs` (FI-02) is
/// still one of the nine registered fault-injection consumers this pass audits. A crate with no `redb`
/// dependency at all cannot compile a real reference to any local alias of it, so no real path segment
/// can ever equal this literal fallback -- a safe default, not a weakened check.
fn redb_local_key_for_or_literal(crate_name: &str) -> String {
    let packages = cargo_metadata_packages();
    let package = packages
        .iter()
        .find(|p| p["name"] == crate_name)
        .unwrap_or_else(|| panic!("`cargo metadata` has no package named `{crate_name}`"));
    let has_redb_dependency = package["dependencies"]
        .as_array()
        .expect("package.dependencies must be an array")
        .iter()
        .any(|dep| dep["name"] == "redb");
    if has_redb_dependency {
        redb_local_key_for(crate_name)
    } else {
        "redb".to_string()
    }
}

/// Phase R Slice 6 sub-slice 6f Story 5, AC4: `grax-server` no longer needs `redb` directly at all --
/// neither a normal nor a dev dependency -- now that FI-08, FI-09, FI-10, and FI-11 (its own four
/// registered fault mappings) are all converted onto the neutral `FaultPlan` seam. Tied to Story 1's
/// own exact server mappings (not to a comment or a historical conversion count, per the division's
/// own explicit instruction): re-derives `EXPECTED_FI_RECORDS`'s own `grax-server` entries and
/// asserts there are exactly four, before checking the dependency itself is gone. Supersedes the
/// former `redb_remains_a_dev_only_dependency_for_query_and_server` (which asserted the *opposite*,
/// temporarily-retained state for `grax-server`, pending this very sub-slice) -- `grax-query`'s own,
/// still-current dev dependency is proved separately by
/// `grax_query_retains_redb_dev_dependency_only_for_the_out_of_scope_diagnostic`, below.
#[test]
fn grax_server_no_longer_depends_on_redb_directly() {
    let server_records: Vec<&FiRecord> = EXPECTED_FI_RECORDS
        .iter()
        .filter(|r| r.crate_name == "grax-server")
        .collect();
    assert_eq!(
        server_records.len(),
        4,
        "expected exactly four registered `grax-server` fault mappings (FI-08, FI-09, FI-10, \
         FI-11) before this test can conclude its `redb` dev dependency is unused; found: \
         {server_records:#?}"
    );

    let packages = cargo_metadata_packages();
    let normal = normal_dependency_names(&packages, "grax-server");
    let dev = dev_dependency_names(&packages, "grax-server");
    assert!(
        !normal.iter().any(|d| d == "redb"),
        "`grax-server` must never have a *normal* dependency resolving to `redb`; found: {normal:?}"
    );
    assert!(
        !dev.iter().any(|d| d == "redb"),
        "`grax-server` must no longer have a *dev* dependency resolving to `redb` now that FI-08, \
         FI-09, FI-10, and FI-11 are all converted; found: {dev:?}"
    );
}

/// Phase R Slice 6 sub-slice 6b, AC4 (extended in sub-slice 6f Story 5): Cargo metadata shows `grax`
/// no longer needs `redb` directly at all -- neither a normal nor a dev dependency -- now that
/// FI-02's conversion removed its sole real use (the `CommitFailBackend` fault seam in
/// `grax/tests/embedded_gate.rs`, converted onto the neutral `FaultPlan` seam). Reconfirmed through
/// both Cargo metadata (the dependency-kind check below) and syntax-aware source inspection (a zero
/// `redb`-rooted-path scan over every one of `grax`'s own classified files, using the literal
/// `"redb"` fallback since the crate has no dependency to resolve a rename against) -- a metadata-
/// only check alone could not, by itself, prove no *source-level* reference to a same-named local
/// module or macro-hidden mention survived.
#[test]
fn grax_no_longer_depends_on_redb_directly() {
    let packages = cargo_metadata_packages();
    let normal = normal_dependency_names(&packages, "grax");
    let dev = dev_dependency_names(&packages, "grax");
    assert!(
        !normal.iter().any(|d| d == "redb"),
        "`grax` must never have a *normal* dependency resolving to `redb`; found: {normal:?}"
    );
    assert!(
        !dev.iter().any(|d| d == "redb"),
        "`grax` must no longer have a *dev* dependency resolving to `redb` after FI-02's \
         conversion; found: {dev:?}"
    );

    let redb_crate_name = redb_local_key_for_or_literal("grax");
    let crate_dirs = product_crate_dirs();
    let grax_files: Vec<std::path::PathBuf> = all_product_crate_classified_files()
        .into_iter()
        .filter(|f| owning_product_crate(&crate_dirs, f) == "grax")
        .collect();
    assert!(
        !grax_files.is_empty(),
        "expected at least one classified file for `grax`"
    );
    for file in &grax_files {
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let redb_derived_names =
            collect_redb_derived_names_recursive(&parsed, &redb_crate_name, file);
        let mut offenders = Vec::new();
        let mut visitor = RedbBoundaryVisitor {
            file: file.clone(),
            redb_crate_name: &redb_crate_name,
            redb_derived_names: &redb_derived_names,
            permit_selected_alias: false,
            permit_fn_names: &[],
            offenders: &mut offenders,
        };
        syn::visit::Visit::visit_file(&mut visitor, &parsed);
        assert!(
            offenders.is_empty(),
            "`{}` references the external redb crate or an unreviewed concrete `Redb*` type -- \
             `grax` must have zero executable redb use anywhere; found: {offenders:?}",
            file.display()
        );
    }
}

/// Phase R Slice 6 sub-slice 6b, AC4: `grax-query`'s retained dev dependency on `redb` is
/// diagnostic-only, not a leftover fault-injection consumer. FI-04's conversion removed
/// `phase5_statement.rs`'s sole `redb::StorageBackend` use (`CommitFailBackend05f4`), but the file
/// keeps a separate, unrelated raw-table diagnostic (`redb::TableDefinition`/`redb::Database::open`,
/// reading the on-disk index catalog directly to assert a job's raw byte shape) that has never
/// implemented `StorageBackend` and is out of this sub-slice's scope. This test pins that
/// classification mechanically: the dev dependency still resolves, the diagnostic's own path
/// references are still present, and no fault-seam surface remains in the file.
#[test]
fn grax_query_retains_redb_dev_dependency_only_for_the_out_of_scope_diagnostic() {
    let packages = cargo_metadata_packages();
    let grax_query = packages
        .iter()
        .find(|p| p["name"] == "grax-query")
        .expect("grax-query package must exist in cargo metadata");
    let redb_deps: Vec<&serde_json::Value> = grax_query["dependencies"]
        .as_array()
        .expect("package.dependencies must be an array")
        .iter()
        .filter(|dep| dep["name"] == "redb")
        .collect();
    // Exact counts, not "at least one" (round 1/round 2 review findings): Story 5's own text
    // requires "exactly one retained dev dependency" and zero normal ones -- a second, duplicated,
    // renamed, target-scoped, or build-kind edge would otherwise pass unnoticed. Asserting
    // `redb_deps.len() == 1` first (round 2 fix) proves there is exactly one `redb`-named entry of
    // *any* kind at all, before the dev/normal-specific assertions below narrow to which kind it is.
    assert_eq!(
        redb_deps.len(),
        1,
        "`grax-query` must have exactly one dependency entry (of any kind) resolving to `redb`; \
         found: {redb_deps:?}"
    );
    let redb_dep = redb_deps[0];
    assert_eq!(
        redb_dep["kind"].as_str(),
        Some("dev"),
        "`grax-query`'s sole `redb` dependency entry must be dev-kind (the `phase5_statement.rs` \
         raw-table diagnostic, unrelated to fault injection); found: {redb_dep:?}"
    );
    assert!(
        redb_dep["rename"].is_null(),
        "`grax-query`'s sole `redb` dependency entry must not be renamed; found: {redb_dep:?}"
    );
    assert!(
        redb_dep["target"].is_null(),
        "`grax-query`'s sole `redb` dependency entry must be unconditional (not \
         `[target.'cfg(...)'.dependencies]`-scoped); found: {redb_dep:?}"
    );

    let crates_dir = workspace_crates_dir();
    let fi04 = crates_dir.join("grax-query/tests/phase5_statement.rs");

    assert!(
        count_path_segment_occurrences_in_file(&fi04, "TableDefinition") >= 2,
        "`phase5_statement.rs`'s unrelated raw-table diagnostic (`redb::TableDefinition` for the \
         index-by-definition and index-jobs tables) must remain -- it is out of Phase R Slice 6's \
         scope and is the reason `grax-query` keeps a dev dependency on `redb` at all"
    );
    assert_eq!(
        count_three_segment_qualified_path_occurrences_in_file(&fi04, "redb", "Database", "open"),
        1,
        "`phase5_statement.rs`'s unrelated raw-table diagnostic must still open the on-disk redb \
         file directly exactly once (`redb::Database::open`) -- this is a different `Database` type \
         from the neutral `grax_storage::Database` and is unaffected by FI-04's conversion"
    );

    assert_eq!(
        count_path_segment_occurrences_in_file(&fi04, "create_with_backend_for_test"),
        0,
        "`phase5_statement.rs` must have zero remaining references to the legacy \
         `create_with_backend_for_test` hook after FI-04's conversion onto the neutral `FaultPlan` \
         seam"
    );
    let fi04_dir = fi04.parent().expect("has a parent").to_path_buf();
    assert!(
        find_storage_backend_impls(std::slice::from_ref(&fi04_dir))
            .iter()
            .all(|(file, _)| file != &fi04),
        "`phase5_statement.rs` must no longer implement `redb::StorageBackend` -- FI-04's \
         `CommitFailBackend05f4` was removed by its conversion onto the neutral `FaultPlan` seam"
    );

    // Phase R Slice 6 sub-slice 6f Story 5: the diagnostic must be a *second-or-moved*-free, exactly
    // one AST-level declaration, and its item-scoped redb use must be the complete, exact executable
    // redb use across the whole crate -- not merely "present in this one file," which the checks
    // above alone would not rule out (a second copy elsewhere, or a stray redb reference outside the
    // diagnostic's own body, would both evade them).
    assert_eq!(
        count_fn_declarations_in_file(&fi04, "assert_exact_ddl_table_contents"),
        1,
        "`phase5_statement.rs` must declare `assert_exact_ddl_table_contents` exactly once -- a \
         second or moved diagnostic must be reviewed"
    );
    let redb_crate_name = redb_local_key_for("grax-query");
    let crate_dirs = product_crate_dirs();
    let grax_query_files: Vec<std::path::PathBuf> = all_product_crate_classified_files()
        .into_iter()
        .filter(|f| owning_product_crate(&crate_dirs, f) == "grax-query")
        .collect();
    for file in &grax_query_files {
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let redb_derived_names =
            collect_redb_derived_names_recursive(&parsed, &redb_crate_name, file);
        let permit_fn_names: &[&str] = if *file == fi04 {
            &["assert_exact_ddl_table_contents"]
        } else {
            &[]
        };
        let mut offenders = Vec::new();
        let mut visitor = RedbBoundaryVisitor {
            file: file.clone(),
            redb_crate_name: &redb_crate_name,
            redb_derived_names: &redb_derived_names,
            permit_selected_alias: false,
            permit_fn_names,
            offenders: &mut offenders,
        };
        syn::visit::Visit::visit_file(&mut visitor, &parsed);
        assert!(
            offenders.is_empty(),
            "`{}` references the external redb crate, an unreviewed concrete `Redb*` type, or a \
             raw escape method outside `phase5_statement.rs`'s one reviewed out-of-scope \
             diagnostic exception -- `grax-query`'s complete executable redb use must be exactly \
             that one item-scoped diagnostic; found: {offenders:?}",
            file.display()
        );
    }

    // The item-scoped exemption above skips `assert_exact_ddl_table_contents`'s own body entirely,
    // so it proves nothing about what is *inside* that one exempted function (round 1/round 2 review
    // findings). This complementary, narrower audit visits inside it and compares an exact expected
    // multiset of the diagnostic's own real operations -- not merely that no violation was found --
    // so an operation disappearing is caught exactly as loudly as one appearing that shouldn't.
    let fi04_source = std::fs::read_to_string(&fi04)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", fi04.display()));
    let fi04_parsed: syn::File = syn::parse_file(&fi04_source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", fi04.display()));
    let fi04_redb_derived_names =
        collect_redb_derived_names_recursive(&fi04_parsed, &redb_crate_name, &fi04);
    let diagnostic_counts = audit_diagnostic_scope_redb_use(
        &fi04,
        "assert_exact_ddl_table_contents",
        &redb_crate_name,
        &fi04_redb_derived_names,
    );
    let expected_diagnostic_counts = DiagnosticScopeRedbCounts {
        // Two bare-type references (`RAW_INDEX_BY_DEFINITION`/`RAW_INDEX_JOBS`'s own `const` type
        // annotations) plus two `TableDefinition::new(..)` associated calls.
        table_definition_paths: 4,
        database_open_paths: 1,
        open_table_calls: 2,
        // `use redb::ReadableDatabase as _;` and `use redb::ReadableTable as _;` -- exactly one of
        // each, tracked separately so a substitution (e.g. one of the two replaced with
        // `StorageBackend as _`) cannot hide behind an unchanged combined total.
        readable_database_as_underscore_imports: 1,
        readable_table_as_underscore_imports: 1,
        violations: Vec::new(),
    };
    assert_eq!(
        diagnostic_counts, expected_diagnostic_counts,
        "`assert_exact_ddl_table_contents`'s own body no longer matches its exact reviewed redb \
         operation multiset (4 `TableDefinition` paths, 1 `Database::open`, 2 `open_table` calls, \
         1 `ReadableDatabase as _` import, 1 `ReadableTable as _` import, zero violations)"
    );
}

/// Phase R Slice 5 sub-slice 5g Story 5, AC5: `graxbench/src/bin/adjacency-key-ceiling.rs` is the
/// sole file anywhere in the `graxbench` package with a real, AST-level `redb::` path reference --
/// every other `"redb"`-mentioning file in the package (confirmed by inspection before writing this
/// test) uses it only in doc-comment prose or as a substring of an unrelated local field/JSON-key
/// name (`redb_cache`, `redb_stored_bytes`, ...), never as an actual path, so this AST-based scan
/// correctly leaves them alone. No file in the package references `StorageBackend` anywhere,
/// confirming the benchmark package has no fault-seam consumer of its own.
#[test]
fn graxbench_adjacency_key_ceiling_is_the_sole_redb_using_file_with_no_storage_backend_use() {
    let graxbench_src = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/ has a parent")
        .parent()
        .expect("workspace root has a parent")
        .join("bench/graxbench/src");

    let redb_consumers = find_path_segment_consumers(std::slice::from_ref(&graxbench_src), "redb");
    let expected: std::collections::BTreeSet<std::path::PathBuf> =
        [graxbench_src.join("bin/adjacency-key-ceiling.rs")]
            .into_iter()
            .collect();
    assert_eq!(
        redb_consumers, expected,
        "graxbench's real redb-using file set changed -- a new AST-level `redb::` reference must be \
         reviewed before this pin can be widened; found: {redb_consumers:?}"
    );

    let storage_backend_consumers = find_path_segment_consumers(&[graxbench_src], "StorageBackend");
    assert!(
        storage_backend_consumers.is_empty(),
        "graxbench must have no fault-seam (StorageBackend) consumer of its own; found: \
         {storage_backend_consumers:?}"
    );
}

/// Phase R Slice 5 sub-slice 5g Story 5, AC6: the real production `TopologyImpl::store(...)` call
/// sites (`grax/src/db.rs`, `grax-query/src/dispatch.rs`) never trigger `RedbBoundaryVisitor`'s
/// external-redb-path or concrete-type-name checks. The selected topology constructor is a
/// backend-neutral associated function (the second path segment, never the first, and never a
/// `KV_REDB_CONCRETE_TYPE_NAMES` entry). This is a direct, targeted confirmation of these exact
/// files -- not merely an inference from Pass 4's broader
/// population-wide test passing -- explicitly preserving Phase 4 Slice 8's ownership of these sites
/// (an entirely separate, unrelated concern from sub-slice 5g's own `kv::redb` work). **Stricter
/// than, not an exact reproduction of, Pass 4's own population scan**: unlike
/// `no_production_source_outside_grax_storage_uses_redb_directly`, this test does not skip
/// `#[cfg(test)]`-ancestored items -- both files' real `TopologyImpl::store(...)` sites are
/// production code anyway, so the stricter scan finds the same (empty) result here.
#[test]
fn topology_impl_store_and_dotredb_filenames_never_trigger_the_boundary_scan() {
    let crates_dir = workspace_crates_dir();
    let files = [
        crates_dir.join("grax/src/db.rs"),
        crates_dir.join("grax-query/src/dispatch.rs"),
    ];

    let mut offenders = Vec::new();
    let empty = std::collections::HashSet::new();
    for file in &files {
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let mut visitor = RedbBoundaryVisitor {
            file: file.clone(),
            // Not `redb_local_key_for("grax-storage")`: this test's own two files belong to `grax`
            // and `grax-query`, neither of which renames its (dev-only) `redb` dependency -- the
            // literal `"redb"` is the correct, ordinary case here, and this test isn't exercising
            // the rename-robustness concern `redb_local_key_for` itself proves elsewhere.
            redb_crate_name: "redb",
            redb_derived_names: &empty,
            permit_selected_alias: false,
            permit_fn_names: &[],
            offenders: &mut offenders,
        };
        for item in &parsed.items {
            syn::visit::Visit::visit_item(&mut visitor, item);
        }
    }

    assert!(
        offenders.is_empty(),
        "`TopologyImpl::store(...)` and `.redb` filename strings must never be flagged by \
         RedbBoundaryVisitor -- found: {offenders:?}"
    );
}

/// Phase R Slice 5 sub-slice 5g Story 5, AC7: `RedbSnapshot::into_txn` has exactly one call site
/// under `crates/` -- `probe.into_txn()` inside `Database::lease_snapshot` (`db.rs`), the momentary
/// `R = ()` probe described in that method's own doc comment (no retention pin exists yet at that
/// point; the raw transaction is reclaimed immediately and rewrapped with the real retention token
/// once the pin exists). The scan does not reach `bench/graxbench` or `xtask` -- harmless since
/// `into_txn` is `pub(crate)` to `grax-storage` (confirmed against its own definition), so by Rust's
/// own privacy rules no call site could exist there regardless. This exact pattern was reviewed and
/// pinned, not eliminated, during 5f's own Pass-2 implementation and its closing holistic review --
/// see `kv/redb/mod.rs`'s own `RedbSnapshot::into_txn` doc comment for the full reasoning. A second
/// call site anywhere under `crates/` fails until reviewed.
#[test]
fn redb_snapshot_into_txn_has_exactly_one_call_site() {
    let crates_dir = workspace_crates_dir();
    let consumers = find_method_call_consumers(std::slice::from_ref(&crates_dir), "into_txn");
    let expected: std::collections::BTreeSet<std::path::PathBuf> =
        [crates_dir.join("grax-storage/src/db.rs")]
            .into_iter()
            .collect();
    assert_eq!(
        consumers, expected,
        "`RedbSnapshot::into_txn` must have exactly one call site (`Database::lease_snapshot` in \
         db.rs) -- a second call site must be reviewed before this pin can be widened; found: \
         {consumers:?}"
    );
}

/// One parsed data row of `kv/BACKEND_ADDITION.md`'s obligation table (Phase R Slice 5 sub-slice 5g
/// Story 6): the obligation name, its kind, and every backtick-quoted implementation name in its
/// third cell.
struct BackendAdditionRow {
    obligation: String,
    kind: String,
    implementations: Vec<String>,
}

/// Parses `kv/BACKEND_ADDITION.md`'s single Markdown table into rows (Phase R Slice 5 sub-slice 5g
/// Story 6) -- this document is the single source of truth for both the human-readable map and this
/// machine check, not a hand-duplicated summary of it, so the table cannot silently drift from what
/// this test verifies. A line is a data row if it starts with `|`, appears before the document's
/// first `##` heading (this table is the only content before that point; Story 7a's own later
/// sections each introduce their own differently-shaped `|`-leading content under their own `##`
/// heading, which must not be mistaken for a malformed obligation row), and its first cell is not a
/// Markdown table separator (a run of only `-`/`:` characters, ignoring whitespace) and not the
/// literal header text `Obligation`.
fn parse_backend_addition_rows(markdown: &str) -> Vec<BackendAdditionRow> {
    markdown
        .lines()
        .take_while(|line| !line.trim_start().starts_with("##"))
        .filter(|line| line.trim_start().starts_with('|'))
        .filter_map(|line| {
            let cells: Vec<&str> = line
                .trim()
                .trim_start_matches('|')
                .trim_end_matches('|')
                .split('|')
                .map(str::trim)
                .collect();
            assert_eq!(
                cells.len(),
                3,
                "kv/BACKEND_ADDITION.md has a `|`-leading line that doesn't split into exactly 3 \
                 cells (a stray `|`, or a column added/removed) -- fix the table, don't let a \
                 malformed row silently drop out of this check: {line:?}"
            );
            let is_separator = cells[0].chars().all(|c| c == '-' || c == ':');
            if is_separator || cells[0] == "Obligation" {
                return None;
            }
            let obligation = cells[0].trim_matches('`').to_string();
            let kind = cells[1].to_string();
            let implementations = cells[2]
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| {
                    // Strip backticks, then any trailing generic parameter list (`RedbSnapshot<R>`
                    // -> `RedbSnapshot`) so the name compares equal to its bare entry in
                    // `KV_REDB_CONCRETE_TYPE_NAMES`, which never includes generic parameters.
                    let name = s.trim_matches('`');
                    match name.find('<') {
                        Some(idx) => name[..idx].to_string(),
                        None => name.to_string(),
                    }
                })
                .collect();
            Some(BackendAdditionRow {
                obligation,
                kind,
                implementations,
            })
        })
        .collect()
}

/// Phase R Slice 5 sub-slice 5g Story 6, AC1/AC2/AC4: `kv/BACKEND_ADDITION.md` names every neutral
/// obligation the division requires, each with a non-empty kind and at least one real, currently-
/// defined selected implementation; states the no-multi-backend-dispatch claim; is linked from
/// `kv/mod.rs`'s own module doc comment; and references (rather than duplicates) the existing
/// 24-family mapping test.
#[test]
fn backend_addition_map_names_every_neutral_obligation_and_a_real_redb_implementation() {
    let markdown = include_str!("../src/kv/BACKEND_ADDITION.md");
    let rows = parse_backend_addition_rows(markdown);

    // The five rows this scan cannot derive automatically: plain data/error types (`CfId`,
    // `FamilyDescriptor`, `Codec`, `LogicalValue`) and an error-translation surface
    // (`StorageError`), none of which is a `trait` or a `Selected*` type alias, and none of which
    // has a "RedbCfId"/"RedbCodec"-style wrapper type to name -- their "Selected implementation(s)"
    // cell is prose (referencing the existing 24-family test, or naming the neutral types/functions
    // doing the translation), not a backtick-quoted `Redb*` name, so only their non-emptiness is
    // checked, never their content. Distinguishing these five from `kv`'s other, undocumented
    // internal data types (`TraversalBound`, `EncodedValue`, ...) needs domain judgement a
    // syntactic scan can't supply, so this small, explicitly-named residual stays hand-maintained.
    // Every *other* obligation (every `trait` and `Selected*` type alias in `kv/*.rs`, excluding
    // `kv/redb/**`) is asserted below via real set equality against the table, not a hardcoded list
    // -- so adding a 12th trait or a 9th `Selected*` alias to `kv` without updating this document
    // now fails loudly (round-1 review finding: the previous version only checked a fixed list was
    // a *subset* of the table's rows, so it could never detect a trait/alias the table had silently
    // stopped covering).
    const PROSE_DESCRIBED_OBLIGATIONS: &[&str] = &[
        "CfId",
        "FamilyDescriptor",
        "Codec",
        "LogicalValue",
        "StorageError",
    ];

    let kv_dir = workspace_crates_dir().join("grax-storage/src/kv");
    let mut kv_files = Vec::new();
    collect_rs_files(&kv_dir, &mut kv_files);
    let mut derived_obligations = std::collections::BTreeSet::new();
    for file in &kv_files {
        if file.starts_with(kv_dir.join("redb")) {
            // The selected implementation itself -- not part of the neutral obligation surface
            // this document maps.
            continue;
        }
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        // Top-level items only, via a direct match -- deliberately *not* a `syn::visit::Visit`
        // walk, whose default recursion would descend into inline `mod` bodies (round-1 review
        // finding: `family.rs`/`codec.rs` each have a `#[cfg(test)] mod tests { .. }`, and a
        // recursive visitor would have collected a trait/`Selected*` alias declared inside one,
        // even though test-only code is not part of the real obligation surface this document
        // maps). A direct match over `parsed.items` cannot descend into anything.
        for item in &parsed.items {
            match item {
                syn::Item::Trait(t) => {
                    derived_obligations.insert(unraw(&t.ident.to_string()));
                }
                syn::Item::Type(t) => {
                    let name = unraw(&t.ident.to_string());
                    if name.starts_with("Selected") {
                        derived_obligations.insert(name);
                    }
                }
                _ => {}
            }
        }
    }

    let table_obligations: std::collections::BTreeSet<String> = rows
        .iter()
        .map(|r| r.obligation.clone())
        .filter(|o| !PROSE_DESCRIBED_OBLIGATIONS.contains(&o.as_str()))
        .collect();
    // `SelectedSnapshot<R>` is spelled with its generic parameter in the table (for readability)
    // but bare in the real `syn::ItemType` scan; normalize both sides the same way `resolve_mod_file_path`-
    // adjacent parsing elsewhere in this file does, stripping a trailing `<...>` before comparing.
    let normalize = |name: &str| match name.find('<') {
        Some(idx) => name[..idx].to_string(),
        None => name.to_string(),
    };
    let table_obligations: std::collections::BTreeSet<String> =
        table_obligations.iter().map(|o| normalize(o)).collect();

    assert_eq!(
        table_obligations, derived_obligations,
        "kv/BACKEND_ADDITION.md's obligation rows (excluding the {PROSE_DESCRIBED_OBLIGATIONS:?} \
         prose-described residual) must exactly match the real set of `trait`s and `Selected*` \
         type aliases declared in kv/*.rs (excluding kv/redb/**) -- a mismatch means either the \
         document is missing a real obligation, or it documents one that no longer exists"
    );

    let present: std::collections::BTreeSet<&str> =
        rows.iter().map(|r| r.obligation.as_str()).collect();
    for obligation in PROSE_DESCRIBED_OBLIGATIONS {
        assert!(
            present.contains(obligation),
            "kv/BACKEND_ADDITION.md must name `{obligation}` -- found rows for: {present:?}"
        );
    }

    // The one reviewed exception where a raw external redb type (not a `Redb*`-prefixed wrapper)
    // implements a neutral trait directly -- see this file's own doc comment for the rationale.
    const RAW_TYPE_EXCEPTIONS: &[&str] = &["redb::WriteTransaction"];

    for row in &rows {
        assert!(
            !row.kind.is_empty(),
            "kv/BACKEND_ADDITION.md's `{}` row has an empty Kind cell",
            row.obligation
        );
        assert!(
            !row.implementations.is_empty(),
            "kv/BACKEND_ADDITION.md's `{}` row names no selected implementation",
            row.obligation
        );
        if PROSE_DESCRIBED_OBLIGATIONS.contains(&row.obligation.as_str()) {
            continue;
        }
        for implementation in &row.implementations {
            assert!(
                KV_REDB_CONCRETE_TYPE_NAMES.contains(&implementation.as_str())
                    || RAW_TYPE_EXCEPTIONS.contains(&implementation.as_str()),
                "kv/BACKEND_ADDITION.md's `{}` row names `{implementation}`, which is neither a \
                 known kv::redb concrete type (KV_REDB_CONCRETE_TYPE_NAMES) nor a reviewed raw-type \
                 exception -- add it to one of those lists only once confirmed real, or fix a typo",
                row.obligation
            );
        }
    }

    let cf_id_cell_text = markdown
        .lines()
        .find(|line| line.contains("| `CfId` |"))
        .expect("CfId row must exist in the raw markdown (presence already asserted above)");
    assert!(
        cf_id_cell_text.contains("table_definitions_exist_only_in_the_redb_implementation"),
        "kv/BACKEND_ADDITION.md's CfId row must reference the existing \
         `table_definitions_exist_only_in_the_redb_implementation` test by name rather than \
         duplicating the 24-family mapping; got: {cf_id_cell_text:?}"
    );

    assert!(
        markdown.contains("no runtime multi-backend dispatch"),
        "kv/BACKEND_ADDITION.md must state that an ordinary backend-selection change carries no \
         runtime multi-backend dispatch claim"
    );

    let kv_mod_source = include_str!("../src/kv/mod.rs");
    assert!(
        kv_mod_source.contains("BACKEND_ADDITION.md"),
        "kv/mod.rs's own module doc comment must link to BACKEND_ADDITION.md"
    );
}

/// Parses a Markdown numbered list (`1. ...`, `2. ...`, ...) appearing after a `## heading` line and
/// before the next `##` heading (or end of document) (Phase R Slice 5 sub-slice 5g Story 7a) --
/// used for `BACKEND_ADDITION.md`'s falsification-condition list.
fn parse_numbered_list_under_heading(markdown: &str, heading: &str) -> Vec<String> {
    let mut in_section = false;
    let mut items = Vec::new();
    for line in markdown.lines() {
        let trimmed = line.trim();
        if trimmed == heading {
            in_section = true;
            continue;
        }
        if in_section && trimmed.starts_with("##") {
            break;
        }
        if in_section {
            if let Some(rest) = trimmed.split_once(". ") {
                if rest.0.chars().all(|c| c.is_ascii_digit()) && !rest.0.is_empty() {
                    items.push(rest.1.trim().to_string());
                }
            }
        }
    }
    items
}

/// Parses a two-column Markdown table (`| A | B |`) appearing after a `## heading` line and before
/// the next `##` heading (Phase R Slice 5 sub-slice 5g Story 7a) -- used for `BACKEND_ADDITION.md`'s
/// operation-ownership table. Skips the header and separator rows the same way
/// `parse_backend_addition_rows` does.
fn parse_two_column_table_under_heading(markdown: &str, heading: &str) -> Vec<(String, String)> {
    let mut in_section = false;
    let mut rows = Vec::new();
    for line in markdown.lines() {
        let trimmed = line.trim();
        if trimmed == heading {
            in_section = true;
            continue;
        }
        if in_section && trimmed.starts_with("##") {
            break;
        }
        if in_section && trimmed.starts_with('|') {
            let cells: Vec<&str> = trimmed
                .trim_start_matches('|')
                .trim_end_matches('|')
                .split('|')
                .map(str::trim)
                .collect();
            if cells.len() != 2 {
                continue;
            }
            let is_separator = cells[0].chars().all(|c| c == '-' || c == ':');
            if is_separator || cells[0] == "Operation category" {
                continue;
            }
            rows.push((
                cells[0].trim_matches('`').to_string(),
                cells[1].trim_matches('`').to_string(),
            ));
        }
    }
    rows
}

/// One parsed data row of `kv/BACKEND_ADDITION.md`'s `## Fault injection decorator` table (Phase R
/// Slice 6 sub-slice 6f Story 3): the family label plus every backtick-quoted method name in its
/// three remaining cells. A cell whose entire content is the literal placeholder `(none)` parses as
/// an empty list, not as a single method literally named `(none)`. `configure_methods` is a `Vec`,
/// not an `Option`, so its own caller can assert its length is exactly 0 or 1 explicitly (round 1
/// review finding: silently taking only the first of a documented second configuration method,
/// via `.next()`, would hide a real authoring error rather than fail on it).
struct FaultDecoratorRow {
    family: String,
    arm_methods: Vec<String>,
    configure_methods: Vec<String>,
    control_methods: Vec<String>,
}

/// Parses `kv/BACKEND_ADDITION.md`'s `## Fault injection decorator` table (Phase R Slice 6 sub-slice
/// 6f Story 3) -- a four-column table, unlike [`parse_two_column_table_under_heading`]'s two, so
/// this is its own parser rather than a generalization of that one (a generalized N-column parser
/// would need to thread a column-count parameter through every existing call site for no present
/// benefit).
fn parse_fault_decorator_rows(markdown: &str) -> Vec<FaultDecoratorRow> {
    let heading = "## Fault injection decorator";
    let mut in_section = false;
    let mut rows = Vec::new();
    for line in markdown.lines() {
        let trimmed = line.trim();
        if trimmed == heading {
            in_section = true;
            continue;
        }
        if in_section && trimmed.starts_with("##") {
            break;
        }
        if in_section && trimmed.starts_with('|') {
            let cells: Vec<&str> = trimmed
                .trim_start_matches('|')
                .trim_end_matches('|')
                .split('|')
                .map(str::trim)
                .collect();
            assert_eq!(
                cells.len(),
                4,
                "kv/BACKEND_ADDITION.md's \"Fault injection decorator\" table has a `|`-leading \
                 line that doesn't split into exactly 4 cells: {line:?}"
            );
            let is_separator = cells[0].chars().all(|c| c == '-' || c == ':');
            if is_separator || cells[0] == "Family" {
                continue;
            }
            fn parse_names(cell: &str) -> Vec<String> {
                if cell == "(none)" {
                    return Vec::new();
                }
                cell.split(',')
                    .map(str::trim)
                    .map(|s| s.trim_matches('`').to_string())
                    .collect()
            }
            rows.push(FaultDecoratorRow {
                family: cells[0].trim_matches('`').to_string(),
                arm_methods: parse_names(cells[1]),
                configure_methods: parse_names(cells[2]),
                control_methods: parse_names(cells[3]),
            });
        }
    }
    rows
}

/// Phase R Slice 6 sub-slice 6f Story 3, AC3: `kv/BACKEND_ADDITION.md`'s `## Fault injection
/// decorator` table exactly matches the live fault vocabulary -- derived from the same closed,
/// reviewed `FAULT_FAMILY_ARM_METHODS`/`ARM_METHOD_CONFIGURE_METHOD`/`control_methods_for_family`
/// tables sub-slice 6f's own Story 1/2 already established and independently exhaustiveness-check
/// against `FaultPlan`'s real method surface, not a second, independently hand-maintained copy of
/// them -- and states the required "neutral decorator, not a physical obligation, Phase H owns real
/// kill/power-loss evidence" prose.
#[test]
fn backend_addition_map_covers_the_closed_fault_decorator_vocabulary() {
    let markdown = include_str!("../src/kv/BACKEND_ADDITION.md");
    let doc_rows = parse_fault_decorator_rows(markdown);
    // Asserted *before* collapsing into a map (round 1 review finding): a duplicate family row
    // would otherwise be silently discarded by `collect::<BTreeMap<_, _>>()`, which keeps only the
    // last entry for a repeated key, hiding a real authoring error rather than failing on it.
    assert_eq!(
        doc_rows.len(),
        6,
        "kv/BACKEND_ADDITION.md's fault-decorator table must have exactly 6 rows (one per closed \
         family, no duplicates); found {} rows: {:?}",
        doc_rows.len(),
        doc_rows.iter().map(|r| &r.family).collect::<Vec<_>>()
    );
    let doc_by_family: std::collections::BTreeMap<String, FaultDecoratorRow> = doc_rows
        .into_iter()
        .map(|r| (r.family.clone(), r))
        .collect();

    let mut live_families: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    for &(family, _) in FAULT_FAMILY_ARM_METHODS {
        live_families.insert(family);
    }
    assert_eq!(
        doc_by_family
            .keys()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>(),
        live_families,
        "kv/BACKEND_ADDITION.md's fault-decorator table names a family absent from \
         `FAULT_FAMILY_ARM_METHODS`, or is missing one that's present"
    );

    for &family in &live_families {
        let doc_row = &doc_by_family[family];

        let mut expected_arm_methods: Vec<&str> = FAULT_FAMILY_ARM_METHODS
            .iter()
            .filter(|&&(f, _)| f == family)
            .map(|&(_, method)| method)
            .collect();
        expected_arm_methods.sort_unstable();
        let mut doc_arm_methods: Vec<&str> =
            doc_row.arm_methods.iter().map(String::as_str).collect();
        doc_arm_methods.sort_unstable();
        assert_eq!(
            doc_arm_methods, expected_arm_methods,
            "kv/BACKEND_ADDITION.md's `{family}` row's construction/arm-method column doesn't \
             match FAULT_FAMILY_ARM_METHODS"
        );

        let mut expected_configure_methods: Vec<&str> = expected_arm_methods
            .iter()
            .filter_map(|arm| {
                ARM_METHOD_CONFIGURE_METHOD
                    .iter()
                    .find(|(a, _)| a == arm)
                    .map(|(_, configure)| *configure)
            })
            .collect();
        expected_configure_methods.sort_unstable();
        expected_configure_methods.dedup();
        let mut doc_configure_methods: Vec<&str> = doc_row
            .configure_methods
            .iter()
            .map(String::as_str)
            .collect();
        doc_configure_methods.sort_unstable();
        assert_eq!(
            doc_configure_methods, expected_configure_methods,
            "kv/BACKEND_ADDITION.md's `{family}` row's configuration-method column doesn't match \
             ARM_METHOD_CONFIGURE_METHOD -- expected exactly {expected_configure_methods:?}"
        );

        let mut expected_control_methods: Vec<&str> = control_methods_for_family(family).to_vec();
        expected_control_methods.sort_unstable();
        let mut doc_control_methods: Vec<&str> =
            doc_row.control_methods.iter().map(String::as_str).collect();
        doc_control_methods.sort_unstable();
        assert_eq!(
            doc_control_methods, expected_control_methods,
            "kv/BACKEND_ADDITION.md's `{family}` row's release/notification/observation-control \
             column doesn't match control_methods_for_family"
        );
    }

    for keyword in [
        "neutral",
        "test-only",
        "decorator",
        "Phase H",
        "does not need to reproduce",
        "physical fault",
    ] {
        assert!(
            markdown.contains(keyword),
            "kv/BACKEND_ADDITION.md's fault-decorator section must mention `{keyword}`"
        );
    }
}

/// Phase R Slice 6 sub-slice 6f Story 3, AC3: `grax-storage`'s `fault-injection` Cargo feature is
/// non-default, and every dependency edge across the whole workspace that requests it is a dev-kind
/// edge belonging to the exact reviewed set (`grax-storage`'s own self-reference plus `grax-server`,
/// `grax-query`, and `grax`) -- never a normal/product edge, a feature alias, or an unreviewed
/// consumer. Resolved via `cargo metadata`'s own dependency-kind and requested-features fields, not
/// hand-parsed manifest text, matching this file's own established preference.
#[test]
fn fault_injection_feature_is_non_default_and_activated_only_by_reviewed_dev_edges() {
    let packages = cargo_metadata_packages();
    let grax_storage = packages
        .iter()
        .find(|p| p["name"] == "grax-storage")
        .expect("grax-storage package must exist in cargo metadata");
    let features = grax_storage["features"]
        .as_object()
        .expect("package.features must be an object");
    assert!(
        features.contains_key("fault-injection"),
        "grax-storage must declare a `fault-injection` feature"
    );
    // Closes a feature-alias/evasion path: if `grax-storage` ever defined a second feature that
    // *forwards* to `fault-injection` (e.g. `some-alias = ["fault-injection"]`), a normal-kind
    // dependency edge could activate `fault-injection` transitively while requesting only the alias
    // by name, evading the per-edge `features` scan below (which only ever sees the literal string
    // each edge itself requests, not the fully resolved transitive feature set). `grax-storage`'s
    // own resolved `features` map has exactly one entry today, with an empty forward list -- proving
    // no such alias exists, rather than merely assuming it doesn't.
    assert_eq!(
        features.len(),
        1,
        "grax-storage must declare exactly one feature (`fault-injection`) -- a second feature \
         could forward to it, letting a normal-kind edge activate it by a different name; found: \
         {features:?}"
    );
    assert_eq!(
        features
            .get("fault-injection")
            .and_then(|v| v.as_array())
            .map(Vec::len),
        Some(0),
        "grax-storage's `fault-injection` feature must not forward to (enable) any other feature \
         or optional dependency"
    );
    let default_features: Vec<&str> = features
        .get("default")
        .and_then(|v| v.as_array())
        .map(|arr| arr.iter().filter_map(|v| v.as_str()).collect())
        .unwrap_or_default();
    assert!(
        !default_features.contains(&"fault-injection"),
        "`fault-injection` must not be part of grax-storage's own default feature set; found \
         default features: {default_features:?}"
    );

    // Counts the exact number of *matching dependency entries* and their exact (kind, rename,
    // target) shape, not merely the set of distinct package names that request the feature (round
    // 1/round 2 review findings): a duplicate, renamed, or `[target.'cfg(...)'.dependencies]`-scoped
    // second edge from an *already-requesting* package would otherwise pass unnoticed, since a
    // `BTreeSet<String>` of names (or even a per-package count alone) cannot distinguish a single
    // plain edge from a single renamed/target-scoped replacement edge.
    #[derive(Debug, PartialEq, Eq)]
    struct RequesterEdge {
        count: usize,
        all_plain_dev_edges: bool,
    }
    let mut requesting_entries: std::collections::BTreeMap<String, RequesterEdge> =
        std::collections::BTreeMap::new();
    for package in &packages {
        let name = package["name"]
            .as_str()
            .expect("package name must be a string");
        for dep in package["dependencies"]
            .as_array()
            .expect("package.dependencies must be an array")
        {
            if dep["name"] != "grax-storage" {
                continue;
            }
            let dep_features: Vec<&str> = dep["features"]
                .as_array()
                .expect("dependency.features must be an array")
                .iter()
                .filter_map(|v| v.as_str())
                .collect();
            if !dep_features.contains(&"fault-injection") {
                continue;
            }
            assert_eq!(
                dep["kind"].as_str(),
                Some("dev"),
                "`{name}`'s dependency edge onto `grax-storage` requests the `fault-injection` \
                 feature but is not a dev-kind edge (resolved kind: {:?}) -- this feature must \
                 never activate on a normal/product dependency edge",
                dep["kind"]
            );
            let is_plain = dep["kind"].as_str() == Some("dev")
                && dep["rename"].is_null()
                && dep["target"].is_null();
            let entry = requesting_entries
                .entry(name.to_string())
                .or_insert(RequesterEdge {
                    count: 0,
                    all_plain_dev_edges: true,
                });
            entry.count += 1;
            entry.all_plain_dev_edges &= is_plain;
        }
    }
    let expected_requesters: std::collections::BTreeMap<String, RequesterEdge> =
        ["grax-storage", "grax-server", "grax-query", "grax"]
            .into_iter()
            .map(|name| {
                (
                    name.to_string(),
                    RequesterEdge {
                        count: 1,
                        all_plain_dev_edges: true,
                    },
                )
            })
            .collect();
    assert_eq!(
        requesting_entries, expected_requesters,
        "the exact set of dependency entries requesting grax-storage's `fault-injection` feature \
         changed -- each of exactly four packages must have exactly one, plain (unrenamed, \
         unconditional), dev-kind edge; a new, removed, moved, duplicated, renamed, or \
         target-scoped requester must be reviewed"
    );

    // Holistic review round 2 finding 4: the per-edge scan above only ever sees a dependency edge's
    // own literal `features` array -- it cannot see a wholly different evasion path, Cargo's
    // dependency-feature-*forwarding* syntax, where some OTHER product package's own `[features]`
    // table names `"<local-key>/fault-injection"` (or the weak `"<local-key>?/fault-injection"` form)
    // as one of *its own* feature's forward targets. If that outer feature were `default` (or itself
    // forwarded into `default`), an ordinary product build would activate `fault-injection` without
    // any dependency edge ever literally requesting it -- exactly the "ordinary build enables the
    // test-only feature" outcome AC3 forbids. `<local-key>` is resolved per package (ordinarily the
    // literal `"grax-storage"`, but a renamed dependency entry would use its own rename instead --
    // Cargo's own validation only permits a `"pkg/feature"` forward to reference a *real* dependency
    // of that package, so this resolved set is exhaustive by construction).
    let products: std::collections::BTreeSet<&str> = product_packages().into_iter().collect();
    for package in &packages {
        let name = package["name"]
            .as_str()
            .expect("package name must be a string");
        if !products.contains(name) {
            continue;
        }
        let mut local_keys: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for dep in package["dependencies"]
            .as_array()
            .expect("package.dependencies must be an array")
        {
            if dep["name"] == "grax-storage" {
                let key = dep["rename"].as_str().unwrap_or("grax-storage");
                local_keys.insert(key.to_string());
            }
        }
        let feature_map = package["features"]
            .as_object()
            .expect("package.features must be an object");
        for (feature_name, forwards) in feature_map {
            let forwards = forwards
                .as_array()
                .expect("feature forward-list must be an array");
            for forward in forwards {
                let forward = forward
                    .as_str()
                    .expect("feature forward entry must be a string");
                for key in &local_keys {
                    let strong = format!("{key}/fault-injection");
                    let weak = format!("{key}?/fault-injection");
                    assert!(
                        forward != strong && forward != weak,
                        "`{name}`'s own `{feature_name}` feature forwards onto `{forward}` -- \
                         grax-storage's `fault-injection` feature must never be exposed via a \
                         dependency-feature forward from any product package's own feature, since \
                         an ordinary build enabling `{feature_name}` (e.g. if it is `default` or is \
                         itself forwarded into `default`) would then activate the test-only feature"
                    );
                }
            }
        }
    }

    // Mechanically pins the fault-decorator section's own closing sentence to the same real,
    // metadata-derived requester set above (round 1/round 2 review findings) -- scoped to just that
    // section's own text (not the whole document, where every requester name is trivially a
    // substring of some other, unrelated crate name elsewhere), and matched as an exact
    // backtick-quoted token (round 2 fix: a bare substring search for `"grax"` would trivially match
    // inside `"grax-query"`/`"grax-server"`/`"grax-storage"` too, proving nothing about whether the
    // bare crate name itself is genuinely named).
    let markdown = include_str!("../src/kv/BACKEND_ADDITION.md");
    let section_start = markdown
        .find("## Fault injection decorator")
        .expect("kv/BACKEND_ADDITION.md must have a `## Fault injection decorator` section");
    let section = &markdown[section_start..];
    let section = match section[1..].find("\n## ") {
        Some(next_heading) => &section[..next_heading + 1],
        None => section,
    };
    for requester in expected_requesters.keys() {
        let quoted = format!("`{requester}`");
        assert!(
            section.contains(quoted.as_str()),
            "kv/BACKEND_ADDITION.md's fault-decorator section must name {quoted} (as an exact, \
             backtick-quoted token) as one of the reviewed dev-only edges that activate \
             `fault-injection`"
        );
    }

    // Parses the section into the *exact* set of backtick-quoted product-crate-name tokens it
    // mentions (round 2 review finding: "contains each expected name" alone cannot reject an
    // undocumented fifth requester also being named) -- filtered to known product crate names, so a
    // family/method identifier elsewhere in the same section (e.g. `` `commit_failure` ``) is never
    // mistaken for a crate mention.
    let product_crate_names: std::collections::BTreeSet<&str> =
        product_packages().into_iter().collect();
    let mut mentioned_crates: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    let mut rest = section;
    while let Some(open) = rest.find('`') {
        let after_open = &rest[open + 1..];
        let Some(close) = after_open.find('`') else {
            break;
        };
        let token = &after_open[..close];
        if product_crate_names.contains(token) {
            mentioned_crates.insert(token);
        }
        rest = &after_open[close + 1..];
    }
    let expected_mentioned_crates: std::collections::BTreeSet<&str> =
        expected_requesters.keys().map(String::as_str).collect();
    assert_eq!(
        mentioned_crates, expected_mentioned_crates,
        "kv/BACKEND_ADDITION.md's fault-decorator section names a product-crate token outside the \
         exact real requester set, or is missing one -- an undocumented extra or dropped requester \
         must be reviewed"
    );
}

/// Phase R Slice 5 sub-slice 5g Story 7a, AC5 (artifact-completeness half): `BACKEND_ADDITION.md`
/// states all four falsification conditions for its own "ordinary backend-selection change" claim,
/// and names the owning module for all eight operation categories -- prose silently losing a
/// condition or a row fails this test, not just a manual re-read.
#[test]
fn backend_addition_map_states_falsification_conditions_and_operation_ownership() {
    let markdown = include_str!("../src/kv/BACKEND_ADDITION.md");

    let conditions = parse_numbered_list_under_heading(markdown, "## Falsification conditions");
    assert_eq!(
        conditions.len(),
        4,
        "kv/BACKEND_ADDITION.md's \"Falsification conditions\" section must list exactly 4 \
         conditions; found: {conditions:?}"
    );
    for keyword in [
        "graph behavior",
        "policy",
        "raw-engine escape",
        "persisted definition",
    ] {
        assert!(
            conditions.iter().any(|c| c.contains(keyword)),
            "expected a falsification condition mentioning `{keyword}`; found: {conditions:?}"
        );
    }

    let ownership_rows = parse_two_column_table_under_heading(markdown, "## Operation ownership");
    let categories: std::collections::BTreeSet<&str> =
        ownership_rows.iter().map(|(c, _)| c.as_str()).collect();
    let required_categories = [
        "Read",
        "Catalog",
        "Ordinary/bulk mutation",
        "DDL",
        "Scheduler",
        "Recovery",
        "Reclamation",
        "Pruning",
    ];
    assert_eq!(
        categories.len(),
        8,
        "kv/BACKEND_ADDITION.md's \"Operation ownership\" table must have exactly 8 rows; found: \
         {categories:?}"
    );
    for category in required_categories {
        assert!(
            categories.contains(category),
            "kv/BACKEND_ADDITION.md's \"Operation ownership\" table must name `{category}`; found: \
             {categories:?}"
        );
    }
    for (category, module) in &ownership_rows {
        assert!(
            !module.is_empty(),
            "kv/BACKEND_ADDITION.md's `{category}` ownership row names no owning module"
        );
    }
}

/// The seven "ordinary" modules named by sub-slice 5g's own division (Phase R Slice 5 sub-slice 5g
/// Story 7b): every real production `Database`-adjacent module outside `kv` itself, none of which
/// may import from the selected implementation at all. `db.rs`'s own former reviewed exception
/// (`RedbDatabaseOwner`, pinned in Pass 5, needed only by `create_with_backend_for_test`) is gone as
/// of Phase R Slice 6 sub-slice 6e's second pass -- the reviewed-exceptions allowlist is now empty.
const ORDINARY_MODULE_NAMES: &[&str] = &[
    "db",
    "catalog",
    "read",
    "scheduler",
    "prop_index",
    "record",
    "stats",
];

/// Phase R Slice 5 sub-slice 5g Story 7b, AC5 (import-direction half): none of the seven ordinary
/// modules may `use` anything from `crate::kv::redb` at all. `db.rs`'s own former reviewed exception
/// (`use crate::kv::redb::RedbDatabaseOwner;`, needed only by `create_with_backend_for_test`) is
/// gone as of Phase R Slice 6 sub-slice 6e's second pass -- `db.rs` reaches the selected owner
/// exclusively through the neutral `SelectedDatabaseOwner` alias now, so the reviewed-exceptions
/// allowlist below is empty. A `kv::redb` import reintroduced anywhere in these modules fails until
/// reviewed. These modules' *other* `kv::` imports (confirmed by inspection: only `db.rs` has any --
/// `kv::batch`/`kv::codec`/`kv::family`/`kv::owner`/`kv::point`/`kv::traversal`/`kv::write`, all
/// neutral submodules) remain unrestricted; this test only inspects paths rooted at `kv::redb`
/// specifically. The scan (via `syn::visit::Visit::visit_item`'s default recursion) descends into
/// inline module bodies, including `#[cfg(test)]` ones -- unlike Pass 6's deliberately non-recursive
/// obligation-surface scan, recursing here is the *safe* direction: a `kv::redb` import hidden
/// inside a test module would still be flagged, not silently exempted, so AC5's own "every non-test
/// item" framing is satisfied a fortiori (this scan checks a superset of non-test items, never a
/// subset).
#[test]
fn ordinary_modules_never_import_kv_redb_except_the_reviewed_database_owner_exception() {
    let src_dir = workspace_crates_dir().join("grax-storage/src");

    struct KvRedbImportFinder<'a> {
        names: &'a mut Vec<String>,
    }
    impl<'ast> syn::visit::Visit<'ast> for KvRedbImportFinder<'_> {
        fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
            // `crate::kv::redb::X` parses as nested `UseTree::Path`s: `crate` -> `kv` -> `redb` ->
            // the rest. Only a path rooted at exactly this three-segment prefix counts -- a
            // reference to the coincidentally-named external `redb` crate (`use redb::...;`, with
            // no `crate::kv::` prefix) is a different thing entirely and is not what this check is
            // about.
            fn collect_names_under_kv_redb(tree: &syn::UseTree, names: &mut Vec<String>) {
                match tree {
                    syn::UseTree::Name(n) => names.push(unraw(&n.ident.to_string())),
                    syn::UseTree::Rename(r) => names.push(unraw(&r.ident.to_string())),
                    syn::UseTree::Path(p) => collect_names_under_kv_redb(&p.tree, names),
                    syn::UseTree::Group(g) => {
                        for inner in &g.items {
                            collect_names_under_kv_redb(inner, names);
                        }
                    }
                    syn::UseTree::Glob(_) => names.push("*".to_string()),
                }
            }
            if let syn::UseTree::Path(p1) = &node.tree {
                if unraw(&p1.ident.to_string()) == "crate" {
                    if let syn::UseTree::Path(p2) = &*p1.tree {
                        if unraw(&p2.ident.to_string()) == "kv" {
                            // `redb` can be the root of a further path (`crate::kv::redb::X`, the
                            // real case in this crate today) or, less commonly, a bare module
                            // import with no further segment (`use crate::kv::redb;` or `use
                            // crate::kv::redb as X;`) -- both name the module itself and are
                            // treated the same way here (round-1 review finding: an earlier version
                            // only matched the `UseTree::Path` form, silently missing the bare
                            // form).
                            match &*p2.tree {
                                syn::UseTree::Path(p3)
                                    if unraw(&p3.ident.to_string()) == "redb" =>
                                {
                                    collect_names_under_kv_redb(&p3.tree, self.names);
                                }
                                syn::UseTree::Name(n) if unraw(&n.ident.to_string()) == "redb" => {
                                    self.names.push("redb".to_string());
                                }
                                syn::UseTree::Rename(r)
                                    if unraw(&r.ident.to_string()) == "redb" =>
                                {
                                    self.names.push("redb".to_string());
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            syn::visit::visit_item_use(self, node);
        }
    }

    const REVIEWED_EXCEPTIONS: &[(&str, &str)] = &[];

    for module in ORDINARY_MODULE_NAMES {
        let file = src_dir.join(format!("{module}.rs"));
        let source = std::fs::read_to_string(&file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let mut names = Vec::new();
        let mut finder = KvRedbImportFinder { names: &mut names };
        for item in &parsed.items {
            syn::visit::Visit::visit_item(&mut finder, item);
        }

        let allowed: Vec<&str> = REVIEWED_EXCEPTIONS
            .iter()
            .filter(|(m, _)| m == module)
            .map(|(_, name)| *name)
            .collect();
        for name in &names {
            assert!(
                allowed.contains(&name.as_str()),
                "`{module}.rs` imports `{name}` from `crate::kv::redb`, which is not one of this \
                 module's reviewed exceptions ({allowed:?}) -- a new import from an ordinary module \
                 into the selected implementation must be reviewed before it can be added here \
                 (this is exactly the policy-relocation-into-the-adapter risk sub-slice 5g's own \
                 falsification conditions name)"
            );
        }
    }
}

/// The closed, reviewed mapping from a `FaultPlan` arm-method name to the semantic fault family it
/// belongs to (Phase R Slice 6 sub-slice 6f Story 1). `arm_next_commit_failure` and
/// `arm_next_commit_failure_with_payload` share the "commit_failure" family (the plain and
/// payload-carrying variants of the same semantic fault, per the division's own "shared arming...
/// handles configure or observe that mode without constituting a second builder call" rule); every
/// other family has exactly one arm method. This table's own exhaustiveness against `FaultPlan`'s
/// real, freshly re-parsed `arm_*` method surface is independently checked by
/// `independent_fi_registry_derives_exactly_six_families_eleven_mappings_nine_targets_four_crates`,
/// below, so an added arm method cannot silently evade classification by omission.
const FAULT_FAMILY_ARM_METHODS: &[(&str, &str)] = &[
    ("commit_failure", "arm_next_commit_failure"),
    ("commit_failure", "arm_next_commit_failure_with_payload"),
    ("no_space", "arm_no_space_after_bytes"),
    ("intermittent", "arm_intermittent_commit_failure"),
    ("blocked_commit", "arm_blocked_commit"),
    ("commit_panic", "arm_commit_panic"),
    ("durability_stage_panic", "arm_panic_at_durability_stage"),
];

/// Every `arm_*`-prefixed method name declared on `impl FaultPlan` in `kv/fault.rs`, re-parsed fresh
/// from source (Phase R Slice 6 sub-slice 6f Story 1) -- deliberately independent of
/// `fault_plan_exposes_all_six_fault_families`'s own whitelist scan (a different test, elsewhere in
/// this file), so this test's own exhaustiveness proof does not silently depend on that other test's
/// AST walk.
fn fault_plan_arm_method_names() -> std::collections::BTreeSet<String> {
    let source = include_str!("../src/kv/fault.rs");
    let parsed: syn::File = syn::parse_file(source).expect("kv/fault.rs must parse");
    let mut names = std::collections::BTreeSet::new();
    for item in &parsed.items {
        if let syn::Item::Impl(item_impl) = item {
            let is_fault_plan = matches!(
                &*item_impl.self_ty,
                syn::Type::Path(p) if p.path.segments.last().is_some_and(|s| unraw(&s.ident.to_string()) == "FaultPlan")
            );
            if is_fault_plan {
                for impl_item in &item_impl.items {
                    if let syn::ImplItem::Fn(f) = impl_item {
                        let name = unraw(&f.sig.ident.to_string());
                        if name.starts_with("arm_") {
                            names.insert(name);
                        }
                    }
                }
            }
        }
    }
    names
}

/// Every `pub fn` declared on `impl FaultPlan` in `kv/fault.rs`, excluding the constructor `new`
/// (Phase R Slice 6 sub-slice 6f, holistic review round 1 finding 3): the complete test-facing
/// vocabulary surface, independent of `fault_plan_arm_method_names`'s own narrower `arm_`-prefix-only
/// scan. Every `pub(crate)`-visibility method (the six `check_*`/`take_*`/`wait_if_blocked`
/// consumption methods the selected implementation itself calls, never reachable from a test) is
/// excluded by construction, since only `syn::Visibility::Public` items are collected -- confirmed by
/// direct inspection of `kv/fault.rs`'s own source that every arm/configure/control method is `pub`
/// and every consumption method is `pub(crate)`, with no third visibility level in use. Without this,
/// a new public configure or control method could be added to `FaultPlan` and remain absent from
/// `ARM_METHOD_CONFIGURE_METHOD`/`FAMILY_CONTROL_METHODS` (and therefore from
/// `BACKEND_ADDITION.md`'s own checked map, which is verified only against those same two tables)
/// while every existing assertion kept passing.
fn fault_plan_public_method_names_excluding_new() -> std::collections::BTreeSet<String> {
    let source = include_str!("../src/kv/fault.rs");
    let parsed: syn::File = syn::parse_file(source).expect("kv/fault.rs must parse");
    let mut names = std::collections::BTreeSet::new();
    for item in &parsed.items {
        if let syn::Item::Impl(item_impl) = item {
            let is_fault_plan = matches!(
                &*item_impl.self_ty,
                syn::Type::Path(p) if p.path.segments.last().is_some_and(|s| unraw(&s.ident.to_string()) == "FaultPlan")
            );
            if is_fault_plan {
                for impl_item in &item_impl.items {
                    if let syn::ImplItem::Fn(f) = impl_item {
                        let name = unraw(&f.sig.ident.to_string());
                        if name == "new" {
                            continue;
                        }
                        if matches!(f.vis, syn::Visibility::Public(_)) {
                            names.insert(name);
                        }
                    }
                }
            }
        }
    }
    names
}

/// The closed, reviewed mapping from an arm method that has its own separate configuration step to
/// that configure method's name (Phase R Slice 6 sub-slice 6f Story 1, round 3 review finding: the
/// approved division's own Story 1 scope requires "neutral construction/configuration identity," not
/// just family/target identity). Only the two three-part configure/arm/consume capabilities
/// (established in 6e as the first and only capabilities with this shape) have an entry; every other
/// family arms directly with no separate configuration call.
const ARM_METHOD_CONFIGURE_METHOD: &[(&str, &str)] = &[
    (
        "arm_commit_panic",
        "configure_panic_on_commit_for_named_thread",
    ),
    (
        "arm_panic_at_durability_stage",
        "configure_panic_at_durability_stage",
    ),
];

/// One reviewed, exact FI record: a single (crate, source target, fault family, neutral construction
/// identity, configuration identity) mapping, satisfying the approved `6f-division.md`'s own Story 1
/// requirement for records containing "stable ID, family, crate, source target, neutral
/// construction/configuration identity, and the shared control sites belonging to that mapping"
/// (round 3 review finding: the prior per-family-count-only registry did not model this). `id` is a
/// stable planning label (not a locked Rust API spelling, matching the division's own "capability
/// names are stable planning labels" convention), not the FI-01..FI-11 numbering, to keep this
/// test's own derivation independent of that other table's identifiers. There are exactly eleven of
/// these: nine source targets host one record each, and two (`grax-server/src/service.rs`,
/// `grax-server/src/phase5_gate.rs`) each host two, matching the FI-08/FI-10 and FI-09/FI-11
/// co-location.
#[derive(Debug, Clone)]
struct FiRecord {
    id: &'static str,
    crate_name: &'static str,
    target: &'static str,
    family: &'static str,
    arm_method: &'static str,
}

/// The closed, reviewed mapping from a fault family to the `FaultPlan` "control" methods the
/// approved division's own Story 1 text names -- "repeated arm, release, notification, or
/// observation calls" belonging to one mapping, not additional mappings (Phase R Slice 6 sub-slice
/// 6f Story 1, round 5 review finding). Only `blocked_commit` has any such controls beyond its own
/// arm method: `release_blocked_commit` (release), `blocked_commit_arrivals` (notification/count),
/// `wait_until_blocked_commit_arrived` (observation). Confirmed by direct inspection of
/// `kv/fault.rs`'s own `pub fn`/`pub(crate) fn` markers that every other `FaultPlan` method beyond
/// arm/configure is `pub(crate)` -- consumed only by `RedbFaultBackend` itself, never reachable from
/// a `tests/*.rs` integration-test crate or from `grax-server`'s own separate crate. Every other
/// family's only test-callable methods are its own arm (and, where present, configure) method, so
/// they have no entry here (an empty control list, via `control_methods_for_family`'s own fallback).
const FAMILY_CONTROL_METHODS: &[(&str, &[&str])] = &[(
    "blocked_commit",
    &[
        "release_blocked_commit",
        "blocked_commit_arrivals",
        "wait_until_blocked_commit_arrived",
    ],
)];

/// The control method names registered for a given family (Phase R Slice 6 sub-slice 6f Story 1,
/// round 5 review finding), or the empty slice if that family has none beyond its own arm/configure
/// method.
fn control_methods_for_family(family: &str) -> &'static [&'static str] {
    FAMILY_CONTROL_METHODS
        .iter()
        .find(|(f, _)| *f == family)
        .map(|(_, methods)| *methods)
        .unwrap_or(&[])
}

/// The comparable, structural fact-shape of one [`FiRecord`], resolved against the real workspace and
/// including its own exact call counts (Phase R Slice 6 sub-slice 6f Story 1, round 3/round 5 review
/// findings). `id` is deliberately excluded from this comparison key -- it is a display label, not a
/// structural fact independently re-derivable from syntax alone. `control_counts` is a
/// `BTreeMap<&'static str, usize>` (control method name -> exact call count) covering exactly the
/// methods `control_methods_for_family` names for this record's own family -- empty for every family
/// except `blocked_commit`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Clone)]
struct FiRecordFacts {
    crate_name: String,
    target: std::path::PathBuf,
    family: &'static str,
    arm_method: &'static str,
    arm_call_count: usize,
    configure_method: Option<&'static str>,
    configure_call_count: usize,
    control_counts: std::collections::BTreeMap<&'static str, usize>,
}

const EXPECTED_FI_RECORDS: &[FiRecord] = &[
    FiRecord {
        id: "commit_failure@phase5_ddl",
        crate_name: "grax-storage",
        target: "tests/phase5_ddl.rs",
        family: "commit_failure",
        arm_method: "arm_next_commit_failure",
    },
    FiRecord {
        id: "commit_failure@embedded_gate",
        crate_name: "grax",
        target: "tests/embedded_gate.rs",
        family: "commit_failure",
        arm_method: "arm_next_commit_failure",
    },
    FiRecord {
        id: "commit_failure@phase6d_slice1",
        crate_name: "grax-query",
        target: "tests/phase6d_slice1.rs",
        family: "commit_failure",
        arm_method: "arm_next_commit_failure",
    },
    FiRecord {
        id: "commit_failure@phase5_statement",
        crate_name: "grax-query",
        target: "tests/phase5_statement.rs",
        family: "commit_failure",
        arm_method: "arm_next_commit_failure_with_payload",
    },
    FiRecord {
        id: "no_space@crash",
        crate_name: "grax-storage",
        target: "tests/crash.rs",
        family: "no_space",
        arm_method: "arm_no_space_after_bytes",
    },
    FiRecord {
        id: "intermittent@index_scheduler",
        crate_name: "grax-storage",
        target: "tests/index_scheduler.rs",
        family: "intermittent",
        arm_method: "arm_intermittent_commit_failure",
    },
    FiRecord {
        id: "blocked_commit@phase5_gate_storage",
        crate_name: "grax-storage",
        target: "tests/phase5_gate.rs",
        family: "blocked_commit",
        arm_method: "arm_blocked_commit",
    },
    FiRecord {
        id: "blocked_commit@service",
        crate_name: "grax-server",
        target: "src/service.rs",
        family: "blocked_commit",
        arm_method: "arm_blocked_commit",
    },
    FiRecord {
        id: "commit_panic@service",
        crate_name: "grax-server",
        target: "src/service.rs",
        family: "commit_panic",
        arm_method: "arm_commit_panic",
    },
    FiRecord {
        id: "blocked_commit@phase5_gate_server",
        crate_name: "grax-server",
        target: "src/phase5_gate.rs",
        family: "blocked_commit",
        arm_method: "arm_blocked_commit",
    },
    FiRecord {
        id: "durability_stage_panic@phase5_gate_server",
        crate_name: "grax-server",
        target: "src/phase5_gate.rs",
        family: "durability_stage_panic",
        arm_method: "arm_panic_at_durability_stage",
    },
];

/// The exact expected arm-call count for one [`FiRecord`], keyed by its own `id` (Phase R Slice 6
/// sub-slice 6f Story 1, round 3 review finding). Kept as a separate table rather than a field on
/// `FiRecord` itself so `FiRecord`'s own identity fields (crate/target/family/construction-identity)
/// stay visually separate from the count that must match them.
const EXPECTED_FI_RECORD_ARM_CALL_COUNTS: &[(&str, usize)] = &[
    ("commit_failure@phase5_ddl", 2),
    ("commit_failure@embedded_gate", 1),
    ("commit_failure@phase6d_slice1", 1),
    ("commit_failure@phase5_statement", 3),
    ("no_space@crash", 1),
    ("intermittent@index_scheduler", 3),
    ("blocked_commit@phase5_gate_storage", 1),
    ("blocked_commit@service", 2),
    ("commit_panic@service", 1),
    ("blocked_commit@phase5_gate_server", 8),
    ("durability_stage_panic@phase5_gate_server", 1),
];

/// The exact expected control-method call counts for the three `blocked_commit` records, keyed by
/// `id` (Phase R Slice 6 sub-slice 6f Story 1, round 5 review finding). Every other record's family
/// has no registered control methods (`control_methods_for_family` returns the empty slice), so has
/// no entry here.
const EXPECTED_FI_RECORD_CONTROL_COUNTS: &[(&str, &[(&str, usize)])] = &[
    (
        "blocked_commit@phase5_gate_storage",
        &[
            ("release_blocked_commit", 2),
            // 1, not 0 (holistic review round 4 finding 1): the sole real occurrence, at
            // `tests/phase5_gate.rs` line 743, is wrapped in `assert!(wait_until(|| ..), "..")` --
            // invisible to a purely AST-based dot/UFCS scan; `count_method_call_occurrences_in_file`
            // now recurses into a macro's own comma-separated expression-list arguments, correctly
            // finding it.
            ("blocked_commit_arrivals", 1),
            ("wait_until_blocked_commit_arrived", 0),
        ],
    ),
    (
        "blocked_commit@service",
        &[
            ("release_blocked_commit", 4),
            ("blocked_commit_arrivals", 0),
            ("wait_until_blocked_commit_arrived", 2),
        ],
    ),
    (
        "blocked_commit@phase5_gate_server",
        &[
            ("release_blocked_commit", 19),
            // 8, not 7 (holistic review round 4 finding 1): one of the eight real occurrences, at
            // `src/phase5_gate.rs` line 6995, is wrapped in `assert!(wait_until(|| ..), "..")` --
            // the same macro-embedded shape as `blocked_commit@phase5_gate_storage`'s own single
            // occurrence above.
            ("blocked_commit_arrivals", 8),
            ("wait_until_blocked_commit_arrived", 0),
        ],
    ),
];

/// Resolves one [`FiRecord`] against the real workspace, producing its comparable [`FiRecordFacts`]
/// (Phase R Slice 6 sub-slice 6f Story 1, round 3/round 5 review findings).
fn expected_fi_record_facts(record: &FiRecord, crates_dir: &std::path::Path) -> FiRecordFacts {
    let arm_call_count = EXPECTED_FI_RECORD_ARM_CALL_COUNTS
        .iter()
        .find(|(id, _)| *id == record.id)
        .map(|(_, count)| *count)
        .unwrap_or_else(|| {
            panic!(
                "`{}` has no entry in EXPECTED_FI_RECORD_ARM_CALL_COUNTS",
                record.id
            )
        });
    let configure_method = ARM_METHOD_CONFIGURE_METHOD
        .iter()
        .find(|(arm, _)| *arm == record.arm_method)
        .map(|(_, configure)| *configure);
    let control_counts: std::collections::BTreeMap<&'static str, usize> =
        EXPECTED_FI_RECORD_CONTROL_COUNTS
            .iter()
            .find(|(id, _)| *id == record.id)
            .map(|(_, counts)| counts.iter().copied().collect())
            .unwrap_or_default();
    let expected_control_methods: std::collections::BTreeSet<&'static str> =
        control_methods_for_family(record.family)
            .iter()
            .copied()
            .collect();
    let actual_control_methods: std::collections::BTreeSet<&'static str> =
        control_counts.keys().copied().collect();
    assert_eq!(
        actual_control_methods, expected_control_methods,
        "`{}`'s entry in EXPECTED_FI_RECORD_CONTROL_COUNTS does not cover exactly the control \
         methods `control_methods_for_family(\"{}\")` names",
        record.id, record.family
    );
    FiRecordFacts {
        crate_name: record.crate_name.to_string(),
        target: crates_dir.join(record.crate_name).join(record.target),
        family: record.family,
        arm_method: record.arm_method,
        arm_call_count,
        configure_method,
        configure_call_count: usize::from(configure_method.is_some()),
        control_counts,
    }
}

/// The name of every top-level (or `impl`-associated) named function whose own body contains a real
/// method call named `method_name`, tracked via a nearest-enclosing-named-function stack (Phase R
/// Slice 6 sub-slice 6f Story 1, round 3 review finding: the exact FI record identity requires
/// knowing which function(s) own each arm/configure call, not just which file, both for the record
/// itself and for [`find_error_representation_predicates_in_functions`]'s own scoping). None of the
/// closed FI consumer population's arm/configure calls sit inside a nested closure or block-local
/// function, so tracking only the nearest enclosing named `fn`/`impl` method is sufficient.
fn find_enclosing_fn_names_for_method_call(
    file: &std::path::Path,
    method_name: &str,
) -> std::collections::BTreeSet<String> {
    struct Finder<'a> {
        method_name: &'a str,
        file: &'a std::path::Path,
        stack: Vec<String>,
        found: std::collections::BTreeSet<String>,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            self.stack.push(unraw(&node.sig.ident.to_string()));
            syn::visit::visit_item_fn(self, node);
            self.stack.pop();
        }
        fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
            self.stack.push(unraw(&node.sig.ident.to_string()));
            syn::visit::visit_impl_item_fn(self, node);
            self.stack.pop();
        }
        fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
            if unraw(&node.method.to_string()) == self.method_name {
                if let Some(name) = self.stack.last() {
                    self.found.insert(name.clone());
                }
            }
            syn::visit::visit_expr_method_call(self, node);
        }
        fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
            if callee_path(&node.func).is_some_and(|p| {
                p.segments
                    .last()
                    .is_some_and(|s| unraw(&s.ident.to_string()) == self.method_name)
            }) {
                if let Some(name) = self.stack.last() {
                    self.found.insert(name.clone());
                }
            }
            syn::visit::visit_expr_call(self, node);
        }
        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            // The enclosing-function stack is untouched here -- a macro invocation's own arguments
            // do not introduce a new function scope, so recursing with the same `self` naturally
            // attributes a macro-embedded call to whatever function already encloses the macro
            // invocation itself.
            if let Some(exprs) = try_parse_macro_as_expr_list(node) {
                for expr in &exprs {
                    self.visit_expr(expr);
                }
            } else {
                let tokens_text = node.tokens.to_string();
                if macro_tokens_mention_ident_outside_string_literals(
                    &tokens_text,
                    self.method_name,
                ) {
                    panic_on_unparseable_macro_mention(self.file, self.method_name, &tokens_text);
                }
            }
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut finder = Finder {
        method_name,
        file,
        stack: Vec::new(),
        found: std::collections::BTreeSet::new(),
    };
    syn::visit::Visit::visit_file(&mut finder, &parsed);
    finder.found
}

/// Detects a `.to_string().contains(..)`/`.starts_with(..)`/`.ends_with(..)` method-call chain --
/// program logic predicated on an error's own rendered text -- within only the named functions given
/// (Phase R Slice 6 sub-slice 6f Story 2, round 2/round 3/round 4 review findings). Scoped to each FI
/// record's own control-site function(s) rather than the whole file: a whole-file rule would
/// false-positive against an unrelated, legitimate neutral-error-text assertion elsewhere in the same
/// file -- confirmed empirically against `grax/tests/embedded_gate.rs:1324`'s own real `WriteTooLarge`
/// test, which uses exactly this syntactic shape for a completely unrelated, non-redb error message.
/// **Macro-aware** (round 4 review finding): `syn` never structurally parses a macro invocation's own
/// argument tokens (confirmed elsewhere in this file, e.g. `RedbBoundaryVisitor::visit_macro`'s own
/// doc comment), so a predicate written as `assert!(e.to_string().contains(".."), "..")` -- the exact
/// real shape of the `embedded_gate.rs:1324` example this checker's own doc comment cites, and the
/// dominant style throughout this test-heavy population -- would otherwise be completely invisible to
/// `visit_expr_method_call`'s ordinary structural traversal, regardless of scope. `visit_macro`
/// re-parses the macro's own token stream as a comma-separated expression list (the actual grammar of
/// `assert!`/`assert_eq!`/`assert_ne!` and most other test-assertion macros) and visits each parsed
/// expression with this same visitor, so `visit_expr_method_call`/`visit_expr_binary` fire on a
/// predicate hidden inside a macro argument exactly as they would on a bare expression. `matches!` is
/// special-cased (round 5 review finding): its own grammar is `expr, pattern [if guard]`, where
/// `pattern` is not a valid `syn::Expr` at all, so the generic comma-separated-expression-list parse
/// would fail and silently skip the *entire* macro, including its own scrutinee expression (which
/// could itself be `e.to_string()`); instead, only the scrutinee is parsed and visited, and a
/// string-literal pattern position is additionally flagged directly if the scrutinee itself renders
/// error text (a literal pattern match against rendered text is itself exactly this predicate).
/// Silently skips a macro whose arguments do not parse as expected (a macro with its own different
/// grammar) rather than panicking -- this checker only needs to catch what it safely can, not
/// exhaustively parse every possible macro grammar in the workspace.
///
/// **Tracks straightforward local propagation** (round 5 review finding): `let s = e.to_string();`
/// binds `s` to a value that itself renders error text just as directly as the bare `e.to_string()`
/// expression would, so a later `s.contains(..)` or `s == ".."` must be caught identically. Local
/// bindings are scoped to their own enclosing function only (reset on entry to
/// `visit_item_fn`/`visit_impl_item_fn`), matching normal Rust shadowing/scoping and avoiding a
/// cross-function name collision. Detects a `.to_string().contains/starts_with/ends_with(..)` chain
/// (direct or via a tracked local receiver) and a `==`/`!=` comparison between a rendered-error-text
/// expression (direct or tracked local) and a string literal, in either operand order.
fn find_error_representation_predicates_in_functions(
    file: &std::path::Path,
    fn_names: &std::collections::BTreeSet<String>,
) -> Vec<String> {
    struct Finder<'a> {
        fn_names: &'a std::collections::BTreeSet<String>,
        in_scope: bool,
        to_string_locals: std::collections::HashSet<String>,
        found: Vec<String>,
    }
    impl Finder<'_> {
        fn renders_error_text(&self, expr: &syn::Expr) -> bool {
            match expr {
                syn::Expr::MethodCall(m) => {
                    let method = unraw(&m.method.to_string());
                    method == "to_string"
                        // A type-only conversion chained directly onto a rendered-text-producing
                        // receiver (`.to_string().as_str()`, `.as_ref()`) is still the same rendered
                        // text, just borrowed differently -- recurse into the receiver rather than
                        // only matching the exact outermost method name.
                        || (matches!(method.as_str(), "as_str" | "as_ref")
                            && self.renders_error_text(&m.receiver))
                }
                syn::Expr::Path(p) => p.path.get_ident().is_some_and(|ident| {
                    self.to_string_locals.contains(&unraw(&ident.to_string()))
                }),
                // `format!("{x}")` / `format!("{}", x)` render exactly one interpolated value via
                // `Display`, the same operation `.to_string()` performs -- treated identically and
                // just as unconditionally (round 6 review finding: neither check inspects the
                // interpolated/receiver value's own type, only that a rendering operation occurred).
                syn::Expr::Macro(m) => is_single_value_format_call(&m.mac),
                _ => false,
            }
        }
    }
    fn is_string_literal(expr: &syn::Expr) -> bool {
        matches!(expr, syn::Expr::Lit(l) if matches!(l.lit, syn::Lit::Str(_)))
    }
    fn local_ident(pat: &syn::Pat) -> Option<String> {
        match pat {
            syn::Pat::Ident(i) => Some(unraw(&i.ident.to_string())),
            syn::Pat::Type(t) => local_ident(&t.pat),
            _ => None,
        }
    }
    /// Counts the real (non-escaped `{{`/`}}`) `{..}` placeholders in a format string, without a
    /// full format-spec parser (Phase R Slice 6 sub-slice 6f Story 2, round 6 review finding).
    fn count_format_placeholders(fmt: &str) -> usize {
        let mut count = 0;
        let mut chars = fmt.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '{' if chars.peek() == Some(&'{') => {
                    chars.next();
                }
                '{' => {
                    count += 1;
                    while let Some(&c2) = chars.peek() {
                        chars.next();
                        if c2 == '}' {
                            break;
                        }
                    }
                }
                '}' if chars.peek() == Some(&'}') => {
                    chars.next();
                }
                _ => {}
            }
        }
        count
    }
    /// A `format!` invocation with exactly one real placeholder and at most one additional
    /// positional argument -- i.e. `format!("{x}")` or `format!("{}", x)`, the two "single Display
    /// value" shapes (Phase R Slice 6 sub-slice 6f Story 2, round 6 review finding).
    fn is_single_value_format_call(mac: &syn::Macro) -> bool {
        if !mac.path.is_ident("format") {
            return false;
        }
        let parser = syn::punctuated::Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated;
        let Ok(exprs) = syn::parse::Parser::parse2(parser, mac.tokens.clone()) else {
            return false;
        };
        let mut iter = exprs.iter();
        let Some(syn::Expr::Lit(lit)) = iter.next() else {
            return false;
        };
        let syn::Lit::Str(fmt_lit) = &lit.lit else {
            return false;
        };
        count_format_placeholders(&fmt_lit.value()) == 1 && iter.count() <= 1
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            let name = unraw(&node.sig.ident.to_string());
            let was_in_scope = self.in_scope;
            let was_locals = std::mem::take(&mut self.to_string_locals);
            if self.fn_names.contains(&name) {
                self.in_scope = true;
            }
            syn::visit::visit_item_fn(self, node);
            self.in_scope = was_in_scope;
            self.to_string_locals = was_locals;
        }
        fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
            let name = unraw(&node.sig.ident.to_string());
            let was_in_scope = self.in_scope;
            let was_locals = std::mem::take(&mut self.to_string_locals);
            if self.fn_names.contains(&name) {
                self.in_scope = true;
            }
            syn::visit::visit_impl_item_fn(self, node);
            self.in_scope = was_in_scope;
            self.to_string_locals = was_locals;
        }
        fn visit_local(&mut self, node: &'ast syn::Local) {
            if self.in_scope {
                if let Some(init) = &node.init {
                    if self.renders_error_text(&init.expr) {
                        if let Some(name) = local_ident(&node.pat) {
                            self.to_string_locals.insert(name);
                        }
                    }
                }
            }
            syn::visit::visit_local(self, node);
        }
        fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
            if self.in_scope {
                let method = unraw(&node.method.to_string());
                if matches!(method.as_str(), "contains" | "starts_with" | "ends_with")
                    && self.renders_error_text(&node.receiver)
                {
                    self.found
                        .push(format!("<rendered-error-text>.{method}(..)"));
                }
            }
            syn::visit::visit_expr_method_call(self, node);
        }
        fn visit_expr_binary(&mut self, node: &'ast syn::ExprBinary) {
            if self.in_scope && matches!(node.op, syn::BinOp::Eq(_) | syn::BinOp::Ne(_)) {
                let left_renders = self.renders_error_text(&node.left);
                let right_renders = self.renders_error_text(&node.right);
                let left_lit = is_string_literal(&node.left);
                let right_lit = is_string_literal(&node.right);
                if (left_renders && right_lit) || (right_renders && left_lit) {
                    self.found
                        .push("<rendered-error-text> == <string literal>".to_string());
                }
            }
            syn::visit::visit_expr_binary(self, node);
        }
        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            if self.in_scope {
                if node.path.is_ident("matches") {
                    // `matches!`'s own grammar is `expr, pattern [if guard]`. Parse and visit the
                    // scrutinee; flag a string-literal pattern directly if the scrutinee itself
                    // renders error text; parse (rather than blindly discard) the pattern itself
                    // via `syn::Pat::parse_multi_with_leading_vert` so the parser lands exactly at
                    // the optional `if <guard>`, and visit the guard expression with this same
                    // visitor (round 6 review finding: a guard predicating on rendered error text,
                    // e.g. `matches!(e, SomeVariant(s) if s.to_string().contains(".."))`, must not be
                    // silently discarded along with the pattern).
                    let parse_matches = |input: &syn::parse::ParseBuffer| -> syn::Result<(
                        syn::Expr,
                        bool,
                        Option<syn::Expr>,
                    )> {
                        let scrutinee: syn::Expr = input.parse()?;
                        input.parse::<syn::Token![,]>()?;
                        let has_string_lit_pattern = input.fork().parse::<syn::LitStr>().is_ok();
                        syn::Pat::parse_multi_with_leading_vert(input)?;
                        let guard = if input.peek(syn::Token![if]) {
                            input.parse::<syn::Token![if]>()?;
                            Some(input.parse::<syn::Expr>()?)
                        } else {
                            None
                        };
                        // `matches!` permits an optional trailing comma after the pattern/guard
                        // (round 7 review finding: without consuming it, `Parser::parse2`'s
                        // full-consumption requirement made every trailing-comma invocation --
                        // guarded or not -- fail to parse and silently skip the whole macro).
                        if input.peek(syn::Token![,]) {
                            input.parse::<syn::Token![,]>()?;
                        }
                        Ok((scrutinee, has_string_lit_pattern, guard))
                    };
                    if let Ok((scrutinee, has_string_lit_pattern, guard)) =
                        syn::parse::Parser::parse2(parse_matches, node.tokens.clone())
                    {
                        syn::visit::visit_expr(self, &scrutinee);
                        if has_string_lit_pattern && self.renders_error_text(&scrutinee) {
                            self.found
                                .push("matches!(<rendered-error-text>, \"..\")".to_string());
                        }
                        if let Some(guard) = &guard {
                            syn::visit::visit_expr(self, guard);
                        }
                    }
                } else if node.path.is_ident("assert_eq") || node.path.is_ident("assert_ne") {
                    // `assert_eq!(left, right, ..)`/`assert_ne!(left, right, ..)` never contain a
                    // real `==`/`!=` token in their own arguments at all (the comparison is entirely
                    // internal to the macro's own expansion) -- round 6 review finding:
                    // `visit_expr_binary` can structurally never fire on these, regardless of macro
                    // re-parsing, since there is no `syn::ExprBinary` node anywhere in their
                    // arguments to visit. The first two parsed expressions are compared directly
                    // instead.
                    let parser =
                        syn::punctuated::Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated;
                    if let Ok(exprs) = syn::parse::Parser::parse2(parser, node.tokens.clone()) {
                        for expr in &exprs {
                            syn::visit::visit_expr(self, expr);
                        }
                        if let (Some(left), Some(right)) = (exprs.first(), exprs.get(1)) {
                            let left_renders = self.renders_error_text(left);
                            let right_renders = self.renders_error_text(right);
                            let left_lit = is_string_literal(left);
                            let right_lit = is_string_literal(right);
                            if (left_renders && right_lit) || (right_renders && left_lit) {
                                let macro_name =
                                    unraw(&node.path.segments.last().unwrap().ident.to_string());
                                self.found.push(format!(
                                    "{macro_name}!(<rendered-error-text>, <string literal>, ..)"
                                ));
                            }
                        }
                    }
                } else {
                    let parser =
                        syn::punctuated::Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated;
                    if let Ok(exprs) = syn::parse::Parser::parse2(parser, node.tokens.clone()) {
                        for expr in &exprs {
                            syn::visit::visit_expr(self, expr);
                        }
                    }
                }
            }
            syn::visit::visit_macro(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut finder = Finder {
        fn_names,
        in_scope: false,
        to_string_locals: std::collections::HashSet::new(),
        found: Vec::new(),
    };
    syn::visit::Visit::visit_file(&mut finder, &parsed);
    finder.found
}

/// Phase R Slice 6 sub-slice 6f Story 1, AC1: independently re-derives the closed FI registry from
/// Cargo metadata and parsed Rust syntax alone -- never by calling or trusting
/// `fault_injection_inventory_reports_fi01_fi11_converted_and_zero_legacy`'s own cumulative 6a-6e
/// per-file expected literals as an oracle. The population is discovered via
/// [`all_product_crate_classified_files`] (Cargo target classification and module/cfg traversal, not
/// a directory glob) for a real `syn::ExprCall` invocation of the neutral
/// `create_with_fault_plan_for_test` constructor (excluding only `db.rs`'s own internal
/// `SelectedDatabaseOwner::create_with_fault_plan_for_test` delegation by call qualifier, not by
/// excluding the whole file or crate), then building the real [`FiRecordFacts`] for each discovered
/// (target, family, construction-identity) mapping and comparing the complete eleven-record set
/// against [`EXPECTED_FI_RECORDS`] for exact identity -- not just matching aggregate counts.
#[test]
fn independent_fi_registry_derives_exactly_six_families_eleven_mappings_nine_targets_four_crates() {
    let real_arm_methods = fault_plan_arm_method_names();
    let classified_arm_methods: std::collections::BTreeSet<String> = FAULT_FAMILY_ARM_METHODS
        .iter()
        .map(|(_, method)| method.to_string())
        .collect();
    assert_eq!(
        real_arm_methods, classified_arm_methods,
        "`FaultPlan`'s real `arm_*` method surface no longer matches `FAULT_FAMILY_ARM_METHODS`'s \
         own closed classification table -- a new arm method must be classified into an existing or \
         reviewed new family before this independent registry can trust its own derivation"
    );

    let families: std::collections::BTreeSet<&str> = FAULT_FAMILY_ARM_METHODS
        .iter()
        .map(|&(family, _)| family)
        .collect();
    assert_eq!(
        families.len(),
        6,
        "the closed fault-family vocabulary must contain exactly six distinct families"
    );

    // Holistic review round 1 finding 3: `ARM_METHOD_CONFIGURE_METHOD`/`FAMILY_CONTROL_METHODS`
    // were only ever consulted via `.find(...)`/`control_methods_for_family`, which silently returns
    // the *first* match for a duplicated key rather than failing -- assert key uniqueness directly
    // before trusting either table for the exhaustive-surface comparison below.
    let configure_arm_keys: Vec<&str> = ARM_METHOD_CONFIGURE_METHOD
        .iter()
        .map(|&(arm, _)| arm)
        .collect();
    let unique_configure_arm_keys: std::collections::BTreeSet<&str> =
        configure_arm_keys.iter().copied().collect();
    assert_eq!(
        configure_arm_keys.len(),
        unique_configure_arm_keys.len(),
        "`ARM_METHOD_CONFIGURE_METHOD` contains a duplicate arm-method key -- `.find(...)` would \
         silently return only the first match, hiding the second entry's own configure method \
         entirely; found: {configure_arm_keys:?}"
    );
    let control_family_keys: Vec<&str> = FAMILY_CONTROL_METHODS.iter().map(|&(f, _)| f).collect();
    let unique_control_family_keys: std::collections::BTreeSet<&str> =
        control_family_keys.iter().copied().collect();
    assert_eq!(
        control_family_keys.len(),
        unique_control_family_keys.len(),
        "`FAMILY_CONTROL_METHODS` contains a duplicate family key -- `control_methods_for_family` \
         would silently return only the first match's own control list; found: \
         {control_family_keys:?}"
    );

    // Holistic review round 1 finding 3: independently derive `FaultPlan`'s complete real public
    // method surface (excluding the constructor) and assert it equals *exactly* the union of every
    // arm, configure, and control method name the closed vocabulary tables declare -- not merely
    // that the declared names exist on `FaultPlan` (which `fault_plan_arm_method_names`'s own check
    // above already proves for arm methods alone), but that no OTHER public method exists beyond
    // what these tables classify. A new public configure/control method added to `FaultPlan` without
    // a matching table entry -- and therefore without a matching `BACKEND_ADDITION.md` row, since
    // that map is itself verified only against these same tables -- fails here.
    let real_public_surface = fault_plan_public_method_names_excluding_new();
    let declared_vocabulary_surface: std::collections::BTreeSet<String> = FAULT_FAMILY_ARM_METHODS
        .iter()
        .map(|&(_, method)| method.to_string())
        .chain(
            ARM_METHOD_CONFIGURE_METHOD
                .iter()
                .map(|&(_, configure)| configure.to_string()),
        )
        .chain(
            FAMILY_CONTROL_METHODS
                .iter()
                .flat_map(|&(_, methods)| methods.iter().map(|m| m.to_string())),
        )
        .collect();
    assert_eq!(
        real_public_surface, declared_vocabulary_surface,
        "`FaultPlan`'s real public method surface (excluding `new`) no longer matches the exact \
         union of `FAULT_FAMILY_ARM_METHODS`/`ARM_METHOD_CONFIGURE_METHOD`/`FAMILY_CONTROL_METHODS` \
         -- a public method exists that none of these tables classify, or a table references a \
         method that no longer exists"
    );

    let expected_ids: std::collections::BTreeSet<&str> =
        EXPECTED_FI_RECORDS.iter().map(|record| record.id).collect();
    assert_eq!(
        expected_ids.len(),
        EXPECTED_FI_RECORDS.len(),
        "`EXPECTED_FI_RECORDS` contains a duplicate `id` -- every reviewed record must have its own \
         unique stable label"
    );

    let crate_dirs = product_crate_dirs();
    let classified_files = all_product_crate_classified_files();
    let scan = find_call_consumers_excluding_qualifier(
        &classified_files,
        "create_with_fault_plan_for_test",
        Some("SelectedDatabaseOwner"),
    );
    let consumer_files = scan.consumers;
    assert_eq!(
        consumer_files.len(),
        9,
        "the independently discovered neutral-constructor consumer population changed size -- \
         expected exactly nine source targets across the closed FI-01..FI-11 universe; found: \
         {consumer_files:#?}"
    );

    let db_rs = crate_dirs
        .iter()
        .find(|(name, _)| name == "grax-storage")
        .map(|(_, dir)| dir.join("src/db.rs"))
        .expect("grax-storage must be a known product crate");
    let expected_excluded: std::collections::BTreeMap<std::path::PathBuf, usize> =
        [(db_rs, 1)].into_iter().collect();
    assert_eq!(
        scan.excluded_occurrences, expected_excluded,
        "the excluded `SelectedDatabaseOwner::create_with_fault_plan_for_test` internal delegation \
         must occur exactly once, and only in `grax-storage/src/db.rs` -- a second occurrence \
         anywhere (including a duplicate inside `db.rs` itself) must be reviewed as either a real new \
         consumer or a regression, not silently excluded"
    );

    // Holistic review round 1 finding 1: population discovery above is anchored exclusively on a
    // call to the neutral constructor -- a file that obtains a `&FaultPlan` some other way (e.g. a
    // shared test helper that constructs it internally and hands out the handle) could call a
    // registered arm/configure/control method without itself calling the constructor, and would
    // never appear in `consumer_files`. Close this independently: scan the *complete* classified
    // population for a call to *any* registered vocabulary method, and assert the resulting file set
    // is exactly `consumer_files` -- catching both a moved/unregistered consumer (an extra file in
    // this independent scan) and a registered consumer that no longer uses any vocabulary method at
    // all (a missing file).
    let declared_vocabulary_methods: std::collections::BTreeSet<&str> = FAULT_FAMILY_ARM_METHODS
        .iter()
        .map(|&(_, method)| method)
        .chain(ARM_METHOD_CONFIGURE_METHOD.iter().map(|&(_, c)| c))
        .chain(
            FAMILY_CONTROL_METHODS
                .iter()
                .flat_map(|&(_, ms)| ms.iter().copied()),
        )
        .collect();

    let fault_plan_definition_file = crate_dirs
        .iter()
        .find(|(name, _)| name == "grax-storage")
        .map(|(_, dir)| dir.join("src/kv/fault.rs"))
        .expect("grax-storage must be a known product crate");

    // The one reviewed, narrowly pinned internal delegation (`arm_next_commit_failure`'s own body
    // calls `arm_next_commit_failure_with_payload` with the default payload) -- asserted exactly
    // before excluding the definition file from the population scan below, so a *new* internal call
    // added to this file (a different vocabulary method, or a second delegation) is reviewed rather
    // than silently swept into the same exclusion.
    let mut fault_plan_definition_calls: std::collections::BTreeMap<&str, usize> =
        std::collections::BTreeMap::new();
    for &method in &declared_vocabulary_methods {
        let count = count_method_call_occurrences_in_file(&fault_plan_definition_file, method);
        if count > 0 {
            fault_plan_definition_calls.insert(method, count);
        }
    }
    let expected_fault_plan_definition_calls: std::collections::BTreeMap<&str, usize> =
        [("arm_next_commit_failure_with_payload", 1)]
            .into_iter()
            .collect();
    assert_eq!(
        fault_plan_definition_calls, expected_fault_plan_definition_calls,
        "`kv/fault.rs`'s own internal vocabulary-method call surface changed -- expected exactly the \
         one reviewed delegation (`arm_next_commit_failure` calling \
         `arm_next_commit_failure_with_payload` with the default payload); any other internal call \
         must be reviewed as either a new delegation or a genuine (and therefore misclassified) \
         consumer"
    );

    let classified_files_excluding_definition: Vec<std::path::PathBuf> = classified_files
        .iter()
        .filter(|f| **f != fault_plan_definition_file)
        .cloned()
        .collect();
    let vocabulary_call_files = find_files_calling_any_method(
        &classified_files_excluding_definition,
        &declared_vocabulary_methods,
    );
    assert_eq!(
        vocabulary_call_files, consumer_files,
        "the set of files calling any registered arm/configuration/control method must be exactly \
         the same population discovered via the neutral constructor -- a mismatch means either a \
         new/moved consumer bypassed constructor discovery (calls vocabulary without ever \
         constructing via `create_with_fault_plan_for_test`) or a registered consumer no longer uses \
         any vocabulary method at all"
    );

    // Holistic review round 3 finding 2 (bare-reference half): the population-discovery check
    // above (and the exact per-record call counts derived below, via
    // `count_method_call_occurrences_in_file`'s own dot-call/UFCS/macro-recursive recognition)
    // both stay blind to a *hidden* invocation inside an *already known* consumer file -- an extra
    // bare reference (taking a registered method as a value rather than calling it) could exist
    // alongside the file's own genuine, counted calls without changing any existing count. Fail
    // closed on the mere existence of one, for every registered vocabulary method, across every
    // already-discovered consumer file.
    //
    // Historical note: round 3 initially withdrew an equivalent "fail closed on any macro mention"
    // check here, since `count_method_call_occurrences_in_file` could not yet see inside
    // `assert!(wait_until(|| plan.blocked_commit_arrivals() >= 1), "..")`-shaped calls (real,
    // legitimate code in both `phase5_gate.rs` files) and flagging the mere mention would have been
    // a false positive against it. Round 4 closed this properly instead: `callee_path` and
    // `try_parse_macro_as_expr_list` now let that counter recurse into a macro's own parseable
    // arguments (see its own doc comment), so the two real occurrences this exact shape hides are
    // now correctly counted (`EXPECTED_FI_RECORD_CONTROL_COUNTS`'s own two affected entries were
    // updated to match) rather than merely tolerated as a known limitation.
    for file in &consumer_files {
        for &method in &declared_vocabulary_methods {
            let bare_refs = count_bare_path_references_to_method(file, method);
            assert_eq!(
                bare_refs,
                0,
                "`{}` contains {bare_refs} bare (non-call) reference(s) to registered vocabulary \
                 method `{method}` -- e.g. taking it as a value rather than calling it directly; \
                 this must be reviewed",
                file.display()
            );
        }
    }

    // Holistic review round 1 finding 3 / round 2 finding 5: `fault_plan_arm_method_names` and
    // `fault_plan_public_method_names_excluding_new` each scan only `kv/fault.rs`'s own top-level
    // items, so a second inherent `impl FaultPlan` block -- nested inside an inner `mod` block within
    // that same file, or declared in a wholly different `grax-storage` source file -- could add a
    // public method that neither of those checks would ever see. Close this independently: a full
    // recursive scan (reaching any nesting depth) across every one of `grax-storage`'s own classified
    // files must find exactly the one reviewed inherent impl, at `kv/fault.rs`, before either of
    // those top-level-only scans above can be trusted to have seen the complete surface.
    let grax_storage_classified_files: Vec<std::path::PathBuf> = classified_files
        .iter()
        .filter(|f| owning_product_crate(&crate_dirs, f) == "grax-storage")
        .cloned()
        .collect();
    let fault_plan_impls = find_fault_plan_inherent_impls(&grax_storage_classified_files);
    assert_eq!(
        fault_plan_impls,
        vec![fault_plan_definition_file.clone()],
        "expected exactly one inherent `impl FaultPlan` block, at `kv/fault.rs`, across every one of \
         grax-storage's classified files (any nesting depth); found: {fault_plan_impls:?}"
    );

    let mut families_seen: std::collections::BTreeSet<&'static str> =
        std::collections::BTreeSet::new();
    let mut crates_seen: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    let mut actual_records: std::collections::BTreeSet<FiRecordFacts> =
        std::collections::BTreeSet::new();
    for file in &consumer_files {
        crates_seen.insert(owning_product_crate(&crate_dirs, file));
        let mut records_in_file = 0usize;
        for &(family, arm_method) in FAULT_FAMILY_ARM_METHODS {
            let arm_call_count = count_method_call_occurrences_in_file(file, arm_method);
            if arm_call_count == 0 {
                continue;
            }
            records_in_file += 1;
            families_seen.insert(family);
            let configure_method = ARM_METHOD_CONFIGURE_METHOD
                .iter()
                .find(|(arm, _)| *arm == arm_method)
                .map(|(_, configure)| *configure);
            let configure_call_count = configure_method
                .map(|configure| count_method_call_occurrences_in_file(file, configure))
                .unwrap_or(0);
            let control_counts: std::collections::BTreeMap<&'static str, usize> =
                control_methods_for_family(family)
                    .iter()
                    .map(|&method| (method, count_method_call_occurrences_in_file(file, method)))
                    .collect();
            actual_records.insert(FiRecordFacts {
                crate_name: owning_product_crate(&crate_dirs, file).to_string(),
                target: file.clone(),
                family,
                arm_method,
                arm_call_count,
                configure_method,
                configure_call_count,
                control_counts,
            });
        }
        assert!(
            records_in_file > 0,
            "`{}` calls the neutral constructor but arms no known fault family -- an unregistered \
             consumer or an unclassified new arm method",
            file.display()
        );

        // The neutral constructor itself must be called exactly once per record this file hosts
        // (round 4 review finding: a duplicated or dropped constructor call within a multi-record
        // file, e.g. `grax-server/src/service.rs` hosting both `blocked_commit` and `commit_panic`,
        // would otherwise pass unnoticed since `find_call_consumers_excluding_qualifier` only proves
        // *at least one* real call exists per file, not the exact count).
        assert_eq!(
            count_call_expressions_in_file(file, "create_with_fault_plan_for_test"),
            records_in_file,
            "`{}` hosts {records_in_file} fault-injection record(s) but its own neutral-constructor \
             call count does not match -- each record's own conversion must call the neutral \
             constructor exactly once",
            file.display()
        );

        // Holistic review round 5 finding 1: the exact-count assertion above only recognizes a
        // real call (dot, UFCS, parenthesized, or macro-embedded); a *bare* reference to the
        // constructor -- e.g. `some_macro!(SelectedDatabaseOwner::create_with_fault_plan_for_test)`
        // forwarding it as a value, or a plain `let ctor = ...::create_with_fault_plan_for_test;`
        // -- could exist alongside the counted calls and later be invoked indirectly, without ever
        // changing this exact count. Fail closed on the mere existence of one.
        let bare_ctor_refs =
            count_bare_path_references_to_method(file, "create_with_fault_plan_for_test");
        assert_eq!(
            bare_ctor_refs,
            0,
            "`{}` contains {bare_ctor_refs} bare (non-call) reference(s) to the neutral \
             constructor `create_with_fault_plan_for_test` -- e.g. forwarding it as a value \
             rather than calling it directly; this must be reviewed",
            file.display()
        );
    }

    let crates_dir = workspace_crates_dir();
    let expected_records: std::collections::BTreeSet<FiRecordFacts> = EXPECTED_FI_RECORDS
        .iter()
        .map(|record| expected_fi_record_facts(record, &crates_dir))
        .collect();
    assert_eq!(
        actual_records, expected_records,
        "the independently derived exact FI record set (crate, source target, fault family, \
         construction/configuration identity, and exact arm/configure call counts) no longer matches \
         the closed, reviewed `EXPECTED_FI_RECORDS` -- a moved consumer, a duplicate mapping, a \
         swapped family or arm-method assignment, a duplicate or dropped arm/configure call site, an \
         omission, or an addition would all surface here even when aggregate counts alone would not"
    );

    assert_eq!(
        families_seen, families,
        "the discovered consumer population does not exercise every registered fault family, or \
         exercises an unregistered one"
    );
    assert_eq!(
        actual_records.len(),
        11,
        "the total (source target, fault family, construction identity) record count changed -- \
         expected exactly eleven (FI-01 through FI-11); a moved consumer, a duplicate mapping, or a \
         missing conversion would change this count"
    );
    assert_eq!(
        crates_seen.len(),
        4,
        "the discovered consumer population spans an unexpected number of crates -- expected \
         exactly four (grax-storage, grax-query, grax-server, grax); found: {crates_seen:?}"
    );
}

/// Phase R Slice 6 sub-slice 6f Story 2, AC2: proves, over the same independently discovered
/// population as Story 1's own registry test, that no registered fault consumer references a redb
/// physical backend type, the external `redb` crate, or a raw escape method (outside the one
/// reviewed, unrelated diagnostic exception in `grax-query/tests/phase5_statement.rs`, matched by its
/// exact full path, not a filename suffix), that the old generic hook
/// (`create_with_backend_for_test`) has zero remaining declarations, call sites, or manifest-
/// configuration mentions anywhere in the independently discovered product population, that
/// `StorageBackend` is never imported under a renamed local alias, and that either zero or exactly
/// the one reviewed, correctly cfg-gated `RedbFaultBackend` bridge implements `redb::StorageBackend`
/// anywhere in that population.
#[test]
fn independent_fi_consumers_are_free_of_physical_redb_types_errors_and_the_removed_hook() {
    let crate_dirs = product_crate_dirs();
    let classified_files = all_product_crate_classified_files();
    let consumer_files = find_call_consumers_excluding_qualifier(
        &classified_files,
        "create_with_fault_plan_for_test",
        Some("SelectedDatabaseOwner"),
    )
    .consumers;
    assert_eq!(
        consumer_files.len(),
        9,
        "the independently discovered neutral-constructor consumer population changed size -- see \
         `independent_fi_registry_derives_exactly_six_families_eleven_mappings_nine_targets_four_crates`"
    );

    let phase5_statement_file = crate_dirs
        .iter()
        .find(|(name, _)| name == "grax-query")
        .map(|(_, dir)| dir.join("tests/phase5_statement.rs"))
        .expect("grax-query must be a known product crate");

    for file in &consumer_files {
        let crate_name = owning_product_crate(&crate_dirs, file);
        let redb_crate_name = redb_local_key_for_or_literal(crate_name);
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));

        let redb_derived_names =
            collect_redb_derived_names_recursive(&parsed, &redb_crate_name, file);

        let permit_fn_names: &[&str] = if *file == phase5_statement_file {
            assert_eq!(
                count_fn_declarations_in_file(file, "assert_exact_ddl_table_contents"),
                1,
                "`{}`'s one reviewed out-of-scope diagnostic exception, \
                 `assert_exact_ddl_table_contents`, must exist exactly once at this exact path \
                 before it can be exempted from this boundary scan",
                file.display()
            );
            &["assert_exact_ddl_table_contents"]
        } else {
            &[]
        };

        let mut offenders = Vec::new();
        let mut visitor = RedbBoundaryVisitor {
            file: file.clone(),
            redb_crate_name: &redb_crate_name,
            redb_derived_names: &redb_derived_names,
            permit_selected_alias: false,
            permit_fn_names,
            offenders: &mut offenders,
        };
        syn::visit::Visit::visit_file(&mut visitor, &parsed);
        assert!(
            offenders.is_empty(),
            "`{}` (a registered fault-injection consumer) references the external redb crate, an \
             unreviewed concrete `Redb*` type, or a raw escape method outside its one reviewed \
             out-of-scope diagnostic exception; found: {offenders:?}",
            file.display()
        );
    }

    // The old generic hook must have zero remaining declarations anywhere in the independently
    // classified product population -- a workspace build proves no lingering *call*, but not the
    // absence of an unused *declaration* (a warning, not a compile error).
    for file in &classified_files {
        assert_eq!(
            count_fn_declarations_in_file(file, "create_with_backend_for_test"),
            0,
            "`{}` declares a function/method named `create_with_backend_for_test` -- this legacy \
             hook must remain permanently removed",
            file.display()
        );
    }

    // Zero remaining call sites of the old generic hook anywhere in the complete, directory-derived
    // population (deliberately broader here than the classified-file list, and deliberately using
    // the any-path-presence `find_path_segment_consumers` rather than a call-specific matcher: an
    // absence check is strictly safer when it scans more, and catches even a bare, non-called
    // reference).
    let dirs = all_product_crate_source_and_test_dirs(&crate_dirs);
    let hook_callers = find_path_segment_consumers(&dirs, "create_with_backend_for_test");
    assert_eq!(
        hook_callers,
        std::collections::BTreeSet::new(),
        "`create_with_backend_for_test`'s consumer set changed -- the hook itself no longer exists, \
         so any match here means either a stray textual reference or an impossible new caller; \
         either way it must be reviewed"
    );

    // Holistic review round 4 finding 2: `find_path_segment_consumers` (like every AST-path-based
    // check) cannot see a macro-generated declaration or call containing the old hook's name --
    // `syn` never expands a macro to see what it produces. A whole-population macro-token scan
    // closes this independently of the AST-based checks above.
    for file in &classified_files {
        assert!(
            !file_mentions_ident_in_any_macro(file, "create_with_backend_for_test"),
            "`{}` mentions the removed legacy hook `create_with_backend_for_test` inside a \
             macro's own tokens -- this must be reviewed (a macro-generated declaration or call \
             is invisible to every AST-based check above)",
            file.display()
        );
    }

    // The old hook's name must not appear anywhere in Cargo's own resolved manifest configuration
    // for any product crate either -- a Rust source scan alone cannot see a stray mention inside a
    // feature name, dependency name, or other manifest value.
    let packages = cargo_metadata_packages();
    let products: std::collections::BTreeSet<&str> = product_packages().into_iter().collect();
    for package in &packages {
        let name = package["name"]
            .as_str()
            .expect("package name must be a string");
        if !products.contains(name) {
            continue;
        }
        assert!(
            !json_value_contains_string(package, "create_with_backend_for_test"),
            "`{name}`'s resolved Cargo metadata mentions `create_with_backend_for_test` -- the \
             removed hook's name must not appear in any manifest configuration (features, \
             dependencies, target settings) either"
        );
    }

    // `StorageBackend` must never be imported under a renamed local alias anywhere in the classified
    // population -- closes the aliased-impl evasion at its source, since `find_storage_backend_impls`
    // (below) matches an implementation only by the trait path's literal `"StorageBackend"` name.
    let aliases = find_storage_backend_trait_aliases(&classified_files);
    assert_eq!(
        aliases,
        std::collections::BTreeSet::new(),
        "`redb::StorageBackend` must never be imported under a renamed local alias anywhere in the \
         product population -- found: {aliases:?}"
    );

    // Either zero or exactly the one reviewed `RedbFaultBackend` bridge implements
    // `redb::StorageBackend` anywhere in the independently discovered product population; if
    // present, it must still carry the reviewed non-product cfg gate.
    let impls = find_storage_backend_impls(&dirs);
    let grax_storage_dir = crate_dirs
        .iter()
        .find(|(name, _)| name == "grax-storage")
        .map(|(_, dir)| dir.clone())
        .expect("grax-storage must be a known product crate");
    let bridge_file = grax_storage_dir.join("src/kv/redb/fault.rs");
    let allowed_bridge: std::collections::BTreeSet<(std::path::PathBuf, String)> =
        [(bridge_file.clone(), "RedbFaultBackend".to_string())]
            .into_iter()
            .collect();
    assert!(
        impls.is_empty() || impls == allowed_bridge,
        "the set of `redb::StorageBackend` implementations across the independently discovered \
         product population changed -- either zero or exactly the one reviewed `RedbFaultBackend` \
         selected-implementation bridge is permitted; found: {impls:?}"
    );
    if !impls.is_empty() {
        let bridge_source = std::fs::read_to_string(&bridge_file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", bridge_file.display()));
        let bridge_parsed: syn::File = syn::parse_file(&bridge_source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", bridge_file.display()));
        let has_reviewed_gate = bridge_parsed.attrs.iter().any(|attr| {
            if !attr.path().is_ident("cfg") {
                return false;
            }
            let syn::Meta::List(list) = &attr.meta else {
                return false;
            };
            let rendered: String = list
                .tokens
                .to_string()
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect();
            rendered == r#"any(test,feature="fault-injection")"#
        });
        assert!(
            has_reviewed_gate,
            "`{}` implements the one reviewed `redb::StorageBackend` bridge but no longer carries \
             its own exact reviewed file-level `#![cfg(any(test, feature = \"fault-injection\"))]` \
             gate",
            bridge_file.display()
        );
    }

    // No registered FI record's own control-site function(s) may predicate program logic on an
    // error's own rendered text (round 2/round 3 review finding: AC2's redb-specific
    // error-representation rule). Scoped to each record's own arm, configure (when present), and
    // release/notification/observation control (when its family has any) function(s), not the whole
    // file -- a whole-file rule would false-positive against an unrelated, legitimate
    // neutral-error-text assertion elsewhere in the same file (confirmed empirically against
    // `grax/tests/embedded_gate.rs`'s own `WriteTooLarge` test).
    let crates_dir = workspace_crates_dir();
    for record in EXPECTED_FI_RECORDS {
        let target = crates_dir.join(record.crate_name).join(record.target);
        let mut scope = find_enclosing_fn_names_for_method_call(&target, record.arm_method);
        if let Some((_, configure_method)) = ARM_METHOD_CONFIGURE_METHOD
            .iter()
            .find(|(arm, _)| *arm == record.arm_method)
        {
            scope.extend(find_enclosing_fn_names_for_method_call(
                &target,
                configure_method,
            ));
        }
        for &control_method in control_methods_for_family(record.family) {
            scope.extend(find_enclosing_fn_names_for_method_call(
                &target,
                control_method,
            ));
        }
        assert!(
            !scope.is_empty(),
            "record `{}` (`{}`) has no enclosing named function containing its own arm call -- the \
             error-representation scope could not be resolved",
            record.id,
            target.display()
        );
        let predicates = find_error_representation_predicates_in_functions(&target, &scope);
        assert!(
            predicates.is_empty(),
            "record `{}` (`{}`, scope: {scope:?}) predicates program logic on an error's own \
             rendered text ({predicates:?}) -- only a redb-specific type/path dependency is excluded \
             here, and error-representation predicates are forbidden within a fault record's own \
             control-site scope",
            record.id,
            target.display()
        );
    }
}

/// Every `impl <..>::StorageBackend for <Type>` occurrence across the given *files* directly (Phase
/// R Slice 6 sub-slice 6f, holistic review round 1 finding 2) -- a files-based sibling of
/// [`find_storage_backend_impls`] (which takes directories and globs `.rs` files under them via
/// [`collect_rs_files`], a coarser, non-Cargo-metadata-aware population that cannot see a
/// custom-path Cargo target). Reuses the exact same last-segment-name matching logic (deliberately
/// import/alias-blind -- it flags any trait path whose *last segment* is literally
/// `"StorageBackend"`, regardless of qualification, which is what lets it catch a bare
/// `impl StorageBackend for Foo` reached via any alias without needing to resolve that alias itself).
fn find_storage_backend_impls_in_files(
    files: &[std::path::PathBuf],
) -> std::collections::BTreeSet<(std::path::PathBuf, String)> {
    struct Finder<'a> {
        file: &'a std::path::Path,
        found: &'a mut std::collections::BTreeSet<(std::path::PathBuf, String)>,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
            if let Some((_, trait_path, _)) = &node.trait_ {
                let is_storage_backend = trait_path
                    .segments
                    .last()
                    .is_some_and(|s| unraw(&s.ident.to_string()) == "StorageBackend");
                if is_storage_backend {
                    if let syn::Type::Path(type_path) = &*node.self_ty {
                        if let Some(seg) = type_path.path.segments.last() {
                            self.found
                                .insert((self.file.to_path_buf(), unraw(&seg.ident.to_string())));
                        }
                    }
                }
            }
            syn::visit::visit_item_impl(self, node);
        }
    }

    let mut impls = std::collections::BTreeSet::new();
    for file in files {
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let mut finder = Finder {
            file,
            found: &mut impls,
        };
        syn::visit::Visit::visit_file(&mut finder, &parsed);
    }
    impls
}

/// Exact count of `impl <..>::StorageBackend for <..>` occurrences within one file, regardless of
/// any `cfg` attribute (Phase R Slice 6 sub-slice 6f, holistic review round 2 finding 3) --
/// deliberately a *count*, not a `BTreeSet<(file, type)>` like [`find_storage_backend_impls_in_files`]:
/// an AST-level scan cannot evaluate `cfg` predicates, so two mutually-exclusive cfg-gated impls for
/// the *same* implementing type name in the *same* file would collapse into one indistinguishable set
/// entry, silently hiding the second one. Used to prove the one reviewed bridge file contains at most
/// one such impl textually, independent of whatever its own `cfg` gate happens to say.
fn count_storage_backend_impls_in_file(file: &std::path::Path) -> usize {
    struct Counter {
        count: usize,
    }
    impl<'ast> syn::visit::Visit<'ast> for Counter {
        fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
            if let Some((_, trait_path, _)) = &node.trait_ {
                if trait_path
                    .segments
                    .last()
                    .is_some_and(|s| unraw(&s.ident.to_string()) == "StorageBackend")
                {
                    self.count += 1;
                }
            }
            syn::visit::visit_item_impl(self, node);
        }
    }
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    let parsed: syn::File = syn::parse_file(&source)
        .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
    let mut counter = Counter { count: 0 };
    syn::visit::Visit::visit_file(&mut counter, &parsed);
    counter.count
}

/// Every `impl FaultPlan { .. }` inherent-impl block anywhere in the given files, found via a full
/// recursive AST visit (`visit_item_impl`, reached from any nesting depth including inside an inner
/// `mod` block) -- not just the top-level items of one file, unlike
/// [`fault_plan_arm_method_names`]/[`fault_plan_public_method_names_excluding_new`]'s own scan (Phase
/// R Slice 6 sub-slice 6f, holistic review round 2 finding 5). Rust's orphan rules forbid an inherent
/// impl outside the type's own defining crate, so restricting the caller's own population to
/// `grax-storage`'s classified files alone is correct, not merely an optimization: no other crate
/// could ever legally declare `impl FaultPlan { .. }`.
fn find_fault_plan_inherent_impls(files: &[std::path::PathBuf]) -> Vec<std::path::PathBuf> {
    struct Finder<'a> {
        file: &'a std::path::Path,
        found: Vec<std::path::PathBuf>,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
            if node.trait_.is_none() {
                if let syn::Type::Path(p) = &*node.self_ty {
                    if p.path
                        .segments
                        .last()
                        .is_some_and(|s| unraw(&s.ident.to_string()) == "FaultPlan")
                    {
                        self.found.push(self.file.to_path_buf());
                    }
                }
            }
            syn::visit::visit_item_impl(self, node);
        }
    }
    let mut found = Vec::new();
    for file in files {
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let mut finder = Finder {
            file,
            found: Vec::new(),
        };
        syn::visit::Visit::visit_file(&mut finder, &parsed);
        found.extend(finder.found);
    }
    found
}

/// Narrow, `StorageBackend`-specific boundary enforcement (Phase R Slice 6 sub-slice 6f, holistic
/// review round 1 finding 2) -- deliberately narrower than [`RedbBoundaryVisitor`]: it flags only a
/// reference to the `StorageBackend` *trait itself* (a direct import, a qualified or aliased path, a
/// trait bound, or a macro-hidden mention), never general redb type/table/database usage. This
/// distinction is load-bearing: `grax-storage/src/db.rs`'s own `#[cfg(test)]` unit tests legitimately
/// open raw `redb::TableDefinition`/`redb::Database` handles directly to verify persisted on-disk
/// state (grax-storage owns the redb integration; this is not a `StorageBackend` implementation and
/// is unrelated to fault injection) -- confirmed empirically: a first attempt reusing the general
/// [`RedbBoundaryVisitor`] over the complete population immediately (and correctly) failed against
/// exactly this file, which is what motivated this narrower, purpose-built visitor instead.
/// `redb_derived_names` resolves any alias (a renamed `use` import or an `extern crate redb as ..;`
/// declaration, both via [`collect_redb_derived_names_recursive`]) back to the crate root, so a
/// `use redb::StorageBackend as X;`-style rename cannot hide a later bare `X` reference; an
/// unrenamed `use redb::StorageBackend;` inserts `"StorageBackend"` itself as a derived name, so a
/// later bare `StorageBackend` reference (a trait bound or `impl` block) resolves the same way.
struct StorageBackendBoundaryVisitor<'a> {
    file: std::path::PathBuf,
    redb_crate_name: &'a str,
    redb_derived_names: &'a std::collections::HashSet<String>,
    offenders: &'a mut Vec<(std::path::PathBuf, String)>,
}

impl StorageBackendBoundaryVisitor<'_> {
    fn record(&mut self, what: String) {
        self.offenders.push((self.file.clone(), what));
    }
}

impl<'ast> syn::visit::Visit<'ast> for StorageBackendBoundaryVisitor<'_> {
    /// Recognizes `redb` as the external crate root only at *depth 0* of each top-level/group
    /// branch, recursing through a root-level `UseTree::Group` (e.g. `use {redb::StorageBackend};`)
    /// branch-by-branch -- Phase R Slice 6 sub-slice 6f, holistic review round 2 finding 2: a prior
    /// version checked only a top-level `UseTree::Path`, so this exact root-grouped shape evaded the
    /// direct-import check entirely. Additionally flags *any* depth-0 crate-level rename of `redb`
    /// (`use redb as raw;`, or root-grouped `use {redb as raw};`) unconditionally, regardless of
    /// what is subsequently done through that alias -- Phase R Slice 6 sub-slice 6f, holistic review
    /// round 3 finding 1: resolving a renamed crate root through an arbitrary chain of further
    /// aliasing `use` statements (e.g. `use raw::StorageBackend;` in a *separate*, later item) is a
    /// fixed-point problem this deliberately does not attempt to solve; failing closed on the
    /// rename's own existence is the reviewer's own explicitly offered, simpler alternative, and is
    /// strictly safe here since it can never target a legitimate pattern this visitor's population
    /// (`grax-storage/src/db.rs`'s own unit tests) actually uses -- confirmed by inspection that
    /// none of them ever rename the `redb` crate itself. Mirrors the crate-level-rename check
    /// `RedbBoundaryVisitor::visit_item_use`'s own `contains_redb_root` already performs for the
    /// narrower, non-comprehensive populations that visitor covers.
    fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
        fn walk(tree: &syn::UseTree, depth: usize, redb_crate_name: &str) -> bool {
            match tree {
                syn::UseTree::Path(p) => {
                    let seg = unraw(&p.ident.to_string());
                    if depth == 0 {
                        seg == redb_crate_name && walk(&p.tree, depth + 1, redb_crate_name)
                    } else {
                        walk(&p.tree, depth + 1, redb_crate_name)
                    }
                }
                syn::UseTree::Name(n) => {
                    depth > 0 && unraw(&n.ident.to_string()) == "StorageBackend"
                }
                syn::UseTree::Rename(r) => {
                    depth > 0 && unraw(&r.ident.to_string()) == "StorageBackend"
                }
                syn::UseTree::Group(g) => g
                    .items
                    .iter()
                    .any(|item| walk(item, depth, redb_crate_name)),
                syn::UseTree::Glob(_) => false,
            }
        }
        fn contains_redb_crate_level_rename(tree: &syn::UseTree, redb_crate_name: &str) -> bool {
            match tree {
                syn::UseTree::Rename(r) => unraw(&r.ident.to_string()) == redb_crate_name,
                syn::UseTree::Group(g) => g
                    .items
                    .iter()
                    .any(|item| contains_redb_crate_level_rename(item, redb_crate_name)),
                _ => false,
            }
        }
        if walk(&node.tree, 0, self.redb_crate_name) {
            self.record(format!(
                "direct import of the StorageBackend trait: use {}::..StorageBackend..",
                self.redb_crate_name
            ));
        }
        if contains_redb_crate_level_rename(&node.tree, self.redb_crate_name) {
            self.record(format!(
                "crate-level rename of the external redb crate: use {} as ..",
                self.redb_crate_name
            ));
        }
        syn::visit::visit_item_use(self, node);
    }

    /// `extern crate redb as raw;` binds a local alias exactly like a renamed `use` import --
    /// unconditionally flagged for the same "fail closed on the alias's own existence" reason as
    /// `visit_item_use`'s own crate-level-rename check above (Phase R Slice 6 sub-slice 6f, holistic
    /// review round 3 finding 1).
    fn visit_item_extern_crate(&mut self, node: &'ast syn::ItemExternCrate) {
        if unraw(&node.ident.to_string()) == self.redb_crate_name {
            self.record(format!(
                "extern crate declaration rooted at the external redb crate: extern crate {}",
                self.redb_crate_name
            ));
        }
        syn::visit::visit_item_extern_crate(self, node);
    }

    fn visit_path(&mut self, node: &'ast syn::Path) {
        let segments: Vec<String> = node
            .segments
            .iter()
            .map(|s| unraw(&s.ident.to_string()))
            .collect();
        let is_redb_rooted = segments
            .first()
            .is_some_and(|s| s == self.redb_crate_name || self.redb_derived_names.contains(s));
        if is_redb_rooted && segments.iter().any(|s| s == "StorageBackend") {
            self.record(format!(
                "StorageBackend path reference: {}",
                segments.join("::")
            ));
        }
        syn::visit::visit_path(self, node);
    }

    fn visit_macro(&mut self, node: &'ast syn::Macro) {
        let tokens_text = node.tokens.to_string();
        if macro_tokens_mention_ident_outside_string_literals(&tokens_text, "StorageBackend") {
            self.record(format!(
                "macro token mentions StorageBackend: {tokens_text}"
            ));
        }
        syn::visit::visit_macro(self, node);
    }
}

/// Comprehensive, `StorageBackend`-specific boundary enforcement over the COMPLETE classified
/// product population (Phase R Slice 6 sub-slice 6f, holistic review round 1 finding 2) -- not just
/// the nine neutral-constructor-discovered fault consumers
/// ([`independent_fi_consumers_are_free_of_physical_redb_types_errors_and_the_removed_hook`], which
/// proves AC2 for that narrower population) and not just `grax-storage`'s own production `src/` tree
/// ([`no_production_source_outside_grax_storage_uses_redb_directly`], which never reaches any
/// `tests/*.rs` integration-test target at all, since those are separate compilation roots never
/// `mod`-included from `lib.rs`/`main.rs`). An *unregistered* test file -- any Cargo-classified test
/// target not among the nine known fault consumers -- containing an unrenamed `redb::StorageBackend`
/// import, a trait bound, an `impl` block, or a macro-hidden mention would otherwise pass every
/// existing check silently. Deliberately scoped to `StorageBackend` alone, not general redb usage
/// (see [`StorageBackendBoundaryVisitor`]'s own doc comment for why): runs that visitor plus
/// [`find_storage_backend_impls_in_files`] plus [`find_storage_backend_trait_aliases`] over every
/// file [`all_product_crate_classified_files`] discovers -- production and test targets, across all
/// ten product crates, discovered via Cargo metadata rather than a hand-maintained directory
/// convention, so a custom-path Cargo target is included too -- permitting either zero occurrences
/// or exactly the one reviewed `RedbFaultBackend` bridge in `kv/redb/fault.rs`.
#[test]
fn no_classified_product_file_anywhere_references_storage_backend_outside_the_reviewed_bridge() {
    let crate_dirs = product_crate_dirs();
    let classified_files = all_product_crate_classified_files();

    let grax_storage_dir = crate_dirs
        .iter()
        .find(|(name, _)| name == "grax-storage")
        .map(|(_, dir)| dir.clone())
        .expect("grax-storage must be a known product crate");
    let bridge_file = grax_storage_dir.join("src/kv/redb/fault.rs");

    let mut offenders = Vec::new();
    for file in &classified_files {
        if *file == bridge_file {
            continue;
        }
        let crate_name = owning_product_crate(&crate_dirs, file);
        let redb_crate_name = redb_local_key_for_or_literal(crate_name);
        let source = std::fs::read_to_string(file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed: syn::File = syn::parse_file(&source)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let redb_derived_names =
            collect_redb_derived_names_recursive(&parsed, &redb_crate_name, file);
        let mut visitor = StorageBackendBoundaryVisitor {
            file: file.clone(),
            redb_crate_name: &redb_crate_name,
            redb_derived_names: &redb_derived_names,
            offenders: &mut offenders,
        };
        syn::visit::Visit::visit_file(&mut visitor, &parsed);
    }
    let offenders: std::collections::BTreeSet<_> = offenders.into_iter().collect();
    assert!(
        offenders.is_empty(),
        "a classified product file references the StorageBackend trait outside the one reviewed \
         bridge (`kv/redb/fault.rs`) via a path, bound, direct import, or macro-hidden mention; \
         found: {offenders:?}"
    );

    let files_excluding_bridge: Vec<std::path::PathBuf> = classified_files
        .iter()
        .filter(|f| **f != bridge_file)
        .cloned()
        .collect();
    let impls = find_storage_backend_impls_in_files(&files_excluding_bridge);
    assert_eq!(
        impls,
        std::collections::BTreeSet::new(),
        "an `impl ..StorageBackend for ..` exists outside the one reviewed bridge, across the \
         complete Cargo-metadata-classified population (including any custom-path target); found: \
         {impls:?}"
    );

    let aliases = find_storage_backend_trait_aliases(&classified_files);
    assert_eq!(
        aliases,
        std::collections::BTreeSet::new(),
        "`StorageBackend` must never be imported under a renamed local alias anywhere in the \
         complete classified product population; found: {aliases:?}"
    );

    // Holistic review round 2 finding 3: `find_storage_backend_impls_in_files`'s own
    // `BTreeSet<(file, type)>` cannot distinguish one `impl` from two mutually-exclusive cfg-gated
    // ones for the *same* type in the *same* file -- proven independently here via an exact,
    // cfg-blind count for the bridge file specifically (the only file this exact assertion applies
    // to, since every other file's own zero-occurrence claim above is already an exact count of
    // zero, immune to this same collapsing failure mode).
    let bridge_impl_count = count_storage_backend_impls_in_file(&bridge_file);
    assert!(
        bridge_impl_count <= 1,
        "the one reviewed bridge file (`kv/redb/fault.rs`) contains {bridge_impl_count} \
         `impl ..StorageBackend for ..` blocks -- expected at most one, textually, even if two were \
         mutually cfg-exclusive (an AST-level scan cannot evaluate `cfg` predicates)"
    );

    // Holistic review round 4 finding 2: the comprehensive sweep above deliberately excludes the
    // bridge file entirely (it is the one reviewed exception), and the explicit-impl count just
    // above only sees `syn::ItemImpl` nodes -- neither can see a macro-hidden second
    // `StorageBackend` implementation coexisting with the explicit one. Close this independently:
    // zero macro-token mentions of `StorageBackend` anywhere in the bridge file, regardless of the
    // explicit-impl count.
    assert!(
        !file_mentions_ident_in_any_macro(&bridge_file, "StorageBackend"),
        "the one reviewed bridge file (`kv/redb/fault.rs`) mentions `StorageBackend` inside a \
         macro's own tokens -- a macro-hidden second implementation could otherwise coexist with \
         the explicit one above unnoticed; this must be reviewed"
    );
}

/// Permanent fixture coverage for
/// [`find_error_representation_predicates_in_functions`]'s own detection mechanisms (Phase R Slice 6
/// sub-slice 6f Story 2, round 5/round 6/round 7 review findings) -- the nine real consumer files
/// only ever exercise this checker negatively (they must produce zero findings); without a dedicated
/// positive fixture, none of these mechanisms has any regression coverage of its own. Exercises: a
/// direct `.to_string() == ".."` comparison; a `let s = ..; s.contains(..)` local-propagation chain;
/// a `matches!(.., "..")` string-literal pattern (with and without a trailing comma); a `matches!`
/// guard predicate (with and without a trailing comma); `assert_eq!`/`assert_ne!`'s own first-two-
/// argument comparison; both `format!` single-value shapes (captured-identifier and positional,
/// including one with escaped `{{`/`}}` braces elsewhere in the same format string); and three
/// negative/clean cases (an ordinary enum-variant `matches!` with no string-literal pattern, an
/// ordinary numeric `assert_eq!`, and an ordinary numeric `matches!` guard) that must produce zero
/// findings despite superficially resembling the positive shapes.
#[test]
fn find_error_representation_predicates_in_functions_detects_every_reviewed_shape() {
    let (path, _guard) = write_fixture_file(
        "6f-p1-error-representation-fixture",
        r#"
            fn target_binary_eq(e: SomeError) -> bool {
                e.to_string() == "boom"
            }
            fn target_local_propagation(e: SomeError) -> bool {
                let s = e.to_string();
                s.contains("boom")
            }
            fn target_matches_string_literal(e: SomeError) -> bool {
                matches!(e.to_string().as_str(), "boom")
            }
            fn target_matches_string_literal_trailing_comma(e: SomeError) -> bool {
                matches!(e.to_string().as_str(), "boom",)
            }
            fn target_matches_guard(e: SomeError) -> bool {
                matches!(e, SomeError::Bind(s) if s.to_string().contains("boom"))
            }
            fn target_matches_guard_trailing_comma(e: SomeError) -> bool {
                matches!(e, SomeError::Bind(s) if s.to_string().contains("boom"),)
            }
            fn target_assert_eq(e: SomeError) -> bool {
                assert_eq!(e.to_string(), "boom");
                true
            }
            fn target_assert_ne(e: SomeError) -> bool {
                assert_ne!(e.to_string(), "boom");
                true
            }
            fn target_format_captured(e: SomeError) -> bool {
                let s = format!("{e}");
                s.contains("boom")
            }
            fn target_format_positional_escaped_braces(e: SomeError) -> bool {
                let s = format!("literal {{braces}} then {}", e);
                s.contains("boom")
            }
            fn target_clean_matches_enum(e: SomeError) -> bool {
                matches!(e, SomeError::Other(_))
            }
            fn target_clean_assert_eq(a: i32, b: i32) -> bool {
                assert_eq!(a, b);
                true
            }
            fn target_clean_matches_guard(x: i32) -> bool {
                matches!(x, y if y > 0)
            }
        "#,
    );

    let positive_cases: &[&str] = &[
        "target_binary_eq",
        "target_local_propagation",
        "target_matches_string_literal",
        "target_matches_string_literal_trailing_comma",
        "target_matches_guard",
        "target_matches_guard_trailing_comma",
        "target_assert_eq",
        "target_assert_ne",
        "target_format_captured",
        "target_format_positional_escaped_braces",
    ];
    for &name in positive_cases {
        let scope: std::collections::BTreeSet<String> = [name.to_string()].into_iter().collect();
        let found = find_error_representation_predicates_in_functions(&path, &scope);
        assert_eq!(
            found.len(),
            1,
            "`{name}` must be detected as exactly one error-representation predicate; found: \
             {found:?}"
        );
    }

    let clean_cases: &[&str] = &[
        "target_clean_matches_enum",
        "target_clean_assert_eq",
        "target_clean_matches_guard",
    ];
    for &name in clean_cases {
        let scope: std::collections::BTreeSet<String> = [name.to_string()].into_iter().collect();
        let found = find_error_representation_predicates_in_functions(&path, &scope);
        assert!(
            found.is_empty(),
            "`{name}` must not be flagged (no rendered-error-text predicate); found: {found:?}"
        );
    }
}

/// Permanent fixture coverage for `audit_diagnostic_scope_redb_use`'s own `use`-tree leaf
/// classification (Phase R Slice 6 sub-slice 6f Story 5, round 4 review finding -- explicitly
/// requested as permanent coverage, mirroring Story 5's own earlier
/// `find_error_representation_predicates_in_functions_detects_every_reviewed_shape` precedent), over
/// every shape round 4 identified as under-covered: a direct grouped import of both permitted traits;
/// a group mixing one permitted and one forbidden leaf; a bare root import/rename of the crate
/// itself; an intermediate module segment between the crate root and the leaf (both singly and
/// grouped); a wholly unrelated local module merely named `redb` nested under a different crate root;
/// a glob; a non-underscore rename; and a bare name with no rename at all.
#[test]
fn audit_diagnostic_scope_redb_use_detects_every_reviewed_use_tree_shape() {
    let (path, _guard) = write_fixture_file(
        "audit-diagnostic-scope-use-tree-shapes",
        r#"
            fn direct_grouped_permitted() {
                use redb::{ReadableDatabase as _, ReadableTable as _};
            }
            fn mixed_permitted_and_forbidden_group() {
                use redb::{ReadableDatabase as _, StorageBackend as _};
            }
            fn root_import_renamed() {
                use redb as _;
            }
            fn root_import_bare() {
                use redb;
            }
            fn nested_module_segment() {
                use redb::inner::ReadableDatabase as _;
            }
            fn nested_module_segment_grouped() {
                use redb::inner::{ReadableDatabase as _, ReadableTable as _};
            }
            fn unrelated_local_module_named_redb() {
                use foo::redb::ReadableDatabase as _;
            }
            fn glob_import() {
                use redb::*;
            }
            fn non_underscore_rename() {
                use redb::ReadableDatabase as Foo;
            }
            fn bare_name_no_rename() {
                use redb::ReadableDatabase;
            }
        "#,
    );
    let redb_derived: std::collections::HashSet<String> = std::collections::HashSet::new();

    let direct =
        audit_diagnostic_scope_redb_use(&path, "direct_grouped_permitted", "redb", &redb_derived);
    assert_eq!(
        direct,
        DiagnosticScopeRedbCounts {
            table_definition_paths: 0,
            database_open_paths: 0,
            open_table_calls: 0,
            readable_database_as_underscore_imports: 1,
            readable_table_as_underscore_imports: 1,
            violations: Vec::new(),
        },
        "a direct grouped import of both permitted traits must be counted individually with zero \
         violations"
    );

    let mixed = audit_diagnostic_scope_redb_use(
        &path,
        "mixed_permitted_and_forbidden_group",
        "redb",
        &redb_derived,
    );
    assert_eq!(mixed.readable_database_as_underscore_imports, 1);
    assert_eq!(mixed.readable_table_as_underscore_imports, 0);
    assert_eq!(
        mixed.violations.len(),
        1,
        "the StorageBackend leaf must be flagged even though ReadableDatabase in the same group is \
         permitted; found: {:?}",
        mixed.violations
    );

    for name in ["root_import_renamed", "root_import_bare"] {
        let counts = audit_diagnostic_scope_redb_use(&path, name, "redb", &redb_derived);
        assert_eq!(
            counts.readable_database_as_underscore_imports, 0,
            "`{name}` (a bare crate-root import, never a specific trait) must not be counted as \
             ReadableDatabase"
        );
        assert_eq!(
            counts.readable_table_as_underscore_imports, 0,
            "`{name}` (a bare crate-root import, never a specific trait) must not be counted as \
             ReadableTable"
        );
        assert_eq!(
            counts.violations.len(),
            1,
            "`{name}` must be flagged as a violation; found: {:?}",
            counts.violations
        );
    }

    for name in ["nested_module_segment", "nested_module_segment_grouped"] {
        let counts = audit_diagnostic_scope_redb_use(&path, name, "redb", &redb_derived);
        assert_eq!(
            counts.readable_database_as_underscore_imports, 0,
            "`{name}` (nested under an intermediate module segment) must not be mistaken for the \
             permitted direct `redb::ReadableDatabase as _` form"
        );
        assert_eq!(
            counts.readable_table_as_underscore_imports, 0,
            "`{name}` (nested under an intermediate module segment) must not be mistaken for the \
             permitted direct `redb::ReadableTable as _` form"
        );
        assert!(
            !counts.violations.is_empty(),
            "`{name}` must be flagged as a violation; found: {:?}",
            counts.violations
        );
    }

    let unrelated = audit_diagnostic_scope_redb_use(
        &path,
        "unrelated_local_module_named_redb",
        "redb",
        &redb_derived,
    );
    assert_eq!(
        unrelated,
        DiagnosticScopeRedbCounts::default(),
        "a local module merely named `redb` nested under an unrelated crate root (`foo::redb::..`) \
         must not be mistaken for the external redb crate at all -- found: {unrelated:?}"
    );

    for name in [
        "glob_import",
        "non_underscore_rename",
        "bare_name_no_rename",
    ] {
        let counts = audit_diagnostic_scope_redb_use(&path, name, "redb", &redb_derived);
        assert_eq!(counts.readable_database_as_underscore_imports, 0);
        assert_eq!(counts.readable_table_as_underscore_imports, 0);
        assert!(
            !counts.violations.is_empty(),
            "`{name}` must be flagged as a violation; found: {:?}",
            counts.violations
        );
    }
}

/// Permanent fixture coverage for [`count_method_call_occurrences_in_file`]'s and
/// [`find_files_calling_any_method`]'s own dot-call *and* UFCS call recognition (Phase R Slice 6
/// sub-slice 6f, holistic review round 2 finding 1 -- explicitly requested as permanent coverage).
#[test]
fn call_occurrence_helpers_detect_both_dot_call_and_ufcs_syntax() {
    let (path, _guard) = write_fixture_file(
        "call-occurrence-ufcs-and-dot-call",
        r#"
            struct FaultPlan;
            impl FaultPlan {
                fn arm_next_commit_failure(&self) {}
            }
            fn dot_call_only(plan: &FaultPlan) {
                plan.arm_next_commit_failure();
            }
            fn ufcs_call_only(plan: &FaultPlan) {
                FaultPlan::arm_next_commit_failure(plan);
            }
            fn both_forms(plan: &FaultPlan) {
                plan.arm_next_commit_failure();
                FaultPlan::arm_next_commit_failure(plan);
            }
            fn neither_form() {}
        "#,
    );
    assert_eq!(
        count_method_call_occurrences_in_file(&path, "arm_next_commit_failure"),
        4,
        "expected 1 (dot_call_only) + 1 (ufcs_call_only) + 2 (both_forms) = 4 total occurrences \
         across dot-call and UFCS syntax"
    );

    let methods: std::collections::BTreeSet<&str> =
        ["arm_next_commit_failure"].into_iter().collect();
    let files = vec![path.clone()];
    let found = find_files_calling_any_method(&files, &methods);
    assert_eq!(
        found,
        [path.clone()]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        "a file containing only a UFCS-style call must still be found"
    );

    let (empty_path, _empty_guard) = write_fixture_file(
        "call-occurrence-neither-form",
        r#"
            fn neither_form() {}
        "#,
    );
    let empty_found = find_files_calling_any_method(&[empty_path], &methods);
    assert!(
        empty_found.is_empty(),
        "a file with neither call form must not be found; found: {empty_found:?}"
    );
}

/// Permanent fixture coverage for [`collect_redb_derived_names_recursive`]'s and
/// [`StorageBackendBoundaryVisitor`]'s own root-level `UseTree::Group` handling (Phase R Slice 6
/// sub-slice 6f, holistic review round 2 finding 2 -- explicitly requested as permanent coverage).
#[test]
fn root_grouped_use_imports_are_resolved_and_flagged_correctly() {
    let (path, _guard) = write_fixture_file(
        "root-grouped-use-storage-backend",
        r#"
            fn root_grouped_import() {
                use {redb::StorageBackend};
            }
            fn root_grouped_import_then_bound() {
                use {redb::StorageBackend};
                fn inner<B: StorageBackend>() {}
            }
            fn root_grouped_unrelated() {
                use {other_crate::Foo};
            }
        "#,
    );

    // `collect_redb_derived_names_recursive` must resolve the bare `StorageBackend` name from a
    // root-grouped import, so a later bare bound reference in the SAME scope resolves correctly.
    let source = std::fs::read_to_string(&path).unwrap();
    let parsed: syn::File = syn::parse_file(&source).unwrap();
    let derived = collect_redb_derived_names_recursive(&parsed, "redb", &path);
    assert!(
        derived.contains("StorageBackend"),
        "a root-grouped `use {{redb::StorageBackend}};` must still register `StorageBackend` as a \
         redb-derived name; found: {derived:?}"
    );

    let mut offenders = Vec::new();
    let mut visitor = StorageBackendBoundaryVisitor {
        file: path.clone(),
        redb_crate_name: "redb",
        redb_derived_names: &derived,
        offenders: &mut offenders,
    };
    syn::visit::Visit::visit_file(&mut visitor, &parsed);
    assert!(
        offenders
            .iter()
            .any(|(_, msg)| msg.contains("direct import")),
        "the root-grouped direct import itself must be flagged; found: {offenders:?}"
    );
    assert!(
        offenders
            .iter()
            .any(|(_, msg)| msg.contains("StorageBackend path reference")),
        "the later bare bound reference resolved via the root-grouped import must also be flagged; \
         found: {offenders:?}"
    );
}

/// Permanent fixture coverage for [`find_fault_plan_inherent_impls`]'s own full recursive scan --
/// both a second top-level `impl FaultPlan` in a *different* file, and a nested `impl FaultPlan`
/// inside an inner `mod` block within the *same* file (Phase R Slice 6 sub-slice 6f, holistic review
/// round 2 finding 5 -- explicitly requested as permanent coverage).
#[test]
fn find_fault_plan_inherent_impls_detects_nested_and_cross_file_impls() {
    let (nested_path, _nested_guard) = write_fixture_file(
        "fault-plan-nested-impl",
        r#"
            struct FaultPlan;
            mod inner {
                use super::FaultPlan;
                impl FaultPlan {
                    fn extra_method(&self) {}
                }
            }
        "#,
    );
    let nested_found = find_fault_plan_inherent_impls(std::slice::from_ref(&nested_path));
    assert_eq!(
        nested_found,
        vec![nested_path.clone()],
        "a nested `impl FaultPlan` inside an inner `mod` block must be found by the recursive scan"
    );

    let (other_path, _other_guard) = write_fixture_file(
        "fault-plan-other-file-impl",
        r#"
            struct FaultPlan;
            impl FaultPlan {
                fn another_method(&self) {}
            }
        "#,
    );
    let cross_file_found =
        find_fault_plan_inherent_impls(&[nested_path.clone(), other_path.clone()]);
    assert_eq!(
        cross_file_found,
        vec![nested_path, other_path],
        "an `impl FaultPlan` in a second, different file must also be found, alongside the first"
    );

    let (clean_path, _clean_guard) = write_fixture_file(
        "fault-plan-no-impl",
        r#"
            struct Unrelated;
            impl Unrelated {
                fn method(&self) {}
            }
        "#,
    );
    let clean_found = find_fault_plan_inherent_impls(&[clean_path]);
    assert!(
        clean_found.is_empty(),
        "a file with no `impl FaultPlan` at all must not be found; found: {clean_found:?}"
    );
}

/// Permanent fixture coverage for [`StorageBackendBoundaryVisitor`]'s own crate-level-rename
/// fail-closed check (Phase R Slice 6 sub-slice 6f, holistic review round 3 finding 1 --
/// explicitly requested as permanent coverage): a direct rename, a root-grouped rename, an
/// `extern crate` rename, a chained import through the rename (still caught, since the rename
/// itself is unconditionally flagged regardless of what is done through it), and the negative case
/// of an unrelated rename that merely happens to alias *to* the name `redb` (which must not be
/// mistaken for a rename *of* the `redb` crate itself).
#[test]
fn storage_backend_boundary_visitor_fails_closed_on_any_redb_crate_level_rename() {
    fn offenders_for(source: &str) -> Vec<(std::path::PathBuf, String)> {
        let (path, _guard) = write_fixture_file("storage-backend-crate-level-rename", source);
        let parsed: syn::File = syn::parse_file(source).unwrap();
        let redb_derived: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut offenders = Vec::new();
        let mut visitor = StorageBackendBoundaryVisitor {
            file: path,
            redb_crate_name: "redb",
            redb_derived_names: &redb_derived,
            offenders: &mut offenders,
        };
        syn::visit::Visit::visit_file(&mut visitor, &parsed);
        offenders
    }

    let direct = offenders_for("use redb as raw;");
    assert!(
        !direct.is_empty(),
        "a direct crate-level rename must be flagged; found: {direct:?}"
    );

    let root_grouped = offenders_for("use {redb as raw};");
    assert!(
        !root_grouped.is_empty(),
        "a root-grouped crate-level rename must be flagged; found: {root_grouped:?}"
    );

    let extern_crate = offenders_for("extern crate redb as raw;");
    assert!(
        !extern_crate.is_empty(),
        "an `extern crate` rename must be flagged; found: {extern_crate:?}"
    );

    let chained = offenders_for(
        r#"
            use redb as raw;
            fn f<T: raw::StorageBackend>() {}
        "#,
    );
    assert!(
        !chained.is_empty(),
        "a chained import/reference through the rename must still be caught, via the rename \
         itself being unconditionally flagged; found: {chained:?}"
    );

    let unrelated = offenders_for("use some_other_crate as redb;");
    assert!(
        unrelated.is_empty(),
        "a rename merely aliasing *to* the name `redb` (not *of* the `redb` crate) must not be \
         flagged; found: {unrelated:?}"
    );
}

/// Permanent fixture coverage for [`count_bare_path_references_to_method`] (Phase R Slice 6
/// sub-slice 6f, holistic review round 3 finding 2): a bare "taken as value" reference is counted,
/// a genuine UFCS call's own callee path is correctly excluded (not double-counted as a bare
/// reference), and a plain dot-call contributes nothing (it has no `syn::Path` node at all).
#[test]
fn count_bare_path_references_to_method_excludes_genuine_ufcs_calls() {
    let (path, _guard) = write_fixture_file(
        "bare-path-reference-vs-ufcs-call",
        r#"
            struct FaultPlan;
            impl FaultPlan {
                fn arm_next_commit_failure(&self) {}
            }
            fn ufcs_call_only(plan: &FaultPlan) {
                FaultPlan::arm_next_commit_failure(plan);
            }
            fn dot_call_only(plan: &FaultPlan) {
                plan.arm_next_commit_failure();
            }
            fn bare_value_only() {
                let _arm = FaultPlan::arm_next_commit_failure;
            }
            fn mixed(plan: &FaultPlan) {
                let _arm = FaultPlan::arm_next_commit_failure;
                FaultPlan::arm_next_commit_failure(plan);
            }
        "#,
    );
    assert_eq!(
        count_bare_path_references_to_method(&path, "arm_next_commit_failure"),
        2,
        "expected exactly 2 bare references: one in bare_value_only, one in mixed -- \
         ufcs_call_only's and mixed's own genuine call must be excluded, and dot_call_only \
         contributes nothing at all"
    );
}

/// Permanent fixture coverage for the shared macro-recursion and parenthesized-callee recognition
/// [`count_method_call_occurrences_in_file`], [`find_enclosing_fn_names_for_method_call`], and
/// [`callee_path`]/[`try_parse_macro_as_expr_list`] all now share (Phase R Slice 6 sub-slice 6f,
/// holistic review round 4 finding 1 -- explicitly requested as permanent coverage): a call
/// embedded inside `assert!` (the exact real-world shape found in both `phase5_gate.rs` files), a
/// parenthesized UFCS callee, and enclosing-function attribution through a macro-embedded call.
#[test]
fn shared_call_walker_detects_macro_embedded_and_parenthesized_calls() {
    let (path, _guard) = write_fixture_file(
        "shared-call-walker-macro-and-paren",
        r#"
            struct FaultPlan;
            impl FaultPlan {
                fn arm_next_commit_failure(&self) {}
            }
            fn macro_embedded_call(plan: &FaultPlan) {
                assert!(some_condition(plan), "message {}", 1);
            }
            fn some_condition(plan: &FaultPlan) -> bool {
                plan.arm_next_commit_failure();
                true
            }
            fn parenthesized_callee(plan: &FaultPlan) {
                (FaultPlan::arm_next_commit_failure)(plan);
            }
            fn direct_macro_embedded_ufcs(plan: &FaultPlan) {
                assert!(
                    { FaultPlan::arm_next_commit_failure(plan); true },
                    "message"
                );
            }
        "#,
    );
    // `some_condition` is a plain, non-macro-embedded call, so this is not itself a macro-recursion
    // case, but establishes the baseline: 1 dot-call inside `some_condition`, 1 parenthesized UFCS
    // call inside `parenthesized_callee`, and 1 macro-embedded UFCS call directly inside
    // `direct_macro_embedded_ufcs`'s own `assert!`.
    assert_eq!(
        count_method_call_occurrences_in_file(&path, "arm_next_commit_failure"),
        3,
        "expected 1 (some_condition's dot-call) + 1 (parenthesized_callee's parenthesized UFCS \
         call) + 1 (direct_macro_embedded_ufcs's macro-embedded UFCS call, recursed into via \
         `assert!`'s own comma-separated expression-list arguments)"
    );

    let scope = find_enclosing_fn_names_for_method_call(&path, "arm_next_commit_failure");
    assert!(
        scope.contains("direct_macro_embedded_ufcs"),
        "a macro-embedded call must be attributed to its own enclosing function even though the \
         call itself sits inside `assert!`'s own tokens, not directly inside the function body; \
         found: {scope:?}"
    );
    assert!(
        scope.contains("parenthesized_callee"),
        "a parenthesized UFCS callee must be recognized as a real call; found: {scope:?}"
    );
}

/// Permanent fixture coverage for [`file_mentions_ident_in_any_macro`] (Phase R Slice 6 sub-slice
/// 6f, holistic review round 4 finding 2 -- explicitly requested as permanent coverage): a
/// macro-hidden mention of an identifier is detected (a `matches!`-shaped macro, deliberately
/// unparseable as a comma-separated expression list, so this also proves the check works
/// independently of [`try_parse_macro_as_expr_list`]'s own success), and a mention inside a string
/// literal is correctly ignored.
#[test]
fn file_mentions_ident_in_any_macro_detects_macro_hidden_and_ignores_string_literals() {
    let (path, _guard) = write_fixture_file(
        "macro-hidden-ident-mention",
        r#"
            fn hidden_in_matches(x: i32) -> bool {
                matches!(x, _ if create_with_backend_for_test_marker())
            }
            fn create_with_backend_for_test_marker() -> bool {
                true
            }
            fn only_in_string_literal_inside_a_macro() {
                println!("create_with_backend_for_test");
            }
            fn clean() {}
        "#,
    );
    assert!(file_mentions_ident_in_any_macro(
        &path,
        "create_with_backend_for_test_marker"
    ));
    assert!(
        !file_mentions_ident_in_any_macro(&path, "create_with_backend_for_test"),
        "a mention that only ever occurs inside a string literal, even inside a real macro \
         invocation (`println!(\"create_with_backend_for_test\")`), must not be flagged"
    );
    assert!(!file_mentions_ident_in_any_macro(
        &path,
        "definitely_not_present_anywhere"
    ));
}

/// Permanent fixture coverage for [`audit_diagnostic_scope_redb_use`]'s own `visit_item_extern_crate`
/// override (Phase R Slice 6 sub-slice 6f, holistic review round 4 finding 3 -- explicitly
/// requested as permanent coverage): a direct `extern crate redb;`, a renamed
/// `extern crate redb as raw;`, both inside the exempted function's own scope, and an unrelated
/// clean function that must remain unaffected.
#[test]
fn audit_diagnostic_scope_redb_use_flags_extern_crate_inside_exempted_scope() {
    let (path, _guard) = write_fixture_file(
        "audit-diagnostic-extern-crate",
        r#"
            fn direct_extern_crate() {
                extern crate redb;
            }
            fn renamed_extern_crate() {
                extern crate redb as raw;
            }
            fn clean() {}
        "#,
    );
    let redb_derived: std::collections::HashSet<String> = std::collections::HashSet::new();

    for name in ["direct_extern_crate", "renamed_extern_crate"] {
        let counts = audit_diagnostic_scope_redb_use(&path, name, "redb", &redb_derived);
        assert!(
            !counts.violations.is_empty(),
            "`{name}` must be flagged as containing an extern crate declaration; found: {counts:?}"
        );
    }

    let clean = audit_diagnostic_scope_redb_use(&path, "clean", "redb", &redb_derived);
    assert!(
        clean.violations.is_empty(),
        "an unrelated function must not be flagged; found: {clean:?}"
    );
}

/// Permanent fixture coverage for [`count_call_expressions_in_file`]'s own shared-mechanism
/// upgrade (Phase R Slice 6 sub-slice 6f, holistic review round 5 finding 1 -- explicitly
/// requested as permanent coverage): a direct associated-function call, a parenthesized callee,
/// and an `assert!`-embedded call are all counted correctly.
#[test]
fn count_call_expressions_in_file_detects_direct_parenthesized_and_macro_embedded_calls() {
    let (path, _guard) = write_fixture_file(
        "count-call-expressions-macro-and-paren",
        r#"
            struct Database;
            impl Database {
                fn create_with_fault_plan_for_test() -> Self { Database }
            }
            fn direct_call() {
                let _ = Database::create_with_fault_plan_for_test();
            }
            fn parenthesized_call() {
                let _ = (Database::create_with_fault_plan_for_test)();
            }
            fn assert_embedded_call(x: bool) {
                assert!(x || { Database::create_with_fault_plan_for_test(); true });
            }
        "#,
    );
    assert_eq!(
        count_call_expressions_in_file(&path, "create_with_fault_plan_for_test"),
        3,
        "expected direct + parenthesized + assert-embedded = 3"
    );
}

/// Permanent fixture coverage for [`count_call_expressions_in_file`]'s own fail-closed behavior
/// (Phase R Slice 6 sub-slice 6f, holistic review round 5 finding 1 -- explicitly requested as
/// permanent coverage): a `matches!`-shaped macro (whose second argument is a pattern, not a valid
/// `Expr`, so it never parses as a comma-separated expression list) that mentions the target name
/// must panic rather than silently produce a count of zero.
#[test]
#[should_panic(expected = "do not parse as a comma-separated expression list")]
fn count_call_expressions_in_file_fails_closed_on_an_unparseable_macro_mention() {
    let (path, _guard) = write_fixture_file(
        "count-call-expressions-matches-fail-closed",
        r#"
            struct Database;
            fn hidden_in_matches(x: i32) -> bool {
                matches!(x, _ if create_with_fault_plan_for_test_marker())
            }
            fn create_with_fault_plan_for_test_marker() -> bool { true }
        "#,
    );
    let _ = count_call_expressions_in_file(&path, "create_with_fault_plan_for_test_marker");
}
