//! Phase 6 Slice 7, sub-slice 7b: the real-server same-lineage CLI parity acceptance target.
//!
//! This target holds the sub-slice's exact three-test acceptance partition
//! (`embedded_remote_parity`, `embedded_remote_json_parity`, `embedded_remote_ndjson_parity`), pinned
//! as a complete and unique name set by
//! `the_three_named_format_pair_tests_are_the_complete_and_only_embedded_remote_set` -- which proves
//! only that source-text fact. Each test's own `consumed_bytes.starts_with(..._SCRIPT.as_bytes())`
//! assertion proves only that the outcome it captured came from that format's script, not that no
//! additional, differently-formatted leg also ran with its outcome discarded -- that absence is
//! visible only by inspection (each test calls `embedded_leg`/`connect_leg` exactly once each). It is
//! also the binary
//! `binary_id(grax-server::phase6_gate)` matched into `.config/nextest.toml`'s `cpu-heavy` override.
//!
//! Sub-slice 7b (Stories 1-13, passes P1-P8) is complete as of this file's current state: the
//! composition boundary and bind-failure policy (P1), the dedicated current-thread server owner (P2),
//! the closed-lineage seed fixture and its D7 teardown (P3), the canonical parity relation plus the
//! production HTTP connect leg (P4), the named table same-lineage pair (P5), the complete
//! query-reachable matrix (P6), the grammar-residue recomposition plus the NDJSON pair (P7), and the
//! JSON pair, nextest placement, and closing negative-scope audit (P8).
//!
//! Maintained as a status record, updated as each pass lands, rather than written once and left to go
//! stale -- an earlier version enumerated future stories once and was already wrong by the next pass.
//!
//! The direction of the dependency edge this target relies on is deliberate and constrained: the
//! SERVER's test target consumes the CLI, never the reverse. See `Cargo.toml`'s own
//! `grax-cli.workspace = true` comment for why it must stay dev-only.
#![forbid(unsafe_code)]

use std::net::SocketAddr;

use grax_server::{bind_listener, HttpConfig, ListenerError};
use grax_storage::{copy_database, Catalog as _};
use grax_testkit::{
    OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryConstructionError,
    TemporaryDatabaseTarget,
};
use tokio::net::TcpListener;

// =================================================================================================
// Story 1 (AC7b-12): the server -> CLI test composition boundary.
// =================================================================================================

/// The declared-intent half of AC7b-12: `grax-cli` is a **dev**-dependency of `grax-server`, not a
/// normal one.
///
/// The resolved-graph half is owned by `cargo run -p xtask -- gate 6`'s feature-policy stage, which
/// independently proves the CLI denylist is clean, `grax-wire` is still a leaf, the normal-edge graph
/// is still one-way, tonic's features are still exactly `{codegen, server}`, and no `rt-multi-thread`
/// is present. This test deliberately does not duplicate any of that. It pins the one thing the
/// resolved-graph check cannot express clearly: that the edge is *declared* dev-only. Moving it to
/// `[dependencies]` would be a same-layer normal edge (`feature_policy.rs`'s `LAYER_ORDER` places
/// both crates at the same index, where same-layer edges fail closed), and the gate would reject it —
/// but with a layer-violation message rather than one naming this decision. Failing here first is
/// clearer.
///
/// A hand-rolled scan rather than a TOML parser: pulling in `toml` would itself add a crate edge,
/// which is the very thing this criterion constrains.
///
/// **Round-1 review finding.** An earlier version of this test split the manifest into two byte spans
/// (`[dependencies]`..`[dev-dependencies]`, and `[dev-dependencies]`..EOF) and asked whether each
/// merely `contains("grax-cli")`. That was fail-*open* in a way I confirmed by probing: appending
///
/// ```toml
/// [target.'cfg(unix)'.dependencies]
/// grax-cli.workspace = true
/// ```
///
/// creates a genuine same-layer **normal** edge, yet the old test PASSED, because the dev span ran to
/// EOF and swallowed that later table. (The feature-policy gate did catch it — "reverse/upward normal
/// edge: `grax-server` (layer 6) depends on `grax-cli` (layer 6)" — so the invariant itself held; the
/// defect was this test's own claim.) Substring matching was also satisfied by *comment* text naming
/// the crate rather than by any real assignment.
///
/// It now walks assignments with their enclosing table via [`manifest_assignments`], which strips
/// comments and bounds every section at the next header, and requires **every** `grax-cli` assignment —
/// in any dependency table, including target-specific ones anywhere in the file — to be a dev one.
#[test]
fn the_new_crate_edge_is_dev_only_in_the_manifest() {
    let manifest = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"),
    )
    .expect("grax-server's own Cargo.toml must be readable");

    // Fail-closed backstop, before the kind check: no uncommented mention of the crate may exist that
    // this scanner did not recognize as a `grax-cli`-keyed assignment. This is what makes the check
    // robust against spellings the scanner does not model — a `package = "grax-cli"` rename most
    // importantly — rather than requiring it to enumerate every possible TOML form correctly.
    let unexplained = unexplained_grax_cli_lines(&manifest);
    assert!(
        unexplained.is_empty(),
        "unsupported manifest spelling; examine dependency kind by hand. These lines mention \
         grax-cli outside a comment but were not recognized as a `grax-cli`-keyed assignment, so \
         this test cannot classify them (a renamed dependency such as \
         `alias = {{ package = \"grax-cli\" }}` is a real crate edge and must not slip through): {:#?}",
        unexplained
    );

    let grax_cli: Vec<_> = manifest_assignments(&manifest)
        .into_iter()
        .filter(|a| a.name == "grax-cli")
        .collect();

    assert!(
        !grax_cli.is_empty(),
        "grax-cli must be declared as a dependency of grax-server; the phase6_gate acceptance target \
         consumes 7a's public CLI application seam. Found no `grax-cli` assignment in any dependency \
         table (a comment naming the crate does not count)"
    );

    for assignment in &grax_cli {
        let kind = dependency_table_kind(&assignment.section).unwrap_or_else(|| {
            panic!(
                "grax-cli is assigned in `[{}]`, which is not a dependency table at all; this test \
                 cannot classify it, so the manifest must be re-examined by hand",
                assignment.section
            )
        });
        assert_eq!(
            kind,
            DependencyKind::Dev,
            "grax-cli must be a DEV dependency of grax-server, but `[{}]` is a {kind} dependency \
             table. feature_policy.rs's LAYER_ORDER places both crates in the same layer, where \
             same-layer edges fail closed in either direction; the reverse sibling edge is legal only \
             because dev edges are excluded from the one-way normal-graph check",
            assignment.section
        );
    }
}

/// One `name = value` assignment, with the `[table]` header it appeared under.
#[derive(Debug, PartialEq, Eq)]
struct ManifestAssignment {
    section: String,
    name: String,
}

/// Which kind of dependency table a section header denotes, by its final dotted segment — so
/// `dependencies`, `build-dependencies`, `dev-dependencies`, and every
/// `target.'cfg(..)'.<kind>` form all classify correctly. `None` for a non-dependency table
/// (`[package]`, `[[bench]]`, ...).
fn dependency_table_kind(section: &str) -> Option<DependencyKind> {
    match section.rsplit('.').next()? {
        "dependencies" => Some(DependencyKind::Normal),
        "build-dependencies" => Some(DependencyKind::Build),
        "dev-dependencies" => Some(DependencyKind::Dev),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DependencyKind {
    Normal,
    Build,
    Dev,
}

impl std::fmt::Display for DependencyKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            DependencyKind::Normal => "normal",
            DependencyKind::Build => "build",
            DependencyKind::Dev => "dev",
        })
    }
}

/// Every `name = value` assignment in `manifest`, paired with its enclosing table.
///
/// - **Comments are stripped** (string-aware), so prose naming a crate can never look like a
///   dependency on it.
/// - **Every table is bounded by the next header**, so a table declared after `[dev-dependencies]` is
///   never absorbed into it.
/// - **Indentation is irrelevant.** TOML permits leading whitespace on an assignment, so requiring
///   column 0 would skip a validly-indented one.
/// - **Keys are unquoted** via [`first_key_segment`], so `"grax-cli".workspace` and
///   `'grax-cli'.workspace` are recognized as naming `grax-cli`, not `"grax-cli"`.
///
/// **Round-2 review finding — why indentation is no longer a filter.** An earlier version counted only
/// column-0 lines, documented as failing loudly if a real dependency were ever indented. That reasoning
/// held only for a *lone* assignment. With two, it was fail-**open**: a visible `[dev-dependencies]`
/// entry satisfied the "declared somewhere" assertion while an indented
/// `[target.'cfg(windows)'.dependencies]` entry was silently skipped — and on a non-Windows host the
/// resolved-graph gate need not surface that inactive target edge either, so the combined evidence
/// could miss a declared normal edge entirely. Quoted keys were a second miss.
///
/// Accepting indented lines means a continuation line inside a hypothetical multi-line inline table
/// could register as an assignment. That direction is safe: it can only *add* a spurious entry, which
/// surfaces as a loud classification failure, never hide a real one.
fn manifest_assignments(manifest: &str) -> Vec<ManifestAssignment> {
    let mut section = String::new();
    let mut out = Vec::new();

    for raw in manifest.lines() {
        let line = strip_trailing_comment(raw).trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            section = line
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_string();
            continue;
        }
        if let Some((lhs, _)) = line.split_once('=') {
            if let Some(name) = first_key_segment(lhs.trim()) {
                out.push(ManifestAssignment {
                    section: section.clone(),
                    name,
                });
            }
        }
    }
    out
}

/// Every line that mentions `grax-cli` outside a comment yet was **not** recognized by
/// [`manifest_assignments`] as a `grax-cli`-keyed assignment.
///
/// **Round-3 review finding, and the reason this exists at all.** Keying on the assignment name misses
/// a *renamed* dependency: `cli_alias = { package = "grax-cli", path = "../grax-cli" }` records the key
/// `cli_alias`, so a `grax-cli`-name filter never sees it — while it is a completely real crate edge.
/// Chasing spellings one at a time is the wrong shape of fix (sub-slice 7a spent four review rounds
/// learning that on a different scanner), so this inverts the burden instead: any occurrence the
/// scanner cannot account for fails the test and demands a human look. Enumerating every valid TOML
/// form correctly is then no longer required for soundness — only for convenience.
/// **Round-4 review finding — why an escape is itself disqualifying.** A TOML basic string may encode
/// the name without the source ever containing the literal substring: `"grax-cli"` decodes to
/// `grax-cli`, defeating both this audit and the key comparison. Rather than write a TOML escape
/// decoder, any backslash in uncommented manifest text is reported here as unsupported. That keeps the
/// inverted burden intact (an unmodelled spelling fails rather than passes) at the cost of rejecting
/// escapes this manifest does not currently use — verified: it contains no backslash at all. If a
/// future edit legitimately needs one, this fires and the decision gets made deliberately.
fn unexplained_grax_cli_lines(manifest: &str) -> Vec<String> {
    manifest
        .lines()
        .filter_map(|raw| {
            let line = strip_trailing_comment(raw).trim();

            if line.contains('\\') {
                return Some(line.to_string());
            }
            if !line.contains("grax-cli") {
                return None;
            }
            // Recognized iff it parses as an assignment whose own key names the crate.
            let recognized = line
                .split_once('=')
                .and_then(|(lhs, _)| first_key_segment(lhs.trim()))
                .is_some_and(|name| name == "grax-cli");
            (!recognized).then(|| line.to_string())
        })
        .collect()
}

/// The first dotted segment of a TOML key, with quoting removed — the crate name in
/// `grax-cli.workspace`, `"grax-cli".workspace`, and `'grax-cli'.workspace` alike.
fn first_key_segment(key: &str) -> Option<String> {
    let key = key.trim();
    let quote = key.chars().next()?;
    let raw = if quote == '"' || quote == '\'' {
        let rest = &key[quote.len_utf8()..];
        &rest[..rest.find(quote)?]
    } else {
        &key[..key.find('.').unwrap_or(key.len())]
    };
    let name = raw.trim();
    (!name.is_empty()).then(|| name.to_string())
}

/// `line` up to its first `#` that is outside a string. Handles TOML basic strings (`"..."`, with
/// backslash escapes) and literal strings (`'...'`, which have no escapes) so neither a `#` inside a
/// value nor the single quotes in a `[target.'cfg(..)'.dependencies]` header is misread.
fn strip_trailing_comment(line: &str) -> &str {
    let (mut in_basic, mut in_literal, mut escaped) = (false, false, false);
    for (i, ch) in line.char_indices() {
        if in_basic {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_basic = false;
            }
            continue;
        }
        if in_literal {
            if ch == '\'' {
                in_literal = false;
            }
            continue;
        }
        match ch {
            '"' => in_basic = true,
            '\'' => in_literal = true,
            '#' => return &line[..i],
            _ => {}
        }
    }
    line
}

/// [`manifest_assignments`] must not be fooled by any shape that made an earlier version of
/// `the_new_crate_edge_is_dev_only_in_the_manifest` fail open. Run against a fixture rather than the
/// real manifest, so it proves the scanner itself rather than today's file contents.
///
/// Every case here is one a review round actually found: prose mentions and EOF-swallowed tables
/// (round 1); indented and quoted-key assignments (round 2). The fixture deliberately pairs a *visible*
/// dev edge with hidden normal edges, because that combination is what made the indentation filter
/// fail open — the visible one satisfied "declared somewhere" while the hidden one escaped.
#[test]
fn the_manifest_scanner_sees_every_declared_edge_however_it_is_written() {
    let fixture = "\
[package]
name = \"probe\"

[dependencies]
# grax-cli is mentioned here in prose only, and must NOT register as a dependency.
serde = \"1\"

[dev-dependencies]
grax-cli.workspace = true

[target.'cfg(unix)'.dependencies]
grax-cli.workspace = true

[target.'cfg(windows)'.dependencies]
    grax-cli.workspace = true

[target.'cfg(target_os = \"macos\")'.build-dependencies]
\"grax-cli\".workspace = true
";

    let found = manifest_assignments(fixture);

    assert_eq!(
        found
            .iter()
            .filter(|a| a.name == "grax-cli" && a.section == "dependencies")
            .count(),
        0,
        "a commented mention must never register as a dependency assignment"
    );

    let kinds: Vec<_> = found
        .iter()
        .filter(|a| a.name == "grax-cli")
        .map(|a| dependency_table_kind(&a.section).expect("all are dependency tables"))
        .collect();
    assert_eq!(
        kinds,
        vec![
            DependencyKind::Dev,
            // Bounded at the next header, not swallowed by the dev table running to EOF.
            DependencyKind::Normal,
            // Indented: still seen. This is the round-2 fail-open case.
            DependencyKind::Normal,
            // Quoted key, and a cfg predicate containing a `.`-free but quoted string with an `=`.
            DependencyKind::Build,
        ],
        "every declared grax-cli edge must be seen and classified, regardless of indentation, key \
         quoting, or position after [dev-dependencies]"
    );

    assert_eq!(
        first_key_segment("\"grax-cli\".workspace"),
        Some("grax-cli".to_string()),
        "a basic-quoted key segment is unquoted"
    );
    assert_eq!(
        first_key_segment("'grax-cli'.workspace"),
        Some("grax-cli".to_string()),
        "a literal-quoted key segment is unquoted"
    );
    assert_eq!(
        strip_trailing_comment("url = \"http://x/#frag\" # real comment"),
        "url = \"http://x/#frag\" ",
        "a `#` inside a basic string is not a comment start"
    );
    assert_eq!(
        strip_trailing_comment("path = 'C:\\x#y' # real comment"),
        "path = 'C:\\x#y' ",
        "a `#` inside a literal string is not a comment start"
    );

    // Nothing in the fixture above is an unrecognized spelling.
    assert!(
        unexplained_grax_cli_lines(fixture).is_empty(),
        "every grax-cli mention in the fixture is a recognized keyed assignment"
    );
}

/// The fail-closed backstop catches a **renamed** dependency, which no name-keyed filter can see.
///
/// `cli_alias = { package = "grax-cli", .. }` is a genuine `grax-cli` crate edge recorded under a
/// different key. Placed in an *inactive* target table on purpose: that is the case where the
/// resolved-graph gate is least likely to surface it on this host, so the manifest audit is the only
/// thing standing between it and a silent pass.
#[test]
fn the_backstop_catches_a_renamed_grax_cli_dependency() {
    let fixture = "\
[dev-dependencies]
grax-cli.workspace = true

[target.'cfg(windows)'.dependencies]
cli_alias = { package = \"grax-cli\", path = \"../grax-cli\" }
";

    // The name-keyed view sees only the legitimate dev entry — which is precisely the blind spot.
    let keyed: Vec<_> = manifest_assignments(fixture)
        .into_iter()
        .filter(|a| a.name == "grax-cli")
        .collect();
    assert_eq!(
        keyed.len(),
        1,
        "the name-keyed view cannot see a renamed dependency; that is why the backstop exists"
    );

    let unexplained = unexplained_grax_cli_lines(fixture);
    assert_eq!(
        unexplained.len(),
        1,
        "the renamed dependency must be reported as an unsupported spelling, got: {unexplained:#?}"
    );
    assert!(
        unexplained[0].contains("cli_alias"),
        "the report must name the offending line, got: {:?}",
        unexplained[0]
    );
}

/// The backstop also catches a key whose name is hidden behind a TOML escape.
///
/// `"\u0067rax-cli"` decodes to `grax-cli`, so a literal-substring audit and a quote-stripping key
/// parser both miss it while cargo sees a real edge. Rather than decode escapes, any backslash in
/// uncommented text is reported as unsupported — the inverted burden again, and the reason this passes
/// without the scanner understanding `\u` at all.
#[test]
fn the_backstop_catches_an_escape_hidden_grax_cli_key() {
    let fixture = "\
[dev-dependencies]
grax-cli.workspace = true

[target.'cfg(windows)'.dependencies]
\"\\u0067rax-cli\".workspace = true
";

    // Neither literal-substring matching nor the name-keyed view can see the escaped key.
    assert!(
        !fixture.lines().nth(4).unwrap().contains("grax-cli"),
        "the escaped key deliberately does not contain the literal substring"
    );

    let unexplained = unexplained_grax_cli_lines(fixture);
    assert_eq!(
        unexplained.len(),
        1,
        "the escaped key must be reported as an unsupported spelling, got: {unexplained:#?}"
    );
    assert!(
        unexplained[0].contains("\\u0067"),
        "the report must name the offending line, got: {:?}",
        unexplained[0]
    );
}

/// The *consuming* half of AC7b-12: the dev edge is real and usable, not a declaration nobody
/// exercises.
///
/// **Round-1 review correction.** An earlier version of this comment claimed clippy's `-D warnings`
/// would reject an unconsumed dev-dependency. That is false: cargo/clippy do not warn on unused
/// *manifest* dependencies under this workspace's lint configuration (`unused_crate_dependencies` is
/// allow-by-default and not enabled here). The real reasons this assertion exists are that the approved
/// division requires Story 1's commit to land a consuming assertion, and that `-D warnings` genuinely
/// does reject unused *items* — the private helpers and imports this target introduces.
///
/// Consumes 7a's public seam three ways, without opening a database or executing a statement (real
/// execution belongs to Stories 3/6; pulling it forward would give this dependency-policy story a
/// second reason to change):
///
/// 1. **Functionally** — `parse_args` on a real argv vector.
/// 2. **By implementation** — [`RecordingOutput`] and [`ProjectionRecorder`] implement `OutputSink`
///    and `ObservationSink` from outside the crate, proving both traits are externally implementable.
///    P1 used a throwaway `CountingSink` here and recorded that Story 5 would replace it with the real
///    canonical-projection recorder; Pass P4 discharged that.
/// 3. **By typed binding** — the two controlled entries are bound to explicitly-typed `fn` pointers,
///    proving their exact public signatures at compile time without invoking them. This is the idiom
///    7a's own `controlled_entries_carry_no_terminal_capability_in_their_own_signatures` established
///    (`crates/grax-cli/tests/application_entry.rs`).
///
/// `execute_terminal`, `TerminalAdapter`, and `LineEvent` are deliberately never referenced: 7b is
/// confined to the controlled, non-terminal entries and must never reach the terminal reader or the
/// process-global SIGINT handler.
#[test]
fn the_public_7a_application_seam_is_reachable_from_this_target() {
    // (1) Functional use of the real argument parser.
    let parsed = grax_cli::parse_args(
        ["connect", "http://127.0.0.1:9999", "-c", "RETURN 1;"]
            .into_iter()
            .map(std::ffi::OsString::from),
    );
    match parsed {
        grax_cli::ParsedArgs::Ready { target, command } => {
            assert!(
                matches!(target, grax_cli::TargetSpec::Connect(url) if url == "http://127.0.0.1:9999"),
                "parse_args must classify a `connect <url>` argv as TargetSpec::Connect"
            );
            assert_eq!(command.as_deref(), Some("RETURN 1;"));
        }
        _ => panic!("expected ParsedArgs::Ready for a well-formed `connect ... -c ...` argv"),
    }

    // (2) Both public sink traits are implementable from outside grax-cli, and the tap accepts one.
    // `OutputSink` is imported inside this function rather than at module scope so the import lands
    // exactly where the trait method is called.
    //
    // Round-1 review finding 6: this comment used to promise that "later passes replace this probe
    // with real execution". Pass P4 added real execution in `connect_leg` and did NOT replace this
    // probe — the two prove different things, and this one is still wanted. The probe stands on its
    // own: it pins the seam's compile-time shape without opening a database. No later story owns
    // replacing it, so the promise is discharged here rather than left dangling.
    use grax_cli::OutputSink as _;

    let mut out = RecordingOutput::default();
    out.write_line_out("probe")
        .expect("recording sink cannot fail");
    assert_eq!(out.out, "probe\n");
    let _tap = grax_cli::ObservationTap::new(ProjectionRecorder::default());

    // (3) The two controlled entries have exactly these public signatures. Never called here.
    let _execute_piped: fn(
        grax_cli::TargetSpec,
        &mut dyn std::io::BufRead,
        &mut dyn grax_cli::OutputSink,
        &grax_cli::ObservationTap,
    ) -> std::process::ExitCode = grax_cli::execute_piped;
    let _execute_command: fn(
        grax_cli::TargetSpec,
        &str,
        &mut dyn grax_cli::OutputSink,
        &grax_cli::ObservationTap,
    ) -> std::process::ExitCode = grax_cli::execute_command;
}

/// An in-memory [`grax_cli::OutputSink`] — never touches real stdio.
#[derive(Default)]
struct RecordingOutput {
    out: String,
    err: String,
    /// Each `write_line_out` call, recorded as its own entry.
    ///
    /// Added for Pass P7, Story 10: `application.rs` has five `write_rendered_table` call sites, but
    /// only two apply to an ordinary query statement -- the idle auto-commit path
    /// (`application.rs:1882`) and the active-transaction path (`application.rs:2256`) -- and those
    /// two are mutually exclusive per statement (a statement is dispatched idle or inside an active
    /// transaction, never both). The remaining three sites serve the `:schema`/`:indexes`/
    /// `:index-job` meta-commands, none of which this pass's scripts issue. So for every statement
    /// this harness actually sends, `write_line_out` is still called exactly once, giving
    /// per-statement output blocks as a property of what actually happened, rather than one requiring
    /// the caller to re-derive statement boundaries from the concatenated `out` string by counting
    /// newlines. `out` is kept unchanged for the two existing call sites that only ever read it.
    out_lines: Vec<String>,
}

impl grax_cli::OutputSink for RecordingOutput {
    fn write_line_out(&mut self, text: &str) -> std::io::Result<()> {
        self.out.push_str(text);
        self.out.push('\n');
        self.out_lines.push(text.to_string());
        Ok(())
    }
    fn write_line_err(&mut self, text: &str) {
        self.err.push_str(text);
        self.err.push('\n');
    }
    fn write_err_raw(&mut self, text: &str) {
        self.err.push_str(text);
    }
}

// =================================================================================================
// Story 2 (AC7b-9): a loopback bind denial hard-fails; it is never an environmental skip.
// =================================================================================================

/// Bind a loopback listener for a Phase 6 acceptance row. **Every** bind failure is fatal.
///
/// Fail-closed binding is the point of this helper, and it is carried by the **return type**, not by
/// convention: a helper that returns `Option<..>` has a `None` that *is* the skip channel (the retired
/// `bind_or_skip` in `phase5_gate.rs` did). This returns the pair unconditionally, so "skipped" is not
/// expressible and a caller cannot mistake a denial for absence.
///
/// A type-level guarantee is deliberately preferred here over a source-text scan asserting the absence
/// of a skip branch. Sub-slice 7a spent four review rounds hardening exactly that kind of text
/// scanner; where a type can carry the invariant instead, it should.
///
/// **Round-1 review finding, recorded so the claim is not overstated.** The absent `Option` removes the
/// ordinary skip *channel*; it does not by itself prove a `PermissionDenied` becomes a test failure.
/// That conversion lives in [`require_phase6_bind`], which is where it is directly tested.
///
/// Phase 5's rows once skipped on a denied bind and now fail closed as well (`bind_http_required`,
/// `bind_grpc_required`). For Phase 6 an unavailable real remote surface cannot satisfy the named
/// acceptance row, so a denied bind must fail the row rather than quietly pass it.
async fn phase6_bind(cfg: &HttpConfig, test: &str) -> (TcpListener, SocketAddr) {
    require_phase6_bind(bind_listener(cfg).await, test)
}

/// The actual result decision: an `Ok` value passes through, and **every** `Err` fails the acceptance
/// row by panicking with the fatal marker.
///
/// Synchronous and generic over the success type specifically so the decision can be driven with a
/// synthetic `Err` in a test — a real `PermissionDenied` cannot be provoked portably and
/// deterministically from a socket operation, so the conversion is proven here at the decision point
/// and the wrapper's control flow is proven separately through a real configuration rejection.
fn require_phase6_bind<T>(result: Result<T, ListenerError>, test: &str) -> T {
    match result {
        Ok(value) => value,
        Err(err) => panic!("{}", bind_failure_message(test, &err)),
    }
}

/// The Phase 6 bind-failure decision point, separated from [`phase6_bind`] so the classification is
/// testable without provoking a real denied bind (`PermissionDenied` cannot be produced
/// deterministically in a test).
///
/// Exhaustive over [`ListenerError`] with no wildcard arm, so a future variant must be classified
/// deliberately rather than defaulting into some existing bucket. **Every** variant is fatal; there is
/// no branch that yields a skip.
fn bind_failure_message(test: &str, err: &ListenerError) -> String {
    let detail = match err {
        ListenerError::InvalidConfiguration => {
            format!("the listener configuration was rejected before any socket syscall ({err})")
        }
        ListenerError::Io(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
            format!("the environment denied the loopback bind ({e})")
        }
        ListenerError::Io(e) => format!("the bind syscall failed ({e})"),
    };
    format!(
        "{test}: HARD ACCEPTANCE FAILURE -- {detail}. A Phase 6 parity row requires a real remote \
         surface, so a bind failure fails the row and is never downgraded to an environmental skip \
         (the same rule phase5_gate.rs's listener rows now follow)."
    )
}

/// The positive path, and [`phase6_bind`]'s first real consumer: the loopback default binds and
/// yields an OS-assigned port.
///
/// **If the environment denies loopback binds this test fails rather than skipping.** That is not an
/// oversight — it is AC7b-9 itself.
#[tokio::test]
async fn phase6_bind_succeeds_on_the_loopback_default() {
    let cfg = HttpConfig::default();
    assert!(
        cfg.bind_addr.ip().is_loopback(),
        "the default bind is loopback"
    );
    assert_eq!(
        cfg.bind_addr.port(),
        0,
        "the default requests an OS-assigned port"
    );

    let (listener, addr) = phase6_bind(&cfg, "phase6_bind_succeeds_on_the_loopback_default").await;
    assert!(
        addr.ip().is_loopback(),
        "the bound address must be loopback, got {addr}"
    );
    assert_ne!(addr.port(), 0, "the OS must have assigned a concrete port");
    drop(listener);
}

/// Every [`ListenerError`] variant — including the exact `Io(PermissionDenied)` that
/// the retired `phase5_gate.rs` `bind_or_skip` converted into a skip — is turned into a **test failure** by the
/// real decision helper.
///
/// **Round-1 review finding.** An earlier version asserted only on the string
/// [`bind_failure_message`] returns, which proved the wording but not the conversion. This drives the
/// synthetic errors through [`require_phase6_bind`] itself and requires each to panic, so what is
/// verified is the behavior AC7b-9 names, not the text.
#[test]
fn every_bind_error_becomes_a_test_failure_through_the_real_decision_helper() {
    /// A labelled error constructor. Errors are built per-iteration rather than stored, because
    /// neither `io::Error` nor `ListenerError` is `Clone`.
    type ErrorCase = (&'static str, fn() -> ListenerError);

    let test = "some_acceptance_row";
    let cases: [ErrorCase; 3] = [
        ("InvalidConfiguration", || {
            ListenerError::InvalidConfiguration
        }),
        ("Io(PermissionDenied)", || {
            ListenerError::Io(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
        }),
        ("Io(AddrInUse)", || {
            ListenerError::Io(std::io::Error::from(std::io::ErrorKind::AddrInUse))
        }),
    ];

    for (label, make_err) in cases {
        // `require_phase6_bind::<()>` — the unit success type keeps the probe free of any real socket.
        let outcome = std::panic::catch_unwind(|| require_phase6_bind::<()>(Err(make_err()), test));

        let payload = outcome.expect_err(&format!(
            "{label} must fail the acceptance row, but require_phase6_bind returned normally"
        ));
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or("<non-string panic payload>");

        assert!(
            message.contains("HARD ACCEPTANCE FAILURE"),
            "{label} must fail with the fatal marker, got: {message}"
        );
        assert!(
            message.contains(test),
            "{label}'s failure must name the acceptance row, got: {message}"
        );
        assert!(
            !message.contains("SKIP:"),
            "{label} must never be emitted as a skip directive, got: {message}"
        );
    }
}

/// The fatal path proven through [`phase6_bind`] itself, not merely through the classifier.
///
/// A non-loopback `bind_addr` without `allow_insecure_remote` is a **real, deterministic** production
/// rejection: `listener.rs`'s `resolve_bind_addr` returns `ListenerError::InvalidConfiguration` before
/// any socket syscall. That makes it the one bind failure a test can reliably provoke, so it is what
/// exercises the control flow here, while `every_bind_error_becomes_a_test_failure_through_the_real_decision_helper` covers
/// the `PermissionDenied` variant at the decision point.
#[tokio::test]
#[should_panic(expected = "HARD ACCEPTANCE FAILURE")]
async fn phase6_bind_panics_rather_than_skipping_on_a_rejected_configuration() {
    let cfg = HttpConfig {
        bind_addr: SocketAddr::from(([203, 0, 113, 1], 0)),
        allow_insecure_remote: false,
        ..HttpConfig::default()
    };
    let _ = phase6_bind(
        &cfg,
        "phase6_bind_panics_rather_than_skipping_on_a_rejected_configuration",
    )
    .await;
}

// =================================================================================================
// Story 3 (AC7b-10): the real server on a dedicated current-thread runtime thread.
// =================================================================================================

/// A real `grax-server` HTTP listener owned by a dedicated thread that constructs and continuously
/// drives its own current-thread Tokio runtime.
///
/// **Why this exists rather than reusing `phase5_gate.rs`'s `serve_http_serves_a_real_connection`.**
/// That test is the closest precedent and three of its techniques are forbidden for a Phase 6 row:
/// it probe-binds a throwaway socket to discover a port and hands the address to `serve_http` (which
/// rebinds internally — a race, and the address is not delivered *after* a successful bind); it polls
/// with a connect-retry loop until that internal bind lands; and it tears down with `task::abort()`.
/// The sub-slice spec requires the OS-assigned address to be delivered only after binding succeeds,
/// forbids sleeps/polling/fixed ports/test-local timeouts, and requires structural shutdown plus a
/// join.
///
/// **Why prebound `bind_listener` + `router` + `axum::serve` rather than `serve_http`.** `serve_http`
/// binds internally and exposes no address, so it cannot publish the OS-assigned port before
/// readiness. This composition needs no new crate edge: `axum` is a normal dependency of `grax-server`
/// and Cargo exposes a package's normal dependencies to its own integration tests (`phase5_gate.rs`
/// already uses `axum` directly), so AC7b-12 is untouched.
struct Phase6Server {
    addr: SocketAddr,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<Result<(), String>>>,
}

impl Phase6Server {
    /// Start the server on its own thread and return once the listener is **already bound**.
    ///
    /// The readiness channel is the entire synchronisation mechanism: it yields the OS-assigned
    /// address after a successful bind, or a startup error as a value. Because the socket is listening
    /// before this returns, no caller ever needs to retry a connect.
    fn start(db: grax::Database, test: &str) -> Phase6Server {
        Phase6Server::start_inner(db, HttpConfig::default(), test, ThreadProbe::None)
    }

    fn start_inner(
        db: grax::Database,
        cfg: HttpConfig,
        test: &str,
        probe: ThreadProbe,
    ) -> Phase6Server {
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<SocketAddr, String>>();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        let label = test.to_string();
        let max_response_bytes = cfg.max_response_bytes;
        let thread = std::thread::Builder::new()
            .name(format!("phase6-server-{test}"))
            .spawn(move || -> Result<(), String> {
                // Current-thread only. `enable_all` turns on the IO/time drivers the crate's existing
                // `net` (+ transitive `time`) capability already provides; it never enables
                // `rt-multi-thread`, which stays forbidden workspace-wide.
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| {
                        format!("{label}: building the current-thread runtime failed: {e}")
                    })?;

                // The service is constructed **after** the runtime, on this thread, so a
                // runtime-build failure returns above with nothing yet alive to tear down. Round-2
                // review finding: while it was built on the caller thread, every pre-serve exit
                // stranded it on a destructor fallback.
                let service = match grax_server::ExecutionService::start(
                    db,
                    grax_server::ServerConfig::default(),
                ) {
                    Ok(service) => service,
                    Err(err) => {
                        // Reported as a value on the readiness channel, exactly like a bind failure,
                        // so the caller fails with the cause instead of hanging.
                        let _ = ready_tx.send(Err(format!(
                            "{label}: starting the execution service failed: {err}"
                        )));
                        return Ok(());
                    }
                };

                // ---- Past this point the service EXISTS, so every exit runs the D7 shutdown. ----
                //
                // Round-2 review finding: an earlier version called `shutdown` only after
                // `axum::serve` returned, so seven paths skipped it — the pre-readiness probes, a bind
                // failure, a lost readiness receiver, and the post-readiness panic. `catch_unwind`
                // around the *synchronous* `block_on` collapses early returns and panics alike into a
                // single choke point, and the runtime is still alive afterwards, which is the only
                // place the async coordinator can run.
                let shutdown_label = label.clone();
                let serve_service = std::sync::Arc::clone(&service);
                let runtime_ref = &runtime;
                let body = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    // `block_on` for the runtime's whole life: this thread continuously drives it, so
                    // the listener is always being polled while the test thread runs synchronous work.
                    runtime_ref.block_on(async move {
                        if matches!(probe, ThreadProbe::PanicBeforeReadiness) {
                            std::panic::panic_any(UniquePreReadinessPayload);
                        }
                        if matches!(probe, ThreadProbe::ReturnErrorBeforeReadiness) {
                            return Err(format!("{label}: simulated runtime-build failure"));
                        }
                        if matches!(probe, ThreadProbe::ReturnOkBeforeReadiness) {
                            return Ok(());
                        }
                        let (listener, addr) = match bind_listener(&cfg).await {
                            Ok(pair) => pair,
                            Err(err) => {
                                // Surface startup failure as a value so the caller fails instead of hanging.
                                let _ = ready_tx.send(Err(bind_failure_message(&label, &err)));
                                if matches!(probe, ThreadProbe::PanicAfterSendingBindFailure) {
                                    std::panic::panic_any(UniquePreReadinessPayload);
                                }
                                return Ok(());
                            }
                        };
                        if ready_tx.send(Ok(addr)).is_err() {
                            // The caller vanished before readiness; nothing to serve.
                            return Ok(());
                        }

                        if matches!(probe, ThreadProbe::PanicAfterReadinessWithDropPanicPayload) {
                            std::panic::panic_any(PayloadThatPanicsOnDrop);
                        }
                        let app = grax_server::router(serve_service, max_response_bytes);
                        let serve_outcome = axum::serve(listener, app)
                            .with_graceful_shutdown(async move {
                                // Completes on an explicit signal OR on sender drop, so a caller that
                                // forgets to signal still terminates the accept loop.
                                let _ = shutdown_rx.await;
                            })
                            .await
                            .map_err(|e| format!("{label}: axum::serve returned an error: {e}"));

                        serve_outcome
                    })
                }));

                // Story 4 (AC7b-8): the ordered D7 shutdown coordinator, on the runtime that still
                // exists. `grax_server::shutdown` is async, so this thread is the only place it can
                // run — once it joins there is no runtime left. Reached from every outcome above:
                // clean serve, serve error, early return, and panic.
                let shutdown_outcome = runtime.block_on(async move {
                    match grax_server::shutdown(service).await {
                        Err(join_error) => Err(format!(
                            "{shutdown_label}: the shutdown coordinator task failed: {join_error}"
                        )),
                        Ok(report) if report.status() != grax_server::ShutdownStatus::Stopped => {
                            Err(format!(
                                "{shutdown_label}: service shutdown did not reach Stopped: \
                                 status={:?} failed_step={:?} barriers={:?}",
                                report.status(),
                                report.failed_step(),
                                report.barrier_steps()
                            ))
                        }
                        Ok(_) => Ok(()),
                    }
                });

                match body {
                    // The panic is the primary signal and its ORIGINAL payload must survive (tests
                    // assert on `UniquePreReadinessPayload`'s identity), so it is re-raised rather
                    // than folded into a message.
                    //
                    // Round-3 review finding: an earlier version *dropped* a co-occurring teardown
                    // failure here and the plan claimed no channel existed for it. One does, in this
                    // file — `report_during_unwind`, which `Drop` already uses for exactly this
                    // shape: it swallows write errors instead of panicking a second time, so it
                    // cannot cost the payload.
                    Err(payload) => {
                        if let Err(shutdown) = shutdown_outcome {
                            report_during_unwind(&mut std::io::stderr(), &shutdown);
                        }
                        std::panic::resume_unwind(payload)
                    }
                    // Serve error reported in preference to a shutdown error — it is the earlier and
                    // more likely root cause — but a shutdown failure is never dropped on these
                    // paths: it is appended so both are visible.
                    Ok(serve_outcome) => match (serve_outcome, shutdown_outcome) {
                        (Err(serve), Err(shutdown)) => {
                            Err(format!("{serve}; ADDITIONALLY {shutdown}"))
                        }
                        (Err(serve), Ok(())) => Err(serve),
                        (Ok(()), Err(shutdown)) => Err(shutdown),
                        (Ok(()), Ok(())) => Ok(()),
                    },
                }
            })
            .expect("spawn the dedicated phase6 server thread");

        // Every UNSUCCESSFUL startup path joins the thread before propagating.
        //
        // Round-1 review finding: an earlier version panicked straight out of this match, which
        // *detached* the thread (dropping a `JoinHandle` detaches it). The thread could then still own
        // the service and its database handle while the caller's temp-path guard was already unwinding
        // — exactly the fixture-release ordering the spec forbids. It also mislabelled a runtime-build
        // error as a panic, and discarded a real pre-readiness panic payload.
        let ready = ready_rx.recv();
        let addr = match ready {
            Ok(Ok(addr)) => addr,
            other => {
                let joined = thread.join();
                // Re-raise a genuine panic with its ORIGINAL payload rather than a summary string.
                let joined = match joined {
                    Ok(result) => result,
                    Err(payload) => std::panic::resume_unwind(payload),
                };
                let message = match (other, joined) {
                    // A bind or other pre-readiness failure reported as a value.
                    (Ok(Err(startup)), _) => startup,
                    // Readiness never arrived and the thread returned its own error (e.g. the runtime
                    // failed to build) — report that, not a fabricated "it panicked".
                    (Err(_), Err(thread_error)) => thread_error,
                    (Err(_), Ok(())) => format!(
                        "{test}: the server thread ended without publishing readiness and without \
                         reporting an error"
                    ),
                    // `Ok(Ok(_))` is the success arm handled above.
                    (Ok(Ok(_)), _) => unreachable!("the success case is matched above"),
                };
                panic!("{message}");
            }
        };

        Phase6Server {
            addr,
            shutdown: Some(shutdown_tx),
            thread: Some(thread),
        }
    }

    /// Like [`Self::start`] but with a caller-chosen listener configuration, so a test can drive a
    /// deterministic **startup failure** (a non-loopback address without `allow_insecure_remote` is
    /// rejected by `resolve_bind_addr` before any syscall).
    fn start_with_config(db: grax::Database, cfg: HttpConfig, test: &str) -> Phase6Server {
        Phase6Server::start_inner(db, cfg, test, ThreadProbe::None)
    }

    /// Start with a deterministic thread-side fault injected. Test-only.
    ///
    /// [`ThreadProbe`] has six variants — `None` plus five fault injectors — covering the owner's
    /// failure arms at three injection points:
    /// before binding (panic, returned error, or silent return), after a bind failure is reported as a
    /// value, and after readiness but before serving. None of these can be provoked reliably from
    /// outside the thread, which is why the hook exists rather than being simulated.
    fn start_with_probe(db: grax::Database, test: &str, probe: ThreadProbe) -> Phase6Server {
        Phase6Server::start_inner(db, HttpConfig::default(), test, probe)
    }

    /// Signal graceful shutdown and join the runtime thread. Idempotent.
    ///
    /// Graceful rather than an abort: in-flight responses complete and the serve future returns
    /// normally, which is what makes the join deterministic rather than racing a cancelled task.
    fn shutdown_and_join(&mut self) -> Result<(), String> {
        drop(self.shutdown.take()); // signal (an explicit send is unnecessary — drop completes it)

        // The service is neither owned nor released here: the ordered D7 teardown (AC7b-8) is
        // performed and observed on the server thread while its runtime is alive, and the join below
        // is what guarantees it has completed before the caller's temp-path guard runs.
        match self.thread.take() {
            Some(handle) => match handle.join() {
                Ok(result) => result,
                Err(payload) => {
                    if std::thread::panicking() {
                        // Never panic while already unwinding: that aborts the process and hides the
                        // original assertion failure.
                        //
                        // Round-1 review finding: simply returning `Ok(())` here still DROPPED the
                        // payload, and a `panic_any` payload whose own `Drop` panics would abort
                        // exactly as feared. `mem::forget` never runs its destructor. This crate hit
                        // the identical hazard in sub-slice 7a (`ObservationTap`'s panic isolation) and
                        // resolved it the same way.
                        std::mem::forget(payload);
                        Ok(())
                    } else {
                        std::panic::resume_unwind(payload)
                    }
                }
            },
            None => Ok(()),
        }
    }
}

impl Drop for Phase6Server {
    /// Joins even when an assertion already failed, so a panicking test cannot leak a listener,
    /// thread, or file lock into a later test (spec line 464).
    fn drop(&mut self) {
        let panicking = std::thread::panicking();
        match self.shutdown_and_join() {
            Ok(()) => {}
            Err(message) if panicking => {
                report_during_unwind(&mut std::io::stderr(), &message);
            }
            Err(message) => panic!("{message}"),
        }
    }
}

/// Report `message` while an unwind is already in progress, swallowing any write error.
///
/// Round-1 review finding: `eprintln!` **panics** on a stderr I/O failure, and a panic during an
/// existing unwind aborts the process, destroying the original assertion failure. Generic over the
/// writer purely so the failure path is testable — see
/// `report_during_unwind_swallows_a_failing_writer`.
fn report_during_unwind<W: std::io::Write>(writer: &mut W, message: &str) {
    let _ = writeln!(writer, "(during unwind) {message}");
}

/// Which deterministic thread-side fault to inject. Test-only.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ThreadProbe {
    None,
    /// Panic before readiness is published, with a payload whose identity the caller can assert — the
    /// only way to prove the handle was **joined** (payload resumed) rather than detached.
    PanicBeforeReadiness,
    /// Panic after readiness, with a payload whose own `Drop` panics — the adversarial case `Drop`
    /// must `mem::forget` rather than drop.
    PanicAfterReadinessWithDropPanicPayload,
    /// Report a bind failure as a value, *then* panic with a unique payload. The `Ok(Err(..))`
    /// readiness arm joins iff that payload — rather than the bind message — reaches the caller.
    PanicAfterSendingBindFailure,
    /// Return a thread **error** without ever publishing readiness — the runtime-build failure shape.
    /// Exercises the `(Err(_), Err(thread_error))` constructor arm.
    ReturnErrorBeforeReadiness,
    /// Return `Ok(())` without ever publishing readiness — the fail-closed "ended silently" arm.
    /// Exercises `(Err(_), Ok(()))`.
    ReturnOkBeforeReadiness,
}

/// A payload whose identity the failed-startup test asserts.
#[derive(Debug, PartialEq, Eq)]
struct UniquePreReadinessPayload;

/// A payload whose own `Drop` panics. Dropping it during an existing unwind aborts the process, which
/// is exactly what `Phase6Server::shutdown_and_join` must avoid by forgetting it.
struct PayloadThatPanicsOnDrop;

impl Drop for PayloadThatPanicsOnDrop {
    fn drop(&mut self) {
        panic!("a panic payload whose own Drop panics");
    }
}

/// A checked temporary database owner. Declared before its `Phase6Server` at every call site, so
/// reverse drop order tears the server down first and only then closes and cleans the database.
struct TempDb(Option<OwnedTemporaryDatabase<grax::Database>>);

impl Drop for TempDb {
    fn drop(&mut self) {
        let Some(owned) = self.0.take() else {
            return;
        };
        let result = owned.close();
        if !std::thread::panicking() {
            result.expect("close the Phase 6 temporary database");
        }
    }
}

fn phase6_temp_db(tag: &str) -> (TempDb, grax::Database) {
    let cleanup = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("phase6-gate-{tag}"))
            .expect("reserve the Phase 6 temporary database"),
    );
    let owned = OwnedTemporaryDatabase::create(&cleanup, |path| grax::Database::create(path))
        .expect("create the temp database");
    let db = owned.handle().clone();
    (TempDb(Some(owned)), db)
}

/// One synchronous `GET <path>` over a real loopback socket, returning the response's status line.
///
/// Deliberately blocking `std::net`, run on the **test** thread: that is what proves the test thread
/// never blocks the runtime thread that must poll the listener. No retry loop — `Phase6Server::start`
/// returns only after the listener is bound, so the first connect must succeed.
fn http_status_line(addr: SocketAddr, path: &str) -> String {
    use std::io::{Read as _, Write as _};
    let mut stream = std::net::TcpStream::connect(addr).unwrap_or_else(|e| {
        panic!("connecting to the already-bound listener at {addr} failed: {e}")
    });
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .expect("write the request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("read the response");
    response.lines().next().unwrap_or_default().to_string()
}

/// Readiness is structural and post-bind: the address arrives on a channel, already listening, with an
/// OS-assigned port.
#[test]
fn phase6_server_publishes_an_os_assigned_loopback_address_after_binding() {
    let (_temp, db) = phase6_temp_db("ready");
    let mut server = Phase6Server::start(
        db,
        "phase6_server_publishes_an_os_assigned_loopback_address_after_binding",
    );

    assert!(
        server.addr.ip().is_loopback(),
        "the server must bind loopback, got {}",
        server.addr
    );
    assert_ne!(
        server.addr.port(),
        0,
        "the OS must have assigned a concrete port before readiness was published"
    );

    server
        .shutdown_and_join()
        .expect("graceful shutdown and join");
}

/// The substantive lifecycle proof: a real request over a real socket from the **test** thread, then
/// graceful shutdown and a deterministic join with the serve future returning `Ok`.
#[test]
fn phase6_server_serves_a_real_request_then_shuts_down_gracefully_and_joins() {
    let (_temp, db) = phase6_temp_db("serve");
    let mut server = Phase6Server::start(
        db,
        "phase6_server_serves_a_real_request_then_shuts_down_gracefully_and_joins",
    );

    // First attempt, no retry: the listener was bound before `start` returned.
    let status = http_status_line(server.addr, "/health");
    assert!(
        status.contains("200"),
        "the production router must serve GET /health with 200 over a real loopback socket, got \
         {status:?}"
    );

    server
        .shutdown_and_join()
        .expect("the serve future must return Ok after graceful shutdown");
}

/// Graceful shutdown completes and joins even when no connection was ever accepted — the case where an
/// accept loop could otherwise block forever waiting for work.
#[test]
fn phase6_server_join_is_deterministic_without_any_request() {
    let (_temp, db) = phase6_temp_db("noreq");
    let mut server = Phase6Server::start(
        db,
        "phase6_server_join_is_deterministic_without_any_request",
    );
    server
        .shutdown_and_join()
        .expect("shutdown and join must complete with no traffic at all");
}

/// `Drop` releases the listener even when the caller never called `shutdown_and_join`.
///
/// **Scope, stated precisely (round-4 review finding).** Rebinding the exact released port proves the
/// *listener* was closed at observation time. It does **not** prove the thread ended or that its handle
/// was joined — a detached thread could close the listener and keep running. The structural join
/// witness is `drop_forgets_an_adversarial_payload_during_an_existing_unwind_without_aborting`, which
/// can only pass if `Drop` actually joined. This test deliberately claims only listener release.
#[test]
fn phase6_server_drop_releases_the_listener_even_if_shutdown_was_not_called() {
    let (_temp, db) = phase6_temp_db("drop");
    let addr = {
        let server = Phase6Server::start(
            db,
            "phase6_server_drop_releases_the_listener_even_if_shutdown_was_not_called",
        );
        server.addr
        // dropped here without an explicit shutdown
    };

    let rebound = std::net::TcpListener::bind(addr)
        .unwrap_or_else(|e| panic!("Drop must have released {addr}, but rebinding it failed: {e}"));
    drop(rebound);
}

/// A **failed** startup joins the runtime thread before propagating — proven *deterministically*.
///
/// Round-2 review finding: an earlier version proved this by reopening the redb database exclusively
/// after the panic. That only shows handles were released *by the time of observation*; a detached
/// thread naturally finishes first, so the old bug could still pass under a different schedule. The
/// mutation probe demonstrated one schedule, not a structural guarantee.
///
/// This instead injects a pre-readiness panic carrying [`UniquePreReadinessPayload`] and asserts that
/// **exact payload** comes back out. `resume_unwind` of the original payload is only reachable through
/// `handle.join()`, so observing it *is* the proof the handle was joined rather than dropped. No
/// schedule can make a detached thread produce it.
#[test]
fn a_failed_startup_joins_the_thread_and_resumes_its_original_payload() {
    let (_temp, db) = phase6_temp_db("startup-panic");

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Phase6Server::start_with_probe(
            db,
            "a_failed_startup_joins_the_thread_and_resumes_its_original_payload",
            ThreadProbe::PanicBeforeReadiness,
        )
    }));

    let payload = match outcome {
        Ok(_server) => panic!("a pre-readiness panic must fail startup, but it succeeded"),
        Err(payload) => payload,
    };
    assert!(
        payload.downcast_ref::<UniquePreReadinessPayload>().is_some(),
        "startup must re-raise the thread's ORIGINAL payload, which is only possible via join(); a \
         detached thread would surface a summary string instead"
    );
}

/// The *other* unsuccessful-startup arm: readiness reports a bind failure as a **value**
/// (`Ok(Err(..))`), rather than the thread panicking. This test covers **message propagation only** —
/// the join for this arm is proven separately by
/// [`the_bind_failure_arm_joins_before_propagating`], because asserting the message alone would still
/// be satisfied by a detaching implementation (round-3 review finding).
///
/// Distinct code path from `a_failed_startup_joins_the_thread_and_resumes_its_original_payload`, which
/// covers the panic arm. A non-loopback address without `allow_insecure_remote` is rejected by
/// `resolve_bind_addr` before any socket syscall, so this is a real, deterministic production failure
/// — and it must surface through P1's fatal-failure convention rather than a skip.
#[test]
fn a_bind_failure_at_startup_reports_the_fatal_message() {
    let (_temp, db) = phase6_temp_db("startup-bind-fail");
    let cfg = HttpConfig {
        bind_addr: SocketAddr::from(([203, 0, 113, 1], 0)),
        allow_insecure_remote: false,
        ..HttpConfig::default()
    };

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Phase6Server::start_with_config(
            db,
            cfg,
            "a_bind_failure_at_startup_reports_the_fatal_message",
        )
    }));

    let payload = match outcome {
        Ok(_server) => {
            panic!("a rejected listener configuration must fail startup, but it succeeded")
        }
        Err(payload) => payload,
    };
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("<non-string panic payload>");
    assert!(
        message.contains("HARD ACCEPTANCE FAILURE"),
        "a startup bind failure must use the fatal-failure convention, never a skip, got: {message}"
    );
}

/// The `Ok(Err(..))` readiness arm **joins** before propagating — proven schedule-independently.
///
/// Round-3 review finding: the message-only test above would still pass against a detaching
/// implementation, so it cannot carry the join claim. Here the thread reports the bind failure as a
/// value and *then* panics with [`UniquePreReadinessPayload`]. The owner joins, receives that panic,
/// and re-raises it — so observing the payload instead of the bind message is the witness that
/// `join()` ran. A detaching implementation would surface the bind message string.
#[test]
fn the_bind_failure_arm_joins_before_propagating() {
    let (_temp, db) = phase6_temp_db("startup-bind-join");
    let cfg = HttpConfig {
        bind_addr: SocketAddr::from(([203, 0, 113, 1], 0)),
        allow_insecure_remote: false,
        ..HttpConfig::default()
    };

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Phase6Server::start_inner(
            db,
            cfg,
            "the_bind_failure_arm_joins_before_propagating",
            ThreadProbe::PanicAfterSendingBindFailure,
        )
    }));

    let payload = match outcome {
        Ok(_server) => panic!("startup must fail when the listener configuration is rejected"),
        Err(payload) => payload,
    };
    assert!(
        payload
            .downcast_ref::<UniquePreReadinessPayload>()
            .is_some(),
        "the Ok(Err(..)) arm must join and re-raise the thread's own panic payload; receiving the \
         bind message instead would mean the handle was detached"
    );
}

/// `Drop` joins during an existing unwind **and** disposes of an adversarial payload without aborting.
///
/// Round-2 review finding: an earlier version let the server shut down cleanly, so `join()` returned
/// `Ok(Ok(()))` and neither K2 repair ran — reverting both fixes left it green. This injects a
/// post-readiness panic whose payload's own `Drop` panics, then panics in the parent. `Drop` must join,
/// receive that payload while `std::thread::panicking()`, and **`mem::forget`** it. If it dropped the
/// payload instead, the second panic during the unwind would abort the process and this test could
/// report nothing at all — so reaching the assertion below is the proof.
#[test]
fn drop_forgets_an_adversarial_payload_during_an_existing_unwind_without_aborting() {
    let (_temp, db) = phase6_temp_db("unwind-adversarial");

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _server = Phase6Server::start_with_probe(
            db,
            "drop_forgets_an_adversarial_payload_during_an_existing_unwind_without_aborting",
            ThreadProbe::PanicAfterReadinessWithDropPanicPayload,
        );
        panic!(
            "simulated assertion failure while the server thread holds a Drop-panicking payload"
        );
        // `_server` drops here, during the unwind, joining a thread that panicked with that payload.
    }));

    assert!(
        outcome.is_err(),
        "the simulated failure must propagate as an ordinary panic, not an abort"
    );
}

/// `Drop` runs during a *plain* unwind (no thread-side fault) and releases the listener.
///
/// Same scope caveat as above: the rebind proves listener release, not the join. The join during an
/// unwind is proven structurally by the adversarial-payload test.
#[test]
fn drop_releases_the_listener_during_an_existing_unwind() {
    let (_temp, db) = phase6_temp_db("unwind");
    let captured: std::sync::Arc<std::sync::Mutex<Option<SocketAddr>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));

    let seen = std::sync::Arc::clone(&captured);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let server =
            Phase6Server::start(db, "drop_releases_the_listener_during_an_existing_unwind");
        *seen.lock().unwrap() = Some(server.addr);
        panic!("simulated assertion failure while the server is still alive");
    }));

    assert!(outcome.is_err(), "the simulated failure must propagate");

    let addr = captured
        .lock()
        .unwrap()
        .expect("the server published its address");
    let rebound = std::net::TcpListener::bind(addr).unwrap_or_else(|e| {
        panic!("Drop must have released the listener at {addr} during the unwind, but rebinding failed: {e}")
    });
    drop(rebound);
}

/// The unwind-time reporter swallows a write failure instead of panicking.
///
/// Round-2 review finding: the stderr path was claimed but untested. A writer that always returns
/// `Err` stands in for a failing stderr — with `eprintln!` this would panic, which during an existing
/// unwind aborts the process.
#[test]
fn report_during_unwind_swallows_a_failing_writer() {
    struct AlwaysFails;
    impl std::io::Write for AlwaysFails {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("simulated stderr failure"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Err(std::io::Error::other("simulated stderr failure"))
        }
    }
    // Must not panic.
    report_during_unwind(&mut AlwaysFails, "a message that cannot be written");
}
/// The constructor arm where readiness never arrives and the thread returns its **own error** — the
/// runtime-build failure shape round 1 identified.
///
/// Round-4 review finding: the pre-readiness probe produces a *panic*, not a returned error, so this
/// arm was previously unproven. The owner must report the thread's error verbatim rather than a
/// fabricated "it panicked" summary.
#[test]
fn a_thread_error_before_readiness_is_reported_verbatim() {
    let (_temp, db) = phase6_temp_db("startup-thread-error");

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Phase6Server::start_with_probe(
            db,
            "a_thread_error_before_readiness_is_reported_verbatim",
            ThreadProbe::ReturnErrorBeforeReadiness,
        )
    }));

    let payload = match outcome {
        Ok(_server) => panic!("a thread error before readiness must fail startup"),
        Err(payload) => payload,
    };
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("<non-string panic payload>");
    assert!(
        message.contains("simulated runtime-build failure"),
        "the thread's own error must be reported verbatim, not replaced by a summary, got: {message}"
    );
    assert!(
        !message.contains("panicked"),
        "a returned error must not be mislabelled as a panic, got: {message}"
    );
}

/// The fail-closed arm: readiness never arrives and the thread returns `Ok(())` without reporting
/// anything. The owner must still fail loudly rather than hang or silently succeed.
#[test]
fn a_silent_thread_exit_before_readiness_fails_closed() {
    let (_temp, db) = phase6_temp_db("startup-silent");

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Phase6Server::start_with_probe(
            db,
            "a_silent_thread_exit_before_readiness_fails_closed",
            ThreadProbe::ReturnOkBeforeReadiness,
        )
    }));

    let payload = match outcome {
        Ok(_server) => {
            panic!("a silent thread exit before readiness must fail startup, not succeed")
        }
        Err(payload) => payload,
    };
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("<non-string panic payload>");
    assert!(
        message.contains("without publishing readiness"),
        "the silent-exit arm must name what happened, got: {message}"
    );
}
// =================================================================================================
// Story 4 (AC7b-8): closed, durable copies of one verified database lineage.
// =================================================================================================

/// One deterministically seeded database, closed and quiesced, plus selected closed-store copies of
/// it that all carry the **same lineage UUID**.
///
/// **Why a copy and not two fresh databases.** `crates/grax-storage/tests/lineage.rs` establishes
/// (ADR-043/045) that the selected closed-store copy carries the same lineage UUID, so entities from
/// the copy `same_entity`-compare equal to the original. Two freshly-created databases get
/// **distinct** UUIDs, which would make every entity-bearing cell compare unequal — false inequality
/// rather than the equivalent starting state AC7b-8 requires.
///
/// **Why closed.** redb holds an exclusive file lock. A copy taken while any handle is live is both
/// racy and not a durable snapshot, which is why the spec forbids it outright. The ordering below is
/// asserted step by step rather than assumed.
struct LineageFixture {
    lineage: grax_core::DatabaseId,
    seed: LineageDatabasePath,
    /// Every other database the fixture owns.
    copies: Vec<LineageDatabasePath>,
    /// Ids the seed minted, recorded so tests assert against exactly what was written rather than
    /// re-deriving them through a catalog lookup.
    seeded: SeededIds,
}

/// A reserved database path owned only by [`LineageFixture`]. Cleanup crosses the selected
/// lifecycle and therefore refuses to destroy a live or unsafe target.
struct LineageDatabasePath {
    path: std::path::PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Drop for LineageDatabasePath {
    fn drop(&mut self) {
        let _ = self.cleanup.checked_cleanup();
    }
}

impl LineageDatabasePath {
    fn reserve(tag: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("phase6-lineage-{tag}"))
                .expect("reserve the lineage database target"),
        );
        let path = cleanup.path().expect("reserved path remains available");
        Self { path, cleanup }
    }

    fn create(
        &self,
    ) -> Result<TemporaryDatabase<grax::Database>, TemporaryConstructionError<grax::Error>> {
        TemporaryDatabase::create(self, |path| grax::Database::create(path))
    }

    fn open(
        &self,
    ) -> Result<TemporaryDatabase<grax::Database>, TemporaryConstructionError<grax::Error>> {
        TemporaryDatabase::create(self, |path| grax::Database::open(path))
    }
}

impl std::ops::Deref for LineageDatabasePath {
    type Target = std::path::Path;

    fn deref(&self) -> &Self::Target {
        &self.path
    }
}

struct TemporaryDatabase<H>(OwnedTemporaryDatabase<H>);

impl<H> TemporaryDatabase<H> {
    fn create<E>(
        path: &LineageDatabasePath,
        constructor: impl FnOnce(&std::path::Path) -> Result<H, E>,
    ) -> Result<Self, TemporaryConstructionError<E>> {
        OwnedTemporaryDatabase::create(&path.cleanup, constructor).map(Self)
    }
}

impl<H> std::ops::Deref for TemporaryDatabase<H> {
    type Target = H;

    fn deref(&self) -> &Self::Target {
        self.0.handle()
    }
}

/// What [`LineageFixture::seed`] wrote, by id.
#[derive(Clone, Copy, Debug, PartialEq)]
struct SeededIds {
    first_node: grax_core::NodeId,
    second_node: grax_core::NodeId,
    edge: grax_core::EdgeId,
    knows: grax_core::RelTypeId,
    profile_key: grax_core::PropKeyId,
}

/// Create a database at `target`, write the seed content and close it, in the order AC7b-8
/// requires: commit -> quiesce -> join -> assert `Stopped` -> drop handles -> prove closed.
/// Returns the database's id and the ids it minted.
fn seed_database(target: &LineageDatabasePath) -> (grax_core::DatabaseId, SeededIds) {
    let db = target.create().expect("create the lineage database");

    // (1) Deterministic content in ONE committed write transaction: a node-edge-node shape
    // plus nested persisted `Value` content, both of which Stories 8/9 will need. No clock, no
    // randomness, no iteration-order dependence.
    let ids = {
        let w = db.storage().begin_write().expect("begin the seed write");
        let person = w.intern_label("Person").expect("intern label");
        let name = w.intern_propkey("name").expect("intern name");
        let profile = w.intern_propkey("profile").expect("intern profile");
        let knows = w.intern_reltype("KNOWS").expect("intern reltype");

        let mut nested = std::collections::BTreeMap::new();
        nested.insert(
            "city".to_string(),
            grax_core::Value::Str("London".to_string()),
        );
        nested.insert("rank".to_string(), grax_core::Value::Int(1));

        let mut ada_props = grax_core::PropMap::new();
        ada_props.insert(name, grax_core::Value::Str("Ada".to_string()));
        ada_props.insert(
            profile,
            // A list containing a map: nested `Value` content, persisted.
            grax_core::Value::List(vec![grax_core::Value::Map(nested)]),
        );

        let mut grace_props = grax_core::PropMap::new();
        grace_props.insert(name, grax_core::Value::Str("Grace".to_string()));

        let ada = w
            .create_node(vec![person], ada_props)
            .expect("create the first node");
        let grace = w
            .create_node(vec![person], grace_props)
            .expect("create the second node");
        let edge = w
            .create_edge(ada, grace, knows, grax_core::PropMap::new())
            .expect("create the connecting edge");
        w.commit().expect("commit the seed");
        SeededIds {
            first_node: ada,
            second_node: grace,
            edge,
            knows,
            profile_key: profile,
        }
    };

    // (2) Record the lineage while the handle is still open.
    let lineage = db.database_id();

    // (3) Quiesce, and *observe* it: `SchedulerState` distinguishes Stopped from Panicked, so
    // this is a real witness rather than an assumption.
    db.begin_shutdown();
    db.join().expect("the index scheduler must join cleanly");
    assert_eq!(
        db.scheduler_state(),
        grax_storage::SchedulerState::Stopped,
        "the scheduler must be quiescent before the seed is copied"
    );

    // (4) Drop every handle, releasing the exclusive lock.
    drop(db);

    // (5) Prove the database is genuinely closed before anything copies or reopens it. A leaked
    // handle surfaces here as an explicit failure rather than as a subtly bad copy later.
    drop(
        target
            .open()
            .expect("a seeded database must be fully closed (exclusive reopen)"),
    );

    (lineage, ids)
}

impl LineageFixture {
    /// Seed one database and close it.
    fn seed(tag: &str) -> LineageFixture {
        let seed = LineageDatabasePath::reserve(tag);
        let (lineage, seeded) = seed_database(&seed);

        LineageFixture {
            lineage,
            seed,
            copies: Vec::new(),
            seeded,
        }
    }

    /// Build a second database from the seed's writes, for an engine that cannot copy one. The
    /// fixture owns it like a copy, but it has a database id of its own.
    #[cfg(feature = "backend-rocksdb")]
    fn replay_into(&mut self, tag: &str) -> std::path::PathBuf {
        let target = LineageDatabasePath::reserve(tag);
        let (_, seeded) = seed_database(&target);
        assert_eq!(
            seeded, self.seeded,
            "the replayed writes must mint the ids the seed did, or the two cannot be compared"
        );
        let path = target.path.clone();
        self.copies.push(target);
        path
    }

    /// Copy the closed seed to a fresh isolated path and **verify the copy's lineage before execution
    /// ownership transfers**, as the spec requires. Returns the copy's path.
    fn copy_to(&mut self, tag: &str) -> std::path::PathBuf {
        let target = LineageDatabasePath::reserve(tag);
        copy_database(&self.seed.path, &target.path).expect("copy the closed lineage seed");
        let copy = target.open().expect("open the copy to verify its lineage");
        assert_eq!(
            copy.database_id(),
            self.lineage,
            "every copy must carry the seed's lineage UUID; a differing UUID means the copy is not \
             the same lineage and entity identity comparisons would be meaningless"
        );
        drop(copy); // close again before execution ownership transfers

        let path = target.path.clone();
        self.copies.push(target);
        path
    }

    fn path_owner(&self, path: &std::path::Path) -> &LineageDatabasePath {
        if self.seed.path == path {
            return &self.seed;
        }
        self.copies
            .iter()
            .find(|copy| copy.path == path)
            .unwrap_or_else(|| {
                panic!(
                    "path is not owned by this lineage fixture: {}",
                    path.display()
                )
            })
    }

    fn open(
        &self,
        path: &std::path::Path,
    ) -> Result<TemporaryDatabase<grax::Database>, TemporaryConstructionError<grax::Error>> {
        self.path_owner(path).open()
    }
}

/// The seed's committed content survives into a copy — **every part of the shape**, not just a count.
///
/// **Scope.** The quiescence assertion (`scheduler_state() == Stopped`) lives inside
/// [`LineageFixture::seed`] itself and is executed by every test that calls it, this one included —
/// so this test exercises that ordering rather than independently re-proving it. What it adds is the
/// durability half.
///
/// Round-1 review finding: an earlier version asserted only `node_count == 2`, so it stayed green if
/// the edge or the nested `Value::List(Value::Map)` were dropped from the seed — while the plan
/// claimed the required shape's presence was asserted. Stories 8 and 9 depend on exactly that shape
/// existing, so it is now checked structurally.
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn the_seeds_committed_content_survives_into_a_copy() {
    let mut fixture = LineageFixture::seed("lineage-seed");
    let copy = fixture.copy_to("lineage-seed-check");

    let db = fixture.open(&copy).expect("open the copy");

    assert_eq!(
        db.storage().node_count().expect("count nodes"),
        2,
        "both seeded nodes must be durably present in the copy"
    );
    assert_eq!(
        db.storage().edge_count().expect("count edges"),
        1,
        "the seeded node-edge-node shape's edge must survive the copy; Stories 8/9 depend on it"
    );
    let edge = db
        .storage()
        .edge(fixture.seeded.edge)
        .expect("read the seeded edge")
        .expect("the seeded edge must exist in the copy by its own id, not merely by count");
    assert_eq!(
        edge.src, fixture.seeded.first_node,
        "the copied edge must still originate at the first seeded node"
    );
    // Round-2 review finding: asserting only `src` stayed green if the seed became a self-loop or
    // switched relationship type, while the plan claimed the node-edge-node shape was checked.
    assert_eq!(
        edge.dst, fixture.seeded.second_node,
        "the copied edge must still terminate at the second seeded node, not become a self-loop"
    );
    assert_eq!(
        edge.ty, fixture.seeded.knows,
        "the copied edge must still carry the seeded relationship type id"
    );

    // Round-3 review finding: the three assertions above prove topology and that the *ids* round-trip
    // — they do not prove the seed is `(:Person)-[:KNOWS]->(:Person)`. Renaming "KNOWS" to "LIKES" or
    // dropping both `Person` labels kept them green, while the plan claimed that exact shape. The
    // names are therefore resolved through the COPY's own catalog, not re-derived from the seed.
    let catalog = db.storage().catalog().expect("open the copy's catalog");
    assert_eq!(
        catalog
            .reltype_name(edge.ty)
            .expect("resolve the copied edge's relationship-type name")
            .as_deref(),
        Some("KNOWS"),
        "the copied edge's relationship type must still be named KNOWS"
    );
    let person = catalog
        .label_id("Person")
        .expect("look up the Person label in the copy")
        .expect("the copy's catalog must still carry the Person label");
    for (node_id, which) in [
        (fixture.seeded.first_node, "first"),
        (fixture.seeded.second_node, "second"),
    ] {
        let node = db
            .storage()
            .node(node_id)
            .expect("read a seeded node")
            .unwrap_or_else(|| panic!("the {which} seeded node must exist in the copy"));
        assert!(
            node.labels.contains(&person),
            "the {which} seeded node must still carry the Person label, got {:?}",
            node.labels
        );
    }

    // The nested `Value::List(Value::Map)` must survive verbatim — a count cannot see this.
    //
    // Matched structurally rather than compared with `==`: `Value` deliberately derives no
    // `PartialEq` (a derived one would make `Int(1) != Float(1.0)` and mishandle `NaN`), so
    // destructuring is the correct way to assert an exact shape here.
    let ada = db
        .storage()
        .node(fixture.seeded.first_node)
        .expect("read the seeded node")
        .expect("the first seeded node must exist in the copy");
    let nested = ada
        .props
        .get(&fixture.seeded.profile_key)
        .expect("the seeded nested `profile` value must be present");
    match nested {
        grax_core::Value::List(items) => match items.as_slice() {
            [grax_core::Value::Map(map)] => {
                // `verbatim` means no extra entries either, which `get` alone cannot see.
                assert_eq!(
                    map.len(),
                    2,
                    "the nested map must hold exactly the two seeded entries, got {map:?}"
                );
                match map.get("city") {
                    Some(grax_core::Value::Str(s)) if s == "London" => {}
                    other => {
                        panic!("the nested map's string entry must survive verbatim, got {other:?}")
                    }
                }
                match map.get("rank") {
                    Some(grax_core::Value::Int(1)) => {}
                    other => panic!(
                        "the nested map's integer entry must survive verbatim, got {other:?}"
                    ),
                }
            }
            other => panic!("the seeded profile list must hold exactly one Map, got {other:?}"),
        },
        other => panic!("the seeded profile must be a List, got {other:?}"),
    }
    drop(db);
}

/// Every copy carries the seed's lineage UUID.
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn every_copy_carries_the_seeds_lineage_uuid() {
    let mut fixture = LineageFixture::seed("lineage-uuid");
    let local = fixture.copy_to("lineage-uuid-local");
    let remote = fixture.copy_to("lineage-uuid-remote");

    for (role, path) in [("local", &local), ("remote", &remote)] {
        let db = fixture.open(path).expect("open the copy");
        assert_eq!(
            db.database_id(),
            fixture.lineage,
            "the {role} copy must share the seed's lineage"
        );
        drop(db);
    }
}

/// The negative control for the test above.
///
/// Without this, `every_copy_carries_the_seeds_lineage_uuid` could pass against an implementation that
/// reported one fixed UUID for everything. This is what makes "same lineage" a discriminating claim,
/// and it is also exactly why the spec forbids comparing two freshly-created databases.
#[test]
fn two_independently_created_databases_do_not_share_a_lineage() {
    let a = LineageFixture::seed("lineage-distinct-a");
    let b = LineageFixture::seed("lineage-distinct-b");
    assert_ne!(
        a.lineage, b.lineage,
        "independently created databases must have DISTINCT lineages, so a same-lineage assertion \
         cannot be satisfied trivially"
    );
}

/// One copy's writes never become another copy's starting state (spec line 362).
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn copies_are_independent_so_one_runs_writes_do_not_become_anothers_starting_state() {
    let mut fixture = LineageFixture::seed("lineage-isolation");
    let first = fixture.copy_to("lineage-isolation-first");
    let second = fixture.copy_to("lineage-isolation-second");

    {
        let db = fixture.open(&first).expect("open the first copy");
        let w = db.storage().begin_write().expect("begin a write");
        let extra = w.intern_label("Extra").expect("intern label");
        w.create_node(vec![extra], grax_core::PropMap::new())
            .expect("write into the first copy only");
        w.commit().expect("commit");
        drop(db);
    }

    let db = fixture.open(&second).expect("open the second copy");
    let count = db.storage().node_count().expect("count nodes");
    assert_eq!(
        count, 2,
        "the second copy must still hold exactly the seeded nodes; a write to the first copy must \
         not be visible here"
    );
    drop(db);
}

/// Lineage cleanup must refuse a live owner rather than reproducing Unix's unlink-while-open
/// behavior. Once the owner closes, the same selected destruction succeeds.
#[test]
fn lineage_cleanup_preserves_a_live_database_for_closed_retry() {
    let guard = LineageDatabasePath::reserve("lineage-live-cleanup");
    let path = guard.path.clone();
    let cleanup = guard.cleanup.clone();
    let db = guard.create().expect("create the live lineage database");

    drop(guard);
    // A directory database is present while its `CURRENT` file is.
    #[cfg(feature = "backend-redb")]
    let marker = path.clone();
    #[cfg(feature = "backend-rocksdb")]
    let marker = path.join("CURRENT");
    assert!(
        marker.is_file(),
        "a live lineage database must not be unlinked"
    );

    drop(db);
    cleanup
        .checked_cleanup()
        .expect("closed lineage cleanup must succeed on retry");
    assert!(!path.exists());
}

/// The seed is genuinely closed once [`LineageFixture::seed`] returns — an *external* confirmation of
/// the exclusive-lock release that `seed`'s own step 5 already asserts internally.
///
/// **Scope.** This is deliberately a redundant second observation from outside the fixture, not an
/// independent proof of the ordering: if the internal check were deleted, this test would still catch
/// a leaked handle, which is why it is worth keeping despite the overlap.
#[test]
fn the_seed_is_closed_once_the_fixture_returns() {
    let fixture = LineageFixture::seed("lineage-closed");
    let reopened = fixture
        .seed
        .open()
        .expect("a leaked handle would make this exclusive reopen fail");
    drop(reopened);
}

/// The two-path discipline in practice: a server owns one copy while the test opens the *other*
/// embedded, with no `DatabaseBusy` lock race, and both are torn down deterministically.
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn a_copy_opens_alongside_the_server_without_a_lock_race() {
    let mut fixture = LineageFixture::seed("lineage-two-path");
    let remote_path = fixture.copy_to("lineage-two-path-remote");
    let local_path = fixture.copy_to("lineage-two-path-local");

    let remote_db = fixture
        .open(&remote_path)
        .expect("open the server's own copy");
    let mut server = Phase6Server::start(
        remote_db.clone(),
        "a_copy_opens_alongside_the_server_without_a_lock_race",
    );

    // A DIFFERENT copy, opened embedded while the server is live. Same lineage, separate file.
    let local_db = fixture
        .open(&local_path)
        .expect("a second copy must open embedded while the server holds the first");
    assert_eq!(
        local_db.database_id(),
        fixture.lineage,
        "both sides of a pair run share one lineage"
    );
    drop(local_db);

    server
        .shutdown_and_join()
        .expect("the server must shut down and join deterministically");
}

// ===========================================================================================
// Pass P4, Story 5 (AC7b-5): the elapsed-free canonical parity relation.
// ===========================================================================================

/// The comparable projection of one tabular observation: ordered columns, ordered recursive wire
/// rows, and the terminal row count. **Everything the parity relation compares, and nothing else.**
///
/// `elapsed` is excluded by never being read -- the field stays on the production
/// [`grax_cli::TablePresentation`] (AC7b-5 forbids removing it) and this relation simply does not
/// project it. `PresentedCell::text` is excluded the same way: the spec keeps rendered table strings
/// out of parity entirely, because property ordering and path rendering have accepted
/// embedded/remote divergences.
///
/// `PartialEq` is derived, which inherits `WireCell`'s **hand-written** impl rather than inventing
/// new semantics: `grax-wire` compares floats by `to_bits()`, so `NaN == NaN`. A derived float
/// comparison would make two identical `NaN` results unequal, which is wrong for a parity relation.
/// (Contrast `grax_core::Value`, which deliberately derives no `PartialEq` at all -- the wire type is
/// the correct comparison currency here, and it is what both observation shapes already carry.)
#[derive(Debug, PartialEq)]
struct CanonicalProjection {
    columns: Vec<String>,
    rows: Vec<Vec<grax_wire::WireCell>>,
    /// The terminal row count that Story 5 includes as part of the canonical
    /// projection.
    ///
    /// Round-2 review finding 4: an earlier comment attributed this to AC7b-5, which does not mention
    /// row count at all — the published "terminal row-count meaning" wording belongs to AC7b-3
    /// (Story 8's criterion, spec:496). Story 5 owns projecting it; Story 8 owns comparing it across
    /// real backends.
    ///
    /// **Redundant by construction, and documented as such.** Round-1 review finding 3: an earlier
    /// version of this comment claimed the field would catch a shape whose *declared* count disagreed
    /// with its row vector. It cannot — neither observation carries an independently declared count
    /// (`observe_rows` receives only columns and rows; `WireStats` never reaches the tap), so both
    /// constructors necessarily derive it from `rows.len()` and comparing it is already implied by
    /// comparing `rows`. It is carried to state row-count meaning explicitly in the relation, after
    /// upstream consumer validation, not because it can independently disagree.
    row_count: usize,
}

impl CanonicalProjection {
    /// The embedded table shape. Reads `columns` and each cell's `.wire` -- never `elapsed`, never
    /// `.text`.
    fn from_table(presentation: &grax_cli::TablePresentation) -> CanonicalProjection {
        CanonicalProjection {
            columns: presentation.columns.clone(),
            rows: presentation
                .rows
                .iter()
                .map(|row| row.iter().map(|cell| cell.wire.clone()).collect())
                .collect(),
            row_count: presentation.rows.len(),
        }
    }

    /// The machine shape, which is already canonical.
    fn from_rows(columns: &[String], rows: &[Vec<grax_wire::WireCell>]) -> CanonicalProjection {
        CanonicalProjection {
            columns: columns.to_vec(),
            rows: rows.to_vec(),
            row_count: rows.len(),
        }
    }
}

/// The two databases a format pair runs over, one per leg: two copies of the seed where a database
/// can be copied, otherwise the seed and a second database built by the same writes.
fn pair_databases(
    fixture: &mut LineageFixture,
    tag: &str,
) -> (std::path::PathBuf, std::path::PathBuf) {
    #[cfg(feature = "backend-redb")]
    {
        (
            fixture.copy_to(&format!("{tag}-embedded")),
            fixture.copy_to(&format!("{tag}-remote")),
        )
    }
    #[cfg(feature = "backend-rocksdb")]
    {
        (
            fixture.seed.path.clone(),
            fixture.replay_into(&format!("{tag}-remote")),
        )
    }
}

fn database_id_of(fixture: &LineageFixture, path: &std::path::Path) -> grax_core::DatabaseId {
    let db = fixture.open(path).expect("open a pair database");
    db.database_id()
}

/// The parity comparison for two legs whose databases may have different ids.
///
/// Each leg is first held to its own database: every `db` member, however deeply nested, must be
/// that database's id before it is replaced by one fixed value. Checking and replacing are one
/// traversal, so a cell naming any other database fails instead of being rewritten into a match.
fn assert_pair_parity(
    embedded: &[CanonicalProjection],
    embedded_db: grax_core::DatabaseId,
    remote: &[CanonicalProjection],
    remote_db: grax_core::DatabaseId,
) {
    // Copies of one database agree as they are.
    #[cfg(feature = "backend-redb")]
    assert_eq!(
        embedded, remote,
        "the embedded and remote legs must agree on every canonical projection, in order"
    );

    let embedded_erased = erase_database_id(embedded, embedded_db, "embedded");
    let remote_erased = erase_database_id(remote, remote_db, "remote");

    // Two separately created databases must be told apart on the mixed node and edge list of the
    // tenth statement, or identity is not taking part in the comparison.
    #[cfg(feature = "backend-rocksdb")]
    assert_ne!(
        embedded.get(9),
        remote.get(9),
        "the legs' databases differ, so their entity cells must differ before the ids are erased"
    );

    assert_eq!(
        embedded_erased, remote_erased,
        "the embedded and remote legs must agree on every canonical projection, in order, apart \
         from the database id"
    );
}

/// `projections` with every `db` member replaced, after asserting that each one equals `own`.
fn erase_database_id(
    projections: &[CanonicalProjection],
    own: grax_core::DatabaseId,
    leg: &str,
) -> Vec<CanonicalProjection> {
    let mut checked = 0;
    let erased = projections
        .iter()
        .map(|projection| CanonicalProjection {
            columns: projection.columns.clone(),
            rows: projection
                .rows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|cell| erase_cell(cell, own, leg, &mut checked))
                        .collect()
                })
                .collect(),
            row_count: projection.row_count,
        })
        .collect();
    assert!(
        checked > 0,
        "the {leg} leg returned no cell naming a database, so nothing was checked"
    );
    erased
}

// No wildcard arm and no `..`: a new cell kind or member must be looked at here before it compiles.
fn erase_cell(
    cell: &grax_wire::WireCell,
    own: grax_core::DatabaseId,
    leg: &str,
    checked: &mut usize,
) -> grax_wire::WireCell {
    use grax_wire::{WireCell, WireEdge, WireNode, WirePath};

    let erase = |db: grax_core::DatabaseId, checked: &mut usize| {
        assert_eq!(
            db, own,
            "the {leg} leg returned a cell naming a database other than its own"
        );
        *checked += 1;
        grax_core::DatabaseId(0)
    };
    match cell {
        WireCell::Null
        | WireCell::Bool(_)
        | WireCell::Int(_)
        | WireCell::Float(_)
        | WireCell::Str(_)
        | WireCell::Bytes(_) => cell.clone(),
        WireCell::List(items) => WireCell::List(
            items
                .iter()
                .map(|item| erase_cell(item, own, leg, checked))
                .collect(),
        ),
        WireCell::Map(map) => WireCell::Map(erase_map(map, own, leg, checked)),
        WireCell::Node(WireNode {
            db,
            id,
            labels,
            props,
        }) => WireCell::Node(WireNode {
            db: erase(*db, checked),
            id: *id,
            labels: labels.clone(),
            props: erase_map(props, own, leg, checked),
        }),
        WireCell::Edge(WireEdge {
            db,
            id,
            ty,
            src,
            dst,
            props,
        }) => WireCell::Edge(WireEdge {
            db: erase(*db, checked),
            id: *id,
            ty: ty.clone(),
            src: *src,
            dst: *dst,
            props: erase_map(props, own, leg, checked),
        }),
        WireCell::Path(WirePath { db, nodes, edges }) => WireCell::Path(WirePath {
            db: erase(*db, checked),
            nodes: nodes.clone(),
            edges: edges.clone(),
        }),
    }
}

fn erase_map(
    map: &std::collections::BTreeMap<String, grax_wire::WireCell>,
    own: grax_core::DatabaseId,
    leg: &str,
    checked: &mut usize,
) -> std::collections::BTreeMap<String, grax_wire::WireCell> {
    map.iter()
        .map(|(key, value)| (key.clone(), erase_cell(value, own, leg, checked)))
        .collect()
}

/// The comparison above is only as good as its refusals, so each place a database id can sit is
/// shown to be checked.
#[test]
fn the_pair_comparison_refuses_a_cell_naming_another_database() {
    use grax_wire::{WireCell, WireEdge, WireNode, WirePath};

    let own = grax_core::DatabaseId(1);
    let node = |db, props| {
        WireCell::Node(WireNode {
            db,
            id: grax_core::NodeId(1),
            labels: Vec::new(),
            props,
        })
    };
    let edge = |db, props| {
        WireCell::Edge(WireEdge {
            db,
            id: grax_core::EdgeId(1),
            ty: "KNOWS".to_string(),
            src: grax_core::NodeId(1),
            dst: grax_core::NodeId(2),
            props,
        })
    };
    let path = |db| {
        WireCell::Path(WirePath {
            db,
            nodes: vec![grax_core::NodeId(1)],
            edges: Vec::new(),
        })
    };
    let map = |cell| std::collections::BTreeMap::from([("k".to_string(), cell)]);
    // Every place an entity can sit, around the one entity carrying `db`.
    let shapes = |db| {
        [
            node(db, Default::default()),
            edge(db, Default::default()),
            path(db),
            WireCell::List(vec![node(db, Default::default())]),
            WireCell::Map(map(edge(db, Default::default()))),
            node(own, map(path(db))),
            edge(own, map(node(db, Default::default()))),
            WireCell::List(vec![WireCell::Map(map(WireCell::List(vec![path(db)])))]),
        ]
    };
    let erase = |cell: WireCell| {
        let projection = CanonicalProjection::from_rows(&["c".to_string()], &[vec![cell]]);
        erase_database_id(std::slice::from_ref(&projection), own, "probe")
    };

    for (index, cell) in shapes(own).into_iter().enumerate() {
        assert_eq!(
            erase(cell),
            erase(shapes(own)[index].clone()),
            "shape {index} with its own id must be accepted"
        );
    }
    for (index, cell) in shapes(grax_core::DatabaseId(2)).into_iter().enumerate() {
        let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| erase(cell)));
        assert!(
            refused.is_err(),
            "shape {index} with a foreign id was accepted"
        );
    }
    let nothing_to_check =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| erase(WireCell::Int(1))));
    assert!(
        nothing_to_check.is_err(),
        "a leg with no entity cell was accepted"
    );
}

/// An [`grax_cli::ObservationSink`] that records one [`CanonicalProjection`] per observation.
///
/// The sink is *moved* into [`grax_cli::ObservationTap::new`], so shared state is the only way to
/// read results back out. Note that `ObservationTap` isolates a panicking sink (sub-slice 7a, Pass
/// P5), so an assertion made *inside* this sink would be swallowed rather than failing the test --
/// every assertion about recorded content therefore belongs in the test body.
#[derive(Clone, Default)]
struct ProjectionRecorder {
    recorded: std::sync::Arc<std::sync::Mutex<Vec<CanonicalProjection>>>,
}

impl grax_cli::ObservationSink for ProjectionRecorder {
    fn observe_table(&mut self, presentation: &grax_cli::TablePresentation) {
        self.recorded
            .lock()
            .expect("the projection recorder mutex is never poisoned by this test")
            .push(CanonicalProjection::from_table(presentation));
    }

    fn observe_rows(&mut self, columns: &[String], rows: &[Vec<grax_wire::WireCell>]) {
        self.recorded
            .lock()
            .expect("the projection recorder mutex is never poisoned by this test")
            .push(CanonicalProjection::from_rows(columns, rows));
    }
}

/// Build a one-column table observation from `(text, wire)` pairs, one row each.
fn table_observation(
    column: &str,
    cells: &[(&str, grax_wire::WireCell)],
    elapsed_millis: u64,
) -> grax_cli::TablePresentation {
    grax_cli::TablePresentation {
        columns: vec![column.to_string()],
        rows: cells
            .iter()
            .map(|(text, wire)| {
                vec![grax_cli::PresentedCell {
                    text: (*text).to_string(),
                    wire: wire.clone(),
                }]
            })
            .collect(),
        elapsed: std::time::Duration::from_millis(elapsed_millis),
    }
}

/// Elapsed is excluded from the relation -- and the control half proves that exclusion is not simply
/// "the projection ignores everything".
#[test]
fn the_projection_ignores_elapsed_but_not_cells() {
    let fast = table_observation("n", &[("1", grax_wire::WireCell::Int(1))], 1);
    let slow = table_observation("n", &[("1", grax_wire::WireCell::Int(1))], 9_999);
    assert_eq!(
        CanonicalProjection::from_table(&fast),
        CanonicalProjection::from_table(&slow),
        "elapsed must not participate in the parity relation"
    );

    // Round-1 review finding 5: an earlier control changed the rendered text *and* the wire value, so
    // a projection that canonicalised text while ignoring `.wire` would also have passed it. Holding
    // the text identical isolates the wire cell as the thing that participates.
    let other_cell = table_observation("n", &[("1", grax_wire::WireCell::Int(2))], 1);
    assert_ne!(
        CanonicalProjection::from_table(&fast),
        CanonicalProjection::from_table(&other_cell),
        "a differing WIRE cell MUST project unequal even with identical text, or the elapsed \
         assertion above is vacuous"
    );
}

/// Rendered table text is excluded: only the wire value is canonical.
#[test]
fn the_projection_ignores_rendered_text() {
    let plain = table_observation("n", &[("1", grax_wire::WireCell::Int(1))], 5);
    let decorated = table_observation("n", &[("  1  ", grax_wire::WireCell::Int(1))], 5);
    assert_eq!(
        CanonicalProjection::from_table(&plain),
        CanonicalProjection::from_table(&decorated),
        "rendered cell text must not participate; only the wire value is canonical"
    );
}

/// The two observation shapes meet: an embedded table observation and the equivalent machine rows
/// project to the same value. This is the relation's whole purpose.
#[test]
fn table_and_machine_projections_agree_on_the_same_logical_rows() {
    let table = table_observation(
        "n",
        &[
            ("1", grax_wire::WireCell::Int(1)),
            ("2", grax_wire::WireCell::Int(2)),
        ],
        42,
    );
    let machine_columns = vec!["n".to_string()];
    let machine_rows = vec![
        vec![grax_wire::WireCell::Int(1)],
        vec![grax_wire::WireCell::Int(2)],
    ];

    assert_eq!(
        CanonicalProjection::from_table(&table),
        CanonicalProjection::from_rows(&machine_columns, &machine_rows),
        "the table and machine shapes must project to the same canonical value"
    );
}

/// Row order is part of the claim, so it is asserted rather than assumed.
#[test]
fn the_projection_preserves_row_order() {
    let ascending = table_observation(
        "n",
        &[
            ("1", grax_wire::WireCell::Int(1)),
            ("2", grax_wire::WireCell::Int(2)),
        ],
        0,
    );
    let descending = table_observation(
        "n",
        &[
            ("2", grax_wire::WireCell::Int(2)),
            ("1", grax_wire::WireCell::Int(1)),
        ],
        0,
    );
    assert_ne!(
        CanonicalProjection::from_table(&ascending),
        CanonicalProjection::from_table(&descending),
        "row order must participate in the relation"
    );
}

/// A [`grax_cli::RenderSource`] that denies catalog acquisition. Node/edge lookups succeed-as-absent,
/// so the ONLY thing this fixture withholds is the catalog.
struct CatalogDeniedSource;

impl grax_cli::RenderSource for CatalogDeniedSource {
    fn catalog(&self) -> Result<Box<dyn grax_storage::Catalog + '_>, grax_cli::RenderError> {
        Err(grax_cli::RenderError::Storage(
            grax_storage::StorageError::Io("catalog denied by the test fixture".to_string()),
        ))
    }

    fn node(
        &self,
        _id: grax_core::NodeId,
    ) -> Result<Option<grax_core::NodeSnapshot>, grax_cli::RenderError> {
        Ok(None)
    }

    fn edge(
        &self,
        _id: grax_core::EdgeId,
    ) -> Result<Option<grax_core::EdgeSnapshot>, grax_cli::RenderError> {
        Ok(None)
    }
}

/// Landed contract 1 (AC7b-5, second sentence): the non-hydrating materializer needs **no records**
/// for a path, and the hydrating one does.
///
/// `materialize_wire_rows` never hydrates a path's node/edge records — a `WirePath` carries only ids
/// and `grax_wire::convert_value` needs no record to exist for them. So a path naming records that
/// were never created succeeds there and fails in `materialize_table`.
///
/// **Scope, stated precisely** (rounds 1 and 2 both found this test's name claiming more than it
/// proves). Together with its sibling below, this pins the two landed behavioral distinctions AC7b-5
/// asks be *retained*. It does **not** establish the absence of a call edge for all inputs: a
/// conditional implementation — say, a `materialize_table` that delegates to `materialize_wire_rows`
/// only for path-bearing results and then hydrates — passes both fixtures. That claim is universally
/// quantified over inputs and no finite set of fixtures can establish it; AC7b-5 does not ask for it,
/// and neither test is named for it any more.
#[test]
fn the_wire_materializer_needs_no_records_for_a_path() {
    let (_guard, db) = phase6_temp_db("materializer-split-wire");

    let dangling = grax_core::ResultCell::Path(grax_core::PathSnapshot {
        db: db.database_id(),
        nodes: vec![grax_core::NodeId(9_999_001), grax_core::NodeId(9_999_002)],
        edges: vec![grax_core::EdgeId(9_999_003)],
    });
    let result = grax_query::ResultSet {
        columns: vec!["p".to_string()],
        rows: vec![vec![dangling]],
    };

    let wire = grax_cli::materialize_wire_rows(&result, db.storage());
    assert!(
        wire.is_ok(),
        "landed contract: the non-hydrating materializer does not need the path's records to exist. \
         A failure here means that contract regressed — by delegation to the hydrating path or by \
         independently hydrating; this fixture does not distinguish which. Got: {:?}",
        wire.err()
    );
    // Matched exactly rather than `is_err()`: the landed contract is that hydration fails on the
    // MISSING NODE specifically, not merely that something went wrong.
    match grax_cli::materialize_table(&result, std::time::Duration::from_millis(0), db.storage())
        .err()
    {
        Some(grax_cli::MachineRenderError::Render(err)) => match *err {
            grax_cli::RenderError::InvalidPath(grax_cli::PathRenderError::MissingNode(id)) => {
                assert_eq!(
                    id,
                    grax_core::NodeId(9_999_001),
                    "hydration must fail on the first missing node of the seeded path"
                );
            }
            other => panic!("expected a MissingNode path-hydration failure, got {other:?}"),
        },
        other => panic!("expected a MissingNode path-hydration failure, got {other:?}"),
    }
}

/// Landed contract 2 (AC7b-5, second sentence): the hydrating materializer acquires **no catalog**
/// for scalar-only rows, and the non-hydrating one acquires it unconditionally.
///
/// The two contracts separate the opposite way round from the sibling above, which is why both exist.
/// `materialize_wire_rows` calls `build_resolver`, which acquires the catalog **unconditionally**
/// (`machine_render.rs:101`) before inspecting which ids were referenced, so it needs one even for
/// scalar-only rows. `materialize_table`'s scalar arm builds an empty `OwnedEntityNames` and never
/// touches the catalog (`presentation.rs:115-121`); only its Node/Edge arms acquire one.
///
/// See the sibling's doc comment for what this pair does and does not establish.
#[test]
fn the_hydrating_materializer_needs_no_catalog_for_scalar_rows() {
    let result = grax_query::ResultSet {
        columns: vec!["n".to_string()],
        rows: vec![vec![grax_core::ResultCell::Value(grax_core::Value::Int(1))]],
    };
    let denied = CatalogDeniedSource;

    let table = grax_cli::materialize_table(&result, std::time::Duration::from_millis(0), &denied);
    assert!(
        table.is_ok(),
        "landed contract: the hydrating materializer acquires no catalog for scalar-only rows. A \
         failure here means that contract regressed — by delegation to the non-hydrating path or by \
         independently acquiring one; this fixture does not distinguish which. Got: {:?}",
        table.err()
    );

    // Matched exactly: the failure must be the DENIED CATALOG surfacing, not some other error that
    // would make this fixture pass for the wrong reason.
    match grax_cli::materialize_wire_rows(&result, &denied).err() {
        Some(grax_cli::MachineRenderError::Storage(grax_storage::StorageError::Io(message))) => {
            assert_eq!(
                message, "catalog denied by the test fixture",
                "the wire materializer must surface this fixture's own catalog denial"
            );
        }
        other => panic!("expected the fixture's catalog denial to surface, got {other:?}"),
    }
}

// ===========================================================================================
// Pass P4, Story 6 (AC7b-2): the production HTTP CLI-connect leg.
// ===========================================================================================

/// What one connect-leg invocation produced.
///
/// Carries projections **as the comparison currency**: parity compares logical values, and the spec
/// keeps table strings out of parity entirely.
///
/// `out`/`err` are carried too. **No parity assertion may read them**, but two other uses are
/// legitimate and in use: `err` in failure diagnostics, and `out` as the only available evidence that
/// a rendering control such as `:timing` actually took effect (see
/// `timing_selection_does_not_reach_the_canonical_projection`).
struct LegOutcome {
    exit: std::process::ExitCode,
    out: String,
    err: String,
    projections: Vec<CanonicalProjection>,
    /// The prefix of this leg's script that `execute_piped` **actually consumed**, read back from the
    /// cursor's own final position after the call returns.
    ///
    /// Round-1 review finding 3: an earlier field held the bytes *handed to* the cursor. Both legs
    /// call one deterministic helper with the same constant, so comparing those was structurally true
    /// by inspection and observed nothing. The consumed prefix is genuine evidence — it differs if
    /// either leg stops reading early, which equal input buffers cannot show.
    consumed_bytes: Vec<u8>,
    /// Each statement's own rendered output block, in order. Added for Pass P7, Story 10's NDJSON
    /// pair, which needs per-statement boundaries `out`'s single concatenated string cannot give
    /// without re-deriving them by counting newlines.
    out_lines: Vec<String>,
}

/// Run `script` against a real `grax-server` over a real loopback socket, through the real CLI.
///
/// Retained for Story 7, which must call this rather than replace it. Every leg of the path is
/// production code: `Phase6Server` (P2's owner, P3's teardown) serves the production router over an
/// OS-assigned port; the target is produced by the **real** `grax_cli::parse_args` from a
/// `connect <url>` argv rather than hand-constructing `TargetSpec::Connect`; and the statements run
/// through `grax_cli::execute_piped`. No hand-authored reply, no response stub, no spawned binary,
/// and no `grax-cli` -> `grax-server` dependency (the edge stays dev-only, enforced by P1's manifest
/// test and `cargo xtask feature-policy`).
///
/// **This discharges the real-execution obligation P1 deferred**: P1 bound `execute_piped` only as a
/// typed `fn` pointer, opening no database and running no statement, and Story 3 used only a raw
/// `GET /health`.
///
/// Output format is selected the production way, by the caller putting `:format json` (or `ndjson`)
/// at the head of `script`. There is no format parameter because `FormatSelection` is `pub(crate)` --
/// and routing through the meta-command exercises more of the real path anyway.
fn connect_leg(
    fixture: &LineageFixture,
    remote_db_path: &std::path::Path,
    script: &str,
    test: &str,
) -> LegOutcome {
    let db = fixture
        .open(remote_db_path)
        .expect("open the remote database");
    // Capped at the CLI's own 1 MiB `MAX_RESPONSE_BYTES` (`remote_backend.rs:50`) rather than the
    // server's 10 MiB default. The CLI rejects an oversized `Content-Length` *before reading any
    // body*, so with the default cap a 1-10 MiB SUCCESSFUL response would be refused unread. Matching
    // the caps removes that gap for every response `max_response_bytes` governs. It does NOT cover
    // error envelopes, which that setting deliberately exempts — see the ordering note below, which
    // states exactly what is and is not guaranteed. (1 MiB is well above
    // `grax_wire::MIN_RESPONSE_BYTES`, so the configuration still validates.)
    let cfg = HttpConfig {
        max_response_bytes: 1024 * 1024,
        ..HttpConfig::default()
    };
    let mut server = Phase6Server::start_with_config(db.clone(), cfg, test);

    let url = format!("http://{}", server.addr);
    let parsed = grax_cli::parse_args(
        ["connect", url.as_str()]
            .into_iter()
            .map(std::ffi::OsString::from),
    );
    let target = match parsed {
        grax_cli::ParsedArgs::Ready { target, .. } => target,
        _ => panic!("{test}: the real parser must yield a Ready connect target for {url}"),
    };

    // Two separate guarantees, stated separately because rounds 2 and 3 both caught them being
    // conflated into one universal:
    //
    // 1. ORDERING, unconditional: shutdown is signalled strictly after `execute_piped` returns, never
    //    concurrently from this thread. True on every path, including failures.
    // 2. CONSUMPTION, conditional: the CLI reads the whole body for any response governed by
    //    `max_response_bytes`, which the matched cap above keeps within the CLI's limit. NOT
    //    universal -- that setting exempts error envelopes (`http.rs:332`) and `error_response`
    //    serialises an optional partial PROFILE plan uncapped (`http.rs:943`), so a sufficiently wide
    //    failing response could still be refused on `Content-Length` before its body is read. No
    //    script this helper runs produces one.
    let outcome = run_leg(target, script);

    server
        .shutdown_and_join()
        .unwrap_or_else(|e| panic!("{test}: the server thread reported a failure: {e}"));

    outcome
}

/// Run `script` through the production piped entry against `target`, recording output and canonical
/// projections.
///
/// Shared by [`connect_leg`] and [`embedded_leg`] so that AC7b-1's "identical script bytes" is a
/// property of the **code shape** rather than of two literals being kept in sync by hand: both legs
/// build their reader from this one expression. [`leg_script_bytes`] exposes it so a test can also
/// assert the property observably.
fn run_leg(target: grax_cli::TargetSpec, script: &str) -> LegOutcome {
    let recorder = ProjectionRecorder::default();
    let tap = grax_cli::ObservationTap::new(recorder.clone());
    let mut out = RecordingOutput::default();
    let script_bytes = leg_script_bytes(script);
    let mut reader = std::io::Cursor::new(script_bytes.clone());

    let exit = grax_cli::execute_piped(target, &mut reader, &mut out, &tap);
    // What the entry actually read, not what it was offered.
    let consumed_bytes = script_bytes[..reader.position() as usize].to_vec();

    let projections = std::mem::take(
        &mut *recorder
            .recorded
            .lock()
            .expect("the projection recorder mutex is never poisoned by this test"),
    );
    LegOutcome {
        exit,
        out: out.out,
        err: out.err,
        projections,
        consumed_bytes,
        out_lines: out.out_lines,
    }
}

/// The exact bytes a leg feeds the piped entry. One definition, so both legs are byte-identical.
fn leg_script_bytes(script: &str) -> Vec<u8> {
    format!("{script}\n:quit\n").into_bytes()
}

/// The embedded half of a pair: the production piped entry against a local database.
///
/// The target comes from the **real** `grax_cli::parse_args` on an `open <path>` argv, mirroring
/// [`connect_leg`]'s use of the parser for `connect <url>`, so neither leg hand-constructs a
/// `TargetSpec`.
fn embedded_leg(db_path: &std::path::Path, script: &str, test: &str) -> LegOutcome {
    let parsed = grax_cli::parse_args(
        [
            std::ffi::OsString::from("open"),
            std::ffi::OsString::from(db_path),
        ]
        .into_iter(),
    );
    let target = match parsed {
        grax_cli::ParsedArgs::Ready { target, .. } => target,
        _ => panic!("{test}: the real parser must yield a Ready open target for {db_path:?}"),
    };
    run_leg(target, script)
}

/// The retained contract: one statement crosses the real socket, HTTP parser/router, service, query
/// engine, wire encoder, CLI transport, consumer decoder, and presentation boundary.
///
/// Deliberately **not** a fourth backend x format parity execution -- there is no embedded comparison
/// here, which the division explicitly requires this test not have. The query is trivial on purpose;
/// the matrix is Story 8's.
#[test]
fn the_connect_leg_crosses_the_real_http_stack() {
    let fixture = LineageFixture::seed("connect-leg");
    let remote = fixture.seed.path.clone();

    let outcome = connect_leg(&fixture, &remote, "RETURN 1;", "connect-leg");

    assert_eq!(
        outcome.exit,
        std::process::ExitCode::SUCCESS,
        "the connect leg must exit successfully; stderr was: {:?}",
        outcome.err
    );
    assert_eq!(
        outcome.projections.len(),
        1,
        "exactly one tabular observation must be recorded, got: {:?}",
        outcome.projections
    );
    // A remote result reaches `observe_rows` for EVERY format -- only an embedded table result builds
    // an owned `TablePresentation` -- so this projection came through the machine shape.
    assert_eq!(
        outcome.projections[0],
        CanonicalProjection::from_rows(&["expr".to_string()], &[vec![grax_wire::WireCell::Int(1)]]),
        "the remote leg must deliver the real engine's answer, rendered: {:?}",
        outcome.out
    );
}

// ===========================================================================================
// Sub-slice 4b Pass 2 (Story 6): plan-conditional default Caps at the real server dispatch path.
// ===========================================================================================

/// Proves `read_executor.rs`'s AND `writer.rs`'s new `dispatched.default_caps()` call (computed via
/// `grax_query::default_caps_for` against an `ApplyUnwind`-containing plan) does not panic or
/// otherwise misbehave when exercised end-to-end through the real HTTP stack -- one statement per
/// site: a **`PROFILE`-wrapped read** stays Read-class but carries a modifier, which
/// `service.rs`'s own `(StatementClass::Read, true)` routing sends to `execute_dispatch_read_
/// parsed_registered`, `read_executor.rs`'s actual dispatch call site (round-1 review finding: a
/// *bare* read has no modifier and routes to `execute_read_parsed_registered` instead, which
/// reaches `drive_chunked_read` and so still exercises Story 5's changed `producer.rs` streaming
/// helper -- but never Story 6's new `read_executor.rs` dispatch-accessor site specifically, which
/// is what this test targets). A `PROFILE`-wrapped write
/// is a Write-class statement WITH a modifier, which `service.rs`'s own routing sends to
/// `writer.rs`'s `WriterJobKind::Dispatch` arm specifically. This harness's raw script interface
/// has no parameter-binding mechanism, so `$rows` can never actually be supplied here -- and
/// `collect_params_op` pre-validates the generator's own source parameter ahead of compilation, so
/// the statement fails on the missing parameter before any cap is consulted. That is why this
/// assertion survived sub-slice 4b Pass 6 activating the compiler arm unchanged: no caps value
/// could produce a different outcome via this harness regardless. The missing-parameter case still fully exercises both new call sites through the
/// real dispatch path, surfacing the already-correct, pre-existing `ExecError::UnknownParameter`
/// twice -- proving no new-caps-related regression at either site.
#[test]
fn a_remote_unwind_statement_is_handled_without_panicking_through_the_real_dispatch_path() {
    let fixture = LineageFixture::seed("unwind-default-caps");
    let remote = fixture.seed.path.clone();

    // Two statements, one script: the `PROFILE`-wrapped read exercises `read_executor.rs`'s new
    // dispatch call site (`service.rs`'s own `(StatementClass::Read, true)` routing); the
    // `PROFILE`-wrapped write routes to `writer.rs`'s `WriterJobKind::Dispatch` arm specifically
    // (`service.rs`'s own `(StatementClass::Write, true)` routing) -- exercising Story 6's *other*
    // new call site.
    let outcome = connect_leg(
        &fixture,
        &remote,
        "PROFILE UNWIND $rows AS r RETURN r;\nPROFILE UNWIND $rows AS r CREATE (n:Person {name: r});",
        "unwind-default-caps",
    );

    assert_eq!(
        outcome.exit,
        std::process::ExitCode::FAILURE,
        "a statement referencing an unsupplied $rows must fail, not succeed or panic; stdout was: \
         {:?}",
        outcome.out
    );
    assert_eq!(
        outcome.err.matches("UnknownParameter").count(),
        2,
        "expected the pre-existing ExecError::UnknownParameter classification from both the read \
         and the PROFILE-write statement, got: {:?}",
        outcome.err
    );
}

// ===========================================================================================
// Pass P5, Story 7 (AC7b-1): the named minimal table same-lineage pair.
// ===========================================================================================

/// The shared pair script. Format and timing are selected through **real CLI meta-commands** rather
/// than a test-side parameter — the pair must go through real CLI controls, and `FormatSelection` is
/// `pub(crate)` so a parameter is not expressible anyway.
///
/// Pass P6 (Story 8, AC7b-3) extended this from a single scalar statement to the frozen
/// statement-to-result-family inventory defined just below. Every entry is one
/// statement; ordering is deterministic throughout (`ORDER BY` on every multi-row result, `WITH …
/// ORDER BY` before every `collect`), so neither backend is ever post-sorted or rewritten. No two
/// disconnected `MATCH` clauses appear — joins are forbidden in v1 — so every multi-entity statement
/// uses a connected `(a)-[r]->(b)` pattern.
///
/// Still **additive**: further statements append here without restructuring the pair test, which
/// compares whole projection vectors anchored on the first element (P5).
/// The frozen inventory's 15 statement bodies, with NO leading format/timing control.
///
/// Factored out for Pass P7, Story 10 (round-1 review finding): an earlier version of
/// `NDJSON_SCRIPT` hand-duplicated these same 15 statements verbatim, so its block-count check
/// caught a missing statement but not a SUBSTITUTED one -- changing any statement after the first in
/// only the NDJSON copy would have passed both `embedded_remote_parity` (table format, unaffected)
/// and `embedded_remote_ndjson_parity` (comparing two legs that silently ran different content from
/// each other -- exactly the unbounded-content class this sub-slice spent five rounds closing in P6).
/// `PAIR_SCRIPT` and `NDJSON_SCRIPT` now both build from this ONE definition, differing only in their
/// leading control prefix, so the two scripts cannot drift.
macro_rules! pair_statements_body {
    () => {
        concat!(
            // 1: scalar int (P5's anchor, retained).
            "RETURN 1 AS value;\n",
            // 2: scalar float/bool/string/null.
            "RETURN 1.5 AS f, true AS b, 'x' AS s, null AS n;\n",
            // 3: multi-row ordinary values, explicitly ordered.
            "MATCH (n:Person) RETURN n.name AS name ORDER BY name;\n",
            // 4: plain runtime list.
            "RETURN [1, 2, 3] AS nums;\n",
            // 5: plain NESTED runtime list.
            "RETURN [[1, 2], [3]] AS nested;\n",
            // 6: node result.
            "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a AS node;\n",
            // 7: edge result.
            "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN r AS edge;\n",
            // 8: flat entity-bearing list literal.
            "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN [a, b] AS pair;\n",
            // 9: nested entity-bearing list literal.
            "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN [[a], [b]] AS nested_pair;\n",
            // 10: mixed node+edge list.
            "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN [a, r, b] AS mixed;\n",
            // 11: ordered collect(node).
            "MATCH (n:Person) WITH n ORDER BY n.name RETURN collect(n) AS nodes;\n",
            // 12: ordered collect(edge).
            "MATCH (a:Person)-[r:KNOWS]->(b:Person) WITH r ORDER BY id(r) RETURN collect(r) AS edges;\n",
            // 13: plain map via properties().
            "MATCH (n:Person) WHERE n.name = 'Grace' RETURN properties(n) AS props;\n",
            // 14: nested map via properties() -- Ada's map includes the seeded `profile` list-of-map
            // entry. `n.profile` cannot be written directly: PROFILE is a lexer keyword (used by
            // `:profile <query>`) and the v1 grammar has no quoted-identifier escape, so the nested
            // value is reached only through the whole-map accessor. This also folds in what an
            // earlier draft statement (`n.profile`) tried and failed to reach directly -- see the
            // plan's deviation ledger.
            "MATCH (n:Person) WHERE n.name = 'Ada' RETURN properties(n) AS props;\n",
            // 15: row-returning Write, per-statement auto-commit.
            "CREATE (t:Temp {k: 1}) RETURN t AS created;"
        )
    };
}

const PAIR_SCRIPT: &str = concat!(":format table\n:timing off\n", pair_statements_body!());

/// The number of statements in [`PAIR_SCRIPT`] that produce a tabular observation — one per row of
/// the frozen inventory.
///
/// Kept in sync with the script by `the_matrix_covers_every_declared_result_family`'s COUNT check,
/// which catches a statement silently failing to observe, or the script gaining/losing a statement.
/// It is the per-statement shape assertions in that same test — not this count — that catch one
/// statement being replaced by a different one of the same cardinality; the count alone cannot.
///
/// 15, not 16: a 16th statement querying `n.profile` directly to reach the seeded nested
/// list-of-map is not expressible -- `PROFILE` is a lexer keyword (used by `:profile <query>`)
/// and the v1 grammar has no quoted-identifier escape -- so statement 14's
/// `properties(n)` call reaches that seeded value through the map accessor
/// instead.
const PAIR_SCRIPT_STATEMENT_COUNT: usize = 15;

/// The leading control block used by the pair script, and the same block with timing flipped.
const PAIR_CONTROL_PREFIX: &str = ":format table\n:timing off\n";
const PAIR_CONTROL_PREFIX_TIMING_ON: &str = ":format table\n:timing on\n";

/// The body of the timing-control probe — **deliberately not [`PAIR_SCRIPT`]**.
///
/// Round-4 review finding: the timing test witnesses its control with
/// `!out.contains("Elapsed")`, which couples it to every byte of rendered query content. Sharing
/// `PAIR_SCRIPT` therefore meant a future Story 8 statement as ordinary as
/// `RETURN 'Elapsed' AS marker;` would fail the test even though timing-off worked correctly, and
/// even though both projection vectors agreed — contradicting this pass's promise that appended
/// statements need no restructuring.
///
/// Rounds 2 and 4 both offered a dedicated minimal script as the alternative; round 2 I derived from
/// `PAIR_SCRIPT` instead, and the derivation acquired its own coupling. A fixed private body
/// decouples the two entirely: appending to `PAIR_SCRIPT` cannot affect this test, and this body is
/// short enough to verify by inspection that it renders no `Elapsed` of its own.
const TIMING_PROBE_BODY: &str = "RETURN 1 AS value;";

/// Where a database can be copied, the pair runs over two **independent files of one lineage** — not
/// two unrelated databases, which ADR-043/045 would give distinct UUIDs and which would make
/// entity-bearing cells falsely unequal. Where it cannot, [`assert_pair_parity`] accounts for the
/// two ids instead.
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn the_pair_uses_two_independent_copies_of_one_lineage() {
    let mut fixture = LineageFixture::seed("pair-lineage");
    let first = fixture.copy_to("pair-lineage-a");
    let second = fixture.copy_to("pair-lineage-b");

    assert_ne!(first, second, "the two legs must run over different files");

    for (path, which) in [(&first, "first"), (&second, "second")] {
        let db = fixture.open(path).expect("open a pair copy");
        assert_eq!(
            db.database_id(),
            fixture.lineage,
            "the {which} copy must carry the seed's lineage UUID"
        );
        drop(db);
    }
}

/// `:timing off` is a *rendering* control and cannot reach the canonical projection, which never reads
/// `elapsed`. Story 5 proved that over hand-built `TablePresentation`s; this pins it through the real
/// CLI control, end to end.
///
/// Round-1 review finding 2: comparing two projections alone did NOT prove the control worked — the
/// projection discards `elapsed` by definition, so the comparison also passed if both meta-commands
/// were ignored, if both runs stayed timing-on, or if timing handling became a no-op. The rendered
/// output is therefore checked first, to establish that the two runs genuinely differ in timing
/// behavior, and only then that the projections agree regardless. `grax-cli`'s own tests use this same
/// `Elapsed` marker (`embedded_backend.rs:383,403`).
#[test]
fn timing_selection_does_not_reach_the_canonical_projection() {
    let fixture = LineageFixture::seed("pair-timing");
    // The probe only reads, so both runs can use the one database.
    let path = fixture.seed.path.clone();

    // Both scripts share one fixed body and differ ONLY in the leading control block, so the two runs
    // are identical apart from the property under test. Independent of `PAIR_SCRIPT` — see
    // `TIMING_PROBE_BODY` for why this test must not share it.
    let timing_off_script = format!("{PAIR_CONTROL_PREFIX}{TIMING_PROBE_BODY}");
    let timing_on_script = format!("{PAIR_CONTROL_PREFIX_TIMING_ON}{TIMING_PROBE_BODY}");
    assert!(
        !TIMING_PROBE_BODY.contains("Elapsed"),
        "the probe body must not render an `Elapsed` of its own, or the witness below is unsound"
    );

    let off = embedded_leg(&path, &timing_off_script, "pair-timing-off");
    let on = embedded_leg(&path, &timing_on_script, "pair-timing-on");

    assert_eq!(
        off.exit,
        std::process::ExitCode::SUCCESS,
        "the timing-off run must succeed; stderr: {:?}",
        off.err
    );
    assert_eq!(
        on.exit,
        std::process::ExitCode::SUCCESS,
        "the timing-on run must succeed; stderr: {:?}",
        on.err
    );

    // The control demonstrably took effect: without this the projection comparison below is satisfied
    // by two identical timing-on runs.
    assert!(
        !off.out.contains("Elapsed"),
        "`:timing off` must suppress the elapsed footer, got: {:?}",
        off.out
    );
    assert!(
        on.out.contains("Elapsed"),
        "`:timing on` must render the elapsed footer, got: {:?}",
        on.out
    );

    // And the projections are indifferent to it — every one, in order, so this scales with the script.
    assert!(
        !off.projections.is_empty(),
        "the timing-off leg must record at least one observation"
    );
    assert_eq!(
        off.projections, on.projections,
        "the timing selection must not reach any canonical projection"
    );
}

// ===========================================================================================
// Pass P6, Story 8 (AC7b-3): the complete query-reachable recursive and identity matrix.
// ===========================================================================================

/// Every declared family, individually pinned by shape and content -- not by count.
///
/// Round-1 review finding 1: an earlier version asserted only `projections.len() == 15` and success.
/// That is a cardinality guard, not a shape proof: replacing the nested-map statement with another
/// scalar, duplicating a family, or returning an empty `collect` would leave it green. This asserts
/// the actual `WireCell` shape each statement's own family requires, matched against
/// `fixture.seeded` ids from the real seed rather than hand-picked values, so a family silently
/// degrading (e.g. `collect(n)` returning zero entities) fails here.
#[test]
fn the_matrix_covers_every_declared_result_family() {
    use grax_wire::WireCell::{Float, Int, List, Map, Node, Null, Str};

    let fixture = LineageFixture::seed("matrix-coverage");
    let embedded_path = fixture.seed.path.clone();
    let seeded = fixture.seeded;

    let embedded = embedded_leg(&embedded_path, PAIR_SCRIPT, "matrix-coverage");
    assert_eq!(
        embedded.exit,
        std::process::ExitCode::SUCCESS,
        "every statement in the frozen inventory must succeed; stderr: {:?}",
        embedded.err
    );
    assert_eq!(
        embedded.projections.len(),
        PAIR_SCRIPT_STATEMENT_COUNT,
        "the observed projection count must match the frozen inventory exactly"
    );
    let p = &embedded.projections;

    // Round-4 review finding 1: statements 1-5's `rows` comparisons already pin row count, row width,
    // ordering, and cells -- but never `columns`. Renaming any of `value`/`f,b,s,n`/`name`/`nums`/
    // `nested` would drift from the frozen inventory while every other assertion stayed green.
    assert_eq!(
        p[0].columns,
        vec!["value".to_string()],
        "statement 1 columns"
    );
    assert_eq!(
        p[1].columns,
        vec![
            "f".to_string(),
            "b".to_string(),
            "s".to_string(),
            "n".to_string()
        ],
        "statement 2 columns"
    );
    assert_eq!(
        p[2].columns,
        vec!["name".to_string()],
        "statement 3 columns"
    );
    assert_eq!(
        p[3].columns,
        vec!["nums".to_string()],
        "statement 4 columns"
    );
    assert_eq!(
        p[4].columns,
        vec!["nested".to_string()],
        "statement 5 columns"
    );

    // 1: scalar int.
    assert_eq!(p[0].rows, vec![vec![Int(1)]], "statement 1 (scalar int)");
    // 2: scalar float/bool/string/null.
    assert_eq!(
        p[1].rows,
        vec![vec![
            Float(1.5),
            grax_wire::WireCell::Bool(true),
            Str("x".into()),
            Null
        ]],
        "statement 2 (scalar float/bool/string/null)"
    );
    // 3: multi-row ordinary values, ordered -- Ada before Grace by name.
    assert_eq!(
        p[2].rows,
        vec![vec![Str("Ada".into())], vec![Str("Grace".into())]],
        "statement 3 (multi-row, ordered)"
    );
    // 4: plain runtime list.
    assert_eq!(
        p[3].rows,
        vec![vec![List(vec![Int(1), Int(2), Int(3)])]],
        "statement 4 (plain list)"
    );
    // 5: plain NESTED runtime list.
    assert_eq!(
        p[4].rows,
        vec![vec![List(vec![
            List(vec![Int(1), Int(2)]),
            List(vec![Int(3)])
        ])]],
        "statement 5 (plain nested list)"
    );
    // Statements 6-15 all produce exactly one row of exactly one named column. Round-3 review
    // finding 1: indexing straight to `rows[0][0]` checks that ONE cell's content but never the
    // projection's own shape -- so a statement gaining an extra column, an extra row, or an extra
    // cell in its one row passed unnoticed. This is the same gap that let a leaked extra column on
    // statement 14 (`, n.name AS extra`) go undetected in round 2's own self-review; see this pass's
    // deviation ledger. `single_cell` makes the shape check unconditional: it panics before any
    // caller's content assertion runs if the column name, row count, or row width is wrong.
    fn single_cell<'a>(
        projection: &'a CanonicalProjection,
        statement: &str,
        column: &str,
    ) -> &'a grax_wire::WireCell {
        assert_eq!(
            projection.columns,
            vec![column.to_string()],
            "{statement} must have exactly the one declared column"
        );
        assert_eq!(
            projection.rows.len(),
            1,
            "{statement} must produce exactly one row"
        );
        assert_eq!(
            projection.rows[0].len(),
            1,
            "{statement} row must have exactly one cell"
        );
        &projection.rows[0][0]
    }

    // 6: node result -- Ada, by seeded id.
    let node_matches = |cell: &grax_wire::WireCell, id: grax_core::NodeId| match cell {
        Node(n) => n.db == seeded_lineage(&fixture) && n.id == id,
        _ => false,
    };
    assert!(
        node_matches(single_cell(&p[5], "statement 6", "node"), seeded.first_node),
        "statement 6 (node result) must be Ada by seeded id, got {:?}",
        p[5]
    );
    // 7: edge result -- the seeded KNOWS edge.
    let edge_matches = |cell: &grax_wire::WireCell, id: grax_core::EdgeId| match cell {
        grax_wire::WireCell::Edge(e) => e.db == seeded_lineage(&fixture) && e.id == id,
        _ => false,
    };
    assert!(
        edge_matches(single_cell(&p[6], "statement 7", "edge"), seeded.edge),
        "statement 7 (edge result) must be the seeded KNOWS edge, got {:?}",
        p[6]
    );
    // 8: flat entity-bearing list literal -- [Ada, Grace].
    match single_cell(&p[7], "statement 8", "pair") {
        List(items) => {
            assert_eq!(
                items.len(),
                2,
                "statement 8 (flat entity list) must have 2 items"
            );
            assert!(
                node_matches(&items[0], seeded.first_node),
                "statement 8 item 0 must be Ada"
            );
            assert!(
                node_matches(&items[1], seeded.second_node),
                "statement 8 item 1 must be Grace"
            );
        }
        other => panic!("statement 8 (flat entity list) expected a List, got {other:?}"),
    }
    // 9: nested entity-bearing list literal -- [[Ada], [Grace]].
    match single_cell(&p[8], "statement 9", "nested_pair") {
        List(outer) => {
            assert_eq!(
                outer.len(),
                2,
                "statement 9 (nested entity list) must have 2 outer items"
            );
            match (&outer[0], &outer[1]) {
                (List(a), List(b)) => {
                    // Round-2 review finding 1: singleton size was unchecked, so an inner list
                    // carrying extra cells alongside the right entity would still have passed.
                    assert_eq!(a.len(), 1, "statement 9 [0] must be a singleton list");
                    assert_eq!(b.len(), 1, "statement 9 [1] must be a singleton list");
                    assert!(
                        node_matches(&a[0], seeded.first_node),
                        "statement 9 [0][0] must be Ada"
                    );
                    assert!(
                        node_matches(&b[0], seeded.second_node),
                        "statement 9 [1][0] must be Grace"
                    );
                }
                other => panic!("statement 9 expected two inner Lists, got {other:?}"),
            }
        }
        other => panic!("statement 9 (nested entity list) expected a List, got {other:?}"),
    }
    // 10: mixed node+edge list -- [Ada, KNOWS, Grace]. This is the row that exercises BOTH node and
    // edge identity together, closing round-1 finding 2's gap: the earlier identity proof never
    // varied `WireEdge`.
    match single_cell(&p[9], "statement 10", "mixed") {
        List(items) => {
            assert_eq!(
                items.len(),
                3,
                "statement 10 (mixed list) must have 3 items"
            );
            assert!(
                node_matches(&items[0], seeded.first_node),
                "statement 10 item 0 must be Ada"
            );
            assert!(
                edge_matches(&items[1], seeded.edge),
                "statement 10 item 1 must be the KNOWS edge"
            );
            assert!(
                node_matches(&items[2], seeded.second_node),
                "statement 10 item 2 must be Grace"
            );
        }
        other => panic!("statement 10 (mixed list) expected a List, got {other:?}"),
    }
    // 11: ordered collect(node) -- [Ada, Grace] by name.
    match single_cell(&p[10], "statement 11", "nodes") {
        List(items) => {
            assert_eq!(
                items.len(),
                2,
                "statement 11 (collect nodes) must collect both seeded nodes"
            );
            assert!(
                node_matches(&items[0], seeded.first_node),
                "statement 11 item 0 must be Ada"
            );
            assert!(
                node_matches(&items[1], seeded.second_node),
                "statement 11 item 1 must be Grace"
            );
        }
        other => panic!("statement 11 (collect nodes) expected a List, got {other:?}"),
    }
    // 12: ordered collect(edge) -- exactly the one seeded edge.
    match single_cell(&p[11], "statement 12", "edges") {
        List(items) => {
            assert_eq!(
                items.len(),
                1,
                "statement 12 (collect edges) must collect the one seeded edge"
            );
            assert!(
                edge_matches(&items[0], seeded.edge),
                "statement 12 item 0 must be the KNOWS edge"
            );
        }
        other => panic!("statement 12 (collect edges) expected a List, got {other:?}"),
    }
    // 13: plain map via properties() -- Grace has only `name`.
    match single_cell(&p[12], "statement 13", "props") {
        Map(map) => {
            assert_eq!(
                map.len(),
                1,
                "statement 13 (plain map) must have exactly Grace's one property"
            );
            assert_eq!(
                map.get("name"),
                Some(&Str("Grace".into())),
                "statement 13 name"
            );
        }
        other => panic!("statement 13 (plain map) expected a Map, got {other:?}"),
    }
    // 14: nested map via properties() -- Ada's `profile` entry is the seeded List[Map].
    match single_cell(&p[13], "statement 14", "props") {
        Map(map) => {
            // Round-2 review finding 1: outer map size was unchecked, so an extra property would
            // still have passed.
            assert_eq!(
                map.len(),
                2,
                "statement 14 (nested map) must have exactly Ada's two properties"
            );
            assert_eq!(
                map.get("name"),
                Some(&Str("Ada".into())),
                "statement 14 name"
            );
            match map.get("profile") {
                Some(List(items)) => match items.as_slice() {
                    [Map(nested)] => {
                        // Round-4 review finding 2: the innermost map was never bounded, so an extra
                        // decoded entry alongside `city`/`rank` would have passed despite the claim
                        // that the seeded recursive value's shape and content are pinned.
                        assert_eq!(
                            nested.len(),
                            2,
                            "statement 14 nested profile must have exactly the seed's two entries"
                        );
                        assert_eq!(
                            nested.get("city"),
                            Some(&Str("London".into())),
                            "statement 14 nested profile city"
                        );
                        assert_eq!(
                            nested.get("rank"),
                            Some(&Int(1)),
                            "statement 14 nested profile rank"
                        );
                    }
                    other => panic!("statement 14 profile list expected one Map, got {other:?}"),
                },
                other => panic!("statement 14 profile expected a List, got {other:?}"),
            }
        }
        other => panic!("statement 14 (nested map) expected a Map, got {other:?}"),
    }
    // 15: row-returning Write -- the newly created node, auto-committed.
    //
    // Round-2 review finding 1: checking only `n.db` against the seed's lineage let ANY node from
    // this database satisfy the assertion -- replacing this statement with
    // `MATCH (n:Person) RETURN n AS created` would still have passed, silently deleting the
    // row-returning Write family this row exists to prove. The label and property are the
    // statement's actual identifying content, so they are what is checked; `Temp`/`k` cannot come
    // from a seeded Person.
    match single_cell(&p[14], "statement 15", "created") {
        Node(n) => {
            assert_eq!(
                n.db,
                seeded_lineage(&fixture),
                "statement 15 (write result) must carry the SAME lineage as the seed"
            );
            assert_eq!(
                n.labels,
                vec!["Temp".to_string()],
                "statement 15 (write result) must carry exactly the created label"
            );
            // Round-3 review finding 1: checking only `props.get("k")` let an extra property (e.g.
            // `CREATE (t:Temp {k: 1, extra: 2})`) pass unnoticed. `single_cell` above now also closes
            // the sibling gap of an extra RETURNED column or row, which the removed standalone
            // `p[14].rows.len()` check did not: that checked only row count, never column count or
            // row width.
            assert_eq!(
                n.props.len(),
                1,
                "statement 15 (write result) must carry exactly the one created property"
            );
            assert_eq!(
                n.props.get("k"),
                Some(&Int(1)),
                "statement 15 (write result) must carry the created property"
            );
        }
        other => panic!("statement 15 (write result) expected a Node, got {other:?}"),
    }
}

/// The lineage UUID `fixture.seeded`-scoped helpers compare entity ids against.
fn seeded_lineage(fixture: &LineageFixture) -> grax_core::DatabaseId {
    fixture.lineage
}

/// AC7b-3's identity clause, proved rather than assumed: "database UUID plus node/edge ID is equal
/// inside every entity-bearing list cell". `WireNode`/`WireEdge` carry `db: DatabaseId` and `id`, both
/// derive `PartialEq`, and `WireCell`'s hand-written `PartialEq` recurses through `List`/`Map`. So two
/// entity-bearing projections must compare UNEQUAL when only identity differs -- if they compared
/// equal, the recursive derive would not be catching identity at all.
///
/// Round-1 review finding 2: an earlier version varied only ONE `WireNode`'s `DatabaseId`, inside one
/// flat list, and never touched `NodeId` or `WireEdge` at all. This now varies all four dimensions
/// (node UUID, node id, edge UUID, edge id), each an independent single-field mutation compared
/// against one shared equal-baseline control -- not four separate controls, corrected per round-2
/// review finding 2. The four mutations remain independently meaningful because each touches a
/// disjoint field, so none can mask another.
#[test]
fn entity_identity_participates_in_the_relation() {
    let node_a = grax_wire::WireNode {
        db: grax_core::DatabaseId(1),
        id: grax_core::NodeId(1),
        labels: vec!["Person".to_string()],
        props: std::collections::BTreeMap::new(),
    };
    let edge_a = grax_wire::WireEdge {
        db: grax_core::DatabaseId(1),
        id: grax_core::EdgeId(1),
        ty: "KNOWS".to_string(),
        src: grax_core::NodeId(1),
        dst: grax_core::NodeId(2),
        props: std::collections::BTreeMap::new(),
    };

    let project = |node: &grax_wire::WireNode, edge: &grax_wire::WireEdge| {
        CanonicalProjection::from_rows(
            &["cell".to_string()],
            &[vec![grax_wire::WireCell::List(vec![
                grax_wire::WireCell::Node(node.clone()),
                grax_wire::WireCell::Edge(edge.clone()),
            ])]],
        )
    };

    let baseline = project(&node_a, &edge_a);
    assert_eq!(
        baseline,
        project(&node_a, &edge_a),
        "identical entity-bearing projections must compare equal (non-vacuity control)"
    );

    let mut node_diff_db = node_a.clone();
    node_diff_db.db = grax_core::DatabaseId(2);
    assert_ne!(
        baseline,
        project(&node_diff_db, &edge_a),
        "differing NODE database UUID alone must break parity"
    );

    let mut node_diff_id = node_a.clone();
    node_diff_id.id = grax_core::NodeId(2);
    assert_ne!(
        baseline,
        project(&node_diff_id, &edge_a),
        "differing NODE id alone must break parity"
    );

    let mut edge_diff_db = edge_a.clone();
    edge_diff_db.db = grax_core::DatabaseId(2);
    assert_ne!(
        baseline,
        project(&node_a, &edge_diff_db),
        "differing EDGE database UUID alone must break parity"
    );

    let mut edge_diff_id = edge_a.clone();
    edge_diff_id.id = grax_core::EdgeId(2);
    assert_ne!(
        baseline,
        project(&node_a, &edge_diff_id),
        "differing EDGE id alone must break parity"
    );
}

/// The same claim, end to end through the real stack: a remote leg served from a DIFFERENT
/// seed breaks the same-lineage pair's own parity comparison, specifically on the entity-bearing
/// projections -- not merely "somewhere in the vector".
///
/// Round-1 review finding 2: comparing the whole 15-element vector let a statement OUTSIDE the
/// entity-bearing list-literal/collect cases carry the entire `assert_ne!`, leaving statements 6-12's
/// own identity participation unproven.
///
/// Round-5 review finding: an earlier version of this comment cited statement 15's created node as an
/// example that would be "distinct regardless of identity plumbing" -- factually wrong, and corrected
/// here rather than left to mislead a future reader. Both legs' created node has the SAME label,
/// property, and deterministic id (independent per-lineage counters starting from the same state), so
/// its inequality across lineages depends entirely on `db` differing -- identity plumbing is exactly
/// why it differs. What statement 15 does NOT exercise is whether a RECURSIVE container (a `List`
/// wrapping entities) correctly propagates that identity check, since it is a bare `Node`, not a list
/// cell. That is what isolating statement 10 -- the mixed node+edge LIST -- actually closes, and is
/// the real reason the whole-vector comparison alone is insufficient here.
#[test]
fn a_different_lineage_breaks_entity_parity() {
    let fixture = LineageFixture::seed("matrix-lineage-a");
    let other = LineageFixture::seed("matrix-lineage-b");
    let embedded_path = fixture.seed.path.clone();
    let remote_path = other.seed.path.clone();

    let embedded = embedded_leg(&embedded_path, PAIR_SCRIPT, "matrix-lineage-embedded");
    let remote = connect_leg(&other, &remote_path, PAIR_SCRIPT, "matrix-lineage-remote");

    assert_eq!(
        embedded.exit,
        std::process::ExitCode::SUCCESS,
        "the embedded leg must still succeed on its own terms; stderr: {:?}",
        embedded.err
    );
    assert_eq!(
        remote.exit,
        std::process::ExitCode::SUCCESS,
        "the remote leg must still succeed on its own terms; stderr: {:?}",
        remote.err
    );

    // Statement 10 (index 9): [node, edge, node] -- the one row carrying both entity kinds together.
    assert_ne!(
        embedded.projections[9], remote.projections[9],
        "two independently-created lineages must NOT parity-compare equal on the mixed node+edge row          -- if they do, entity identity is not actually participating in THIS statement's comparison"
    );

    // The full-vector claim still holds too, as the acceptance row itself relies on it.
    assert_ne!(
        embedded.projections, remote.projections,
        "two independently-created lineages must not parity-compare equal overall"
    );
}

// ===========================================================================================
// Pass P7, Story 9 (AC7b-4): grammar-unreachable Path and entity-bearing recursive-map residue.
// ===========================================================================================

/// The C2 residue the query grammar cannot ever return, recomposed from real persisted storage and
/// compared through Story 5's relation -- **inherited composite presentation/consumer evidence, never
/// real HTTP evidence.** No query runs here, no server starts, and no constructed cell crosses the
/// parity server, as AC7b-4 and the division both require.
///
/// Two shapes are grammar-unreachable, both verified directly against the grammar rather than assumed:
///
/// - **A `Path`.** No path-variable binding syntax exists anywhere in the parser or AST; grepping both
///   for it and for any `ResultCell::Path` construction inside `grax-query/src/` finds nothing. A query
///   can never produce one.
/// - **An entity-bearing recursive map.** There is no map literal in the grammar (established in P6),
///   and `properties(n)` returns property *values*, which are always `grax_core::Value` -- `Value` has
///   no Node/Edge variant, only `ResultCell` does. So a query-produced map can never hold an entity.
///
/// Built from the seed's REAL node **and edge** snapshots (unlike P4's dangling-path fixture, which
/// deliberately used non-existent ids to prove the opposite thing -- that hydration fails when records
/// are absent).
///
/// Round-1 review finding: an earlier version read only the two node snapshots, never the edge, and
/// stopped at comparing the two materializers -- never invoking any public wire consumer at all, and
/// citing `generated_cell_oracle_matches_canonical_resolution`, which calls only `convert_value` and is
/// not a consumer-parity test. Both are fixed here: the edge snapshot is read and used in a
/// map shape, and each recomposed shape is additionally folded through `grax_wire::consume_json_response`
/// -- the actual public wire consumer -- with the decoded result compared into the same
/// `CanonicalProjection` relation as the two materializers. The correct citation is
/// `generated_outcome_oracle_matches_direct_normalization`, which is the landed oracle that calls
/// `consume_json_response` itself (Phase 5 Slice 21b); `generated_cell_oracle_matches_canonical_resolution`
/// is retracted as a citation for this test.
#[test]
fn residue_and_recomposition() {
    let fixture = LineageFixture::seed("residue");
    let db = fixture
        .open(&fixture.seed.path)
        .expect("open the closed seed");
    let seeded = fixture.seeded;

    let ada = db
        .storage()
        .node(seeded.first_node)
        .expect("read Ada")
        .expect("Ada must exist in the seed");
    let knows = db
        .storage()
        .edge(seeded.edge)
        .expect("read the KNOWS edge")
        .expect("the KNOWS edge must exist in the seed");

    // Shape 1: a real-persisted Path over the seed's actual node-edge-node fixture.
    let path_cell = grax_core::ResultCell::Path(grax_core::PathSnapshot {
        db: fixture.lineage,
        nodes: vec![seeded.first_node, seeded.second_node],
        edges: vec![seeded.edge],
    });

    // Shape 2: a flat entity-bearing map -- a real Node as a map value, which no query can produce.
    let mut flat_map = std::collections::BTreeMap::new();
    flat_map.insert("who".to_string(), grax_core::ResultCell::Node(ada));
    let flat_map_cell = grax_core::ResultCell::Map(flat_map);

    // Shape 3: the same, nested inside a List -- "recursive maps containing entity-bearing cells" --
    // and, per round-1 review finding, carrying the EDGE snapshot rather than a second node, so the
    // edge read is actually exercised rather than fetched and discarded.
    let mut nested_map = std::collections::BTreeMap::new();
    nested_map.insert("connection".to_string(), grax_core::ResultCell::Edge(knows));
    let nested_cell = grax_core::ResultCell::List(vec![grax_core::ResultCell::Map(nested_map)]);

    // Round-2 review finding: an earlier version re-constructed fresh cells for the exact-content
    // checks below, AFTER this loop -- so changing what the loop actually materialized (e.g. the
    // flat map's key) would not have been caught, only whatever the separate reconstruction happened
    // to encode. `wire_rows` is now kept from THIS loop and inspected directly; nothing is rebuilt.
    let mut kept_wire_rows: std::collections::HashMap<&str, Vec<Vec<grax_wire::WireCell>>> =
        std::collections::HashMap::new();

    for (label, cell) in [
        ("path", path_cell),
        ("flat_map", flat_map_cell),
        ("nested_map", nested_cell),
    ] {
        let result = grax_query::ResultSet {
            columns: vec![label.to_string()],
            rows: vec![vec![cell]],
        };

        let table =
            grax_cli::materialize_table(&result, std::time::Duration::from_millis(0), db.storage())
                .unwrap_or_else(|e| {
                    panic!(
                        "{label}: hydrating materializer must succeed on real records, got {e:?}"
                    )
                });
        let wire_rows =
            grax_cli::materialize_wire_rows(&result, db.storage()).unwrap_or_else(|e| {
                panic!("{label}: non-hydrating materializer must succeed, got {e:?}")
            });

        let table_projection = CanonicalProjection::from_table(&table);
        let wire_projection = CanonicalProjection::from_rows(&result.columns, &wire_rows);
        assert_eq!(
            table_projection, wire_projection,
            "{label}: the hydrating and non-hydrating materializers must recompose the same content"
        );

        // The actual consumer fold AC7b-4 requires: wrap the materialized wire rows in a real
        // `WireResponse` and decode them back out through the public consumer boundary, then compare
        // that decoded result into the SAME relation. This is what "recomposed with ... consumer
        // parity" means structurally, not just by citation.
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: result.columns.clone(),
                rows: wire_rows.clone(),
                stats: grax_wire::WireStats {
                    rows_returned: wire_rows.len() as u64,
                },
            },
        };
        let consumed = match grax_wire::consume_json_response(response) {
            Ok(grax_wire::ConsumerOutcome::Rows { columns, rows, .. }) => {
                CanonicalProjection::from_rows(&columns, &rows)
            }
            other => {
                panic!("{label}: consume_json_response must decode a Rows outcome, got {other:?}")
            }
        };
        assert_eq!(
            wire_projection, consumed,
            "{label}: the public wire consumer must recompose the same content as the materializers"
        );

        kept_wire_rows.insert(label, wire_rows);
    }

    // Non-vacuity: prove the SAME wire rows that just passed through both materializers and the
    // consumer above are the real seed content, not two materializers (and a consumer) agreeing on
    // something incidentally empty or wrong. Round-1 finding: an earlier version checked this only
    // for the Path. Round-2 finding: a later version checked all three, but against RECONSTRUCTED
    // cells rather than the loop's own output. Neither gap remains: these are `kept_wire_rows`.

    match &kept_wire_rows["path"][0][0] {
        grax_wire::WireCell::Path(p) => {
            assert_eq!(
                p.db, fixture.lineage,
                "the recomposed path must carry the seed's lineage"
            );
            assert_eq!(
                p.nodes,
                vec![seeded.first_node, seeded.second_node],
                "the recomposed path must carry the seed's real node ids, in order"
            );
            assert_eq!(
                p.edges,
                vec![seeded.edge],
                "the recomposed path must carry the seed's real edge id"
            );
        }
        other => panic!("expected a WireCell::Path, got {other:?}"),
    }

    match &kept_wire_rows["flat_map"][0][0] {
        grax_wire::WireCell::Map(m) => {
            assert_eq!(m.len(), 1, "the flat map must carry exactly its one entry");
            match m.get("who") {
                Some(grax_wire::WireCell::Node(n)) => {
                    assert_eq!(
                        n.db, fixture.lineage,
                        "the map's node must carry the seed's lineage"
                    );
                    assert_eq!(
                        n.id, seeded.first_node,
                        "the map's node must be Ada by seeded id"
                    );
                }
                other => panic!("expected a WireCell::Node at 'who', got {other:?}"),
            }
        }
        other => panic!("expected a WireCell::Map, got {other:?}"),
    }

    match &kept_wire_rows["nested_map"][0][0] {
        grax_wire::WireCell::List(items) => {
            assert_eq!(
                items.len(),
                1,
                "the nested map must be wrapped in a singleton list"
            );
            match &items[0] {
                grax_wire::WireCell::Map(m) => {
                    assert_eq!(
                        m.len(),
                        1,
                        "the nested map must carry exactly its one entry"
                    );
                    match m.get("connection") {
                        Some(grax_wire::WireCell::Edge(e)) => {
                            assert_eq!(
                                e.db, fixture.lineage,
                                "the map's edge must carry the seed's lineage"
                            );
                            assert_eq!(
                                e.id, seeded.edge,
                                "the map's edge must be the seeded KNOWS edge by id"
                            );
                        }
                        other => panic!("expected a WireCell::Edge at 'connection', got {other:?}"),
                    }
                }
                other => panic!("expected a WireCell::Map inside the list, got {other:?}"),
            }
        }
        other => panic!("expected a WireCell::List, got {other:?}"),
    }
}

// ===========================================================================================
// Pass P7, Story 10 (AC7b-7): semantic NDJSON parity.
// ===========================================================================================

/// Decode one leg's NDJSON output block into logical rows, through the real production consumer
/// (`grax_wire::consume_json_ndjson_read`) -- not a hand-rolled parser. This is the grammar boundary
/// AC7b-7 asks NDJSON parity to validate: exactly one header first, ordered rows, exactly one terminal
/// stats record, nothing after it. A malformed block fails HERE, at the real validator, not via a
/// shape check this test invents.
fn decode_ndjson_block(block: &str, statement: &str) -> CanonicalProjection {
    let records: Vec<grax_wire::WireNdjsonRecord> = block
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            grax_wire::from_json(line)
                .unwrap_or_else(|e| panic!("{statement}: every NDJSON line must decode, got {e:?}"))
        })
        .collect();
    match grax_wire::consume_json_ndjson_read(records) {
        Ok(grax_wire::ReadOutcome::Outcome {
            outcome:
                grax_wire::ConsumerOutcome::Rows {
                    columns,
                    rows,
                    rows_returned: _,
                },
            reason: None,
            ..
        }) => CanonicalProjection::from_rows(&columns, &rows),
        Ok(other) => {
            panic!(
                "{statement}: consume_json_ndjson_read only ever returns a clean Rows outcome, got {other:?}"
            )
        }
        Err(e) => panic!("{statement}: the NDJSON stream must satisfy the grammar, got {e:?}"),
    }
}

mod phase6_gate {
    use super::*;

    /// AC7b-1: the table-format pair through the production in-process CLI entry, `open` against one
    /// database and `connect` against another holding the same content (see [`pair_databases`]).
    ///
    /// **No parity assertion reads `LegOutcome::out`/`err`** — table text is explicitly outside parity,
    /// since the spec accepts embedded/remote divergence in property ordering and path rendering. `err` is
    /// read below only inside failure diagnostics, which is not a comparison.
    ///
    /// The two legs reach the tap by *different* methods, which is the point of the pair — an embedded
    /// table-format result calls `observe_table` with an owned `TablePresentation`, while a remote result
    /// calls `observe_rows` for every format (`grax-cli/src/lib.rs:206-211`). `CanonicalProjection`'s two
    /// constructors exist precisely so those meet.
    ///
    /// **No process-level claim is made**, as AC7b-1 requires: no argv is executed, no subprocess spawned,
    /// and the exit codes below are a fail-fast guard so that a leg which errored cannot be silently
    /// compared as two empty projection lists. They are not an assertion about process behavior.
    #[test]
    fn embedded_remote_parity() {
        let mut fixture = LineageFixture::seed("pair");
        let (embedded_path, remote_path) = pair_databases(&mut fixture, "pair");
        let embedded_db = database_id_of(&fixture, &embedded_path);
        let remote_db = database_id_of(&fixture, &remote_path);

        // Checked before either leg runs: a lineage regression must fail HERE, with a message naming the
        // cause, rather than surfacing downstream as an inscrutable parity mismatch.
        #[cfg(feature = "backend-redb")]
        for (id, which) in [(embedded_db, "embedded"), (remote_db, "remote")] {
            assert_eq!(
                id, fixture.lineage,
                "the {which} copy must be an independent copy of the SEED's lineage"
            );
        }

        let embedded = embedded_leg(&embedded_path, PAIR_SCRIPT, "pair-embedded");
        let remote = connect_leg(&fixture, &remote_path, PAIR_SCRIPT, "pair-remote");

        assert_eq!(
            embedded.exit,
            std::process::ExitCode::SUCCESS,
            "the embedded leg must succeed before parity means anything; stderr: {:?}",
            embedded.err
        );
        assert_eq!(
            remote.exit,
            std::process::ExitCode::SUCCESS,
            "the remote leg must succeed before parity means anything; stderr: {:?}",
            remote.err
        );

        // Non-vacuity first: two EMPTY projection lists would otherwise compare equal and pass as parity.
        // Anchored on an independently written expected value rather than on a count, so the comparison
        // below cannot succeed on two degenerate legs.
        //
        // Round-1 review finding 1: an earlier version asserted `len() == 1` on both legs and compared only
        // element zero, which contradicted this pass's own promise that Story 8 can append statements --
        // a second statement would have broken the length assertions, and merely raising them would have
        // left later projections unpaired. The anchor pins the FIRST result; the vector comparison scales.
        assert!(
            !embedded.projections.is_empty(),
            "the embedded leg must record at least one tabular observation"
        );
        let expected_first = CanonicalProjection::from_rows(
            &["value".to_string()],
            &[vec![grax_wire::WireCell::Int(1)]],
        );
        assert_eq!(
            embedded.projections[0], expected_first,
            "the embedded leg must deliver the real engine's answer for the script's first statement"
        );

        // AC7b-1's "identical successful script bytes", taken from what each leg ACTUALLY fed the entry.
        //
        // An earlier version of this pass asserted `leg_script_bytes(X) == leg_script_bytes(X)` in a
        // standalone test named `both_legs_consume_identical_script_bytes`. That is trivially true of any
        // pure function and never touched either leg. Round-1 review finding 3 then showed that comparing
        // the bytes *handed to* each cursor was still only a construction invariant. These are the bytes
        // each leg actually CONSUMED, read from the cursor's final position — evidence that differs if
        // either leg stops reading early.
        assert_eq!(
            embedded.consumed_bytes, remote.consumed_bytes,
            "both legs must have consumed byte-identical scripts"
        );
        assert!(
            embedded.consumed_bytes.starts_with(PAIR_SCRIPT.as_bytes()),
            "each leg must have consumed the whole script, wrapping aside"
        );

        // The acceptance row itself: EVERY observation, in order, not just the first.
        assert_pair_parity(
            &embedded.projections,
            embedded_db,
            &remote.projections,
            remote_db,
        );
    }

    /// AC7b-7: the table pair's structural twin, for `:format ndjson` instead of `:format table`.
    ///
    /// Comparison is **logical, never framing bytes**: each leg's raw NDJSON text is folded through the
    /// real consumer into a `CanonicalProjection` (Story 5's relation, reused exactly as Story 9 reuses
    /// it), and the two legs' projection sequences are compared -- not the NDJSON text itself, which the
    /// spec explicitly allows to diverge in framing.
    ///
    /// `OutcomeUnknown` stays outside this row entirely: every statement here is a plain, uncancelled
    /// dispatch. The standing proof that a single mutation dispatch never retries under cancellation is
    /// `grax-cli`'s own `remote_backend.rs:7311`,
    /// `a_mutation_cancelled_after_the_marker_is_outcome_unknown_with_exactly_one_dispatch` -- already
    /// exercised by every full-gate run; it is cited here, not re-implemented, per the standing rule that
    /// this sub-slice makes no `grax-cli` production or test change.
    #[test]
    fn embedded_remote_ndjson_parity() {
        // Built from the SAME `pair_statements_body!()` macro as `PAIR_SCRIPT`, differing only in the
        // control prefix, so the two scripts cannot drift apart. Round-1 review finding: an earlier version
        // hand-duplicated all 15 statement bodies here, so a substitution in one copy (as opposed to a
        // deletion, which the block-count check already caught) would have passed both parity tests
        // while silently comparing different content between legs.
        const NDJSON_SCRIPT: &str =
            concat!(":format ndjson\n:timing off\n", pair_statements_body!());

        let mut fixture = LineageFixture::seed("ndjson-pair");
        let (embedded_path, remote_path) = pair_databases(&mut fixture, "ndjson-pair");
        let embedded_db = database_id_of(&fixture, &embedded_path);
        let remote_db = database_id_of(&fixture, &remote_path);

        let embedded = embedded_leg(&embedded_path, NDJSON_SCRIPT, "ndjson-pair-embedded");
        let remote = connect_leg(&fixture, &remote_path, NDJSON_SCRIPT, "ndjson-pair-remote");

        assert_eq!(
            embedded.exit,
            std::process::ExitCode::SUCCESS,
            "the embedded NDJSON leg must succeed; stderr: {:?}",
            embedded.err
        );
        assert_eq!(
            remote.exit,
            std::process::ExitCode::SUCCESS,
            "the remote NDJSON leg must succeed; stderr: {:?}",
            remote.err
        );
        // Round-1 review finding: neither leg's ACTUALLY consumed bytes were checked against the NDJSON
        // control prefix, so nothing in this test proved the CAPTURED outcome came from an NDJSON run
        // rather than some other format. `embedded_remote_parity` already checks this for table; NDJSON
        // and JSON had not.
        //
        // Round-2 review finding: this proves the two outcomes actually used, above, ran NDJSON -- it
        // does NOT prove no additional leg of a different format was also run and its outcome discarded.
        // That absence is visible by inspection: this function calls `embedded_leg`/`connect_leg` exactly
        // once each, both bound above, nothing else. Not re-verified by automation, for the same reason
        // independent seeding is not: doing so would require locating this function's own body boundaries
        // in source text.
        assert!(
            embedded
                .consumed_bytes
                .starts_with(NDJSON_SCRIPT.as_bytes()),
            "the embedded leg must have consumed the NDJSON-format script, not some other format"
        );
        assert!(
            remote.consumed_bytes.starts_with(NDJSON_SCRIPT.as_bytes()),
            "the remote leg must have consumed the NDJSON-format script, not some other format"
        );
        assert_eq!(
            embedded.out_lines.len(),
            PAIR_SCRIPT_STATEMENT_COUNT,
            "the embedded leg must render exactly one NDJSON block per statement"
        );
        assert_eq!(
            remote.out_lines.len(),
            PAIR_SCRIPT_STATEMENT_COUNT,
            "the remote leg must render exactly one NDJSON block per statement"
        );

        let embedded_projections: Vec<CanonicalProjection> = embedded
            .out_lines
            .iter()
            .enumerate()
            .map(|(i, block)| decode_ndjson_block(block, &format!("embedded statement {}", i + 1)))
            .collect();
        let remote_projections: Vec<CanonicalProjection> = remote
            .out_lines
            .iter()
            .enumerate()
            .map(|(i, block)| decode_ndjson_block(block, &format!("remote statement {}", i + 1)))
            .collect();

        // Non-vacuity anchor, matching Story 8's own: the first statement's decoded value.
        assert_eq!(
            embedded_projections[0],
            CanonicalProjection::from_rows(
                &["value".to_string()],
                &[vec![grax_wire::WireCell::Int(1)]]
            ),
            "the embedded leg's first NDJSON block must decode the real engine's answer"
        );

        assert_pair_parity(
            &embedded_projections,
            embedded_db,
            &remote_projections,
            remote_db,
        );
    }

    /// AC7b-6: the table pair's structural twin, for `:format json` instead of `:format table`, closing
    /// the sub-slice's acceptance partition to exactly three format-pair tests.
    ///
    /// Comparison is **logical, never framing bytes**: each leg's raw JSON text is folded through the
    /// real consumer into a `CanonicalProjection` (Story 5's relation, reused exactly as the table and
    /// NDJSON pairs reuse it) -- not the JSON text itself.
    #[test]
    fn embedded_remote_json_parity() {
        // Built from the SAME `pair_statements_body!()` macro as `PAIR_SCRIPT`/`NDJSON_SCRIPT`, differing
        // only in the control prefix, so all three format scripts share their statement text at the
        // token level and cannot drift apart -- the same principle P7's round-1 finding established for
        // the table/NDJSON pair.
        const JSON_SCRIPT: &str = concat!(":format json\n:timing off\n", pair_statements_body!());

        let mut fixture = LineageFixture::seed("json-pair");
        let (embedded_path, remote_path) = pair_databases(&mut fixture, "json-pair");
        let embedded_db = database_id_of(&fixture, &embedded_path);
        let remote_db = database_id_of(&fixture, &remote_path);

        let embedded = embedded_leg(&embedded_path, JSON_SCRIPT, "json-pair-embedded");
        let remote = connect_leg(&fixture, &remote_path, JSON_SCRIPT, "json-pair-remote");

        assert_eq!(
            embedded.exit,
            std::process::ExitCode::SUCCESS,
            "the embedded JSON leg must succeed; stderr: {:?}",
            embedded.err
        );
        assert_eq!(
            remote.exit,
            std::process::ExitCode::SUCCESS,
            "the remote JSON leg must succeed; stderr: {:?}",
            remote.err
        );
        // Round-1 review finding: same gap as NDJSON's -- neither leg's consumed bytes were checked
        // against the JSON control prefix, so this test never proved the captured outcome came from a
        // JSON run.
        //
        // Round-2 review finding: same caveat as NDJSON's -- this proves the two outcomes used above ran
        // JSON, not that no additional leg of another format also ran and was discarded. That absence is
        // visible by inspection (exactly one `embedded_leg`/`connect_leg` call each, both bound above),
        // not re-verified by automation, for the same reason independent seeding is not.
        assert!(
            embedded.consumed_bytes.starts_with(JSON_SCRIPT.as_bytes()),
            "the embedded leg must have consumed the JSON-format script, not some other format"
        );
        assert!(
            remote.consumed_bytes.starts_with(JSON_SCRIPT.as_bytes()),
            "the remote leg must have consumed the JSON-format script, not some other format"
        );
        assert_eq!(
            embedded.out_lines.len(),
            PAIR_SCRIPT_STATEMENT_COUNT,
            "the embedded leg must render exactly one JSON block per statement"
        );
        assert_eq!(
            remote.out_lines.len(),
            PAIR_SCRIPT_STATEMENT_COUNT,
            "the remote leg must render exactly one JSON block per statement"
        );

        let embedded_projections: Vec<CanonicalProjection> = embedded
            .out_lines
            .iter()
            .enumerate()
            .map(|(i, block)| decode_json_block(block, &format!("embedded statement {}", i + 1)))
            .collect();
        let remote_projections: Vec<CanonicalProjection> = remote
            .out_lines
            .iter()
            .enumerate()
            .map(|(i, block)| decode_json_block(block, &format!("remote statement {}", i + 1)))
            .collect();

        // Non-vacuity anchor, matching Stories 7/10's own pattern: the first statement's decoded value.
        assert_eq!(
            embedded_projections[0],
            CanonicalProjection::from_rows(
                &["value".to_string()],
                &[vec![grax_wire::WireCell::Int(1)]]
            ),
            "the embedded leg's first JSON block must decode the real engine's answer"
        );

        assert_pair_parity(
            &embedded_projections,
            embedded_db,
            &remote_projections,
            remote_db,
        );
    }
}

/// The rejection cases below exercise the consumer's own four named
/// [`grax_wire::ReadStreamViolation`] variants, matching the EXACT reason rather than `is_err()`. Two
/// cases (reordered and duplicate terminal) both trigger `TrailingRecords`, since the grammar has no
/// separate "duplicate terminal" reason -- once the stream has a Stats record, ANY further record,
/// Stats included, is a trailing record. That IS the division's "duplicate ... terminal metadata"
/// case, not a distinct violation this consumer could report differently.
///
/// Round-1 review finding: the earlier suite tested missing/duplicate HEADER and two shapes that both
/// happened to trigger `TrailingRecords`, never exercising `MissingTerminal` at all, and asserted only
/// `is_err()` everywhere -- which would also have passed if the consumer rejected every case for the
/// SAME wrong reason. `MalformedReadStream { reason }` is matched exactly, so each test proves the
/// consumer identified its own specific grammar violation, not merely that something failed.
///
/// Round-2 review finding: duplicate TERMINAL metadata (two `Stats` records) was still untested --
/// the "duplicate" case above tested only a duplicate HEADER. Added below.
fn assert_violation(
    stream: Vec<grax_wire::WireNdjsonRecord>,
    expected: grax_wire::ReadStreamViolation,
) {
    match grax_wire::consume_json_ndjson_read(stream) {
        Err(grax_wire::ConsumerError::MalformedReadStream { reason }) => {
            assert_eq!(reason, expected, "wrong violation reason identified");
        }
        other => panic!("expected MalformedReadStream {{ reason: {expected:?} }}, got {other:?}"),
    }
}

fn ndjson_header(columns: &[&str]) -> grax_wire::WireNdjsonRecord {
    grax_wire::WireNdjsonRecord::Header(grax_wire::WireNdjsonHeader {
        format_version: grax_wire::WireVersion::CURRENT,
        columns: columns.iter().map(|s| s.to_string()).collect(),
    })
}

fn ndjson_terminal(rows_returned: u64) -> grax_wire::WireNdjsonRecord {
    grax_wire::WireNdjsonRecord::Terminal(grax_wire::WireTerminalEnvelope {
        format_version: grax_wire::WireVersion::CURRENT,
        handle: None,
        effective_deadline: None,
        body: grax_wire::WireTerminalBody::Clean {
            stats: grax_wire::WireTerminalStats { rows_returned },
        },
    })
}

fn ndjson_row(values: Vec<grax_wire::WireCell>) -> grax_wire::WireNdjsonRecord {
    grax_wire::WireNdjsonRecord::Row(grax_wire::WireNdjsonRow { values })
}

/// Focused rejection: a stream missing its header entirely (`MissingHeader`).
#[test]
fn ndjson_consumer_rejects_a_missing_header() {
    assert_violation(
        vec![ndjson_terminal(0)],
        grax_wire::ReadStreamViolation::MissingHeader,
    );
}

/// Focused rejection: two headers in one stream (`DuplicateHeader`).
#[test]
fn ndjson_consumer_rejects_a_duplicate_header() {
    assert_violation(
        vec![ndjson_header(&["n"]), ndjson_header(&["n"])],
        grax_wire::ReadStreamViolation::DuplicateHeader,
    );
}

/// Focused rejection: the stream ends after a row with no terminal stats record at all
/// (`MissingTerminal`). Distinct from `TrailingRecords` below -- this stream is truncated, not
/// malformed by an extra record.
#[test]
fn ndjson_consumer_rejects_a_stream_missing_its_terminal() {
    assert_violation(
        vec![
            ndjson_header(&["n"]),
            ndjson_row(vec![grax_wire::WireCell::Int(1)]),
        ],
        grax_wire::ReadStreamViolation::MissingTerminal,
    );
}

/// Focused rejection: the terminal stats record arriving before a row -- reordered, so the row
/// itself becomes the trailing record after the stream has already ended (`TrailingRecords`).
#[test]
fn ndjson_consumer_rejects_a_reordered_terminal() {
    assert_violation(
        vec![
            ndjson_header(&["n"]),
            ndjson_terminal(1),
            ndjson_row(vec![grax_wire::WireCell::Int(1)]),
        ],
        grax_wire::ReadStreamViolation::TrailingRecords,
    );
}

/// Focused rejection: a second terminal stats record -- duplicate terminal metadata, distinct from
/// the duplicate-HEADER case above (`TrailingRecords`, since the grammar has no separate
/// "duplicate terminal" reason: once a Stats record has arrived, a second one is simply a trailing
/// record).
#[test]
fn ndjson_consumer_rejects_a_duplicate_terminal() {
    assert_violation(
        vec![
            ndjson_header(&["n"]),
            ndjson_terminal(0),
            ndjson_terminal(0),
        ],
        grax_wire::ReadStreamViolation::TrailingRecords,
    );
}

/// Focused rejection: any record after the terminal stats record, including a second header
/// (`TrailingRecords`).
#[test]
fn ndjson_consumer_rejects_a_trailing_record_after_terminal() {
    assert_violation(
        vec![
            ndjson_header(&["n"]),
            ndjson_terminal(0),
            ndjson_header(&["n"]),
        ],
        grax_wire::ReadStreamViolation::TrailingRecords,
    );
}

// ===========================================================================================
// Pass P8, Story 11 (AC7b-6): semantic JSON parity, closing the exact three-test partition.
// ===========================================================================================

/// Decode one leg's JSON output block into logical rows, through the real production consumer
/// (`grax_wire::consume_json_response`) -- the same consumer Story 9's residue proof already uses.
/// Unlike NDJSON's multi-record stream, `render_json` serializes ONE `WireResponse` per statement, so
/// there is no framing grammar to fold through first: `from_json` decodes the whole object directly.
fn decode_json_block(block: &str, statement: &str) -> CanonicalProjection {
    let response: grax_wire::WireResponse = grax_wire::from_json(block)
        .unwrap_or_else(|e| panic!("{statement}: the JSON response must decode, got {e:?}"));
    match grax_wire::consume_json_response(response) {
        Ok(grax_wire::ConsumerOutcome::Rows { columns, rows, .. }) => {
            CanonicalProjection::from_rows(&columns, &rows)
        }
        other => {
            panic!("{statement}: consume_json_response must decode a Rows outcome, got {other:?}")
        }
    }
}

/// AC7b-6's closing clause: "no one test contains all six backend x format executions." Round-1
/// review finding: an earlier version of this test claimed to establish that, and to have verified
/// each named test is independently seeded -- neither is true of a pure name-existence scan. Scanning
/// source text can only prove a fact ABOUT source text; "no test runs more than one format" and
/// "each test seeds independently" are RUNTIME facts, and a scan that only checks three names exist
/// says nothing about what those functions' bodies do, whether they remain `#[test]`s, or whether a
/// fourth all-format test exists under a different name.
///
/// This test is narrowed to exactly what it can prove: that these three names are `#[test]`s, defined
/// exactly once each, and that no OTHER `embedded_remote_*` item exists in this file (so a renamed or
/// additional same-shape test would be caught). Two further runtime facts are handled separately, and
/// neither is fully closed by automation:
///
/// - Each test's own `consumed_bytes.starts_with(..._SCRIPT.as_bytes())` assertion (round-1 finding)
///   proves the outcome it actually compares came from that one format. Round-2 review finding: this
///   does NOT prove no additional leg of a different format also ran, with its outcome simply
///   discarded -- that absence is visible by inspection (each test calls `embedded_leg`/`connect_leg`
///   exactly once each, both bound and used), not re-verified by automation.
/// - That each test seeds independently is visible directly in each test's own first few lines
///   (`LineageFixture::seed(<distinct tag>)`) and is not re-verified here; no automated check in this
///   sub-slice has attempted to verify per-function seeding by scanning function bodies, because
///   locating a function body's boundaries in source text is exactly the unbounded-parser problem
///   sub-slice 7a's Pass P5 cost six review rounds.
#[test]
fn the_three_named_format_pair_tests_are_the_complete_and_only_embedded_remote_set() {
    let source = include_str!("phase6_gate.rs");

    let names = [
        "embedded_remote_parity",
        "embedded_remote_json_parity",
        "embedded_remote_ndjson_parity",
    ];
    for name in names {
        assert_eq!(
            source.matches(&format!("fn {name}()")).count(),
            1,
            "{name} must be defined exactly once in this file"
        );

        // Indentation-tolerant: `#[test]` must sit on the line immediately preceding `fn
        // {name}(`, regardless of module-nesting indentation, so wrapping the three format-pair
        // tests in `mod phase6_gate { .. }` for their approved dotted acceptance identity does not
        // break this pin. This still rejects a missing attribute (previous line isn't `#[test]`
        // once trimmed) and a duplicate/renamed definition (still governed by the exactly-once
        // count above).
        let fn_signature = format!("fn {name}(");
        let source_lines: Vec<&str> = source.lines().collect();
        let fn_line_idx = source_lines
            .iter()
            .position(|line| line.trim_start().starts_with(&fn_signature))
            .unwrap_or_else(|| panic!("{name} must be defined as a function in this file"));
        assert!(
            fn_line_idx > 0,
            "{name} cannot be the first line of the file"
        );
        assert_eq!(
            source_lines[fn_line_idx - 1].trim(),
            "#[test]",
            "{name} must remain a #[test] -- found as a plain fn otherwise"
        );
    }

    // No fourth format-pair test: every `fn embedded_remote_*` in this file must be one of the three
    // named above. This checks membership in a source-text naming convention, which is exactly what a
    // text scan is the right tool for; it makes no claim about what any of these functions DO.
    let mut found = std::collections::BTreeSet::new();
    for line in source.lines() {
        if let Some(rest) = line.trim_start().strip_prefix("fn embedded_remote_") {
            if let Some(fn_name) = rest.split('(').next() {
                found.insert(format!("embedded_remote_{fn_name}"));
            }
        }
    }
    let expected: std::collections::BTreeSet<String> =
        names.iter().map(|s| s.to_string()).collect();
    assert_eq!(
        found, expected,
        "the complete set of embedded_remote_* tests must be exactly the three named format pairs"
    );
}
