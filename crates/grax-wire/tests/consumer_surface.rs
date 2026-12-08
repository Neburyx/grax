//! Criterion 2 (story W6b-5, pieces 2-i and 2-ii; division §3.6): this file imports every name the
//! consumers under `crates/{grax-server,grax-cli,grax-testkit}/**` and `bench/**` reference from
//! `grax_wire` and `grax_wire::proto`, and a std-only scan of their comment-stripped text asserts
//! that the referenced set is a subset of this file's own `use` items. Names under the public
//! modules `cell`, `version`, `fixtures` and `proto` are keyed by full path (N6). The B1 check does
//! the same for the variants of `proto::ExecutionMode` and `proto::ServiceState`.

use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use grax_wire::fixtures::{
    all_cases as fixtures_all_cases, FixtureCase, FixtureEncoding, FixtureFamily,
};
use grax_wire::proto::{
    committed_row_batch_encoded_len, encode_error_detail, message_encoded_len,
    plan_document_to_wire, proto_effective_deadline_to_wire, proto_error_code_to_wire,
    proto_execution_mode, proto_health_to_wire, proto_job_state_to_wire,
    proto_query_handle_to_wire, proto_to_cancel_request, proto_to_cancel_response,
    proto_to_capability_advertisement, proto_to_terminal_envelope, row_batch,
    row_batch_encoded_len, row_to_wire_cells, run_request_params, terminal_envelope, value,
    value_to_wire_cell, wire_body_to_terminal_row_batch, wire_body_to_terminal_row_batch_checked,
    wire_cancel_request_to_proto, wire_cancel_response_to_proto,
    wire_capability_advertisement_to_proto, wire_cell_to_checked_value, wire_cell_to_value,
    wire_effective_deadline_to_proto, wire_error_code_to_proto, wire_health_to_proto,
    wire_plan_document_to_proto_checked, wire_query_handle_to_proto, wire_schema_to_proto,
    wire_terminal_envelope_to_proto, AdminRequest, CancelRequest, CancelResponse, ErrorCode,
    ErrorDetail, ExecutionMode, HealthResponse, IndexJobState, Parameter, QueryHandle,
    RequestedDeadline, Row, RowBatch, Rows, RunHeader, RunRequest, SchemaResponse, ServiceState,
    TerminalEnvelope, TerminalStats, Value,
};
use grax_wire::{
    all_cases, consume_json_failure, consume_json_ndjson_read, consume_json_response,
    consume_proto_failure, consume_proto_run, convert_failure, convert_outcome, convert_value,
    convert_wire_params, decode_cancel_request, decode_error_response, decode_health_response,
    decode_index_ddl_request, decode_index_job, decode_index_list, decode_request, decode_response,
    decode_schema_response, decode_terminal_envelope, encode_buffered_json,
    encode_buffered_json_value, encode_ndjson_record, encode_ndjson_record_capped,
    fold_terminal_envelope, from_json, proto, to_json, BufferedRowsWriter, ConsumerError,
    ConsumerFailure, ConsumerOutcome, ConsumerTerminal, EntityNameResolver, ReadOutcome,
    ReadStreamViolation, TerminalFoldOutcome, WireCancelRequest, WireCancelResponse,
    WireCapabilityAdvertisement, WireCapabilityEntry, WireCapabilityId, WireCapabilityMetadata,
    WireCell, WireControlMetadata, WireEdge, WireEffectiveDeadline, WireError, WireErrorCode,
    WireErrorResponse, WireExecutionMode, WireFramingPreference, WireHealthResponse,
    WireIndexDdlRequest, WireIndexDescriptor, WireIndexJob, WireIndexJobState, WireIndexList,
    WireIndexState, WireJobKind, WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WireNode,
    WirePath, WirePlanArg, WirePlanDocument, WirePlanNode, WirePlanProfile, WireQueryHandle,
    WireRequest, WireRequestedDeadline, WireResponse, WireResponseBody, WireSchemaResponse,
    WireServiceState, WireStats, WireTerminalBody, WireTerminalEnvelope, WireTerminalReason,
    WireTerminalStats, WireVersion, MAX_CAPABILITY_ENTRIES, MAX_CAPABILITY_ID_BYTES,
    MAX_CAPABILITY_METADATA_ENTRIES, MAX_CAPABILITY_METADATA_KEY_BYTES,
    MAX_CAPABILITY_METADATA_VALUE_BYTES, MAX_NESTING_DEPTH, MAX_VALUE_BYTES, MIN_RESPONSE_BYTES,
    WIRE_VERSION,
};

/// Every imported name used (division §3.1 as amended by A5, OQ-2): types through `PhantomData`,
/// functions and constants as tuples of items, modules through a path, the B1 variants as arrays
/// written through `proto::` so that the variant reader reads them.
const _: () = {
    let _ = PhantomData::<(WireCell, WireEdge, WireNode, WirePath)>;
    let _ = PhantomData::<(ConsumerError, ConsumerFailure, ConsumerOutcome)>;
    let _ = PhantomData::<(ConsumerTerminal, ReadOutcome)>;
    let _ = PhantomData::<(ReadStreamViolation, TerminalFoldOutcome)>;
    let _ = PhantomData::<(WireCancelRequest, WireCancelResponse)>;
    let _ = PhantomData::<(WireCapabilityAdvertisement, WireCapabilityEntry)>;
    let _ = PhantomData::<(WireCapabilityId, WireCapabilityMetadata)>;
    let _ = PhantomData::<(WireControlMetadata, WireEffectiveDeadline)>;
    let _ = PhantomData::<(WireErrorResponse, WireExecutionMode)>;
    let _ = PhantomData::<(WireFramingPreference, WireHealthResponse)>;
    let _ = PhantomData::<(WireIndexDdlRequest, WireIndexDescriptor)>;
    let _ = PhantomData::<(WireIndexJob, WireIndexJobState, WireIndexList)>;
    let _ = PhantomData::<(WireIndexState, WireJobKind, WireNdjsonHeader)>;
    let _ = PhantomData::<(WireNdjsonRecord, WireNdjsonRow, WireQueryHandle)>;
    let _ = PhantomData::<(WireRequest, WireRequestedDeadline, WireResponse)>;
    let _ = PhantomData::<(WireResponseBody, WireSchemaResponse)>;
    let _ = PhantomData::<(WireServiceState, WireStats, WireTerminalBody)>;
    let _ = PhantomData::<(WireTerminalEnvelope, WireTerminalReason)>;
    let _ = PhantomData::<(WireTerminalStats, WireError, WireErrorCode)>;
    let _ = PhantomData::<(BufferedRowsWriter, WirePlanArg)>;
    let _ = PhantomData::<(WirePlanDocument, WirePlanNode, WirePlanProfile)>;
    let _ = PhantomData::<(WireVersion, FixtureCase, FixtureEncoding)>;
    let _ = PhantomData::<(FixtureFamily, proto::RowBatch)>;
    let _ = (decode_cancel_request, decode_error_response);
    let _ = (decode_health_response, decode_index_ddl_request);
    let _ = (decode_index_job, decode_index_list, decode_request);
    let _ = (decode_response, decode_schema_response);
    let _ = (decode_terminal_envelope, from_json::<WireCell>);
    let _ = (to_json::<WireCell>, consume_json_failure);
    let _ = (consume_json_ndjson_read, consume_json_response);
    let _ = (consume_proto_failure, consume_proto_run);
    let _ = (fold_terminal_envelope, convert_failure);
    let _ = (convert_outcome::<dyn EntityNameResolver>,);
    let _ = (convert_value::<dyn EntityNameResolver>, convert_wire_params);
    let _ = (all_cases, encode_buffered_json);
    let _ = (encode_buffered_json_value::<WireCell>,);
    let _ = (encode_ndjson_record::<WireNdjsonRecord>,);
    let _ = (encode_ndjson_record_capped::<WireNdjsonRecord>,);
    let _ = (MAX_NESTING_DEPTH, MAX_VALUE_BYTES, MAX_CAPABILITY_ENTRIES);
    let _ = (MAX_CAPABILITY_ID_BYTES, MAX_CAPABILITY_METADATA_ENTRIES);
    let _ = (MAX_CAPABILITY_METADATA_KEY_BYTES,);
    let _ = (MAX_CAPABILITY_METADATA_VALUE_BYTES, MIN_RESPONSE_BYTES);
    let _ = (WIRE_VERSION, fixtures_all_cases);
    let _ = PhantomData::<(AdminRequest, CancelRequest, CancelResponse)>;
    let _ = PhantomData::<(ErrorCode, ErrorDetail, ExecutionMode)>;
    let _ = PhantomData::<(HealthResponse, IndexJobState, Parameter, Row)>;
    let _ = PhantomData::<(QueryHandle, RequestedDeadline, RowBatch, Rows)>;
    let _ = PhantomData::<(RunHeader, RunRequest, SchemaResponse, Value)>;
    let _ = PhantomData::<(ServiceState, TerminalEnvelope, TerminalStats)>;
    let _ = PhantomData::<(value::Kind, row_batch::Body)>;
    let _ = PhantomData::<(terminal_envelope::Body,)>;
    let _ = (committed_row_batch_encoded_len, encode_error_detail);
    let _ = (message_encoded_len::<RowBatch>, plan_document_to_wire);
    let _ = (proto_effective_deadline_to_wire, proto_error_code_to_wire);
    let _ = (proto_execution_mode, proto_health_to_wire);
    let _ = (proto_job_state_to_wire, proto_query_handle_to_wire);
    let _ = (proto_to_cancel_request, proto_to_cancel_response);
    let _ = (proto_to_capability_advertisement,);
    let _ = (proto_to_terminal_envelope, row_batch_encoded_len);
    let _ = (row_to_wire_cells, run_request_params, value_to_wire_cell);
    let _ = (wire_body_to_terminal_row_batch,);
    let _ = (wire_body_to_terminal_row_batch_checked,);
    let _ = (wire_cancel_request_to_proto, wire_cancel_response_to_proto);
    let _ = (wire_capability_advertisement_to_proto,);
    let _ = (wire_cell_to_checked_value, wire_cell_to_value);
    let _ = (wire_effective_deadline_to_proto, wire_error_code_to_proto);
    let _ = (wire_health_to_proto, wire_plan_document_to_proto_checked);
    let _ = (wire_query_handle_to_proto, wire_schema_to_proto);
    let _ = (wire_terminal_envelope_to_proto,);
    let _ = [proto::ExecutionMode::Unspecified];
    let _ = [proto::ExecutionMode::Auto, proto::ExecutionMode::Read];
    let _ = [proto::ExecutionMode::Write];
    let _ = [proto::ServiceState::Unspecified];
    let _ = [proto::ServiceState::Running, proto::ServiceState::Draining];
    let _ = [proto::ServiceState::Stopping, proto::ServiceState::Stopped];
    let _ = [proto::ServiceState::Failed];
};

/// Criterion 2's roots, relative to the workspace (division §3.6; `bench/**` has no consumer, F5).
const CONSUMER_ROOTS: [&str; 4] = [
    "crates/grax-server",
    "crates/grax-cli",
    "crates/grax-testkit",
    "bench",
];

/// Public modules whose names are keyed by full module path (division §3.6, N6; `proto` so that a
/// `proto` name is never met by a top-level name of the same spelling).
const PATH_MODULES: [&str; 4] = ["cell", "fixtures", "proto", "version"];

/// A fresh directory under the system temp dir, removed on drop (including during a panic).
/// Adapted from `tests/fixture_loader_rules.rs:157-189` (W6a p5 DV-2 form).
struct TempTree(PathBuf);

impl TempTree {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "grax-wire-surface-{tag}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir(&dir)
            .unwrap_or_else(|e| panic!("failed to create `{}`: {e}", dir.display()));
        Self(dir)
    }

    fn write(&self, rel: &str, text: &str) {
        let path = self.0.join(rel);
        std::fs::create_dir_all(path.parent().expect("a planted file has a parent"))
            .expect("create a planted directory");
        std::fs::write(&path, text).expect("write a planted file");
    }
}

impl Drop for TempTree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every `.rs` file under `dir`, recursively. Adapted from `tests/source_inventory.rs:101-127`.
fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("failed to read directory `{}`: {e}", dir.display()));
    for entry in entries {
        let path = entry
            .unwrap_or_else(|e| panic!("failed to read an entry of `{}`: {e}", dir.display()))
            .path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

fn is_word(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_'
}

/// Removes `//` comments (doc comments included) and nested `/* */` comments, tracking string,
/// raw-string and char literals so that `//` inside one is not a comment and a lifetime is not a
/// char literal (division §3.6, N7). Literal contents are kept, or blanked to `""`.
fn strip_comments(text: &str, keep_literals: bool) -> String {
    let c: Vec<char> = text.chars().collect();
    let at = |i: usize, s: &str| {
        s.chars()
            .enumerate()
            .all(|(k, ch)| c.get(i + k) == Some(&ch))
    };
    let (mut out, mut i) = (String::new(), 0);
    while i < c.len() {
        let start = i;
        if at(i, "//") {
            while i < c.len() && c[i] != '\n' {
                i += 1;
            }
            continue;
        } else if at(i, "/*") {
            let mut depth = 0_i32;
            while i < c.len() {
                let delta = i32::from(at(i, "/*")) - i32::from(at(i, "*/"));
                depth += delta;
                i += if delta == 0 { 1 } else { 2 };
                if depth == 0 {
                    break;
                }
            }
            out.push(' ');
            continue;
        } else if is_word(c[i]) {
            while i < c.len() && is_word(c[i]) {
                i += 1;
            }
            let word: String = c[start..i].iter().collect();
            let hashes = c[i..].iter().take_while(|&&ch| ch == '#').count();
            if !(matches!(word.as_str(), "r" | "br" | "cr") && c.get(i + hashes) == Some(&'"')) {
                out.push_str(&word);
                continue;
            }
            let close = format!("\"{}", "#".repeat(hashes));
            i += hashes + 1;
            while i < c.len() && !at(i, &close) {
                i += 1;
            }
            i += hashes + 1;
        } else if c[i] == '"' {
            i += 1;
            while i < c.len() && c[i] != '"' {
                i += if c[i] == '\\' { 2 } else { 1 };
            }
            i += 1;
        } else if c[i] == '\'' && (c.get(i + 1) == Some(&'\\') || c.get(i + 2) == Some(&'\'')) {
            i += if c[i + 1] == '\\' { 3 } else { 2 };
            while i < c.len() && c[i] != '\'' {
                i += 1;
            }
            i += 1;
        } else {
            out.push(c[i]);
            i += 1;
            continue;
        }
        if keep_literals {
            out.extend(&c[start..i.min(c.len())]);
        } else {
            out.push_str("\"\"");
        }
    }
    out
}

/// Splits text into identifiers, `::` and single characters, skipping whitespace.
fn tokens(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = text.trim_start();
    while let Some(ch) = rest.chars().next() {
        let len = if rest.starts_with("::") {
            2
        } else if is_word(ch) {
            rest.find(|c: char| !is_word(c)).unwrap_or(rest.len())
        } else {
            ch.len_utf8()
        };
        out.push(&rest[..len]);
        rest = rest[len..].trim_start();
    }
    out
}

/// Expands the use tree at `toks[at..]` under `prefix` into `out`; returns the index after it.
fn use_tree(toks: &[&str], mut at: usize, prefix: &[String], out: &mut Vec<Vec<String>>) -> usize {
    if toks[at] == "{" {
        at += 1;
        while toks[at] != "}" {
            at = use_tree(toks, at, prefix, out);
            at += usize::from(toks[at] == ",");
        }
        return at + 1;
    }
    let hidden = toks[at] == "self" && toks.get(at + 1) == Some(&"as");
    assert!(
        !hidden,
        "`self as` renames `grax_wire::{}`",
        prefix.join("::")
    );
    let mut path = prefix.to_vec();
    if toks[at] != "self" {
        path.push(toks[at].to_owned());
    }
    if toks.get(at + 1) == Some(&"::") {
        return use_tree(toks, at + 2, &path, out);
    }
    out.push(path);
    at + if toks.get(at + 1) == Some(&"as") {
        3
    } else {
        1
    }
}

/// Every `grax_wire` path in comment-stripped text: each `use grax_wire::…;` tree expanded, and
/// every other `grax_wire::a::b` path (ending before a non-identifier such as `::<`). A top-level
/// glob yields the name `*`, which no surface imports. A crate rename, `self as` and a path naming
/// nothing (a crate-rooted `use {grax_wire::{…}}`) would hide names, so each panics (r1, D4).
fn wire_paths(text: &str) -> Vec<Vec<String>> {
    let toks = tokens(text);
    let (mut out, mut at) = (Vec::new(), 0);
    while at < toks.len() {
        let lead = at + 1 + usize::from(toks.get(at + 1) == Some(&"::"));
        let wire_use = toks.get(lead) == Some(&"grax_wire") && toks.get(lead + 1) == Some(&"::");
        if toks[at] == "use" && wire_use {
            at = use_tree(&toks, lead + 2, &[], &mut out);
            continue;
        }
        if toks[at] == "grax_wire" {
            assert_ne!(
                toks.get(at + 1),
                Some(&"as"),
                "a `grax_wire` rename hides its paths"
            );
        }
        if toks[at] == "grax_wire" && toks.get(at + 1) == Some(&"::") {
            let mut path = Vec::new();
            at += 2;
            while toks.get(at).is_some_and(|tok| tok.starts_with(is_word)) {
                path.push(toks[at].to_owned());
                at += 1;
                if toks.get(at) != Some(&"::") {
                    break;
                }
                at += 1;
            }
            assert!(
                !path.is_empty(),
                "a `grax_wire::` path names nothing (a crate-rooted tree?)"
            );
            out.push(path);
            continue;
        }
        at += 1;
    }
    out
}

/// The `proto::…` paths of a file importing `proto` (division §3.6): each `proto` token not after
/// `::` read as a use tree, so `use proto::{a, b::C};` expands like a plain path. A `proto` rename
/// (A5.1) or a `self::`, `super::` or `crate::proto` path (p5 r1) would hide paths: each panics.
fn proto_paths(text: &str) -> Vec<Vec<String>> {
    let toks = tokens(text);
    let mut out = Vec::new();
    for at in 0..toks.len() {
        if toks[at] != "proto" {
            continue;
        }
        let next = toks.get(at + 1);
        assert_ne!(next, Some(&"as"), "a `proto` rename hides its paths");
        let relative = at > 1 && matches!(toks[at - 2], "self" | "super" | "crate");
        assert!(
            !(relative && toks[at - 1] == "::"),
            "a module-relative `proto` path hides its names"
        );
        if next == Some(&"::") && (at == 0 || toks[at - 1] != "::") {
            use_tree(&toks, at, &[], &mut out);
        }
    }
    out
}

/// The `grax_wire` paths of `text`, with its `proto::…` paths when it imports `proto`.
fn consumer_paths(text: &str) -> Vec<Vec<String>> {
    let mut paths = wire_paths(text);
    if paths.iter().any(|path| *path == ["proto"]) {
        paths.extend(proto_paths(text));
    }
    paths
}

/// The criterion-2 name of a `grax_wire` path: `module::item` under a public module (N6), otherwise
/// the first segment (so `use grax_wire::proto;` names the module `proto`).
fn top_level_name(path: &[String]) -> String {
    match path {
        [module, item, ..] if PATH_MODULES.contains(&module.as_str()) => {
            format!("{module}::{item}")
        }
        _ => path[0].clone(),
    }
}

/// The comment-stripped text (literals kept) of every `.rs` file under `roots` naming `grax_wire`.
fn consumer_texts(roots: &[PathBuf]) -> Vec<(PathBuf, String)> {
    let mut files = Vec::new();
    for root in roots {
        collect_rs_files(root, &mut files);
    }
    files
        .into_iter()
        .filter_map(|path| {
            let text = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()));
            text.contains("grax_wire")
                .then(|| (path, strip_comments(&text, true)))
        })
        .collect()
}

/// The top-level names the `grax_wire` paths of `texts` reference.
fn top_level_names(texts: &[(PathBuf, String)]) -> BTreeSet<String> {
    texts
        .iter()
        .flat_map(|(_, text)| consumer_paths(text))
        .filter(|path| !path.is_empty())
        .map(|path| top_level_name(&path))
        .collect()
}

/// The names a surface text imports: its `use` items only, not its `proto::` use-sites (p5 D2),
/// read with literals blanked so that planted self-test text is not an import (p4 D2).
fn surface_names(text: &str) -> BTreeSet<String> {
    wire_paths(&strip_comments(text, false))
        .iter()
        .filter(|path| !path.is_empty())
        .map(|path| top_level_name(path))
        .collect()
}

/// The `proto::{ExecutionMode,ServiceState}::V` variants of `texts` (division §3.6, B1), keyed
/// `Enum::V`. A lower-case `V` (`try_from`) is not a variant; anything else, a glob included, is.
fn proto_variants(texts: &[(PathBuf, String)]) -> BTreeSet<String> {
    texts
        .iter()
        .flat_map(|(_, text)| consumer_paths(text))
        .filter_map(|path| match &path[..] {
            [module, ty, v, ..]
                if module == "proto"
                    && matches!(ty.as_str(), "ExecutionMode" | "ServiceState")
                    && !v.starts_with(char::is_lowercase) =>
            {
                Some(format!("{ty}::{v}"))
            }
            _ => None,
        })
        .collect()
}

/// The consumer texts under the four roots, each consumer crate root contributing a file.
fn workspace_texts() -> Vec<(PathBuf, String)> {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let roots: Vec<PathBuf> = CONSUMER_ROOTS
        .iter()
        .map(|root| workspace.join(root))
        .collect();
    let texts = consumer_texts(&roots);
    for root in &roots[..3] {
        let found = texts.iter().any(|(path, _)| path.starts_with(root));
        assert!(found, "no consumer file under `{}`", root.display());
    }
    texts
}

/// Criterion 2: every top-level and `proto` name a consumer references is imported here, with
/// `all_cases` at both of its paths (W6a F1, N6).
#[test]
fn consumer_referenced_names_are_imported_by_the_surface() {
    let consumer = top_level_names(&workspace_texts());
    let surface = surface_names(include_str!("consumer_surface.rs"));
    assert!(!consumer.is_empty(), "no consumer references `grax_wire`");
    for name in ["all_cases", "fixtures::all_cases"] {
        assert!(surface.contains(name), "the surface must import `{name}`");
    }
    let missing: Vec<_> = consumer.difference(&surface).collect();
    assert!(
        missing.is_empty(),
        "consumers reference names `consumer_surface.rs` does not import: {missing:?}"
    );
}

/// B1 (the W4 carry): every `proto::ExecutionMode`/`proto::ServiceState` variant a consumer uses is
/// named here; the surface names all 10 (`src/proto.rs:53-58`, `:510-517`).
#[test]
fn consumer_used_proto_variants_are_named_by_the_surface() {
    let consumer = proto_variants(&workspace_texts());
    let text = strip_comments(include_str!("consumer_surface.rs"), false);
    let surface = proto_variants(&[(PathBuf::new(), text)]);
    assert!(!consumer.is_empty(), "no consumer uses a `proto` variant");
    assert_eq!(surface.len(), 10, "{surface:?}");
    let missing: Vec<_> = consumer.difference(&surface).collect();
    assert!(
        missing.is_empty(),
        "consumers use variants `consumer_surface.rs` does not name: {missing:?}"
    );
}

#[test]
fn lexer_strips_comments_and_keeps_literals() {
    let text =
        "/// grax_wire::Bogus\na /* x /* y */ z */ b \"http://x\" \"\\\"//\" '\"' '\\'' r#\"//\"# cr#\"/*\"# &'a ()\n";
    assert_eq!(
        strip_comments(text, true),
        "\na   b \"http://x\" \"\\\"//\" '\"' '\\'' r#\"//\"# cr#\"/*\"# &'a ()\n"
    );
    assert_eq!(
        strip_comments(text, false),
        "\na   b \"\" \"\" \"\" \"\" \"\" \"\" &'a ()\n"
    );
}

#[test]
fn scanner_reads_use_trees_paths_and_full_module_paths() {
    let tree = TempTree::new("scan");
    tree.write(
        "a/nested.rs",
        "use grax_wire::{\n    fixtures::{all_cases, FixtureCase},\n    \
         proto::{self, RowBatch},\n    WireCell as Cell,\n};\n",
    );
    tree.write(
        "b.rs",
        "pub use ::grax_wire::{self, cell::MAX_NESTING_DEPTH};\n\
         fn f() { grax_wire::from_json::<Cell>(\"{}\"); grax_wire\n    ::version::WireVersion(2); }\n",
    );
    tree.write(
        "c.rs",
        "/// grax_wire::Bogus\n/* /* grax_wire::Nested */ */\n\
         const S: &str = \"http://grax_wire::Literal\";\n",
    );
    tree.write("d.txt", "use grax_wire::NotRust;\n");
    tree.write("e.rs", "impl grax_wire::A for grax_wire::B {}\n");
    let names = top_level_names(&consumer_texts(std::slice::from_ref(&tree.0)));
    let expected = [
        "A",
        "B",
        "Literal",
        "WireCell",
        "cell::MAX_NESTING_DEPTH",
        "fixtures::FixtureCase",
        "fixtures::all_cases",
        "from_json",
        "proto",
        "proto::RowBatch",
        "version::WireVersion",
    ];
    assert_eq!(names, expected.map(String::from).into());
    let surface = surface_names(
        "use grax_wire::{cell::MAX_VALUE_BYTES, fixtures::{all_cases, FixtureCase}, proto};\n\
         use grax_wire::{from_json, proto::RowBatch, version::WireVersion, WireCell};\n\
         const S: &str = \"grax_wire::Literal\";\n",
    );
    let missing: Vec<_> = names.difference(&surface).collect();
    assert_eq!(missing, ["A", "B", "Literal", "cell::MAX_NESTING_DEPTH"]);
    let dir = tree.0.clone();
    drop(tree);
    assert!(!dir.exists(), "the temp tree is removed on drop");
}

/// D4 as corrected by review r1, and the `proto` renames (A5.1): each form that would hide a name
/// panics.
#[test]
fn scanner_fails_closed_on_hidden_paths() {
    for text in [
        "use grax_wire as gw;",
        "use grax_wire::{self as gw};",
        "use {grax_wire::{WireCell}, std::fmt};",
        "use grax_wire::proto as p;",
        "use grax_wire::{proto as p, WireCell};",
        "use grax_wire::proto; use proto as p;",
        "use grax_wire::proto; fn f() { self::proto::A; }",
        "use grax_wire::proto; fn f() { super::proto::A; }",
        "use grax_wire::proto; fn f() { crate::proto::A; }",
    ] {
        let scan = std::panic::catch_unwind(|| consumer_paths(text));
        assert!(scan.is_err(), "`{text}` must fail closed");
    }
}

/// Piece 2-ii: `proto::` paths count only in a file importing `proto` and not after `::`; a
/// `use proto::{…}` tree expands; variants skip `try_from` and unqualified uses, and keep a glob.
#[test]
fn scanner_reads_proto_paths_and_variants() {
    let tree = TempTree::new("proto");
    tree.write(
        "p.rs",
        "use grax_wire::{proto, WireCell};\nuse proto::{row_batch, Row};\n\
         use proto::ExecutionMode::*;\nfn f() { proto::RunRequest { mode: proto::ExecutionMode::Auto as i32 };\n\
         proto::value::Kind::IntValue(1); proto::ServiceState::try_from(1);\n\
         ServiceState::Running; tonic::proto::Other; }\n",
    );
    tree.write(
        "q.rs",
        "fn g() { proto::Unimported; grax_wire::proto::ServiceState::Bogus; }\n",
    );
    let texts = consumer_texts(std::slice::from_ref(&tree.0));
    let expected = [
        "WireCell",
        "proto",
        "proto::ExecutionMode",
        "proto::Row",
        "proto::RunRequest",
        "proto::ServiceState",
        "proto::row_batch",
        "proto::value",
    ];
    let consumer = top_level_names(&texts);
    assert_eq!(consumer, expected.map(String::from).into());
    let variants = proto_variants(&texts);
    let expected = [
        "ExecutionMode::*",
        "ExecutionMode::Auto",
        "ServiceState::Bogus",
    ];
    assert_eq!(variants, expected.map(String::from).into());
    let surface = "use grax_wire::{proto::{self, ExecutionMode, Row, RunRequest}, WireCell};\n\
                   const _: () = { let _ = [proto::ExecutionMode::Auto]; proto::value::Kind; };\n\
                   const S: &str = \"grax_wire::proto::ServiceState\";\n";
    let names = surface_names(surface);
    let missing: Vec<_> = consumer.difference(&names).collect();
    assert_eq!(
        missing,
        ["proto::ServiceState", "proto::row_batch", "proto::value"]
    );
    let named = proto_variants(&[(PathBuf::new(), strip_comments(surface, false))]);
    let missing: Vec<_> = variants.difference(&named).collect();
    assert_eq!(missing, ["ExecutionMode::*", "ServiceState::Bogus"]);
}
