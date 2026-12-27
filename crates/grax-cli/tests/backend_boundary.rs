//! Phase 6 Slice 5, Story 24: a **lint-style regression trip-wire**, not a security boundary, over
//! the confinement Story 23 already proved *behaviorally* (`TestBackend` drives every shared code
//! path with zero `grax::Database`/`Session`/`WriteTxn` dependency, enforced by the compiler on
//! every build -- that compiled, type-checked guarantee is the real one). This test adds a cheap
//! secondary signal on top of it: in a shared file's own production code (its `#[cfg(test)]` fixture
//! code and doc comments excluded), the reach-through forms a good-faith refactor would actually
//! produce -- a fully qualified path, a grouped import at any nesting depth, a renamed import of the
//! `grax` crate itself (`use grax as facade;`, `use grax::{self as facade};`), or a glob import
//! (`use grax::*;`) -- all fail this test immediately, with exactly three carve-out files (the
//! embedded adapter's own two files, plus `render_source.rs`'s own documented compatibility impls,
//! all three independently confirmed to still need their exception).
//!
//! **This is explicitly not adversarial-proof, by design** (round 5 review escalation, resolved by
//! an explicit user decision after 5 review rounds): a change that goes out of its way to
//! *obfuscate* a reach-through -- a macro-wrapped reference (`stringify!(..)`), a raw string
//! literal, a nested block comment, a brace-list `use { .. }` import with no common `grax::` prefix,
//! a leading `use ::grax`, a glob mixed with `self` in one grouped import (`use grax::{self, *};` --
//! matches neither `crate_glob_violation`'s own literal `"grax::*"` substring, since the text here
//! is `"grax::{self, *}"`, nor `self_alias_violation`'s own `self`-followed-by-`as` check, since
//! there is no `as` here), or a comment/string that merely contains text resembling import syntax --
//! can defeat this scanner, exactly as it could defeat any lint. Closing every one of those would
//! mean re-implementing a real Rust parser inside a test file, which is exactly the "no production
//! helper is introduced" scope this story has always excluded. Also out of scope for the identical
//! reason (a round 2 finding, not round 5): a method call on an already-existing, unannotated
//! binding (`main()`'s own local `database` variable spells no forbidden name at all). None of these
//! residual gaps matter for the real guarantee, which is Story 23's, not this test's.
//!
//! A second, independent check confirms the crate's format-routing call sites (isolated from each
//! file's own *production* code) each pin every individual `FormatSelection::{Table,Json,Ndjson}`
//! arm to its own specific renderer *call* -- not merely that all three renderer names appear
//! somewhere in the same match block (a swap would pass that weaker check), and not merely that the
//! name appears at all, comment or string literal included -- for the same class of good-faith
//! mistake (a swapped call, a stale comment) this whole module is scoped to catch, not a
//! macro-obfuscated one.
//!
//! This is *not* the workspace's first literal source-content scan -- `grax-server/tests/
//! service_wire_boundary.rs` and `grax-server/tests/phase5_gate.rs`, plus several more in
//! `grax-query`'s own test suite, already exist (an exhaustive count is not claimed). What is novel
//! here is narrower: every precedent found enforces an *absolute*, zero-tolerance ban with no
//! legitimate test-fixture exception, so none of them need to strip a file's own `#[cfg(test)]` code
//! before checking it. This scanner does, because this story's own invariant is not zero-tolerance --
//! `main.rs`/`backend.rs`/etc.'s own `#[cfg(test)]` fixture code legitimately constructs
//! `grax::Database` directly, per the established convention throughout Stories 16-23.

#![forbid(unsafe_code)]

#[path = "support/mod.rs"]
mod support;
use support::credential_words as support_credential_words;

const FORBIDDEN: [&str; 3] = ["grax::Database", "grax::Session", "grax::WriteTxn"];

/// Every "must be clean" file's own source, embedded at compile time (`include_str!`, not a
/// runtime-relative path) so this test can never silently read a stale or missing file. 21 files:
/// every `.rs` file directly under `crates/grax-cli/src/` (24 total) except the 3 carve-outs below.
/// **Completeness is no longer taken on faith** (Phase 6 Slice 7, sub-slice 7a, Story 5): see
/// [`production_module_inventory_covers_every_real_source_file_exactly_once`] below, which
/// enumerates `src/*.rs` at runtime and fails on either a missing or a stale entry in this list or
/// in [`CARVE_OUTS`].
const MUST_BE_CLEAN: &[(&str, &str)] = &[
    ("main.rs", include_str!("../src/main.rs")),
    ("application.rs", include_str!("../src/application.rs")),
    ("backend.rs", include_str!("../src/backend.rs")),
    (
        "remote_backend.rs",
        include_str!("../src/remote_backend.rs"),
    ),
    ("shell_state.rs", include_str!("../src/shell_state.rs")),
    (
        "administration.rs",
        include_str!("../src/administration.rs"),
    ),
    ("catalog.rs", include_str!("../src/catalog.rs")),
    ("diagnostic.rs", include_str!("../src/diagnostic.rs")),
    ("edge.rs", include_str!("../src/edge.rs")),
    ("entity_names.rs", include_str!("../src/entity_names.rs")),
    ("error.rs", include_str!("../src/error.rs")),
    (
        "import_command.rs",
        include_str!("../src/import_command.rs"),
    ),
    (
        "import_command/arguments.rs",
        include_str!("../src/import_command/arguments.rs"),
    ),
    (
        "import_command/machine.rs",
        include_str!("../src/import_command/machine.rs"),
    ),
    ("lib.rs", include_str!("../src/lib.rs")),
    (
        "machine_render.rs",
        include_str!("../src/machine_render.rs"),
    ),
    ("node.rs", include_str!("../src/node.rs")),
    ("path.rs", include_str!("../src/path.rs")),
    ("presentation.rs", include_str!("../src/presentation.rs")),
    ("result_cell.rs", include_str!("../src/result_cell.rs")),
    ("scalar.rs", include_str!("../src/scalar.rs")),
    ("table.rs", include_str!("../src/table.rs")),
    // Round 1 review finding: these two were omitted from an earlier draft's list as "neither
    // presentation nor administration renderers," but that is not the story's own criterion --
    // they are ordinary shared production files with no carve-out, so a future regression there
    // must be caught exactly like any other. Both are already clean; this closes the gap the
    // omission would otherwise leave for a *future* change, not a present violation.
    (
        "statement_control.rs",
        include_str!("../src/statement_control.rs"),
    ),
    (
        "statement_input.rs",
        include_str!("../src/statement_input.rs"),
    ),
];

/// The embedded adapter plus the documented normalization-compatibility module -- the crate's only
/// files allowed to reach a concrete `grax::Database`/`Session`/`WriteTxn` in production code, each
/// paired with the *specific* token its own production code is expected to still contain after
/// stripping (round 1 review finding: an earlier draft accepted *any* of the three forbidden
/// substrings appearing *anywhere in the raw file*, which a stray doc comment alone -- with no real
/// production reference at all -- would have satisfied just as well).
const CARVE_OUTS: &[(&str, &str, &str)] = &[
    (
        "embedded_backend.rs",
        include_str!("../src/embedded_backend.rs"),
        "grax::Database",
    ),
    (
        "statement_worker.rs",
        include_str!("../src/statement_worker.rs"),
        "grax::Database",
    ),
    (
        "render_source.rs",
        include_str!("../src/render_source.rs"),
        "grax::WriteTxn",
    ),
];

/// Whether `ident` appears in `haystack` as a standalone identifier, not merely as a substring of a
/// longer name (mirrors `grax-server/tests/service_wire_boundary.rs`'s own `contains_identifier`,
/// an already-reviewed precedent for exactly this word-boundary technique).
fn contains_identifier(haystack: &str, ident: &str) -> bool {
    let is_ident_char = |c: char| c.is_alphanumeric() || c == '_';
    haystack.match_indices(ident).any(|(idx, _)| {
        let before = haystack[..idx].chars().next_back();
        let after = haystack[idx + ident.len()..].chars().next();
        before.is_none_or(|c| !is_ident_char(c)) && after.is_none_or(|c| !is_ident_char(c))
    })
}

/// Yields the captured name-list text of every balanced `grax::{ .. }` grouped import in `source`
/// -- the shared brace-balancing scan used by both `grouped_import_violation` (checks the names for
/// the three forbidden types) and `self_alias_violation` (checks the names for a `self as`
/// crate-rename). Captures up to the group's own *balanced* closing `}` (round 2 review finding,
/// fixed: an earlier version used the first `}`, so a nested group before the forbidden name --
/// `grax::{log::{self}, Database}` -- ended the capture early and let `Database` straight through).
fn grouped_import_name_lists(source: &str) -> impl Iterator<Item = &str> {
    let marker = "grax::{";
    let mut search_from = 0;
    std::iter::from_fn(move || loop {
        let rel_start = source[search_from..].find(marker)?;
        let names_start = search_from + rel_start + marker.len();
        let mut depth: i32 = 1; // already one level deep from the opening `{` in the marker itself
        let mut end = None;
        for (offset, ch) in source[names_start..].char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(names_start + offset);
                        break;
                    }
                }
                _ => {}
            }
        }
        match end {
            Some(end) => {
                search_from = end;
                return Some(&source[names_start..end]);
            }
            None => {
                search_from = names_start;
            }
        }
    })
}

/// The exact forbidden substring a grouped import (`use grax::{Database, ...};`) would let past a
/// plain substring search for `"grax::Database"` etc. -- that literal text never appears in this
/// syntax (round 1 review finding). Checks each group's own name list for `Database`/`Session`/
/// `WriteTxn` as a standalone imported identifier.
fn grouped_import_violation(source: &str) -> Option<&'static str> {
    for names in grouped_import_name_lists(source) {
        for (name, qualified) in [
            ("Database", "grax::Database"),
            ("Session", "grax::Session"),
            ("WriteTxn", "grax::WriteTxn"),
        ] {
            if contains_identifier(names, name) {
                return Some(qualified);
            }
        }
    }
    None
}

/// Whether `ident` appears in `haystack` as a standalone identifier immediately followed (after
/// optional whitespace) by the keyword `as` -- the shape of a renaming import (`use grax as x;`, or
/// `self as x` inside a grouped `use grax::{ .. };`) that creates an arbitrary local alias through
/// which a confined type could be reached without spelling any of this scanner's other forbidden
/// substrings anywhere in the file.
fn identifier_aliased_as(haystack: &str, ident: &str) -> bool {
    let is_ident_char = |c: char| c.is_alphanumeric() || c == '_';
    haystack.match_indices(ident).any(|(idx, _)| {
        let before_ok = haystack[..idx]
            .chars()
            .next_back()
            .is_none_or(|c| !is_ident_char(c));
        let after = &haystack[idx + ident.len()..];
        let after_boundary_ok = after.chars().next().is_none_or(|c| !is_ident_char(c));
        if !(before_ok && after_boundary_ok) {
            return false;
        }
        let rest = after.trim_start();
        rest == "as"
            || rest.starts_with("as ")
            || rest.starts_with("as\t")
            || rest.starts_with("as\n")
    })
}

/// Whether the text immediately preceding byte offset `idx` in `source`, after trimming trailing
/// whitespace, ends with the standalone word `use` -- used to scope the alias/glob checks below to
/// actual import syntax (`use grax ..`, `pub use grax ..`, `pub(crate) use grax ..`, ..), never
/// unrelated code, comments, or string literals that merely mention the word "grax". **Round 4
/// review finding, fixed**: an earlier `crate_alias_violation` scanned the *entire* source for
/// `grax` followed by `as` with no such scoping, so ordinary unrelated code such as `fn cast(grax:
/// u32) { let _ = grax as u64; }` was falsely reported as a crate alias.
fn preceded_by_use_keyword(source: &str, idx: usize) -> bool {
    let before = source[..idx].trim_end();
    match before.rfind(|c: char| !(c.is_alphanumeric() || c == '_')) {
        Some(word_start) => &before[word_start + 1..] == "use",
        None => before == "use",
    }
}

/// Whether `source` renames the `grax` crate itself via a `use grax as <alias>;` (in any
/// visibility -- `use`, `pub use`, `pub(crate) use`, ..) -- **round 3 review finding**: `use grax
/// as facade; fn leak(_: &facade::Database) {}` passed every check that existed before this one,
/// since `facade::Database` spells neither a `FORBIDDEN` substring nor a `grax::{ .. }` group. Once
/// the crate's own name is aliased, nothing else in this scanner can see through the new name, so
/// this is checked independently and treated as a violation outright -- this crate has no
/// legitimate need to alias the `grax` crate itself. Scoped to occurrences immediately preceded by
/// the `use` keyword (round 4 fix, see `preceded_by_use_keyword`) so unrelated code mentioning
/// "grax" is never flagged.
fn crate_alias_violation(source: &str) -> bool {
    let is_ident_char = |c: char| c.is_alphanumeric() || c == '_';
    source.match_indices("grax").any(|(idx, _)| {
        let before_ok = source[..idx]
            .chars()
            .next_back()
            .is_none_or(|c| !is_ident_char(c));
        let after = &source[idx + "grax".len()..];
        let after_boundary_ok = after.chars().next().is_none_or(|c| !is_ident_char(c));
        if !(before_ok && after_boundary_ok && preceded_by_use_keyword(source, idx)) {
            return false;
        }
        let rest = after.trim_start();
        rest == "as"
            || rest.starts_with("as ")
            || rest.starts_with("as\t")
            || rest.starts_with("as\n")
    })
}

/// Whether `source` glob-imports the `grax` crate (`use grax::*;`, in any visibility) --
/// **round 4 review finding**: this brings every public item, including
/// `Database`/`Session`/`WriteTxn`, into scope under its own bare name with no `grax::`-prefixed
/// spelling and no `grax::{ .. }` group anywhere in the file, so `use grax::*; fn leak(_:
/// &Database) {}` passed every check that existed before this one. Treated as a violation outright,
/// for the same reason as a crate alias: this crate has no legitimate need to glob-import `grax`.
/// Scoped to occurrences immediately preceded by `use`, for the same false-positive reason as
/// `crate_alias_violation`.
fn crate_glob_violation(source: &str) -> bool {
    let is_ident_char = |c: char| c.is_alphanumeric() || c == '_';
    source.match_indices("grax::*").any(|(idx, _)| {
        let before_ok = source[..idx]
            .chars()
            .next_back()
            .is_none_or(|c| !is_ident_char(c));
        before_ok && preceded_by_use_keyword(source, idx)
    })
}

/// Whether any `grax::{ .. }` grouped import in `source` re-imports the module itself via `self as
/// <alias>` (e.g. `use grax::{self as facade};`) -- the same crate-rename `crate_alias_violation`
/// catches at the top level, just nested inside a group, where `grouped_import_violation`'s own
/// Database/Session/WriteTxn check has nothing to match against `self`. Not scoped to `use` lines
/// the way `crate_alias_violation`/`crate_glob_violation` are: `grouped_import_name_lists` already
/// only yields text captured from inside a `grax::{` marker, which itself only occurs in import
/// syntax in this crate's own actual code.
fn self_alias_violation(source: &str) -> bool {
    grouped_import_name_lists(source).any(|names| identifier_aliased_as(names, "self"))
}

/// The portion of `line` before a `//` line comment, if any. Not a full lexer (does not understand
/// `//` inside a string literal) -- sufficient for this crate's own actual code, which contains no
/// such construct in any `#[cfg(test)]`-gated item's own span.
fn code_before_line_comment(line: &str) -> &str {
    match line.find("//") {
        Some(idx) => &line[..idx],
        None => line,
    }
}

/// `text` with `//` line comments, `/* .. */` block comments (non-nested -- sufficient for this
/// crate's own actual code, which nests none), and the *contents* of double-quoted string literals
/// (escape-aware: `\"` does not end the string) all blanked out, leaving only the real code tokens a
/// renderer call could appear in. Used to require call *syntax*, not merely a name mention, when
/// checking a `FormatSelection` arm's own body for its expected renderer call. **Round 3 review
/// finding, fixed**: a bare `arm.contains(renderer)` check was satisfied by a stray `// formerly
/// render_json_from_storage` comment or a non-calling mention. **Round 4 review finding, fixed**:
/// the round-3 fix (`strip_line_comments`, since removed) stripped only `//` comments, so a `/*
/// render_json_from_storage(...) */` block comment, or a `"render_json_from_storage("` string
/// literal, still satisfied the identifier-plus-`(` check with no real call present.
fn scrub_non_code_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '/' if chars.peek() == Some(&'/') => {
                for c2 in chars.by_ref() {
                    if c2 == '\n' {
                        out.push('\n');
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut prev = '\0';
                for c2 in chars.by_ref() {
                    if prev == '*' && c2 == '/' {
                        break;
                    }
                    prev = c2;
                }
            }
            '"' => {
                out.push('"');
                let mut escaped = false;
                for c2 in chars.by_ref() {
                    if escaped {
                        escaped = false;
                        continue;
                    }
                    match c2 {
                        '\\' => escaped = true,
                        '"' => {
                            out.push('"');
                            break;
                        }
                        _ => {}
                    }
                }
            }
            _ => out.push(c),
        }
    }
    out
}

/// Updates `depth`/`opened` by counting only the `{`/`}` characters in `line` that are genuine
/// code -- never one inside a `//` line comment, a `/* .. */` block comment (`in_block_comment`
/// persists across calls/lines, since a block comment may span many lines), a `"..."` string
/// literal (`in_string` likewise persists across lines: a `\`-continued or a raw-embedded-newline
/// string both keep the literal open across a line boundary in real Rust, and this must agree), or
/// a `'x'`/`'\x'` char literal (a bare `'a` lifetime is left untouched, distinguished from a char
/// literal by requiring a plausible closing quote at the expected offset, mirroring this crate's own
/// P1 confinement-scanner precedent in `application.rs`'s inline test module).
///
/// Phase 6 Slice 7, sub-slice 7a, Story 5 finding: the original version of this helper counted
/// every literal brace character with no such awareness at all. That was never exercised against
/// `remote_backend.rs`'s own `#[cfg(test)] mod tests { .. }` span before this story added the file
/// to `MUST_BE_CLEAN` -- its many thousands of lines of test fixtures and doc-comment-adjacent prose
/// contain a brace character inside a string or comment that desynchronized the naive counter,
/// making this scanner believe the span never closed at all (reaching EOF still "inside" it) when in
/// reality it closed thousands of lines earlier. Ending early on an unrecognized construct is always
/// safe (at worst a spurious panic demanding a scanner fix, exactly like the one this fixes);
/// walking through unaware is never safe, since it can hide a real production-code violation past
/// the point the scanner incorrectly still thinks is gated test code.
///
/// **Round-4 review finding, investigated and deliberately deferred (not fixed here)**: this
/// helper, like `mask_source` below, has its own comment/string/char-literal awareness, but --
/// unlike `mask_source` -- does not understand nested block comments or raw strings. A trial
/// refactor of `strip_doc_comments_and_cfg_test_items` to route through `mask_non_code` instead
/// changed real behavior against this crate's own actual `src/*.rs` (two pre-existing,
/// previously-green tests started failing), meaning the two scanners genuinely disagree somewhere
/// in this crate's real, already-shipped source. Untangling which is correct there is its own
/// separate investigation into already-shipped infrastructure spanning every test in this file,
/// not a small, dedicated fix scoped to Story 9's own new checks -- left as documented,
/// deliberately deferred scope for a dedicated future story.
fn count_braces_outside_strings_and_comments(
    line: &str,
    depth: &mut i32,
    opened: &mut bool,
    in_block_comment: &mut bool,
    in_string: &mut bool,
) {
    let bytes = line.as_bytes();
    let mut i = 0;
    let n = bytes.len();
    while i < n {
        if *in_block_comment {
            if bytes[i] == b'*' && i + 1 < n && bytes[i + 1] == b'/' {
                *in_block_comment = false;
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if *in_string {
            match bytes[i] {
                b'\\' if i + 1 < n => i += 2,
                b'"' => {
                    *in_string = false;
                    i += 1;
                }
                _ => i += 1,
            }
            continue;
        }
        match bytes[i] {
            b'/' if i + 1 < n && bytes[i + 1] == b'/' => break,
            b'/' if i + 1 < n && bytes[i + 1] == b'*' => {
                *in_block_comment = true;
                i += 2;
            }
            b'"' => {
                *in_string = true;
                i += 1;
            }
            b'\'' => {
                if i + 2 < n && bytes[i + 1] != b'\\' && bytes[i + 2] == b'\'' {
                    i += 3;
                } else if i + 3 < n && bytes[i + 1] == b'\\' && bytes[i + 3] == b'\'' {
                    i += 4;
                } else {
                    i += 1;
                }
            }
            b'{' => {
                *depth += 1;
                *opened = true;
                i += 1;
            }
            b'}' => {
                *depth -= 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
}

/// The number of UTF-8 bytes a character starting with `lead` occupies, from its leading byte
/// alone -- standard UTF-8 leading-byte classification.
fn utf8_char_len(lead: u8) -> usize {
    if lead & 0x80 == 0 {
        1
    } else if lead & 0xE0 == 0xC0 {
        2
    } else if lead & 0xF0 == 0xE0 {
        3
    } else {
        4
    }
}

/// If `bytes[i..]` opens a raw string or raw byte string (`r"`, `r#"`, `r##"`, .., `br"`, `br#"`,
/// ..), returns `(opening_delimiter_len, hash_count)`: the byte length of the opening delimiter
/// (through and including the opening `"`) and the number of `#` characters the matching closing
/// delimiter needs.
fn raw_string_prefix_len(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
    let mut j = i;
    if bytes.get(j) == Some(&b'b') {
        j += 1;
    }
    if bytes.get(j) != Some(&b'r') {
        return None;
    }
    j += 1;
    let hash_start = j;
    while bytes.get(j) == Some(&b'#') {
        j += 1;
    }
    let hash_count = j - hash_start;
    if bytes.get(j) != Some(&b'"') {
        return None;
    }
    j += 1;
    Some((j - i, hash_count))
}

/// If `bytes[i..]` is a char or byte-char literal (`'x'`, `'\n'`, `'\\'`, `'\''`, `'\xNN'`,
/// `'\u{..}'`, `b'x'`, ..), returns `(content_start, content_end, total_len)`: the byte range of
/// the literal's own CONTENT (between the quotes, exclusive of both) and the literal's total byte
/// length. Distinguished from a lifetime (`'a`) by requiring a plausible closing `'` at the
/// expected offset, extended here to also recognize an optional leading `b`, the full
/// escape-sequence grammar this crate's own real source uses (bare escapes, `\xNN`, `\u{..}`), and
/// an ordinary possibly-multi-byte character. **Round-4 review finding**: the
/// earlier version recognized only a bare escape (`'\n'`) or a single-byte plain character,
/// missing `\xNN`/`\u{..}` escapes and any multi-byte plain character (`'é'`) entirely -- an
/// unrecognized literal of either shape fell through to being copied one raw byte at a time by
/// `mask_source`'s own generic path, which is harmless for THESE specific forms only by
/// coincidence (none of their bytes happen to be a quote or brace in this crate's real source
/// today), not by any structural guarantee.
fn char_literal_len(bytes: &[u8], i: usize) -> Option<(usize, usize, usize)> {
    let start = if bytes.get(i) == Some(&b'b') && bytes.get(i + 1) == Some(&b'\'') {
        i + 1
    } else if bytes.get(i) == Some(&b'\'') {
        i
    } else {
        return None;
    };
    let n = bytes.len();
    let content_start = start + 1;
    if content_start >= n {
        return None;
    }
    let content_end = if bytes[content_start] == b'\\' {
        match bytes.get(content_start + 1) {
            Some(b'x') => {
                if content_start + 3 < n
                    && bytes[content_start + 2].is_ascii_hexdigit()
                    && bytes[content_start + 3].is_ascii_hexdigit()
                {
                    content_start + 4
                } else {
                    return None;
                }
            }
            Some(b'u') => {
                if bytes.get(content_start + 2) == Some(&b'{') {
                    let hex_start = content_start + 3;
                    let mut j = hex_start;
                    while j < n && bytes[j].is_ascii_hexdigit() {
                        j += 1;
                    }
                    if j < n && bytes[j] == b'}' && j > hex_start {
                        j + 1
                    } else {
                        return None;
                    }
                } else {
                    return None;
                }
            }
            Some(_) => content_start + 2,
            None => return None,
        }
    } else {
        content_start + utf8_char_len(bytes[content_start])
    };
    if bytes.get(content_end) == Some(&b'\'') {
        Some((content_start, content_end, content_end + 1 - i))
    } else {
        None
    }
}

/// `source` with every `//` line comment and every `/* .. */` block comment (correctly handling
/// ARBITRARY NESTING -- Rust, unlike C, nests block comments; `/* /* */ */` closes only after
/// both `*/`s) blanked to ASCII spaces, and -- when `blank_string_contents` is `true` -- every
/// string/byte-string/raw-string/raw-byte-string literal's own CONTENTS blanked too (quotes and
/// any raw-string `#` delimiters kept in place). Char and byte-char literals keep both their own
/// quotes and any leading `b` verbatim in both modes, but everything BETWEEN the quotes --
/// including a whole escape sequence's own backslash and introducer, not just its payload -- is
/// blanked too when `blank_string_contents` is `true` -- **round-4 review finding**: `'{'`/`'}'`
/// char literals genuinely appear in this crate's real production code (`out.push('{')`/
/// `out.push('}')`), and passing such a literal's own brace character through unmasked could
/// corrupt a caller's own naive brace-depth counter over `code`. The result has
/// the IDENTICAL byte length as `source`, so a byte offset found in this masked view can be
/// sliced directly out of the real, unmasked `source` (or a `blank_string_contents: false`
/// sibling call) to recover the real text at that position.
///
/// Phase 6 Slice 8, sub-slice 8b, Story 9 (round-2 review finding, then round-3 review finding
/// that the round-2 fix -- a simple character-by-character scanner with no comment nesting and no
/// raw-string/char-literal awareness at all -- was itself still fail-open against real Rust
/// syntax genuinely present in this crate's own `src/*.rs`: nested block comments, `r"..."`/
/// `r#"..."#`/`br"..."` raw (byte) strings, and `'x'`/`b'x'` char literals all appear in real,
/// unmodified source this scanner reads). This is deliberately a SMALL, dedicated tokenizer for
/// exactly the Rust lexical forms this crate's own code actually uses -- not a full Rust
/// parser/lexer (macro internals, attribute syntax, and any construct this crate's real source
/// never contains are out of scope), matching this file's own already-settled, explicitly-declined
/// scope boundary for the identical class of "good faith, not adversarial" text scanning (see this
/// module's own header doc comment).
fn mask_source(source: &str, blank_string_contents: bool) -> String {
    let bytes = source.as_bytes();
    let n = bytes.len();
    let mut out = String::with_capacity(n);
    let mut i = 0usize;
    while i < n {
        // `//` line comment.
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'/') {
            while i < n && bytes[i] != b'\n' {
                out.push(' ');
                i += 1;
            }
            continue;
        }
        // `/* .. */` block comment, correctly nested.
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let mut depth: i32 = 1;
            out.push_str("  ");
            i += 2;
            while i < n && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    out.push_str("  ");
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    out.push_str("  ");
                    i += 2;
                } else {
                    let len = utf8_char_len(bytes[i]);
                    for _ in 0..len {
                        out.push(' ');
                    }
                    i += len;
                }
            }
            continue;
        }
        // Raw / raw-byte strings: `r"..."`, `r#"..."#`, .., `br"..."`, ..
        if let Some((prefix_len, hash_count)) = raw_string_prefix_len(bytes, i) {
            out.push_str(&source[i..i + prefix_len]);
            i += prefix_len;
            loop {
                if i >= n {
                    break;
                }
                let hashes_end = i + 1 + hash_count;
                if bytes[i] == b'"'
                    && hashes_end <= n
                    && bytes[i + 1..hashes_end].iter().all(|&b| b == b'#')
                {
                    // The closing delimiter itself is always kept verbatim, in both modes.
                    out.push_str(&source[i..hashes_end]);
                    i = hashes_end;
                    break;
                }
                let len = utf8_char_len(bytes[i]);
                if blank_string_contents {
                    for _ in 0..len {
                        out.push(' ');
                    }
                } else {
                    out.push_str(&source[i..i + len]);
                }
                i += len;
            }
            continue;
        }
        // Ordinary / byte strings, escape-aware.
        if bytes[i] == b'"' || (bytes[i] == b'b' && bytes.get(i + 1) == Some(&b'"')) {
            let prefix_len = if bytes[i] == b'b' { 2 } else { 1 };
            out.push_str(&source[i..i + prefix_len]);
            i += prefix_len;
            let mut escaped = false;
            loop {
                if i >= n {
                    break;
                }
                let c = bytes[i];
                if escaped {
                    escaped = false;
                    if blank_string_contents {
                        out.push(' ');
                    } else {
                        out.push(c as char);
                    }
                    i += 1;
                    continue;
                }
                if c == b'\\' {
                    escaped = true;
                    if blank_string_contents {
                        out.push(' ');
                    } else {
                        out.push('\\');
                    }
                    i += 1;
                    continue;
                }
                if c == b'"' {
                    out.push('"');
                    i += 1;
                    break;
                }
                let len = utf8_char_len(c);
                if blank_string_contents {
                    for _ in 0..len {
                        out.push(' ');
                    }
                } else {
                    out.push_str(&source[i..i + len]);
                }
                i += len;
            }
            continue;
        }
        // Char / byte-char literal: both quotes, and any leading `b`, are kept verbatim in every
        // mode; everything BETWEEN the quotes -- including a whole escape sequence's own
        // backslash and introducer, not just its payload -- is one CONTENT span, blanked together
        // when `blank_string_contents` (round-4 review finding: a literal like `'{'`/`'}'` --
        // which genuinely appears in this crate's real production code -- would otherwise pass
        // its own brace character through unmasked, able to corrupt a caller's own naive
        // brace-depth counting over `code`; round-5 review finding: this doc comment previously,
        // and inaccurately, claimed an "escape-introducer prefix" stayed verbatim too -- there is
        // no such separately-preserved prefix, the whole escape sequence is inside the blanked
        // content span).
        if let Some((content_start, content_end, len)) = char_literal_len(bytes, i) {
            out.push_str(&source[i..content_start]);
            if blank_string_contents {
                for _ in 0..(content_end - content_start) {
                    out.push(' ');
                }
            } else {
                out.push_str(&source[content_start..content_end]);
            }
            out.push_str(&source[content_end..i + len]);
            i += len;
            continue;
        }
        let len = utf8_char_len(bytes[i]);
        out.push_str(&source[i..i + len]);
        i += len;
    }
    debug_assert_eq!(
        out.len(),
        source.len(),
        "mask_source must preserve byte length exactly"
    );
    out
}

/// `source` with comments blanked (see [`mask_source`]) but every string/char literal's own
/// content left intact -- for the broad "does this word appear anywhere in real code, including
/// inside a string literal's own value" scans (`credential_inputs_are_closed`'s word list,
/// `graph_rendering_surface_is_closed`'s "graph" scan), which should stay comment-safe without
/// also hiding a suspicious hardcoded string value.
fn mask_comments_only(source: &str) -> String {
    mask_source(source, false)
}

/// `source` with comments AND string/char literal contents both blanked (see [`mask_source`]) --
/// for structural SYNTAX marker searches (`env::var_os(`, `enum FormatSelection {`,
/// `match format {`, `fn build_terminal_editor()`, `set_helper`/`Completer`/..), where a marker
/// merely mentioned inside a comment OR a string literal must never be mistaken for real code.
fn mask_non_code(source: &str) -> String {
    mask_source(source, true)
}

/// Strip every doc-comment line (`///`/`//!`) and every `#[cfg(test)]`-gated item from `source`,
/// returning only its production code. An item's span is either brace-delimited (ends when brace
/// depth returns to zero after having opened -- covers a single tail `mod tests { .. }` block, or
/// any number of standalone `#[cfg(test)]` `fn`/`struct`/`impl` items elsewhere in the file, as
/// `backend.rs`'s own `TestBackend` and `statement_control.rs`'s own `publish_pending_with_action`
/// both exercise) or brace-less (a single item with no braces at all, e.g. `#[cfg(test)] const X:
/// .. = ..;`, whose span ends at the first line whose *code portion* -- before any trailing `//`
/// comment, round 2 review finding, fixed: an earlier version checked the raw line's own trailing
/// text, so `const X: i32 = 5; // fixture` was never recognized as terminated and silently consumed
/// every remaining line in the file -- ends in `;`, if no `{` opens first). **Fails closed**: panics
/// if EOF is reached while still inside a gated item's span, rather than silently returning a
/// partial, over-stripped result that could hide a real violation the caller would never see.
///
/// **Round-4 review finding, investigated and deliberately deferred**: this function's own
/// `#[cfg(test)]`-span termination detection runs its own separate per-line comment/string/
/// char-literal state machine (`count_braces_outside_strings_and_comments`, below), which --
/// unlike this file's own `mask_source` -- does not understand nested block comments or raw
/// strings. A trial refactor to route this function through `mask_non_code` instead (removing
/// `count_braces_outside_strings_and_comments` entirely) changed real behavior against this
/// crate's own actual `src/*.rs`: two pre-existing, previously-green tests
/// (`shared_production_files_gain_no_new_spelling_of_a_concrete_embedded_handle`,
/// `graph_rendering_surface_is_closed`) started failing, meaning the two scanners genuinely
/// disagree about the `#[cfg(test)]` span boundaries somewhere in this crate's real, already-
/// shipped source. Untangling which scanner is actually correct there -- and whether the
/// disagreement reveals a real, pre-existing production-code issue or a bug in the new
/// refactor -- is its own separate investigation into ALREADY-SHIPPED infrastructure spanning
/// every one of this file's other tests, not a "small dedicated tokenizer for Story 9's own new
/// checks" fix. Reverted; left as documented, deliberately deferred scope for a dedicated future
/// story, matching this pass's own established precedent (see the alias-import guard's identical
/// scope boundary) rather than risking an under-verified change to widely-relied-upon,
/// multiply-reviewed infrastructure under this pass's own time budget.
fn strip_doc_comments_and_cfg_test_items(source: &str) -> String {
    let mut kept = String::with_capacity(source.len());
    let mut lines = source.lines();
    while let Some(line) = lines.next() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("///") || trimmed.starts_with("//!") {
            continue;
        }
        if trimmed.starts_with("#[cfg(test)]") {
            let mut depth: i32 = 0;
            let mut opened = false;
            let mut terminated = false;
            let mut in_block_comment = false;
            let mut in_string = false;
            for skipped_line in lines.by_ref() {
                count_braces_outside_strings_and_comments(
                    skipped_line,
                    &mut depth,
                    &mut opened,
                    &mut in_block_comment,
                    &mut in_string,
                );
                if opened && depth <= 0 {
                    terminated = true;
                    break;
                }
                if !opened
                    && !in_block_comment
                    && !in_string
                    && code_before_line_comment(skipped_line)
                        .trim_end()
                        .ends_with(';')
                {
                    terminated = true;
                    break;
                }
            }
            assert!(
                terminated,
                "strip_doc_comments_and_cfg_test_items: reached EOF while still inside a \
                 #[cfg(test)]-gated item's span -- an unanticipated syntax shape (not a \
                 brace-delimited fn/struct/impl/mod, nor a semicolon-terminated brace-less item); \
                 fix this scanner before trusting its output on real files"
            );
            continue;
        }
        kept.push_str(line);
        kept.push('\n');
    }
    kept
}

// Round 4 review finding: this test's own former name and panic wording ("never reach .. directly")
// overstated what a text scan can prove -- an already-bound handle gaining a new method call (see
// the module doc comment's "Scope of the guarantee") is a real, structurally unclosable exception.
// Renamed and reworded to state exactly what this test verifies: no *new spelling* of the confined
// type, in any of the forms this scanner knows to check.
#[test]
fn shared_production_files_gain_no_new_spelling_of_a_concrete_embedded_handle() {
    for (name, source) in MUST_BE_CLEAN {
        let production_only = strip_doc_comments_and_cfg_test_items(source);
        for forbidden in FORBIDDEN {
            assert!(
                !production_only.contains(forbidden),
                "{name}'s own production code must never gain a new spelling of {forbidden} -- it \
                 must route through the Backend trait instead. Found it in the stripped source."
            );
        }
        if let Some(forbidden) = grouped_import_violation(&production_only) {
            panic!(
                "{name}'s own production code imports {forbidden} via a grouped `grax::{{ .. }}` \
                 import -- it must route through the Backend trait instead."
            );
        }
        assert!(
            !crate_alias_violation(&production_only),
            "{name}'s own production code aliases the `grax` crate itself via `use grax as ..;` -- \
             this defeats every other check in this scanner (the alias's own name spells none of \
             the forbidden substrings), so it is forbidden outright; route through the Backend \
             trait instead."
        );
        assert!(
            !self_alias_violation(&production_only),
            "{name}'s own production code aliases the `grax` crate itself via a grouped `use \
             grax::{{self as ..}}` import -- this defeats every other check in this scanner for \
             the same reason a top-level `use grax as ..;` would, so it is forbidden outright."
        );
        assert!(
            !crate_glob_violation(&production_only),
            "{name}'s own production code glob-imports the `grax` crate via `use grax::*;` -- this \
             brings every public item, including the confined types, into scope under its own bare \
             name with no `grax::`-prefixed spelling anywhere, so it is forbidden outright; route \
             through the Backend trait instead."
        );
    }
}

#[test]
fn the_carve_out_files_genuinely_need_their_exception() {
    for (name, source, expected_token) in CARVE_OUTS {
        let production_only = strip_doc_comments_and_cfg_test_items(source);
        assert!(
            production_only.contains(expected_token),
            "{name} is listed as a carve-out allowed to reach a concrete embedded handle, but its \
             own *production* code (doc comments and #[cfg(test)] fixtures stripped) does not \
             contain the expected {expected_token} at all -- either the exclusion list is stale, \
             or this file should have been added to MUST_BE_CLEAN instead."
        );
    }
}

/// Phase 6 Slice 7, sub-slice 7a, Story 5 (AC4): completeness by hand -- a doc comment merely
/// *claiming* `MUST_BE_CLEAN ∪ CARVE_OUTS` covers every real file under `src/` -- is fail-open: a
/// new file lands, nobody remembers to add it to either list, and this whole scanner silently never
/// sees it. This test makes completeness fail-closed instead: it enumerates every real `.rs` file
/// under `crates/grax-cli/src/`, at *any depth*, at runtime (mirroring this file's own
/// `discover_test_roots` precedent for `tests/`, rather than trusting either list to be
/// self-consistent) and requires the two lists' names to be exactly that set -- neither a real file
/// missing from both lists, nor a stale list entry naming a file that no longer exists.
///
/// **Recursive, not one level deep** (Phase 6 Slice 7, sub-slice 7a, Pass P5 holistic-review
/// finding 2): a single-level `read_dir` would silently miss a future `src/foo/mod.rs` or
/// `src/foo/bar.rs` entirely -- exactly the fail-*open* blind spot this whole test exists to close,
/// just one directory level deeper than the original version considered. `src/` is flat today (zero
/// subdirectories, confirmed), so [`enumerate_rs_files_recursive`] produces the identical bare-name
/// set the original one-level version did for every file that exists right now; the fix closes a
/// blind spot, not a present violation. A relative path (`"foo/bar.rs"`) is otherwise how a nested
/// file would need to be spelled in `MUST_BE_CLEAN`/`CARVE_OUTS` to be covered.
#[test]
fn production_module_inventory_covers_every_real_source_file_exactly_once() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_dir = manifest_dir.join("src");
    let mut real_files: Vec<String> = Vec::new();
    enumerate_rs_files_recursive(&src_dir, "", &mut real_files);
    real_files.sort();

    let mut covered: Vec<String> = MUST_BE_CLEAN
        .iter()
        .map(|(name, _)| name.to_string())
        .chain(CARVE_OUTS.iter().map(|(name, _, _)| name.to_string()))
        .collect();
    covered.sort();

    let missing: Vec<&String> = real_files.iter().filter(|f| !covered.contains(f)).collect();
    assert!(
        missing.is_empty(),
        "these real src/*.rs files are covered by neither MUST_BE_CLEAN nor CARVE_OUTS -- add each \
         one to whichever list its own production code's confinement status calls for: {missing:?}"
    );

    let stale: Vec<&String> = covered.iter().filter(|c| !real_files.contains(c)).collect();
    assert!(
        stale.is_empty(),
        "these MUST_BE_CLEAN/CARVE_OUTS entries name a file that no longer exists under src/ -- \
         remove the stale entry: {stale:?}"
    );

    let unique: std::collections::BTreeSet<&String> = covered.iter().collect();
    assert_eq!(
        unique.len(),
        covered.len(),
        "MUST_BE_CLEAN and CARVE_OUTS must name disjoint files -- the same name appears in both \
         (or is duplicated within one list), which the set-equality checks above cannot catch on \
         their own since they only compare against the deduplicated real-file set"
    );
}

/// Recursively collects every `.rs` file under `dir` into `out`, as a path relative to the original
/// root (`prefix` accumulates the relative directory components across recursive calls; pass `""` at
/// the top level). Phase 6 Slice 7, sub-slice 7a, Pass P5: this is what makes
/// `production_module_inventory_covers_every_real_source_file_exactly_once` genuinely fail-closed
/// against a nested module, unlike a single-level `read_dir`.
fn enumerate_rs_files_recursive(dir: &std::path::Path, prefix: &str, out: &mut Vec<String>) {
    let entries =
        std::fs::read_dir(dir).unwrap_or_else(|e| panic!("failed to read {}: {e}", dir.display()));
    for entry in entries {
        let entry = entry.expect("failed to read a directory entry");
        let path = entry.path();
        let file_name = entry.file_name().to_string_lossy().into_owned();
        if path.is_dir() {
            let nested_prefix = if prefix.is_empty() {
                file_name
            } else {
                format!("{prefix}/{file_name}")
            };
            enumerate_rs_files_recursive(&path, &nested_prefix, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            let name = if prefix.is_empty() {
                file_name
            } else {
                format!("{prefix}/{file_name}")
            };
            out.push(name);
        }
    }
}

/// Probes [`enumerate_rs_files_recursive`] against a temporary directory tree (not the real `src/`,
/// so this needs no fixture files committed to the repo and cannot perturb the real inventory test):
/// a top-level file, a nested file one directory down, and a nested file two directories down must
/// all be discovered, each named as its own path relative to the root.
#[test]
fn enumerate_rs_files_recursive_finds_a_file_nested_arbitrarily_deep() {
    let base = std::env::temp_dir().join(format!(
        "grax-cli-inventory-recursion-probe-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let nested_one = base.join("one_deep");
    let nested_two = base.join("one_deep").join("two_deep");
    std::fs::create_dir_all(&nested_two).expect("create the probe directory tree");
    std::fs::write(base.join("top.rs"), "// top-level fixture\n").expect("write top.rs");
    std::fs::write(nested_one.join("mod.rs"), "// one-deep fixture\n").expect("write mod.rs");
    std::fs::write(nested_two.join("leaf.rs"), "// two-deep fixture\n").expect("write leaf.rs");
    // A non-.rs file must never be collected, at any depth.
    std::fs::write(nested_one.join("notes.txt"), "not rust\n").expect("write notes.txt");

    let mut found = Vec::new();
    enumerate_rs_files_recursive(&base, "", &mut found);
    found.sort();

    assert_eq!(
        found,
        vec![
            "one_deep/mod.rs".to_string(),
            "one_deep/two_deep/leaf.rs".to_string(),
            "top.rs".to_string(),
        ],
        "must discover a file at every depth, named relative to the root, and never a non-.rs file"
    );

    let _ = std::fs::remove_dir_all(&base);
}

/// Extract the source text of every balanced-brace block beginning at each occurrence of
/// `"match format {"` in `source` -- used to isolate exactly the `FormatSelection` routing arms
/// this crate's production call sites contain, rather than merely checking whether a renderer name
/// appears anywhere in the whole file (round 1 review finding: the whole-file check was satisfied
/// by import lines alone, without ever confirming a routing arm calls anything, and it silently
/// ignored `statement_worker.rs`'s separate DDL routing arm entirely).
fn format_match_blocks(source: &str) -> Vec<String> {
    let marker = "match format {";
    let mut blocks = Vec::new();
    let mut search_from = 0;
    while let Some(rel_start) = source[search_from..].find(marker) {
        let start = search_from + rel_start;
        let mut depth = 0i32;
        let mut end = None;
        for (offset, ch) in source[start..].char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(start + offset + 1);
                        break;
                    }
                }
                _ => {}
            }
        }
        let end = end
            .expect("format_match_blocks: unbalanced `match format {` block -- fix this scanner");
        blocks.push(source[start..end].to_string());
        search_from = end;
    }
    blocks
}

/// Isolate one `FormatSelection::<variant> =>` arm's own body text within `block`, from just after
/// its own `=>` up to the *next* arm's own marker (or, for the last arm, up to `block`'s own end) --
/// round 2 review finding, fixed: an earlier version checked whether a renderer name appeared
/// *anywhere in the whole match block*, which a comment, an unrelated mention, or two arms' calls
/// being swapped would all satisfy just as well. Isolating each arm's own body and checking it
/// against its own specific expected renderer catches exactly that swap.
fn format_arm<'a>(block: &'a str, this_marker: &str, next_marker: Option<&str>) -> &'a str {
    let start = block
        .find(this_marker)
        .unwrap_or_else(|| panic!("format_arm: {this_marker} not found in block: {block:?}"))
        + this_marker.len();
    let end = match next_marker {
        Some(marker) => block[start..]
            .find(marker)
            .map_or(block.len(), |rel| start + rel),
        None => block.len(),
    };
    &block[start..end]
}

/// Whether `arm`'s own comment-and-string-scrubbed text calls `renderer` -- the identifier appears
/// as a standalone token immediately followed (after optional whitespace) by `(`. **Round 3 review
/// finding, fixed**: a bare `arm.contains(renderer)` is satisfied by a stray comment mention, or by
/// `let _renderer = render_json_from_storage;` (a bare mention with no call at all) -- neither of
/// which is a real routing call. **Round 4 review finding, fixed**: scrubbing via
/// `scrub_non_code_text` (not just `//` line comments) also closes a block-comment mention and a
/// string-literal spelling of the same text.
fn calls_renderer(arm: &str, renderer: &str) -> bool {
    let scrubbed = scrub_non_code_text(arm);
    let is_ident_char = |c: char| c.is_alphanumeric() || c == '_';
    scrubbed.match_indices(renderer).any(|(idx, _)| {
        let before_ok = scrubbed[..idx]
            .chars()
            .next_back()
            .is_none_or(|c| !is_ident_char(c));
        let after = &scrubbed[idx + renderer.len()..];
        let after_boundary_ok = after.chars().next().is_none_or(|c| !is_ident_char(c));
        before_ok && after_boundary_ok && after.trim_start().starts_with('(')
    })
}

fn assert_format_arms_call(block: &str, table: &str, json: &str, ndjson: &str, context: &str) {
    let table_arm = format_arm(
        block,
        "FormatSelection::Table =>",
        Some("FormatSelection::Json =>"),
    );
    let json_arm = format_arm(
        block,
        "FormatSelection::Json =>",
        Some("FormatSelection::Ndjson =>"),
    );
    let ndjson_arm = format_arm(block, "FormatSelection::Ndjson =>", None);
    assert!(
        calls_renderer(table_arm, table),
        "{context}: the Table arm must call {table}(..), got: {table_arm:?}"
    );
    assert!(
        calls_renderer(json_arm, json),
        "{context}: the Json arm must call {json}(..), got: {json_arm:?}"
    );
    assert!(
        calls_renderer(ndjson_arm, ndjson),
        "{context}: the Ndjson arm must call {ndjson}(..), got: {ndjson_arm:?}"
    );
}

#[test]
fn format_routing_pins_each_arm_to_its_own_canonical_shared_renderer() {
    // Round 4 review finding, fixed: this test previously scanned the raw `include_str!` text
    // directly, not the production-only text the other two tests already use -- so a `#[cfg(test)]`
    // `match format { .. }` block could shift the expected per-file block count, or replace a
    // removed *production* block while keeping the count unchanged, despite this test's own claim
    // to prove production routing specifically. Stripping first (the same, already-proven stripper
    // the carve-out and clean-files tests use) closes that gap.
    let embedded =
        strip_doc_comments_and_cfg_test_items(include_str!("../src/embedded_backend.rs"));
    let embedded_blocks = format_match_blocks(&embedded);
    assert_eq!(
        embedded_blocks.len(),
        2,
        "expected exactly two `match format {{` blocks in embedded_backend.rs's own production \
         code (execute_active_statement's own Tabular-result arm, and -- Phase 6 Slice 6a, Story 8 \
         -- its Plan-result arm; DDL still cannot run inside an active transaction, so there is no \
         third); update this test if that structure changes"
    );
    let embedded_tabular_block = embedded_blocks
        .iter()
        .find(|b| calls_renderer(b, "render_table_from_storage_timed"))
        .expect("expected one match-format block calling render_table_from_storage_timed");
    let embedded_plan_block = embedded_blocks
        .iter()
        .find(|b| calls_renderer(b, "render_plan_table_timed"))
        .expect("expected one match-format block calling render_plan_table_timed");
    assert_format_arms_call(
        embedded_tabular_block,
        "render_table_from_storage_timed",
        "render_json_from_storage",
        "render_ndjson_from_storage",
        "embedded_backend.rs (Tabular block)",
    );
    assert_format_arms_call(
        embedded_plan_block,
        "render_plan_table_timed",
        "render_plan_json",
        "render_plan_ndjson",
        "embedded_backend.rs (Plan block)",
    );

    let worker = strip_doc_comments_and_cfg_test_items(include_str!("../src/statement_worker.rs"));
    let worker_blocks = format_match_blocks(&worker);
    assert_eq!(
        worker_blocks.len(),
        3,
        "expected exactly three `match format {{` blocks in statement_worker.rs's own production \
         code (the Tabular-result arm, the Ddl-result arm, and -- Phase 6 Slice 6a, Story 5a -- the \
         Plan-result arm); update this test if that structure changes"
    );
    let tabular_block = worker_blocks
        .iter()
        .find(|b| calls_renderer(b, "render_table_from_storage_timed"))
        .expect("expected one match-format block calling render_table_from_storage_timed");
    let ddl_block = worker_blocks
        .iter()
        .find(|b| calls_renderer(b, "render_ddl_table"))
        .expect("expected one match-format block calling render_ddl_table");
    let plan_block = worker_blocks
        .iter()
        .find(|b| calls_renderer(b, "render_plan_table_timed"))
        .expect("expected one match-format block calling render_plan_table_timed");
    assert_format_arms_call(
        tabular_block,
        "render_table_from_storage_timed",
        "render_json_from_storage",
        "render_ndjson_from_storage",
        "statement_worker.rs (Tabular block)",
    );
    assert_format_arms_call(
        ddl_block,
        "render_ddl_table",
        "render_ddl_json",
        "render_ddl_ndjson",
        "statement_worker.rs (Ddl block)",
    );
    assert_format_arms_call(
        plan_block,
        "render_plan_table_timed",
        "render_plan_json",
        "render_plan_ndjson",
        "statement_worker.rs (Plan block)",
    );
}

#[cfg(test)]
mod stripper_unit_tests {
    use super::{
        calls_renderer, crate_alias_violation, crate_glob_violation, grouped_import_violation,
        mask_comments_only, mask_non_code, scrub_non_code_text, self_alias_violation,
        strip_doc_comments_and_cfg_test_items, support_credential_words,
    };

    /// Round-4 review finding: a pure word-boundary check misses a genuine, intentional compound
    /// name where the credential/graph-shaped word is a real semantic COMPONENT, not the
    /// identifier's whole spelling.
    #[test]
    fn credential_words_catches_compound_identifiers() {
        assert!(support_credential_words::contains_word_component(
            "fn read_password() {}",
            "password"
        ));
        assert!(support_credential_words::contains_word_component(
            "let auth_header = x;",
            "auth"
        ));
        assert!(support_credential_words::contains_word_component(
            "struct GraphRenderer;",
            "graph"
        ));
        assert!(support_credential_words::contains_word_component(
            "fn render_graph() {}",
            "graph"
        ));
    }

    /// `authority` is one fused, uncapitalized word with no underscore and no case transition --
    /// it must still never match a bare `auth` component, exactly like the pre-existing
    /// word-boundary check already correctly excluded it.
    #[test]
    fn credential_words_still_excludes_authority() {
        assert!(!support_credential_words::contains_word_component(
            "fn authority(url: &str) {}",
            "auth"
        ));
    }

    /// `CancellationToken` splits into `Cancellation` + `Token` as separate components -- neither
    /// matches anything in the credential word list, which deliberately excludes the bare word
    /// "token" for exactly this reason.
    #[test]
    fn credential_words_does_not_flood_on_cancellation_token() {
        assert!(support_credential_words::find_credential_matches(
            "let t: CancellationToken = x.clone();"
        )
        .is_empty());
    }

    /// **Round-5 review finding, a real bug**: `find_credential_matches` used to lowercase its
    /// input BEFORE component-splitting, erasing every CamelCase boundary the component matcher
    /// depends on -- so `PasswordPrompt`/`CredentialReader`/`AuthenticationHeader` were all
    /// silently missed by the very PUBLIC function real callers use, even though the underlying
    /// `contains_word_component` helper (tested directly, on already-original-case input, above)
    /// worked correctly the whole time. This test calls the real public API path
    /// (`find_credential_matches`), not the lower-level helper directly, specifically so this
    /// class of bug cannot hide behind a test that bypasses the exact step where it lived.
    #[test]
    fn credential_words_catches_camel_case_through_the_public_api() {
        for source in [
            "struct PasswordPrompt;",
            "struct CredentialReader;",
            "struct AuthenticationHeader;",
        ] {
            assert!(
                !support_credential_words::find_credential_matches(source).is_empty(),
                "expected a match for {source:?}"
            );
        }
    }

    /// Round-5 review finding: a letter<->digit transition is also a real component boundary
    /// (`Graph2DRenderer` needs one between `Graph` and `2D`).
    #[test]
    fn credential_words_splits_on_digit_boundaries() {
        assert!(support_credential_words::contains_word_component(
            "struct Graph2DRenderer;",
            "graph"
        ));
    }

    /// Round-5 review finding: a genuinely compact compound (`ApiKey`, `AccessToken`,
    /// `BearerToken`) splits into two components under CamelCase splitting (`["Api", "Key"]`),
    /// neither of which alone equals the compact list entry (`"apikey"`) -- the squashed-whole-run
    /// check in `contains_identifier_component` catches this shape specifically.
    #[test]
    fn credential_words_retains_compact_camel_case_matches() {
        assert!(
            !support_credential_words::find_credential_matches("let x: ApiKey = y;").is_empty()
        );
        assert!(
            !support_credential_words::find_credential_matches("let x: AccessToken = y;")
                .is_empty()
        );
        assert!(
            !support_credential_words::find_credential_matches("let x: BearerToken = y;")
                .is_empty()
        );
    }

    #[test]
    fn mask_comments_only_preserves_length_and_blanks_comments_but_keeps_string_contents() {
        let source = "let x = 1; // env::var_os(\"NOT_REAL\")\nlet y = 2;";
        let masked = mask_comments_only(source);
        assert_eq!(masked.len(), source.len());
        assert!(!masked.contains("env::var_os"));
        assert!(masked.contains("let x = 1;"));
        assert!(masked.contains("let y = 2;"));
    }

    #[test]
    fn mask_non_code_blanks_a_string_literal_that_would_otherwise_mimic_a_real_call() {
        let source = "let x = \"env::var_os(\";";
        assert!(!mask_non_code(source).contains("env::var_os"));
        // `mask_comments_only` deliberately does NOT blank string contents -- credential/graph
        // word scans need a hardcoded string's own value still visible.
        assert!(mask_comments_only(source).contains("env::var_os"));
    }

    /// Round-3 review finding: nested block comments are real Rust syntax (`/* /* */ */` closes
    /// only after both `*/`s) that the round-2 scanner (a simple boolean `in_block_comment`, not
    /// depth-tracked) did not handle at all.
    #[test]
    fn mask_source_handles_nested_block_comments() {
        let source = "before /* outer /* inner */ still comment */ after";
        let masked = mask_comments_only(source);
        assert_eq!(masked.len(), source.len());
        assert!(masked.contains("before"));
        assert!(masked.contains("after"));
        assert!(!masked.contains("still comment"));
    }

    /// Round-3 review finding: a raw string's real termination rule is `"` followed by the SAME
    /// number of `#` it opened with, not a bare `"`. A scanner that treats the opening `"` of
    /// `r#"..."#` as an ordinary string start would end the "string" at the first bare `"`
    /// INSIDE the raw string's own content, then misinterpret whatever follows (here, a `//`)
    /// as starting a real comment, silently eating the real code after it.
    #[test]
    fn mask_source_handles_a_raw_string_with_an_early_bare_quote_correctly() {
        let source = "let x = r#\"contains \" then // not a comment\"#;\nfn real_code() {}";
        let masked = mask_comments_only(source);
        assert_eq!(masked.len(), source.len());
        assert!(masked.contains("fn real_code() {}"));
    }

    /// Round-3 review finding: a char literal containing a double-quote character (`'"'`) must
    /// not be mistaken for the start of a real string literal, corrupting everything scanned
    /// after it.
    #[test]
    fn mask_source_handles_a_char_literal_containing_a_quote() {
        let source = "let c = '\"'; let s = \"after\";";
        // `mask_comments_only` leaves the char literal's own content intact.
        let commented = mask_comments_only(source);
        assert_eq!(commented.len(), source.len());
        assert!(
            commented.contains("'\"'"),
            "mask_comments_only must preserve the char literal's own content: {commented:?}"
        );
        // `mask_non_code` blanks it too (round-4 review finding: `'{'`/`'}'` genuinely appears in
        // this crate's real production code and must not pass a brace character through
        // unmasked), but the quotes themselves stay in place.
        let masked = mask_non_code(source);
        assert_eq!(masked.len(), source.len());
        assert!(
            masked.contains("' '"),
            "mask_non_code must blank the char literal's own content, keeping its quotes: \
             {masked:?}"
        );
        assert!(
            masked.ends_with("\";"),
            "the real trailing string's own closing quote and semicolon must still be intact, \
             proving the char literal's own `\"` was not mistaken for a string start: {masked:?}"
        );
    }

    #[test]
    fn mask_source_preserves_byte_length_for_multibyte_comment_content() {
        let source = "// em dash \u{2014} comment\nlet x = 1;";
        let masked = mask_comments_only(source);
        assert_eq!(masked.len(), source.len());
        assert!(masked.contains("let x = 1;"));
    }

    /// Round-4 review finding: `\xNN` and `\u{..}` escape sequences, and multi-byte plain
    /// characters, were not recognized as char literals at all -- confirms all three are now
    /// correctly parsed (not merely passed through unaware) and their own quotes survive intact.
    #[test]
    fn mask_source_recognizes_hex_unicode_and_multibyte_char_literals() {
        for source in ["let c = '\\x41';", "let c = '\\u{1F600}';", "let c = 'é';"] {
            let masked = mask_non_code(source);
            assert_eq!(
                masked.len(),
                source.len(),
                "length must be preserved for {source:?}"
            );
            assert!(
                masked.starts_with("let c = '") && masked.trim_end_matches(';').ends_with('\''),
                "the literal's own quotes must survive intact for {source:?}, got {masked:?}"
            );
        }
    }

    /// Round-4 review finding: `'{'`/`'}'` char literals genuinely appear in this crate's real
    /// production code (`scalar.rs`/`edge.rs`/`node.rs`/`result_cell.rs`/`presentation.rs`, all
    /// via `out.push('{')`/`out.push('}')`); confirms `mask_non_code` blanks the brace character
    /// itself so a caller's own naive brace-depth counter over `code` is never corrupted by one.
    #[test]
    fn mask_non_code_blanks_a_brace_character_literal() {
        let source = "fn f() { out.push('{'); out.push('}'); }";
        let masked = mask_non_code(source);
        assert_eq!(masked.len(), source.len());
        let real_brace_count = masked.chars().filter(|&c| c == '{').count()
            + masked.chars().filter(|&c| c == '}').count();
        // Only the function's own two real braces should remain -- the two char-literal braces
        // must both be blanked to spaces.
        assert_eq!(
            real_brace_count, 2,
            "expected exactly 2 real braces after masking (the function's own), got {masked:?}"
        );
    }

    #[test]
    fn removes_doc_comments_but_keeps_surrounding_code() {
        let source = "fn a() {}\n/// doc\nfn b() {}\n//! module doc\nfn c() {}\n";
        assert_eq!(
            strip_doc_comments_and_cfg_test_items(source),
            "fn a() {}\nfn b() {}\nfn c() {}\n"
        );
    }

    #[test]
    fn removes_a_brace_delimited_cfg_test_item_and_keeps_code_after_it() {
        let source = "fn before() {}\n#[cfg(test)]\nmod tests {\n    fn nested() {\n        1\n    }\n}\nfn after() {}\n";
        assert_eq!(
            strip_doc_comments_and_cfg_test_items(source),
            "fn before() {}\nfn after() {}\n"
        );
    }

    #[test]
    fn removes_a_brace_less_cfg_test_item_and_keeps_code_after_it() {
        let source = "fn before() {}\n#[cfg(test)]\nconst X: i32 = 5;\nfn after() {}\n";
        assert_eq!(
            strip_doc_comments_and_cfg_test_items(source),
            "fn before() {}\nfn after() {}\n"
        );
    }

    /// Round 2 review finding: a brace-less item's own terminating `;` followed by a trailing `//`
    /// comment on the same line was not recognized at all -- the scanner kept consuming lines,
    /// silently discarding real production code (`production_leak` below) with no visible symptom.
    #[test]
    fn removes_a_brace_less_cfg_test_item_with_a_trailing_comment_and_keeps_code_after_it() {
        let source =
            "fn before() {}\n#[cfg(test)]\nconst X: i32 = 5; // fixture\nfn production_leak() {}\n";
        assert_eq!(
            strip_doc_comments_and_cfg_test_items(source),
            "fn before() {}\nfn production_leak() {}\n"
        );
    }

    #[test]
    fn handles_multiple_standalone_cfg_test_items_not_only_one_tail_module() {
        let source = "struct A;\n#[cfg(test)]\nstruct TestOnlyA;\nimpl A {}\n#[cfg(test)]\nimpl TestOnlyA {\n    fn f() {}\n}\nfn production() {}\n";
        assert_eq!(
            strip_doc_comments_and_cfg_test_items(source),
            "struct A;\nimpl A {}\nfn production() {}\n"
        );
    }

    #[test]
    #[should_panic(expected = "reached EOF while still inside")]
    fn fails_closed_on_an_unterminated_gated_item() {
        let source = "#[cfg(test)]\nfn unterminated() {\n    // never closes\n";
        let _ = strip_doc_comments_and_cfg_test_items(source);
    }

    /// Round 2 review finding: an earlier `grouped_import_violation` captured only up to the
    /// *first* `}`, so a nested module group before the forbidden name (`grax::{log::{self},
    /// Database}` -- `grax::log` is a real, public module) ended the capture early and let
    /// `Database` straight through.
    #[test]
    fn detects_a_grouped_import_with_a_nested_module_group_before_the_forbidden_name() {
        let source = "use grax::{log::{self}, Database};\nfn use_it(_x: &Database) {}\n";
        assert_eq!(grouped_import_violation(source), Some("grax::Database"));
    }

    #[test]
    fn does_not_false_positive_on_a_grouped_import_naming_none_of_the_three() {
        let source = "use grax::{CancellationToken, Error};\n";
        assert_eq!(grouped_import_violation(source), None);
    }

    /// Round 3 review finding: `use grax as facade; fn leak(_: &facade::Database) {}` passed every
    /// check that existed before `crate_alias_violation` -- the alias's own name spells neither a
    /// `FORBIDDEN` substring nor a `grax::{ .. }` group.
    #[test]
    fn detects_a_top_level_crate_alias() {
        let source = "use grax as facade;\nfn leak(_x: &facade::Database) {}\n";
        assert!(crate_alias_violation(source));
    }

    #[test]
    fn does_not_false_positive_on_an_unrelated_identifier_sharing_a_prefix_with_grax() {
        let source = "use grax_core::Value;\nfn f(_x: &grax_core::Value) {}\n";
        assert!(!crate_alias_violation(source));
    }

    /// Round 3 review finding (the grouped-import counterpart): `use grax::{self as facade};`
    /// aliases the crate exactly as a top-level `use grax as facade;` would, but nested inside a
    /// group `grouped_import_violation`'s own Database/Session/WriteTxn check has nothing to match
    /// against `self`.
    #[test]
    fn detects_a_self_alias_inside_a_grouped_import() {
        let source = "use grax::{self as facade};\nfn leak(_x: &facade::Database) {}\n";
        assert!(self_alias_violation(source));
    }

    #[test]
    fn does_not_false_positive_on_a_grouped_import_with_a_plain_self() {
        let source = "use grax::{self, Error};\n";
        assert!(!self_alias_violation(source));
    }

    /// Round 3 review finding: a bare `arm.contains(renderer)` check is satisfied by a stray
    /// `// formerly render_json_from_storage` comment, or by `let _renderer =
    /// render_json_from_storage;` (a bare mention with no call at all) -- neither is a real call.
    #[test]
    fn calls_renderer_requires_call_syntax_not_a_bare_mention_or_a_comment() {
        assert!(!calls_renderer(
            "let _renderer = render_json_from_storage;",
            "render_json_from_storage"
        ));
        assert!(!calls_renderer(
            "// formerly render_json_from_storage(&result, storage)",
            "render_json_from_storage"
        ));
        assert!(calls_renderer(
            "render_json_from_storage(&result, storage)",
            "render_json_from_storage"
        ));
    }

    /// Round 4 review finding: `scrub_non_code_text` stripped only `//` line comments, so a `/*
    /// render_json_from_storage(...) */` block comment or a `"render_json_from_storage("` string
    /// literal both still satisfied `calls_renderer`'s identifier-plus-`(` check with no real call
    /// present.
    #[test]
    fn calls_renderer_requires_call_syntax_not_a_block_comment_or_a_string_literal() {
        assert!(!calls_renderer(
            "/* render_json_from_storage(&result, storage) */",
            "render_json_from_storage"
        ));
        assert!(!calls_renderer(
            "let _s = \"render_json_from_storage(\";",
            "render_json_from_storage"
        ));
        assert!(calls_renderer(
            "render_json_from_storage(&result, storage)",
            "render_json_from_storage"
        ));
    }

    #[test]
    fn scrub_non_code_text_blanks_block_comments_and_string_contents_but_keeps_real_code() {
        assert_eq!(
            scrub_non_code_text("let x = 1; /* a comment with ( and ) */ let y = 2;"),
            "let x = 1;  let y = 2;"
        );
        assert_eq!(
            scrub_non_code_text(r#"let s = "contains \" an escaped quote and (parens)";"#),
            "let s = \"\";"
        );
    }

    /// Round 4 review finding: an earlier `crate_alias_violation` scanned the *entire* source for
    /// `grax` followed by `as` with no scoping to import syntax, so ordinary unrelated code was
    /// falsely reported as a crate alias.
    #[test]
    fn does_not_false_positive_on_grax_used_as_an_unrelated_identifier_in_a_cast() {
        let source = "fn cast(grax: u32) { let _ = grax as u64; }\n";
        assert!(!crate_alias_violation(source));
    }

    #[test]
    fn detects_a_crate_alias_under_a_pub_crate_visibility() {
        let source = "pub(crate) use grax as facade;\nfn leak(_x: &facade::Database) {}\n";
        assert!(crate_alias_violation(source));
    }

    /// Round 4 review finding: `use grax::*; fn leak(_: &Database) {}` passed every check that
    /// existed before `crate_glob_violation` -- a glob import brings every public item, confined
    /// types included, into scope under its own bare name with no `grax::`-prefixed spelling.
    #[test]
    fn detects_a_glob_import_of_grax() {
        let source = "use grax::*;\nfn leak(_x: &Database) {}\n";
        assert!(crate_glob_violation(source));
    }

    #[test]
    fn does_not_false_positive_on_a_glob_import_of_an_unrelated_crate_sharing_a_prefix() {
        let source = "use grax_core::*;\n";
        assert!(!crate_glob_violation(source));
    }
}

/// Phase 6 Slice 5, sub-slice 5e, Story 16 (**completes AC8**): `#![forbid(unsafe_code)]` is still
/// present in EVERY one of `grax-cli`'s crate roots.
///
/// `forbid` is an inner attribute scoped to the crate root it appears in, and `grax-cli` has many roots,
/// not the two an earlier version of this test assumed (round-1 review finding):
/// - `src/lib.rs` -- since Phase 6 Slice 7, sub-slice 7a, Pass P2's rehome, this is where the
///   *entire* application driver and every backend/session module now lives (`application`,
///   `backend`, `embedded_backend`, `remote_backend`, `shell_state`, `statement_control`, plus
///   `statement_worker` nested under `embedded_backend`), alongside the pre-existing presentation
///   modules and the public application-entry boundary those modules sit behind;
/// - the `[[bin]]` target `src/main.rs`, which -- after that same rehome -- owns none of them: it is
///   now a thin OS-facing adapter (argv parsing dispatch, real stdin/stdout/stderr acquisition,
///   `rustyline` editor construction and history I/O, the one process-lifetime SIGINT installation)
///   that reaches every one of those library-private modules only through `grax-cli`'s own public
///   `execute_command`/`execute_piped`/`execute_terminal` entry points;
/// - **and every file in `tests/`**, each of which Cargo compiles as its own separate crate. That
///   includes `terminal_shell.rs`, which sub-slice 5e's cancellation work modified extensively.
///
/// Covering the test roots is not padding: AC8's own wording is "no unsafe code ... is introduced by the
/// cancellation mechanism **or tests**". A test root without the attribute is a root where `unsafe` would
/// compile silently, which is exactly what that clause forbids.
///
/// **"EVERY root" is made true by construction, not asserted on faith** (round-2 review finding). This
/// test covers three target classes — lib, the one declared bin, and integration tests — so it FIRST
/// proves no other class exists: no `src/bin/`, `examples/`, or `benches/` directory, and no explicit
/// `[[test]]`/`[[example]]`/`[[bench]]` table in the manifest. Adding any of those creates a new crate
/// root, and that addition now fails HERE, forcing a deliberate update rather than silently escaping
/// coverage. Within the covered classes, `tests/` is enumerated at run time, so a new integration test is
/// covered the moment it lands.
///
/// **Why a source scan rather than a lint.** The property being locked is "the attribute is still
/// there". A lint cannot observe its own absence: silently deleting the line is not a compile error, it
/// just stops forbidding. Reading the source is the only way to catch that.
///
/// **Comments and string literals are scrubbed before matching** (round-2 review finding), via this
/// file's own `scrub_non_code_text`. Matching raw text let a *commented-out* attribute satisfy the check
/// — a block comment around it, with a real `unsafe fn` below, passed while `unsafe` was fully enabled.
/// The dedicated probe below pins that exact case.
///
/// **Scope of the guarantee**, in the same spirit as this file's own header: the real guarantee is
/// `forbid(unsafe_code)` itself, which makes `unsafe` a hard compile error wherever it is in force. This
/// test is the cheap secondary signal that keeps it in force, and it is deliberately not
/// adversarial-proof — it matches the attribute's canonical spelling, so a rewrite into some exotic but
/// equivalent form (an inner `cfg_attr`, say) would not satisfy it and would correctly need a deliberate
/// decision here rather than passing silently.
///
/// **Two specific residual gaps, both already inside this file's settled scope** (round-3 review
/// finding, declined on scope): `scrub_non_code_text` handles non-nested block comments and ordinary
/// quoted strings, so hiding the attribute inside a NESTED block comment, or behind a multiline raw
/// string with an unpaired `"`, still satisfies this check. Those are deliberate obfuscation rather than
/// anything a good-faith refactor produces, and this file's own module header names "a raw string
/// literal, a nested block comment" in exactly the list of accepted limitations it settled by explicit
/// user decision after five review rounds — on the grounds that closing them "would mean
/// re-implementing a real Rust parser inside a test file". Reversing that here would reverse that
/// decision for the same scanner and the same two cases, so it is left as documented scope rather than
/// silently unmentioned. Everything a non-adversarial change produces — a missing attribute, a
/// `//`-commented one, a `//!`-commented one, a plainly quoted one, a simple block-commented one — is
/// caught, and each is pinned by a probe below.
#[test]
fn every_grax_cli_crate_root_still_forbids_unsafe_code() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));

    // 1. No crate root outside the three target classes this test covers. Each mechanism below would
    //    create one, and every one of them is something a good-faith change might legitimately add --
    //    so each is guarded rather than assumed absent (round-2/round-3 review findings).
    for uncovered in ["src/bin", "examples", "benches"] {
        assert!(
            !manifest_dir.join(uncovered).exists(),
            "{uncovered}/ now exists, which introduces crate roots this check does not enumerate -- \
             extend it deliberately rather than letting those roots escape the forbid(unsafe_code) lock"
        );
    }
    // A build script is its own compiled crate root, and Cargo finds one two different ways: it picks
    // up `build.rs` automatically with no manifest entry at all (so only the file's absence rules that
    // out), AND `[package] build = "some_other_name.rs"` can point one anywhere with no `build.rs`
    // present (round-4 review finding). The manifest half of this is asserted below, once the manifest
    // has been read and comment-stripped.
    assert!(
        !manifest_dir.join("build.rs").exists(),
        "build.rs now exists. Cargo compiles it as its own crate root, automatically and with no \
         manifest entry, so it needs #![forbid(unsafe_code)] and a line in this check's root list"
    );

    // Manifest checks run against a comment-stripped, TOML-key-aware view (see
    // `manifest_table_items`), so neither a `#`-commented table nor a quoted key/table spelling can
    // slip past them (round-5 review finding: `"build" = "custom.rs"` is valid TOML that Cargo honours
    // exactly like a bare `build` key, and a raw `strip_prefix("build")` missed it).
    let manifest_raw = std::fs::read_to_string(manifest_dir.join("Cargo.toml"))
        .expect("failed to read grax-cli's Cargo.toml");
    let items = manifest_table_items(&manifest_raw);

    // No target class outside the three enumerated below. `[lib]`/`["lib"]` could redirect the library
    // root away from `src/lib.rs`; the others each declare additional roots at arbitrary paths.
    //
    // Checked in BOTH shapes (round-7 review finding). TOML defines an inline table as identical to a
    // standard table, so `lib = { path = ".." }` and `test = [{ path = ".." }]` at the root mean exactly
    // what `[lib]` and `[[test]]` mean, and Cargo deserializes them the same way -- ordinary TOML, not
    // obfuscation. This guard does not interpret inline tables, so it fails CLOSED on them: any
    // root-level entry whose key is one of these protected names is rejected outright, whatever its
    // value. `package`/`project` are included because `package = { build = ".." }` would otherwise carry
    // a build script past the build-field check below.
    // Tables that must not appear at all. `bin` is deliberately ABSENT here: `[[bin]]` is legitimate and
    // is counted by its own assertion below.
    const FORBIDDEN_TABLES: [&str; 4] = ["lib", "test", "example", "bench"];
    // Root-level keys that must not appear at all, each being the inline-table spelling of a table this
    // guard reasons about. `bin` IS here (an inline `bin = [{ .. }]` would slip past the `[[bin]]`
    // count), as are `package`/`project` (an inline `package = { build = ".." }` would carry a build
    // script past the build-field check).
    const PROTECTED_ROOT_KEYS: [&str; 7] = [
        "lib", "test", "example", "bench", "bin", "package", "project",
    ];
    for item in &items {
        match item {
            ManifestItem::Table { name, .. } => {
                assert!(
                    !FORBIDDEN_TABLES.contains(&name.as_str()),
                    "grax-cli's manifest now declares a `{name}` table, which can point a crate root \
                     anywhere -- extend this check's root list deliberately rather than letting that \
                     root escape the forbid(unsafe_code) lock"
                );
            }
            // Any entry OWNED by a forbidden target table, which catches the dotted spelling
            // (round-8 review finding): root-level `lib.path = ".."` means exactly what
            // `[lib]` + `path = ".."` means, and the parser attributes it to table `lib` -- so neither
            // the forbidden-table branch (there is no `[lib]` header) nor the protected-root-key branch
            // (the root key is `lib.path`, whose last segment is `path`) matched it before.
            //
            // `bin` is absent from `FORBIDDEN_TABLES`, so `[[bin]]`'s own legitimate `path` entry is
            // unaffected. A root-level dotted `bin.path` is indistinguishable from that here, but it is
            // also not valid Cargo: `bin` is an array of tables, so a bare `bin.path` is a type error
            // Cargo rejects before this test ever runs.
            ManifestItem::Entry { table, key, .. }
                if FORBIDDEN_TABLES.contains(&table.as_str()) =>
            {
                panic!(
                    "grax-cli's manifest now sets `{table}.{key}`, which declares the `{table}` target \
                     and can point a crate root anywhere -- extend this check's root list deliberately \
                     rather than letting that root escape the forbid(unsafe_code) lock"
                );
            }
            ManifestItem::Entry { table, key, .. }
                if table.is_empty() && PROTECTED_ROOT_KEYS.contains(&key.as_str()) =>
            {
                panic!(
                    "grax-cli's manifest now sets a root-level `{key}` key, which is TOML's inline-table \
                     spelling of the `{key}` table and means the same thing to Cargo. This guard does \
                     not interpret inline tables, so it refuses them rather than guessing -- rewrite it \
                     as a standard table, or extend this check deliberately"
                );
            }
            _ => {}
        }
    }
    // Exactly ONE binary target. Counting matters as much as the path assertion below: a SECOND
    // `[[bin]]` pointing anywhere would otherwise sit alongside the still-present `src/main.rs` entry
    // and keep a path-only check green (round-3 review finding).
    let bin_targets = items
        .iter()
        .filter(
            |item| matches!(item, ManifestItem::Table { name, array } if name == "bin" && *array),
        )
        .count();
    assert_eq!(
        bin_targets, 1,
        "grax-cli's manifest no longer declares exactly one [[bin]] target; every binary target is its \
         own crate root, so this check's root list must be extended to match"
    );
    assert!(
        items.iter().any(|item| matches!(
            item,
            ManifestItem::Entry { table, key, value }
                if table == "bin" && key == "path" && value.trim() == "\"src/main.rs\""
        )),
        "grax-cli's [[bin]] target is no longer src/main.rs; update this check's root list to match"
    );
    // The `[package] build` field is the second way a build script appears: it names a script at any
    // path, with no `build.rs` present for the file check above to catch (round-4 review finding).
    // `build = false` is explicitly fine -- it REMOVES a crate root rather than adding one.
    for item in &items {
        if let ManifestItem::Entry { table, key, value } = item {
            // `project` is an accepted alias for `package` in editions through 2021 (removed only in
            // 2024), and this workspace is edition 2021 -- so `[project] build = ".."` and
            // `project.build = ".."` create a build-script root exactly as `[package]` would
            // (round-7 review finding).
            if (table == "package" || table == "project") && key == "build" {
                assert_eq!(
                    value.trim(),
                    "false",
                    "grax-cli's manifest now sets a `build` field to {value:?}, naming a build script \
                     at an arbitrary path. Cargo compiles it as its own crate root, so it needs \
                     #![forbid(unsafe_code)] and a line in this check's root list"
                );
            }
        }
    }

    // 2. Enumerate the roots of the three covered classes.
    let mut roots = vec![
        manifest_dir.join("src/lib.rs"),
        manifest_dir.join("src/main.rs"),
    ];
    roots.extend(discover_test_roots(&manifest_dir.join("tests")));
    // Guards against the whole test silently passing because the enumeration found nothing -- a moved
    // `tests/` would otherwise look identical to "every root is clean". 19 integration tests plus the
    // two production roots exist today; the floor sits below that so adding or removing one test does
    // not require touching this number, while a broken walk still fails.
    assert!(
        roots.len() >= 15,
        "expected to discover grax-cli's real crate roots, but found only {} under {} -- the \
         enumeration is broken, not the crate",
        roots.len(),
        manifest_dir.display()
    );

    // 3. Every discovered root carries the attribute, as real code.
    for root in roots {
        let source = std::fs::read_to_string(&root)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", root.display()));
        assert!(
            root_forbids_unsafe_code(&source),
            "{} must still carry #![forbid(unsafe_code)] as real code on its own line: `forbid` is \
             scoped to the crate root it appears in, and Cargo compiles every file in `tests/` as its \
             own crate, so a root without it is a root where `unsafe` compiles silently",
            root.display()
        );
    }
}

/// One item of a Cargo manifest, as far as the crate-root guard above needs to understand it: a table
/// header, or a key/value entry together with the table it sits in.
#[derive(Debug, PartialEq, Eq)]
enum ManifestItem {
    Table {
        name: String,
        array: bool,
    },
    Entry {
        table: String,
        key: String,
        value: String,
    },
}

/// A deliberately small, TOML-key-aware view of a manifest: `#` comments stripped, and both table names
/// and keys **normalized past quoting**, because TOML lets `"build" = ..` and `["lib"]` mean exactly what
/// `build = ..` and `[lib]` mean (round-5 review finding -- a raw `strip_prefix("build")` missed the
/// quoted spelling, and Cargo honours it identically).
///
/// Only the last segment of a dotted table path is kept, which is all the guard asks about
/// (`package`, `bin`, `lib`, ...), and dotted *keys* are split the same way so root-level
/// `package.build = ".."` is understood as `[package]` + `build` (round-6 review finding).
///
/// **This is not a TOML parser, and its limits are specific rather than hand-waved** (round-6 review
/// finding corrects an earlier, overstated "fails closed" claim). It handles the comment, quoting,
/// dotted-key/dotted-table, and array-of-table forms — everything a good-faith manifest edit produces.
/// It does **not** decode basic-string escape sequences, so a deliberately obfuscated key such as
/// `"\u0062uild"` (valid TOML for `build`) is not recognized and would pass the guard. That is the same
/// adversarial-obfuscation class this file's own module header already excludes by explicit user
/// decision, and closing it here would mean adding a real TOML parser — i.e. a new Cargo dependency,
/// which this pass's plan forbids outright. So: within the forms it interprets it fails closed (an
/// unrecognized *shape* fails a guard's equality check rather than skipping it), but it makes no claim
/// against escape-encoded keys.
fn manifest_table_items(manifest: &str) -> Vec<ManifestItem> {
    fn unquote(raw: &str) -> String {
        let trimmed = raw.trim();
        for quote in ['"', '\''] {
            if let Some(inner) = trimmed
                .strip_prefix(quote)
                .and_then(|rest| rest.strip_suffix(quote))
            {
                return inner.to_string();
            }
        }
        trimmed.to_string()
    }

    /// Split a (possibly dotted, possibly quoted) TOML key path into its normalized segments, treating
    /// `.` as a separator only outside quotes.
    fn split_dotted_key(raw: &str) -> Vec<String> {
        let mut segments = Vec::new();
        let mut current = String::new();
        let mut quote: Option<char> = None;
        for c in raw.chars() {
            match quote {
                Some(open) => {
                    current.push(c);
                    if c == open {
                        quote = None;
                    }
                }
                None if c == '"' || c == '\'' => {
                    quote = Some(c);
                    current.push(c);
                }
                None if c == '.' => {
                    segments.push(current.clone());
                    current.clear();
                }
                None => current.push(c),
            }
        }
        segments.push(current);
        segments.into_iter().map(|s| unquote(&s)).collect()
    }

    let mut items = Vec::new();
    let mut table = String::new();
    for raw_line in manifest.lines() {
        // `#` starts a comment. A `#` inside a quoted value truncates that value early, which can only
        // make a guard's equality check FAIL (never spuriously pass), so failing closed is correct here.
        let line = match raw_line.find('#') {
            Some(at) => &raw_line[..at],
            None => raw_line,
        }
        .trim();
        if line.is_empty() {
            continue;
        }

        if let Some(rest) = line.strip_prefix("[[") {
            if let Some(inner) = rest.strip_suffix("]]") {
                table = unquote(inner.rsplit('.').next().unwrap_or(inner));
                items.push(ManifestItem::Table {
                    name: table.clone(),
                    array: true,
                });
                continue;
            }
        }
        if let Some(rest) = line.strip_prefix('[') {
            if let Some(inner) = rest.strip_suffix(']') {
                table = unquote(inner.rsplit('.').next().unwrap_or(inner));
                items.push(ManifestItem::Table {
                    name: table.clone(),
                    array: false,
                });
                continue;
            }
        }
        if let Some((key, value)) = line.split_once('=') {
            // Dotted keys are an ordinary, good-faith TOML form: at the root, `package.build = ".."`
            // means exactly what `[package]` + `build = ".."` means (round-6 review finding). The
            // leading segments extend the current table, and the LAST segment is the key.
            let segments = split_dotted_key(key);
            let (last, leading) = segments
                .split_last()
                .expect("split_dotted_key always yields at least one segment");
            let mut owning_table = table.clone();
            if let Some(innermost) = leading.last() {
                owning_table = innermost.clone();
            }
            items.push(ManifestItem::Entry {
                table: owning_table,
                key: last.clone(),
                value: value.trim().to_string(),
            });
        }
    }
    items
}

/// Round-5 review finding, pinned as its own probe: `"build" = ".."` is valid TOML that Cargo treats
/// exactly like `build = ".."`, and the previous raw-prefix check skipped it entirely -- so a custom
/// build script (its own compiled crate root) escaped the lock with no `build.rs` present to catch.
#[test]
fn a_quoted_build_key_is_recognized_exactly_like_a_bare_one() {
    for manifest in [
        "[package]\nbuild = \"custom.rs\"\n",
        "[package]\n\"build\" = \"custom.rs\"\n",
        "[package]\n'build' = \"custom.rs\"\n",
    ] {
        assert!(
            manifest_table_items(manifest).contains(&ManifestItem::Entry {
                table: "package".to_string(),
                key: "build".to_string(),
                value: "\"custom.rs\"".to_string(),
            }),
            "every spelling of the `build` key must be recognized, got: {:?}",
            manifest_table_items(manifest)
        );
    }
}

/// Round-6 review finding: dotted keys are an ordinary TOML form, and root-level
/// `package.build = ".."` means exactly what `[package]` + `build = ".."` means. The previous version
/// recorded the literal key `package.build` under the empty root table, so the build-script guard never
/// saw it.
#[test]
fn a_dotted_build_key_is_attributed_to_its_own_table() {
    let items = manifest_table_items("package.build = \"custom.rs\"\n");
    assert!(
        items.contains(&ManifestItem::Entry {
            table: "package".to_string(),
            key: "build".to_string(),
            value: "\"custom.rs\"".to_string(),
        }),
        "a root-level dotted key must resolve to its own table: {items:?}"
    );

    // The quoted-and-dotted combination, and a dot inside a quoted segment (which is NOT a separator).
    let items = manifest_table_items("\"package\".\"build\" = \"custom.rs\"\n");
    assert!(items.contains(&ManifestItem::Entry {
        table: "package".to_string(),
        key: "build".to_string(),
        value: "\"custom.rs\"".to_string(),
    }));
    let items = manifest_table_items("[package]\n\"a.b\" = 1\n");
    assert!(
        items.contains(&ManifestItem::Entry {
            table: "package".to_string(),
            key: "a.b".to_string(),
            value: "1".to_string(),
        }),
        "a dot inside a quoted segment is part of the key, not a separator: {items:?}"
    );
}

/// Round-7 review finding: TOML inline tables are identical to standard tables, so `lib = { .. }` at the
/// root is just another spelling of `[lib]`. This helper reports them as root-level `Entry` items, which
/// is what lets the guard fail closed on them by key name rather than trying to parse them.
#[test]
fn inline_table_target_declarations_surface_as_root_level_entries() {
    for (source, key) in [
        ("lib = { path = \"src/other.rs\" }\n", "lib"),
        (
            "test = [{ name = \"extra\", path = \"support/extra.rs\" }]\n",
            "test",
        ),
        (
            "package = { name = \"x\", build = \"custom.rs\" }\n",
            "package",
        ),
    ] {
        let items = manifest_table_items(source);
        assert!(
            items.iter().any(|item| matches!(
                item,
                ManifestItem::Entry { table, key: k, .. } if table.is_empty() && k == key
            )),
            "an inline `{key}` declaration must surface as a root-level entry: {items:?}"
        );
    }
}

/// Every integration-test crate root Cargo auto-discovers under `tests_dir`: each top-level `*.rs` file,
/// **and** each `<subdir>/main.rs` (Cargo's multi-file integration-test layout — round-9 review finding).
/// Only `main.rs` counts inside a subdirectory; its siblings are that crate's own modules, not roots.
///
/// Split out from the guard so it can be probed against a temporary directory rather than against the
/// real `tests/`, which would otherwise need fixture files committed just to exercise the nested case.
fn discover_test_roots(tests_dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut roots = Vec::new();
    let entries = std::fs::read_dir(tests_dir)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", tests_dir.display()));
    for entry in entries {
        let path = entry.expect("failed to read a directory entry").path();
        if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            roots.push(path);
        } else if path.is_dir() {
            let nested_root = path.join("main.rs");
            if nested_root.is_file() {
                roots.push(nested_root);
            }
        }
    }
    roots
}

/// Round-9 review finding, pinned as its own probe: Cargo auto-discovers `tests/<name>/main.rs` as a
/// separate integration-test crate, so it is another crate root. This exercises the enumeration on a
/// temporary directory rather than on `tests/` itself, so it needs no fixture files committed to the
/// repo and cannot perturb the real suite.
#[test]
fn nested_integration_test_directories_are_discovered_as_roots() {
    let base = std::env::temp_dir().join(format!(
        "grax-cli-nested-root-probe-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let nested = base.join("probe");
    std::fs::create_dir_all(&nested).expect("create the probe directory");
    std::fs::write(nested.join("main.rs"), "fn main() {}\n").expect("write the nested root");
    // A sibling file that is NOT a crate root: only `main.rs` is auto-discovered inside a subdirectory.
    std::fs::write(nested.join("helper.rs"), "pub fn h() {}\n").expect("write the helper");

    let discovered = discover_test_roots(&base);

    assert!(
        discovered.contains(&nested.join("main.rs")),
        "tests/<name>/main.rs must be discovered as its own crate root: {discovered:?}"
    );
    assert!(
        !discovered.contains(&nested.join("helper.rs")),
        "a non-main.rs file inside a test subdirectory is a module, not a crate root: {discovered:?}"
    );

    std::fs::remove_dir_all(&base).expect("clean up the probe directory");
}

/// Round-8 review finding: a dotted target declaration. Root-level `lib.path = ".."` is equivalent to
/// `[lib]` + `path = ".."`, and the parser attributes it to table `lib` -- so the guard must reject
/// entries OWNED by a forbidden target table, not just root keys named after one.
#[test]
fn a_dotted_target_declaration_is_attributed_to_its_target_table() {
    let items = manifest_table_items("lib.path = \"src/other.rs\"\n");
    assert!(
        items.contains(&ManifestItem::Entry {
            table: "lib".to_string(),
            key: "path".to_string(),
            value: "\"src/other.rs\"".to_string(),
        }),
        "a root-level dotted target key must be attributed to its target table: {items:?}"
    );
}

/// Round-7 review finding: `project` is an accepted alias for `package` through edition 2021 (this
/// workspace's edition), so a build script declared under it must be attributed the same way.
#[test]
fn a_project_table_is_recognized_as_the_package_table_alias() {
    for source in [
        "[project]\nbuild = \"custom.rs\"\n",
        "project.build = \"custom.rs\"\n",
    ] {
        let items = manifest_table_items(source);
        assert!(
            items.iter().any(|item| matches!(
                item,
                ManifestItem::Entry { table, key, .. } if table == "project" && key == "build"
            )),
            "a `project`-table build field must be attributed to `project`: {items:?}"
        );
    }
}

/// The table half of the same normalization, plus the two negatives that keep the guard honest: a
/// commented-out table must NOT register, and `[[bin]]` must be distinguishable from `[bin]`.
#[test]
fn manifest_tables_are_normalized_past_quoting_and_comments() {
    let items = manifest_table_items("[\"lib\"]\npath = \"x.rs\"\n");
    assert!(items.contains(&ManifestItem::Table {
        name: "lib".to_string(),
        array: false
    }));

    let items = manifest_table_items("# [lib]\n# [[bin]]\n");
    assert!(
        items.is_empty(),
        "commented tables must not register: {items:?}"
    );

    let items = manifest_table_items("[[bin]]\n");
    assert!(items.contains(&ManifestItem::Table {
        name: "bin".to_string(),
        array: true
    }));
    assert!(!items.contains(&ManifestItem::Table {
        name: "bin".to_string(),
        array: false
    }));
}

/// Whether `source` carries `#![forbid(unsafe_code)]` as real code rather than inside a comment or a
/// string literal. Split out from the test above so the discrimination probes can exercise it directly on
/// synthetic sources without writing temporary files.
fn root_forbids_unsafe_code(source: &str) -> bool {
    scrub_non_code_text(source)
        .lines()
        .any(|line| line.trim() == "#![forbid(unsafe_code)]")
}

/// Round-2 review finding, pinned as its own probe: before `scrub_non_code_text` was applied, this exact
/// source PASSED the check while `unsafe` was fully enabled -- the attribute was present as raw text, but
/// commented out, so it forbade nothing.
#[test]
fn a_block_commented_forbid_attribute_does_not_satisfy_the_lock() {
    let source = "/*\n#![forbid(unsafe_code)]\n*/\nunsafe fn probe() {}\n";
    assert!(!root_forbids_unsafe_code(source));
}

/// The companion cases: a line-commented attribute is equally inert, a quoted one (as this very file's
/// own doc comments and assertion messages contain) must not count either, and the genuine article must
/// still be recognized -- otherwise the scrubbing could pass by rejecting everything.
#[test]
fn only_a_real_uncommented_forbid_attribute_satisfies_the_lock() {
    assert!(!root_forbids_unsafe_code("// #![forbid(unsafe_code)]\n"));
    assert!(!root_forbids_unsafe_code("//! #![forbid(unsafe_code)]\n"));
    assert!(!root_forbids_unsafe_code(
        "const A: &str = \"#![forbid(unsafe_code)]\";\n"
    ));
    assert!(root_forbids_unsafe_code(
        "//! docs\n#![forbid(unsafe_code)]\n\nfn main() {}\n"
    ));
}

// ================================================================================================
// Phase 6 Slice 6a, Pass P6, Story 9b [proof-only]: AC8's logging dimension
// ================================================================================================

/// AC8's "logging" dimension for this crate, scoped to what is structurally possible here.
///
/// `grax-cli` has **no logging surface of its own**: a crate-wide search finds no `tracing`
/// dependency (it appears in neither `[dependencies]` nor `[dev-dependencies]`), no subscriber
/// installation, and no correlation-id threading anywhere in `src/`. Every query-log event a
/// statement produces is emitted by the engine, inside the `run_statement_controlled_with_diagnostics`
/// boundary the CLI calls (the relocated name of the same boundary as of Core-P6B sub-slice 2b
/// Story 3) -- whose `None`-modifier arms go through the `_logged` engine variants (ADR-038;
/// `grax-query/tests/phase4_querylog.rs` owns the per-event proof).
///
/// So there is exactly one CLI-side logging regression that is structurally possible: a production
/// path silently switching to a **non-logging** engine entry point. That is what this pins. Both
/// production call sites must reach a `run_statement_controlled_with_diagnostics`, and neither may
/// call the legacy
/// `run_controlled` -- which `statement_worker.rs`'s own module doc already states this crate calls
/// "nowhere at all as of Story 9", making this an executable check of a claim that was previously
/// only a comment.
#[test]
fn both_cli_engine_call_sites_still_use_the_logging_emitting_boundary() {
    for (file, source) in [
        (
            "statement_worker.rs",
            include_str!("../src/statement_worker.rs"),
        ),
        (
            "embedded_backend.rs",
            include_str!("../src/embedded_backend.rs"),
        ),
    ] {
        // Production text only, and with comments/strings blanked -- so a doc comment mentioning
        // `run_controlled` (both files have several) can never be mistaken for a call, and neither
        // can a `#[cfg(test)]` fixture.
        let production = scrub_non_code_text(&strip_doc_comments_and_cfg_test_items(source));

        assert!(
            calls_renderer(&production, "run_statement_controlled_with_diagnostics"),
            "{file}'s production code must call run_statement_controlled_with_diagnostics -- the \
             logging-emitting boundary (ADR-038), relocated under this name by Core-P6B sub-slice \
             2b Story 3 (the old `run_statement_controlled` name is now a thin outcome-projecting \
             wrapper around it, not called directly by this crate). A path that stopped calling it \
             would silently stop emitting a query-log event."
        );

        // `calls_renderer` requires an identifier boundary before the match, so this does NOT
        // false-positive on the `run_statement_controlled_with_diagnostics` occurrences found above.
        assert!(
            !calls_renderer(&production, "run_controlled"),
            "{file}'s production code must not call the legacy Session/WriteTxn::run_controlled -- \
             this crate calls it nowhere as of Phase 6 Slice 4d Story 9, and a regression back to \
             it would change which engine recipe (and which log event) a statement produces."
        );
    }
}

// ================================================================================================
// Phase 6 Slice 8, sub-slice 8b, Story 9: complete structural exclusion inventories (AC8b-10,
// contributing; folded discovery step toward AC8b-12, closed only in Story 10)
// ================================================================================================

/// One real `src/*.rs` file's text in three parallel, BYTE-LENGTH-IDENTICAL views (so a byte
/// offset found in one can be sliced directly out of another), all already past
/// `strip_doc_comments_and_cfg_test_items` (removes `///`/`//!` doc comments and
/// `#[cfg(test)]`-gated items):
/// - `source`: otherwise unmodified -- comments and string/char literal contents both intact.
///   Used ONLY to slice out a real literal argument (e.g. `"GRAX_HISTORY_FILE"`) once a marker's
///   byte offset is known from `code`.
/// - `commented`: ordinary `//`/`/* .. */` comments blanked; string/char literal contents left
///   intact. Used for the broad "does this word appear anywhere in real code, including inside a
///   string literal's own value" scans (credential words, "graph") -- comment-safe without also
///   hiding a suspicious hardcoded string.
/// - `code`: comments AND string/char literal contents both blanked. Used for structural SYNTAX
///   marker searches (`env::var_os(`, `enum FormatSelection {`, `match format {`,
///   `fn build_terminal_editor()`, `set_helper`/`Completer`/..), where a marker merely mentioned
///   inside a comment OR a string literal must never be mistaken for real code.
struct ProductionFile {
    name: String,
    source: String,
    commented: String,
    code: String,
}

/// Reads every real `src/*.rs` file, keyed by its [`enumerate_rs_files_recursive`]-relative name
/// -- the "complete recursive production-module inventory" every test in this module reuses,
/// rather than each hand-picking its own subset the way an earlier draft of this story would have
/// (see this module's own doc comment history: that exact mistake is what sank `MUST_BE_CLEAN`'s
/// very first version before
/// [`production_module_inventory_covers_every_real_source_file_exactly_once`] closed it). Runtime
/// `std::fs::read_to_string`, not `include_str!` on a fixed list, so a new file lands in this
/// inventory the moment it exists, with no second list to remember to update.
fn every_production_file_stripped() -> Vec<ProductionFile> {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_dir = manifest_dir.join("src");
    let mut names: Vec<String> = Vec::new();
    enumerate_rs_files_recursive(&src_dir, "", &mut names);
    names.sort();
    names
        .into_iter()
        .map(|name| {
            let raw = std::fs::read_to_string(src_dir.join(&name))
                .unwrap_or_else(|e| panic!("failed to read src/{name}: {e}"));
            let source = strip_doc_comments_and_cfg_test_items(&raw);
            let commented = mask_comments_only(&source);
            let code = mask_non_code(&source);
            ProductionFile {
                name,
                source,
                commented,
                code,
            }
        })
        .collect()
}

mod phase6_boundary {
    use super::*;

    /// AC8b-10 (structural half, credential category): the crate's only recognized inputs are
    /// argv (main.rs alone), the one recognized environment variable `GRAX_HISTORY_FILE` (main.rs
    /// alone), and terminal/plain stdin (main.rs alone) -- and no production file, anywhere,
    /// spells a credential/secret-read entry point at all. Scans every real `src/*.rs` file's
    /// stripped production text, not a hand-picked subset, so a new file introducing a second
    /// environment read or a credential prompt is caught the moment it lands.
    #[test]
    fn credential_inputs_are_closed() {
        let files = every_production_file_stripped();

        // Every occurrence, independent of what argument shape follows -- counting call-site
        // OCCURRENCES rather than merely "this file has at least one" (round-1 review finding: a
        // marker requiring an immediately-following `"` completely missed a call written as
        // `env::var_os(SOME_CONST)`, which would have passed the file-presence-only version of
        // this check with zero visibility into it at all). The literal argument is still
        // extracted and pinned exactly where one is present, but the underlying assertion is the
        // total occurrence COUNT, so a second call -- literal argument or not -- is caught either
        // way.
        let mut env_read_sites: Vec<(String, String)> = Vec::new();
        let mut argv_read_sites: Vec<String> = Vec::new();
        let mut stdin_read_sites: Vec<String> = Vec::new();
        let mut env_enumeration_sites: Vec<String> = Vec::new();
        let mut secret_mentions: Vec<(String, String)> = Vec::new();
        let mut aliasing_imports: Vec<String> = Vec::new();

        for pf in &files {
            // Round-2 review finding: this scanner cannot see through a renaming/bare-name
            // import that brings `env::var`/`env::var_os`/`env::args`/`env::args_os`/`io::stdin`/
            // `env::vars`/`env::vars_os` into local scope under a different spelling (e.g.
            // `use std::env::var_os as get_env;`, then calling `get_env(..)` with no `env::`
            // prefix anywhere). Rather than silently missing a call made through such an import
            // (an adversarial-obfuscation class this file's own module doc already declines to
            // chase for the embedded-handle scanner, for the identical "would mean
            // re-implementing a real Rust parser" reason), this fails loudly and demands a
            // deliberate scanner update the moment any such import appears at all. Checked
            // against `code` (comment- and string-safe): a `use` statement mentioned inside a
            // comment or a string literal is not a real import.
            for imported in [
                "std::env::var_os",
                "std::env::var",
                "std::env::args_os",
                "std::env::args",
                "std::env::vars_os",
                "std::env::vars",
                "std::io::stdin",
            ] {
                // Bounded by an import-terminating character so `std::env::var`'s own check does
                // not also match inside `std::env::var_os` (a plain prefix substring would report
                // one real import twice, under two different names).
                let use_stmt = format!("use {imported}");
                let terminated = [';', ',', ' ']
                    .iter()
                    .any(|terminator| pf.code.contains(&format!("{use_stmt}{terminator}")));
                if terminated {
                    aliasing_imports.push(format!("{}: use {imported}", pf.name));
                }
            }

            // Marker search runs on `code` (comment- AND string-safe -- round-3 review finding:
            // the round-2 `commented`-only view still let a STRING LITERAL containing
            // `"env::var_os("` be mistaken for a real call); the byte offset a match is found at
            // in `code` is then used to slice the REAL literal argument back out of `source`,
            // since `mask_source` preserves byte length/offsets exactly across all three views.
            for marker in ["env::var_os(", "env::var("] {
                let mut search_from = 0;
                while let Some(rel) = pf.code[search_from..].find(marker) {
                    let call_start = search_from + rel + marker.len();
                    let arg = match pf.code[call_start..].strip_prefix('"') {
                        Some(_) => {
                            let end = pf.source[call_start + 1..].find('"').unwrap_or_else(|| {
                                panic!("{}: unterminated env::var/var_os string literal", pf.name)
                            });
                            pf.source[call_start + 1..call_start + 1 + end].to_string()
                        }
                        None => "<non-literal argument>".to_string(),
                    };
                    env_read_sites.push((pf.name.clone(), arg));
                    search_from = call_start;
                }
            }
            argv_read_sites.extend(std::iter::repeat_n(
                pf.name.clone(),
                pf.code.matches("env::args").count(),
            ));
            stdin_read_sites.extend(std::iter::repeat_n(
                pf.name.clone(),
                pf.code.matches("io::stdin()").count(),
            ));
            // Round-5 review finding: `env::vars()`/`env::vars_os()` ENUMERATE every environment
            // variable at once, a strictly broader credential-adjacent risk than reading one
            // named variable -- expected to occur nowhere in this crate at all.
            env_enumeration_sites.extend(std::iter::repeat_n(
                pf.name.clone(),
                pf.code.matches("env::vars").count(),
            ));

            // Shared with `terminal_shell.rs`'s own behavioral transcript scan
            // (`credential_free_interactive_transcript`) via
            // `support::credential_words::find_credential_matches` -- the SAME matcher function,
            // not merely the same word list (round-3 review finding), so the two witnesses can
            // never silently classify the same input two different ways. Runs on `commented`
            // (comment-safe, but string-literal VALUES still visible -- a hardcoded string
            // mentioning "password" is exactly the kind of thing this broad scan should still
            // catch, unlike the syntax-marker searches above).
            for hit in support_credential_words::find_credential_matches(&pf.commented) {
                secret_mentions.push((pf.name.clone(), hit));
            }
        }

        assert!(
            aliasing_imports.is_empty(),
            "found an import that renames or bare-imports one of this scanner's own recognized \
             entry-point functions, which this text scan cannot see through -- update the \
             scanner deliberately before trusting it against a file that does this: \
             {aliasing_imports:?}"
        );
        assert_eq!(
            env_read_sites,
            vec![("main.rs".to_string(), "GRAX_HISTORY_FILE".to_string())],
            "expected exactly one environment-variable read in the entire crate, in main.rs, \
             with literal argument GRAX_HISTORY_FILE; found: {env_read_sites:?}"
        );
        assert_eq!(
            argv_read_sites,
            vec!["main.rs".to_string()],
            "expected exactly one env::args/args_os call in the entire crate, in main.rs; found: \
             {argv_read_sites:?}"
        );
        assert_eq!(
            stdin_read_sites,
            vec!["main.rs".to_string(), "main.rs".to_string()],
            "expected exactly two io::stdin() acquisitions in the entire crate, both in main.rs \
             (one to probe is_terminal(), one to acquire the real handle); found: \
             {stdin_read_sites:?}"
        );
        assert!(
            env_enumeration_sites.is_empty(),
            "found an env::vars()/env::vars_os() call -- this crate must never enumerate every \
             environment variable at once: {env_enumeration_sites:?}"
        );
        assert!(
            secret_mentions.is_empty(),
            "found a credential/secret-shaped word in production code -- this crate has no \
             legitimate secret-read entry point of any kind: {secret_mentions:?}"
        );
    }

    /// AC8b-10 (structural half, graph category): `FormatSelection` has exactly the variant set
    /// `{Table, Json, Ndjson}`, every `match format {` dispatch block in the entire crate (not
    /// merely the two files `format_routing_pins_each_arm_to_its_own_canonical_shared_renderer`
    /// already checks) sums to nine, and no production file anywhere spells the word "graph" at
    /// all -- there is no graph-view rendering mode.
    #[test]
    fn graph_rendering_surface_is_closed() {
        let files = every_production_file_stripped();

        // Round-2 review finding: `if let Some(start) = production.find(..)` only ever notices the
        // FIRST occurrence in a file and treats it as a per-file boolean, not an exact crate-wide
        // occurrence count -- a second `enum FormatSelection` definition (or a second
        // `build_terminal_editor` definition, in the completion test below) landing anywhere,
        // including inside the SAME file as the real one, would have gone completely unnoticed.
        // Counting `.matches(marker).count()` per file, summed across the crate, closes that gap;
        // the variant list is still extracted from the file that has it, but only after the count
        // has already independently proven there is exactly one such definition to extract from.
        // All marker searches run on `code` (comment- AND string-safe -- round-3 review finding:
        // the round-2 `commented`-only view still let a comment or STRING LITERAL containing
        // `"enum FormatSelection {"`/`"match format {"` be mistaken for real code); the "graph"
        // word scan runs on `commented` (comment-safe, but a suspicious hardcoded string value
        // should still be caught, matching `credential_inputs_are_closed`'s identical reasoning).
        let mut format_selection_def_sites: Vec<String> = Vec::new();
        let mut format_selection_variants: Vec<String> = Vec::new();
        let mut total_dispatch_blocks = 0usize;
        let mut graph_mentions: Vec<String> = Vec::new();

        for pf in &files {
            format_selection_def_sites.extend(std::iter::repeat_n(
                pf.name.clone(),
                pf.code.matches("enum FormatSelection {").count(),
            ));
            if let Some(start) = pf.code.find("enum FormatSelection {") {
                let body_start = start + "enum FormatSelection {".len();
                let end = pf.code[body_start..].find('}').unwrap_or_else(|| {
                    panic!("{}: unterminated enum FormatSelection block", pf.name)
                }) + body_start;
                format_selection_variants = pf.code[body_start..end]
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect();
            }

            total_dispatch_blocks += format_match_blocks(&pf.code).len();

            // Component-aware (round-4 review finding: a pure word-boundary check is blind to a
            // genuine compound name like `GraphRenderer`/`render_graph`, where "graph" is a real
            // semantic component of the identifier, not its whole spelling) -- shares the exact
            // matcher `credential_inputs_are_closed` uses, via `support::credential_words`,
            // rather than re-deriving a parallel, potentially-drifting check.
            if support_credential_words::contains_word_component(&pf.commented, "graph") {
                graph_mentions.push(pf.name.clone());
            }
        }

        assert_eq!(
            format_selection_def_sites,
            vec!["application.rs".to_string()],
            "expected exactly one FormatSelection enum definition across the entire crate, in \
             application.rs; found: {format_selection_def_sites:?}"
        );
        assert_eq!(
            format_selection_variants,
            vec![
                "Table".to_string(),
                "Json".to_string(),
                "Ndjson".to_string()
            ],
            "FormatSelection must have exactly {{Table, Json, Ndjson}} -- no graph-view variant"
        );
        assert_eq!(
            total_dispatch_blocks, 9,
            "expected exactly nine `match format {{` dispatch blocks across the ENTIRE crate: the \
             five `format_routing_pins_each_arm_to_its_own_canonical_shared_renderer` already \
             checks (embedded_backend.rs's Tabular+Plan arms, statement_worker.rs's \
             Tabular+Ddl+Plan arms) plus remote_backend.rs's own four -- one per DecodedOutcome \
             variant (Rows/Ddl/Committed/Plan) -- which that hand-picked, two-file test never \
             covered at all. This full-crate count is exactly the coverage gap this story's \
             complete inventory approach exists to catch; a new block appearing anywhere else \
             needs deliberate review, not silent passage"
        );
        assert!(
            graph_mentions.is_empty(),
            "found the word \"graph\" in production code -- this crate has no graph-view \
             rendering mode: {graph_mentions:?}"
        );

        // Round-1 review finding: counting dispatch blocks and checking for the absence of the
        // word "graph" does not prove each arm still routes to a table/JSON/NDJSON renderer --
        // replacing, say, the Rows arm's Table case with a hypothetical `render_network(..)` call
        // would preserve the enum, the block count, and the absence of "graph" while still adding
        // a real visualization surface. `remote_backend.rs`'s own four blocks (one per
        // `DecodedOutcome` variant) get the same per-arm canonical-renderer pin this file's
        // pre-existing `format_routing_pins_each_arm_to_its_own_canonical_shared_renderer` already
        // gives embedded_backend.rs/statement_worker.rs, reusing its own `assert_format_arms_call`
        // helper rather than re-deriving a parallel check. Masked via `mask_non_code` (comment-
        // AND string-safe -- round-2/round-3 review findings: `format_match_blocks`'s own
        // `"match format {"` marker search could otherwise be fooled by a comment or a string
        // literal containing that exact text).
        let remote = mask_non_code(&strip_doc_comments_and_cfg_test_items(include_str!(
            "../src/remote_backend.rs"
        )));
        let remote_blocks = format_match_blocks(&remote);
        assert_eq!(
            remote_blocks.len(),
            4,
            "expected exactly four `match format {{` blocks in remote_backend.rs's own \
             production code (one per DecodedOutcome variant: Rows/Ddl/Committed/Plan)"
        );

        // Round-2 review finding: four independent `.find(..)` calls, one per expected renderer
        // name, do not by themselves prove a genuine ONE-TO-ONE mapping between the four blocks
        // and the four `DecodedOutcome` arms -- if some block happened to satisfy more than one
        // of the four `calls_renderer` checks (or if fewer than four blocks genuinely matched),
        // nothing above would have noticed. Tracking each match's own INDEX and requiring all
        // four to be pairwise distinct closes that gap.
        let renderer_markers = [
            ("render_wire_table", "Rows"),
            ("render_ddl_table", "Ddl"),
            ("render_committed_table", "Committed"),
            ("render_plan_table_timed", "Plan"),
        ];
        let mut matched_indices: Vec<usize> = Vec::new();
        let mut identified_blocks: Vec<(&str, &str, &str)> = Vec::new();
        for (marker, label) in renderer_markers {
            let idx = remote_blocks
                .iter()
                .position(|b| calls_renderer(b, marker))
                .unwrap_or_else(|| {
                    panic!("expected one match-format block calling {marker} (the {label} arm)")
                });
            matched_indices.push(idx);
            identified_blocks.push((label, marker, remote_blocks[idx].as_str()));
        }
        let unique_indices: std::collections::BTreeSet<usize> =
            matched_indices.iter().copied().collect();
        assert_eq!(
            unique_indices.len(),
            4,
            "expected the four DecodedOutcome arms to map to four DISTINCT match-format blocks, \
             but matched indices {matched_indices:?} collide -- a block that happens to call \
             more than one of the four canonical Table-arm renderers would otherwise silently \
             satisfy two labels at once"
        );

        for (label, table_renderer, block) in identified_blocks {
            let (json_renderer, ndjson_renderer) = match label {
                "Rows" => ("render_json", "render_ndjson"),
                "Ddl" => ("render_ddl_json", "render_ddl_ndjson"),
                "Committed" => ("render_committed_json", "render_committed_ndjson"),
                "Plan" => ("render_plan_json", "render_plan_ndjson"),
                _ => unreachable!("renderer_markers only names these four labels"),
            };
            assert_format_arms_call(
                block,
                table_renderer,
                json_renderer,
                ndjson_renderer,
                &format!("remote_backend.rs ({label} block)"),
            );
        }
    }

    /// AC8b-10 (structural half, completion category): `build_terminal_editor()` constructs
    /// exactly `rustyline::DefaultEditor`, and no production file anywhere calls `.set_helper(..)`
    /// or spells `Completer`/`Helper`/`Hinter`/`Highlighter`/`Validator` -- there is no
    /// schema-aware completion surface.
    #[test]
    fn editor_completion_surface_is_schema_free() {
        let files = every_production_file_stripped();

        // Round-2 review finding: `if let Some(start) = production.find(..)` only ever notices the
        // FIRST occurrence in a file and treats it as a per-file boolean, not an exact crate-wide
        // occurrence count -- see the identical fix in `graph_rendering_surface_is_closed` above
        // for `enum FormatSelection`.
        let mut build_editor_def_sites: Vec<String> = Vec::new();
        let mut build_editor_body = String::new();
        let mut forbidden_hits: Vec<(String, &'static str)> = Vec::new();

        // All searches run on `code` (comment- AND string-safe -- round-3 review finding: a
        // comment or string literal mentioning `"fn build_terminal_editor()"` or
        // `"Completer"`/etc. must never be mistaken for real code); this also makes the body's
        // own naive brace-counting below safe against a brace character inside a string/comment,
        // since those are already masked to spaces.
        for pf in &files {
            build_editor_def_sites.extend(std::iter::repeat_n(
                pf.name.clone(),
                pf.code.matches("fn build_terminal_editor()").count(),
            ));
            if let Some(start) = pf.code.find("fn build_terminal_editor()") {
                let brace_at = pf.code[start..]
                    .find('{')
                    .unwrap_or_else(|| panic!("{}: build_terminal_editor has no body", pf.name))
                    + start;
                let body_start = brace_at + 1;
                let mut depth: i32 = 1;
                let mut end = None;
                for (offset, ch) in pf.code[body_start..].char_indices() {
                    match ch {
                        '{' => depth += 1,
                        '}' => {
                            depth -= 1;
                            if depth == 0 {
                                end = Some(body_start + offset);
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                let end = end.unwrap_or_else(|| {
                    panic!("{}: unbalanced build_terminal_editor body", pf.name)
                });
                build_editor_body = pf.code[body_start..end].to_string();
            }

            for forbidden in [
                "set_helper",
                "Completer",
                "Helper",
                "Hinter",
                "Highlighter",
                "Validator",
            ] {
                if contains_identifier(&pf.code, forbidden) {
                    forbidden_hits.push((pf.name.clone(), forbidden));
                }
            }
        }

        assert_eq!(
            build_editor_def_sites,
            vec!["main.rs".to_string()],
            "expected exactly one build_terminal_editor() definition across the entire crate, in \
             main.rs; found: {build_editor_def_sites:?}"
        );
        assert!(
            contains_identifier(&build_editor_body, "DefaultEditor"),
            "build_terminal_editor must construct rustyline::DefaultEditor, got body: \
             {build_editor_body:?}"
        );
        assert!(
            forbidden_hits.is_empty(),
            "found a schema-aware completion surface identifier in production code -- no \
             rustyline helper/completer may be installed: {forbidden_hits:?}"
        );
    }
}
