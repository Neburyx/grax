//! Shared credential/secret/auth-shaped vocabulary AND matching logic for Phase 6 CLI integration
//! tests: one normalized word/phrase list, matched by one shared function, consumed identically by
//! `backend_boundary.rs`'s structural source-level scan
//! (`phase6_boundary::credential_inputs_are_closed`) and `terminal_shell.rs`'s behavioral
//! transcript scan (`phase6_boundary::credential_free_interactive_transcript`), so the two
//! witnesses can never silently drift apart on what counts as a credential-shaped word OR on how
//! it is matched.
//!
//! Phase 6 Slice 8, sub-slice 8b, Story 9/10. Round-2 review correction: the two witnesses
//! originally carried independent, differently-sized word lists. Round-3 review correction:
//! sharing only the constants still left the two witnesses using two DIFFERENT matching
//! operations (word-boundary-aware `contains_identifier` in one, a bare `.contains()` in the
//! other) -- the same list matched two different ways can silently classify things differently
//! (a bare substring check on a longer word like "authority" would false-positive where a
//! word-boundary check correctly would not). [`find_credential_matches`] is now the single shared
//! matcher both consumers call.
#![forbid(unsafe_code)]
#![allow(dead_code)]

/// Single-word identifiers, checked via word-boundary matching (never a bare substring scan) so
/// none of these can false-positive against an unrelated longer word -- `remote_backend.rs`'s own
/// real `authority()` function does not spell "auth" as a standalone word, and this list's own
/// compact multi-word forms (`apikey`/`accesstoken`/`bearertoken`) do not collide with anything
/// else in this crate either. Deliberately excludes the bare word "token": `CancellationToken`
/// appears throughout this crate's real, unrelated cancellation machinery (hundreds of legitimate
/// occurrences), so a bare "token" check would be pure noise; the compound forms below still
/// catch a real credential-token read without that flood.
const CREDENTIAL_IDENTIFIERS: &[&str] = &[
    "password",
    "secret",
    "credential",
    "keyring",
    "keychain",
    "passphrase",
    "apikey",
    "authtoken",
    "accesstoken",
    "bearertoken",
    "auth",
    "authentication",
];

/// Two-word credential-shaped phrases -- the no-separator spelling of each is already covered by
/// [`CREDENTIAL_IDENTIFIERS`] (`apikey`/`accesstoken`/`bearertoken`); [`credential_phrase_spellings`]
/// expands each of these into its space/underscore/hyphen-separated forms for a plain substring
/// scan (a phrase check does not need word-boundary awareness the way a single ordinary-English
/// word like "auth" does, since none of these three phrases collides with any other real
/// identifier in this crate).
const CREDENTIAL_PHRASES: &[&str] = &["api key", "access token", "bearer token"];

/// Every literal spelling [`CREDENTIAL_PHRASES`] expands to (space, underscore, and hyphen
/// separators), for a plain substring scan on lowercased text.
fn credential_phrase_spellings() -> Vec<String> {
    CREDENTIAL_PHRASES
        .iter()
        .flat_map(|phrase| {
            [
                phrase.to_string(),
                phrase.replace(' ', "_"),
                phrase.replace(' ', "-"),
            ]
        })
        .collect()
}

/// Splits one maximal identifier run (`[A-Za-z0-9_]+`, already isolated by
/// [`contains_identifier_component`]) into its own snake_case/CamelCase COMPONENTS: on every `_`
/// (dropped), on every lowercase-or-digit-to-uppercase transition (a CamelCase boundary), and on
/// every letter<->digit transition (round-5 review finding: `Graph2DRenderer` needs a boundary
/// between `Graph` and `2D`, not just between letter-case runs). `"read_password"` ->
/// `["read", "password"]`; `"GraphRenderer"` -> `["Graph", "Renderer"]`; `"Graph2DRenderer"` ->
/// `["Graph", "2", "D", "Renderer"]`; `"authority"` -> `["authority"]` (one component: no
/// underscore, no case or digit transition -- so it still never matches a bare `"auth"` needle,
/// unlike a pure substring scan). **MUST be called on the ORIGINAL-CASE text** (round-5 review
/// finding, a real bug: lowercasing before splitting erases every CamelCase boundary this function
/// exists to find, silently defeating the whole fix for any CamelCase identifier).
fn identifier_components(run: &str) -> Vec<String> {
    let chars: Vec<char> = run.chars().collect();
    let mut components = Vec::new();
    let mut current = String::new();
    for (idx, &c) in chars.iter().enumerate() {
        if c == '_' {
            if !current.is_empty() {
                components.push(std::mem::take(&mut current));
            }
            continue;
        }
        let prev = (idx > 0 && chars[idx - 1] != '_').then(|| chars[idx - 1]);
        let starts_new_component = match prev {
            Some(p) => {
                ((p.is_lowercase() || p.is_ascii_digit()) && c.is_uppercase())
                    || (p.is_alphabetic() && c.is_ascii_digit())
                    || (p.is_ascii_digit() && c.is_alphabetic())
            }
            None => false,
        };
        if starts_new_component && !current.is_empty() {
            components.push(std::mem::take(&mut current));
        }
        current.push(c);
    }
    if !current.is_empty() {
        components.push(current);
    }
    components
}

/// Whether `ident` case-insensitively equals one of `haystack`'s own snake_case/CamelCase
/// identifier COMPONENTS, OR equals a whole identifier run's own SQUASHED (components joined,
/// separators removed) spelling -- not merely whether `ident` appears as a complete, standalone
/// identifier by itself (which a pure word-boundary check, matched only against
/// `remote_backend.rs`'s own real `authority()`, would wrongly clear) and not merely a bare
/// substring (which would wrongly flag `authority`). **Round-4 review finding**: a pure
/// word-boundary check is blind to a genuine, intentional compound name like `read_password`,
/// `auth_header`, `GraphRenderer`, or `render_graph`, where the credential/graph-shaped word is a
/// real semantic COMPONENT of the identifier, not the identifier's own complete spelling. The
/// squashed-whole-run check (**round-5 review finding**) separately catches a genuinely compact
/// compound like `ApiKey`/`AccessToken`/`BearerToken`, which per-component splitting ALONE would
/// miss entirely: `ApiKey` splits into `["Api", "Key"]`, neither of which alone equals the
/// COMPACT list entry `"apikey"`. **MUST be called on the ORIGINAL-CASE `haystack`** -- see
/// [`identifier_components`]'s own doc comment for why lowercasing first is a real bug, not
/// merely unnecessary.
fn contains_identifier_component(haystack: &str, ident: &str) -> bool {
    let is_ident_char = |c: char| c.is_alphanumeric() || c == '_';
    let chars: Vec<char> = haystack.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if !is_ident_char(chars[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < chars.len() && is_ident_char(chars[i]) {
            i += 1;
        }
        let run: String = chars[start..i].iter().collect();
        let components = identifier_components(&run);
        if components
            .iter()
            .any(|component| component.eq_ignore_ascii_case(ident))
        {
            return true;
        }
        let squashed: String = components.concat();
        if squashed.eq_ignore_ascii_case(ident) {
            return true;
        }
    }
    false
}

/// The single shared credential/secret/auth-shaped word-or-phrase matcher: checks every
/// [`CREDENTIAL_IDENTIFIERS`] entry via component-aware [`contains_identifier_component`] against
/// the ORIGINAL-CASE `text` (round-5 review finding: lowercasing first would erase every CamelCase
/// boundary the component matcher depends on -- `PasswordPrompt`/`CredentialReader`/
/// `AuthenticationHeader` would all have been missed), and every [`credential_phrase_spellings`]
/// entry via a plain substring scan on lowercased text (phrases need no component awareness the
/// way a single ordinary-English word like "auth" does -- none of the three phrases collides with
/// any other real identifier component in this crate). Returns every distinct match found, for a
/// caller's own diagnostic message; callers assert the returned `Vec` is empty.
///
/// Both `credential_inputs_are_closed` (structural, scanning real source text) and
/// `credential_free_interactive_transcript` (behavioral, scanning a real PTY session's rendered
/// byte transcript) call this exact function -- not merely the same constants -- so the two
/// witnesses can never silently classify the same input two different ways.
pub fn find_credential_matches(text: &str) -> Vec<String> {
    let mut hits: Vec<String> = CREDENTIAL_IDENTIFIERS
        .iter()
        .filter(|needle| contains_identifier_component(text, needle))
        .map(|needle| needle.to_string())
        .collect();
    let lower = text.to_lowercase();
    hits.extend(
        credential_phrase_spellings()
            .into_iter()
            .filter(|spelling| lower.contains(spelling.as_str())),
    );
    hits
}

/// The identical component-aware matcher `find_credential_matches` uses internally, exposed for
/// `backend_boundary.rs`'s own local "graph" scan (`graph_rendering_surface_is_closed`) to reuse
/// rather than re-deriving a parallel, potentially-drifting check -- catches `GraphRenderer`/
/// `render_graph`-shaped identifiers the same way `read_password`-shaped ones are now caught
/// above (round-4 review finding).
pub fn contains_word_component(haystack: &str, ident: &str) -> bool {
    contains_identifier_component(haystack, ident)
}
