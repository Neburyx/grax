//! Phase 5 Slice 18/19 (decisions D4/D7/A11/A15): `service.rs` carries NO wire or gRPC token. The
//! wire boundary is split by surface — `POST /query` conversion lives in `http.rs`, admin-route
//! conversion in `admin.rs`, and the gRPC protocol/mapping in `grpc.rs` — and NONE of those is
//! `service.rs`. Slice 19 adds only native `CancellationToken`/`Deadline` control plumbing to the
//! service seam, never a `grax_wire`/`tonic`/`prost` type. Because `grax-server` already depends on
//! all three crates (through `http.rs`/`admin.rs`/`grpc.rs`), there is NO compile-level guard for
//! this convention, so this source-scan gate enforces it over both code AND documentation via
//! `include_str!`.

const SERVICE_SRC: &str = include_str!("../src/service.rs");

/// Whether `token` appears as a standalone identifier (not merely as a substring). This matters for
/// `tonic`, which is a substring of the legitimate word `monotonic`; an occurrence surrounded by
/// identifier characters (`[A-Za-z0-9_]`) is part of a larger word and is NOT a reference to the
/// crate.
fn contains_identifier(src: &str, token: &str) -> bool {
    let is_ident_char = |c: char| c.is_alphanumeric() || c == '_';
    src.match_indices(token).any(|(idx, _)| {
        let before = src[..idx].chars().next_back();
        let after = src[idx + token.len()..].chars().next();
        before.is_none_or(|c| !is_ident_char(c)) && after.is_none_or(|c| !is_ident_char(c))
    })
}

#[test]
fn service_source_contains_no_wire_or_grpc_tokens() {
    for token in ["grax_wire", "tonic", "prost"] {
        assert!(
            !contains_identifier(SERVICE_SRC, token),
            "service.rs must reference no `{token}` type or token (wire/gRPC conversion belongs in \
             http.rs/admin.rs/grpc.rs, never service.rs); a `{token}` identifier was found"
        );
    }
}
