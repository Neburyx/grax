//! Deterministic gRPC code generation for `grax-server` (Phase 5 Slice 19.1, decision D4).
//!
//! Compiles `proto/grax.proto` into ONLY the tonic server-side Tower service module and a
//! `FileDescriptorSet`. Client generation and the transport-convenience helpers are OFF. All
//! `.grax.v1` message/enum types are `extern_path`-mapped onto the hand-authored `::grax_wire::proto`
//! types (decision D2), so no second logical value model is generated and the generated service
//! references the shared wire types directly.
//!
//! `protoc` is resolved from the BUILD ENVIRONMENT — the `PROTOC` variable if set, otherwise a
//! `protoc` on `PATH`. The previous `protoc-bin-vendored` build dependency was dropped because it
//! unconditionally (non-optional, no `cfg` target gate) pulls all eight of its per-platform binary
//! crates, including the Windows one, on every host; a build network that filters Windows
//! executables therefore cannot resolve this crate's dependencies at all. Resolving the toolchain
//! from the environment removes that hard coupling. The resolved path is exported through the
//! process-local `PROTOC` environment variable that `prost-build` reads — this affects only this
//! build-script process and its `protoc` child, never any global/user config.
#![forbid(unsafe_code)]

use std::path::PathBuf;

/// Resolves the `protoc` binary: an explicit `PROTOC` override first, then a `PATH` search.
///
/// The `PATH` scan is done here rather than delegated to `prost-build`'s bare `"protoc"` fallback so
/// that an absent toolchain fails with an actionable build error naming the requirement, instead of
/// a bare `No such file or directory` from the spawn deep inside codegen.
fn resolve_protoc() -> std::io::Result<PathBuf> {
    if let Some(explicit) = std::env::var_os("PROTOC") {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            return Ok(path);
        }
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("PROTOC is set to {} but that is not a file", path.display()),
        ));
    }

    let path_var = std::env::var_os("PATH").unwrap_or_default();
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join("protoc");
        if candidate.is_file() {
            return Ok(candidate);
        }
    }

    Err(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        "no `protoc` found: install a protobuf compiler (e.g. `dnf install protobuf-compiler`, \
         `apt install protobuf-compiler`, `brew install protobuf`) or set PROTOC to its path",
    ))
}

fn main() -> std::io::Result<()> {
    // Rebuild only when the schema changes; the codegen is otherwise deterministic.
    println!("cargo:rerun-if-changed=proto/grax.proto");
    println!("cargo:rerun-if-changed=build.rs");
    // A different toolchain path is a different codegen input.
    println!("cargo:rerun-if-env-changed=PROTOC");

    // Resolve `protoc` without changing any global environment configuration: `PROTOC` is set only
    // for this build-script process (and the protoc child it spawns).
    let protoc = resolve_protoc()?;
    std::env::set_var("PROTOC", &protoc);

    let out_dir = PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR is set by cargo"));
    let descriptor_path = out_dir.join("grax_descriptor.bin");

    tonic_prost_build::configure()
        // Server-only: the generated Tower service, no client and no transport-convenience helpers
        // (those would need tonic features we deliberately exclude).
        .build_server(true)
        .build_client(false)
        .build_transport(false)
        // The whole `.grax.v1` package maps onto the hand-authored `grax-wire` prost types.
        .extern_path(".grax.v1", "::grax_wire::proto")
        // Emit the descriptor for the exact-surface / tag-agreement proofs; no reflection RPC.
        .file_descriptor_set_path(&descriptor_path)
        .compile_protos(&["proto/grax.proto"], &["proto"])?;

    Ok(())
}
