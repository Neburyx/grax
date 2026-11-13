//! Shared subprocess fixtures for Phase 6 CLI integration tests: spawning the real compiled
//! `grax` binary.
//!
//! Phase 6 Slice 8, sub-slice 8b, Story 3. Pre-`support/mod.rs` (Story 7 adds the facade); each
//! consumer path-includes this file directly.
#![forbid(unsafe_code)]
#![allow(dead_code)]

use std::io::Write as _;
use std::process::{Command, Stdio};

/// Spawn the binary with `args` and no stdin content (immediate EOF once the read side is
/// touched), returning its complete output.
pub fn run_grax_null_stdin(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_grax"))
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("failed to spawn the grax binary")
}

/// Spawn the binary, write `input` to its stdin, then close that handle before waiting so the
/// child observes EOF after exactly the supplied bytes.
pub fn run_grax_with_stdin(args: &[&str], input: &[u8]) -> std::process::Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_grax"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to spawn the grax binary");
    {
        let mut stdin = child.stdin.take().expect("child stdin was piped");
        stdin
            .write_all(input)
            .expect("failed to write to child stdin");
    }
    child
        .wait_with_output()
        .expect("failed to wait for the grax binary")
}
