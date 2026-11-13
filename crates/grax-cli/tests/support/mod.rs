//! Shared test-support facade for Phase 6 CLI integration tests: consolidates the ad-hoc,
//! per-file `#[path = "support/<file>.rs"]` includes every consumer previously carried
//! individually (Stories 2-5 of Phase 6 Slice 8, sub-slice 8b) into one canonical module tree.
//!
//! Phase 6 Slice 8, sub-slice 8b, Story 7. Each consumer now path-includes only this file:
//! `#[path = "support/mod.rs"] mod support;`, then refers to `support::database::..`,
//! `support::presentation::..`, `support::process::..`, `support::loopback::..`,
//! `support::diagnostics::..` (Core-P6B Slice 2, sub-slice 2b, Story 5), and (Unix-only
//! consumers) `support::pty::..`.
#![forbid(unsafe_code)]

pub mod credential_words;
pub mod database;
pub mod diagnostics;
pub mod loopback;
pub mod presentation;
pub mod process;

#[cfg(unix)]
pub mod pty;
