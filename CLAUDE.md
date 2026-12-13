# CLAUDE.md

Guidance for this repository. This file is public.

Grax is a property-graph database in Rust: a server (`grax-server`), a REPL (`grax-cli`) and the
in-process core library (`grax`) they build on. See [README.md](README.md) for the layout and commands.

## Invariants

- `#![forbid(unsafe_code)]`.
- Dependencies between crates flow one way only.
- Topology is dispatched by enum, not `dyn Trait`. No joins in v1.
- tokio only in `grax-server` and never `rt-multi-thread` (see `crates/grax-server/CLAUDE.md`).
- `grax-wire` stays a leaf crate; the in-process `grax` library stays runtime-free.

## Checks

`cargo nextest run -p <crate>` for targeted tests; `cargo xtask gate <phase>` for the full gate.

This repo is public. Do not add planning, findings or business documents, or quote them.

Build, test, lint, bench and coverage commands are in the `grax-build-test` skill.
