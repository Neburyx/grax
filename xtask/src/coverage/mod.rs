//! `cargo xtask coverage`: drives rustup's `llvm-tools` (`llvm-profdata`, `llvm-cov`) directly,
//! because `cargo-llvm-cov` cannot be installed here; every acceptance parameter is a compiled
//! constant in [`profile`].

pub mod args;
pub mod command;
pub mod nextest_list;
pub mod profile;
pub mod summary;
pub mod toolchain;
