//! The `cursor_liveness` path the crate-root `compile_fail` doctest names is real under
//! `control-test`, so that doctest cannot pass because of a typo.

#![cfg(feature = "control-test")]

use grax_traverse::cursor_liveness::{
    live_cursors, sample_at_mutation, take_mutation_samples, LiveCursorGuard,
};

#[test]
fn the_liveness_path_counts_and_samples() {
    let guard = LiveCursorGuard::open();
    sample_at_mutation();
    drop(guard);
    sample_at_mutation();
    assert_eq!(take_mutation_samples(), [1, 0]);
    assert_eq!(live_cursors(), 0);
}
