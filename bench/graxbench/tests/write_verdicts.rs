//! Runs the tests of the write benchmark's verdicts, on planted records; no benchmark is run here.
#![forbid(unsafe_code)]

use std::{path::Path, process::Command};

#[test]
fn write_verdicts_hold_on_planted_records() {
    let tests = Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/test_write_rows.py");
    let status = Command::new("python3")
        .arg("-B")
        .arg(tests)
        .status()
        .unwrap();
    assert!(status.success(), "the Python tests failed");
}
