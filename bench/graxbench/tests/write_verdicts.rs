//! Runs the tests of the write benchmark's verdicts, on planted records; no benchmark is run here.
#![forbid(unsafe_code)]

use std::{path::Path, process::Command};

#[test]
fn write_verdicts_hold_on_planted_records() {
    for file in [
        "test_write_rows.py",
        "test_write_flags.py",
        "test_write_runs.py",
        "test_write_hypothesis.py",
        "test_write_report.py",
        "test_write_lists.py",
    ] {
        let tests = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../py")
            .join(file);
        let status = Command::new("python3")
            .arg("-B")
            .arg(tests)
            .status()
            .unwrap();
        assert!(status.success(), "{file} failed");
    }
}
