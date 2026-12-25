//! Runs the Python tests of the benchmark run tools in `bench/py`.
#![forbid(unsafe_code)]

use std::path::Path;
use std::process::Command;

#[test]
fn the_run_tools_tests_pass() {
    let tools = Path::new(env!("CARGO_MANIFEST_DIR")).join("../py");
    let output = Command::new("python3")
        .args(["-B", "-m", "unittest", "discover", "-p", "test_run_*.py"])
        .arg("-s")
        .arg(&tools)
        .arg("-t")
        .arg(&tools)
        .output()
        .expect("python3 must run the run tools' tests");
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{said}");
    // A discovery that finds nothing must not pass.
    assert!(!said.contains("Ran 0 tests"), "{said}");
}
