//! The runner of one attempt, `bench/py/run_one.py`, against the driver it runs: its stub driver
//! must not be all it agrees with.

use std::{path::Path, process::Command};

#[test]
fn the_runner_and_the_driver_agree_on_a_tiny_stream() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = Command::new("python3")
        .args(["-B", "bench/py/test_run_one.py", "AgainstTheDriver"])
        .env("PAIRED_DRIVER", env!("CARGO_BIN_EXE_paired-driver"))
        .current_dir(root)
        .output()
        .expect("python3");
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{said}");
    // A skipped or missing test passes too.
    assert!(
        said.contains("Ran 1 test") && !said.contains("skipped"),
        "{said}"
    );
}
