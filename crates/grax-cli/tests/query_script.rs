//! `scripts/grax-query.sh` refuses words it would otherwise ignore. `curl` is replaced by a stub, so
//! nothing is sent: the stub records its arguments.
#![forbid(unsafe_code)]
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::process::{Command, Output};

#[path = "support/mod.rs"]
mod support;

struct Stub {
    directory: PathBuf,
}

impl Stub {
    fn new(tag: &str) -> Self {
        let directory = support::database::tmp_path(tag);
        std::fs::create_dir(&directory).unwrap();
        let curl = directory.join("curl");
        std::fs::write(&curl, "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$0.args\"\n").unwrap();
        std::fs::set_permissions(&curl, std::fs::Permissions::from_mode(0o755)).unwrap();
        Self { directory }
    }

    fn run(&self, args: &[&str]) -> Output {
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/grax-query.sh");
        let path = format!(
            "{}:{}",
            self.directory.display(),
            std::env::var("PATH").unwrap()
        );
        Command::new("bash")
            .arg(script)
            .args(args)
            .env("PATH", path)
            .env_remove("GRAX_URL")
            .output()
            .unwrap()
    }

    fn sent(&self) -> Option<String> {
        std::fs::read_to_string(self.directory.join("curl.args")).ok()
    }
}

impl Drop for Stub {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

#[test]
fn words_after_the_statement_are_refused_and_nothing_is_sent() {
    let cases: [&[&str]; 4] = [
        &["MATCH (n:Tmp) DETACH DELETE n", "-m", "read"],
        &["RETURN 1", "-u", "http://127.0.0.1:1"],
        &["RETURN 1", "--health"],
        &["--health", "RETURN 1"],
    ];
    for (index, args) in cases.into_iter().enumerate() {
        let stub = Stub::new(&format!("query-refused-{index}"));
        let output = stub.run(args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).starts_with("error: "),
            "{args:?}"
        );
        assert_eq!(stub.sent(), None, "{args:?}");
    }
}

#[test]
fn options_before_the_statement_and_health_alone_still_work() {
    let stub = Stub::new("query-options");
    let output = stub.run(&["-m", "read", "-u", "http://127.0.0.1:1", "RETURN 1"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let sent = stub.sent().unwrap();
    assert!(sent.contains("http://127.0.0.1:1/query"), "{sent}");
    assert!(sent.contains("\"mode\": \"read\""), "{sent}");

    let stub = Stub::new("query-health");
    let output = stub.run(&["--health"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(stub.sent().unwrap().contains("/health"));
}
