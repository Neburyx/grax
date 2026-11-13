use grax_testkit::TemporaryDatabaseTarget;
use std::path::PathBuf;

fn main() {
    let _forged = TemporaryDatabaseTarget {
        database_path: PathBuf::from("/tmp/not-owned"),
    };
}
