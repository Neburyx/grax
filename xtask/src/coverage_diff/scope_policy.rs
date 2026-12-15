//! Which changed files the changed-line floor measures: the measured crates' `src/**.rs`. Every
//! other changed file is excluded with a recorded reason.

use super::path_identity::RepoPath;
use crate::coverage::profile::Profile;

pub const OUTSIDE_PACKAGES: &str = "outside the measured packages";
pub const OUTSIDE_SRC: &str = "outside src/ (tests, benches, examples, build scripts)";
pub const NOT_RUST: &str = "not a Rust source";
pub const DELETED: &str = "deleted";
pub const TEST_ONLY: &str = "test-only (#[cfg(test)])";
pub const BACKEND_GATED: &str = "gated solely on feature \"backend-rocksdb\"";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Production,
    Excluded(&'static str),
}

pub fn classify(path: &RepoPath, profile: &Profile) -> Scope {
    let mut parts = path.as_str().split('/');
    let (Some("crates"), Some(package)) = (parts.next(), parts.next()) else {
        return Scope::Excluded(OUTSIDE_PACKAGES);
    };
    if !profile.scope_crates.contains(&package) {
        return Scope::Excluded(OUTSIDE_PACKAGES);
    }
    let rest: Vec<&str> = parts.collect();
    if rest.len() < 2 || rest[0] != "src" {
        return Scope::Excluded(OUTSIDE_SRC);
    }
    if !path.as_str().ends_with(".rs") {
        return Scope::Excluded(NOT_RUST);
    }
    Scope::Production
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage::profile::A5;

    #[test]
    fn scope_policy_reasons() {
        let scope = |text: &str| classify(&RepoPath::parse(text).expect("path"), &A5);
        assert_eq!(scope("crates/grax-query/src/execute.rs"), Scope::Production);
        assert_eq!(scope("crates/grax/src/db/mod.rs"), Scope::Production);
        assert_eq!(
            scope("crates/grax-wire/src/lib.rs"),
            Scope::Excluded(OUTSIDE_PACKAGES)
        );
        assert_eq!(
            scope("bench/graxbench/src/lib.rs"),
            Scope::Excluded(OUTSIDE_PACKAGES)
        );
        assert_eq!(scope("README.md"), Scope::Excluded(OUTSIDE_PACKAGES));
        assert_eq!(
            scope("crates/grax/tests/phase5_db.rs"),
            Scope::Excluded(OUTSIDE_SRC)
        );
        assert_eq!(
            scope("crates/grax-server/build.rs"),
            Scope::Excluded(OUTSIDE_SRC)
        );
        assert_eq!(
            scope("crates/grax-server/benches/b.rs"),
            Scope::Excluded(OUTSIDE_SRC)
        );
        assert_eq!(scope("crates/grax/src"), Scope::Excluded(OUTSIDE_SRC));
        assert_eq!(
            scope("crates/grax/src/schema.sql"),
            Scope::Excluded(NOT_RUST)
        );
    }
}
