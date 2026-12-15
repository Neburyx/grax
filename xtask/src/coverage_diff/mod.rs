//! `coverage-diff`: the changed-line coverage floor of the A5 export against a base revision.
//! The changed production lines come from git (S14); their coverage from the export's own line
//! segments (S15); a changed file absent from the export is exempt only when its syntax proves it
//! declaration-only (S16), and otherwise counts its executable added lines as uncovered (S23). A
//! file proven `#[cfg(test)]`-only is excluded from the changed set (S22), and so is one that is on
//! the explicit RocksDB-only list and proven compiled only under `feature = "backend-rocksdb"`.

pub mod args;
pub mod backend_gated;
pub mod command;
pub mod git_base;
pub mod git_changes;
pub mod line_coverage;
pub mod llvm_lines;
pub mod path_identity;
pub mod region_free;
pub mod report;
pub mod scope_policy;
pub mod test_only;

#[cfg(test)]
pub(crate) mod test_repo {
    //! A hermetic temp git repository: fixed branch and identity, no signing, no system or
    //! global configuration.

    use std::fs;
    use std::path::{Path, PathBuf};
    use std::process::Command;

    use crate::coverage_qualifier::provenance::GIT_LOCATION_ENV;

    pub(crate) struct TempRepo {
        pub root: PathBuf,
    }

    impl TempRepo {
        pub(crate) fn new(tag: &str) -> Self {
            let root =
                std::env::temp_dir().join(format!("xtask-diff-{tag}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(&root).expect("root");
            let repo = Self { root };
            repo.git(&["init", "-q"]);
            repo
        }

        pub(crate) fn git(&self, args: &[&str]) -> String {
            let mut command = Command::new("git");
            for name in GIT_LOCATION_ENV {
                command.env_remove(name);
            }
            let output = command
                .arg("-C")
                .arg(&self.root)
                .args([
                    "-c",
                    "user.name=fixture",
                    "-c",
                    "user.email=fixture@example.invalid",
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "tag.gpgsign=false",
                    "-c",
                    "init.defaultBranch=main",
                    "-c",
                    "core.autocrlf=false",
                ])
                .args(args)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .output()
                .expect("git runs");
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).expect("utf-8")
        }

        pub(crate) fn write(&self, path: &str, text: &str) {
            let path = self.root.join(path);
            fs::create_dir_all(path.parent().expect("parent")).expect("dir");
            fs::write(path, text).expect("write");
        }

        pub(crate) fn commit(&self, message: &str) -> String {
            self.git(&["add", "-A"]);
            self.git(&["commit", "-q", "--allow-empty", "-m", message]);
            self.git(&["rev-parse", "HEAD"]).trim().to_owned()
        }

        pub(crate) fn path(&self) -> &Path {
            &self.root
        }
    }

    impl Drop for TempRepo {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}
