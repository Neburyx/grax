//! The per-profile artifact as found on disk, read once. Only a missing file is MISSING; a file
//! that cannot be read or decoded is a FAIL, never mistaken for an absent run.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use super::artifact::{self, Artifact};
use crate::coverage::profile::ProfileId;

/// `<root>/target/xtask-coverage/<profile>/artifact.json`, beside the profile's byproduct export.
pub fn artifact_path(root: &Path, id: ProfileId) -> PathBuf {
    root.join("target")
        .join("xtask-coverage")
        .join(id.name())
        .join("artifact.json")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Snapshot {
    Missing,
    Unreadable(String),
    Malformed(String),
    Loaded(Box<Artifact>),
}

impl Snapshot {
    pub fn load(path: &Path) -> Self {
        match fs::read_to_string(path) {
            Err(error) if error.kind() == ErrorKind::NotFound => Self::Missing,
            Err(error) => Self::Unreadable(format!("cannot read {}: {error}", path.display())),
            Ok(text) => match artifact::decode(&text) {
                Ok(artifact) => Self::Loaded(Box::new(artifact)),
                Err(error) => Self::Malformed(error.to_string()),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_distinguishes_missing_unreadable_and_malformed() {
        let root = std::env::temp_dir().join(format!("xtask-snap-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let path = artifact_path(&root, ProfileId::A6);
        assert_eq!(path, root.join("target/xtask-coverage/a6/artifact.json"));
        assert_eq!(Snapshot::load(&path), Snapshot::Missing);
        fs::create_dir_all(&path).expect("a directory where the file belongs");
        assert!(matches!(Snapshot::load(&path), Snapshot::Unreadable(_)));
        fs::remove_dir(&path).expect("remove");
        fs::write(&path, b"{\"schema_version\": 1}").expect("write");
        assert!(
            matches!(Snapshot::load(&path), Snapshot::Malformed(why) if why.contains("missing field"))
        );
        let _ = fs::remove_dir_all(&root);
    }
}
