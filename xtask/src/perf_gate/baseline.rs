//! Sidecar ingress: the producer's named evidence file under the repository root.
//!
//! The producer writes `target/phase5-evidence/<name>.json`. An absent file is **missing evidence**,
//! never an empty bundle; a file that cannot be read as UTF-8 text, or does not decode, is reported as
//! such. Decoding is [`decode_bundle`] only; every later check is a separate pipeline stage.

use std::fmt;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use super::evidence::{decode_bundle, Observation};

/// The sidecar directory, relative to the repository root.
pub const SIDECAR_DIR: &str = "target/phase5-evidence";

/// The sidecar path for one baseline name (already validated as a plain component).
pub fn sidecar_path(root: &Path, name: &str) -> PathBuf {
    root.join(SIDECAR_DIR).join(format!("{name}.json"))
}

/// Why the sidecar could not be ingested.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngressError {
    Missing(PathBuf),
    Unreadable { path: PathBuf, why: String },
    Malformed { path: PathBuf, why: String },
}

impl fmt::Display for IngressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IngressError::Missing(path) => {
                write!(f, "missing evidence: no sidecar at {}", path.display())
            }
            IngressError::Unreadable { path, why } => {
                write!(f, "unreadable sidecar {}: {why}", path.display())
            }
            IngressError::Malformed { path, why } => {
                write!(f, "malformed sidecar {}: {why}", path.display())
            }
        }
    }
}

/// Read and decode the named sidecar.
pub fn load(root: &Path, name: &str) -> Result<Vec<Observation>, IngressError> {
    let path = sidecar_path(root, name);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Err(IngressError::Missing(path));
        }
        Err(error) => {
            return Err(IngressError::Unreadable {
                path,
                why: error.to_string(),
            });
        }
    };
    decode_bundle(&text).map_err(|error| IngressError::Malformed {
        path,
        why: error.to_string(),
    })
}

#[cfg(test)]
pub(crate) mod fixtures {
    //! Producer-shaped sidecar fixtures shared by the pipeline stages' tests.

    use serde_json::{json, Value};

    /// The producer test suite's complete metadata, at a given commit.
    pub(crate) fn metadata(commit_id: &str) -> Value {
        json!({
            "seed": 42,
            "dataset_node_count": 100,
            "dataset_edge_count": 200,
            "store_cache_bytes": 256_000_000_u64,
            "cache_state": "larger-than-cache",
            "indexes": ["Label0.prop0"],
            "service_config_fingerprint": 0xDEAD_BEEF_u64,
            "runtime_flavor": "CurrentThread",
            "batch_size": 10,
            "sample_count": 5,
            "concurrency": 1,
            "commit_id": commit_id,
            "platform": "aarch64-macos, 8 logical CPUs",
            "storage_medium": "nvme-ssd",
            "dedicated_host_acknowledged": true
        })
    }

    pub(crate) fn witness(commit_id: &str, subject: &str, kind: Value) -> Value {
        json!({
            "metadata": metadata(commit_id),
            "coordinate": "HardFloorWitness",
            "evidence": {"schema_version": 1, "subject": subject, "kind": kind}
        })
    }

    pub(crate) fn latency(p99: u64) -> Value {
        json!({"Latency": {"p99_nanos": p99, "samples_nanos": [p99]}})
    }

    /// A passing witness for every hard floor, plus one canonical record of each kind, all at
    /// `commit_id`.
    pub(crate) fn bundle(commit_id: &str) -> Value {
        json!([
            {
                "metadata": metadata(commit_id),
                "coordinate": {"ProtocolLayer": "wire"},
                "evidence": {"schema_version": 1, "subject": "ProtocolOverhead", "kind": latency(5)}
            },
            witness(commit_id, "Hf1IndexedPointLookup", latency(900_000)),
            witness(commit_id, "Hf2OneHopExpansion", latency(1_800_000)),
            witness(
                commit_id,
                "Hf3BatchedIngestThroughput",
                json!({"Throughput": {"items_completed": 60_000, "elapsed_nanos": 1_000_000_000_u64, "unit": "edges"}}),
            ),
            witness(commit_id, "Hf4ImmediateCommitLatency", latency(4_500_000)),
            witness(
                commit_id,
                "Hf5EngineRssCeiling",
                json!({"Memory": {"engine_owned_rss_bytes": 200_000_000_u64, "configured_ceiling_bytes": 512_000_000_u64}}),
            ),
            witness(
                commit_id,
                "Hf6LargerThanCache",
                json!({"LargerThanCache": {
                    "dataset_bytes": 2_000_000_000_u64,
                    "configured_cache_bytes": 256_000_000_u64,
                    "expected_checksum": 0xDEAD_BEEF_u64,
                    "observed_checksum": 0xDEAD_BEEF_u64,
                    "termination": "Completed",
                    "peak_memory_bytes": 300_000_000_u64
                }}),
            ),
            {
                "metadata": metadata(commit_id),
                "coordinate": {"ScalingPoint": {"configured_concurrency": 4, "offered_concurrency": 4}},
                "evidence": {"schema_version": 1, "subject": "ReadExecutorScaling",
                    "kind": {"Throughput": {"items_completed": 5, "elapsed_nanos": 10, "unit": "queries"}}}
            }
        ])
    }

    /// The decoded form of [`bundle`].
    pub(crate) fn observations(commit_id: &str) -> Vec<super::Observation> {
        super::decode_bundle(&bundle(commit_id).to_string()).expect("the fixture decodes")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A scratch repository root under the system temp directory, removed on drop.
    struct Root(PathBuf);

    impl Root {
        fn new(tag: &str) -> Self {
            let root = std::env::temp_dir().join(format!(
                "xtask-perf-gate-baseline-{tag}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(&root).expect("scratch root");
            Self(root)
        }

        fn write(&self, name: &str, bytes: &[u8]) {
            let path = sidecar_path(&self.0, name);
            std::fs::create_dir_all(path.parent().expect("parent")).expect("sidecar dir");
            std::fs::write(path, bytes).expect("write sidecar");
        }
    }

    impl Drop for Root {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn the_sidecar_path_is_under_target_phase5_evidence() {
        assert_eq!(
            sidecar_path(Path::new("/repo"), "p5"),
            Path::new("/repo/target/phase5-evidence/p5.json")
        );
    }

    #[test]
    fn an_absent_sidecar_is_missing_evidence_not_an_empty_bundle() {
        let root = Root::new("absent");
        assert_eq!(
            load(&root.0, "p5"),
            Err(IngressError::Missing(sidecar_path(&root.0, "p5")))
        );
        // The directory existing does not change that.
        std::fs::create_dir_all(root.0.join(SIDECAR_DIR)).expect("dir");
        let error = load(&root.0, "p5").expect_err("still missing");
        assert!(
            error.to_string().starts_with("missing evidence: "),
            "{error}"
        );
    }

    #[test]
    fn an_unreadable_sidecar_is_reported_as_unreadable() {
        let root = Root::new("unreadable");
        root.write("p5", &[0xff, 0xfe, 0x00]);
        assert!(matches!(
            load(&root.0, "p5"),
            Err(IngressError::Unreadable { .. })
        ));
        let dir_root = Root::new("directory");
        std::fs::create_dir_all(sidecar_path(&dir_root.0, "p5")).expect("a directory");
        assert!(matches!(
            load(&dir_root.0, "p5"),
            Err(IngressError::Unreadable { .. })
        ));
    }

    #[test]
    fn a_malformed_sidecar_is_reported_as_malformed() {
        let root = Root::new("malformed");
        for text in ["", "not json", "{}", "[{\"metadata\": {}}]"] {
            root.write("p5", text.as_bytes());
            let error = load(&root.0, "p5").expect_err(text);
            assert!(
                matches!(error, IngressError::Malformed { .. }),
                "{text:?}: {error:?}"
            );
            assert!(
                error.to_string().starts_with("malformed sidecar "),
                "{error}"
            );
        }
    }

    #[test]
    fn a_valid_sidecar_decodes_every_observation() {
        let root = Root::new("valid");
        root.write("p5", fixtures::bundle("abc").to_string().as_bytes());
        let bundle = load(&root.0, "p5").expect("decodes");
        assert_eq!(bundle, fixtures::observations("abc"));
        assert_eq!(bundle.len(), 8);
        root.write("p5", b"[]");
        assert_eq!(load(&root.0, "p5"), Ok(Vec::new()));
    }
}
