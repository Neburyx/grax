use crate::manifest::Manifest;
use crate::oracle::{ComponentAccumulator, ComponentIdentity};
use crate::record::{encode_node_record, minimal_node_record};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BootstrapNode {
    pub node_id: u64,
    pub encoded_record: Vec<u8>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BootstrapSummary {
    pub model_version: String,
    pub node_count: u64,
    pub next_node_id: u64,
    pub next_edge_id: u64,
    pub edge_count: u64,
    pub initial_commit_sequence: u64,
    pub encoded_node_record: Vec<u8>,
    pub node_records: ComponentIdentity,
    pub node_table_bytes: u64,
    pub metadata_mutation_bytes: u64,
    pub total_bootstrap_mutation_bytes: u64,
    pub excluded_from_edge_run_denominators: bool,
}

#[derive(Clone, Debug)]
pub struct EndpointBootstrapStream {
    next: u64,
    end: u64,
    encoded_record: Vec<u8>,
}

impl EndpointBootstrapStream {
    pub fn new(manifest: &Manifest) -> Result<Self, String> {
        manifest.validate()?;
        Ok(Self {
            next: 0,
            end: manifest.node_count()?,
            encoded_record: encode_node_record(&minimal_node_record())?,
        })
    }
}

impl Iterator for EndpointBootstrapStream {
    type Item = BootstrapNode;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next == self.end {
            return None;
        }
        let node = BootstrapNode {
            node_id: self.next,
            encoded_record: self.encoded_record.clone(),
        };
        self.next += 1;
        Some(node)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.end - self.next;
        let bounded = usize::try_from(remaining).unwrap_or(usize::MAX);
        (bounded, Some(bounded))
    }
}

pub fn bootstrap_summary(manifest: &Manifest) -> Result<BootstrapSummary, String> {
    manifest.validate()?;
    let node_count = manifest.node_count()?;
    let encoded_node_record = encode_node_record(&minimal_node_record())?;
    let node_records = bootstrap_node_identity(node_count, &encoded_node_record)?;
    let record_width = u64::try_from(encoded_node_record.len())
        .map_err(|_| "bootstrap node record length does not fit u64".to_string())?;
    let node_table_bytes = node_count
        .checked_mul(
            8u64.checked_add(record_width)
                .ok_or_else(|| "bootstrap node width overflowed".to_string())?,
        )
        .ok_or_else(|| "bootstrap node-table bytes overflowed".to_string())?;
    let metadata_mutation_bytes = ("next_node_id".len() as u64 + 8)
        .checked_add("stat_node_count".len() as u64 + 8)
        .ok_or_else(|| "bootstrap metadata bytes overflowed".to_string())?;
    Ok(BootstrapSummary {
        model_version: "grax.phase0.endpoint-bootstrap.v1".to_string(),
        node_count,
        next_node_id: node_count,
        next_edge_id: 0,
        edge_count: 0,
        initial_commit_sequence: 0,
        encoded_node_record,
        node_records,
        node_table_bytes,
        metadata_mutation_bytes,
        total_bootstrap_mutation_bytes: node_table_bytes
            .checked_add(metadata_mutation_bytes)
            .ok_or_else(|| "total bootstrap bytes overflowed".to_string())?,
        excluded_from_edge_run_denominators: true,
    })
}

pub(crate) fn bootstrap_node_identity(
    node_count: u64,
    encoded_record: &[u8],
) -> Result<ComponentIdentity, String> {
    type Cache = BTreeMap<(u64, Vec<u8>), ComponentIdentity>;
    static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut cache = cache
        .lock()
        .map_err(|_| "bootstrap node-identity cache lock was poisoned".to_string())?;
    let key = (node_count, encoded_record.to_vec());
    if let Some(identity) = cache.get(&key) {
        return Ok(identity.clone());
    }
    let mut accumulator = ComponentAccumulator::default();
    for node_id in 0..node_count {
        accumulator.add(b"nodes", &node_id.to_be_bytes(), encoded_record, 1)?;
    }
    let identity = accumulator.finish();
    cache.insert(key, identity.clone());
    Ok(identity)
}
