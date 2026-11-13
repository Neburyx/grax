use crate::manifest::{Manifest, FIXED_SEED};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::ops::Range;

const UNIFORM_DESTINATION_DOMAIN: u64 = 0xE0;
const SQUARED_DESTINATION_DOMAIN: u64 = 0xF0;
const RELTYPE_DOMAIN: u64 = 0x71;
const PROPERTY_DOMAIN: u64 = 0x77;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct EdgeInput {
    pub edge_id: u64,
    pub src: u64,
    pub dst: u64,
    pub reltype: u32,
    pub property_seed: u64,
    pub self_loop: bool,
}

#[derive(Clone, Debug)]
pub struct EdgeStream {
    seed: u64,
    baseline_edges: u64,
    growth_edges: u64,
    total_edges: u64,
    node_count: u64,
    reltype_cardinality: u32,
    self_loop_denominator: u64,
}

impl EdgeStream {
    pub fn new(manifest: &Manifest, growth_edges: u64) -> Result<Self, String> {
        manifest.validate()?;
        let total_edges = manifest.total_edges(growth_edges)?;
        let node_count = manifest.node_count()?;
        if node_count < 2 {
            return Err("baseline graph requires at least two nodes".to_string());
        }
        Ok(Self {
            seed: manifest.seed_u64()?,
            baseline_edges: manifest.baseline_edges,
            growth_edges,
            total_edges,
            node_count,
            reltype_cardinality: manifest.reltype_cardinality,
            self_loop_denominator: manifest.self_loop_rate.denominator,
        })
    }

    pub fn len(&self) -> u64 {
        self.total_edges
    }

    pub fn is_empty(&self) -> bool {
        self.total_edges == 0
    }

    pub fn baseline_range(&self) -> Range<u64> {
        0..self.baseline_edges
    }

    pub fn growth_range(&self) -> Range<u64> {
        self.baseline_edges..self.total_edges
    }

    pub fn growth_edges(&self) -> u64 {
        self.growth_edges
    }

    pub fn node_count(&self) -> u64 {
        self.node_count
    }

    pub fn expected_self_loops(&self) -> u64 {
        self.total_edges / self.self_loop_denominator
    }

    pub fn edge(&self, global_ordinal: u64) -> Result<EdgeInput, String> {
        if global_ordinal >= self.total_edges {
            return Err(format!(
                "edge ordinal {global_ordinal} is outside composed stream length {}",
                self.total_edges
            ));
        }
        let src = global_ordinal % self.node_count;
        let self_loop = (global_ordinal + 1) % self.self_loop_denominator == 0;
        let domain = if global_ordinal % 4 == 3 {
            SQUARED_DESTINATION_DOMAIN
        } else {
            UNIFORM_DESTINATION_DOMAIN
        };
        let raw = if domain == SQUARED_DESTINATION_DOMAIN {
            squared_destination(hash(self.seed, domain, global_ordinal), self.node_count)
        } else {
            hash(self.seed, domain, global_ordinal) % self.node_count
        };
        let dst = if self_loop {
            src
        } else if raw == src {
            (raw + 1) % self.node_count
        } else {
            raw
        };
        Ok(EdgeInput {
            edge_id: global_ordinal,
            src,
            dst,
            reltype: (hash(self.seed, RELTYPE_DOMAIN, global_ordinal)
                % u64::from(self.reltype_cardinality)) as u32,
            property_seed: hash(self.seed, PROPERTY_DOMAIN, global_ordinal),
            self_loop,
        })
    }

    pub fn iter(&self) -> EdgeIter<'_> {
        EdgeIter {
            stream: self,
            next: 0,
        }
    }
}

pub struct EdgeIter<'a> {
    stream: &'a EdgeStream,
    next: u64,
}

impl Iterator for EdgeIter<'_> {
    type Item = EdgeInput;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next == self.stream.len() {
            return None;
        }
        let edge = self
            .stream
            .edge(self.next)
            .expect("iterator ordinal is bounded by the stream length");
        self.next += 1;
        Some(edge)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.stream.len() - self.next;
        let bounded = usize::try_from(remaining).unwrap_or(usize::MAX);
        (bounded, Some(bounded))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GraphFingerprint {
    pub growth_edges: u64,
    pub total_edges: u64,
    pub stream_sha256: String,
    pub observed_self_loops: u64,
    pub reltype_counts: [u64; 8],
    pub low_quarter_destinations: u64,
}

pub fn graph_fingerprints(manifest: &Manifest) -> Result<Vec<GraphFingerprint>, String> {
    manifest.validate()?;
    let &maximum_growth = manifest
        .growth_edge_sweep
        .last()
        .ok_or_else(|| "growth sweep is empty".to_string())?;
    let stream = EdgeStream::new(manifest, maximum_growth)?;
    let checkpoints: Vec<_> = manifest
        .growth_edge_sweep
        .iter()
        .map(|&growth| manifest.total_edges(growth).map(|total| (growth, total)))
        .collect::<Result<_, _>>()?;
    let mut hasher = Sha256::new();
    let mut loops = 0;
    let mut reltypes = [0u64; 8];
    let mut low_quarter = 0;
    let mut result = Vec::with_capacity(checkpoints.len());
    let mut checkpoint_index = 0;

    for edge in stream.iter() {
        hash_edge(&mut hasher, edge);
        loops += u64::from(edge.self_loop);
        reltypes[edge.reltype as usize] += 1;
        low_quarter += u64::from(edge.dst < stream.node_count() / 4);
        let observed_total = edge.edge_id + 1;
        if checkpoint_index < checkpoints.len() && observed_total == checkpoints[checkpoint_index].1
        {
            let (growth_edges, total_edges) = checkpoints[checkpoint_index];
            result.push(GraphFingerprint {
                growth_edges,
                total_edges,
                stream_sha256: hex(hasher.clone().finalize().as_slice()),
                observed_self_loops: loops,
                reltype_counts: reltypes,
                low_quarter_destinations: low_quarter,
            });
            checkpoint_index += 1;
        }
    }
    if result.len() != checkpoints.len() {
        return Err("not every composed graph checkpoint was observed".to_string());
    }
    Ok(result)
}

pub(crate) fn verify_graph_fingerprints(
    manifest: &Manifest,
) -> Result<Vec<GraphFingerprint>, String> {
    let observed = graph_fingerprints(manifest)?;
    if observed != frozen_graph_fingerprints() {
        return Err(format!(
            "graph stream fingerprint drifted: observed {observed:#?}"
        ));
    }
    for fingerprint in &observed {
        if fingerprint.observed_self_loops != fingerprint.total_edges / 1_000 {
            return Err(format!(
                "observed self-loop count drifted at {} total edges",
                fingerprint.total_edges
            ));
        }
        if fingerprint.reltype_counts.iter().sum::<u64>() != fingerprint.total_edges {
            return Err(format!(
                "reltype census does not cover {} total edges",
                fingerprint.total_edges
            ));
        }
        if fingerprint.low_quarter_destinations <= fingerprint.total_edges / 4 {
            return Err(format!(
                "heavy-tail destination census is not skewed at {} total edges",
                fingerprint.total_edges
            ));
        }
    }
    Ok(observed)
}

fn frozen_graph_fingerprints() -> Vec<GraphFingerprint> {
    vec![
        GraphFingerprint {
            growth_edges: 0,
            total_edges: 5_000_000,
            stream_sha256: "6a0680065430c7ae29a81c8355741d73732dc7e2c15fbef0fb26d19038e18ecc"
                .to_string(),
            observed_self_loops: 5_000,
            reltype_counts: [
                624_602, 625_269, 624_408, 624_942, 624_925, 624_977, 626_137, 624_740,
            ],
            low_quarter_destinations: 1_561_136,
        },
        GraphFingerprint {
            growth_edges: 1_000_000,
            total_edges: 6_000_000,
            stream_sha256: "b182879f1ce2538524708972f69ea5e68c8a06051b6bea7fe53b6bf03e6a817b"
                .to_string(),
            observed_self_loops: 6_000,
            reltype_counts: [
                749_937, 750_581, 749_720, 749_937, 749_441, 749_513, 750_836, 750_035,
            ],
            low_quarter_destinations: 1_873_436,
        },
        GraphFingerprint {
            growth_edges: 5_000_000,
            total_edges: 10_000_000,
            stream_sha256: "d762765711d915b3c66bdee399816af547f7e219cf73414f8eeb849f251fc9d2"
                .to_string(),
            observed_self_loops: 10_000,
            reltype_counts: [
                1_250_839, 1_250_606, 1_249_761, 1_249_931, 1_248_523, 1_249_236, 1_251_590,
                1_249_514,
            ],
            low_quarter_destinations: 3_122_035,
        },
        GraphFingerprint {
            growth_edges: 10_000_000,
            total_edges: 15_000_000,
            stream_sha256: "d37d31c88fb874be7b4c73eb012ae7226f2ed57711fb2117fa49e81e326c12a1"
                .to_string(),
            observed_self_loops: 15_000,
            reltype_counts: [
                1_876_317, 1_875_646, 1_874_287, 1_874_051, 1_873_762, 1_874_577, 1_876_244,
                1_875_116,
            ],
            low_quarter_destinations: 4_683_524,
        },
    ]
}

fn hash_edge(hasher: &mut Sha256, edge: EdgeInput) {
    hasher.update(edge.edge_id.to_be_bytes());
    hasher.update(edge.src.to_be_bytes());
    hasher.update(edge.dst.to_be_bytes());
    hasher.update(edge.reltype.to_be_bytes());
    hasher.update(edge.property_seed.to_be_bytes());
    hasher.update([u8::from(edge.self_loop)]);
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn squared_destination(random: u64, node_count: u64) -> u64 {
    let uniform = u128::from(random) * u128::from(node_count);
    let first = uniform >> 64;
    let squared = first * first / u128::from(node_count);
    u64::try_from(squared)
        .unwrap_or(node_count - 1)
        .min(node_count - 1)
}

fn hash(seed: u64, domain: u64, value: u64) -> u64 {
    let mut z = seed
        .wrapping_add(domain.wrapping_mul(0x9E37_79B9_7F4A_7C15))
        .wrapping_add(value.wrapping_mul(0xBF58_476D_1CE4_E5B9));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

const _: () = assert!(FIXED_SEED == 0xC0FF_EE00_1234_5678);
