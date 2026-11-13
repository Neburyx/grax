use crate::schema::{production_schema, validate_schema, TableSpec};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const FIXED_SEED: u64 = 0xC0FF_EE00_1234_5678;
pub const FIXED_SEED_HEX: &str = "0xC0FF_EE00_1234_5678";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Rational {
    pub numerator: u64,
    pub denominator: u64,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Regime {
    Server,
    Ingest,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncArm {
    pub sync: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PayloadArm {
    pub name: String,
    pub properties: Vec<String>,
    pub property_ids: Vec<u32>,
    pub value_model: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    pub manifest_format: String,
    pub generator_version: String,
    pub operation_model_version: String,
    pub payload_value_model_version: String,
    pub tuple_codec_version: String,
    pub record_codec_version: String,
    pub oracle_model_version: String,
    pub matrix_model_version: String,
    pub bootstrap_model_version: String,
    pub full_matrix_oracle_sha256: String,
    pub schema_version: u32,
    pub seed: String,
    pub baseline_edges: u64,
    pub growth_edge_sweep: Vec<u64>,
    pub mean_degree: Rational,
    pub endpoint_distribution: String,
    pub reltype_cardinality: u32,
    pub self_loop_rate: Rational,
    pub payloads: Vec<PayloadArm>,
    pub regimes: Vec<Regime>,
    pub sync_arms: Vec<SyncArm>,
    pub ingest_batch_sizes: Vec<u64>,
    pub server_coalescing_caps: Vec<u64>,
    pub schema: Vec<TableSpec>,
}

impl Manifest {
    pub fn frozen() -> Self {
        Self {
            manifest_format: "grax.phase0.workload-manifest.v1".to_string(),
            generator_version: "grax.phase0.imdb-heavy-tail.v1".to_string(),
            operation_model_version: "grax.phase0.edge-write-operations.v1".to_string(),
            payload_value_model_version: "grax.phase0.edge-payload-values.v1".to_string(),
            tuple_codec_version: "grax.tables.schema-v2.tuple-codecs.v1".to_string(),
            record_codec_version: "grax.postcard.edge-record.v1".to_string(),
            oracle_model_version: "grax.phase0.logical-state-oracle.v1".to_string(),
            matrix_model_version: "grax.phase0.execution-matrix.v1".to_string(),
            bootstrap_model_version: "grax.phase0.endpoint-bootstrap.v1".to_string(),
            full_matrix_oracle_sha256:
                "325a5db5659172697d8d9df57adcb110ac3df130229a0f01ca9ddea73622a076"
                    .to_string(),
            schema_version: 2,
            seed: FIXED_SEED_HEX.to_string(),
            baseline_edges: 5_000_000,
            growth_edge_sweep: vec![0, 1_000_000, 5_000_000, 10_000_000],
            mean_degree: Rational {
                numerator: 307,
                denominator: 100,
            },
            endpoint_distribution: "uniform-source/mixed-uniform-squared-destination".to_string(),
            reltype_cardinality: 8,
            self_loop_rate: Rational {
                numerator: 1,
                denominator: 1_000,
            },
            payloads: vec![
                PayloadArm {
                    name: "imdb_three_property".to_string(),
                    properties: ["category", "ordering", "characters"]
                        .map(str::to_string)
                        .to_vec(),
                    property_ids: vec![0, 1, 2],
                    value_model: "imdb-shaped synthetic: hash-derived category string, ordering integer 0..=9, and single-element characters JSON string"
                        .to_string(),
                },
                PayloadArm {
                    name: "graxbench_one_property".to_string(),
                    properties: ["weight"].map(str::to_string).to_vec(),
                    property_ids: vec![0],
                    value_model: "graxbench-shaped synthetic: hash-derived integer weight 1..=100"
                        .to_string(),
                },
            ],
            regimes: vec![Regime::Server, Regime::Ingest],
            sync_arms: vec![SyncArm { sync: true }, SyncArm { sync: false }],
            ingest_batch_sizes: vec![1, 10, 100, 1_000, 10_000],
            server_coalescing_caps: vec![1, 8, 32],
            schema: production_schema(),
        }
    }

    pub fn seed_u64(&self) -> Result<u64, String> {
        if self.seed != FIXED_SEED_HEX {
            return Err(format!("unexpected fixed seed {}", self.seed));
        }
        Ok(FIXED_SEED)
    }

    pub fn total_edges(&self, growth_edges: u64) -> Result<u64, String> {
        if !self.growth_edge_sweep.contains(&growth_edges) {
            return Err(format!(
                "growth edge count {growth_edges} is outside the frozen sweep"
            ));
        }
        self.baseline_edges
            .checked_add(growth_edges)
            .ok_or_else(|| "composed edge count overflowed".to_string())
    }

    pub fn node_count(&self) -> Result<u64, String> {
        self.baseline_edges
            .checked_mul(self.mean_degree.denominator)
            .and_then(|value| value.checked_add(self.mean_degree.numerator - 1))
            .ok_or_else(|| "node-count calculation overflowed".to_string())
            .map(|value| value / self.mean_degree.numerator)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.manifest_format != "grax.phase0.workload-manifest.v1"
            || self.generator_version != "grax.phase0.imdb-heavy-tail.v1"
            || self.operation_model_version != "grax.phase0.edge-write-operations.v1"
            || self.payload_value_model_version != "grax.phase0.edge-payload-values.v1"
            || self.tuple_codec_version != "grax.tables.schema-v2.tuple-codecs.v1"
            || self.record_codec_version != "grax.postcard.edge-record.v1"
            || self.oracle_model_version != "grax.phase0.logical-state-oracle.v1"
            || self.matrix_model_version != "grax.phase0.execution-matrix.v1"
            || self.bootstrap_model_version != "grax.phase0.endpoint-bootstrap.v1"
            || self.full_matrix_oracle_sha256
                != "325a5db5659172697d8d9df57adcb110ac3df130229a0f01ca9ddea73622a076"
            || self.schema_version != 2
        {
            return Err("unsupported manifest, generator, schema, or codec version".to_string());
        }
        self.seed_u64()?;
        require_eq("baseline edge count", self.baseline_edges, 5_000_000)?;
        require_eq(
            "growth edge sweep",
            self.growth_edge_sweep.as_slice(),
            &[0, 1_000_000, 5_000_000, 10_000_000],
        )?;
        require_eq(
            "mean degree",
            &self.mean_degree,
            &Rational {
                numerator: 307,
                denominator: 100,
            },
        )?;
        require_eq(
            "endpoint distribution",
            self.endpoint_distribution.as_str(),
            "uniform-source/mixed-uniform-squared-destination",
        )?;
        require_eq("reltype cardinality", self.reltype_cardinality, 8)?;
        require_eq(
            "self-loop rate",
            &self.self_loop_rate,
            &Rational {
                numerator: 1,
                denominator: 1_000,
            },
        )?;
        require_eq("payload arm count", self.payloads.len(), 2)?;
        require_eq(
            "IMDB payload",
            &self.payloads[0],
            &PayloadArm {
                name: "imdb_three_property".to_string(),
                properties: ["category", "ordering", "characters"]
                    .map(str::to_string)
                    .to_vec(),
                property_ids: vec![0, 1, 2],
                value_model: "imdb-shaped synthetic: hash-derived category string, ordering integer 0..=9, and single-element characters JSON string"
                    .to_string(),
            },
        )?;
        require_eq(
            "graxbench payload",
            &self.payloads[1],
            &PayloadArm {
                name: "graxbench_one_property".to_string(),
                properties: ["weight"].map(str::to_string).to_vec(),
                property_ids: vec![0],
                value_model: "graxbench-shaped synthetic: hash-derived integer weight 1..=100"
                    .to_string(),
            },
        )?;
        require_eq(
            "regimes",
            self.regimes.as_slice(),
            &[Regime::Server, Regime::Ingest],
        )?;
        require_eq(
            "sync arms",
            self.sync_arms.as_slice(),
            &[SyncArm { sync: true }, SyncArm { sync: false }],
        )?;
        require_eq(
            "ingest batch sizes",
            self.ingest_batch_sizes.as_slice(),
            &[1, 10, 100, 1_000, 10_000],
        )?;
        require_eq(
            "server coalescing caps",
            self.server_coalescing_caps.as_slice(),
            &[1, 8, 32],
        )?;
        validate_schema(&self.schema)?;

        let payload_names: BTreeSet<_> = self.payloads.iter().map(|p| p.name.as_str()).collect();
        if payload_names.len() != self.payloads.len() {
            return Err("payload arm names are not unique".to_string());
        }
        Ok(())
    }
}

fn require_eq<T: PartialEq + std::fmt::Debug>(
    field: &str,
    actual: T,
    expected: T,
) -> Result<(), String> {
    if actual != expected {
        return Err(format!(
            "{field} drifted: expected {expected:?}, observed {actual:?}"
        ));
    }
    Ok(())
}
