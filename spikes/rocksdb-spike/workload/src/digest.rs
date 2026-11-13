use crate::manifest::Manifest;
use sha2::{Digest, Sha256};

pub const FROZEN_MANIFEST_SHA256: &str =
    "8a81ddea5d2ae00e344cdd370c07c632a58f9c4a7c1ce23378231186b7dca032";

pub fn canonical_manifest_bytes(manifest: &Manifest) -> Result<Vec<u8>, String> {
    serde_json::to_vec(manifest).map_err(|error| format!("manifest serialization failed: {error}"))
}

pub fn manifest_digest(manifest: &Manifest) -> Result<String, String> {
    let digest = Sha256::digest(canonical_manifest_bytes(manifest)?);
    Ok(digest.iter().map(|byte| format!("{byte:02x}")).collect())
}

pub fn verify_manifest_digest(manifest: &Manifest) -> Result<(), String> {
    let observed = manifest_digest(manifest)?;
    if observed != FROZEN_MANIFEST_SHA256 {
        return Err(format!(
            "manifest digest drifted: expected {FROZEN_MANIFEST_SHA256}, observed {observed}"
        ));
    }
    Ok(())
}
