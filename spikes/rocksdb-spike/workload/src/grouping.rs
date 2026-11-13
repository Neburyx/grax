use crate::generator::EdgeInput;
use crate::manifest::{Manifest, Regime};
use crate::operations::{ingest_transaction, server_transaction, Transaction};

pub fn group_transactions(
    manifest: &Manifest,
    regime: Regime,
    setting: u64,
    edges: &[EdgeInput],
) -> Result<Vec<Transaction>, String> {
    manifest.validate()?;
    let approved = match regime {
        Regime::Server => &manifest.server_coalescing_caps,
        Regime::Ingest => &manifest.ingest_batch_sizes,
    };
    if !approved.contains(&setting) {
        return Err(format!(
            "grouping setting {setting} is not approved for {regime:?}"
        ));
    }
    let chunk_size = usize::try_from(setting)
        .map_err(|_| format!("grouping setting {setting} does not fit usize"))?;
    edges
        .chunks(chunk_size)
        .map(|chunk| match regime {
            Regime::Server => server_transaction(chunk),
            Regime::Ingest => ingest_transaction(chunk),
        })
        .collect()
}
