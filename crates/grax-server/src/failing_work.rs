//! The warnings that name the background work the index scheduler cannot do. Ids cannot be metric
//! labels, so this is where an operator learns which job or row it is.

use grax::{ErrorCode, FailureSubject, SchedulerFailures};

/// The stable name of an error code, as the wire spells it.
pub(crate) fn code_name(code: ErrorCode) -> String {
    match serde_json::to_value(grax_wire::WireErrorCode::from(code)) {
        Ok(serde_json::Value::String(name)) => name,
        _ => "INTERNAL_ERROR".to_owned(),
    }
}

/// The kind of a subject, from a closed set.
pub(crate) fn kind_name(subject: FailureSubject) -> &'static str {
    match subject {
        FailureSubject::Job(_) => "job",
        FailureSubject::CatalogRow(_) => "catalog_row",
        FailureSubject::JobRecordRow(_) => "job_record_row",
        FailureSubject::Generation { .. } => "generation",
        FailureSubject::Reclamation => "reclamation",
        FailureSubject::Discovery => "discovery",
        FailureSubject::Pruning => "pruning",
        _ => "other",
    }
}

/// Which one of its kind: an id, or what identifies a damaged row's key. Empty for work there is
/// only one of.
fn identity(subject: FailureSubject) -> String {
    match subject {
        FailureSubject::Job(job) => format!("job={}", job.get()),
        FailureSubject::CatalogRow(key) | FailureSubject::JobRecordRow(key) => format!(
            "key_prefix={:016x} key_len={} key_hash={:016x}",
            u64::from_be_bytes(key.prefix),
            key.len,
            key.hash
        ),
        FailureSubject::Generation { index, generation } => {
            format!("index={} generation={}", index.get(), generation.get())
        }
        _ => String::new(),
    }
}

/// What the last report held.
#[derive(Default)]
pub(crate) struct FailingWork {
    seen: Vec<(FailureSubject, ErrorCode)>,
}

impl FailingWork {
    /// Warns of each subject that was not in the last report, or is there with another code. A
    /// report holds a bounded number of subjects, and so does what is kept of it.
    pub(crate) fn note(&mut self, report: &SchedulerFailures) {
        for failure in &report.entries {
            if !self.seen.contains(&(failure.subject, failure.code)) {
                tracing::warn!(
                    kind = kind_name(failure.subject),
                    subject = %identity(failure.subject),
                    code = %code_name(failure.code),
                    "background work is failing"
                );
            }
        }
        self.seen.clear();
        self.seen
            .extend(report.entries.iter().map(|f| (f.subject, f.code)));
    }
}

#[cfg(test)]
mod tests;
