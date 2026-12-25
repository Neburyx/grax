use std::io::Write;
use std::sync::{Arc, Mutex};

use grax::{ErrorCode, FailureSubject, RowKey, SchedulerFailure, SchedulerFailures};
use grax_storage::{Generation, IndexId, IndexJobId};

use super::{code_name, kind_name, FailingWork};

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The lines `note` writes for a report of `entries`.
fn noted(failing: &mut FailingWork, entries: &[(FailureSubject, ErrorCode)]) -> Vec<String> {
    let report = SchedulerFailures {
        entries: entries
            .iter()
            .map(|&(subject, code)| SchedulerFailure {
                subject,
                code,
                consecutive: 1,
            })
            .collect(),
        truncated: false,
        ended_by: None,
    };
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || failing.note(&report));
    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    text.lines().map(str::to_owned).collect()
}

fn job(id: u32) -> FailureSubject {
    FailureSubject::Job(IndexJobId(id))
}

#[test]
fn a_code_is_named_as_the_wire_names_it() {
    for code in [
        ErrorCode::Busy,
        ErrorCode::IoError,
        ErrorCode::WriteTooLarge,
        ErrorCode::DdlRequiresAutoCommit,
        ErrorCode::IndexEncodingError,
        ErrorCode::StorageUnavailable,
    ] {
        let wire = serde_json::to_value(grax_wire::WireErrorCode::from(code)).unwrap();
        assert_eq!(wire.as_str(), Some(code_name(code).as_str()));
    }
}

#[test]
fn a_line_names_each_kind_of_subject() {
    let key = RowKey {
        prefix: [0, 0, 0, 1, 0, 0, 0, 2],
        len: 9,
        hash: 0xab,
    };
    let row = "key_prefix=0000000100000002 key_len=9 key_hash=00000000000000ab";
    let generation = FailureSubject::Generation {
        index: IndexId(3),
        generation: Generation(4),
    };
    let cases = [
        (job(7), "job", "job=7"),
        (FailureSubject::CatalogRow(key), "catalog_row", row),
        (FailureSubject::JobRecordRow(key), "job_record_row", row),
        (generation, "generation", "index=3 generation=4"),
        (FailureSubject::Reclamation, "reclamation", ""),
        (FailureSubject::Discovery, "discovery", ""),
        (FailureSubject::Pruning, "pruning", ""),
    ];
    for (subject, kind, identity) in cases {
        assert_eq!(kind_name(subject), kind);
        let lines = noted(
            &mut FailingWork::default(),
            &[(subject, ErrorCode::WriteTooLarge)],
        );
        assert_eq!(lines.len(), 1, "{lines:?}");
        let wanted = format!(
            "background work is failing kind=\"{kind}\" subject={identity} code=WRITE_TOO_LARGE"
        );
        assert!(lines[0].contains("WARN"), "{lines:?}");
        assert!(lines[0].ends_with(&wanted), "{lines:?}");
    }
}

#[test]
fn a_subject_is_named_once_until_its_code_changes_or_it_recovers() {
    let failing = &mut FailingWork::default();
    let first = (job(1), ErrorCode::WriteTooLarge);
    let second = (job(2), ErrorCode::Corruption);
    assert_eq!(noted(failing, &[first]).len(), 1);
    assert!(noted(failing, &[first]).is_empty());
    let lines = noted(failing, &[first, second]);
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains("job=2"), "{lines:?}");

    let changed = (job(1), ErrorCode::IoError);
    let lines = noted(failing, &[changed, second]);
    assert_eq!(lines.len(), 1);
    assert!(lines[0].ends_with("code=IO_ERROR"), "{lines:?}");

    assert!(noted(failing, &[second]).is_empty());
    assert_eq!(noted(failing, &[changed, second]).len(), 1);
}
