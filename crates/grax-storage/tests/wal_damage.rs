//! A write-ahead log damaged inside its last commit is refused by the strict recovery mode, and
//! the same bytes restored recover every acknowledged commit. The store is built so that recovery
//! must replay the log: acknowledged rows exist only there.

use grax_core::{ErrorCode, LabelId, NodeId, PropKeyId, PropMap, Value};
use grax_storage::{Database, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::{fs, io};

const COMMITS: u64 = 3;

/// The engine's text for a log record it detects as damaged.
const CORRUPTION: &str = "Corruption: ";

struct Built {
    authority: TemporaryCleanupAuthority,
    path: PathBuf,
    log: PathBuf,
    /// The bytes the last commit appended to the log.
    last_commit: Range<u64>,
    /// The ids the commits returned, in commit order.
    nodes: Vec<NodeId>,
}

fn files_with(path: &Path, extension: &str) -> Vec<(String, u64)> {
    let mut found: Vec<_> = fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().extension().is_some_and(|e| e == extension))
        .map(|entry| {
            (
                entry.file_name().to_string_lossy().into_owned(),
                entry.metadata().unwrap().len(),
            )
        })
        .collect();
    found.sort();
    found
}

/// What commit `index` wrote: one label and one property that differ per commit.
fn contents(index: usize) -> (Vec<LabelId>, PropMap) {
    let props = PropMap::from([(PropKeyId(1), Value::Int(100 + index as i64))]);
    (vec![LabelId(1 + index as u32)], props)
}

/// A released store, never closed, whose commits are only in its log, with the byte range of
/// the last one. Every precondition is asserted, so a fixture that cannot show them fails.
fn build(label: &str) -> Built {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(label).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let path = owned.borrow().path().to_path_buf();
    let mut listings = vec![files_with(&path, "log")];
    let mut nodes = Vec::new();
    for index in 0..COMMITS as usize {
        let (labels, props) = contents(index);
        nodes.push(owned.handle().create_node(labels, props).unwrap());
        listings.push(files_with(&path, "log"));
    }
    let name = listings[0][0].0.clone();
    for listing in &listings {
        assert_eq!(listing.len(), 1, "one log file: {listing:?}");
        assert_eq!(listing[0].0, name, "the same log file throughout");
    }
    assert!(
        listings.windows(2).all(|pair| pair[1][0].1 > pair[0][0].1),
        "{listings:?}"
    );
    assert!(
        files_with(&path, "sst").is_empty(),
        "no table file while open"
    );
    drop(owned);
    assert!(
        files_with(&path, "sst").is_empty(),
        "releasing the handle flushed no table file"
    );
    let end = listings.len() - 1;
    Built {
        log: path.join(&name),
        last_commit: listings[end - 1][0].1..listings[end][0].1,
        authority,
        path,
        nodes,
    }
}

fn copy_dir(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

fn assert_recovered(db: &Database, nodes: &[NodeId]) {
    for (index, id) in nodes.iter().enumerate() {
        let node = db
            .node(*id)
            .unwrap()
            .expect("an acknowledged node is present");
        let (labels, props) = contents(index);
        // `Value` has no equality; its debug text is exact for these integer values.
        assert_eq!((node.id, node.labels), (*id, labels));
        assert_eq!(format!("{:?}", node.props), format!("{props:?}"));
    }
    assert_eq!(db.node_count().unwrap(), COMMITS);
    assert_eq!(db.commit_seq().unwrap(), COMMITS);
    db.verify_consistency_for_test().unwrap();
}

/// Damages the log of a fresh store, expects two refused opens, then restores the bytes.
fn refused_then_recovered(label: &str, damage: impl FnOnce(&Path, &Range<u64>)) {
    let built = build(label);
    let original = fs::read(&built.log).unwrap();

    let twin =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("wal-twin").unwrap());
    let twin = OwnedTemporaryDatabase::create(&twin, |path| {
        if let Err(error) = copy_dir(&built.path, path) {
            let _ = fs::remove_dir_all(path);
            return Err(StorageError::Io(error.to_string()));
        }
        Database::open(path)
    })
    .expect("the undamaged copy opens");
    assert_recovered(twin.handle(), &built.nodes);
    twin.close().unwrap();

    damage(&built.log, &built.last_commit);
    assert_ne!(
        fs::read(&built.log).unwrap(),
        original,
        "the damage changed the log"
    );
    for attempt in 1..=2 {
        match Database::open(&built.path).err() {
            Some(error @ StorageError::Corrupt(_)) => {
                assert_eq!(error.code(), ErrorCode::Corruption, "attempt {attempt}");
                assert!(
                    !error.to_string().contains(CORRUPTION),
                    "attempt {attempt}: engine text leaked: {error}"
                );
            }
            other => panic!("attempt {attempt}: expected a refused open, got {other:?}"),
        }
    }

    fs::write(&built.log, &original).unwrap();
    let owned = OwnedTemporaryDatabase::create(&built.authority, |path| Database::open(path))
        .expect("the restored log opens");
    assert_recovered(owned.handle(), &built.nodes);
    owned.close().unwrap();
}

fn middle(range: &Range<u64>) -> u64 {
    range.start + (range.end - range.start) / 2
}

#[test]
fn a_log_truncated_inside_its_last_commit_is_refused_and_the_restored_log_recovers_every_row() {
    refused_then_recovered("wal-truncated", |log, last| {
        fs::OpenOptions::new()
            .write(true)
            .open(log)
            .unwrap()
            .set_len(middle(last))
            .unwrap();
    });
}

#[test]
fn a_byte_flipped_inside_the_last_commit_is_refused_and_the_restored_log_recovers_every_row() {
    refused_then_recovered("wal-flipped", |log, last| {
        let mut bytes = fs::read(log).unwrap();
        bytes[middle(last) as usize] ^= 0xFF;
        fs::write(log, bytes).unwrap();
    });
}
