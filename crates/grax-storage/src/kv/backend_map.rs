//! Compiled witnesses for the obligation map in `BACKEND_ADDITION.md`, for the active backend.
//!
//! Naming a type in the document proves neither that it implements a trait nor that a `Selected*`
//! alias is that type, so each recorded binding is also a bound the compiler must prove. The pair
//! recorded for a row is spelled from the same tokens as its proof, and the pairs must equal the
//! document's column for the active backend. The other backend's column is checked at source level
//! by `xtask feature-policy`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::{
    batch::{MutationBatch, SelectedMutationBatch},
    family::CfId,
    lifecycle::{DatabaseLifecycle, SelectedDatabaseLifecycle},
    owner::{
        DatabaseOwner, InitializationSession, SelectedDatabaseOwner, SelectedInitializationSession,
        SelectedSnapshot,
    },
    point::{PointRead, ValueGuard},
    traversal::{
        BorrowingCursor, BorrowingTraversal, OwnedTraversal, SnapshotDiagnostics,
        SnapshotTraversal, TraversalBounds,
    },
    write::{SelectedWriteSession, WriteSession},
    SelectedLocalRead, SelectedLocalTraversal, SelectedOwnedTraversal,
};
use crate::db::SnapshotPin;
use crate::StorageError;

/// An obligation and the type names recorded as implementing or realizing it.
type Binding = (String, Vec<String>);

const DOCUMENT: &str = include_str!("BACKEND_ADDITION.md");

/// `A: Is<B>` holds only when `A` and `B` are the same type.
trait Is<T> {}
impl<T> Is<T> for T {}

/// Asserts at compile time that `$ty` does not satisfy `$bound`.
macro_rules! assert_not_impl {
    ($ty:ty: $bound:path) => {{
        trait AmbiguousIfImpl<A> {
            fn witness() {}
        }
        impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
        impl<T: ?Sized + $bound> AmbiguousIfImpl<u8> for T {}
        let _ = <$ty as AmbiguousIfImpl<_>>::witness;
    }};
}

/// Proves every listed type implements the trait and records the pairs.
macro_rules! implements {
    ($trait:ident: $($ty:ty),+ $(,)?) => {{
        fn witness() where $($ty: $trait),+ {}
        witness();
        binding(stringify!($trait), [$(stringify!($ty)),+])
    }};
}

/// Proves the alias is the listed type and records the pair.
macro_rules! alias_is {
    ($alias:ident $(<$($arg:tt),*>)? = $ty:ty) => {{
        fn same<A: Is<B>, B>() {}
        same::<$alias $(<$($arg),*>)?, $ty>();
        binding(stringify!($alias), [stringify!($ty)])
    }};
}

fn binding<const N: usize>(obligation: &str, types: [&str; N]) -> Binding {
    (
        normalize(obligation),
        types.iter().map(|name| normalize(name)).collect(),
    )
}

/// A name without spaces, backticks or generic arguments.
fn normalize(name: &str) -> String {
    let bare: String = name
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '`')
        .collect();
    match bare.find('<') {
        Some(at) => bare[..at].to_owned(),
        None => bare,
    }
}

#[cfg(feature = "backend-redb")]
mod active {
    use super::*;
    use crate::kv::redb::{
        RedbBorrowingTraversal, RedbDatabaseLifecycle, RedbDatabaseOwner,
        RedbInitializationSession, RedbLocalRead, RedbLocalTraversal, RedbLocalTraversalOwner,
        RedbMutationBatch, RedbSnapshot, RedbTraversal, RedbValueGuard, RedbWriteSession,
        RedbWriteValueGuard,
    };

    pub(super) const COLUMN: usize = 2;

    pub(super) fn trait_rows() -> Vec<Binding> {
        vec![
            implements!(DatabaseLifecycle: RedbDatabaseLifecycle),
            implements!(DatabaseOwner: RedbDatabaseOwner),
            implements!(InitializationSession: RedbInitializationSession),
            implements!(WriteSession: RedbWriteSession<'static>),
            implements!(
                PointRead: RedbWriteSession<'static>,
                RedbLocalRead<'static>,
                redb::WriteTransaction,
                RedbMutationBatch<'static>,
                RedbSnapshot<()>
            ),
            implements!(ValueGuard: RedbWriteValueGuard, RedbValueGuard),
            implements!(MutationBatch: RedbMutationBatch<'static>),
            implements!(
                BorrowingTraversal: RedbLocalTraversalOwner<'static>,
                RedbMutationBatch<'static>
            ),
            implements!(BorrowingCursor: RedbBorrowingTraversal<'static>),
            implements!(SnapshotTraversal: RedbSnapshot<()>),
            implements!(OwnedTraversal: RedbTraversal<()>),
            implements!(SnapshotDiagnostics: RedbSnapshot<()>),
        ]
    }

    pub(super) fn alias_rows() -> Vec<Binding> {
        vec![
            alias_is!(SelectedDatabaseLifecycle = RedbDatabaseLifecycle),
            alias_is!(SelectedDatabaseOwner = RedbDatabaseOwner),
            alias_is!(SelectedInitializationSession = RedbInitializationSession),
            alias_is!(SelectedSnapshot<()> = RedbSnapshot<()>),
            alias_is!(SelectedWriteSession<'static> = RedbWriteSession<'static>),
            alias_is!(SelectedMutationBatch<'static> = RedbMutationBatch<'static>),
            alias_is!(SelectedLocalRead<'static> = RedbLocalRead<'static>),
            alias_is!(SelectedLocalTraversal<'static> = RedbLocalTraversal<'static>),
            alias_is!(SelectedOwnedTraversal = RedbTraversal<Arc<SnapshotPin>>),
        ]
    }
}

#[cfg(all(feature = "backend-rocksdb", not(feature = "backend-redb")))]
mod active {
    use super::*;
    use crate::kv::rocks_impl::{
        RocksBorrowingTraversal, RocksDatabaseLifecycle, RocksDatabaseOwner,
        RocksInitializationSession, RocksLocalRead, RocksMutationBatch, RocksSnapshot,
        RocksTraversal, RocksValueGuard, RocksWriteSession,
    };

    pub(super) const COLUMN: usize = 3;

    pub(super) fn trait_rows() -> Vec<Binding> {
        vec![
            implements!(DatabaseLifecycle: RocksDatabaseLifecycle),
            implements!(DatabaseOwner: RocksDatabaseOwner),
            implements!(InitializationSession: RocksInitializationSession<'static>),
            implements!(WriteSession: RocksWriteSession<'static>),
            implements!(
                PointRead: RocksWriteSession<'static>,
                RocksLocalRead<'static>,
                RocksMutationBatch<'static>,
                RocksSnapshot<()>
            ),
            implements!(ValueGuard: RocksValueGuard),
            implements!(MutationBatch: RocksMutationBatch<'static>),
            implements!(BorrowingTraversal: RocksMutationBatch<'static>),
            implements!(BorrowingCursor: RocksBorrowingTraversal<'static>),
            implements!(SnapshotTraversal: RocksSnapshot<()>),
            implements!(OwnedTraversal: RocksTraversal<()>),
            implements!(SnapshotDiagnostics: RocksSnapshot<()>),
        ]
    }

    pub(super) fn alias_rows() -> Vec<Binding> {
        vec![
            alias_is!(SelectedDatabaseLifecycle = RocksDatabaseLifecycle),
            alias_is!(SelectedDatabaseOwner = RocksDatabaseOwner),
            alias_is!(SelectedInitializationSession<'static> = RocksInitializationSession<'static>),
            alias_is!(SelectedSnapshot<()> = RocksSnapshot<()>),
            alias_is!(SelectedWriteSession<'static> = RocksWriteSession<'static>),
            alias_is!(SelectedMutationBatch<'static> = RocksMutationBatch<'static>),
            alias_is!(SelectedLocalRead<'static> = RocksLocalRead<'static>),
            alias_is!(SelectedLocalTraversal<'static> = RocksBorrowingTraversal<'static>),
            alias_is!(SelectedOwnedTraversal = RocksTraversal<Arc<SnapshotPin>>),
        ]
    }
}

/// The inherent methods ordinary code calls on the selected types, called here exactly as it
/// calls them, so a backend that stops providing one, or changes its shape, stops compiling.
fn initialization(owner: &SelectedDatabaseOwner) -> Result<(), StorageError> {
    SelectedInitializationSession::begin(owner)?.commit()
}

fn snapshot_hand_off(
    snapshot: SelectedSnapshot<()>,
    pin: Arc<SnapshotPin>,
) -> Result<SelectedSnapshot<Arc<SnapshotPin>>, StorageError> {
    snapshot.validate_family(CfId::Nodes)?;
    Ok(SelectedSnapshot::new(snapshot.into_txn(), pin))
}

fn local_cursor(read: &SelectedLocalRead<'_>) -> Result<Option<u64>, StorageError> {
    let mut cursor: SelectedLocalTraversal<'_> =
        read.borrowing_traversal(CfId::Nodes, TraversalBounds::UNBOUNDED)?;
    cursor.next_decoded(|entry| Ok(entry.key().len() as u64))
}

/// One row per inherent method, bound to the type its alias names.
fn inherent_rows(aliases: &[Binding]) -> Vec<Binding> {
    let _ = (initialization, snapshot_hand_off, local_cursor);
    let bound_to = |alias: &str| {
        aliases
            .iter()
            .find(|(name, _)| name == alias)
            .unwrap_or_else(|| panic!("no alias witness for {alias}"))
            .1
            .clone()
    };
    [
        ("SelectedInitializationSession", "begin"),
        ("SelectedSnapshot", "validate_family"),
        ("SelectedSnapshot", "into_txn"),
        ("SelectedSnapshot", "new"),
        ("SelectedLocalRead", "borrowing_traversal"),
        ("SelectedLocalTraversal", "next_decoded"),
    ]
    .into_iter()
    .map(|(alias, method)| (format!("{alias}::{method}"), bound_to(alias)))
    .collect()
}

/// Every witnessed binding of the active backend.
fn witnessed() -> Vec<Binding> {
    let aliases = active::alias_rows();
    let mut rows = active::trait_rows();
    rows.extend(inherent_rows(&aliases));
    rows.extend(aliases);
    rows
}

/// The document's obligation table: each row's obligation, with its types in `column` (2 for the
/// redb selection, 3 for RocksDB).
fn document_column(document: &str, column: usize) -> Vec<Binding> {
    let mut in_map = false;
    let mut rows = Vec::new();
    for line in document.lines() {
        if line.starts_with('#') {
            in_map = line == "## Obligation map";
            continue;
        }
        if !in_map || !line.starts_with('|') {
            continue;
        }
        let cells: Vec<&str> = line
            .trim()
            .trim_matches('|')
            .split('|')
            .map(str::trim)
            .collect();
        assert_eq!(cells.len(), 4, "a map row has four cells: {line}");
        if cells[0] == "Obligation" || cells[0].chars().all(|c| c == '-') {
            continue;
        }
        let types = cells[column]
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty());
        rows.push((normalize(cells[0]), types.map(normalize).collect()));
    }
    rows
}

/// What is wrong, if anything, between the document's column and the witnessed bindings.
fn compare(document: &[Binding], witnessed: &[Binding]) -> Result<(), String> {
    let table = |rows: &[Binding]| -> BTreeMap<String, BTreeSet<String>> {
        rows.iter()
            .map(|(name, types)| (name.clone(), types.iter().cloned().collect()))
            .collect()
    };
    let (document, witnessed) = (table(document), table(witnessed));
    let mut problems = Vec::new();
    for (name, types) in &document {
        match witnessed.get(name) {
            None => problems.push(format!("`{name}` is in the map but has no witness")),
            Some(_) if types.is_empty() => {
                problems.push(format!("`{name}` names no implementation"));
            }
            Some(proved) => {
                for extra in types.difference(proved) {
                    problems.push(format!(
                        "`{name}` records `{extra}`, which is not witnessed"
                    ));
                }
                for missing in proved.difference(types) {
                    problems.push(format!("`{name}` leaves out the witnessed `{missing}`"));
                }
            }
        }
    }
    for name in witnessed
        .keys()
        .filter(|name| !document.contains_key(*name))
    {
        problems.push(format!("`{name}` is witnessed but missing from the map"));
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("; "))
    }
}

#[test]
fn backend_addition_map_matches_the_compiled_witnesses_for_the_active_selection() {
    compare(&document_column(DOCUMENT, active::COLUMN), &witnessed())
        .unwrap_or_else(|problems| panic!("{problems}"));
}

#[test]
fn backend_addition_map_is_closed_over_12_traits_9_aliases_and_6_inherent_rows() {
    let kinds: Vec<&str> = DOCUMENT
        .lines()
        .skip_while(|line| *line != "## Obligation map")
        .take_while(|line| !line.starts_with("### "))
        .filter(|line| line.starts_with("| `"))
        .map(|line| line.split('|').nth(2).unwrap().trim())
        .collect();
    let count = |kind: &str| kinds.iter().filter(|each| **each == kind).count();
    assert_eq!(
        (
            count("trait"),
            count("alias"),
            count("inherent"),
            kinds.len()
        ),
        (12, 9, 6, 27)
    );
    assert_eq!(witnessed().len(), 27);
}

#[test]
fn backend_addition_witness_controls_reject_wrong_bindings() {
    assert_not_impl!(SelectedDatabaseLifecycle: DatabaseOwner);
    assert_not_impl!(SelectedDatabaseOwner: Is<SelectedDatabaseLifecycle>);
    assert_not_impl!(SelectedMutationBatch<'static>: SnapshotTraversal);

    let document = document_column(DOCUMENT, active::COLUMN);
    let proved = witnessed();
    compare(&document, &proved).unwrap();
    let row =
        |rows: &[Binding], name: &str| rows.iter().position(|(each, _)| each == name).unwrap();

    let mut no_implementation = document.clone();
    no_implementation[row(&document, "DatabaseOwner")].1.clear();
    assert!(compare(&no_implementation, &proved)
        .unwrap_err()
        .contains("names no implementation"));

    let mut missing_type = document.clone();
    missing_type[row(&document, "MutationBatch")].1 = vec!["NoSuchType".to_owned()];
    let error = compare(&missing_type, &proved).unwrap_err();
    assert!(
        error.contains("`NoSuchType`, which is not witnessed"),
        "{error}"
    );

    let mut unmapped = document.clone();
    unmapped.remove(row(&document, "SelectedSnapshot"));
    assert!(compare(&unmapped, &proved)
        .unwrap_err()
        .contains("witnessed but missing from the map"));

    let mut wrong_type = document.clone();
    let (lifecycle, owner) = (
        row(&document, "DatabaseLifecycle"),
        row(&document, "DatabaseOwner"),
    );
    let swapped = wrong_type[lifecycle].1.clone();
    wrong_type[lifecycle].1 = wrong_type[owner].1.clone();
    wrong_type[owner].1 = swapped;
    assert!(compare(&wrong_type, &proved).is_err());

    let mut invented = document;
    invented.push(("Planted".to_owned(), vec!["PlantedType".to_owned()]));
    assert!(compare(&invented, &proved)
        .unwrap_err()
        .contains("has no witness"));
}
