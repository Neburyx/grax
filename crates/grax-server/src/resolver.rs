//! Governor-charged, snapshot-free entity name tables.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;

use grax_core::{
    LabelId, MemoryGovernor, MemoryOwner, PropKeyId, RelTypeId, Reservation, ResourceLimit,
    ResultCell, RowBatch, StatementOutcome,
};
use grax_storage::{Catalog, StorageError};
use grax_wire::{EntityNameResolver, WireError};

/// An owned dictionary subset paired with a result while it crosses a transaction boundary.
pub(crate) struct OwnedEntityNames {
    labels: BTreeMap<LabelId, Box<str>>,
    reltypes: BTreeMap<RelTypeId, Box<str>>,
    propkeys: BTreeMap<PropKeyId, Box<str>>,
    _reservation: Reservation,
}

pub(crate) struct ResolvedStatementOutcome {
    pub(crate) outcome: StatementOutcome,
    pub(crate) names: Result<OwnedEntityNames, NameTableError>,
}

impl OwnedEntityNames {
    pub(crate) fn for_batch(
        batch: &RowBatch,
        catalog: &dyn Catalog,
        governor: &MemoryGovernor,
    ) -> Result<Self, NameTableError> {
        Self::for_rows(batch.rows(), catalog, governor)
    }

    pub(crate) fn empty(governor: &MemoryGovernor) -> Result<Self, NameTableError> {
        Self::for_rows(&[], &EmptyCatalog, governor)
    }

    pub(crate) fn for_rows(
        rows: &[Vec<ResultCell>],
        catalog: &dyn Catalog,
        governor: &MemoryGovernor,
    ) -> Result<Self, NameTableError> {
        let mut ids = ReferencedIds::default();
        for row in rows {
            for cell in row {
                ids.visit(cell);
            }
        }

        let mut labels = BTreeMap::new();
        for id in ids.labels {
            let name = catalog
                .label_name(id)?
                .ok_or_else(|| unresolved("label", id.get()))?;
            labels.insert(id, name.into_boxed_str());
        }
        let mut reltypes = BTreeMap::new();
        for id in ids.reltypes {
            let name = catalog
                .reltype_name(id)?
                .ok_or_else(|| unresolved("relationship type", id.get()))?;
            reltypes.insert(id, name.into_boxed_str());
        }
        let mut propkeys = BTreeMap::new();
        for id in ids.propkeys {
            let name = catalog
                .propkey_name(id)?
                .ok_or_else(|| unresolved("property key", id.get()))?;
            propkeys.insert(id, name.into_boxed_str());
        }

        let bytes = map_bytes(&labels)
            .saturating_add(map_bytes(&reltypes))
            .saturating_add(map_bytes(&propkeys));
        let reservation = governor.try_reserve(MemoryOwner::OutputChannel, bytes)?;
        Ok(Self {
            labels,
            reltypes,
            propkeys,
            _reservation: reservation,
        })
    }
}

struct EmptyCatalog;

impl Catalog for EmptyCatalog {
    fn label_id(&self, _name: &str) -> Result<Option<LabelId>, StorageError> {
        Ok(None)
    }
    fn label_name(&self, _id: LabelId) -> Result<Option<String>, StorageError> {
        Ok(None)
    }
    fn reltype_id(&self, _name: &str) -> Result<Option<RelTypeId>, StorageError> {
        Ok(None)
    }
    fn reltype_name(&self, _id: RelTypeId) -> Result<Option<String>, StorageError> {
        Ok(None)
    }
    fn propkey_id(&self, _name: &str) -> Result<Option<PropKeyId>, StorageError> {
        Ok(None)
    }
    fn propkey_name(&self, _id: PropKeyId) -> Result<Option<String>, StorageError> {
        Ok(None)
    }
}

fn map_bytes<K>(map: &BTreeMap<K, Box<str>>) -> usize {
    map.iter().fold(0usize, |total, (_, value)| {
        total
            .saturating_add(size_of::<K>())
            .saturating_add(size_of::<Box<str>>())
            .saturating_add(value.len())
    })
}

impl EntityNameResolver for OwnedEntityNames {
    fn label(&self, id: LabelId) -> Result<&str, WireError> {
        self.labels
            .get(&id)
            .map(AsRef::as_ref)
            .ok_or_else(|| unresolved_wire("label", id.get()))
    }

    fn reltype(&self, id: RelTypeId) -> Result<&str, WireError> {
        self.reltypes
            .get(&id)
            .map(AsRef::as_ref)
            .ok_or_else(|| unresolved_wire("relationship type", id.get()))
    }

    fn propkey(&self, id: PropKeyId) -> Result<&str, WireError> {
        self.propkeys
            .get(&id)
            .map(AsRef::as_ref)
            .ok_or_else(|| unresolved_wire("property key", id.get()))
    }
}

#[derive(Default)]
struct ReferencedIds {
    labels: BTreeSet<LabelId>,
    reltypes: BTreeSet<RelTypeId>,
    propkeys: BTreeSet<PropKeyId>,
}

impl ReferencedIds {
    fn visit(&mut self, cell: &ResultCell) {
        match cell {
            ResultCell::Value(_) | ResultCell::Path(_) => {}
            ResultCell::Node(node) => {
                self.labels.extend(node.labels.iter().copied());
                self.propkeys.extend(node.props.keys().copied());
            }
            ResultCell::Edge(edge) => {
                self.reltypes.insert(edge.ty);
                self.propkeys.extend(edge.props.keys().copied());
            }
            ResultCell::List(items) => {
                for item in items {
                    self.visit(item);
                }
            }
            ResultCell::Map(map) => {
                for value in map.values() {
                    self.visit(value);
                }
            }
        }
    }
}

fn unresolved(kind: &'static str, id: u32) -> NameTableError {
    NameTableError::Unresolved(unresolved_wire(kind, id))
}

fn unresolved_wire(kind: &'static str, id: u32) -> WireError {
    WireError::UnresolvedName { kind, id }
}

#[derive(Debug)]
pub enum NameTableError {
    Storage(StorageError),
    Resource(ResourceLimit),
    Unresolved(WireError),
}

impl NameTableError {
    pub(crate) fn code(&self) -> grax_core::ErrorCode {
        match self {
            NameTableError::Storage(error) => error.code(),
            NameTableError::Resource(error) => error.code(),
            NameTableError::Unresolved(error) => error.code(),
        }
    }
}

impl std::fmt::Display for NameTableError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NameTableError::Storage(error) => write!(formatter, "{error}"),
            NameTableError::Resource(error) => write!(formatter, "{error}"),
            NameTableError::Unresolved(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for NameTableError {}

impl From<StorageError> for NameTableError {
    fn from(value: StorageError) -> Self {
        Self::Storage(value)
    }
}

impl From<ResourceLimit> for NameTableError {
    fn from(value: ResourceLimit) -> Self {
        Self::Resource(value)
    }
}
