//! A CLI-owned table of resolved schema names, loaned out through the public wire resolver trait.

use std::collections::BTreeMap;

use grax::{LabelId, PropKeyId, RelTypeId};
use grax_wire::{EntityNameResolver, WireError};

/// Owns label, relationship-type, and property-key names and resolves them through
/// [`EntityNameResolver`]. Each id kind is stored in its own map, so the same numeric id can never
/// collide across kinds. A caller populates the table explicitly; resolving an id that was never
/// inserted in its own kind's namespace is a typed [`WireError::UnresolvedName`] miss, never a
/// fabricated or borrowed-from-another-namespace name.
#[derive(Default)]
pub struct OwnedEntityNames {
    labels: BTreeMap<LabelId, Box<str>>,
    reltypes: BTreeMap<RelTypeId, Box<str>>,
    propkeys: BTreeMap<PropKeyId, Box<str>>,
}

impl OwnedEntityNames {
    /// An empty table with no resolvable names.
    pub fn new() -> Self {
        Self::default()
    }

    /// Record `id`'s name, replacing any name previously inserted for the same label id.
    pub fn insert_label(&mut self, id: LabelId, name: impl Into<Box<str>>) {
        self.labels.insert(id, name.into());
    }

    /// Record `id`'s name, replacing any name previously inserted for the same relationship-type id.
    pub fn insert_reltype(&mut self, id: RelTypeId, name: impl Into<Box<str>>) {
        self.reltypes.insert(id, name.into());
    }

    /// Record `id`'s name, replacing any name previously inserted for the same property-key id.
    pub fn insert_propkey(&mut self, id: PropKeyId, name: impl Into<Box<str>>) {
        self.propkeys.insert(id, name.into());
    }
}

impl EntityNameResolver for OwnedEntityNames {
    fn label(&self, id: LabelId) -> Result<&str, WireError> {
        self.labels
            .get(&id)
            .map(Box::as_ref)
            .ok_or(WireError::UnresolvedName {
                kind: "label",
                id: id.get(),
            })
    }

    fn reltype(&self, id: RelTypeId) -> Result<&str, WireError> {
        self.reltypes
            .get(&id)
            .map(Box::as_ref)
            .ok_or(WireError::UnresolvedName {
                kind: "relationship type",
                id: id.get(),
            })
    }

    fn propkey(&self, id: PropKeyId) -> Result<&str, WireError> {
        self.propkeys
            .get(&id)
            .map(Box::as_ref)
            .ok_or(WireError::UnresolvedName {
                kind: "property key",
                id: id.get(),
            })
    }
}
