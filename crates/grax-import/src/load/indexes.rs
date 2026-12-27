//! The indexes an import builds. They are asked for by name; the ids of the names are those the
//! files give them.

use grax_core::{LabelId, PropKeyId};
use grax_storage::BulkIndex;

use super::{LoadError, Names, Nodes, Relationships};
use crate::header::check_name;
use crate::Reason;

/// An index to build: its label and property as the files name them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexName {
    pub label: String,
    pub property: String,
}

impl IndexName {
    fn refused(&self, reason: Reason) -> LoadError {
        LoadError::Index {
            index: format!(":{}({})", self.label, self.property)
                .escape_debug()
                .to_string(),
            reason: Box::new(reason),
        }
    }
}

/// The most indexes one import builds. Each is looked at for every node with its label.
const MAX_INDEXES: usize = 1000;

/// Refuses a name no query can write, an index asked for twice, and more than
/// [`MAX_INDEXES`] of them.
pub(super) fn check(indexes: &[IndexName]) -> Result<(), LoadError> {
    if let Some(index) = indexes.get(MAX_INDEXES) {
        return Err(index.refused(Reason::TooManyIndexes(MAX_INDEXES)));
    }
    for (at, index) in indexes.iter().enumerate() {
        let names = check_name(&index.label).and_then(|()| check_name(&index.property));
        names.map_err(|reason| index.refused(reason))?;
        if indexes[..at].contains(index) {
            return Err(index.refused(Reason::IndexTwice));
        }
    }
    Ok(())
}

/// The indexes whose names both have ids by now: the only ones a row read so far can be in.
pub(super) fn known(indexes: &[IndexName], labels: &Names, prop_keys: &Names) -> Vec<BulkIndex> {
    let known = |(number, index): (u32, &IndexName)| {
        Some(BulkIndex {
            number,
            label: LabelId(labels.get(&index.label)?),
            prop: PropKeyId(prop_keys.get(&index.property)?),
        })
    };
    (0..).zip(indexes).filter_map(known).collect()
}

/// The label and property of each index, in the order of their numbers, as
/// [`grax_storage::BulkLoad::finish_rows`] takes them. Names that only an index uses get their
/// ids here, after all those of the files.
pub fn name_indexes<N, R>(
    nodes: &mut Nodes<N>,
    relationships: &mut Relationships<R>,
) -> Result<Vec<(LabelId, PropKeyId)>, LoadError> {
    let room = &mut relationships.name_room;
    let mut named = Vec::with_capacity(nodes.indexes.len());
    for index in nodes.indexes.iter() {
        let refused = |reason| index.refused(reason);
        let label = nodes.labels.id(&index.label, room).map_err(refused)?;
        let prop = relationships.prop_keys.id(&index.property, room);
        named.push((LabelId(label), PropKeyId(prop.map_err(refused)?)));
    }
    Ok(named)
}
