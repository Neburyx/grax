//! The ids of labels, types and property names, given in the order of first use.

use std::collections::HashMap;
use std::sync::Arc;

use crate::Reason;

/// All names of an import together, in bytes.
pub(crate) const MAX_NAME_BYTES: usize = 64 << 20;

/// The names of one kind. A name's id is its place.
#[derive(Debug, Default, Clone)]
pub struct Names {
    ids: HashMap<Arc<str>, u32>,
    names: Vec<Arc<str>>,
}

impl Names {
    /// The names in the order of their ids.
    pub fn iter(&self) -> impl Iterator<Item = &str> {
        self.names.iter().map(|name| &**name)
    }

    pub(crate) fn get(&self, name: &str) -> Option<u32> {
        self.ids.get(name).copied()
    }

    /// The id of `name`, giving it one if it is new. `room` is what names may still take.
    pub(crate) fn id(&mut self, name: &str, room: &mut usize) -> Result<u32, Reason> {
        if let Some(&id) = self.ids.get(name) {
            return Ok(id);
        }
        *room = room.checked_sub(name.len()).ok_or(Reason::TooManyNames)?;
        let id = u32::try_from(self.names.len()).map_err(|_| Reason::TooManyNames)?;
        let name: Arc<str> = name.into();
        self.names.push(Arc::clone(&name));
        self.ids.insert(name, id);
        Ok(id)
    }
}
