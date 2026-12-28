//! The catalog one statement executes against. A statement that only reads does not look a property
//! name up again once it has found it: an id does not change once given. A miss is never kept,
//! because a streamed read over an open transaction can see the name get its first id between two
//! batches. A writing statement asks every time. Binding does its own lookups.

use std::cell::RefCell;
use std::collections::HashMap;

use grax_core::{LabelId, PropKeyId, RelTypeId};
use grax_storage::{Catalog, StorageError};

pub(crate) struct StatementCatalog<'t> {
    inner: &'t dyn Catalog,
    /// The names found so far; `None` for a writing statement. Holds no more names than the
    /// statement's text does.
    prop_keys: Option<RefCell<HashMap<String, PropKeyId>>>,
}

impl<'t> StatementCatalog<'t> {
    pub(crate) fn new(inner: &'t dyn Catalog, writing: bool) -> Self {
        Self {
            inner,
            prop_keys: (!writing).then(RefCell::default),
        }
    }
}

impl Catalog for StatementCatalog<'_> {
    fn label_id(&self, name: &str) -> Result<Option<LabelId>, StorageError> {
        self.inner.label_id(name)
    }

    fn label_name(&self, id: LabelId) -> Result<Option<String>, StorageError> {
        self.inner.label_name(id)
    }

    fn reltype_id(&self, name: &str) -> Result<Option<RelTypeId>, StorageError> {
        self.inner.reltype_id(name)
    }

    fn reltype_name(&self, id: RelTypeId) -> Result<Option<String>, StorageError> {
        self.inner.reltype_name(id)
    }

    fn propkey_id(&self, name: &str) -> Result<Option<PropKeyId>, StorageError> {
        let Some(known) = &self.prop_keys else {
            return self.inner.propkey_id(name);
        };
        if let Some(id) = known.borrow().get(name) {
            return Ok(Some(*id));
        }
        let id = self.inner.propkey_id(name)?;
        if let Some(id) = id {
            known.borrow_mut().insert(name.to_string(), id);
        }
        Ok(id)
    }

    fn propkey_name(&self, id: PropKeyId) -> Result<Option<String>, StorageError> {
        self.inner.propkey_name(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    /// Answers every property name with the number of lookups made so far, or fails.
    #[derive(Default)]
    struct Counting {
        asked: Cell<u32>,
        fail: Cell<bool>,
    }

    impl Catalog for Counting {
        fn label_id(&self, _: &str) -> Result<Option<LabelId>, StorageError> {
            Ok(None)
        }
        fn label_name(&self, _: LabelId) -> Result<Option<String>, StorageError> {
            Ok(None)
        }
        fn reltype_id(&self, _: &str) -> Result<Option<RelTypeId>, StorageError> {
            Ok(None)
        }
        fn reltype_name(&self, _: RelTypeId) -> Result<Option<String>, StorageError> {
            Ok(None)
        }
        fn propkey_id(&self, name: &str) -> Result<Option<PropKeyId>, StorageError> {
            self.asked.set(self.asked.get() + 1);
            if self.fail.get() {
                return Err(StorageError::BulkIngestActive);
            }
            Ok((name != "absent").then(|| PropKeyId(self.asked.get())))
        }
        fn propkey_name(&self, _: PropKeyId) -> Result<Option<String>, StorageError> {
            Ok(None)
        }
    }

    #[test]
    fn a_reading_statement_keeps_a_found_name_and_neither_a_miss_nor_a_failure() {
        let inner = Counting::default();
        let catalog = StatementCatalog::new(&inner, false);
        inner.fail.set(true);
        assert!(catalog.propkey_id("a").is_err());
        inner.fail.set(false);
        for _ in 0..3 {
            assert_eq!(catalog.propkey_id("a").unwrap(), Some(PropKeyId(2)));
            assert_eq!(catalog.propkey_id("absent").unwrap(), None);
        }
        // The failure, the one found lookup, and every miss.
        assert_eq!(inner.asked.get(), 5);
    }

    #[test]
    fn a_writing_statement_asks_every_time() {
        let inner = Counting::default();
        let catalog = StatementCatalog::new(&inner, true);
        assert_eq!(catalog.propkey_id("a").unwrap(), Some(PropKeyId(1)));
        assert_eq!(catalog.propkey_id("a").unwrap(), Some(PropKeyId(2)));
    }
}
