//! Which files prove a prepared store of the `redb-final` tree: redb keeps one file and has no
//! parts to list, so its size is all there is.

use std::{fs, path::Path};

use super::Listed;
use crate::paired::{quiesce::Verdict, Outcome};

pub const SAYS: &str = "the size of the store's one file, which is weaker than a list of table \
     files: stores that differ can have one size";

/// redb has no levels to look at: the outcomes of `maintain` are all there is.
pub fn witness(_: &Verdict) -> Outcome<()> {
    Ok(())
}

pub fn files(store: &Path) -> Outcome<Vec<Listed>> {
    let held = fs::symlink_metadata(store)?;
    if !held.is_file() {
        return Err("a redb store is one file".into());
    }
    Ok(vec![Listed {
        name: "store".into(),
        bytes: held.len(),
    }])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paired::tests::Scratch;

    #[test]
    fn a_store_of_another_size_is_seen() {
        let scratch = Scratch::new("store-file");
        let store = scratch.0.join("store");
        assert!(files(&store).is_err());
        assert!(files(&scratch.0).is_err());
        fs::write(&store, "ab").unwrap();
        let listed = files(&store).unwrap();
        assert_eq!(listed[0].bytes, 2);
        fs::write(&store, "abc").unwrap();
        assert_ne!(files(&store).unwrap(), listed);
    }
}
