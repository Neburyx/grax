//! The node rows whose id an earlier row has, found before the nodes are loaded where they are
//! left out.

use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use crate::load::{read_ids, LoadError, Work};
use crate::places::Places;
use crate::runs::{IdSort, Making, Twice};
use crate::sort::{Grant, SortError};
use crate::source::Seen;
use crate::Source;

pub(crate) struct Duplicates {
    /// Rising, no more than may be left out.
    pub(crate) rows: Arc<Vec<u64>>,
    pub(crate) total: u64,
    /// Where each node row is.
    pub(crate) places: Places,
    pub(crate) twice: Twice,
    /// What this reading saw of each file.
    seen: Vec<Arc<Seen>>,
}

impl Duplicates {
    /// Whether the second reading, of `rows` rows, was of the same files in the same state:
    /// `seen` is what it saw of them up to their ends.
    pub(crate) fn same_files(&self, seen: &[Arc<Seen>], rows: u64) -> bool {
        let same = |(first, second): (&Arc<Seen>, &Arc<Seen>)| {
            first.opened.get().is_some() && first.opened.get() == second.ended.get()
        };
        rows == self.places.count()
            && seen.len() == self.seen.len()
            && self.seen.iter().zip(seen).all(same)
    }
}

#[cfg(test)]
thread_local! {
    /// Run once the ids are read, so that a test can change a file before the second reading.
    pub(crate) static BETWEEN: std::cell::Cell<Option<Box<dyn FnOnce()>>> = Default::default();
}

/// Refuses sources that cannot be read twice, before anything is made.
pub(crate) fn check<R: Read>(sources: &[Source<R>]) -> Result<(), LoadError> {
    let refused = |what: String| LoadError::Sink(what.into());
    for source in sources {
        let paths = source.paths().ok_or_else(|| {
            refused("leaving out duplicate nodes needs files that can be read twice".into())
        })?;
        paths.iter().try_for_each(|path| check_read_twice(path))?;
    }
    Ok(())
}

/// Refuses a node file that cannot be read twice, as leaving out duplicate nodes does. It
/// does not open the file, which for a pipe could wait for its writer.
pub fn check_read_twice(path: &Path) -> Result<(), LoadError> {
    let refused = |what: String| Err(LoadError::Sink(what.into()));
    let path_shown = path.display();
    match std::fs::metadata(path) {
        Ok(found) if found.is_file() => Ok(()),
        Ok(_) => refused(format!(
            "{path_shown} is not a regular file, and leaving out duplicate nodes reads it twice"
        )),
        Err(error) => refused(format!("{path_shown}: {error}")),
    }
}

/// How the pass runs.
pub(crate) struct Sizes {
    /// What one writer of the sort by id holds.
    pub(crate) ids: usize,
    /// What the sort by row holds.
    pub(crate) twice: usize,
    pub(crate) pieces: usize,
}

/// `memory` is for the sort by id, `held` for what stays: the sort by row.
pub(crate) fn find<R: Read>(
    sources: &[Source<R>],
    making: &Making<'_>,
    sizes: Sizes,
    (mut memory, held): (Grant, &mut Grant),
    tolerance: u64,
) -> Result<Duplicates, LoadError> {
    let failed = |error: SortError| LoadError::Sink(error.into());
    let again = sources.iter().map(|source| source.again());
    let again: Option<Result<Vec<_>, _>> = again.collect();
    let again = again.ok_or_else(|| LoadError::Sink("a file cannot be read again".into()))?;
    let again = again?;
    let seen = again
        .iter()
        .flat_map(|source| source.seen())
        .cloned()
        .collect();
    let sort = IdSort::new(making, sizes.ids, &mut memory).map_err(failed)?;
    let work = Work {
        pieces: sizes.pieces,
        sinks: sort.sinks(making).map_err(failed)?,
        cancel: making.cancel.clone(),
        // The rows are counted when their nodes are loaded.
        rows: Arc::default(),
    };
    let (sinks, places) = read_ids(again, work)?;
    let (twice, total) = sort.twice(sinks, making, sizes.twice, held)?;
    let mut rows = Vec::with_capacity(total.min(tolerance) as usize);
    twice
        .each(tolerance, &mut |row, _, _, _| {
            rows.push(row);
            Ok(())
        })
        .map_err(LoadError::Sink)?;
    #[cfg(test)]
    if let Some(between) = BETWEEN.take() {
        between();
    }
    Ok(Duplicates {
        seen,
        rows: Arc::new(rows),
        total,
        places,
        twice,
    })
}
