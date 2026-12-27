//! One whole import into a database that does not exist yet: the files are read and their ids
//! resolved, the tables are written step by step, and the load is published.

#[cfg(test)]
mod tests;

use std::cell::RefCell;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use grax_core::CancellationToken;
use grax_storage::{BulkLoad, DictKind, Stretch};

use crate::join::EDGE_RANGE;
use crate::load::{name_indexes, IndexName, LoadError};
use crate::resolve::{resolve, Resolved, Settings};
use crate::write::{self, Step};
use crate::{Source, Spaces};

pub struct ImportSettings<'a> {
    /// What the import's sorts, stages and steps may hold in memory, in bytes.
    pub memory: usize,
    pub threads: usize,
    /// Looked at until the load is being published.
    pub cancel: &'a CancellationToken,
    /// Told when each step begins, on the calling thread.
    pub progress: &'a dyn Fn(ImportStep),
}

/// The steps of an import, in their order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportStep {
    Nodes,
    Relationships,
    /// The ids at the ends of relationships are resolved.
    Joins,
    Indexes,
    Edges,
    Adjacencies,
    Pairs,
    /// The names are written, and the database is verified and published.
    Publish,
}

/// What a finished import made.
#[derive(Debug)]
pub struct ImportReport {
    pub nodes: u64,
    pub relationships: u64,
    pub labels: usize,
    pub relationship_types: usize,
    pub property_names: usize,
    pub index_entries: u64,
    /// The threads the memory had room for, no more than asked for.
    pub threads: usize,
    /// The sorts that had to merge runs more than once: more memory would have saved that.
    pub sorts_merged_first: Vec<&'static str>,
    /// Every step and how long it took.
    pub times: Vec<(ImportStep, Duration)>,
    /// The work folder, if it could not be removed from beside the finished database.
    pub work_folder_left: Option<PathBuf>,
}

/// Loads the files into a new database at `database`, with the indexes asked for. The sources
/// were opened with `spaces`. Work files go to `<database>.import-tmp`; an import that fails or
/// is cancelled removes what it made, unless its error says what was left.
pub fn import<R: Read>(
    database: &Path,
    nodes: Vec<Source<R>>,
    relationships: Vec<Source<R>>,
    spaces: &Spaces,
    indexes: &[IndexName],
    settings: &ImportSettings<'_>,
) -> Result<ImportReport, LoadError> {
    let sources = (nodes, relationships, spaces);
    import_within(database, sources, indexes, settings, EDGE_RANGE)
}

type Sources<'a, R> = (Vec<Source<R>>, Vec<Source<R>>, &'a Spaces);

fn import_within<R: Read>(
    database: &Path,
    (nodes, relationships, spaces): Sources<'_, R>,
    indexes: &[IndexName],
    settings: &ImportSettings<'_>,
    edge_range: u64,
) -> Result<ImportReport, LoadError> {
    let begun = RefCell::new(Vec::new());
    let begins = |step| {
        begun.borrow_mut().push((step, Instant::now()));
        (settings.progress)(step);
    };
    let cancel = settings.cancel;
    // Before everything that reads or writes it, so that on a failure it is dropped after them.
    let load = BulkLoad::begin(database)?;
    let sorts = load.work_path()?.join("sorts");
    let resolving = Settings {
        memory: settings.memory,
        threads: settings.threads,
        folder: &sorts,
        cancel,
        edge_range,
        begins: &begins,
        #[cfg(test)]
        at_join: None,
    };
    let Resolved {
        mut nodes,
        mut relationships,
        labels,
        index,
        segments,
        ends,
        cut,
        threads,
        writers,
        folder,
        budget,
        mut passes,
        memory,
        ..
    } = resolve(&load, nodes, relationships, spaces, indexes, &resolving)?;
    let named = name_indexes(&mut nodes, &mut relationships)?;
    let (node_count, edge_count) = (nodes.places.count(), relationships.places.count());
    let mut stretches = std::mem::take(&mut nodes.stretches);

    begins(ImportStep::Indexes);
    let index_entries = index.records();
    stretches.extend(write::indexes(&load, labels, index, threads, cancel)?);
    let step = Step {
        load: &load,
        cut,
        nodes: node_count,
        threads,
        writers,
        folder: &folder,
        budget: &budget,
        cancel,
    };
    begins(ImportStep::Edges);
    let edges = write::edges(&step, memory, segments, ends)?;
    stretches.extend(edges.stretches);
    passes.extend(edges.passes);
    begins(ImportStep::Adjacencies);
    let adjacencies = write::adjacency(&step, edges.out, edges.into)?;
    stretches.extend(adjacencies.stretches);
    passes.extend(adjacencies.passes);
    begins(ImportStep::Pairs);
    stretches.extend(write::pairs(&step, adjacencies.pairs)?);
    // The last sort is gone, and with this their folder.
    drop(folder);

    begins(ImportStep::Publish);
    let names = [
        (DictKind::Label, &nodes.labels),
        (DictKind::RelType, &relationships.types),
        (DictKind::PropKey, &relationships.prop_keys),
    ];
    stretches.extend(name_stretches(&load, names)?);
    if cancel.is_cancelled() {
        return Err(LoadError::Cancelled);
    }
    let published = load.finish_rows(stretches, &named)?;

    let begun = begun.into_inner();
    let ends = begun.iter().skip(1).map(|&(_, at)| at);
    let ends = ends.chain([Instant::now()]);
    let times = begun.iter().zip(ends);
    let times = times.map(|(&(step, at), end)| (step, end - at)).collect();
    Ok(ImportReport {
        nodes: node_count,
        relationships: edge_count,
        labels: nodes.labels.iter().count(),
        relationship_types: relationships.types.iter().count(),
        property_names: relationships.prop_keys.iter().count(),
        index_entries,
        threads,
        sorts_merged_first: passes,
        times,
        work_folder_left: published.work_folder_left,
    })
}

fn name_stretches(
    load: &BulkLoad,
    names: [(DictKind, &crate::load::Names); 3],
) -> Result<Vec<Stretch>, LoadError> {
    let handle = load.rows_handle()?;
    let written = names.into_iter().map(|(kind, names)| {
        let names: Vec<_> = names.iter().collect();
        handle.rows().names(kind, &names)
    });
    let written: Result<Vec<_>, _> = written.collect();
    let written = written?;
    handle.finish();
    Ok(written)
}
