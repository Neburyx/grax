//! One whole import into a database that does not exist yet: the files are read and their ids
//! resolved, the tables are written step by step, and the load is published.

#[cfg(test)]
mod tests;

use std::cell::RefCell;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use grax_core::CancellationToken;
use grax_core::{LabelId, PropKeyId};
use grax_storage::{BulkLoad, DictKind, StorageError, Stretch};

use crate::join::EDGE_RANGE;
use crate::load::{name_indexes, IndexName, LoadError, Nodes, Relationships};
use crate::resolve::{resolve, Resolved, Settings};
use crate::write::{self, Step};
use crate::{Source, Spaces};

pub struct ImportSettings<'a> {
    /// What the import's sorts, stages and steps may hold in memory, in bytes.
    pub memory: usize,
    pub threads: usize,
    /// Looked at until the database is complete but for the removal of its marker.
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
/// is cancelled removes what it made, and [`LoadError::Left`] names what it could not.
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
    sources: Sources<'_, R>,
    indexes: &[IndexName],
    settings: &ImportSettings<'_>,
    edge_range: u64,
) -> Result<ImportReport, LoadError> {
    let begun = RefCell::new(Vec::new());
    let begins = |step| {
        begun.borrow_mut().push((step, Instant::now()));
        (settings.progress)(step);
    };
    let load = BulkLoad::begin(database)?;
    // Everything that reads or writes the load is gone when this returns.
    let written = write_all(&load, sources, indexes, settings, edge_range, &begins);
    let written = match written {
        Ok(written) => written,
        Err(error) => return Err(left(error, load.give_up())),
    };
    let published = load.finish_rows(written.stretches, &written.named, settings.cancel);
    let published = published.map_err(|failure| {
        let error = match failure.error {
            StorageError::Cancelled => LoadError::Cancelled,
            error => error.into(),
        };
        left(error, failure.left)
    })?;

    let begun = begun.into_inner();
    let ends = begun.iter().skip(1).map(|&(_, at)| at);
    let ends = ends.chain([Instant::now()]);
    let times = begun.iter().zip(ends);
    let times = times.map(|(&(step, at), end)| (step, end - at)).collect();
    Ok(ImportReport {
        times,
        work_folder_left: published.work_folder_left,
        ..written.report
    })
}

/// The error of an import, with what it could not remove.
fn left(error: LoadError, left: Vec<String>) -> LoadError {
    match left.is_empty() {
        true => error,
        false => LoadError::Left {
            error: Box::new(error),
            left,
        },
    }
}

/// What is to be published.
struct Written {
    stretches: Vec<Stretch>,
    named: Vec<(LabelId, PropKeyId)>,
    /// All but what is known once the database is published.
    report: ImportReport,
}

/// Every step up to the publishing.
fn write_all<R: Read>(
    load: &BulkLoad,
    (nodes, relationships, spaces): Sources<'_, R>,
    indexes: &[IndexName],
    settings: &ImportSettings<'_>,
    edge_range: u64,
    begins: &dyn Fn(ImportStep),
) -> Result<Written, LoadError> {
    let cancel = settings.cancel;
    let sorts = load.work_path()?.join("sorts");
    let resolving = Settings {
        memory: settings.memory,
        threads: settings.threads,
        folder: &sorts,
        cancel,
        edge_range,
        begins,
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
    } = resolve(load, nodes, relationships, spaces, indexes, &resolving)?;
    let named = name_indexes(&mut nodes, &mut relationships)?;
    // Only the counts, the stretches and the names are wanted from here on: where each row
    // stood, and the nodes' own copy of the property keys, are let go.
    // The names stay, within the room the loader gave them.
    let Nodes {
        mut stretches,
        labels: label_names,
        places: node_places,
        prop_keys: node_keys,
        ..
    } = nodes;
    let Relationships {
        types,
        prop_keys,
        places: edge_places,
        ..
    } = relationships;
    let (node_count, edge_count) = (node_places.count(), edge_places.count());
    drop((node_places, node_keys, edge_places));

    begins(ImportStep::Indexes);
    let index_entries = index.records();
    stretches.extend(write::indexes(load, labels, index, threads, cancel)?);
    let step = Step {
        load,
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
        (DictKind::Label, &label_names),
        (DictKind::RelType, &types),
        (DictKind::PropKey, &prop_keys),
    ];
    stretches.extend(name_stretches(load, names)?);
    let report = ImportReport {
        nodes: node_count,
        relationships: edge_count,
        labels: label_names.iter().count(),
        relationship_types: types.iter().count(),
        property_names: prop_keys.iter().count(),
        index_entries,
        threads,
        sorts_merged_first: passes,
        times: Vec::new(),
        work_folder_left: None,
    };
    Ok(Written {
        stretches,
        named,
        report,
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
