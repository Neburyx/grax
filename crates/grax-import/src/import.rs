//! One whole import into a database that does not exist yet: the files are read and their ids
//! resolved, the tables are written step by step, and the load is published.

#[cfg(test)]
mod tests;

use std::cell::RefCell;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use grax_core::CancellationToken;
use grax_core::{LabelId, PropKeyId};
use grax_storage::{BulkLoad, DictKind, StorageError, Stretch};

use crate::duplicates;
use crate::join::{EndsIn, EDGE_RANGE};
use crate::load::{check_indexes, name_indexes, IndexName, LoadError, Nodes, Relationships};
use crate::resolve::{check_memory, resolve, Resolved, Settings};
use crate::runs::{adjacency_plans, pair_plan};
use crate::skip;
use crate::space::{table_percent, Counts, Room};
use crate::write::{self, Step};
use crate::{Source, Spaces, StepRoom};

pub struct ImportSettings<'a> {
    /// What the import's sorts, stages and steps may hold in memory, in bytes.
    pub memory: usize,
    pub threads: usize,
    /// Looked at until the database is complete but for the removal of its marker.
    pub cancel: &'a CancellationToken,
    /// Told when each step begins, on the calling thread.
    pub progress: &'a dyn Fn(ImportStep),
    /// Rows read so far, for whoever watches from another thread.
    pub counts: &'a ImportCounts,
    /// A folder, on any volume, that the sort files are put below; else they go to the work
    /// folder. What an import makes there is `<database name>.import-sorts`.
    pub temp: Option<&'a Path>,
    /// The free bytes of the volume of a folder, asked before the steps that write much.
    pub free: &'a dyn Fn(&Path) -> io::Result<u64>,
    /// Told what a step is expected to need, before it begins.
    pub room: &'a dyn Fn(&StepRoom),
    /// Whether a step that is expected not to fit is refused.
    pub require_room: bool,
    /// What may be left out of the database; without it, the first bad id stops the import.
    pub skip: Option<&'a Skip>,
}

/// The bad rows an import leaves out instead of stopping at them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skip {
    /// Nodes whose id an earlier node has.
    pub duplicate_nodes: bool,
    /// Relationships with an end that no node has.
    pub bad_relationships: bool,
    /// The most rows that are left out, at most [`Skip::MOST`].
    pub tolerance: u64,
    /// The file the rows that are left out are listed in; it must not exist.
    pub report: PathBuf,
}

impl Skip {
    pub const DEFAULT_TOLERANCE: u64 = 1_000;
    pub const MOST: u64 = 10_000_000;
}

/// What an import left out, and the file that lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    pub duplicate_nodes: u64,
    pub relationships: u64,
    pub report: PathBuf,
}

/// The rows of the files that have been read and written so far.
#[derive(Debug, Default)]
pub struct ImportCounts {
    pub nodes: Arc<AtomicU64>,
    pub relationships: Arc<AtomicU64>,
    /// Set once the database is complete; what is left to do then cannot be cancelled.
    pub published: Arc<AtomicBool>,
    /// Set while the database and the work folder beside it are this import's.
    pub database_made: Arc<AtomicBool>,
    /// Set while the folder of the sorts is this import's.
    pub sorts_made: Arc<AtomicBool>,
    /// Set once the list of the rows left out is this import's; it stays.
    pub report_made: Arc<AtomicBool>,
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

impl std::fmt::Display for ImportStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.pad(match self {
            Self::Nodes => "nodes",
            Self::Relationships => "relationships",
            Self::Joins => "joins",
            Self::Indexes => "indexes",
            Self::Edges => "edges",
            Self::Adjacencies => "adjacencies",
            Self::Pairs => "pairs",
            Self::Publish => "publish",
        })
    }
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
    /// Where bad rows were to be left out, what was.
    pub skipped: Option<Skipped>,
    /// The threads the memory had room for, no more than asked for.
    pub threads: usize,
    /// The sorts that had to merge runs more than once: more memory would have saved that.
    pub sorts_merged_first: Vec<&'static str>,
    /// Every step and how long it took.
    pub times: Vec<(ImportStep, Duration)>,
    /// The work folder, if it could not be removed from beside the finished database.
    pub work_folder_left: Option<PathBuf>,
    /// The folder of the sorts below `temp`, if it could not be removed.
    pub sort_folder_left: Option<PathBuf>,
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
    // What is asked for is refused before anything is made.
    check_indexes(indexes)?;
    let (nodes, relationships, _) = &sources;
    if settings.skip.is_some_and(|skip| skip.duplicate_nodes) {
        duplicates::check(nodes)?;
    }
    let files = (&nodes[..], &relationships[..]);
    check_memory(files, settings.memory, settings.threads, settings.skip)?;
    let elsewhere = settings.temp.map(|temp| sorts_below(temp, database));
    let elsewhere = elsewhere.transpose()?;
    if let Some(skip) = settings.skip {
        skip::check(skip, database, elsewhere.as_deref())?;
    }
    let mut load = BulkLoad::begin(database)?;
    load.publishes_to(Arc::clone(&settings.counts.published));
    settings.counts.database_made.store(true, Ordering::SeqCst);
    // Set by the folder of the sorts itself, if it stays when it is let go.
    let sorts_stay = Arc::new(OnceLock::new());
    // Below the work folder, what stays is named when the work folder cannot be removed.
    let elsewhere_stays = || elsewhere.as_ref().and_then(|_| sorts_stay.get().cloned());
    let said = |path: PathBuf| format!("left in place: {}", path.display());
    // The list of the rows left out stays, and an error that does not name it says so here.
    let listed = |error: &LoadError| {
        let kept = settings.counts.report_made.load(Ordering::SeqCst);
        let kept = kept && !matches!(error, LoadError::Tolerance { .. });
        let report = settings.skip.filter(|_| kept);
        report.map(|skip| skip.report.clone())
    };
    let sorts = match &elsewhere {
        Some(sorts) => Ok(sorts.clone()),
        None => load.work_path().map(|work| work.join("sorts")),
    };
    // Everything that reads or writes the load is gone when this returns.
    let written = sorts.map_err(LoadError::from).and_then(|sorts| {
        let folder = (&*sorts, &sorts_stay);
        write_all(
            &load, folder, sources, indexes, settings, edge_range, &begins,
        )
    });
    // The folder of the sorts is gone, unless it could not be removed: another import may take
    // its name from now on.
    if sorts_stay.get().is_none() {
        settings.counts.sorts_made.store(false, Ordering::SeqCst);
    }
    // And so for the database, once nothing of it stays.
    let gone = |stays: &[String]| {
        if stays.is_empty() {
            settings.counts.database_made.store(false, Ordering::SeqCst);
        }
    };
    let written = match written {
        Ok(written) => written,
        Err(error) => {
            let mut stays = load.give_up();
            gone(&stays);
            stays.extend(elsewhere_stays().map(said));
            stays.extend(listed(&error).map(said));
            return Err(left(error, stays));
        }
    };
    let published = load.finish_rows(written.stretches, &written.named, settings.cancel);
    let published = published.map_err(|failure| {
        let error = match failure.error {
            StorageError::Cancelled => LoadError::Cancelled,
            error => error.into(),
        };
        let mut stays = failure.left;
        if !settings.counts.published.load(Ordering::SeqCst) {
            gone(&stays);
        }
        stays.extend(elsewhere_stays().map(said));
        stays.extend(listed(&error).map(said));
        left(error, stays)
    })?;

    let sort_folder_left = elsewhere_stays();
    let begun = begun.into_inner();
    let ends = begun.iter().skip(1).map(|&(_, at)| at);
    let ends = ends.chain([Instant::now()]);
    let times = begun.iter().zip(ends);
    let times = times.map(|(&(step, at), end)| (step, end - at)).collect();
    Ok(ImportReport {
        times,
        work_folder_left: published.work_folder_left,
        sort_folder_left,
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

/// The folder the sorts of an import into `database` take below `temp`, as an absolute path.
fn sorts_below(temp: &Path, database: &Path) -> Result<PathBuf, LoadError> {
    let refused = |what: String| LoadError::Sink(what.into());
    let failed = |path: &Path, error: io::Error| refused(format!("{}: {error}", path.display()));
    // Once, so that neither a change of the working folder nor a link can move it.
    let temp = std::fs::canonicalize(temp).map_err(|error| failed(temp, error))?;
    match std::fs::metadata(&temp) {
        Ok(data) if data.is_dir() => {}
        Ok(_) => return Err(refused(format!("{} is not a folder", temp.display()))),
        Err(error) => return Err(failed(&temp, error)),
    }
    let mut name = database.file_name().unwrap_or_default().to_owned();
    name.push(".import-sorts");
    let sorts = temp.join(name);
    match sorts.symlink_metadata() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(sorts),
        Err(error) => Err(failed(&sorts, error)),
        Ok(_) => Err(refused(format!(
            "{} is already there, and the import does not know what it holds",
            sorts.display()
        ))),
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
    (sorts, sorts_stay): (&Path, &Arc<OnceLock<PathBuf>>),
    (nodes, relationships, spaces): Sources<'_, R>,
    indexes: &[IndexName],
    settings: &ImportSettings<'_>,
    edge_range: u64,
    begins: &dyn Fn(ImportStep),
) -> Result<Written, LoadError> {
    let cancel = settings.cancel;
    let work = load.work_path()?;
    let beside = match work.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let room = Room {
        tables: beside,
        // The folder of the sorts is made later, and may be gone before the end.
        sorts: sorts.parent().unwrap_or(work),
        free: settings.free,
        tell: settings.room,
        required: settings.require_room,
    };
    let resolving = Settings {
        memory: settings.memory,
        threads: settings.threads,
        folder: sorts,
        folder_left: sorts_stay,
        cancel,
        skip: settings.skip,
        edge_range,
        begins,
        counts: settings.counts,
        before_joins: &|edges, chunk, sort| room.joins(edges, chunk, sort),
        #[cfg(test)]
        at_join: None,
    };
    let Resolved {
        duplicate_nodes,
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
    let percent = table_percent(nodes.record_bytes, table_bytes(work));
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
    let left_out = ends.left_out().len() as u64;
    let node_count = node_places.count() - duplicate_nodes;
    let edge_count = edge_places.count() - left_out;
    let skipped = settings.skip.map(|skip| Skipped {
        duplicate_nodes,
        relationships: left_out,
        report: skip.report.clone(),
    });
    drop((node_places, node_keys, edge_places));

    room.indexes(percent, labels.bytes(), index.bytes())?;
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
    let sorts = adjacency_plans(threads, writers);
    room.edges(percent, edge_count, segments.bytes(), &sorts)?;
    begins(ImportStep::Edges);
    let edges = write::edges(&step, memory, segments, ends)?;
    stretches.extend(edges.stretches);
    passes.extend(edges.passes);
    let adjacency = edges.out.bytes() + edges.into.bytes();
    let counts = Counts {
        nodes: node_count,
        types: types.iter().count() as u64,
        edges: edge_count,
        loops: edges.loops,
    };
    let sort = pair_plan(threads, writers);
    room.adjacencies(percent, adjacency, counts, &sort)?;
    begins(ImportStep::Adjacencies);
    let adjacencies = write::adjacency(&step, edges.out, edges.into)?;
    stretches.extend(adjacencies.stretches);
    passes.extend(adjacencies.passes);
    room.pairs(percent, adjacencies.pairs.bytes())?;
    begins(ImportStep::Pairs);
    stretches.extend(write::pairs(&step, adjacencies.pairs)?);
    // The last sort is gone, and with this their folder.
    drop(folder);

    room.publish()?;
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
        skipped,
        threads,
        sorts_merged_first: passes,
        times: Vec::new(),
        work_folder_left: None,
        sort_folder_left: None,
    };
    Ok(Written {
        stretches,
        named,
        report,
    })
}

/// The bytes of the table files in the work folder.
fn table_bytes(work: &Path) -> u64 {
    let Ok(files) = std::fs::read_dir(work) else {
        return 0;
    };
    let tables = files.flatten().filter(|file| {
        let path = file.path();
        path.extension().is_some_and(|kind| kind == "sst")
    });
    tables
        .filter_map(|file| Some(file.metadata().ok()?.len()))
        .sum()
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
