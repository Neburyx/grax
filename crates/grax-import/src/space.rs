//! What a step of an import needs on disk, from what has been counted by then, and whether
//! there is room for it. All of it is estimate: it is there to stop an import early, and the
//! write that meets a full disk is still what settles it.

use std::io;
use std::path::{Path, PathBuf};

use crate::join::CHUNK_KEY;
use crate::join::ENTRY_BYTES;
use crate::load::LoadError;
use crate::runs::{ADJACENCY_RECORD, ADJACENCY_RECORD_ON_DISK};
use crate::runs::{PAIR_KEY, PAIR_RECORD_ON_DISK};
use crate::sort::SortPlan;
use crate::ImportStep;

/// Assumed, until measured: table bytes for 100 bytes of rows, before the node tables show it,
/// and the range what they show is held in.
const ASSUMED_PERCENT: u64 = 60;
const PERCENT: std::ops::RangeInclusive<u64> = 30..=120;
/// Fewer bytes of records than this say too little about the ratio.
const RATIO_FROM: u64 = 64 << 20;
/// Assumed: a degree row, and what publishing adds.
const DEGREE_ROW: u64 = 21;
const PUBLISH_BYTES: u64 = 64 << 20;

/// The room on one volume for one step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeRoom {
    /// A folder of the import on that volume.
    pub folder: PathBuf,
    /// The new bytes the step is expected to write there.
    pub need: u64,
    /// `None` if it could not be found out, and then nothing is refused.
    pub free: Option<u64>,
}

/// What the step that comes next needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepRoom {
    pub step: ImportStep,
    pub volumes: Vec<VolumeRoom>,
}

/// The new bytes of a step: of sort files, and of tables beside the database.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Need {
    sorts: u64,
    tables: u64,
}

/// What the adjacencies are written from.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Counts {
    pub(crate) nodes: u64,
    pub(crate) types: u64,
    pub(crate) edges: u64,
    pub(crate) loops: u64,
}

/// Where the import writes, and what it is told about the room there.
pub(crate) struct Room<'a> {
    /// The folder of the database, and one that holds the folder of the sorts.
    pub(crate) tables: &'a Path,
    pub(crate) sorts: &'a Path,
    pub(crate) free: &'a dyn Fn(&Path) -> io::Result<u64>,
    pub(crate) tell: &'a dyn Fn(&StepRoom),
    /// Whether a step that has no room is refused.
    pub(crate) required: bool,
}

/// The new bytes of a sort of `bytes`, of `records` of `length`: one of more runs than one merge
/// reads is merged into a copy before it is done.
fn sorted(plan: &SortPlan, bytes: u64, records: u64, length: usize) -> u64 {
    match plan.merges(records, length) {
        true => bytes.saturating_mul(2),
        false => bytes,
    }
}

/// The table bytes for 100 bytes of rows, as the node tables of `records` bytes of records,
/// `tables` bytes on disk, show it.
pub(crate) fn table_percent(records: u64, tables: u64) -> u64 {
    if records < RATIO_FROM {
        return ASSUMED_PERCENT;
    }
    let percent = u128::from(tables) * 100 / u128::from(records);
    u64::try_from(percent)
        .unwrap_or(u64::MAX)
        .clamp(*PERCENT.start(), *PERCENT.end())
}

fn of(percent: u64, raw: u64) -> u64 {
    let bytes = u128::from(raw) * u128::from(percent) / 100;
    u64::try_from(bytes).unwrap_or(u64::MAX)
}

impl Room<'_> {
    /// The ends of `edges` relationships are resolved, and sorted in records of `chunk` bytes.
    pub(crate) fn joins(&self, edges: u64, chunk: usize, sort: &SortPlan) -> Result<(), LoadError> {
        let ends = edges.saturating_mul(2 * ENTRY_BYTES as u64);
        let resolved = ends.saturating_add(edges);
        let records = ends.div_ceil(chunk.max(1) as u64);
        let sorts = sorted(sort, resolved, records, CHUNK_KEY + chunk);
        self.check(ImportStep::Joins, Need { sorts, tables: 0 })
    }

    /// The label rows and the index rows are written from their sorts.
    pub(crate) fn indexes(&self, percent: u64, labels: u64, index: u64) -> Result<(), LoadError> {
        // An index entry is a row of its index and at most one of its counts.
        let raw = labels.saturating_add(index.saturating_mul(2));
        let tables = of(percent, raw);
        self.check(ImportStep::Indexes, Need { sorts: 0, tables })
    }

    pub(crate) fn edges(
        &self,
        percent: u64,
        edges: u64,
        segments: u64,
        sorts: &[SortPlan; 2],
    ) -> Result<(), LoadError> {
        // A sort of either way round, and both may be merged at once.
        let bytes = edges.saturating_mul(ADJACENCY_RECORD_ON_DISK);
        let each = |sort| sorted(sort, bytes, edges, ADJACENCY_RECORD);
        let sorts = sorts.iter().map(each).fold(0, u64::saturating_add);
        let tables = of(percent, segments);
        self.check(ImportStep::Edges, Need { sorts, tables })
    }

    /// `loops` of the relationships go from a node to itself.
    pub(crate) fn adjacencies(
        &self,
        percent: u64,
        adjacency: u64,
        Counts {
            nodes,
            types,
            edges,
            loops,
        }: Counts,
        sort: &SortPlan,
    ) -> Result<(), LoadError> {
        let bytes = edges.saturating_mul(PAIR_RECORD_ON_DISK);
        let sorts = sorted(sort, bytes, edges, PAIR_KEY);
        // A node has at most a degree row for each type and way, and a row for each type it
        // has a loop of.
        let each_type = nodes.saturating_mul(types);
        let degrees = each_type.saturating_mul(2).min(edges.saturating_mul(2));
        let rows = degrees.saturating_add(each_type.min(loops));
        let raw = adjacency.saturating_add(rows.saturating_mul(DEGREE_ROW));
        let tables = of(percent, raw);
        self.check(ImportStep::Adjacencies, Need { sorts, tables })
    }

    pub(crate) fn pairs(&self, percent: u64, pairs: u64) -> Result<(), LoadError> {
        // A row for each relationship.
        let tables = of(percent, pairs);
        self.check(ImportStep::Pairs, Need { sorts: 0, tables })
    }

    pub(crate) fn publish(&self) -> Result<(), LoadError> {
        let tables = PUBLISH_BYTES;
        self.check(ImportStep::Publish, Need { sorts: 0, tables })
    }

    fn check(&self, step: ImportStep, need: Need) -> Result<(), LoadError> {
        let volume = |folder: &Path, need: u64| VolumeRoom {
            folder: folder.to_owned(),
            need,
            free: (self.free)(folder).ok(),
        };
        let together = same_volume(self.tables, self.sorts);
        let volumes = match together {
            true => vec![(self.tables, need.tables.saturating_add(need.sorts))],
            false => vec![(self.tables, need.tables), (self.sorts, need.sorts)],
        };
        let volumes = volumes.into_iter().filter(|&(_, need)| need > 0);
        let volumes = volumes.map(|(folder, need)| volume(folder, need));
        let room = StepRoom {
            step,
            volumes: volumes.collect(),
        };
        if room.volumes.is_empty() {
            return Ok(());
        }
        (self.tell)(&room);
        let short = |volume: &&VolumeRoom| volume.free.is_some_and(|free| free < volume.need);
        match room.volumes.iter().find(short) {
            Some(volume) if self.required => Err(LoadError::NoRoom {
                step,
                folder: volume.folder.clone(),
                need: volume.need,
                free: volume.free.unwrap_or_default(),
            }),
            _ => Ok(()),
        }
    }
}

/// Where the system cannot say, two folders are taken to be on one volume, which asks for more.
/// Whether the two folders are on one volume, taken to be so where it cannot be found out.
#[cfg(unix)]
#[doc(hidden)]
pub fn same_volume(one: &Path, other: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let volume = |path: &Path| std::fs::metadata(path).map(|data| data.dev());
    match (volume(one), volume(other)) {
        (Ok(one), Ok(other)) => one == other,
        _ => true,
    }
}

#[cfg(not(unix))]
pub fn same_volume(_: &Path, _: &Path) -> bool {
    true
}

#[cfg(test)]
mod tests;
