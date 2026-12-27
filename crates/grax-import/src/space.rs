//! What a step of an import needs on disk, from what has been counted by then, and whether
//! there is room for it. All of it is estimate: it is there to stop an import early, and the
//! write that meets a full disk is still what settles it.

use std::io;
use std::path::{Path, PathBuf};

use crate::join::ENTRY_BYTES;
use crate::load::LoadError;
use crate::runs::{ADJACENCY_RECORD_ON_DISK, PAIR_RECORD_ON_DISK};
use crate::sort::{BLOCK_BYTES, MAX_FAN_IN};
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

/// The room for new sorts of `bytes` in all, the largest of `largest`, each written by writers
/// of `writer` bytes: a sort of more runs than one merge reads is merged into a copy first.
fn with_copy(bytes: u64, largest: u64, writer: usize) -> u64 {
    let writer = writer.max(1) as u64;
    let merged = (writer / BLOCK_BYTES as u64).clamp(2, MAX_FAN_IN as u64);
    match largest / writer > merged {
        true => bytes.saturating_add(largest),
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
    /// The ends of `edges` relationships are resolved.
    pub(crate) fn joins(&self, edges: u64, writer: usize) -> Result<(), LoadError> {
        let resolved = edges.saturating_mul(2 * ENTRY_BYTES as u64 + 1);
        let sorts = with_copy(resolved, resolved, writer);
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
        writer: usize,
    ) -> Result<(), LoadError> {
        // A sort of either way round.
        let each = edges.saturating_mul(ADJACENCY_RECORD_ON_DISK);
        let sorts = with_copy(each.saturating_mul(2), each, writer);
        let tables = of(percent, segments);
        self.check(ImportStep::Edges, Need { sorts, tables })
    }

    pub(crate) fn adjacencies(
        &self,
        percent: u64,
        edges: u64,
        adjacency: u64,
        degrees: u64,
        writer: usize,
    ) -> Result<(), LoadError> {
        let pairs = edges.saturating_mul(PAIR_RECORD_ON_DISK);
        let sorts = with_copy(pairs, pairs, writer);
        let degrees = degrees.min(edges.saturating_mul(2));
        let raw = adjacency.saturating_add(degrees.saturating_mul(DEGREE_ROW));
        let tables = of(percent, raw);
        self.check(ImportStep::Adjacencies, Need { sorts, tables })
    }

    pub(crate) fn pairs(&self, percent: u64, pairs: u64) -> Result<(), LoadError> {
        // Each is read into a row for either way round.
        let tables = of(percent, pairs.saturating_mul(2));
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
#[cfg(unix)]
fn same_volume(one: &Path, other: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let volume = |path: &Path| std::fs::metadata(path).map(|data| data.dev());
    match (volume(one), volume(other)) {
        (Ok(one), Ok(other)) => one == other,
        _ => true,
    }
}

#[cfg(not(unix))]
fn same_volume(_: &Path, _: &Path) -> bool {
    true
}
