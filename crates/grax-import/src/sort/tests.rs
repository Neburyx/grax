use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use grax_core::CancellationToken;

use super::index::Index;
use super::*;

/// An empty place for one test's folders.
fn place(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("grax-sort-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

fn files(folder: &Path) -> usize {
    fs::read_dir(folder).map_or(0, |entries| entries.count())
}

fn plan(writers: usize) -> SortPlan {
    SortPlan {
        name: "t",
        writers,
        writer_bytes: 1024,
        max_record: 100,
        block_bytes: 200,
    }
}

fn sorter(folder: &Arc<SortFolder>, writers: usize, cancel: &CancellationToken) -> Sorter {
    let grant = Budget::new(1 << 20).reserve(1 << 20, cancel).unwrap();
    Sorter::new(folder, plan(writers), grant, cancel.clone()).unwrap()
}

type Record = (Vec<u8>, Vec<u8>);

fn read(run: &Run) -> Result<Vec<Record>, SortError> {
    let mut reader = run.reader();
    let mut records = Vec::new();
    while let Some((key, payload)) = reader.next()? {
        records.push((key.to_vec(), payload.to_vec()));
    }
    Ok(records)
}

/// The runs a finished sort reads.
fn runs_of(sorter: Sorter) -> Vec<Run> {
    sorter.finish().unwrap().into_runs()
}

/// Keys that share prefixes, end in zeros, repeat and are empty, and some of the full length.
fn record(i: u32) -> Record {
    let n = i.wrapping_mul(2_654_435_761) % 1000;
    let key = match n % 5 {
        0 => Vec::new(),
        1 => vec![0; (n % 11) as usize],
        2 => format!("same-prefix-{n}").into_bytes(),
        3 => vec![7; 96],
        _ => n.to_be_bytes().to_vec(),
    };
    (key, i.to_be_bytes().to_vec())
}

#[test]
fn runs_are_in_order_and_hold_every_record() {
    let place = place("order");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let sorter = sorter(&folder, 3, &CancellationToken::new());
    std::thread::scope(|scope| {
        for thread in 0..3 {
            let mut writer = sorter.writer().unwrap();
            scope.spawn(move || {
                for i in (thread..900).step_by(3) {
                    let (key, payload) = record(i);
                    writer.push(&key, &payload).unwrap();
                }
                writer.finish().unwrap();
            });
        }
    });
    assert!(matches!(sorter.writer(), Err(SortError::Plan(_))));
    let runs = runs_of(sorter);
    assert!(!runs.is_empty());
    let mut all = Vec::new();
    for run in &runs {
        assert!(run.read_bytes() <= 200);
        let records = read(run).unwrap();
        assert_eq!(records.len() as u64, run.records());
        assert!(records.is_sorted());
        all.extend(records);
    }
    all.sort();
    let mut expected: Vec<Record> = (0..900).map(record).collect();
    expected.sort();
    assert_eq!(all, expected);
    drop(runs);
    assert_eq!(files(folder.path()), 0);
    drop(folder);
    assert!(!place.join("s").exists());
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn a_plan_that_does_not_fit_is_refused_at_the_start() {
    let place = place("plan");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let cancel = CancellationToken::new();
    let budget = Budget::new(4096);
    let refused = budget.reserve(4097, &cancel);
    assert!(matches!(refused, Err(SortError::Budget { .. })));
    let new = |plan: SortPlan| {
        let grant = budget.reserve(4096, &cancel).unwrap();
        Sorter::new(&folder, plan, grant, cancel.clone()).err()
    };
    let small = SortPlan {
        writer_bytes: 300,
        ..plan(1)
    };
    assert!(matches!(new(small), Some(SortError::Budget { .. })));
    assert!(matches!(new(plan(5)), Some(SortError::Budget { .. })));
    assert!(matches!(new(plan(0)), Some(SortError::Plan(_))));
    assert!(new(plan(4)).is_none());
    assert_eq!(budget.free(), 4096);

    // The grant lasts as long as a writer does.
    let grant = budget.reserve(2048, &cancel).unwrap();
    let sorter = Sorter::new(&folder, plan(2), grant, cancel.clone()).unwrap();
    let mut writer = sorter.writer().unwrap();
    assert!(matches!(
        writer.push(&[0; 101], &[]),
        Err(SortError::TooLong { .. })
    ));
    assert!(matches!(sorter.finish(), Err(SortError::Unfinished)));
    assert_eq!(budget.free(), 2048);
    drop(writer);
    assert_eq!(budget.free(), 4096);
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn many_waiters_with_one_failing_and_one_cancelled_all_return() {
    let budget = Budget::new(100);
    let cancel = CancellationToken::new();
    let held = budget.reserve(100, &cancel).unwrap();
    let served = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let stop = CancellationToken::new();
        let (budget_ref, stopped) = (&budget, stop.clone());
        // First in the queue, so that leaving it must wake the next.
        scope.spawn(move || {
            let refused = budget_ref.reserve(100, &stopped);
            assert!(matches!(refused, Err(SortError::Cancelled)));
        });
        while budget.waiting() < 1 {
            std::thread::yield_now();
        }
        for i in 0..16 {
            let (budget, cancel, served) = (&budget, &cancel, &served);
            scope.spawn(move || {
                let mut grant = budget.reserve(30 + i, cancel).unwrap();
                let part = grant.split(10).unwrap();
                served.fetch_add(1, Ordering::Relaxed);
                // One user gives up half way, with its parts.
                let fails = move || -> Result<(), ()> {
                    let _held = (grant, part);
                    if i == 7 {
                        return Err(());
                    }
                    Ok(())
                };
                assert_eq!(fails().is_err(), i == 7);
            });
        }
        while budget.waiting() < 17 {
            std::thread::yield_now();
        }
        stop.cancel();
        drop(held);
    });
    assert_eq!(served.load(Ordering::Relaxed), 16);
    assert_eq!(budget.free(), 100);
}

#[test]
fn a_writer_that_panics_takes_its_runs_along() {
    let place = place("panic");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let sorter = sorter(&folder, 2, &CancellationToken::new());
    let mut good = sorter.writer().unwrap();
    good.push(b"kept", b"").unwrap();
    good.finish().unwrap();
    let mut bad = sorter.writer().unwrap();
    let inside = folder.path().to_owned();
    let joined = std::thread::spawn(move || {
        for i in 0..200 {
            bad.push(&record(i).0, &[]).unwrap();
        }
        assert!(files(&inside) > 2);
        panic!("a writer fails");
    })
    .join();
    let panic = joined.unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"a writer fails"));
    assert_eq!(files(folder.path()), 1);
    assert!(matches!(sorter.finish(), Err(SortError::Unfinished)));
    assert_eq!(files(folder.path()), 0);
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn cancel_stops_a_writer_and_leaves_nothing() {
    let place = place("cancel");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let cancel = CancellationToken::new();
    let sorter = sorter(&folder, 1, &cancel);
    let mut writer = sorter.writer().unwrap();
    for i in 0..200 {
        writer.push(&record(i).0, &[]).unwrap();
    }
    cancel.cancel();
    assert!(matches!(writer.push(b"a", b""), Err(SortError::Cancelled)));
    assert!(matches!(writer.finish(), Err(SortError::Cancelled)));
    assert_eq!(files(folder.path()), 0);
    assert!(matches!(sorter.finish(), Err(SortError::Cancelled)));
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn two_loads_side_by_side_remove_only_their_own() {
    let place = place("two");
    let (one, two) = (place.join("one"), place.join("two"));
    let folders = [&one, &two].map(|path| SortFolder::create(path).unwrap());
    assert!(matches!(
        SortFolder::create(&one),
        Err(SortError::Io { .. })
    ));
    let [first, second] = folders.each_ref().map(|folder| {
        let sorter = sorter(folder, 1, &CancellationToken::new());
        let mut writer = sorter.writer().unwrap();
        writer.push(b"k", b"v").unwrap();
        writer.finish().unwrap();
        runs_of(sorter)
    });
    fs::write(one.join("foreign"), b"x").unwrap();
    drop(first);
    let [folder_one, folder_two] = folders;
    drop(folder_one);
    assert_eq!(files(&one), 1);
    assert_eq!(read(&second[0]).unwrap(), [(b"k".to_vec(), b"v".to_vec())]);
    drop((second, folder_two));
    assert!(!two.exists() && one.join("foreign").exists());
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn damaged_and_short_files_are_found() {
    let place = place("damage");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let sorter = sorter(&folder, 1, &CancellationToken::new());
    let mut writer = sorter.writer().unwrap();
    for i in 0..20 {
        writer.push(&i.to_string().into_bytes(), &[1; 30]).unwrap();
    }
    writer.finish().unwrap();
    let run = runs_of(sorter).remove(0);
    let whole = fs::read(run.path()).unwrap();
    let block = 16 + u32::from_le_bytes(*whole.first_chunk().unwrap()) as usize;
    let mut flipped = whole.clone();
    flipped[20] ^= 1;
    let cases: [(&[u8], &str); 4] = [
        (&whole[..block], "shorter"),
        (&whole[..whole.len() - 1], "shorter"),
        (&[], "shorter"),
        (&flipped, "checksum"),
    ];
    for (bytes, what) in cases {
        fs::write(run.path(), bytes).unwrap();
        let error = read(&run).unwrap_err().to_string();
        assert!(error.contains(what), "{error}");
    }
    fs::remove_dir_all(place).unwrap();
}

/// A disk with room for a few bytes.
struct Full(fs::File, usize);

impl Write for Full {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.1 {
            return Err(io::ErrorKind::StorageFull.into());
        }
        self.1 -= bytes.len();
        self.0.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_full_disk_is_said_and_leaves_nothing() {
    let place = place("full");
    let full = SortFolder::with_output(
        &place.join("s"),
        Box::new(|path| Ok(Box::new(Full(fs::File::create_new(path)?, 500)) as _)),
    )
    .unwrap();
    let sorter = sorter(&full, 1, &CancellationToken::new());
    let mut writer = sorter.writer().unwrap();
    let error = (0..200)
        .try_for_each(|i| writer.push(&record(i).0, &[0; 4]))
        .unwrap_err();
    assert!(matches!(&error, SortError::Io { source, .. }
        if source.kind() == io::ErrorKind::StorageFull));
    assert!(error.to_string().contains("t-0.run"), "{error}");
    assert_eq!(files(full.path()), 0);
    drop(writer);
    drop((sorter, full));
    assert!(!place.join("s").exists());
    fs::remove_dir_all(place).unwrap();
}

/// Cancels at the flush that ends a run.
struct AtFlush(CancellationToken);

impl Write for AtFlush {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.cancel();
        Ok(())
    }
}

#[test]
fn a_cancel_during_the_last_flush_is_seen() {
    let place = place("flush");
    let cancel = CancellationToken::new();
    let at_flush = cancel.clone();
    let folder = SortFolder::with_output(
        &place.join("s"),
        Box::new(move |_| Ok(Box::new(AtFlush(at_flush.clone())) as _)),
    )
    .unwrap();
    let sorter = sorter(&folder, 1, &cancel);
    let mut writer = sorter.writer().unwrap();
    writer.push(b"k", b"v").unwrap();
    assert!(matches!(writer.finish(), Err(SortError::Cancelled)));
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn waiters_are_served_in_the_order_they_came() {
    let budget = Budget::new(100);
    let cancel = CancellationToken::new();
    let held = budget.reserve(60, &cancel).unwrap();
    let served = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        // The second and fourth would fit at once, and must not pass the first. No two that
        // follow each other fit together, so they note themselves in the order served.
        for (i, bytes) in [100, 10, 100, 20].into_iter().enumerate() {
            let (budget, cancel, served) = (&budget, &cancel, &served);
            scope.spawn(move || {
                let grant = budget.reserve(bytes, cancel).unwrap();
                served.lock().unwrap().push(i);
                drop(grant);
            });
            while budget.waiting() <= i && served.lock().unwrap().is_empty() {
                std::thread::yield_now();
            }
        }
        assert_eq!(budget.waiting(), 4);
        drop(held);
    });
    assert_eq!(served.into_inner().unwrap(), [0, 1, 2, 3]);
}

#[test]
fn a_cancelled_head_wakes_the_next_while_nothing_is_given_back() {
    let budget = Budget::new(100);
    let (head, rest) = (CancellationToken::new(), CancellationToken::new());
    let _held = budget.reserve(60, &rest).unwrap();
    let (served, seen) = mpsc::channel();
    for (bytes, cancel) in [(100, head.clone()), (30, rest)] {
        let (other, served, waiting) = (budget.clone(), served.clone(), budget.waiting());
        std::thread::spawn(move || {
            let grant = other.reserve(bytes, &cancel);
            served.send(grant.map(|grant| grant.bytes())).unwrap();
        });
        let deadline = Instant::now() + Duration::from_secs(60);
        while budget.waiting() <= waiting {
            assert!(Instant::now() < deadline, "{bytes} bytes never waited");
            std::thread::yield_now();
        }
    }
    head.cancel();
    let next = || seen.recv_timeout(Duration::from_secs(60)).unwrap();
    let results = [next(), next()];
    assert!(results.iter().any(|r| matches!(r, Ok(30))));
    assert!(results
        .iter()
        .any(|r| matches!(r, Err(SortError::Cancelled))));
}

/// One run of blocks that all have the same size.
fn even_run(folder: &Arc<SortFolder>) -> Run {
    let sorter = sorter(folder, 1, &CancellationToken::new());
    let mut writer = sorter.writer().unwrap();
    for i in 0..15u32 {
        writer.push(&i.to_be_bytes(), &[1; 30]).unwrap();
    }
    writer.finish().unwrap();
    runs_of(sorter).remove(0)
}

#[test]
fn a_reader_stays_failed_after_an_error() {
    let place = place("failed");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let run = even_run(&folder);
    let whole = fs::read(run.path()).unwrap();
    let block = 16 + u32::from_le_bytes(*whole.first_chunk().unwrap()) as usize;
    for at in [20, block + 20, 2 * block] {
        let mut bytes = whole.clone();
        bytes[at] ^= 1;
        fs::write(run.path(), bytes).unwrap();
        let mut reader = run.reader();
        while reader.next().is_ok_and(|record| record.is_some()) {}
        assert_eq!(reader.current(), (&[][..], &[][..]));
        fs::write(run.path(), &whole).unwrap();
        for _ in 0..2 {
            assert!(matches!(reader.next(), Err(SortError::Damaged { .. })));
        }
    }
    drop(run);
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn moved_blocks_and_bytes_after_the_last_are_found() {
    let place = place("moved");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let (run, other) = (even_run(&folder), even_run(&folder));
    let whole = fs::read(run.path()).unwrap();
    let block = 16 + u32::from_le_bytes(*whole.first_chunk().unwrap()) as usize;
    // The same records at the same place of another run.
    let foreign = fs::read(other.path()).unwrap();
    let (first, rest) = whole.split_at(block);
    let (second, last) = rest.split_at(block);
    assert!(read(&run).is_ok() && !last.is_empty());
    let cases = [
        ([second, first, last].concat(), "checksum"),
        ([first, first, last].concat(), "checksum"),
        ([&foreign[..block], second, last].concat(), "checksum"),
        ([&whole[..], b"x"].concat(), "does not end"),
    ];
    for (bytes, what) in cases {
        fs::write(run.path(), bytes).unwrap();
        let error = read(&run).unwrap_err().to_string();
        assert!(error.contains(what), "{error}");
    }
    drop((run, other));
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn a_folder_is_absolute_and_a_name_cannot_leave_it() {
    let relative = format!("grax-sort-{}-relative", std::process::id());
    let folder = SortFolder::create(Path::new(&relative)).unwrap();
    assert!(folder.path().is_absolute() && folder.path().ends_with(&relative));
    let cancel = CancellationToken::new();
    for name in ["", "../t", "a/b", "a\\b", "t.x"] {
        let grant = Budget::new(4096).reserve(4096, &cancel).unwrap();
        let plan = SortPlan { name, ..plan(1) };
        let refused = Sorter::new(&folder, plan, grant, cancel.clone());
        assert!(matches!(refused, Err(SortError::Plan(_))), "{name}");
    }
}

fn scoped(count: usize, work: &(dyn Fn() + Sync)) {
    std::thread::scope(|scope| {
        for _ in 0..count {
            scope.spawn(work);
        }
    });
}

/// Sorts `records` with `writers` threads, which have room for an index that tells something.
fn sorted(
    folder: &Arc<SortFolder>,
    writers: usize,
    block_bytes: usize,
    records: &[Record],
) -> Sorted {
    let cancel = CancellationToken::new();
    let plan = SortPlan {
        writer_bytes: 16 << 10,
        block_bytes,
        ..plan(writers)
    };
    let grant = Budget::new(plan.bytes())
        .reserve(plan.bytes(), &cancel)
        .unwrap();
    let sorter = Sorter::new(folder, plan, grant, cancel).unwrap();
    fill(&sorter, writers, records);
    sorter.finish_on(&scoped).unwrap()
}

fn fill(sorter: &Sorter, writers: usize, records: &[Record]) {
    std::thread::scope(|scope| {
        for thread in 0..writers {
            let mut writer = sorter.writer().unwrap();
            scope.spawn(move || {
                for (key, payload) in records.iter().skip(thread).step_by(writers) {
                    writer.push(key, payload).unwrap();
                }
                writer.finish().unwrap();
            });
        }
    });
}

fn drain(mut merge: Merge<'_>) -> Result<Vec<Record>, SortError> {
    let mut records = Vec::new();
    while let Some((key, payload)) = merge.next()? {
        records.push((key.to_vec(), payload.to_vec()));
    }
    Ok(records)
}

/// The ranges between the cuts, each read by a thread of its own.
fn ranges(sorted: &Sorted, cuts: &[Vec<u8>]) -> Vec<Vec<Record>> {
    let ends: Vec<_> = std::iter::once(None)
        .chain(cuts.iter().map(|cut| Some(cut.as_slice())))
        .chain([None])
        .collect();
    std::thread::scope(|scope| {
        let threads: Vec<_> = ends
            .windows(2)
            .map(|ends| scope.spawn(|| drain(sorted.range(ends[0], ends[1]).unwrap()).unwrap()))
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).collect()
    })
}

#[test]
fn ranges_hold_every_record_once_and_in_order() {
    let place = place("ranges");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let records: Vec<Record> = (0..3000).map(record).collect();
    let mut expected = records.clone();
    expected.sort();
    // Far more runs than one merge reads, so passes come first.
    let sorted = sorted(&folder, 4, 4096, &records);
    assert!(files(folder.path()) <= 2);
    assert_eq!(sorted.records(), 3000);
    assert_eq!(drain(sorted.range(None, None).unwrap()).unwrap(), expected);
    let cuts = sorted.boundaries(4);
    assert!(!cuts.is_empty() && cuts.len() < 4 && cuts.is_sorted());
    let parts = ranges(&sorted, &cuts);
    for (cut, pair) in cuts.iter().zip(parts.windows(2)) {
        assert!(pair[0].iter().all(|(key, _)| key < cut));
        assert!(pair[1].iter().all(|(key, _)| key >= cut));
    }
    assert_eq!(parts.concat(), expected);

    // Keys that are there or not, at every place among the blocks.
    let edges = [&[][..], &[0], &[0; 11], b"same-prefix-", &[7; 96], &[255]];
    for from in edges {
        for to in edges {
            let part = drain(sorted.range(Some(from), Some(to)).unwrap()).unwrap();
            let within = |(key, _): &&Record| key.as_slice() >= from && key.as_slice() < to;
            assert!(part.iter().eq(expected.iter().filter(within)));
        }
    }
    drop(sorted);
    assert_eq!(files(folder.path()), 0);
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn ranges_are_of_like_size_and_cut_another_sort_alike() {
    let place = place("alike");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let records: Vec<Record> = (0u32..2000)
        .map(|i| (i.wrapping_mul(2_654_435_761).to_be_bytes().to_vec(), vec![]))
        .collect();
    let one = sorted(&folder, 4, 512, &records);
    let cuts = one.boundaries(4);
    assert_eq!(cuts.len(), 3);
    for part in ranges(&one, &cuts) {
        assert!((250..1000).contains(&part.len()), "{}", part.len());
    }
    let other = sorted(&folder, 4, 512, &records[..500]);
    let mut expected = records[..500].to_vec();
    expected.sort();
    for (i, part) in ranges(&other, &cuts).into_iter().enumerate() {
        let within = |(key, _): &&Record| {
            (i == 0 || *key >= cuts[i - 1]) && cuts.get(i).is_none_or(|cut| key < cut)
        };
        assert!(part.iter().eq(expected.iter().filter(within)), "range {i}");
    }
    let empty = sorted(&folder, 1, 512, &[]);
    assert!(empty.boundaries(4).is_empty());
    assert!(drain(empty.range(None, None).unwrap()).unwrap().is_empty());

    let held: Vec<_> = (0..4).map(|_| one.range(None, None).unwrap()).collect();
    assert!(matches!(one.range(None, None), Err(SortError::Plan(_))));
    drop(held);
    assert!(one.range(None, None).is_ok());
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn a_merge_that_fails_or_is_cancelled_leaves_nothing() {
    let place = place("merge-fails");
    let full = Arc::new(AtomicBool::new(false));
    let disk = Arc::clone(&full);
    let folder = SortFolder::with_output(
        &place.join("s"),
        Box::new(move |path| {
            let room = if disk.load(Ordering::Relaxed) {
                0
            } else {
                usize::MAX
            };
            Ok(Box::new(Full(fs::File::create_new(path)?, room)) as _)
        }),
    )
    .unwrap();
    let records: Vec<Record> = (0..600).map(record).collect();
    let budget = Budget::new(1 << 20);
    for cancelled in [false, true] {
        let cancel = CancellationToken::new();
        let grant = budget.reserve(4096, &cancel).unwrap();
        let sorter = Sorter::new(&folder, plan(4), grant, cancel.clone()).unwrap();
        fill(&sorter, 4, &records);
        if cancelled {
            cancel.cancel();
        } else {
            full.store(true, Ordering::Relaxed);
        }
        match sorter.finish_on(&scoped).err() {
            Some(SortError::Cancelled) => assert!(cancelled),
            Some(SortError::Io { .. }) => assert!(!cancelled),
            other => panic!("{other:?}"),
        }
        full.store(false, Ordering::Relaxed);
        assert_eq!(files(folder.path()), 0);
        assert_eq!(budget.free(), 1 << 20);
    }

    let cancel = CancellationToken::new();
    let sorter = sorter(&folder, 1, &cancel);
    let many: Vec<Record> = (0..5000).map(record).collect();
    fill(&sorter, 1, &many);
    let sorted = sorter.finish().unwrap();
    let mut merge = sorted.range(None, None).unwrap();
    assert!(merge.next().unwrap().is_some());
    cancel.cancel();
    let error = loop {
        match merge.next() {
            Ok(record) => assert!(record.is_some(), "read to the end"),
            Err(error) => break error,
        }
    };
    assert!(matches!(error, SortError::Cancelled));
    fs::remove_dir_all(place).unwrap();
}

/// Records of one length, so that `plan(1)` puts 31 in a run.
fn numbered(count: u32) -> Vec<Record> {
    (0..count)
        .map(|i| (i.to_be_bytes().to_vec(), vec![1; 4]))
        .collect()
}

#[test]
fn a_lent_thread_that_panics_cannot_lose_records() {
    let place = place("lent");
    let armed = Arc::new(AtomicBool::new(false));
    let panics = Arc::clone(&armed);
    let folder = SortFolder::with_output(
        &place.join("s"),
        Box::new(move |path| {
            assert!(!panics.swap(false, Ordering::Relaxed), "a merge fails");
            Ok(Box::new(fs::File::create_new(path)?) as _)
        }),
    )
    .unwrap();
    let sorter = sorter(&folder, 1, &CancellationToken::new());
    fill(&sorter, 1, &numbered(400));
    armed.store(true, Ordering::Relaxed);
    let swallowing = |_, work: &(dyn Fn() + Sync)| {
        std::thread::scope(|scope| assert!(scope.spawn(work).join().is_err()));
    };
    let refused = sorter.finish_on(&swallowing);
    assert!(matches!(refused, Err(SortError::Unfinished)));
    assert_eq!(files(folder.path()), 0);
    fs::remove_dir_all(place).unwrap();
}

/// A run file that cancels, once armed, when it is flushed.
struct CancelAtFlush(fs::File, Arc<AtomicBool>, CancellationToken);

impl Write for CancelAtFlush {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.1.load(Ordering::Relaxed) {
            self.2.cancel();
        }
        Ok(())
    }
}

#[test]
fn a_cancel_during_the_last_merge_flush_is_seen() {
    let place = place("last-flush");
    let armed = Arc::new(AtomicBool::new(false));
    let cancel = CancellationToken::new();
    let (on, stop) = (Arc::clone(&armed), cancel.clone());
    let folder = SortFolder::with_output(
        &place.join("s"),
        Box::new(move |path| {
            let file = fs::File::create_new(path)?;
            Ok(Box::new(CancelAtFlush(file, Arc::clone(&on), stop.clone())) as _)
        }),
    )
    .unwrap();
    let sorter = sorter(&folder, 1, &cancel);
    // Four runs, one more than a merge reads: one group, and so one flush.
    fill(&sorter, 1, &numbered(100));
    assert_eq!(files(folder.path()), 4);
    armed.store(true, Ordering::Relaxed);
    assert!(matches!(sorter.finish(), Err(SortError::Cancelled)));
    assert_eq!(files(folder.path()), 0);
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn indexes_of_long_keys_stay_within_their_share() {
    let place = place("long-keys");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let cancel = CancellationToken::new();
    let plan = SortPlan {
        writer_bytes: 4096,
        max_record: 300,
        block_bytes: 320,
        ..plan(1)
    };
    // A share of 256 bytes, which one key of 300 is more than.
    for length in [60, 300] {
        for count in [100u32, 2000] {
            let grant = Budget::new(4096).reserve(4096, &cancel).unwrap();
            let sorter = Sorter::new(&folder, plan, grant, cancel.clone()).unwrap();
            let records: Vec<Record> = (0..count)
                .map(|i| {
                    let mut key = i.to_be_bytes().to_vec();
                    key.resize(length, 0);
                    (key, Vec::new())
                })
                .collect();
            fill(&sorter, 1, &records);
            let sorted = sorter.finish().unwrap();
            assert_eq!(drain(sorted.range(None, None).unwrap()).unwrap(), records);
            let from = &records[records.len() / 2].0;
            let half = drain(sorted.range(Some(from), None).unwrap()).unwrap();
            assert_eq!(half, records[records.len() / 2..]);
            let held: usize = sorted.into_runs().iter().map(|run| run.index.bytes()).sum();
            assert!(
                held <= 256,
                "{held} bytes of index for {count} keys of {length}"
            );
        }
    }
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn no_range_is_empty_where_a_cut_exists() {
    let place = place("cuts");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let plan = SortPlan {
        writer_bytes: 8192,
        block_bytes: 120,
        ..plan(1)
    };
    // One record a block.
    for (first, second) in [(6, 4), (4, 6), (9, 1), (1, 9)] {
        let cancel = CancellationToken::new();
        let grant = Budget::new(8192).reserve(8192, &cancel).unwrap();
        let sorter = Sorter::new(&folder, plan, grant, cancel).unwrap();
        let records: Vec<Record> = [
            vec![(b"a".to_vec(), vec![0; 90]); first],
            vec![(b"b".to_vec(), vec![0; 90]); second],
        ]
        .concat();
        fill(&sorter, 1, &records);
        let sorted = sorter.finish().unwrap();
        for ranges in [2, 4] {
            assert_eq!(sorted.boundaries(ranges), [b"b"], "{first} and {second}");
        }
    }
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn merges_read_in_the_memory_the_writers_had() {
    let place = place("memory");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let records: Vec<Record> = (0..3000).map(record).collect();
    let cancel = CancellationToken::new();
    // Three writers planned, and only two used: a third arena is made when first needed.
    for writers in [3, 2] {
        let grant = Budget::new(1 << 20).reserve(3072, &cancel).unwrap();
        let sorter = Sorter::new(&folder, plan(3), grant, cancel.clone()).unwrap();
        fill(&sorter, writers, &records);
        let sorted = sorter.finish_on(&scoped).unwrap();
        let after_passes = sorted.spare_arenas();
        // A pass may run more threads than there were writers, up to the plan.
        assert!((writers..=3).contains(&after_passes.len()));
        let open: Vec<_> = (0..3).map(|_| sorted.range(None, None).unwrap()).collect();
        assert!(sorted.spare_arenas().is_empty());
        drop(open);
        let after_ranges = sorted.spare_arenas();
        assert_eq!(after_ranges.len(), 3);
        assert!(after_passes
            .iter()
            .all(|arena| after_ranges.contains(arena)));
        drop(sorted.range(None, None).unwrap());
        assert_eq!(sorted.spare_arenas(), after_ranges);
    }
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn an_entry_that_does_not_fit_is_left_out_before_memory_is_taken() {
    let mut index = Index::new();
    for block in 0..4 {
        index.offer(block, block, block, &[block as u8; 40 << 10], 64 << 10);
        assert!(index.bytes() <= 64 << 10, "{} bytes", index.bytes());
    }
    let kept: Vec<_> = index.keys().map(|(key, _)| key[0]).collect();
    assert_eq!(kept, [0]);
}

#[test]
fn each_cut_shares_out_what_the_ones_before_left() {
    let place = place("shares");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let plan = SortPlan {
        writer_bytes: 64 << 10,
        block_bytes: 120,
        // Four ranges are read at once.
        ..plan(4)
    };
    let cancel = CancellationToken::new();
    let grant = Budget::new(256 << 10).reserve(256 << 10, &cancel).unwrap();
    let sorter = Sorter::new(&folder, plan, grant, cancel).unwrap();
    // One record a block: one key 60 times, then 40 others.
    let records: Vec<Record> = (0..100)
        .map(|i| {
            let key = if i < 60 { "a".into() } else { format!("b{i}") };
            (key.into_bytes(), vec![0; 90])
        })
        .collect();
    fill(&sorter, 1, &records);
    let sorted = sorter.finish().unwrap();
    let sizes: Vec<_> = ranges(&sorted, &sorted.boundaries(4))
        .iter()
        .map(Vec::len)
        .collect();
    assert_eq!(sizes, [60, 13, 14, 13]);
    fs::remove_dir_all(place).unwrap();
}

#[test]
fn a_sort_says_when_its_runs_need_merging_first() {
    let place = place("pass");
    let folder = SortFolder::create(&place.join("s")).unwrap();
    let sorter = sorter(&folder, 1, &CancellationToken::new());
    assert_eq!(sorter.needs_pass(), None);
    let mut writer = sorter.writer().unwrap();
    for i in 0..900 {
        let (key, payload) = record(i);
        writer.push(&key, &payload).unwrap();
    }
    writer.finish().unwrap();
    assert_eq!(sorter.needs_pass(), Some("t"));
    drop(sorter);
    fs::remove_dir_all(place).unwrap();
}
