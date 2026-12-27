//! `grax import`: the arguments, what is checked before anything is made, and the run with its
//! progress and report. The load itself is `grax_import::import`.

mod arguments;
mod machine;

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::Arc;
use std::time::{Duration, Instant};

use grax_core::CancellationToken;
use grax_import::{
    check_read_twice, import, same_volume, GroupKind, ImportCounts, ImportReport, ImportSettings,
    ImportStep, LoadError, Options, Source, Spaces, StepRoom,
};

use crate::{Interrupt, OutputSink, SigintInstaller};
use arguments::{Command, Group};
use grax_storage::bulk_work_folder;

/// Between two lines of progress within a step.
const PROGRESS: Duration = Duration::from_secs(5);
/// The text a thread reads at once, and what it takes when a thread has little memory.
const PIECE: usize = 32 << 20;
const SMALL_PIECE: usize = 4 << 20;
/// Below this much memory a thread, the small pieces are taken.
const MEMORY_FOR_PIECE: usize = 512 << 20;

pub(crate) fn execute(
    args: Vec<OsString>,
    out: &mut dyn OutputSink,
    install_sigint: SigintInstaller<'_>,
) -> ExitCode {
    let command = match arguments::parse(args) {
        Ok(command) => command,
        Err(what) => {
            out.write_line_err(&format!("error: {what}"));
            out.write_err_raw(arguments::USAGE);
            return ExitCode::FAILURE;
        }
    };
    match run(command, out, install_sigint, machine::free_bytes) {
        Ok(()) => ExitCode::SUCCESS,
        Err(what) => {
            out.write_line_err(&format!("error: {what}"));
            ExitCode::FAILURE
        }
    }
}

enum Event {
    Step(ImportStep),
    Room(StepRoom),
}

fn run(
    mut command: Command,
    out: &mut dyn OutputSink,
    install_sigint: SigintInstaller<'_>,
    free: fn(&Path) -> io::Result<u64>,
) -> Result<(), String> {
    let database = &command.database.clone();
    let work = bulk_work_folder(database);
    if database.symlink_metadata().is_ok() {
        return Err(format!(
            "{} already exists; import only makes new databases",
            database.display()
        ));
    }
    if work.symlink_metadata().is_ok() {
        return Err(format!(
            "{} is already there, and the import does not know what it holds",
            work.display()
        ));
    }
    // Once: a link that is moved later moves nothing of this import.
    if let Some(temp) = &mut command.temp {
        *temp =
            std::fs::canonicalize(&temp).map_err(|error| format!("{}: {error}", temp.display()))?;
    }
    // Before any header is read.
    if command
        .skip
        .as_ref()
        .is_some_and(|skip| skip.duplicate_nodes)
    {
        for path in command.nodes.iter().flat_map(|group| &group.files) {
            check_read_twice(path).map_err(|error| error.to_string())?;
        }
    }
    let node_bytes = input_bytes(&command.nodes)?;
    let relationship_bytes = input_bytes(&command.relationships)?;
    let threads = match command.threads {
        Some(threads) => threads,
        None => std::thread::available_parallelism().map_or(1, usize::from),
    };
    let memory = match command.memory {
        Some(memory) => memory,
        None => machine::default_memory()
            .ok_or("how much memory this machine has cannot be found out: give --memory")?,
    };
    let piece_bytes = match memory / threads < MEMORY_FOR_PIECE {
        true => SMALL_PIECE,
        false => PIECE,
    };
    enough_open_files(node_bytes, relationship_bytes, piece_bytes)?;
    let options = Options {
        piece_bytes,
        ..command.marks
    };
    let mut spaces = Spaces::default();
    let mut open = |files: &[PathBuf], kind| {
        let source = Source::open(files.to_vec(), kind, options, &mut spaces);
        source.map_err(|error| error.to_string())
    };
    let nodes = command.nodes.iter().map(|group| {
        let labels = group.names.clone();
        open(&group.files, GroupKind::Nodes { labels })
    });
    let nodes = nodes.collect::<Result<Vec<_>, _>>()?;
    let relationships = command.relationships.iter().map(|group| {
        let rel_type = group.names.first().cloned();
        open(&group.files, GroupKind::Relationships { rel_type })
    });
    let relationships = relationships.collect::<Result<Vec<_>, _>>()?;
    let cancel = CancellationToken::new();
    let counts = ImportCounts::default();
    // Before anything is written, which may wait for a reader that never comes.
    install_sigint(interrupts(cancel.clone(), &command, &counts))?;
    out.write_line_err(&chosen(&command, threads, memory));
    warn_of_room(&command, node_bytes, relationship_bytes, out);
    let started = Instant::now();
    let (events, told) = mpsc::channel();
    let importing = {
        let (cancel, database) = (cancel.clone(), database.clone());
        let counts = ImportCounts {
            nodes: Arc::clone(&counts.nodes),
            relationships: Arc::clone(&counts.relationships),
            published: Arc::clone(&counts.published),
            database_made: Arc::clone(&counts.database_made),
            sorts_made: Arc::clone(&counts.sorts_made),
            report_made: Arc::clone(&counts.report_made),
        };
        // Named for the panic hook, and given the stack of a thread that works on a database.
        std::thread::Builder::new()
            .name("grax-import".to_owned())
            .stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)
            .spawn(move || {
                let progress = |step| {
                    let _ = events.send(Event::Step(step));
                };
                let room = |room: &StepRoom| {
                    let _ = events.send(Event::Room(room.clone()));
                };
                let settings = ImportSettings {
                    memory,
                    threads,
                    cancel: &cancel,
                    progress: &progress,
                    counts: &counts,
                    temp: command.temp.as_deref(),
                    free: &free,
                    room: &room,
                    require_room: command.space_check,
                    skip: command.skip.as_ref(),
                };
                let indexes = &command.indexes;
                import(&database, nodes, relationships, &spaces, indexes, &settings)
            })
            .map_err(|error| format!("no thread for the import: {error}"))?
    };
    watch(&told, &counts, started, out);
    let report = importing.join();
    let report = report.map_err(|_| "the import stopped unexpectedly".to_owned())?;
    let report = report.map_err(|error| explained(&error))?;
    if cancel.is_cancelled() {
        out.write_line_err("the database was complete before the import could be cancelled");
    }
    let written = print_report(database, &report, threads, started.elapsed(), out);
    written.map_err(|error| {
        for left in left_in_place(&report) {
            out.write_line_err(&left);
        }
        if let Some(skipped) = &report.skipped {
            let listed = skipped.report.display();
            out.write_line_err(&format!("note: the rows left out are listed in {listed}"));
        }
        format!("the database is complete; its report is not: {error}")
    })
}

fn left_in_place(report: &ImportReport) -> impl Iterator<Item = String> + '_ {
    let left = [&report.work_folder_left, &report.sort_folder_left];
    let left = left.into_iter().flatten();
    left.map(|left| format!("note: left in place: {}", left.display()))
}

fn explained(error: &LoadError) -> String {
    let no_room = match error {
        LoadError::Left { error, .. } => matches!(**error, LoadError::NoRoom { .. }),
        error => matches!(error, LoadError::NoRoom { .. }),
    };
    match no_room {
        true => format!("{error}\n(--no-space-check goes on where this estimate says no)"),
        false => error.to_string(),
    }
}

/// The import ends by opening what it wrote, which it could not under a low limit, after all the
/// work. The estimate: two table files for each piece of the node files, one for every 8 MiB of
/// input, and a spare.
fn enough_open_files(nodes: u64, relationships: u64, piece: usize) -> Result<(), String> {
    let pieces = nodes / piece as u64;
    let need = 512 + 2 * pieces + nodes.saturating_add(relationships) / (8 << 20);
    match grax_storage::open_file_limits() {
        Some((soft, hard)) if soft < need => Err(too_few_files(need, soft, hard)),
        _ => Ok(()),
    }
}

fn too_few_files(need: u64, soft: u64, hard: Option<u64>) -> String {
    let why = match hard == Some(soft) {
        true => "which is its hard limit: raise it (`ulimit -n`)".to_owned(),
        false => format!("and the limit could not be raised above {soft}"),
    };
    format!("the import may need {need} open files and this process may have only {soft}, {why}")
}

/// What was chosen, so that a wrong guess of the machine is seen.
fn chosen(command: &Command, threads: usize, memory: usize) -> String {
    let mut line = format!("{threads} threads, {} of memory", size(memory as u64));
    if let Some(temp) = &command.temp {
        line += &format!(", sort files below {}", temp.display());
    }
    if !command.space_check {
        line += ", room is not checked";
    }
    line
}

/// `path` with `suffix` added to its last name.
fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

/// The bytes of the files of `groups`, each of which must be there and readable.
fn input_bytes(groups: &[Group]) -> Result<u64, String> {
    let mut bytes = 0u64;
    for path in groups.iter().flat_map(|group| &group.files) {
        let failed = |error: io::Error| format!("{}: {error}", path.display());
        let data = std::fs::metadata(path).map_err(failed)?;
        if data.is_dir() {
            return Err(format!("{} is a folder", path.display()));
        }
        // Opening anything else, such as a pipe, could wait for its writer.
        if data.is_file() {
            std::fs::File::open(path).map_err(failed)?;
            bytes = bytes.saturating_add(data.len());
        }
    }
    Ok(bytes)
}

/// The first steps cannot be told apart from the files alone, so little room is only said.
fn warn_of_room(command: &Command, nodes: u64, relationships: u64, out: &mut dyn OutputSink) {
    let parent = command.database.parent();
    let parent = parent.filter(|parent| !parent.as_os_str().is_empty());
    // Assumed, until measured: the tables of the nodes take 0.6 of their files, and the sorts
    // up to the node files or one and a half times the relationship files.
    let tables = (nodes / 10).saturating_mul(6);
    let sorts = nodes.max(relationships.saturating_add(relationships / 2));
    let parent = parent.unwrap_or(Path::new("."));
    let places = match &command.temp {
        Some(temp) if !same_volume(parent, temp) => vec![(parent, tables), (temp, sorts)],
        _ => vec![(parent, tables.saturating_add(sorts))],
    };
    for (folder, need) in places {
        match machine::free_bytes(folder) {
            Ok(free) if free < need => out.write_line_err(&format!(
                "warning: reading the files may take about {} on the volume of {}, which has {} \
                 free",
                size(need),
                folder.display(),
                size(free)
            )),
            _ => {}
        }
    }
}

/// What a press of Ctrl-C does: the first cancels, the next one stops the process.
fn interrupts(cancel: CancellationToken, command: &Command, counts: &ImportCounts) -> Interrupt {
    let database = command.database.clone();
    let made = [database.clone(), bulk_work_folder(&database)];
    let sorts = command.temp.as_ref().zip(database.file_name());
    let sorts = sorts.map(|(temp, name)| beside(&temp.join(name), ".import-sorts"));
    let published = Arc::clone(&counts.published);
    let database_made = Arc::clone(&counts.database_made);
    let sorts_made = Arc::clone(&counts.sorts_made);
    let report = command.skip.as_ref().map(|skip| skip.report.clone());
    let report_made = Arc::clone(&counts.report_made);
    let presses = AtomicUsize::new(0);
    Arc::new(move |say| {
        if presses.fetch_add(1, Ordering::SeqCst) == 0 {
            let line = match published.load(Ordering::SeqCst) {
                true => "the database is complete and the import is finishing",
                false => "cancelling; press Ctrl-C again to stop without cleaning up",
            };
            // Said first, so that it comes before what cancelling leads to.
            say(line.to_owned());
            cancel.cancel();
            return false;
        }
        // Only what is this import's now is named: another may have any other name.
        let beside = made.iter().filter(|_| database_made.load(Ordering::SeqCst));
        let sorts = sorts.as_ref().filter(|_| sorts_made.load(Ordering::SeqCst));
        let report = report
            .as_ref()
            .filter(|_| report_made.load(Ordering::SeqCst));
        let left = beside.chain(sorts).chain(report);
        let left = left.filter(|path| path.symlink_metadata().is_ok());
        let left: Vec<_> = left.map(|path| path.display().to_string()).collect();
        say(match left.is_empty() {
            true => "stopped without cleaning up; nothing is known to be left".to_owned(),
            false => format!(
                "stopped without cleaning up; left: {}. If {} opens, it is complete",
                left.join(", "),
                database.display()
            ),
        });
        true
    })
}

/// Prints each step as it begins, and how far it is while it lasts.
fn watch(
    told: &mpsc::Receiver<Event>,
    counts: &ImportCounts,
    started: Instant,
    out: &mut dyn OutputSink,
) {
    let mut step = ImportStep::Nodes;
    let mut next = Instant::now() + PROGRESS;
    loop {
        let line = match told.recv_timeout(next.saturating_duration_since(Instant::now())) {
            Ok(Event::Step(begun)) => {
                step = begun;
                progress_line(step, counts, started)
            }
            Ok(Event::Room(room)) => {
                for volume in &room.volumes {
                    let free = volume.free.map_or_else(|| "unknown".to_owned(), size);
                    out.write_line_err(&format!(
                        "  room: {} needs about {} on the volume of {}, {free} free",
                        room.step,
                        size(volume.need),
                        volume.folder.display()
                    ));
                }
                continue;
            }
            Err(RecvTimeoutError::Timeout) => progress_line(step, counts, started),
            Err(RecvTimeoutError::Disconnected) => return,
        };
        out.write_line_err(&line);
        next = Instant::now() + PROGRESS;
    }
}

fn progress_line(step: ImportStep, counts: &ImportCounts, started: Instant) -> String {
    // The steps are declared in their order.
    let number = step as u8 + 1;
    let rows = match step {
        ImportStep::Nodes => Some(&counts.nodes),
        ImportStep::Relationships => Some(&counts.relationships),
        _ => None,
    };
    let rows = rows.map_or_else(String::new, |rows| {
        format!("{} rows", grouped(rows.load(Ordering::Relaxed)))
    });
    let seconds = started.elapsed().as_secs();
    format!("[{number}/8] {step:<13} {rows:>18} {seconds:>6} s")
}

fn print_report(
    database: &Path,
    report: &ImportReport,
    asked: usize,
    took: Duration,
    out: &mut dyn OutputSink,
) -> io::Result<()> {
    out.write_line_out(&format!("imported {}", database.display()))?;
    let counts = [
        ("nodes", report.nodes),
        ("relationships", report.relationships),
        ("labels", report.labels as u64),
        ("relationship types", report.relationship_types as u64),
        ("property names", report.property_names as u64),
        ("index entries", report.index_entries),
    ];
    for (name, count) in counts {
        out.write_line_out(&format!("  {name:<20} {}", grouped(count)))?;
    }
    let times = report.times.iter();
    let times = times.map(|(step, time)| format!("{step} {:.1}", time.as_secs_f64()));
    let times = times.collect::<Vec<_>>().join(", ");
    let took = format!("{:.1} s ({times})", took.as_secs_f64());
    out.write_line_out(&format!("  {:<20} {took}", "time"))?;
    let bytes = size(folder_bytes(database));
    out.write_line_out(&format!("  {:<20} {bytes}", "database"))?;
    if let Some(skipped) = &report.skipped {
        out.write_line_out(&format!(
            "skipped: {} duplicate nodes, {} relationships (see {})",
            grouped(skipped.duplicate_nodes),
            grouped(skipped.relationships),
            skipped.report.display()
        ))?;
    }
    if report.threads < asked {
        out.write_line_out(&format!(
            "note: {} of {asked} threads had room; more --memory gives more",
            report.threads
        ))?;
    }
    if !report.sorts_merged_first.is_empty() {
        out.write_line_out("note: some sorts were written twice; more --memory avoids that")?;
    }
    for left in left_in_place(report) {
        out.write_line_out(&left)?;
    }
    Ok(())
}

fn folder_bytes(folder: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(folder) else {
        return 0;
    };
    let size = |entry: std::fs::DirEntry| match entry.metadata() {
        Ok(data) if data.is_dir() => folder_bytes(&entry.path()),
        Ok(data) => data.len(),
        Err(_) => 0,
    };
    entries.flatten().map(size).sum()
}

/// `1234567` as `1,234,567`.
fn grouped(number: u64) -> String {
    let digits = number.to_string();
    let mut out = String::new();
    for (at, digit) in digits.chars().enumerate() {
        if at > 0 && (digits.len() - at).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

fn size(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["KiB", "MiB", "GiB", "TiB"];
    if bytes < 1024 {
        return format!("{bytes} bytes");
    }
    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_interrupt_names_only_what_the_import_made_and_knows_when_it_is_late() {
        let folder = scratch("presses");
        std::fs::create_dir(folder.join("db.import-sorts")).unwrap();
        let command = command(&folder, &[]);
        let counts = ImportCounts::default();
        let cancel = CancellationToken::new();
        let two_presses = || {
            let pressed = interrupts(cancel.clone(), &command, &counts);
            let mut said = Vec::new();
            assert!(!pressed(&mut |line| said.push(line)));
            assert!(pressed(&mut |line| said.push(line)));
            said
        };

        let said = two_presses();
        assert!(said[0].starts_with("cancelling"), "{said:?}");
        assert!(!said[1].contains("import-sorts"), "{said:?}");
        assert!(said[1].ends_with("nothing is known to be left"), "{said:?}");
        counts.database_made.store(true, Ordering::SeqCst);
        counts.sorts_made.store(true, Ordering::SeqCst);
        counts.published.store(true, Ordering::SeqCst);
        let said = two_presses();
        assert!(said[0].contains("finishing"), "{said:?}");
        assert!(said[1].contains("db.import-sorts"), "{said:?}");
        counts.sorts_made.store(false, Ordering::SeqCst);
        let said = two_presses();
        assert!(!said[1].contains("import-sorts"), "{said:?}");
        std::fs::remove_dir_all(folder).unwrap();
    }

    #[test]
    fn a_second_interrupt_names_the_list_the_import_made() {
        let folder = scratch("listed");
        let command = command(&folder, &["--skip-bad-relationships"]);
        std::fs::write(folder.join("db.import-report"), "").unwrap();
        let counts = ImportCounts::default();
        let two_presses = || {
            let pressed = interrupts(CancellationToken::new(), &command, &counts);
            let mut said = Vec::new();
            pressed(&mut |line| said.push(line));
            pressed(&mut |line| said.push(line));
            said
        };
        assert!(!two_presses()[1].contains("import-report"));
        counts.report_made.store(true, Ordering::SeqCst);
        assert!(two_presses()[1].contains("db.import-report"));
        std::fs::remove_dir_all(folder).unwrap();
    }

    fn scratch(tag: &str) -> PathBuf {
        let name = format!("grax-command-{}-{tag}", std::process::id());
        let folder = std::env::temp_dir().join(name);
        std::fs::create_dir(&folder).unwrap();
        folder
    }

    /// `import <folder>/db` of `<folder>/n.csv`, with the sorts below `folder`.
    fn command(folder: &Path, more: &[&str]) -> Command {
        let [database, temp, nodes] = [
            folder.join("db").display().to_string(),
            format!("--temp={}", folder.display()),
            format!("--nodes={}", folder.join("n.csv").display()),
        ];
        let args = [database, temp, nodes].into_iter();
        let args = args.chain(more.iter().map(|&more| more.to_owned()));
        arguments::parse(args.map(OsString::from).collect()).unwrap()
    }

    struct Unheard;

    impl OutputSink for Unheard {
        fn write_line_out(&mut self, _: &str) -> io::Result<()> {
            Ok(())
        }
        fn write_line_err(&mut self, _: &str) {}
        fn write_err_raw(&mut self, _: &str) {}
    }

    #[test]
    fn a_full_volume_refuses_unless_the_space_check_is_off() {
        let folder = scratch("room");
        std::fs::write(folder.join("n.csv"), ":ID\n1\n").unwrap();
        let import = |more: &[&str]| {
            let command = command(&folder, more);
            run(command, &mut Unheard, &mut |_| Ok(()), |_| Ok(0))
        };
        let refused = import(&["--memory=256M"]).unwrap_err();
        assert!(refused.contains("--no-space-check"), "{refused}");
        assert!(!folder.join("db").exists());
        import(&["--memory=256M", "--no-space-check"]).unwrap();
        assert!(folder.join("db").is_dir());
        std::fs::remove_dir_all(folder).unwrap();
    }

    #[test]
    fn a_limit_that_cannot_be_raised_is_told_from_the_hard_one() {
        let hard = too_few_files(600, 100, Some(100));
        assert!(hard.contains("hard limit: raise it"), "{hard}");
        for other in [Some(1000), None] {
            let said = too_few_files(600, 100, other);
            assert!(said.contains("could not be raised above 100"), "{said}");
            assert!(!said.contains("hard"), "{said}");
        }
    }

    #[test]
    fn a_step_without_room_says_how_to_go_on() {
        let full = || LoadError::NoRoom {
            step: ImportStep::Joins,
            folder: PathBuf::from("/data"),
            need: 2,
            free: 1,
        };
        let left = LoadError::Left {
            error: Box::new(full()),
            left: vec!["left in place: x".to_owned()],
        };
        for error in [full(), left] {
            assert!(explained(&error).contains("--no-space-check"));
        }
        assert!(!explained(&LoadError::Cancelled).contains("--no-space-check"));
    }

    #[test]
    fn counts_and_sizes_read_as_people_write_them() {
        assert_eq!(grouped(0), "0");
        assert_eq!(grouped(1_234_567), "1,234,567");
        assert_eq!(size(1023), "1023 bytes");
        assert_eq!(size(1536), "1.5 KiB");
        assert_eq!(size(3 << 30), "3.0 GiB");
    }
}
