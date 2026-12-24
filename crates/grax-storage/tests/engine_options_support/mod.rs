//! The table files a store's engine reports creating, read from its information log. The log
//! records each file's number with its properties, the codecs it used among them.

use std::collections::BTreeMap;
use std::path::Path;

use grax_storage::Database;

/// The creation event of every table file the store's logs name, by file number. Every open starts
/// a new `LOG` and keeps the earlier ones as `LOG.old.*`, so all of them are read.
pub fn table_creations(store: &Path) -> BTreeMap<u64, String> {
    let mut events = BTreeMap::new();
    for entry in std::fs::read_dir(store).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if name != "LOG" && !name.starts_with("LOG.old.") {
            continue;
        }
        let text = std::fs::read_to_string(entry.path()).unwrap();
        for line in text.lines() {
            if field(line, "event") == Some("table_file_creation") {
                let number = field(line, "file_number").unwrap().parse().unwrap();
                events.insert(number, line.to_owned());
            }
        }
    }
    events
}

/// The value of the field `name` of a creation event, without its quotes.
pub fn field<'a>(event: &'a str, name: &str) -> Option<&'a str> {
    let marker = format!("\"{name}\": ");
    let rest = &event[event.find(&marker)? + marker.len()..];
    match rest.strip_prefix('"') {
        Some(quoted) => quoted.split_once('"').map(|(value, _)| value),
        None => rest.split([',', '}']).next(),
    }
}

/// One live table file and the codecs its creation event lists.
pub struct FileCodecs {
    pub family: String,
    pub number: u64,
    pub level: i32,
    pub codecs: String,
}

/// Every live table file of the open store `db` at `store`, with the codecs it was written with.
pub fn live_file_codecs(db: &Database, store: &Path) -> Vec<FileCodecs> {
    let events = table_creations(store);
    db.live_table_files_for_test()
        .unwrap()
        .into_iter()
        .map(|file| {
            let number: u64 = file
                .name
                .trim_start_matches('/')
                .strip_suffix(".sst")
                .and_then(|digits| digits.parse().ok())
                .expect("a table file is named by its number");
            let event = events
                .get(&number)
                .unwrap_or_else(|| panic!("no log records the creation of file {number}"));
            assert_eq!(field(event, "cf_name"), Some(file.family.as_str()));
            FileCodecs {
                family: file.family,
                number,
                level: file.level,
                codecs: field(event, "compression").unwrap().to_owned(),
            }
        })
        .collect()
}
