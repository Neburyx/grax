//! A temporary store that is compared, closed and as a whole, with the expected rows.

pub mod adjacency;
pub mod closure;
pub mod constants;
pub mod entries;
pub mod expected;
pub mod files;
pub mod index_rows;
pub mod lifecycle;
mod negatives;
pub mod records;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use grax_storage::{Database, LayoutFinding, StorageError};
use grax_testkit::TemporaryDatabaseTarget;

use expected::{Row, Rows, DEFAULT_FAMILY, FAMILIES, FRESH_META, SEEDS};

/// The shape of the store's row read: each family with its rows in engine order.
type Read = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

fn drift_line(family: &str, key: &[u8], expected: Option<&[u8]>, found: Option<&[u8]>) -> String {
    let show = |value: Option<&[u8]>| value.map_or("no row".to_owned(), |v| format!("{v:02x?}"));
    format!(
        "stored layout drift in family `{family}`: key {key:02x?}, expected {}, found {}",
        show(expected),
        show(found)
    )
}

/// Every row of `found` that differs from `expected`, one line each.
pub fn differences(expected: &Rows, found: &Rows) -> Vec<String> {
    let none = BTreeMap::new();
    let names: BTreeSet<&String> = expected.0.keys().chain(found.0.keys()).collect();
    let mut lines = Vec::new();
    for name in names {
        let want = expected.0.get(name);
        let have = found.0.get(name);
        if want.is_none() {
            lines.push(format!(
                "stored layout drift: family `{name}` is not expected"
            ));
        }
        if have.is_none() {
            lines.push(format!("stored layout drift: family `{name}` is missing"));
        }
        let (want, have) = (want.unwrap_or(&none), have.unwrap_or(&none));
        let keys: BTreeSet<&Vec<u8>> = want.keys().chain(have.keys()).collect();
        for key in keys {
            let (expected, found) = (want.get(key), have.get(key));
            if expected != found {
                lines.push(drift_line(
                    name,
                    key,
                    expected.map(Vec::as_slice),
                    found.map(Vec::as_slice),
                ));
            }
        }
    }
    lines
}

/// The rows read from a store, with a line for each family or key read more than once.
pub fn observed(read: Read) -> (Rows, Vec<String>) {
    let mut found = Rows(BTreeMap::new());
    let mut lines = Vec::new();
    for (name, rows) in read {
        if found.0.contains_key(name) {
            lines.push(format!(
                "stored layout drift: family `{name}` is read twice"
            ));
        }
        let family = found.0.entry(name.to_owned()).or_default();
        for (key, value) in rows {
            if let Some(first) = family.insert(key.clone(), value.clone()) {
                lines.push(format!(
                    "stored layout drift in family `{name}`: key {key:02x?} is read twice, \
                     {first:02x?} then {value:02x?}"
                ));
            }
        }
    }
    (found, lines)
}

/// Opens a closed store's native handle on every family it lists.
fn native(path: &Path) -> rocksdb::DB {
    let options = rocksdb::Options::default();
    let families = rocksdb::DB::list_cf(&options, path).unwrap();
    rocksdb::DB::open_cf(&options, path, &families).unwrap()
}

/// Writes all the rows through one native handle.
fn put_closed(path: &Path, family: &str, rows: &[(&[u8], &[u8])]) {
    let db = native(path);
    let handle = db.cf_handle(family).unwrap();
    for (key, value) in rows {
        db.put_cf(&handle, key, value).unwrap();
    }
}

/// How a closed store differs from `expected`: its family list, then every row of every family.
/// The row read writes no open record and refuses a row in `default`, which is then read here.
fn closed_drift(path: &Path, expected: &Rows) -> Vec<String> {
    let listed: BTreeSet<String> = rocksdb::DB::list_cf(&rocksdb::Options::default(), path)
        .unwrap()
        .into_iter()
        .collect();
    let named: BTreeSet<String> = FAMILIES
        .iter()
        .map(|(name, ..)| (*name).to_owned())
        .chain([DEFAULT_FAMILY.0.to_owned()])
        .collect();
    if listed != named {
        return vec![format!(
            "stored layout drift in the family list: expected {named:?}, found {listed:?}"
        )];
    }

    let refused = LayoutFinding::ReservedNotEmpty {
        family: DEFAULT_FAMILY.0,
    };
    match Database::closed_store_rows_for_test(path) {
        Ok(read) => {
            let (found, mut lines) = observed(read);
            lines.extend(differences(expected, &found));
            lines
        }
        Err(StorageError::MigrationRequired { compatibility, .. })
            if compatibility.detected.layout == refused =>
        {
            native(path)
                .iterator(rocksdb::IteratorMode::Start)
                .map(|row| {
                    let (key, value) = row.unwrap();
                    drift_line(DEFAULT_FAMILY.0, &key, None, Some(&value))
                })
                .collect()
        }
        Err(error) => panic!("the closed store could not be read: {error}"),
    }
}

pub struct Store {
    // Declared first: the handle closes before the target removes the directory.
    db: Option<Database>,
    target: TemporaryDatabaseTarget,
    /// The rows the store must hold at the next check.
    pub rows: Rows,
    /// The rows of the last passing check, with every row planted since.
    baseline: Rows,
    /// Every family a passing check found changed from `baseline`.
    written: BTreeSet<String>,
    /// The `index_catalog` and `index_jobs` values that passing checks compared.
    index_values: BTreeSet<(&'static str, Vec<u8>)>,
}

impl Store {
    /// A new database, expected to hold its fresh `meta` rows and nothing else.
    pub fn create() -> Self {
        let target = TemporaryDatabaseTarget::reserve("stored-layout").unwrap();
        let db = Database::create(target.path()).unwrap();
        let mut rows = Rows::empty();
        for (name, value) in FRESH_META {
            rows.add("meta", name.as_bytes(), value);
        }
        rows.add("meta", b"uuid", &db.database_id().0.to_be_bytes());
        Self {
            db: Some(db),
            target,
            baseline: Rows(rows.0.clone()),
            rows,
            written: BTreeSet::new(),
            index_values: BTreeSet::new(),
        }
    }

    /// A new database whose counters are planted with [`SEEDS`] and checked.
    pub fn seeded() -> Self {
        let mut store = Self::create();
        store.plant_meta(&SEEDS);
        store.rows.counters(&SEEDS);
        store.check("seeded");
        store
    }

    pub fn db(&self) -> &Database {
        self.db.as_ref().expect("the store is open")
    }

    /// Closes the store, if open, and reports how its files, read before any native open, and then
    /// its rows differ from what is expected.
    pub fn drift(&mut self) -> Vec<String> {
        drop(self.db.take());
        let mut lines = files::file_drift(self.target.path());
        lines.extend(closed_drift(self.target.path(), &self.rows));
        lines
    }

    /// Requires no drift in the closed store and opens it again.
    pub fn check(&mut self, step: &str) {
        let drift = self.drift();
        assert!(drift.is_empty(), "{step}:\n{}", drift.join("\n"));
        self.record();
        self.db = Some(Database::open(self.target.path()).unwrap());
    }

    /// Notes what the check that just passed compared.
    fn record(&mut self) {
        let none = BTreeMap::new();
        let names = self.rows.0.keys().chain(self.baseline.0.keys());
        for name in names.collect::<BTreeSet<_>>() {
            let now = self.rows.0.get(name).unwrap_or(&none);
            if now != self.baseline.0.get(name).unwrap_or(&none) {
                self.written.insert(name.clone());
            }
        }
        for family in ["index_catalog", "index_jobs"] {
            let values = self
                .rows
                .0
                .get(family)
                .into_iter()
                .flat_map(BTreeMap::values);
            self.index_values
                .extend(values.map(|value| (family, value.clone())));
        }
        self.baseline = Rows(self.rows.0.clone());
    }

    /// The values of `family`, `index_catalog` or `index_jobs`, that passing checks compared.
    pub fn compared(&self, family: &'static str) -> impl Iterator<Item = &[u8]> {
        let of_family = self.index_values.iter().filter(move |(f, _)| *f == family);
        of_family.map(|(_, value)| value.as_slice())
    }

    /// Requires that between checks exactly `families` changed, planted rows aside.
    pub fn wrote(&self, families: &[&str]) {
        let named: BTreeSet<String> = families.iter().map(|name| (*name).to_owned()).collect();
        assert_eq!(self.written, named, "the families this script writes");
    }

    /// Plants one row in the closed store and expects it from then on.
    pub fn plant(&mut self, row: Row) {
        let (family, key, value) = &row;
        self.plant_rows(family, &[(key, value)]);
        self.rows.add_all(std::slice::from_ref(&row));
    }

    /// Plants `meta` counters, all before the store is opened again, so that it never sees a part
    /// of them. The expected rows are the caller's to update.
    pub fn plant_meta(&mut self, rows: &[(&str, u64)]) {
        let values: Vec<_> = rows
            .iter()
            .map(|(name, value)| (*name, value.to_be_bytes()))
            .collect();
        let rows: Vec<(&[u8], &[u8])> = values
            .iter()
            .map(|(name, value)| (name.as_bytes(), value.as_slice()))
            .collect();
        self.plant_rows("meta", &rows);
    }

    pub fn plant_meta_bytes(&mut self, name: &str, value: &[u8]) {
        self.plant_rows("meta", &[(name.as_bytes(), value)]);
    }

    fn plant_rows(&mut self, family: &str, rows: &[(&[u8], &[u8])]) {
        drop(self.db.take());
        put_closed(self.target.path(), family, rows);
        let baseline = self.baseline.0.entry(family.to_owned()).or_default();
        for (key, value) in rows {
            baseline.insert(key.to_vec(), value.to_vec());
        }
        self.db = Some(Database::open(self.target.path()).unwrap());
    }

    /// Writes a row into `default` of the closed store, which then refuses to open.
    pub fn plant_default(&mut self, key: &[u8], value: &[u8]) {
        drop(self.db.take());
        put_closed(self.target.path(), DEFAULT_FAMILY.0, &[(key, value)]);
    }

    /// Removes that row, so that the temporary store can be destroyed.
    pub fn remove_default(&mut self, key: &[u8]) {
        drop(self.db.take());
        native(self.target.path()).delete(key).unwrap();
    }
}
