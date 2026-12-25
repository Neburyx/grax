#![forbid(unsafe_code)]

use rocksdb::{DBCompressionType, Options, DB};
use std::env;
use std::error::Error;
use std::path::{Path, PathBuf};

const COLUMN_FAMILY: &str = "qualification";
const KEY: &[u8] = b"grax-phase-0";
const VALUE: &[u8] = b"rocksdb-build-qualified";

fn main() -> Result<(), Box<dyn Error>> {
    let path = probe_path()?;
    let mut options = Options::default();
    options.create_if_missing(true);
    options.set_compression_type(DBCompressionType::Lz4);
    options.set_bottommost_compression_type(DBCompressionType::Zstd);
    options.set_bottommost_zstd_max_train_bytes(0, true);

    let db = DB::open(&options, &path)?;
    db.create_cf(COLUMN_FAMILY, &options)?;
    let column_family = db
        .cf_handle(COLUMN_FAMILY)
        .ok_or("created column-family handle is unavailable")?;
    require_send_sync(&column_family);
    db.put_cf(&column_family, KEY, VALUE)?;
    let observed = db
        .get_cf(&column_family, KEY)?
        .ok_or("round-trip value is missing")?;
    if observed.as_slice() != VALUE {
        return Err("round-trip value differs".into());
    }

    drop(column_family);
    drop(db);
    DB::destroy(&Options::default(), &path)?;
    println!(
        "rocksdb build-qualification probe passed: {}",
        path.display()
    );
    Ok(())
}

fn probe_path() -> Result<PathBuf, Box<dyn Error>> {
    let mut args = env::args_os();
    let _program = args.next();
    let path = PathBuf::from(
        args.next()
            .ok_or("usage: <probe> /bench/rocksdb-spike-<id>")?,
    );
    if args.next().is_some() {
        return Err("usage: <probe> /bench/rocksdb-spike-<id>".into());
    }
    if path.exists() {
        return Err("probe path already exists".into());
    }
    let parent = path.parent().ok_or("probe path has no parent")?;
    let canonical_parent = parent.canonicalize()?;
    // The frozen Linux evidence host's local instance store is mounted here (sub-slice 1a's manifest).
    // That requirement has no equivalent on the macOS development environment, which is not a
    // frozen evidence host and carries no such storage contract, so it falls back to the OS temp
    // directory there.
    if cfg!(target_os = "linux") {
        if !canonical_parent.starts_with(Path::new("/bench")) {
            return Err("probe path must be on the /bench local instance store".into());
        }
    } else {
        let system_temp = std::env::temp_dir().canonicalize()?;
        if !canonical_parent.starts_with(&system_temp) {
            return Err(format!(
                "probe path must be under the OS temp directory ({}) on this non-Linux \
                 development environment",
                system_temp.display()
            )
            .into());
        }
    }
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("probe path has no UTF-8 file name")?;
    if !file_name.starts_with("rocksdb-spike-") {
        return Err("probe directory name must start with rocksdb-spike-".into());
    }
    Ok(path)
}

fn require_send_sync<T: Send + Sync>(_: &T) {}
