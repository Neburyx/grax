//! `rocks-readback <store> <output>`: writes every row of a closed RocksDB store to a new file.
#![forbid(unsafe_code)]

use std::{
    error::Error,
    ffi::OsString,
    fs,
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use rocks_readback::{read_store, write_rows};

fn main() -> ExitCode {
    let arguments: Vec<OsString> = std::env::args_os().skip(1).collect();
    let [store, output] = arguments.as_slice() else {
        eprintln!("usage: rocks-readback <store> <output>");
        return ExitCode::from(2);
    };
    match run(Path::new(store), Path::new(output)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("rocks-readback: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(store: &Path, output: &Path) -> Result<(), Box<dyn Error>> {
    let rows = read_store(store)?;
    publish(output, |out| {
        write_rows(&rows, out)?;
        Ok(())
    })
}

/// Writes through `<output>.partial` and publishes by hard link, which never replaces a file.
///
/// The link is the publication: the result is `Ok` exactly when `output` was made. Removing the
/// partial name afterwards is cleanup, and its failure is only reported.
fn publish(
    output: &Path,
    write: impl FnOnce(&mut BufWriter<fs::File>) -> Result<(), Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    let mut partial = output.as_os_str().to_owned();
    partial.push(".partial");
    let partial = PathBuf::from(partial);

    // An existing partial file is not this run's: it is refused here and left alone.
    let mut out = BufWriter::new(fs::File::create_new(&partial)?);
    let published = (|| {
        write(&mut out)?;
        out.flush()?;
        out.get_ref().sync_all()?;
        fs::hard_link(&partial, output)?;
        Ok(())
    })();
    if let Err(error) = fs::remove_file(&partial) {
        // Best effort: a warning that cannot be written must not change the result.
        let _ = writeln!(
            io::stderr(),
            "rocks-readback: warning: left {}: {error}",
            partial.display()
        );
    }
    published
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_publication_is_whole_and_replaces_nothing() {
        let dir = std::env::temp_dir().join(format!("rocks-readback-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let (output, partial) = (dir.join("rows"), dir.join("rows.partial"));
        let half = |out: &mut BufWriter<fs::File>| {
            out.write_all(b"half")?;
            Err("broken off".into())
        };
        assert!(publish(&output, half).is_err());
        assert!(!output.exists() && !partial.exists());

        let whole = |text: &'static str| {
            move |out: &mut BufWriter<fs::File>| Ok(out.write_all(text.as_bytes())?)
        };
        publish(&output, whole("first")).unwrap();
        assert!(publish(&output, whole("second")).is_err());
        assert_eq!(fs::read(&output).unwrap(), b"first");
        assert!(!partial.exists());

        // A partial file of another run is left as it is.
        fs::write(&partial, "theirs").unwrap();
        assert!(publish(&dir.join("rows"), whole("third")).is_err());
        assert_eq!(fs::read(&partial).unwrap(), b"theirs");
        fs::remove_dir_all(dir).unwrap();
    }
}
