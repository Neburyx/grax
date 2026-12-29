//! A tar file in which the same input gives the same bytes: no owner, fixed modes, one time stamp.

/// A file or, with no data, a folder, whose path ends in `/`.
pub struct Entry {
    pub path: String,
    pub data: Option<Vec<u8>>,
    pub executable: bool,
}

/// `entries` in the order given, every one stamped `time`, in seconds since 1970.
pub fn write(entries: &[Entry], time: u64) -> Result<Vec<u8>, String> {
    let mut tar = Vec::new();
    for entry in entries {
        let data = entry.data.as_deref().unwrap_or_default();
        // The size field holds eleven octal digits.
        if entry.path.len() > 100 || data.len() as u64 >> 33 != 0 {
            return Err(format!("{}: too long for tar", entry.path));
        }
        let executable = entry.executable || entry.data.is_none();
        let mode = if executable { 0o755 } else { 0o644 };
        let mut header = [0u8; 512];
        let mut field = |at: usize, value: &[u8]| {
            header[at..at + value.len()].copy_from_slice(value);
        };
        field(0, entry.path.as_bytes());
        field(100, format!("{mode:07o}").as_bytes());
        field(108, b"0000000");
        field(116, b"0000000");
        field(124, format!("{:011o}", data.len()).as_bytes());
        field(136, format!("{time:011o}").as_bytes());
        field(148, b"        ");
        field(156, if entry.data.is_some() { b"0" } else { b"5" });
        field(257, b"ustar\x0000");
        let sum: u32 = header.iter().map(|byte| u32::from(*byte)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        tar.extend_from_slice(&header);
        tar.extend_from_slice(data);
        tar.resize(tar.len().next_multiple_of(512), 0);
    }
    tar.resize(tar.len() + 1024, 0);
    Ok(tar)
}
