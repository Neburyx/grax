//! Byte-bounded JSON framing: capped buffered and NDJSON encoders, the response size checks, and
//! the incremental rows writer.

use std::io;

use grax_core::ResultCell;
use serde::Serialize;

use crate::codec::wire_error;
use crate::{
    convert_value, EntityNameResolver, WireEffectiveDeadline, WireError, WireQueryHandle,
    WireResponse, WireResponseBody, WireStats, WireVersion,
};

/// The smallest accepted response byte cap. The largest `Committed` acknowledgement (stamped
/// version, 22-character handle, `{"timeout_ms":18446744073709551615,"clamped":false}`) is 155
/// bytes buffered and 156 newline-terminated, so it always fits.
pub const MIN_RESPONSE_BYTES: usize = 192;

/// An output buffer that refuses any write that would take it past `cap`, leaving it unchanged.
struct CappedWriter {
    buf: Vec<u8>,
    cap: usize,
}

impl CappedWriter {
    fn new(cap: usize) -> Self {
        Self {
            buf: Vec::new(),
            cap,
        }
    }

    fn remaining(&self) -> usize {
        self.cap - self.buf.len()
    }

    fn put(&mut self, bytes: &[u8]) -> Result<(), WireError> {
        io::Write::write_all(self, bytes).map_err(|_| WireError::ResponseBufferOverflow)
    }
}

impl io::Write for CappedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let fits = self
            .buf
            .len()
            .checked_add(bytes.len())
            .is_some_and(|end| end <= self.cap);
        if !fits {
            return Err(io::Error::other("response cap exceeded"));
        }
        self.buf.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The capped writer is the only I/O in the pipeline, so an I/O error is the cap; every other
/// error is a marker from a nested `Serialize` and keeps its type.
fn encode_into<T: Serialize + ?Sized>(out: &mut CappedWriter, value: &T) -> Result<(), WireError> {
    serde_json::to_writer(out, value).map_err(|e| {
        if e.is_io() {
            WireError::ResponseBufferOverflow
        } else {
            wire_error(e)
        }
    })
}

/// Encodes `value` as JSON of at most `max_bytes` bytes.
pub fn encode_buffered_json_value<T: Serialize + ?Sized>(
    value: &T,
    max_bytes: usize,
) -> Result<Vec<u8>, WireError> {
    let mut out = CappedWriter::new(max_bytes);
    encode_into(&mut out, value)?;
    Ok(out.buf)
}

/// Encodes a success response as JSON of at most `max_bytes` bytes.
pub fn encode_buffered_json(
    response: &WireResponse,
    max_bytes: usize,
) -> Result<Vec<u8>, WireError> {
    encode_buffered_json_value(response, max_bytes)
}

/// Encodes one NDJSON line of at most `max_bytes` bytes, the trailing newline included.
pub fn encode_ndjson_record_capped<T: Serialize + ?Sized>(
    record: &T,
    max_bytes: usize,
) -> Result<String, WireError> {
    let mut out = CappedWriter::new(max_bytes);
    encode_into(&mut out, record)?;
    out.put(b"\n")?;
    String::from_utf8(out.buf).map_err(|_| WireError::Codec("record is not UTF-8".to_owned()))
}

/// Encodes one newline-terminated NDJSON line with no byte cap.
pub fn encode_ndjson_record<T: Serialize + ?Sized>(record: &T) -> Result<String, WireError> {
    let mut line = serde_json::to_string(record).map_err(wire_error)?;
    line.push('\n');
    Ok(line)
}

impl WireResponse {
    /// Checks every `rows`/`write` cell with [`crate::WireCell::validate_response_size`]; other
    /// bodies hold no cell.
    pub fn validate_response_sizes(&self, max_cell_bytes: usize) -> Result<(), WireError> {
        match &self.body {
            WireResponseBody::Rows { rows, .. } | WireResponseBody::Write { rows, .. } => rows
                .iter()
                .flatten()
                .try_for_each(|cell| cell.validate_response_size(max_cell_bytes)),
            WireResponseBody::Ddl { .. }
            | WireResponseBody::Plan { .. }
            | WireResponseBody::Committed => Ok(()),
        }
    }
}

/// Builds a `rows` success response row by row under a byte cap. Its output equals `to_json` of the
/// same `WireResponse`; a rejected row leaves the output and the row count unchanged.
pub struct BufferedRowsWriter {
    out: CappedWriter,
    max_cell: usize,
    rows: u64,
}

impl BufferedRowsWriter {
    /// Writes the envelope prefix. The version is always `CURRENT`, whatever `_version` holds.
    pub fn start_with_cell_cap(
        max_response: usize,
        max_cell: usize,
        _version: WireVersion,
        handle: Option<WireQueryHandle>,
        effective_deadline: Option<WireEffectiveDeadline>,
        columns: &[String],
    ) -> Result<Self, WireError> {
        if max_response < MIN_RESPONSE_BYTES {
            return Err(WireError::ResponseBufferOverflow);
        }
        let mut out = CappedWriter::new(max_response);
        out.put(b"{\"format_version\":")?;
        encode_into(&mut out, &WireVersion::CURRENT)?;
        out.put(b",\"handle\":")?;
        encode_into(&mut out, &handle)?;
        out.put(b",\"effective_deadline\":")?;
        encode_into(&mut out, &effective_deadline)?;
        out.put(b",\"body\":{\"kind\":\"rows\",\"columns\":")?;
        encode_into(&mut out, columns)?;
        out.put(b",\"rows\":[")?;
        Ok(Self {
            out,
            max_cell,
            rows: 0,
        })
    }

    /// Converts and appends one row, or appends nothing.
    pub fn write_result_row<R: EntityNameResolver + ?Sized>(
        &mut self,
        row: &[ResultCell],
        names: &R,
    ) -> Result<(), WireError> {
        let cells = row
            .iter()
            .map(|cell| convert_value(cell, names))
            .collect::<Result<Vec<_>, _>>()?;
        for cell in &cells {
            cell.validate_response_size(self.max_cell)?;
        }
        let mut scratch = CappedWriter::new(self.out.remaining());
        if self.rows > 0 {
            scratch.put(b",")?;
        }
        encode_into(&mut scratch, &cells)?;
        // The scratch was bounded to the remaining capacity, so this append always fits.
        self.out.put(&scratch.buf)?;
        self.rows += 1;
        Ok(())
    }

    /// Writes the stats and closing braces and returns the response bytes.
    pub fn finish(mut self) -> Result<Vec<u8>, WireError> {
        self.out.put(b"],\"stats\":")?;
        encode_into(
            &mut self.out,
            &WireStats {
                rows_returned: self.rows,
            },
        )?;
        self.out.put(b"}}")?;
        Ok(self.out.buf)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::CappedWriter;

    #[test]
    fn capped_writer_holds_what_fits_and_flushes_as_a_no_op() {
        let mut writer = CappedWriter::new(2);
        assert_eq!(writer.write(b"ab").ok(), Some(2));
        assert!(writer.flush().is_ok());
        assert!(writer.write(b"c").is_err());
        assert_eq!(writer.buf, b"ab".to_vec());
    }
}
