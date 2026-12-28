//! Splits one line into fields.

use crate::Reason;

#[derive(Clone, Copy)]
struct Span {
    start: usize,
    end: usize,
    quoted: bool,
    unescaped: bool,
}

/// More than this is given back after a line that needed it.
const KEPT_SCRATCH: usize = 64 << 10;

/// The fields of one line; reused from line to line.
#[derive(Default)]
pub(crate) struct Fields {
    spans: Vec<Span>,
    /// Fields that held doubled quotes.
    scratch: String,
}

impl Fields {
    pub(crate) fn len(&self) -> usize {
        self.spans.len()
    }

    /// The text of a field of `line` and whether it was quoted.
    pub(crate) fn get<'a>(&'a self, line: &'a str, index: usize) -> (&'a str, bool) {
        let span = self.spans[index];
        let from = if span.unescaped { &self.scratch } else { line };
        (&from[span.start..span.end], span.quoted)
    }

    /// `line` has no line ending; no more than `limit` fields are taken. On refusal also says which field is wrong.
    pub(crate) fn split(
        &mut self,
        line: &str,
        delimiter: u8,
        quote: u8,
        limit: usize,
    ) -> Result<(), (usize, Reason)> {
        self.spans.clear();
        self.spans.shrink_to(limit);
        self.scratch.clear();
        self.scratch.shrink_to(KEPT_SCRATCH);
        let bytes = line.as_bytes();
        let has_return = bytes.contains(&b'\r');
        let mut at = 0;
        loop {
            if self.spans.len() == limit {
                return Err((limit, Reason::TooManyFields { expected: limit }));
            }
            let span = if bytes.get(at) == Some(&quote) {
                self.quoted(line, at + 1, quote)
                    .map_err(|reason| (self.spans.len(), reason))?
            } else {
                let rest = &bytes[at..];
                let length = rest
                    .iter()
                    .position(|&b| b == delimiter || b == quote)
                    .unwrap_or(rest.len());
                if rest.get(length) == Some(&quote) {
                    return Err((self.spans.len(), Reason::StrayQuote));
                }
                let span = Span {
                    start: at,
                    end: at + length,
                    quoted: false,
                    unescaped: false,
                };
                (span, at + length)
            };
            let (span, next) = span;
            let text = if span.unescaped { &self.scratch } else { line };
            if has_return && text[span.start..span.end].contains('\r') {
                return Err((self.spans.len(), Reason::LineBreak));
            }
            self.spans.push(span);
            match bytes.get(next) {
                None => return Ok(()),
                Some(&b) if b == delimiter => at = next + 1,
                Some(_) => return Err((self.spans.len() - 1, Reason::TextAfterQuote)),
            }
        }
    }

    /// Reads from just after an opening quote; returns the field and where it stopped.
    fn quoted(&mut self, line: &str, start: usize, quote: u8) -> Result<(Span, usize), Reason> {
        let bytes = line.as_bytes();
        let scratch_start = self.scratch.len();
        let mut from = start;
        let mut doubled = false;
        loop {
            let found = bytes[from..].iter().position(|&b| b == quote);
            let end = from + found.ok_or(Reason::UnclosedQuote)?;
            if bytes.get(end + 1) == Some(&quote) {
                doubled = true;
                self.scratch.push_str(&line[from..=end]);
                from = end + 2;
                continue;
            }
            let (start, stop) = if doubled {
                self.scratch.push_str(&line[from..end]);
                (scratch_start, self.scratch.len())
            } else {
                (start, end)
            };
            let span = Span {
                start,
                end: stop,
                quoted: true,
                unescaped: doubled,
            };
            return Ok((span, end + 1));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wide_or_long_line_leaves_little_behind() {
        let mut fields = Fields::default();
        let commas = ",".repeat(1 << 20);
        let refused = fields.split(&commas, b',', b'"', 2);
        assert!(matches!(refused, Err((_, Reason::TooManyFields { .. }))));
        assert!(fields.spans.capacity() <= 8);
        let doubled = format!("\"{}\"", "\"\"".repeat(1 << 20));
        fields.split(&doubled, b',', b'"', 2).unwrap();
        fields.split("a", b',', b'"', 2).unwrap();
        assert!(fields.scratch.capacity() <= KEPT_SCRATCH);
    }
}
