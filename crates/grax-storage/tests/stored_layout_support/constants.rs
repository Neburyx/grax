//! Finds the `meta` key constants in Rust source, reading tokens so that comments, string
//! contents and spelling variants cannot hide or invent one.

use super::expected::META_NAMES;

enum Token {
    Word(String),
    Text(String),
    Mark(char),
}

/// Rust's white space, which includes the two direction marks `char::is_whitespace` leaves out.
fn is_space(c: char) -> bool {
    c.is_whitespace() || matches!(c, '\u{200E}' | '\u{200F}')
}

/// Any other non-ASCII character counts as part of a word, so that no spelling of a name is cut
/// short and matched or missed.
fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || (!c.is_ascii() && !is_space(c))
}

/// Words, string literals and punctuation; comments are dropped, a character literal is one opaque
/// mark, and a raw identifier reads as its plain name.
fn tokens(source: &str) -> Vec<Token> {
    let chars: Vec<char> = source.chars().collect();
    let next = |at: usize| chars.get(at).copied().unwrap_or('\0');
    let mut out = Vec::new();
    let mut at = 0;
    while at < chars.len() {
        let c = chars[at];
        if c == '/' && next(at + 1) == '/' {
            while at < chars.len() && chars[at] != '\n' {
                at += 1;
            }
        } else if c == '/' && next(at + 1) == '*' {
            let mut depth = 0;
            while at < chars.len() {
                if chars[at] == '/' && next(at + 1) == '*' {
                    depth += 1;
                    at += 2;
                } else if chars[at] == '*' && next(at + 1) == '/' {
                    depth -= 1;
                    at += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    at += 1;
                }
            }
        } else if c == '"' {
            let start = at + 1;
            at = start;
            while at < chars.len() && chars[at] != '"' {
                at += if chars[at] == '\\' { 2 } else { 1 };
            }
            out.push(Token::Text(chars[start..at].iter().collect()));
            at += 1;
        } else if c == '\'' && (next(at + 1) == '\\' || next(at + 2) == '\'') {
            // Past the quote and the first character, which may itself be an escaped quote.
            at += if next(at + 1) == '\\' { 3 } else { 2 };
            while at < chars.len() && chars[at] != '\'' {
                at += 1;
            }
            out.push(Token::Mark('\''));
            at += 1;
        } else if is_word(c) {
            let start = at;
            while is_word(next(at)) {
                at += 1;
            }
            let word: String = chars[start..at].iter().collect();
            let hashes = chars[at..].iter().take_while(|&&c| c == '#').count();
            if matches!(word.as_str(), "r" | "br" | "cr") && next(at + hashes) == '"' {
                let start = at + hashes + 1;
                at = start;
                while at < chars.len()
                    && !(chars[at] == '"' && (1..=hashes).all(|i| next(at + i) == '#'))
                {
                    at += 1;
                }
                // A raw byte or C string is not a `str`.
                out.push(if word == "r" {
                    Token::Text(chars[start..at].iter().collect())
                } else {
                    Token::Mark('"')
                });
                at += 1 + hashes;
            } else if word == "r" && hashes == 1 && is_word(next(at + 1)) {
                // The raw marker is dropped and the name is read on the next turn.
                at += 1;
            } else {
                out.push(Token::Word(word));
            }
        } else {
            if !is_space(c) {
                out.push(Token::Mark(c));
            }
            at += 1;
        }
    }
    out
}

/// The tokens of one item after its name, up to the `;` outside every bracket; `None` if the item
/// is not closed by one.
fn item(rest: &[Token]) -> Option<&[Token]> {
    let mut depth = 0_usize;
    for (at, token) in rest.iter().enumerate() {
        match token {
            Token::Mark('(' | '[' | '{') => depth += 1,
            Token::Mark(')' | ']' | '}') => depth = depth.checked_sub(1)?,
            Token::Mark(';') if depth == 0 => return Some(&rest[..at]),
            _ => {}
        }
    }
    None
}

/// The initializer of an item if it is exactly one string literal.
fn literal(item: &[Token]) -> Option<&str> {
    let equals = item
        .iter()
        .position(|token| matches!(token, Token::Mark('=')))?;
    match &item[equals + 1..] {
        [Token::Text(value)] => Some(value),
        _ => None,
    }
}

/// Every `const M_…` item with its string. An item whose initializer is anything but one string
/// literal is reported as such, so it cannot match. A const generic parameter, which follows `<`
/// or `,`, is not an item.
pub fn meta_constants(source: &str) -> Vec<(String, String)> {
    let tokens = tokens(source);
    let mut found = Vec::new();
    for (at, three) in tokens.windows(3).enumerate() {
        let [Token::Word(keyword), Token::Word(name), Token::Mark(':')] = three else {
            continue;
        };
        let parameter = at > 0 && matches!(tokens[at - 1], Token::Mark('<' | ','));
        if keyword != "const" || !name.starts_with("M_") || parameter {
            continue;
        }
        let value = item(&tokens[at + 3..])
            .and_then(literal)
            .unwrap_or("not a string literal");
        found.push((name.clone(), value.to_owned()));
    }
    found
}

/// A line for each difference between the constants `source` declares and [`META_NAMES`].
pub fn constant_drift(source: &str) -> Vec<String> {
    let drift = |name: &str, value: &str, fault: &str| {
        format!("stored layout drift in the `meta` key names: `{name}` = \"{value}\" {fault}")
    };
    let mut listed: Vec<(&str, &str)> = META_NAMES.iter().map(|(n, v, _)| (*n, *v)).collect();
    let mut lines = Vec::new();
    for (name, value) in meta_constants(source) {
        match listed.iter().position(|item| *item == (&*name, &*value)) {
            Some(at) => drop(listed.swap_remove(at)),
            None => lines.push(drift(&name, &value, "is not listed")),
        }
    }
    lines.extend(
        listed
            .iter()
            .map(|(name, value)| drift(name, value, "is listed and not declared")),
    );
    lines.sort();
    lines
}
