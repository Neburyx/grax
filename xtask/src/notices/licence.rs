//! Licence expressions, held to the allowed list.

use std::collections::BTreeSet;

/// What may be shipped, best first: of the licences an `OR` offers, the one standing earliest here
/// is taken. A licence with an exception (`X WITH Y`) is an entry of its own, and none is listed.
/// What is not taken need not be listed: an unknown name or an exception beside a listed licence in
/// an `OR` is declined, and the notice names what was taken.
pub const ALLOWED: [&str; 9] = [
    "Apache-2.0",
    "MIT",
    "BSD-3-Clause",
    "BSD-2-Clause",
    "ISC",
    "0BSD",
    "CC0-1.0",
    "Zlib",
    "Unicode-3.0",
];

/// The licences to take for `expression`; `None` when it does not parse or the allowed list
/// cannot meet it. `/`, which old manifests write, is `OR`.
pub fn choose(expression: &str) -> Option<BTreeSet<&'static str>> {
    let spaced = expression
        .replace('/', " OR ")
        .replace('(', " ( ")
        .replace(')', " ) ");
    let mut words = spaced.split_whitespace().peekable();
    let chosen = any_of(&mut words)?;
    if words.next().is_some() {
        return None;
    }
    chosen.map(|ranks| ranks.into_iter().map(|rank| ALLOWED[rank]).collect())
}

type Words<'a> = std::iter::Peekable<std::str::SplitWhitespace<'a>>;
/// The places in [`ALLOWED`] of the licences taken; `None` when they cannot all be had.
type Ranks = Option<BTreeSet<usize>>;

/// `a OR b OR ..`: the alternative whose worst licence is best. The outer `None` is a parse error.
fn any_of(words: &mut Words) -> Option<Ranks> {
    let mut best = all_of(words)?;
    while words.next_if_eq(&"OR").is_some() {
        let other = all_of(words)?;
        let worst = |ranks: &Ranks| ranks.as_ref().and_then(|ranks| ranks.last().copied());
        if worst(&other).is_some_and(|new| worst(&best).is_none_or(|old| new < old)) {
            best = other;
        }
    }
    Some(best)
}

/// `a AND b AND ..`: every one of them.
fn all_of(words: &mut Words) -> Option<Ranks> {
    let mut all = one(words)?;
    while words.next_if_eq(&"AND").is_some() {
        let other = one(words)?;
        all = all.zip(other).map(|(mut all, other)| {
            all.extend(other);
            all
        });
    }
    Some(all)
}

fn one(words: &mut Words) -> Option<Ranks> {
    let word = words.next()?;
    if word == "(" {
        let inner = any_of(words)?;
        words.next_if_eq(&")")?;
        return Some(inner);
    }
    if matches!(word, ")" | "AND" | "OR" | "WITH") {
        return None;
    }
    let mut name = word.to_owned();
    if words.next_if_eq(&"WITH").is_some() {
        name = format!("{name} WITH {}", words.next()?);
    }
    let rank = ALLOWED.iter().position(|allowed| *allowed == name);
    Some(rank.map(|rank| BTreeSet::from([rank])))
}

/// Two phrases that the text of an allowed licence holds, as [`bare`] writes a text: one from its
/// start, and one from its end or that tells it from its neighbour.
fn phrases(licence: &str) -> [&'static str; 2] {
    const BSD: &str = "REDISTRIBUTION AND USE IN SOURCE AND BINARY FORMS";
    const ISC: &str = "PERMISSION TO USE, COPY, MODIFY, AND/OR DISTRIBUTE";
    match licence {
        "Apache-2.0" => [
            "TERMS AND CONDITIONS FOR USE, REPRODUCTION, AND DISTRIBUTION",
            "END OF TERMS AND CONDITIONS",
        ],
        "MIT" => [
            "PERMISSION IS HEREBY GRANTED, FREE OF CHARGE",
            "DEALINGS IN THE SOFTWARE",
        ],
        "BSD-3-Clause" => [BSD, "ENDORSE OR PROMOTE PRODUCTS"],
        "BSD-2-Clause" => [BSD, "POSSIBILITY OF SUCH DAMAGE"],
        "ISC" => [ISC, "PROVIDED THAT THE ABOVE COPYRIGHT NOTICE"],
        "0BSD" => [ISC, "FEE IS HEREBY GRANTED. THE SOFTWARE"],
        "CC0-1.0" => ["CC0", "WAIV"],
        "Zlib" => ["PROVIDED AS-IS", "ALTERED SOURCE VERSIONS"],
        _ => ["UNICODE LICENSE", "DEALINGS IN THESE DATA FILES"],
    }
}

/// `text` in capitals, without comment signs and quotes, every run of white space as one space.
fn bare(text: &str) -> String {
    let lines = text
        .lines()
        .map(|line| line.trim_start().trim_start_matches(['/', '*', '#', '!']));
    let words: Vec<&str> = lines.flat_map(str::split_whitespace).collect();
    let quotes = [
        '"', '\'', '`', '\u{2018}', '\u{2019}', '\u{201c}', '\u{201d}',
    ];
    words.join(" ").replace(quotes, "").to_uppercase()
}

/// Whether `text` holds both phrases of `licence`.
pub fn holds(text: &str, licence: &str) -> bool {
    let text = bare(text);
    // The text of BSD-3 holds all of BSD-2, and does not stand for it.
    let longer = licence == "BSD-2-Clause" && text.contains(phrases("BSD-3-Clause")[1]);
    !longer && phrases(licence).iter().all(|phrase| text.contains(phrase))
}

/// Whether `text` holds the opening words of the text of an allowed licence.
pub fn opens_a_text(text: &str) -> bool {
    let text = bare(text);
    ALLOWED.iter().any(|licence| {
        let [opening, second] = phrases(licence);
        // "CC0" alone is also a colour, or a part of a hash.
        text.contains(opening) && (*licence != "CC0-1.0" || text.contains(second))
    })
}
