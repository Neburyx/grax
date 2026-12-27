use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use grax_core::Value;
use grax_import::{
    Error, GroupKind, Options, Parser, Piece, Reason, Row, Source, Spaces, MAX_ID_BYTES,
    MAX_LINE_BYTES,
};

fn nodes(labels: &[&str]) -> GroupKind {
    GroupKind::Nodes {
        labels: labels.iter().map(|&l| l.to_owned()).collect(),
    }
}

fn rels(rel_type: Option<&str>) -> GroupKind {
    GroupKind::Relationships {
        rel_type: rel_type.map(str::to_owned),
    }
}

/// Gives its first `split` bytes, then the rest.
struct Split<'a> {
    bytes: &'a [u8],
    split: usize,
}

impl Read for Split<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let most = if self.split > 0 {
            self.split
        } else {
            self.bytes.len()
        };
        let n = buf.len().min(most).min(self.bytes.len());
        buf[..n].copy_from_slice(&self.bytes[..n]);
        self.bytes = &self.bytes[n..];
        self.split = self.split.saturating_sub(n);
        Ok(n)
    }
}

/// Every row as text, then the refusals by position: what several threads would report.
fn read_all<R: Read>(
    files: Vec<(Arc<Path>, R)>,
    kind: GroupKind,
    options: Options,
) -> (Vec<String>, Vec<Error>) {
    let mut spaces = Spaces::default();
    let mut source = match Source::new(files, kind, options, &mut spaces) {
        Ok(source) => source,
        Err(error) => return (Vec::new(), vec![error]),
    };
    let header = Arc::clone(source.header());
    let names = header.properties();
    let (mut rows, mut errors) = (Vec::new(), Vec::new());
    let (mut piece, mut parser) = (Piece::default(), Parser::default());
    loop {
        match source.next_piece(&mut piece) {
            Ok(true) => {}
            Ok(false) => break,
            Err(error) => {
                errors.push(error);
                break;
            }
        }
        let mut found = parser.rows(&header, source.options(), &piece);
        let mut count = 0;
        while let Some(row) = found.next() {
            let (mut text, properties) = match row {
                Ok(Row::Node(node)) => {
                    let labels: Vec<&str> = node.labels().collect();
                    let id = node.id.map(|(space, id)| (spaces.name(space), id));
                    (format!("{} {id:?} {labels:?}", node.line), node.properties)
                }
                Ok(Row::Relationship(rel)) => {
                    let (from, to) = (spaces.name(rel.start.0), spaces.name(rel.end.0));
                    let text = format!(
                        "{} {from:?} {} -{}-> {to:?} {}",
                        rel.line, rel.start.1, rel.rel_type, rel.end.1
                    );
                    (text, rel.properties)
                }
                Err(error) => {
                    errors.push(error);
                    break;
                }
            };
            for (index, value) in properties.drain(..) {
                text.push_str(&format!(" {}={value:?}", names[index]));
            }
            rows.push(text);
            count += 1;
        }
        assert!(count == piece.rows() || !errors.is_empty());
    }
    errors.sort_by_key(Error::position);
    (rows, errors)
}

fn file(name: &str, bytes: &'static [u8]) -> (Arc<Path>, &'static [u8]) {
    (Path::new(name).into(), bytes)
}

fn rows(text: &'static str, kind: GroupKind) -> Vec<String> {
    let (rows, errors) = read_all(vec![file("f", text.as_bytes())], kind, Options::default());
    assert!(errors.is_empty(), "{}", errors[0]);
    rows
}

fn refusal(text: &[u8], kind: GroupKind) -> Error {
    let files = vec![(Path::new("f").into(), text)];
    let (_, mut errors) = read_all(files, kind, Options::default());
    assert!(!errors.is_empty(), "accepted {:?}", text);
    errors.remove(0)
}

#[test]
fn node_columns() {
    let text = "key:ID(Film),:LABEL,title,year:int,score:float,seen:boolean,tags:string[],n:long[],:IGNORE,c:char\n\
        t1,Movie;Short,\"a, \"\"b\"\"\",-5,+1.5e2,true,\"x;\"\"y\",1;2,zzz,é\n\
        t2,,\"\",,,,,,,\n";
    assert_eq!(
        rows(text, nodes(&["Title"])),
        [
            "2 Some((Some(\"Film\"), \"t1\")) [\"Title\", \"Movie\", \"Short\"] key=Str(\"t1\") \
             title=Str(\"a, \\\"b\\\"\") year=Int(-5) score=Float(150.0) seen=Bool(true) \
             tags=List([Str(\"x\"), Str(\"\\\"y\")]) n=List([Int(1), Int(2)]) c=Str(\"é\")",
            "3 Some((Some(\"Film\"), \"t2\")) [\"Title\"] key=Str(\"t2\") title=Str(\"\")",
        ]
    );
    // An unnamed id is not a property; a file may have no id at all.
    assert_eq!(rows(":ID\n7\n", nodes(&[])), ["2 Some((None, \"7\")) []"]);
    assert_eq!(rows("a\n x \n", nodes(&[])), ["2 None [] a=Str(\" x \")"]);
}

#[test]
fn relationship_columns_and_types() {
    let text = ":START_ID(Person),:END_ID(Film),:TYPE,rank:short\n1,2,DIRECTED,3\n4,5,,\n";
    assert_eq!(
        rows(text, rels(Some("ACTED_IN"))),
        [
            "2 Some(\"Person\") 1 -DIRECTED-> Some(\"Film\") 2 rank=Int(3)",
            "3 Some(\"Person\") 4 -ACTED_IN-> Some(\"Film\") 5",
        ]
    );
    let error = refusal(text.as_bytes(), rels(None));
    assert!(matches!(error.reason, Reason::NoType));
    assert_eq!(error.line, 3);
}

#[test]
fn headers_refused() {
    let cases: &[(&str, GroupKind, &str)] = &[
        ("a:date", nodes(&[]), "Grax has no `date` type"),
        ("a:point[]", nodes(&[]), "Grax has no `point` type"),
        ("a:vector{dimensions:3}", nodes(&[]), "options in braces"),
        (":ID{id-type:long}", nodes(&[]), "options in braces"),
        ("a:Int", nodes(&[]), "unknown column type `Int`"),
        ("a:int(x)", nodes(&[]), "unknown column type"),
        (":ID()", nodes(&[]), "needs a name"),
        (":ID(a", nodes(&[]), "unknown column type"),
        (":ID,:ID", nodes(&[]), "second `:ID`"),
        ("a,a:int", nodes(&[]), "second `a`"),
        ("a,", nodes(&[]), "needs a name"),
        (":int", nodes(&[]), "needs a name"),
        ("a b", nodes(&[]), "not a name a query can write"),
        ("match", nodes(&[]), "not a name a query can write"),
        ("a", nodes(&["1x"]), "not a name a query can write"),
        (":START_ID", nodes(&[]), "not allowed"),
        (":ID", rels(Some("T")), "not allowed"),
        (":START_ID", rels(Some("T")), "no `:END_ID`"),
        (":END_ID", rels(Some("T")), "no `:START_ID`"),
        (":START_ID,:END_ID", rels(None), "no `:TYPE`"),
        ("\"a", nodes(&[]), "quoted field"),
        ("", nodes(&[]), "no header line"),
    ];
    for (header, kind, part) in cases {
        let error = refusal(format!("{header}\n").as_bytes(), kind.clone());
        assert!(error.to_string().contains(part), "{header}: {error}");
        assert!(error.to_string().starts_with("f:1: "), "{error}");
    }
    for marks in [(b',', b',', b'"'), (b'\n', b';', b'"')] {
        let options = Options {
            delimiter: marks.0,
            array_delimiter: marks.1,
            quote: marks.2,
            ..Options::default()
        };
        let (_, errors) = read_all(vec![file("f", b"a\n")], nodes(&[]), options);
        assert!(matches!(errors[0].reason, Reason::Marks));
    }
}

#[test]
fn rows_refused() {
    let header = "k:ID,i:int,b:byte,l:long,d:double,f:boolean,c:char,a:long[],:LABEL\n";
    let cases: &[(&str, &str)] = &[
        ("1,,,,,,,", "has 8 fields, the header has 9"),
        ("1,,,,,,,,,", "has 10 fields"),
        ("", "blank line"),
        (",,,,,,,,", "empty id"),
        ("\"\",,,,,,,,", "empty id"),
        ("1,2147483648,,,,,,,", "out of range for an int"),
        ("1,,-129,,,,,,", "out of range for a byte"),
        ("1,,,9223372036854775808,,,,,", "out of range for a long"),
        ("1, 1,,,,,,,", "` 1` is not an int"),
        ("1,1.0,,,,,,,", "is not an int"),
        ("1,\"\",,,,,,,", "is not an int"),
        ("1,,,,NaN,,,,", "is not a finite number"),
        ("1,,,,1e999,,,,", "is not a finite number"),
        ("1,,,,inf,,,,", "is not a finite number"),
        ("1,,,,,TRUE,,,", "is not `true` or `false`"),
        ("1,,,,,,ab,,", "is not a single character"),
        ("1,,,,,,,1;;2,", "empty element"),
        ("1,,,,,,,\"\",", "empty element"),
        ("1,,,,,,,,A;", "empty element"),
        ("1,,,,,,,,\"\"", "empty element"),
        ("1,,,,,,,,a b", "not a name a query can write"),
        ("1,x\"y,,,,,,,", "a quote inside a field"),
        ("1,\"1\"2,,,,,,,", "text after the closing quote"),
        ("1,\"1,,,,,,,", "runs over the end of the line"),
        ("1,1\r2,,,,,,,", "line break inside a field"),
        ("1,\"1\r2\",,,,,,,", "line break inside a field"),
    ];
    for (row, part) in cases {
        let error = refusal(format!("{header}{row}\n").as_bytes(), nodes(&[]));
        assert!(error.to_string().contains(part), "{row}: {error}");
        assert_eq!(error.line, 2);
    }
    let error = refusal(format!("{header}1,x,,,,,,,\n").as_bytes(), nodes(&[]));
    assert_eq!(error.to_string(), "f:2: column `i:int`: `x` is not an int");
    let error = refusal(b"a\nok\n\xff\n", nodes(&[]));
    assert!(matches!(error.reason, Reason::Utf8) && error.line == 3);
    let long = format!("a:int\n\u{1}{}\n", "9".repeat(100));
    let message = refusal(long.as_bytes(), nodes(&[])).to_string();
    assert!(
        message.contains("`\\u{1}999") && message.len() < 120,
        "{message}"
    );
    for (length, ok) in [(MAX_ID_BYTES, true), (MAX_ID_BYTES + 1, false)] {
        let text = format!(":ID\n{}\n", "x".repeat(length));
        let files = vec![(Path::new("f").into(), text.as_bytes())];
        let (_, errors) = read_all(files, nodes(&[]), Options::default());
        assert_eq!(errors.is_empty(), ok);
    }
}

#[test]
fn line_length() {
    for piece_bytes in [1 << 10, 4 << 20, 32 << 20] {
        let options = Options {
            piece_bytes,
            ..Options::default()
        };
        for (length, ok) in [(MAX_LINE_BYTES, true), (MAX_LINE_BYTES + 1, false)] {
            let text = format!("a\r\ns\r\n{}\r\nt\r\n", "x".repeat(length));
            let files = vec![(Path::new("f").into(), text.as_bytes())];
            let (rows, errors) = read_all(files, nodes(&[]), options);
            assert_eq!((rows.len() == 3, errors.is_empty()), (ok, ok));
            if let Some(error) = errors.first() {
                assert!(matches!(error.reason, Reason::LineTooLong));
                assert_eq!(error.line, 3);
            }
        }
    }
}

#[test]
fn no_cut_changes_the_result() {
    // BOMs, CRLF, a header in its own file, an empty file and a last line with no ending.
    let files: [&[u8]; 4] = [
        b"\xef\xbb\xbfk:ID,v\r\n",
        b"\xef\xbb\xbf1,\"a\"\"b\"\r\n2,\r\n3,\xc3\xa9\r\n",
        b"",
        b"4,d\n5,e",
    ];
    let joined = |piece_bytes, split| {
        let options = Options {
            piece_bytes,
            ..Options::default()
        };
        let readers = files
            .iter()
            .enumerate()
            .map(|(i, &bytes)| (Path::new(&i.to_string()).into(), Split { bytes, split }));
        let (rows, errors) = read_all(readers.collect(), nodes(&[]), options);
        assert!(errors.is_empty(), "{}", errors[0]);
        rows
    };
    let whole = joined(1 << 20, 0);
    assert_eq!(whole.len(), 5);
    assert_eq!(
        whole[0],
        "1 Some((None, \"1\")) [] k=Str(\"1\") v=Str(\"a\\\"b\")"
    );
    assert_eq!(
        whole[3],
        "1 Some((None, \"4\")) [] k=Str(\"4\") v=Str(\"d\")"
    );
    for piece_bytes in 1..40 {
        for split in 0..30 {
            assert_eq!(joined(piece_bytes, split), whole, "{piece_bytes} {split}");
        }
    }
}

#[test]
fn a_broken_quoted_field_is_reported_where_it_began() {
    let text: &[u8] = b"a,b\r\n1,2\r\n3,\"first\r\nsecond\",4\r\n5,6\r\n";
    for piece_bytes in 1..=text.len() {
        let options = Options {
            piece_bytes,
            ..Options::default()
        };
        let (_, errors) = read_all(vec![file("f", text)], nodes(&[]), options);
        assert!(matches!(errors[0].reason, Reason::UnclosedQuote));
        assert_eq!(errors[0].line, 3, "{piece_bytes}");
    }
}

#[test]
fn other_marks_and_files_on_disk() {
    let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("reading");
    std::fs::create_dir_all(&folder).unwrap();
    let paths = [folder.join("header.csv"), folder.join("data.csv")];
    std::fs::write(&paths[0], "k:ID\tv:string[]\n").unwrap();
    std::fs::write(&paths[1], "'1'\t'a''b|c'\n").unwrap();
    let options = Options {
        delimiter: b'\t',
        array_delimiter: b'|',
        quote: b'\'',
        ..Options::default()
    };
    let mut spaces = Spaces::default();
    let mut source = Source::open(paths.to_vec(), nodes(&[]), options, &mut spaces).unwrap();
    let header = Arc::clone(source.header());
    let (mut piece, mut parser) = (Piece::default(), Parser::default());
    assert!(source.next_piece(&mut piece).unwrap());
    let mut found = parser.rows(&header, source.options(), &piece);
    let Some(Ok(Row::Node(node))) = found.next() else {
        panic!("no row");
    };
    let values = &node.properties[1].1;
    assert!(matches!(values, Value::List(v) if matches!(&v[0], Value::Str(s) if s == "a'b")));
    assert!(found.next().is_none());
    assert!(!source.next_piece(&mut piece).unwrap());

    let missing = vec![folder.join("absent.csv")];
    let error = Source::open(missing, nodes(&[]), options, &mut spaces)
        .err()
        .unwrap();
    assert!(matches!(error.reason, Reason::Io(_)));
    std::fs::remove_dir_all(&folder).unwrap();
}
