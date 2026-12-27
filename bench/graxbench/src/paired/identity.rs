//! Which machine, boot and session a run belongs to, and refusing to pair two that differ.

use std::io;

use serde::{Deserialize, Serialize};

use super::{record::Record, Outcome};

const MACHINE: &str = "/etc/machine-id";
const BOOT: &str = "/proc/sys/kernel/random/boot_id";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Host {
    pub machine: String,
    /// What names a session: one boot of a machine, until it stops or is lost.
    pub boot: String,
    /// A further, stricter label from the runner: its name for one set of runs within a boot.
    pub session: String,
}

/// A value that identifies something: not blank, not all zeros and not the placeholder that an
/// image holds before its first boot.
fn identifying(value: &str, what: &str) -> Result<String, String> {
    let value = value.trim();
    if value.chars().all(|c| matches!(c, '0' | '-')) || value == "uninitialized" {
        return Err(format!("no {what} identity: {value:?}"));
    }
    Ok(value.into())
}

pub fn identify(read: &dyn Fn(&str) -> io::Result<String>, session: &str) -> Result<Host, String> {
    let host = |path: &str, what: &str| {
        let text = read(path).map_err(|error| format!("no {what} identity: {path}: {error}"))?;
        identifying(&text, what)
    };
    let machine = host(MACHINE, "machine")?;
    Ok(Host {
        // A script computes the same with `sha256sum`; the machine's own id is kept nowhere.
        machine: sha256_hex(format!("grax paired machine\n{machine}").as_bytes()),
        boot: host(BOOT, "boot")?,
        session: identifying(session, "session")?,
    })
}

/// Refuses two records as the halves of a pair unless they are of the two engines, of one machine,
/// boot, session, cell, pair of commits and driver source, and this reader knows every phase of
/// both.
pub fn pair(first: &str, second: &str) -> Outcome<()> {
    let half = |text| -> Outcome<(Record, Host)> {
        let record = Record::read(text)?;
        let kinds: Vec<_> = record.phases.iter().map(|phase| &*phase.kind).collect();
        record.require(&kinds)?;
        let host = record.host.clone();
        Ok((record, host.ok_or("a record with no host identity")?))
    };
    let ((one, first), (other, second)) = (half(first)?, half(second)?);
    let differing = [
        ("machine", first.machine != second.machine),
        ("boot", first.boot != second.boot),
        ("session", first.session != second.session),
        ("cell", one.cell != other.cell),
        ("commits", one.commits != other.commits),
        (
            "driver source",
            one.driver_source_sha256 != other.driver_source_sha256,
        ),
    ];
    match differing.iter().find(|(_, differs)| *differs) {
        Some((what, _)) => Err(format!("not a pair: the halves differ in {what}").into()),
        None if one.build.engine == other.build.engine => {
            Err("not a pair: both halves are of one engine".into())
        }
        None => Ok(()),
    }
}

pub fn is_sha256(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// SHA-256 (FIPS 180-4) as lower-case hex.
pub(super) fn sha256_hex(data: &[u8]) -> String {
    let mut sha = Sha256::new();
    sha.update(data);
    hex(&sha.finish())
}

pub(super) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// SHA-256 of bytes given in pieces.
pub(super) struct Sha256 {
    state: [u32; 8],
    /// The start of a block that is not yet whole.
    block: [u8; 64],
    bytes: u64,
}

impl Sha256 {
    pub(super) fn new() -> Self {
        Sha256 {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            block: [0; 64],
            bytes: 0,
        }
    }

    pub(super) fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let held = (self.bytes % 64) as usize;
            let (now, rest) = data.split_at(data.len().min(64 - held));
            self.block[held..held + now.len()].copy_from_slice(now);
            self.bytes += now.len() as u64;
            data = rest;
            if held + now.len() == 64 {
                compress(&mut self.state, &self.block);
            }
        }
    }

    pub(super) fn finish(mut self) -> [u8; 32] {
        // A one bit, zeros, and the length in bits, up to a whole number of 64-byte blocks.
        let bits = self.bytes * 8;
        self.update(&[0x80]);
        while self.bytes % 64 != 56 {
            self.update(&[0]);
        }
        self.update(&bits.to_be_bytes());
        let mut out = [0; 32];
        for (out, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(self.state) {
            *out = word.to_be_bytes();
        }
        out
    }
}

fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
    const ROUND: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut words = [0u32; 64];
    for (word, &bytes) in words.iter_mut().zip(block.as_chunks::<4>().0) {
        *word = u32::from_be_bytes(bytes);
    }
    for t in 16..64 {
        let (x, y) = (words[t - 15], words[t - 2]);
        let low = x.rotate_right(7) ^ x.rotate_right(18) ^ (x >> 3);
        let high = y.rotate_right(17) ^ y.rotate_right(19) ^ (y >> 10);
        words[t] = words[t - 16]
            .wrapping_add(low)
            .wrapping_add(words[t - 7])
            .wrapping_add(high);
    }
    let mut v = *state;
    for (round, word) in ROUND.iter().zip(words) {
        let [a, b, c, d, e, f, g, h] = v;
        let sigma1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
        let choice = (e & f) ^ (!e & g);
        let first = h
            .wrapping_add(sigma1)
            .wrapping_add(choice)
            .wrapping_add(*round)
            .wrapping_add(word);
        let sigma0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
        let majority = (a & b) ^ (a & c) ^ (b & c);
        let second = sigma0.wrapping_add(majority);
        v = [
            first.wrapping_add(second),
            a,
            b,
            c,
            d.wrapping_add(first),
            e,
            f,
            g,
        ];
    }
    for (word, added) in state.iter_mut().zip(v) {
        *word = word.wrapping_add(added);
    }
}

#[cfg(test)]
mod tests {
    use super::{super::record::Commits, *};

    /// `printf 'grax paired machine\n9f1c' | sha256sum`
    const MACHINE_9F1C: &str = "3e709175def0bc32e617246ca129a638d2680b3305dd04fbb242c9ea349b721d";

    fn fixed<'a>(machine: &'a str, boot: &'a str) -> impl Fn(&str) -> io::Result<String> + 'a {
        move |path| match path {
            MACHINE => Ok(format!("{machine}\n")),
            BOOT => Ok(format!("{boot}\n")),
            other => panic!("read {other}"),
        }
    }

    /// The standard's examples, and the machine id as `sha256sum` hashes it.
    #[test]
    fn the_identity_is_the_hashed_machine_the_boot_and_the_runner_s_session() {
        for (text, hash) in [
            (
                "",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
            (
                "abc",
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
            (
                "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
                "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
            ),
        ] {
            assert_eq!(sha256_hex(text.as_bytes()), hash);
        }
        let host = identify(&fixed("9f1c", "2b-7a"), "night-1").unwrap();
        assert_eq!(
            (&*host.machine, &*host.boot, &*host.session),
            (MACHINE_9F1C, "2b-7a", "night-1")
        );
    }

    #[test]
    fn bytes_given_in_pieces_hash_as_one() {
        let data: Vec<u8> = (0..200).collect();
        for length in [0, 1, 55, 56, 63, 64, 65, 128, 200] {
            let whole = sha256_hex(&data[..length]);
            for piece in [1, 7, 64, 90] {
                let mut sha = Sha256::new();
                data[..length]
                    .chunks(piece)
                    .for_each(|part| sha.update(part));
                assert_eq!(hex(&sha.finish()), whole, "{length} by {piece}");
            }
        }
    }

    #[test]
    fn a_missing_or_placeholder_identity_is_refused() {
        for value in ["", "  ", "0000", "00-00", "uninitialized"] {
            assert!(identify(&fixed(value, "b"), "s").is_err(), "{value:?}");
            assert!(identify(&fixed("m", value), "s").is_err(), "{value:?}");
            assert!(identify(&fixed("m", "b"), value).is_err(), "{value:?}");
        }
        let unreadable = |_: &str| Err(io::ErrorKind::NotFound.into());
        assert!(identify(&unreadable, "s").is_err());
    }

    #[test]
    fn halves_that_differ_in_any_part_are_no_pair() {
        // A check's record of this arm, and its like of the other.
        let record = |machine, boot, session| {
            let mut record = crate::paired::record::tests::checked();
            record.host = Some(identify(&fixed(machine, boot), session).unwrap());
            record.base_check.as_mut().unwrap().session = session.into();
            record
        };
        let theirs = |mut record: Record| {
            let other = if record.build.engine == "redb" {
                "rocksdb"
            } else {
                "redb"
            };
            crate::paired::record::tests::as_engine(&mut record, other);
            record.write().unwrap()
        };
        let line = |machine, boot, session| theirs(record(machine, boot, session));
        let first = record("m", "b", "s").write().unwrap();
        assert!(pair(&first, &line("m", "b", "s")).is_ok());
        let mut cell = record("m", "b", "s");
        cell.cell["name"] = "another".into();
        let mut commits = record("m", "b", "s");
        commits.commits = Some(Commits {
            redb: "1".repeat(40),
            rocksdb: "2".repeat(40),
        });
        let mut source = record("m", "b", "s");
        source.driver_source_sha256 = Some("3".repeat(64));
        for (other, what) in [
            (line("n", "b", "s"), "machine"),
            (line("m", "c", "s"), "boot"),
            (line("m", "b", "t"), "session"),
            (theirs(cell), "cell"),
            (theirs(commits), "commits"),
            (theirs(source), "driver source"),
            (first.clone(), "one engine"),
        ] {
            let refused = pair(&first, &other).unwrap_err().to_string();
            assert!(refused.ends_with(what), "{refused}");
        }
        let mut unhosted = crate::paired::record::tests::checked();
        unhosted.host = None;
        // The same host, with one phase in a version this reader does not know.
        let mut unknown =
            Record::read(&crate::paired::record::tests::measured().write().unwrap()).unwrap();
        unknown.phases[0].version = 2;
        for other in [
            "not a record\n".into(),
            unhosted.write().unwrap(),
            unknown.write().unwrap(),
            first.repeat(2),
        ] {
            assert!(pair(&first, &other).is_err(), "{other}");
            assert!(pair(&other, &first).is_err(), "{other}");
        }
    }
}
