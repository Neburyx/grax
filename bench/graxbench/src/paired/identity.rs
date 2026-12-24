//! Which machine, boot and session a run belongs to, and refusing to pair two that differ.

use std::io;

use serde::{Deserialize, Serialize};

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
    Ok(Host {
        machine: host(MACHINE, "machine")?,
        boot: host(BOOT, "boot")?,
        session: identifying(session, "session")?,
    })
}

impl Host {
    /// The line a report states its host on.
    pub fn line(&self) -> Result<String, serde_json::Error> {
        Ok(format!("host {}\n", serde_json::to_string(self)?))
    }

    fn of_report(report: &str) -> Result<Host, String> {
        let mut lines = report.lines().filter_map(|line| line.strip_prefix("host "));
        let (Some(line), None) = (lines.next(), lines.next()) else {
            return Err("a report without exactly one host line".into());
        };
        serde_json::from_str(line).map_err(|error| format!("a host line that is not one: {error}"))
    }
}

/// Refuses two reports as the halves of a pair unless machine, boot and session are the same.
pub fn pair(first: &str, second: &str) -> Result<(), String> {
    let (first, second) = (Host::of_report(first)?, Host::of_report(second)?);
    let differing = [
        ("machine", first.machine != second.machine),
        ("boot", first.boot != second.boot),
        ("session", first.session != second.session),
    ];
    match differing.iter().find(|(_, differs)| *differs) {
        Some((what, _)) => Err(format!("not a pair: the halves differ in {what}")),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixed<'a>(machine: &'a str, boot: &'a str) -> impl Fn(&str) -> io::Result<String> + 'a {
        move |path| match path {
            MACHINE => Ok(format!("{machine}\n")),
            BOOT => Ok(format!("{boot}\n")),
            other => panic!("read {other}"),
        }
    }

    #[test]
    fn the_identity_is_what_the_host_says_and_the_runner_s_session() {
        let host = identify(&fixed("9f1c", "2b-7a"), "night-1").unwrap();
        assert_eq!(
            host.line().unwrap(),
            "host {\"machine\":\"9f1c\",\"boot\":\"2b-7a\",\"session\":\"night-1\"}\n"
        );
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
        let line = |machine, boot, session| {
            let host = identify(&fixed(machine, boot), session).unwrap();
            format!("mode measure\n{}state\n", host.line().unwrap())
        };
        let first = line("m", "b", "s");
        assert_eq!(pair(&first, &line("m", "b", "s")), Ok(()));
        for (other, what) in [
            (line("n", "b", "s"), "machine"),
            (line("m", "c", "s"), "boot"),
            (line("m", "b", "t"), "session"),
        ] {
            let refused = pair(&first, &other).unwrap_err();
            assert!(refused.ends_with(what), "{refused}");
        }
        for other in ["mode check\n".into(), "host {}\n".into(), first.repeat(2)] {
            assert!(pair(&first, &other).is_err(), "{other}");
            assert!(pair(&other, &first).is_err(), "{other}");
        }
    }
}
