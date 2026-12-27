//! What the import asks the machine: the free bytes of a volume, and the memory there is.

use std::io;
use std::path::Path;

/// The bytes this user may still write on the volume of `folder`.
pub(super) fn free_bytes(folder: &Path) -> io::Result<u64> {
    let volume = rustix::fs::statvfs(folder)?;
    Ok(volume.f_bavail.saturating_mul(volume.f_frsize))
}

/// Half of the memory of the machine, or of what its control group may have if that is less.
pub(super) fn default_memory() -> Option<usize> {
    usize::try_from(memory()? / 2).ok()
}

#[cfg(target_os = "linux")]
fn memory() -> Option<u64> {
    let read = |path: &str| std::fs::read_to_string(path).ok();
    let physical = meminfo_total(&read("/proc/meminfo")?)?;
    let group = read("/proc/self/cgroup").and_then(|groups| group_limit(&groups, &read));
    Some(group.map_or(physical, |limit| limit.min(physical)))
}

#[cfg(not(target_os = "linux"))]
fn memory() -> Option<u64> {
    let output = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "hw.memsize"])
        .output()
        .ok()
        .filter(|output| output.status.success())?;
    std::str::from_utf8(&output.stdout)
        .ok()?
        .trim()
        .parse()
        .ok()
}

#[cfg(any(test, target_os = "linux"))]
fn meminfo_total(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1024)
}

/// The least limit from the groups of this process up to the root, in either version.
#[cfg(any(test, target_os = "linux"))]
fn group_limit(groups: &str, read: &dyn Fn(&str) -> Option<String>) -> Option<u64> {
    let limits = groups.lines().filter_map(|line| {
        let mut fields = line.splitn(3, ':');
        let (_, controllers, group) = (fields.next()?, fields.next()?, fields.next()?);
        let (root, file) = if controllers.is_empty() {
            ("/sys/fs/cgroup", "memory.max")
        } else if controllers.split(',').any(|c| c == "memory") {
            ("/sys/fs/cgroup/memory", "memory.limit_in_bytes")
        } else {
            return None;
        };
        let above = Path::new(group.trim_start_matches('/')).ancestors();
        above
            .filter_map(|group| {
                let path = Path::new(root).join(group).join(file);
                // "max" is no limit.
                read(path.to_str()?)?.trim().parse::<u64>().ok()
            })
            .min()
    });
    limits.min()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_memory_is_read_as_linux_writes_it() {
        let meminfo = "MemFree: 1 kB\nMemTotal:       16384 kB\n";
        assert_eq!(meminfo_total(meminfo), Some(16384 * 1024));
        let files = [
            ("/sys/fs/cgroup/a/b/memory.max", "max\n"),
            ("/sys/fs/cgroup/a/memory.max", "5000\n"),
            ("/sys/fs/cgroup/memory.max", "9000\n"),
            ("/sys/fs/cgroup/memory/c/memory.limit_in_bytes", "4000\n"),
        ];
        let read = |path: &str| {
            let file = files.iter().find(|(name, _)| *name == path);
            file.map(|&(_, text)| text.to_owned())
        };
        assert_eq!(group_limit("0::/a/b\n", &read), Some(5000));
        assert_eq!(
            group_limit("5:cpu:/c\n4:memory:/c\n0::/a\n", &read),
            Some(4000)
        );
        assert_eq!(group_limit("0::/elsewhere\n", &read), Some(9000));
        assert_eq!(group_limit("5:cpu:/c\n", &read), None);
    }

    #[test]
    fn this_machine_says_how_much_memory_and_room_it_has() {
        assert!(default_memory().is_some_and(|memory| memory > 1 << 20));
        assert!(free_bytes(&std::env::temp_dir()).unwrap() > 0);
    }
}
