use crate::artifact::{
    canonical_bytes, content_sha256, publish_new, read_verified_artifact, ArtifactDocument,
    ArtifactIdentity,
};
use crate::provenance::{
    hex, seal_host, validate_host, validate_resource, HostQualification, ResourceEnvelope,
    APPROVED_CACHE_BYTES, APPROVED_MEMORY_BYTES, DEVICE_SERIAL, DMI_UUID, FILESYSTEM_UUID,
    HOST_COMPOSITE_SHA256, HOST_MANIFEST_ID, INSTANCE_ID, INSTANCE_TYPE, MACHINE_ID_SHA256,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

pub const PREFLIGHT_KIND: &str = "phase0_slice2_host_preflight";
pub const PREFLIGHT_FAILURE_KIND: &str = "phase0_slice2_host_preflight_failure";
pub const MANIFEST_PUBLICATION_COMMIT: &str = "ad32a8f93d824c91e45b07e1676eaec775247fad";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LiveHostCapture {
    pub exact: BTreeMap<String, String>,
    pub observational: BTreeMap<String, String>,
    pub source_sha256: BTreeMap<String, String>,
    pub host_projection: HostQualification,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PreflightOutcome {
    Authoritative,
    NotAuthoritative,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostPreflightRecord {
    pub schema_version: u32,
    pub kind: String,
    pub captured_utc_unix_seconds: u64,
    pub operator: String,
    pub checkout_path: String,
    pub repository_revision: String,
    pub manifest_id: String,
    pub manifest_publication_commit: String,
    pub capture: LiveHostCapture,
    pub resources: ResourceEnvelope,
    pub exact_match_census: u32,
    pub outcome: PreflightOutcome,
    pub reason_codes: Vec<String>,
}

impl ArtifactDocument for HostPreflightRecord {
    fn kind(&self) -> &str {
        &self.kind
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PublishedPreflight {
    pub record: HostPreflightRecord,
    pub artifact: ArtifactIdentity,
}

pub type QualifiedPreflight = HostPreflightRecord;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostPreflightFailure {
    pub schema_version: u32,
    pub kind: String,
    pub captured_utc_unix_seconds: u64,
    pub operator: String,
    pub checkout_path: String,
    pub outcome: PreflightOutcome,
    pub diagnostic: String,
}

impl ArtifactDocument for HostPreflightFailure {
    fn kind(&self) -> &str {
        &self.kind
    }
}

trait HostProbe {
    fn capture(&self, operator: &str, repository: &Path) -> Result<LiveHostCapture, String>;
}

struct SystemHostProbe;

impl HostProbe for SystemHostProbe {
    fn capture(&self, operator: &str, repository: &Path) -> Result<LiveHostCapture, String> {
        capture_system_host(operator, repository)
    }
}

pub fn capture_live_host(operator: &str, repository: &Path) -> Result<LiveHostCapture, String> {
    capture_with_probe(&SystemHostProbe, operator, repository)
}

fn capture_with_probe(
    probe: &dyn HostProbe,
    operator: &str,
    repository: &Path,
) -> Result<LiveHostCapture, String> {
    probe.capture(operator, repository)
}

fn capture_system_host(operator: &str, repository: &Path) -> Result<LiveHostCapture, String> {
    validate_text("operator", operator)?;
    let mut capture = CaptureBuilder::default();

    let token = capture.command_with_stdin_hidden(
        "imds.token",
        "curl",
        &[
            "-fsS",
            "--connect-timeout",
            "2",
            "--max-time",
            "5",
            "-X",
            "PUT",
            "-H",
            "X-aws-ec2-metadata-token-ttl-seconds: 60",
            "http://169.254.169.254/latest/api/token",
        ],
    )?;
    for (key, endpoint) in [
        ("ec2.instance_id", "instance-id"),
        ("ec2.instance_type", "instance-type"),
        ("ec2.ami_id", "ami-id"),
        ("ec2.availability_zone", "placement/availability-zone"),
        ("ec2.region", "placement/region"),
    ] {
        let value = capture.imds(key, endpoint, &token)?;
        capture.fact(key, value)?;
    }
    let hostname = capture.imds("ec2.hostname", "hostname", &token)?;
    capture.observe("ec2.hostname", hostname)?;
    let static_hostname = capture.command("host.hostnamectl", "hostnamectl", &["--static"])?;
    capture.observe("host.static_hostname", static_hostname)?;
    let document = capture.imds(
        "ec2.identity_document",
        "dynamic/instance-identity/document",
        &token,
    )?;
    let document: serde_json::Value = serde_json::from_str(&document)
        .map_err(|error| format!("IMDS identity document is invalid JSON: {error}"))?;
    capture.fact("ec2.pending_time", json_string(&document, "pendingTime")?)?;

    capture.file_fact(
        "ec2.cloud_init_instance_id",
        "/var/lib/cloud/data/instance-id",
    )?;
    for (key, path) in [
        ("dmi.sys_vendor", "/sys/class/dmi/id/sys_vendor"),
        ("dmi.product_name", "/sys/class/dmi/id/product_name"),
        ("dmi.product_uuid", "/sys/class/dmi/id/product_uuid"),
        (
            "dmi.chassis_asset_tag",
            "/sys/class/dmi/id/chassis_asset_tag",
        ),
        ("dmi.board_asset_tag", "/sys/class/dmi/id/board_asset_tag"),
    ] {
        capture.file_fact(key, path)?;
    }
    let machine_id = capture.file("identity.machine_id", "/etc/machine-id")?;
    capture.fact(
        "identity.machine_id_sha256",
        hex(&Sha256::digest(machine_id.as_bytes())),
    )?;

    let lscpu = capture.command("cpu.lscpu", "lscpu", &[])?;
    let lscpu = parse_colon_map(&lscpu)?;
    for (key, field) in [
        ("cpu.architecture", "Architecture"),
        ("cpu.vendor", "Vendor ID"),
        ("cpu.model", "Model name"),
        ("cpu.logical", "CPU(s)"),
        ("cpu.threads_per_core", "Thread(s) per core"),
        ("cpu.cores_per_socket", "Core(s) per socket"),
        ("cpu.sockets", "Socket(s)"),
        ("cpu.numa_nodes", "NUMA node(s)"),
        ("cpu.numa_node0", "NUMA node0 CPU(s)"),
    ] {
        capture.fact(key, required(&lscpu, field)?)?;
    }
    capture.file_fact("cpu.online", "/sys/devices/system/cpu/online")?;
    let cpuinfo = capture.file("cpu.proc_cpuinfo", "/proc/cpuinfo")?;
    capture.fact("cpu.microcode", proc_first(&cpuinfo, "microcode")?)?;
    let mut flags = proc_first(&cpuinfo, "flags")?
        .split_ascii_whitespace()
        .map(str::to_string)
        .collect::<BTreeSet<_>>();
    let normalized_flags = flags.iter().cloned().collect::<Vec<_>>().join(" ") + "\n";
    flags.clear();
    capture.fact(
        "cpu.flags_sha256",
        hex(&Sha256::digest(normalized_flags.as_bytes())),
    )?;
    capture.command_fact("memory.page_size", "getconf", &["PAGE_SIZE"])?;
    let meminfo = capture.file("memory.proc_meminfo", "/proc/meminfo")?;
    for (key, field) in [
        ("memory.total_kib", "MemTotal"),
        ("memory.swap_kib", "SwapTotal"),
        ("memory.huge_pages_total", "HugePages_Total"),
        ("memory.huge_page_size_kib", "Hugepagesize"),
    ] {
        capture.fact(key, meminfo_value(&meminfo, field)?)?;
    }
    let swaps = capture.file("memory.proc_swaps", "/proc/swaps")?;
    capture.fact(
        "memory.swap_devices",
        swaps.lines().skip(1).count().to_string(),
    )?;
    let free = capture.command("memory.free_b", "free", &["-b"])?;
    capture.observe("memory.free_b", free)?;
    let swapon = capture.command_allow_empty("memory.swapon", "swapon", &["--show"])?;
    if !swapon.trim().is_empty() {
        return Err("swapon --show reported an unexpected swap device".into());
    }

    let evidence_mount = capture.command(
        "storage.evidence_findmnt",
        "findmnt",
        &[
            "-n",
            "-o",
            "SOURCE,FSTYPE,VFS-OPTIONS,FS-OPTIONS",
            "--target",
            "/bench/grax",
        ],
    )?;
    capture.fact("storage.evidence_mount", evidence_mount)?;
    capture.command_fact(
        "storage.evidence_target",
        "findmnt",
        &["-n", "-o", "TARGET", "--target", "/bench/grax"],
    )?;
    for (key, column) in [
        ("storage.mount_source", "SOURCE"),
        ("storage.mount_type", "FSTYPE"),
    ] {
        let value = capture.command(
            key,
            "findmnt",
            &["-n", "-o", column, "--target", "/bench/grax"],
        )?;
        capture.fact(key, value)?;
    }
    for (key, column) in [
        ("storage.mount_vfs_options", "VFS-OPTIONS"),
        ("storage.mount_fs_options", "FS-OPTIONS"),
    ] {
        let value = capture.command(
            key,
            "findmnt",
            &["-n", "-o", column, "--target", "/bench/grax"],
        )?;
        capture.fact(key, normalized_csv_set(&value))?;
    }
    let disk = capture.command(
        "storage.evidence_lsblk",
        "lsblk",
        &[
            "-dn",
            "-P",
            "-b",
            "-o",
            "NAME,MODEL,SERIAL,SIZE,ROTA,LOG-SEC,PHY-SEC",
            "/dev/nvme1n1",
        ],
    )?;
    let disk = parse_lsblk(&disk)?;
    for (key, field) in [
        ("storage.name", "NAME"),
        ("storage.model", "MODEL"),
        ("storage.serial", "SERIAL"),
        ("storage.capacity_bytes", "SIZE"),
        ("storage.rotational", "ROTA"),
        ("storage.logical_block_bytes", "LOG_SEC"),
        ("storage.physical_block_bytes", "PHY_SEC"),
    ] {
        capture.fact(key, required(&disk, field)?)?;
    }
    capture.command_fact(
        "storage.full_lsblk",
        "lsblk",
        &[
            "-P",
            "-b",
            "-o",
            "NAME,TYPE,SIZE,FSTYPE,FSVER,LABEL,UUID,MOUNTPOINTS",
            "/dev/nvme1n1",
        ],
    )?;
    capture.file_fact("storage.device_numbers", "/sys/class/block/nvme1n1/dev")?;
    capture.file_fact("storage.namespace", "/sys/class/block/nvme1n1/nsid")?;
    for (key, path) in [
        ("storage.sectors", "/sys/class/block/nvme1n1/size"),
        (
            "storage.sysfs_rotational",
            "/sys/class/block/nvme1n1/queue/rotational",
        ),
        (
            "storage.sysfs_logical_block_bytes",
            "/sys/class/block/nvme1n1/queue/logical_block_size",
        ),
        (
            "storage.sysfs_physical_block_bytes",
            "/sys/class/block/nvme1n1/queue/physical_block_size",
        ),
        (
            "storage.minimum_io_bytes",
            "/sys/class/block/nvme1n1/queue/minimum_io_size",
        ),
        (
            "storage.optimal_io_bytes",
            "/sys/class/block/nvme1n1/queue/optimal_io_size",
        ),
    ] {
        capture.file_fact(key, path)?;
    }
    let udev = capture.command(
        "storage.udev",
        "udevadm",
        &["info", "--query=property", "--name=/dev/nvme1n1"],
    )?;
    let udev = normalized_lines(
        &udev
            .lines()
            .filter(|line| {
                [
                    "DEVNAME=",
                    "DEVPATH=",
                    "DEVTYPE=",
                    "ID_FS_TYPE=",
                    "ID_FS_UUID=",
                    "ID_NSID=",
                    "ID_PATH=",
                    "ID_SERIAL_SHORT=",
                    "ID_WWN=",
                ]
                .iter()
                .any(|prefix| line.starts_with(prefix))
            })
            .collect::<Vec<_>>()
            .join("\n"),
    );
    capture.fact(
        "storage.udev_sha256",
        hex(&Sha256::digest((udev + "\n").as_bytes())),
    )?;
    let blkid = capture.command(
        "storage.blkid",
        "blkid",
        &["-p", "-o", "export", "/dev/nvme1n1"],
    )?;
    let blkid = parse_equals_map(&blkid)?;
    for (key, field) in [
        ("filesystem.blkid_type", "TYPE"),
        ("filesystem.blkid_version", "VERSION"),
        ("filesystem.blkid_label", "LABEL"),
        ("filesystem.blkid_uuid", "UUID"),
    ] {
        capture.fact(key, required(&blkid, field)?)?;
    }
    let ext4 = capture.command("storage.tune2fs", "tune2fs", &["-l", "/dev/nvme1n1"])?;
    let ext4 = parse_colon_map(&ext4)?;
    for (key, field) in [
        ("filesystem.label", "Filesystem volume name"),
        ("filesystem.uuid", "Filesystem UUID"),
        ("filesystem.state", "Filesystem state"),
        ("filesystem.errors", "Errors behavior"),
        ("filesystem.inodes", "Inode count"),
        ("filesystem.blocks", "Block count"),
        ("filesystem.block_size", "Block size"),
        ("filesystem.fragment_size", "Fragment size"),
    ] {
        capture.fact(key, required(&ext4, field)?)?;
    }
    capture.fact(
        "filesystem.features",
        normalized_set(&required(&ext4, "Filesystem features")?),
    )?;
    let fstab = capture.file("storage.fstab", "/etc/fstab")?;
    capture.fact("filesystem.fstab", normalized_fstab_line(&fstab, "/bench")?)?;
    let capacity = capture.command("storage.df", "df", &["-B1", "-T", "/bench"])?;
    capture.observe("filesystem.capacity", capacity)?;
    let root_mount = capture.command(
        "storage.root_findmnt",
        "findmnt",
        &["-n", "-o", "SOURCE,FSTYPE,VFS-OPTIONS", "--target", "/"],
    )?;
    capture.fact("root.mount", root_mount)?;
    let root_device = capture.command(
        "storage.root_lsblk",
        "lsblk",
        &[
            "-dn",
            "-P",
            "-b",
            "-o",
            "NAME,MODEL,SERIAL,SIZE,ROTA,LOG-SEC,PHY-SEC",
            "/dev/nvme0n1",
        ],
    )?;
    capture.fact("root.device", root_device)?;
    capture.command_fact(
        "root.filesystem_uuid",
        "findmnt",
        &["-n", "-o", "UUID", "--target", "/"],
    )?;
    capture.fact("root.fstab", normalized_fstab_line(&fstab, "/")?)?;

    let os_release = capture.file("os.release", "/etc/os-release")?;
    let os_release = parse_equals_map(&os_release)?;
    capture.fact(
        "os.pretty_name",
        unquote(&required(&os_release, "PRETTY_NAME")?),
    )?;
    capture.fact(
        "os.version_id",
        unquote(&required(&os_release, "VERSION_ID")?),
    )?;
    capture.command_fact("kernel.release", "uname", &["-r"])?;
    capture.command_fact("kernel.build", "uname", &["-v"])?;
    let uname_all = capture.command("kernel.uname_all", "uname", &["-a"])?;
    capture.observe("kernel.uname_all", uname_all)?;
    capture.file_fact("kernel.command_line", "/proc/cmdline")?;
    capture.command_fact("security.selinux", "getenforce", &[])?;
    capture.command_fact(
        "clock.ntp_synchronized",
        "timedatectl",
        &["show", "-p", "NTPSynchronized", "--value"],
    )?;
    capture.command_fact(
        "clock.local_rtc",
        "timedatectl",
        &["show", "-p", "LocalRTC", "--value"],
    )?;
    let timezone = std::fs::read("/etc/localtime")
        .map_err(|error| format!("required timezone source failed: {error}"))?;
    capture
        .source_sha256
        .insert("clock.timezone".into(), hex(&Sha256::digest(&timezone)));
    capture.fact("clock.timezone_sha256", hex(&Sha256::digest(&timezone)))?;
    capture.command_fact("os.virtualization", "systemd-detect-virt", &[])?;
    capture.command_fact(
        "cgroup.filesystem",
        "stat",
        &["-fc", "%T", "/sys/fs/cgroup"],
    )?;
    let controllers = capture.file("cgroup.controllers", "/sys/fs/cgroup/cgroup.controllers")?;
    capture.fact("cgroup.controllers", normalized_set(&controllers))?;
    let systemd = capture.command("systemd.version", "systemd-run", &["--version"])?;
    capture.fact("systemd.version", first_line(&systemd)?)?;
    capture.shell_fact("limits.open_files", "ulimit -n")?;
    capture.shell_fact("limits.user_processes", "ulimit -u")?;
    for (key, setting) in [
        ("vm.swappiness", "vm.swappiness"),
        ("vm.overcommit_memory", "vm.overcommit_memory"),
        ("vm.dirty_ratio", "vm.dirty_ratio"),
        ("vm.dirty_background_ratio", "vm.dirty_background_ratio"),
    ] {
        capture.command_fact(key, "sysctl", &["-n", setting])?;
    }

    capture_native_tools(&mut capture)?;
    capture_rust_tools(&mut capture, repository)?;
    for (key, relative) in [
        ("budget.bench_readme_sha256", "bench/README.md"),
        ("budget.cgroup_wrapper_sha256", "bench/run-in-cgroup.sh"),
        ("budget.neo4j_launcher_sha256", "bench/neo4j/neo4j-up.sh"),
    ] {
        let bytes = std::fs::read(repository.join(relative))
            .map_err(|error| format!("required budget declaration {relative} failed: {error}"))?;
        capture
            .source_sha256
            .insert(key.into(), hex(&Sha256::digest(&bytes)));
        capture.fact(key, hex(&Sha256::digest(&bytes)))?;
    }

    let exact = &capture.exact;
    let composite = [
        required(exact, "ec2.instance_id")?,
        required(exact, "ec2.instance_type")?,
        required(exact, "dmi.product_uuid")?,
        required(exact, "storage.serial")?,
        required(exact, "filesystem.uuid")?,
        required(exact, "identity.machine_id_sha256")?,
    ]
    .join("\n")
        + "\n";
    capture.fact(
        "identity.composite_sha256",
        hex(&Sha256::digest(composite.as_bytes())),
    )?;

    let host_projection = seal_host(HostQualification {
        record_schema_version: 1,
        capture_sha256: String::new(),
        captured_utc_unix_seconds: unix_now()?,
        capture_operator: operator.into(),
        host_manifest_id: HOST_MANIFEST_ID.into(),
        composite_sha256: required(&capture.exact, "identity.composite_sha256")?,
        instance_id: required(&capture.exact, "ec2.instance_id")?,
        instance_type: required(&capture.exact, "ec2.instance_type")?,
        dmi_uuid: required(&capture.exact, "dmi.product_uuid")?,
        machine_id_sha256: required(&capture.exact, "identity.machine_id_sha256")?,
        filesystem_mount: required(&capture.exact, "storage.evidence_target")?,
        filesystem_type: required(&capture.exact, "storage.evidence_mount")?
            .split_ascii_whitespace()
            .nth(1)
            .ok_or_else(|| "evidence filesystem type is missing".to_string())?
            .into(),
        filesystem_uuid: required(&capture.exact, "filesystem.uuid")?,
        device_name: required(&capture.exact, "storage.name")?,
        device_major: required(&capture.exact, "storage.device_numbers")?
            .split_once(':')
            .ok_or_else(|| "device numbers are malformed".to_string())?
            .0
            .parse()
            .map_err(|_| "device major is malformed")?,
        device_minor: required(&capture.exact, "storage.device_numbers")?
            .split_once(':')
            .ok_or_else(|| "device numbers are malformed".to_string())?
            .1
            .parse()
            .map_err(|_| "device minor is malformed")?,
        device_serial: required(&capture.exact, "storage.serial")?,
        architecture: required(&capture.exact, "cpu.architecture")?,
        cpu_model: required(&capture.exact, "cpu.model")?,
        ami_id: required(&capture.exact, "ec2.ami_id")?,
        region: required(&capture.exact, "ec2.region")?,
        os_release: required(&capture.exact, "os.pretty_name")?,
        kernel_release: required(&capture.exact, "kernel.release")?,
        device_capacity_bytes: parse_u64(&capture.exact, "storage.capacity_bytes")?,
        logical_block_bytes: parse_u32(&capture.exact, "storage.logical_block_bytes")?,
        physical_block_bytes: parse_u32(&capture.exact, "storage.physical_block_bytes")?,
        mount_options: required(&capture.exact, "storage.evidence_mount")?
            .split_ascii_whitespace()
            .skip(2)
            .flat_map(|field| field.split(','))
            .map(str::to_string)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
        ext4_features: required(&capture.exact, "filesystem.features")?
            .split_ascii_whitespace()
            .map(str::to_string)
            .collect(),
        rustc_version: required(&capture.exact, "rust.rustc_short")?,
        cargo_version: required(&capture.exact, "rust.cargo_short")?,
        nextest_version: required(&capture.exact, "rust.nextest_short")?,
        rustfmt_version: required(&capture.exact, "rust.rustfmt")?,
        clippy_version: required(&capture.exact, "rust.clippy")?,
    })?;
    Ok(LiveHostCapture {
        exact: capture.exact,
        observational: capture.observational,
        source_sha256: capture.source_sha256,
        host_projection,
    })
}

pub fn capture_resource_envelope() -> Result<ResourceEnvelope, String> {
    if std::env::consts::OS != "linux" || std::env::consts::ARCH != "x86_64" {
        return Err("preflight requires Linux x86_64".into());
    }
    let cgroup = std::fs::read_to_string("/proc/self/cgroup")
        .map_err(|error| format!("cannot read current cgroup: {error}"))?;
    let encoded = cgroup
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .ok_or_else(|| "current process is not in a cgroup-v2 hierarchy".to_string())?;
    let decoded = decode_systemd_path(encoded)?;
    let directory = Path::new("/sys/fs/cgroup").join(decoded.trim_start_matches('/'));
    let memory_max_bytes = parse_file_u64(&directory.join("memory.max"))?;
    let memory_swap_max_bytes = parse_file_u64(&directory.join("memory.swap.max"))?;
    let cpu_max = read_required(&directory.join("cpu.max"))?;
    let fields = cpu_max.split_ascii_whitespace().collect::<Vec<_>>();
    if fields.len() != 2 || fields[0] == "max" {
        return Err("current cgroup has no finite CPU quota".into());
    }
    let quota = fields[0]
        .parse::<u64>()
        .map_err(|_| "invalid cgroup CPU quota")?;
    let period = fields[1]
        .parse::<u64>()
        .map_err(|_| "invalid cgroup CPU period")?;
    if period == 0 || quota % period != 0 {
        return Err("current cgroup CPU quota is not an integral core count".into());
    }
    let cpu_quota_cores =
        u32::try_from(quota / period).map_err(|_| "current cgroup CPU quota overflows u32")?;
    let cpu_quota_micros_per_second = quota
        .checked_mul(1_000_000)
        .and_then(|value| value.checked_div(period))
        .ok_or_else(|| "current cgroup CPU quota conversion overflowed".to_string())?;
    Ok(ResourceEnvelope {
        verifier_schema_version: 1,
        memory_max_bytes,
        memory_swap_max_bytes,
        cpu_quota_cores,
        cpu_quota_micros_per_second,
        cpu_accounting: directory.join("cpu.stat").is_file(),
        memory_accounting: directory.join("memory.current").is_file(),
        engine_ceiling_bytes: 11 * 1024 * 1024 * 1024,
        redb_cache_bytes: APPROVED_CACHE_BYTES,
    })
}

pub fn build_preflight_record(
    operator: &str,
    repository: &Path,
    capture: LiveHostCapture,
    resources: ResourceEnvelope,
) -> Result<HostPreflightRecord, String> {
    validate_text("operator", operator)?;
    let checkout = repository
        .canonicalize()
        .map_err(|error| format!("checkout path unavailable: {error}"))?;
    let checkout_path = checkout.display().to_string();
    let revision = git(repository, &["rev-parse", "HEAD"])?;
    let publication = git(
        repository,
        &[
            "log",
            "--diff-filter=A",
            "--format=%H",
            "--",
            "plan/rocksdb/phases/0/evidence/1a-authoritative-host-manifest.md",
        ],
    )?
    .lines()
    .last()
    .unwrap_or_default()
    .to_string();
    let dirty = !git(
        repository,
        &["status", "--porcelain", "--untracked-files=no"],
    )?
    .is_empty();
    let mut reasons = validate_live_capture(&capture).err().unwrap_or_default();
    if validate_resource(&resources).is_err() {
        reasons.push("resource_envelope".into());
    }
    if checkout_path != "/bench/grax" {
        reasons.push("checkout_path".into());
    }
    if revision.len() != 40
        || !revision
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        reasons.push("repository_revision".into());
    }
    if dirty {
        reasons.push("tracked_worktree_dirty".into());
    }
    if publication != MANIFEST_PUBLICATION_COMMIT {
        reasons.push("manifest_publication_commit".into());
    }
    reasons.sort();
    reasons.dedup();
    Ok(HostPreflightRecord {
        schema_version: 1,
        kind: PREFLIGHT_KIND.into(),
        captured_utc_unix_seconds: unix_now()?,
        operator: operator.into(),
        checkout_path,
        repository_revision: revision,
        manifest_id: HOST_MANIFEST_ID.into(),
        manifest_publication_commit: publication,
        exact_match_census: capture.exact.len() as u32,
        outcome: if reasons.is_empty() {
            PreflightOutcome::Authoritative
        } else {
            PreflightOutcome::NotAuthoritative
        },
        reason_codes: reasons,
        capture,
        resources,
    })
}

pub fn validate_live_capture(capture: &LiveHostCapture) -> Result<(), Vec<String>> {
    let expected = expected_frozen_facts();
    let mut reasons = Vec::new();
    for (key, value) in &expected {
        match capture.exact.get(key) {
            None => reasons.push(format!("missing:{key}")),
            Some(actual) if actual != value => reasons.push(format!("mismatch:{key}")),
            Some(_) => {}
        }
    }
    for key in capture.exact.keys() {
        if !expected.contains_key(key) {
            reasons.push(format!("unexpected:{key}"));
        }
    }
    if validate_host(&capture.host_projection).is_err() {
        reasons.push("host_projection".into());
    }
    let required_transcripts = [
        "imds.token",
        "ec2.instance_id",
        "ec2.instance_type",
        "ec2.ami_id",
        "ec2.availability_zone",
        "ec2.region",
        "ec2.identity_document",
        "dmi.product_uuid",
        "identity.machine_id",
        "cpu.lscpu",
        "cpu.proc_cpuinfo",
        "memory.proc_meminfo",
        "memory.proc_swaps",
        "memory.free_b",
        "memory.swapon",
        "storage.evidence_findmnt",
        "storage.evidence_lsblk",
        "storage.full_lsblk",
        "storage.udev",
        "storage.blkid",
        "storage.tune2fs",
        "storage.fstab",
        "storage.df",
        "storage.root_findmnt",
        "storage.root_lsblk",
        "os.release",
        "kernel.release",
        "kernel.build",
        "kernel.uname_all",
        "kernel.command_line",
        "security.selinux",
        "clock.ntp_synchronized",
        "clock.local_rtc",
        "cgroup.controllers",
        "rust.toolchain_declaration",
        "rust.active",
        "rust.components",
        "rust.targets",
        "budget.bench_readme_sha256",
        "budget.cgroup_wrapper_sha256",
        "budget.neo4j_launcher_sha256",
    ];
    let source_census_sha256 = hex(&Sha256::digest(
        (capture
            .source_sha256
            .keys()
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
            + "\n")
            .as_bytes(),
    ));
    if capture.source_sha256.is_empty()
        || required_transcripts
            .iter()
            .any(|key| !capture.source_sha256.contains_key(*key))
        || capture.source_sha256.values().any(|value| {
            value.len() != 64
                || !value
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
                || value.bytes().all(|byte| byte == b'0')
        })
        || source_census_sha256
            != "eae010b9e8f693519d71e4161a74ea04aa5e80f270f638ef08f71ef417fe2b6b"
    {
        reasons.push("source_transcripts".into());
    }
    reasons.sort();
    reasons.dedup();
    if reasons.is_empty() {
        Ok(())
    } else {
        Err(reasons)
    }
}

pub fn validate_preflight_record(record: &HostPreflightRecord) -> Result<(), Vec<String>> {
    let mut reasons = validate_live_capture(&record.capture)
        .err()
        .unwrap_or_default();
    if record.schema_version != 1 || record.kind != PREFLIGHT_KIND {
        reasons.push("record_shape".into());
    }
    if record.manifest_id != HOST_MANIFEST_ID {
        reasons.push("manifest_id".into());
    }
    if record.manifest_publication_commit != MANIFEST_PUBLICATION_COMMIT {
        reasons.push("manifest_publication_commit".into());
    }
    if record.checkout_path != "/bench/grax" {
        reasons.push("checkout_path".into());
    }
    if record.repository_revision.len() != 40
        || !record
            .repository_revision
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        reasons.push("repository_revision".into());
    }
    if record.operator != record.capture.host_projection.capture_operator
        || record.captured_utc_unix_seconds
            < record.capture.host_projection.captured_utc_unix_seconds
        || record
            .captured_utc_unix_seconds
            .saturating_sub(record.capture.host_projection.captured_utc_unix_seconds)
            > 3_600
    {
        reasons.push("capture_identity_or_time".into());
    }
    if validate_resource(&record.resources).is_err() {
        reasons.push("resource_envelope".into());
    }
    if record.exact_match_census != record.capture.exact.len() as u32 {
        reasons.push("exact_match_census".into());
    }
    if record.outcome != PreflightOutcome::Authoritative || !record.reason_codes.is_empty() {
        reasons.push("not_authoritative".into());
    }
    reasons.sort();
    reasons.dedup();
    if reasons.is_empty() {
        Ok(())
    } else {
        Err(reasons)
    }
}

pub fn publish_preflight(
    output_dir: &Path,
    record: &HostPreflightRecord,
) -> Result<ArtifactIdentity, String> {
    publish_new(output_dir, record)
}

pub fn capture_and_publish_preflight(
    operator: &str,
    repository: &Path,
    output_dir: &Path,
) -> Result<PublishedPreflight, String> {
    validate_text("operator", operator)?;
    let attempt = capture_record(operator, repository);
    let record = match attempt {
        Ok(record) => record,
        Err(error) => {
            let failure = HostPreflightFailure {
                schema_version: 1,
                kind: PREFLIGHT_FAILURE_KIND.into(),
                captured_utc_unix_seconds: unix_now()?,
                operator: operator.into(),
                checkout_path: repository.display().to_string(),
                outcome: PreflightOutcome::NotAuthoritative,
                diagnostic: error,
            };
            let artifact = publish_new(output_dir, &failure)?;
            return Err(format!(
                "host preflight capture failed; immutable failure is {}",
                artifact.path.display()
            ));
        }
    };
    let artifact = match publish_preflight(output_dir, &record) {
        Ok(identity) => identity,
        Err(error) => {
            let sha = content_sha256(&canonical_bytes(&record)?);
            let path = output_dir.join(format!("{PREFLIGHT_KIND}-{sha}.json"));
            match read_verified_artifact::<HostPreflightRecord>(&path) {
                Ok((existing, identity)) if existing == record => identity,
                _ => return Err(error),
            }
        }
    };
    if record.outcome != PreflightOutcome::Authoritative {
        return Err(format!(
            "host is not authoritative; immutable preflight is {}",
            artifact.path.display()
        ));
    }
    Ok(PublishedPreflight { record, artifact })
}

pub fn capture_and_validate(
    operator: &str,
    repository: &Path,
) -> Result<QualifiedPreflight, String> {
    let record = capture_record(operator, repository)?;
    if record.outcome != PreflightOutcome::Authoritative {
        return Err(format!(
            "host preflight is not authoritative: {}",
            record.reason_codes.join(",")
        ));
    }
    Ok(record)
}

fn capture_record(operator: &str, repository: &Path) -> Result<HostPreflightRecord, String> {
    validate_text("operator", operator)?;
    let capture = capture_live_host(operator, repository)?;
    let resources = capture_resource_envelope()?;
    build_preflight_record(operator, repository, capture, resources)
}

pub fn approved_resource_envelope() -> ResourceEnvelope {
    ResourceEnvelope {
        verifier_schema_version: 1,
        memory_max_bytes: APPROVED_MEMORY_BYTES,
        memory_swap_max_bytes: 0,
        cpu_quota_cores: 16,
        cpu_quota_micros_per_second: 16_000_000,
        cpu_accounting: true,
        memory_accounting: true,
        engine_ceiling_bytes: 11 * 1024 * 1024 * 1024,
        redb_cache_bytes: APPROVED_CACHE_BYTES,
    }
}

fn expected_frozen_facts() -> BTreeMap<String, String> {
    let mut facts = BTreeMap::new();
    for (key, value) in [
        ("ec2.instance_id", INSTANCE_ID), ("ec2.instance_type", INSTANCE_TYPE),
        ("ec2.ami_id", "ami-041b2ca81da50c6af"), ("ec2.availability_zone", "us-east-1a"),
        ("ec2.region", "us-east-1"), ("ec2.pending_time", "2026-09-12T16:03:41Z"),
        ("ec2.cloud_init_instance_id", INSTANCE_ID), ("dmi.sys_vendor", "Amazon EC2"),
        ("dmi.product_name", INSTANCE_TYPE), ("dmi.product_uuid", DMI_UUID),
        ("dmi.chassis_asset_tag", "Amazon EC2"), ("dmi.board_asset_tag", INSTANCE_ID),
        ("identity.machine_id_sha256", MACHINE_ID_SHA256),
        ("identity.composite_sha256", HOST_COMPOSITE_SHA256),
        ("cpu.architecture", "x86_64"), ("cpu.vendor", "GenuineIntel"),
        ("cpu.model", "Intel(R) Xeon(R) 6975P-C"), ("cpu.logical", "16"),
        ("cpu.threads_per_core", "2"), ("cpu.cores_per_socket", "8"),
        ("cpu.sockets", "1"), ("cpu.numa_nodes", "1"), ("cpu.numa_node0", "0-15"),
        ("cpu.online", "0-15"), ("cpu.microcode", "0x1000434"),
        ("cpu.flags_sha256", "c11dce978cf6622d647f3e88c3156019d9eb9dc4e981984117d5872884644d80"),
        ("memory.page_size", "4096"), ("memory.total_kib", "32315776"),
        ("memory.swap_kib", "0"), ("memory.huge_pages_total", "0"),
        ("memory.huge_page_size_kib", "2048"), ("memory.swap_devices", "0"),
        ("storage.evidence_mount", "/dev/nvme1n1 ext4   rw,relatime rw,seclabel"),
        ("storage.evidence_target", "/bench"),
        ("storage.full_lsblk", "NAME=\"nvme1n1\" TYPE=\"disk\" SIZE=\"950000000000\" FSTYPE=\"ext4\" FSVER=\"1.0\" LABEL=\"instance-store\" UUID=\"4145614c-9ada-4bd6-99be-44a51636f317\" MOUNTPOINTS=\"/bench\""),
        ("storage.mount_source", "/dev/nvme1n1"),
        ("storage.mount_type", "ext4"),
        ("storage.mount_vfs_options", "relatime,rw"),
        ("storage.mount_fs_options", "rw,seclabel"),
        ("storage.name", "nvme1n1"), ("storage.model", "Amazon EC2 NVMe Instance Storage"),
        ("storage.serial", DEVICE_SERIAL), ("storage.capacity_bytes", "950000000000"),
        ("storage.rotational", "0"), ("storage.logical_block_bytes", "512"),
        ("storage.physical_block_bytes", "512"), ("storage.device_numbers", "259:1"),
        ("storage.namespace", "1"), ("storage.sectors", "1855468750"),
        ("storage.sysfs_rotational", "0"),
        ("storage.sysfs_logical_block_bytes", "512"),
        ("storage.sysfs_physical_block_bytes", "512"),
        ("storage.minimum_io_bytes", "512"), ("storage.optimal_io_bytes", "0"),
        ("storage.udev_sha256", "7cc5c6b6138e1c55974803f9b24391fdfde59b1090fb001666fa7b02050bbd20"),
        ("filesystem.blkid_type", "ext4"),
        ("filesystem.blkid_version", "1.0"),
        ("filesystem.blkid_label", "instance-store"),
        ("filesystem.blkid_uuid", FILESYSTEM_UUID),
        ("filesystem.label", "instance-store"),
        ("filesystem.uuid", FILESYSTEM_UUID), ("filesystem.state", "clean"),
        ("filesystem.errors", "Continue"), ("filesystem.inodes", "57991168"),
        ("filesystem.blocks", "231933593"), ("filesystem.block_size", "4096"),
        ("filesystem.fragment_size", "4096"),
        ("filesystem.features", "64bit dir_index dir_nlink ext_attr extent extra_isize filetype flex_bg has_journal huge_file large_file metadata_csum needs_recovery resize_inode sparse_super"),
        ("filesystem.fstab", "UUID=4145614c-9ada-4bd6-99be-44a51636f317 /bench ext4 defaults,nofail 0 2"),
        ("root.mount", "/dev/nvme0n1p1 xfs    rw,noatime"),
        ("root.device", "NAME=\"nvme0n1\" MODEL=\"Amazon Elastic Block Store\" SERIAL=\"vol0815022e75123bf5b\" SIZE=\"107374182400\" ROTA=\"0\" LOG_SEC=\"512\" PHY_SEC=\"4096\""),
        ("root.filesystem_uuid", "4b7ea247-4d74-4bce-bcf7-ef8fa84bf31b"),
        ("root.fstab", "UUID=4b7ea247-4d74-4bce-bcf7-ef8fa84bf31b / xfs defaults,noatime 1 1"),
        ("os.pretty_name", "Amazon Linux 2023.12.20260909"), ("os.version_id", "2023"),
        ("kernel.release", "6.1.182-227.379.amzn2023.x86_64"),
        ("kernel.build", "#1 SMP PREEMPT_DYNAMIC Tue Aug 25 19:17:31 UTC 2026"),
        ("kernel.command_line", "BOOT_IMAGE=(hd0,gpt1)/boot/vmlinuz-6.1.182-227.379.amzn2023.x86_64 root=UUID=4b7ea247-4d74-4bce-bcf7-ef8fa84bf31b ro console=tty0 console=ttyS0,115200n8 nvme_core.io_timeout=4294967295 rd.emergency=poweroff rd.shell=0 selinux=1 security=selinux quiet"),
        ("security.selinux", "Permissive"), ("clock.ntp_synchronized", "yes"),
        ("clock.local_rtc", "no"),
        ("clock.timezone_sha256", "8b85846791ab2c8a5463c83a5be3c043e2570d7448434d41398969ed47e3e6f2"),
        ("os.virtualization", "amazon"),
        ("cgroup.filesystem", "cgroup2fs"),
        ("cgroup.controllers", "cpu cpuset hugetlb io memory misc pids"),
        ("systemd.version", "systemd 252 (252.23-12.amzn2023)"),
        ("limits.open_files", "65535"), ("limits.user_processes", "unlimited"),
        ("vm.swappiness", "60"), ("vm.overcommit_memory", "0"),
        ("vm.dirty_ratio", "20"), ("vm.dirty_background_ratio", "10"),
        ("rust.toolchain_declaration", "[toolchain]\nchannel = \"stable\"\ncomponents = [\"rustfmt\", \"clippy\"]\nprofile = \"default\""),
        ("rust.active_toolchain", "stable-x86_64-unknown-linux-gnu (overridden by '/bench/grax/rust-toolchain.toml')"),
        ("rust.components", "cargo-x86_64-unknown-linux-gnu clippy-x86_64-unknown-linux-gnu llvm-tools-x86_64-unknown-linux-gnu rust-docs-x86_64-unknown-linux-gnu rust-std-x86_64-unknown-linux-gnu rustc-x86_64-unknown-linux-gnu rustfmt-x86_64-unknown-linux-gnu"),
        ("rust.targets", "x86_64-unknown-linux-gnu"),
        ("rust.rustup", "rustup 1.29.1 (d95a37b6a 2026-08-13)"),
        ("rust.rustc_short", "rustc 1.98.0 (88d9e12ae 2026-08-18)"),
        ("rust.cargo_short", "cargo 1.98.0 (797e8a9bc 2026-08-05)"),
        ("rust.nextest_short", "cargo-nextest 0.9.143 (60fa45f63 2026-08-04)"),
        ("rust.rustfmt", "rustfmt 1.9.0-stable (88d9e12ae1 2026-08-18)"),
        ("rust.clippy", "clippy 0.1.98 (88d9e12ae1 2026-08-18)"),
        ("rust.rustc_verbose_sha256", "0baeb7febb464a1a812e6bc1efe0f1aa567f613d251711d1712f613d03ba0b51"),
        ("rust.cargo_verbose_sha256", "a470b3decf7508face0cf96f267fb6adc9a33cc2a34d93c7f7236064c2261fc9"),
        ("budget.bench_readme_sha256", "8efe48f486cfaa6f8ed11b2a48efe7f72de54eb260c9da863b939d68c602d3a5"),
        ("budget.cgroup_wrapper_sha256", "8901b69aabbc91cadbd73b1c64664415ecfa0de3cb21de088bd8b77e451b4adf"),
        ("budget.neo4j_launcher_sha256", "1bc069c7f2a651512e049185d27c74d91a29ce3c5f1517c2172a49b9475ff490"),
    ] { facts.insert(key.into(), value.into()); }
    for (tool, path, version) in native_tool_expectations() {
        facts.insert(format!("native.tool.{tool}.path"), path.into());
        facts.insert(format!("native.tool.{tool}.version"), version.into());
    }
    for (package, version) in native_package_expectations() {
        facts.insert(format!("native.package.{package}"), version.into());
    }
    for tool in ["ninja", "lld", "llvm-config", "bindgen"] {
        facts.insert(format!("native.absent_tool.{tool}"), "not installed".into());
    }
    facts
}

fn capture_native_tools(capture: &mut CaptureBuilder) -> Result<(), String> {
    for (tool, _, _) in native_tool_expectations() {
        let path = capture.shell(
            &format!("native.tool.{tool}.path"),
            &format!("command -v {tool}"),
        )?;
        let resolved = std::fs::canonicalize(&path)
            .map_err(|error| format!("cannot resolve {tool}: {error}"))?;
        capture.fact(
            &format!("native.tool.{tool}.path"),
            resolved.display().to_string(),
        )?;
        let output =
            capture.command(&format!("native.tool.{tool}.version"), tool, &["--version"])?;
        capture.fact(&format!("native.tool.{tool}.version"), first_line(&output)?)?;
    }
    for (package, _) in native_package_expectations() {
        let output = Command::new("rpm")
            .args(["-q", package])
            .output()
            .map_err(|error| format!("rpm capture failed for {package}: {error}"))?;
        let value: String = if output.status.success() {
            String::from_utf8(output.stdout)
                .map_err(|_| format!("rpm output for {package} is not UTF-8"))?
                .trim()
                .into()
        } else if output.status.code() == Some(1)
            && String::from_utf8_lossy(&output.stdout).contains("is not installed")
        {
            "not installed".into()
        } else {
            return Err(format!(
                "rpm query for {package} failed ambiguously with {}",
                output.status
            ));
        };
        capture.source_sha256.insert(
            format!("native.package.{package}"),
            hex(&Sha256::digest(value.as_bytes())),
        );
        capture.fact(&format!("native.package.{package}"), value)?;
    }
    for tool in ["ninja", "lld", "llvm-config", "bindgen"] {
        let output = Command::new("sh")
            .args(["-c", &format!("command -v {tool}")])
            .env("LC_ALL", "C")
            .output()
            .map_err(|error| format!("presence check for {tool} failed: {error}"))?;
        let value = classify_absent_tool(tool, &output)?;
        capture.source_sha256.insert(
            format!("native.absent_tool.{tool}"),
            hex(&Sha256::digest(value.as_bytes())),
        );
        capture.fact(&format!("native.absent_tool.{tool}"), value)?;
    }
    Ok(())
}

fn classify_absent_tool(tool: &str, output: &std::process::Output) -> Result<String, String> {
    if output.status.success() {
        Err(format!("tool {tool} was frozen absent but is now present"))
    } else if output.status.code() == Some(1)
        && output.stdout.is_empty()
        && output.stderr.is_empty()
    {
        Ok("not installed".into())
    } else {
        Err(format!(
            "presence check for {tool} failed ambiguously with {}",
            output.status
        ))
    }
}

fn capture_rust_tools(capture: &mut CaptureBuilder, repository: &Path) -> Result<(), String> {
    let declaration = std::fs::read_to_string(repository.join("rust-toolchain.toml"))
        .map_err(|error| format!("Rust toolchain declaration unavailable: {error}"))?;
    capture.source_sha256.insert(
        "rust.toolchain_declaration".into(),
        hex(&Sha256::digest(declaration.as_bytes())),
    );
    capture.fact("rust.toolchain_declaration", declaration)?;
    let active = capture.command_in(
        "rust.active",
        "rustup",
        &["show", "active-toolchain"],
        repository,
    )?;
    capture.fact("rust.active_toolchain", active)?;
    let components = capture.command_in(
        "rust.components",
        "rustup",
        &["component", "list", "--installed"],
        repository,
    )?;
    capture.fact("rust.components", normalized_set(&components))?;
    let targets = capture.command_in(
        "rust.targets",
        "rustup",
        &["target", "list", "--installed"],
        repository,
    )?;
    capture.fact("rust.targets", normalized_set(&targets))?;
    for (key, program, args) in [
        ("rust.rustup", "rustup", vec!["-V"]),
        ("rust.rustc_short", "rustc", vec!["-V"]),
        ("rust.cargo_short", "cargo", vec!["-V"]),
        ("rust.nextest_short", "cargo", vec!["nextest", "--version"]),
        ("rust.rustfmt", "cargo", vec!["fmt", "--version"]),
        ("rust.clippy", "cargo", vec!["clippy", "-V"]),
    ] {
        let output = capture.command_in(key, program, &args, repository)?;
        capture.fact(key, first_line(&output)?)?;
    }
    for (key, program, args) in [
        ("rust.rustc_verbose_sha256", "rustc", vec!["-Vv"]),
        ("rust.cargo_verbose_sha256", "cargo", vec!["-Vv"]),
    ] {
        let output = capture.command_in(key, program, &args, repository)?;
        capture.fact(key, hex(&Sha256::digest(output.as_bytes())))?;
    }
    Ok(())
}

fn native_tool_expectations() -> Vec<(&'static str, &'static str, &'static str)> {
    vec![
        (
            "cc",
            "/usr/bin/gcc",
            "cc (GCC) 11.5.0 20240719 (Red Hat 11.5.0-5)",
        ),
        (
            "gcc",
            "/usr/bin/gcc",
            "gcc (GCC) 11.5.0 20240719 (Red Hat 11.5.0-5)",
        ),
        (
            "g++",
            "/usr/bin/g++",
            "g++ (GCC) 11.5.0 20240719 (Red Hat 11.5.0-5)",
        ),
        (
            "cpp",
            "/usr/bin/cpp",
            "cpp (GCC) 11.5.0 20240719 (Red Hat 11.5.0-5)",
        ),
        (
            "clang",
            "/usr/bin/clang-15",
            "clang version 15.0.7 (AWS 15.0.7-3.amzn2023.0.4)",
        ),
        (
            "clang++",
            "/usr/bin/clang-15",
            "clang version 15.0.7 (AWS 15.0.7-3.amzn2023.0.4)",
        ),
        ("ar", "/usr/bin/ar", "GNU ar version 2.41-50.amzn2023.0.5"),
        (
            "as",
            "/usr/bin/as",
            "GNU assembler version 2.41-50.amzn2023.0.5",
        ),
        (
            "ld",
            "/usr/bin/ld.bfd",
            "GNU ld version 2.41-50.amzn2023.0.5",
        ),
        (
            "ranlib",
            "/usr/bin/ranlib",
            "GNU ranlib version 2.41-50.amzn2023.0.5",
        ),
        (
            "strip",
            "/usr/bin/strip",
            "GNU strip version 2.41-50.amzn2023.0.5",
        ),
        (
            "objcopy",
            "/usr/bin/objcopy",
            "GNU objcopy version 2.41-50.amzn2023.0.5",
        ),
        ("cmake", "/usr/bin/cmake", "cmake version 3.22.2"),
        ("make", "/usr/bin/make", "GNU Make 4.3"),
        ("pkg-config", "/usr/bin/pkg-config", "1.8.0"),
        ("ldd", "/usr/bin/ldd", "ldd (GNU libc) 2.34"),
        ("python3", "/usr/bin/python3.9", "Python 3.9.25"),
        ("git", "/usr/bin/git", "git version 2.50.1"),
    ]
}

fn native_package_expectations() -> Vec<(&'static str, &'static str)> {
    vec![
        ("gcc", "gcc-11.5.0-5.amzn2023.0.5.x86_64"),
        ("gcc-c++", "gcc-c++-11.5.0-5.amzn2023.0.5.x86_64"),
        ("clang", "clang-15.0.7-3.amzn2023.0.4.x86_64"),
        ("llvm", "llvm-15.0.7-3.amzn2023.0.1.x86_64"),
        ("binutils", "binutils-2.41-50.amzn2023.0.5.x86_64"),
        ("cmake", "cmake-3.22.2-1.amzn2023.0.6.x86_64"),
        ("make", "make-4.3-5.amzn2023.0.2.x86_64"),
        ("pkgconf", "pkgconf-1.8.0-4.amzn2023.0.2.x86_64"),
        ("glibc", "glibc-2.34-231.amzn2023.0.5.x86_64"),
        ("glibc-devel", "glibc-devel-2.34-231.amzn2023.0.5.x86_64"),
        ("libstdc++", "libstdc++-14.2.1-7.amzn2023.0.2.x86_64"),
        (
            "libstdc++-devel",
            "libstdc++-devel-11.5.0-5.amzn2023.0.5.x86_64",
        ),
        (
            "kernel-headers",
            "kernel-headers-6.1.182-227.379.amzn2023.x86_64",
        ),
        ("python3", "python3-3.9.25-1.amzn2023.0.9.x86_64"),
        ("git", "git-2.50.1-1.amzn2023.0.1.x86_64"),
        ("ninja-build", "not installed"),
        ("lld", "not installed"),
        ("llvm-devel", "not installed"),
        ("bindgen", "not installed"),
        ("openssl-devel", "not installed"),
        ("zlib-devel", "not installed"),
        ("bzip2-devel", "not installed"),
        ("libzstd-devel", "not installed"),
        ("lz4-devel", "not installed"),
        ("snappy-devel", "not installed"),
    ]
}

#[derive(Default)]
struct CaptureBuilder {
    exact: BTreeMap<String, String>,
    observational: BTreeMap<String, String>,
    source_sha256: BTreeMap<String, String>,
}

impl CaptureBuilder {
    fn fact(&mut self, key: &str, value: String) -> Result<(), String> {
        if value.trim().is_empty() {
            return Err(format!("captured value {key} is empty"));
        }
        if self.exact.insert(key.into(), value.trim().into()).is_some() {
            return Err(format!("duplicate captured fact {key}"));
        }
        Ok(())
    }
    fn observe(&mut self, key: &str, value: String) -> Result<(), String> {
        if value.trim().is_empty() {
            return Err(format!("observational value {key} is empty"));
        }
        self.observational.insert(key.into(), value.trim().into());
        Ok(())
    }
    fn file(&mut self, key: &str, path: &str) -> Result<String, String> {
        let value = std::fs::read_to_string(path)
            .map_err(|error| format!("required source {path} failed: {error}"))?;
        self.source_sha256
            .insert(key.into(), hex(&Sha256::digest(value.as_bytes())));
        Ok(value)
    }
    fn file_fact(&mut self, key: &str, path: &str) -> Result<(), String> {
        let value = self.file(key, path)?;
        self.fact(key, value)
    }
    fn command(&mut self, key: &str, program: &str, args: &[&str]) -> Result<String, String> {
        self.command_in(key, program, args, Path::new("/"))
    }
    fn command_allow_empty(
        &mut self,
        key: &str,
        program: &str,
        args: &[&str],
    ) -> Result<String, String> {
        let output = Command::new(program)
            .args(args)
            .current_dir("/")
            .env("LC_ALL", "C")
            .output()
            .map_err(|error| format!("required command {program} failed to start: {error}"))?;
        if !output.status.success() {
            return Err(format!(
                "required command {program} {args:?} failed with {}",
                output.status
            ));
        }
        let value = String::from_utf8(output.stdout)
            .map_err(|_| format!("required command {program} output is not UTF-8"))?;
        self.source_sha256
            .insert(key.into(), hex(&Sha256::digest(value.as_bytes())));
        Ok(value)
    }
    fn command_fact(&mut self, key: &str, program: &str, args: &[&str]) -> Result<(), String> {
        let value = self.command(key, program, args)?;
        self.fact(key, value)
    }
    fn command_in(
        &mut self,
        key: &str,
        program: &str,
        args: &[&str],
        cwd: &Path,
    ) -> Result<String, String> {
        let output = Command::new(program)
            .args(args)
            .current_dir(cwd)
            .env("LC_ALL", "C")
            .env_remove("RUSTUP_TOOLCHAIN")
            .output()
            .map_err(|error| format!("required command {program} failed to start: {error}"))?;
        let label = format!("required command {program} {args:?}");
        let value = classify_required_output(&label, &output)?;
        self.source_sha256
            .insert(key.into(), hex(&Sha256::digest(value.as_bytes())));
        Ok(value.trim().into())
    }
    fn command_with_stdin_hidden(
        &mut self,
        key: &str,
        program: &str,
        args: &[&str],
    ) -> Result<String, String> {
        let value = self.command(key, program, args)?;
        self.source_sha256.insert(
            key.into(),
            hex(&Sha256::digest(
                b"redacted IMDSv2 token capture completed successfully",
            )),
        );
        Ok(value)
    }
    fn shell(&mut self, key: &str, script: &str) -> Result<String, String> {
        self.command(key, "sh", &["-c", script])
    }
    fn shell_fact(&mut self, key: &str, script: &str) -> Result<(), String> {
        let value = self.shell(key, script)?;
        self.fact(key, value)
    }
    fn imds(&mut self, key: &str, endpoint: &str, token: &str) -> Result<String, String> {
        let relative = if endpoint.starts_with("dynamic/") {
            format!("http://169.254.169.254/latest/{endpoint}")
        } else {
            format!("http://169.254.169.254/latest/meta-data/{endpoint}")
        };
        let output = Command::new("curl")
            .args([
                "-fsS",
                "--connect-timeout",
                "2",
                "--max-time",
                "5",
                "-H",
                &format!("X-aws-ec2-metadata-token: {token}"),
                &relative,
            ])
            .env("LC_ALL", "C")
            .output()
            .map_err(|error| format!("required IMDS query {endpoint} failed to start: {error}"))?;
        let value = classify_required_output(&format!("required IMDS query {endpoint}"), &output)?;
        self.source_sha256
            .insert(key.into(), hex(&Sha256::digest(value.as_bytes())));
        Ok(value.trim().into())
    }
}

fn classify_required_output(label: &str, output: &std::process::Output) -> Result<String, String> {
    if !output.status.success() {
        return Err(format!("{label} failed with {}", output.status));
    }
    let value = String::from_utf8(output.stdout.clone())
        .map_err(|_| format!("{label} output is not UTF-8"))?;
    if value.trim().is_empty() {
        Err(format!("{label} returned no value"))
    } else {
        Ok(value.trim().into())
    }
}

fn parse_colon_map(value: &str) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();
    for line in value.lines() {
        if let Some((key, value)) = line.split_once(':') {
            let key = key.trim();
            let value = value.trim();
            if !key.is_empty() && !value.is_empty() {
                map.entry(key.into()).or_insert_with(|| value.into());
            }
        }
    }
    if map.is_empty() {
        Err("colon-delimited capture was empty or ambiguous".into())
    } else {
        Ok(map)
    }
}

fn parse_equals_map(value: &str) -> Result<BTreeMap<String, String>, String> {
    let map = value
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.split_once('='))
        .map(|(key, value)| (key.into(), value.into()))
        .collect::<BTreeMap<_, _>>();
    if map.is_empty() {
        Err("equals-delimited capture was empty".into())
    } else {
        Ok(map)
    }
}

fn parse_lsblk(value: &str) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();
    let mut rest = value.trim();
    while let Some((key, after)) = rest.split_once("=\"") {
        let key = key
            .split_ascii_whitespace()
            .last()
            .ok_or("invalid lsblk key")?;
        let (value, tail) = after.split_once('"').ok_or("unterminated lsblk value")?;
        map.insert(key.into(), value.into());
        rest = tail.trim_start();
    }
    if map.is_empty() {
        Err("lsblk output was empty or ambiguous".into())
    } else {
        Ok(map)
    }
}

fn normalized_set(value: &str) -> String {
    value
        .split_ascii_whitespace()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>()
        .join(" ")
}

fn normalized_csv_set(value: &str) -> String {
    value
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>()
        .join(",")
}

fn normalized_lines(value: &str) -> String {
    value
        .lines()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>()
        .join("\n")
}

fn normalized_fstab_line(value: &str, mount: &str) -> Result<String, String> {
    let matches = value
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .filter_map(|line| {
            let fields = line.split_ascii_whitespace().collect::<Vec<_>>();
            (fields.len() == 6 && fields[1] == mount).then(|| fields.join(" "))
        })
        .collect::<Vec<_>>();
    if matches.len() != 1 {
        return Err(format!(
            "fstab has {} declarations for {mount}",
            matches.len()
        ));
    }
    Ok(matches[0].clone())
}

fn proc_first(value: &str, field: &str) -> Result<String, String> {
    value
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(key, _)| key.trim() == field)
        .map(|(_, value)| value.trim().into())
        .ok_or_else(|| format!("missing /proc field {field}"))
}

fn meminfo_value(value: &str, field: &str) -> Result<String, String> {
    let raw = proc_first(value, field)?;
    raw.split_ascii_whitespace()
        .next()
        .map(str::to_string)
        .ok_or_else(|| format!("missing meminfo value {field}"))
}

fn required(map: &BTreeMap<String, String>, key: &str) -> Result<String, String> {
    map.get(key)
        .cloned()
        .ok_or_else(|| format!("required captured field {key} is unavailable"))
}

fn json_string(value: &serde_json::Value, key: &str) -> Result<String, String> {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| format!("identity document field {key} is missing or not a string"))
}

fn first_line(value: &str) -> Result<String, String> {
    value
        .lines()
        .next()
        .map(str::to_string)
        .filter(|line| !line.is_empty())
        .ok_or_else(|| "version output has no first line".into())
}

fn unquote(value: &str) -> String {
    value
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .unwrap_or(value)
        .into()
}

fn parse_file_u64(path: &Path) -> Result<u64, String> {
    let value = read_required(path)?;
    if value == "max" {
        return Err(format!("{} is unlimited", path.display()));
    }
    value
        .parse()
        .map_err(|_| format!("{} is not an integer", path.display()))
}

fn read_required(path: &Path) -> Result<String, String> {
    let value = std::fs::read_to_string(path)
        .map_err(|error| format!("required source {} failed: {error}", path.display()))?;
    let value = value.trim();
    if value.is_empty() {
        Err(format!("required source {} was empty", path.display()))
    } else {
        Ok(value.into())
    }
}

fn decode_systemd_path(value: &str) -> Result<String, String> {
    let mut output = String::new();
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' {
            if index + 3 >= bytes.len() || bytes[index + 1] != b'x' {
                return Err("invalid cgroup path escape".into());
            }
            let encoded = std::str::from_utf8(&bytes[index + 2..index + 4])
                .map_err(|_| "invalid cgroup path escape")?;
            output.push(
                u8::from_str_radix(encoded, 16).map_err(|_| "invalid cgroup path escape")? as char,
            );
            index += 4;
        } else {
            output.push(bytes[index] as char);
            index += 1;
        }
    }
    Ok(output)
}

fn parse_u64(map: &BTreeMap<String, String>, key: &str) -> Result<u64, String> {
    required(map, key)?
        .parse()
        .map_err(|_| format!("{key} is not u64"))
}
fn parse_u32(map: &BTreeMap<String, String>, key: &str) -> Result<u32, String> {
    required(map, key)?
        .parse()
        .map_err(|_| format!("{key} is not u32"))
}

fn validate_text(name: &str, value: &str) -> Result<(), String> {
    if value.is_empty() || value.len() > 256 || value.contains(['\n', '\r', '\0']) {
        Err(format!("{name} is empty or unsafe"))
    } else {
        Ok(())
    }
}

fn git(repository: &Path, args: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .args(args)
        .current_dir(repository)
        .output()
        .map_err(|error| format!("git failed: {error}"))?;
    if !output.status.success() {
        return Err(format!("git {args:?} failed"));
    }
    String::from_utf8(output.stdout)
        .map(|value| value.trim().into())
        .map_err(|_| "git output is not UTF-8".into())
}

fn unix_now() -> Result<u64, String> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_secs())
        .map_err(|error| format!("system time before epoch: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;

    struct FailingProbe;

    impl HostProbe for FailingProbe {
        fn capture(&self, operator: &str, repository: &Path) -> Result<LiveHostCapture, String> {
            Err(format!(
                "injected probe failure for {operator} at {}",
                repository.display()
            ))
        }
    }

    #[test]
    fn host_probe_failure_is_deterministic_and_has_no_system_fallback() {
        let error = capture_with_probe(
            &FailingProbe,
            "fixture-operator",
            Path::new("/bench/fixture-repository"),
        )
        .unwrap_err();
        assert_eq!(
            error,
            "injected probe failure for fixture-operator at /bench/fixture-repository"
        );
    }

    #[test]
    fn absent_tool_requires_the_exact_not_found_result() {
        let output = |raw, stdout: &[u8], stderr: &[u8]| std::process::Output {
            status: std::process::ExitStatus::from_raw(raw),
            stdout: stdout.to_vec(),
            stderr: stderr.to_vec(),
        };
        assert_eq!(
            classify_absent_tool("ninja", &output(1 << 8, b"", b"")).unwrap(),
            "not installed"
        );
        for ambiguous in [
            output(0, b"/usr/bin/ninja\n", b""),
            output(2 << 8, b"", b""),
            output(9, b"", b""),
            output(1 << 8, b"unexpected", b""),
            output(1 << 8, b"", b"shell diagnostic"),
        ] {
            assert!(classify_absent_tool("ninja", &ambiguous).is_err());
        }
    }

    #[test]
    fn required_source_output_rejects_stale_status_signal_empty_and_malformed_bytes() {
        let output = |raw, stdout: &[u8]| std::process::Output {
            status: std::process::ExitStatus::from_raw(raw),
            stdout: stdout.to_vec(),
            stderr: Vec::new(),
        };
        assert_eq!(
            classify_required_output("IMDS", &output(0, b"i-058588946d24536b7\n")).unwrap(),
            "i-058588946d24536b7"
        );
        assert!(classify_required_output("stale IMDS token", &output(22 << 8, b"")).is_err());
        assert!(classify_required_output("signalled command", &output(9, b"")).is_err());
        assert!(classify_required_output("empty command", &output(0, b" \n")).is_err());
        assert!(classify_required_output("malformed command", &output(0, &[0xff])).is_err());
    }
}
