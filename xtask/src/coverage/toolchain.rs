//! Toolchain preflight: `llvm-profdata` and `llvm-cov` ship as the rustup `llvm-tools` component
//! under `<sysroot>/lib/rustlib/<host>/bin/`, and must match the compiler's LLVM major version, or
//! the profile data cannot be read.

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Command;

use super::profile::Channel;

/// External queries the preflight needs; injected in tests.
pub trait Probe {
    /// `rustc <args>` for the channel; stdout on success.
    fn rustc(&mut self, channel: Channel, args: &[&str]) -> Result<String, String>;
    /// `<llvm-cov> --version`; stdout on success.
    fn llvm_cov_version(&mut self, llvm_cov: &Path) -> Result<String, String>;
    fn exists(&mut self, path: &Path) -> bool;
}

/// `Default` runs the unqualified `rustc`; `Nightly` runs `rustup run nightly rustc`.
pub struct SystemProbe;

fn stdout_of(mut command: Command) -> Result<String, String> {
    let output = command
        .output()
        .map_err(|error| format!("cannot run {command:?}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "{command:?} failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    String::from_utf8(output.stdout).map_err(|_| format!("{command:?} printed non-UTF-8"))
}

impl Probe for SystemProbe {
    fn rustc(&mut self, channel: Channel, args: &[&str]) -> Result<String, String> {
        let mut command = match channel {
            Channel::Default => Command::new("rustc"),
            Channel::Nightly => {
                let mut command = Command::new("rustup");
                command.args(["run", "nightly", "rustc"]);
                command
            }
        };
        command.args(args);
        stdout_of(command)
    }

    fn llvm_cov_version(&mut self, llvm_cov: &Path) -> Result<String, String> {
        let mut command = Command::new(llvm_cov);
        command.arg("--version");
        stdout_of(command)
    }

    fn exists(&mut self, path: &Path) -> bool {
        path.is_file()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tools {
    /// The whole trimmed `rustc -vV` output: the identity a run is bound to.
    pub rustc_identity: String,
    pub sysroot: PathBuf,
    pub host: String,
    pub llvm_profdata: PathBuf,
    pub llvm_cov: PathBuf,
    pub llvm_major: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolchainError {
    Rustc(String),
    LlvmCov(String),
    MissingTool {
        tool: &'static str,
        path: PathBuf,
        remediation: String,
    },
    LlvmMismatch {
        rustc: u32,
        llvm_cov: u32,
    },
}

impl fmt::Display for ToolchainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rustc(why) => write!(f, "cannot resolve the coverage toolchain: {why}"),
            Self::LlvmCov(why) => write!(f, "cannot read the llvm-cov version: {why}"),
            Self::MissingTool { tool, path, remediation } => write!(
                f,
                "`{tool}` is missing at {}; install it with `{remediation}`",
                path.display()
            ),
            Self::LlvmMismatch { rustc, llvm_cov } => write!(
                f,
                "llvm-cov is LLVM {llvm_cov} but rustc is LLVM {rustc}; the profile data would not be readable"
            ),
        }
    }
}

/// `default` is only this module's name for the unqualified toolchain; rustup rejects
/// `--toolchain default`, so that remediation omits the flag.
pub fn remediation(channel: Channel) -> String {
    match channel {
        Channel::Default => "rustup component add llvm-tools".to_owned(),
        Channel::Nightly => "rustup component add llvm-tools --toolchain nightly".to_owned(),
    }
}

fn nonempty(value: &str, what: &str) -> Result<String, ToolchainError> {
    let value = value.trim();
    if value.is_empty() {
        Err(ToolchainError::Rustc(format!("empty {what}")))
    } else {
        Ok(value.to_owned())
    }
}

fn field<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
    text.lines()
        .find_map(|line| line.trim().strip_prefix(prefix))
        .map(str::trim)
}

fn major(version: &str) -> Option<u32> {
    let digits: String = version.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

pub fn resolve(probe: &mut dyn Probe, channel: Channel) -> Result<Tools, ToolchainError> {
    let identity = nonempty(
        &probe
            .rustc(channel, &["-vV"])
            .map_err(ToolchainError::Rustc)?,
        "`rustc -vV`",
    )?;
    let host = nonempty(field(&identity, "host:").unwrap_or_default(), "host triple")?;
    let rustc_major = field(&identity, "LLVM version:")
        .and_then(major)
        .ok_or_else(|| ToolchainError::Rustc("`rustc -vV` reports no LLVM version".to_owned()))?;
    let sysroot = PathBuf::from(nonempty(
        &probe
            .rustc(channel, &["--print", "sysroot"])
            .map_err(ToolchainError::Rustc)?,
        "sysroot",
    )?);
    let bin = sysroot.join("lib/rustlib").join(&host).join("bin");
    let (llvm_profdata, llvm_cov) = (bin.join("llvm-profdata"), bin.join("llvm-cov"));
    for (tool, path) in [("llvm-profdata", &llvm_profdata), ("llvm-cov", &llvm_cov)] {
        if !probe.exists(path) {
            return Err(ToolchainError::MissingTool {
                tool,
                path: path.clone(),
                remediation: remediation(channel),
            });
        }
    }
    let version = probe
        .llvm_cov_version(&llvm_cov)
        .map_err(ToolchainError::LlvmCov)?;
    let cov_major = field(&version, "LLVM version")
        .and_then(major)
        .ok_or_else(|| {
            ToolchainError::LlvmCov(format!("unparseable version `{}`", version.trim()))
        })?;
    if cov_major != rustc_major {
        return Err(ToolchainError::LlvmMismatch {
            rustc: rustc_major,
            llvm_cov: cov_major,
        });
    }
    Ok(Tools {
        rustc_identity: identity,
        sysroot,
        host,
        llvm_profdata,
        llvm_cov,
        llvm_major: rustc_major,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const VV: &str = "rustc 1.90.0 (1159e78c4 2025-09-14)\nbinary: rustc\nhost: aarch64-apple-darwin\nrelease: 1.90.0\nLLVM version: 20.1.8\n";
    const COV: &str =
        "LLVM (http://llvm.org/):\n  LLVM version 20.1.8-rust-1.90.0-stable\n  Optimized build.\n";

    struct Fake {
        vv: String,
        sysroot: String,
        cov: String,
        present: Vec<&'static str>,
        calls: Vec<String>,
    }

    impl Fake {
        fn good() -> Self {
            Self {
                vv: VV.to_owned(),
                sysroot: "/tc/1.90\n".to_owned(),
                cov: COV.to_owned(),
                present: vec!["llvm-profdata", "llvm-cov"],
                calls: Vec::new(),
            }
        }
    }

    impl Probe for Fake {
        fn rustc(&mut self, channel: Channel, args: &[&str]) -> Result<String, String> {
            self.calls.push(format!("{channel:?} {}", args.join(" ")));
            Ok(if args == ["-vV"] {
                self.vv.clone()
            } else {
                self.sysroot.clone()
            })
        }
        fn llvm_cov_version(&mut self, _: &Path) -> Result<String, String> {
            Ok(self.cov.clone())
        }
        fn exists(&mut self, path: &Path) -> bool {
            self.present.iter().any(|tool| path.ends_with(tool))
        }
    }

    #[test]
    fn resolves_default_and_nightly_tools() {
        let mut fake = Fake::good();
        let tools = resolve(&mut fake, Channel::Default).expect("resolves");
        assert_eq!(tools.host, "aarch64-apple-darwin");
        assert_eq!(tools.llvm_major, 20);
        assert_eq!(tools.rustc_identity, VV.trim());
        assert_eq!(
            tools.llvm_cov,
            PathBuf::from("/tc/1.90/lib/rustlib/aarch64-apple-darwin/bin/llvm-cov")
        );
        assert_eq!(fake.calls, ["Default -vV", "Default --print sysroot"]);
        let mut nightly = Fake::good();
        nightly.vv = VV.replace("20.1.8", "23.1.7");
        nightly.cov = COV.replace("20.1.8", "23.1.7");
        assert_eq!(
            resolve(&mut nightly, Channel::Nightly)
                .expect("nightly")
                .llvm_major,
            23
        );
        assert!(nightly.calls.iter().all(|call| call.starts_with("Nightly")));
    }

    #[test]
    fn empty_sysroot_or_host_fails() {
        let mut fake = Fake::good();
        fake.sysroot = "  \n".to_owned();
        assert!(
            matches!(resolve(&mut fake, Channel::Default), Err(ToolchainError::Rustc(why)) if why.contains("sysroot"))
        );
        let mut fake = Fake::good();
        fake.vv = VV.replace("host: aarch64-apple-darwin", "host:  ");
        assert!(
            matches!(resolve(&mut fake, Channel::Default), Err(ToolchainError::Rustc(why)) if why.contains("host"))
        );
    }

    #[test]
    fn names_first_missing_tool() {
        let mut fake = Fake::good();
        fake.present.clear();
        assert!(matches!(
            resolve(&mut fake, Channel::Default),
            Err(ToolchainError::MissingTool {
                tool: "llvm-profdata",
                ..
            })
        ));
        let mut fake = Fake::good();
        fake.present = vec!["llvm-profdata"];
        assert!(matches!(
            resolve(&mut fake, Channel::Nightly),
            Err(ToolchainError::MissingTool {
                tool: "llvm-cov",
                ..
            })
        ));
    }

    #[test]
    fn remediation_omits_toolchain_for_default() {
        assert_eq!(
            remediation(Channel::Default),
            "rustup component add llvm-tools"
        );
        assert_eq!(
            remediation(Channel::Nightly),
            "rustup component add llvm-tools --toolchain nightly"
        );
        let mut fake = Fake::good();
        fake.present.clear();
        let error = resolve(&mut fake, Channel::Default).expect_err("missing");
        assert!(error
            .to_string()
            .ends_with("install it with `rustup component add llvm-tools`"));
    }

    #[test]
    fn llvm_major_mismatch_rejected() {
        let mut fake = Fake::good();
        fake.cov = COV.replace("20.1.8", "19.1.0");
        assert_eq!(
            resolve(&mut fake, Channel::Default),
            Err(ToolchainError::LlvmMismatch {
                rustc: 20,
                llvm_cov: 19
            })
        );
    }

    #[test]
    fn unparseable_versions_rejected() {
        let mut fake = Fake::good();
        fake.vv = VV.replace("LLVM version: 20.1.8\n", "");
        assert!(matches!(
            resolve(&mut fake, Channel::Default),
            Err(ToolchainError::Rustc(_))
        ));
        let mut fake = Fake::good();
        fake.cov = "LLVM version unknown\n".to_owned();
        assert!(matches!(
            resolve(&mut fake, Channel::Default),
            Err(ToolchainError::LlvmCov(_))
        ));
    }
}
