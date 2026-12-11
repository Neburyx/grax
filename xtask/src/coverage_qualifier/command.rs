//! S13: `cargo xtask coverage-qualify`. Prints the ladder for A5 then A6; exits 0 only when both
//! PASS, 1 otherwise, 2 on any argument (before any I/O).

use std::ffi::OsString;
use std::path::Path;

use super::args;
use super::provenance::{Resolver, SystemResolver};
use super::report::{evaluate, render, Rung};
use crate::coverage::profile::{A5, A6};

pub fn execute(
    resolver: &mut dyn Resolver,
    root: &Path,
    args: &[OsString],
) -> (i32, Vec<String>, Vec<String>) {
    if let Err(error) = args::parse(args) {
        return (2, Vec::new(), vec![format!("coverage-qualify: {error}")]);
    }
    let reports = [&A5, &A6].map(|profile| evaluate(resolver, root, profile));
    let code = if reports.iter().all(|report| report.rung == Rung::Pass) {
        0
    } else {
        1
    };
    (code, reports.iter().flat_map(render).collect(), Vec::new())
}

pub fn run(args: &[OsString]) -> i32 {
    let root = crate::feature_policy::workspace_root();
    let (code, out, err) = execute(&mut SystemResolver { root: root.clone() }, &root, args);
    for line in out {
        println!("{line}");
    }
    for line in err {
        eprintln!("{line}");
    }
    code
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage::profile::{Channel, ProfileId};
    use crate::coverage_qualifier::artifact::encode;
    use crate::coverage_qualifier::report::tests::{passing, publish, temp_root, FakeResolver};
    use std::fs;

    #[test]
    fn any_argument_is_a_usage_error_before_io() {
        let root = temp_root("usage");
        publish(&root, ProfileId::A5, &encode(&passing(&A5)));
        publish(&root, ProfileId::A6, &encode(&passing(&A6)));
        for token in ["--profile", "a5", "x"] {
            let mut resolver = FakeResolver::good();
            let (code, out, err) = execute(&mut resolver, &root, &[OsString::from(token)]);
            assert_eq!((code, out.len(), err.len()), (2, 0, 1), "{token}");
            assert_eq!(resolver.calls, 0, "no I/O before the usage check");
        }
        let _ = fs::remove_dir_all(&root);
    }

    /// Fails only the nightly toolchain, so only A6 is UNAVAILABLE.
    struct NightlyMissing(FakeResolver);

    impl Resolver for NightlyMissing {
        fn head(&mut self) -> Result<String, String> {
            self.0.head()
        }
        fn toolchain(&mut self, channel: Channel) -> Result<String, String> {
            match channel {
                Channel::Nightly => Err("nightly is not installed".to_owned()),
                Channel::Default => self.0.toolchain(channel),
            }
        }
    }

    #[test]
    fn unavailable_is_per_profile() {
        let root = temp_root("per-profile");
        publish(&root, ProfileId::A5, &encode(&passing(&A5)));
        publish(&root, ProfileId::A6, &encode(&passing(&A6)));
        let (code, out, _) = execute(&mut NightlyMissing(FakeResolver::good()), &root, &[]);
        assert_eq!(code, 1);
        assert_eq!(out[0], "coverage-qualify a5: PASS");
        assert!(out.contains(
            &"coverage-qualify a6: UNAVAILABLE (toolchain: nightly is not installed)".to_owned()
        ));
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn exits_0_only_when_both_pass() {
        let root = temp_root("exit");
        publish(&root, ProfileId::A5, &encode(&passing(&A5)));
        publish(&root, ProfileId::A6, &encode(&passing(&A6)));
        let (code, out, err) = execute(&mut FakeResolver::good(), &root, &[]);
        assert_eq!((code, err.is_empty()), (0, true));
        assert_eq!(out[0], "coverage-qualify a5: PASS");
        assert!(out.contains(&"coverage-qualify a6: PASS".to_owned()));
        let a5_lines = out
            .iter()
            .take_while(|l| l.starts_with("coverage-qualify a5: "))
            .count();
        assert!(
            out[a5_lines..]
                .iter()
                .all(|l| l.starts_with("coverage-qualify a6: ")),
            "A5 then A6"
        );

        fs::remove_file(crate::coverage_qualifier::snapshot::artifact_path(
            &root,
            ProfileId::A6,
        ))
        .expect("remove");
        let (code, out, _) = execute(&mut FakeResolver::good(), &root, &[]);
        assert_eq!(code, 1);
        assert!(out.contains(&"coverage-qualify a6: MISSING".to_owned()));

        let mut miss = passing(&A5);
        miss.measurements.lines_covered = 10;
        miss.receipts[0].exit_code = 1;
        publish(&root, ProfileId::A5, &encode(&miss));
        let mut a6_miss = passing(&A6);
        a6_miss.measurements.lines_covered = 1;
        a6_miss.receipts[0].exit_code = 1;
        publish(&root, ProfileId::A6, &encode(&a6_miss));
        let (code, out, _) = execute(&mut FakeResolver::good(), &root, &[]);
        assert_eq!(code, 1);
        assert!(
            out[0].starts_with("coverage-qualify a5: FAIL(policy: "),
            "{out:?}"
        );
        let _ = fs::remove_dir_all(&root);
    }
}
