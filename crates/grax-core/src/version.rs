//! The line a program prints for `--version`.

/// `<program> <version>`, followed by ` (commit <commit>)` when the build was told its commit.
///
/// The version is that of the workspace. A program passes `option_env!("GRAX_BUILD_COMMIT")`, so
/// that setting the variable rebuilds the program alone.
pub fn version_line(program: &str, commit: Option<&str>) -> String {
    let version = env!("CARGO_PKG_VERSION");
    match commit {
        Some(commit) if !commit.is_empty() => format!("{program} {version} (commit {commit})"),
        _ => format!("{program} {version}"),
    }
}

#[cfg(test)]
mod tests {
    use super::version_line;

    #[test]
    fn the_commit_is_named_only_when_the_build_knows_it() {
        let version = env!("CARGO_PKG_VERSION");
        let plain = format!("grax {version}");
        assert_eq!(version_line("grax", None), plain);
        assert_eq!(version_line("grax", Some("")), plain);
        assert_eq!(
            version_line("grax-server", Some("0a1b2c")),
            format!("grax-server {version} (commit 0a1b2c)")
        );
    }
}
