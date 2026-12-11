//! `coverage-qualify` takes no arguments: what qualifies is fixed by the compiled profiles and the
//! published artifacts, never by the shell.

use std::ffi::OsString;

pub use crate::coverage::args::UsageError;

pub fn parse(args: &[OsString]) -> Result<(), UsageError> {
    match args.first() {
        None => Ok(()),
        Some(token) => Err(UsageError(format!(
            "takes no arguments (got `{}`)",
            token.to_string_lossy()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_empty_argument_list_is_accepted() {
        assert_eq!(parse(&[]), Ok(()));
        for token in ["--profile", "a5", "", "--help"] {
            assert!(parse(&[OsString::from(token)]).is_err(), "{token:?}");
        }
    }
}
