//! Windows runner resolution order and `cmd.exe` quoting policy.
//!
//! Only `cfg(windows)` code uses these helpers; the unit tests run on every host
//! so the resolution order and the quoting rules stay covered on Linux CI.

use std::ffi::{OsStr, OsString};
use std::path::Path;

/// Windows search order used when `PATHEXT` is absent or unusable.
const DEFAULT_PATHEXT: [&str; 4] = [".COM", ".EXE", ".BAT", ".CMD"];

/// Splits `PATHEXT` into normalized `.EXT` suffixes, in search order.
///
/// Empty entries are dropped. A missing, empty, unreadable, or non-Unicode
/// `PATHEXT` falls back to [`DEFAULT_PATHEXT`] so `.exe` still wins over `.cmd`.
pub(super) fn pathext_suffixes(raw: Option<&OsStr>) -> Vec<String> {
    let suffixes: Vec<String> = raw
        .and_then(OsStr::to_str)
        .map(|raw| {
            raw.split(';')
                .filter_map(|suffix| {
                    let suffix = suffix.trim();
                    if suffix.is_empty() {
                        return None;
                    }
                    Some(if suffix.starts_with('.') {
                        suffix.to_owned()
                    } else {
                        format!(".{suffix}")
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    if suffixes.is_empty() {
        DEFAULT_PATHEXT.iter().map(|&s| s.to_owned()).collect()
    } else {
        suffixes
    }
}

/// Candidate file names for `runner` in `suffixes` order.
///
/// A name that already carries an extension is searched verbatim, matching how
/// Windows resolves an explicit file name.
pub(super) fn pathext_candidates(runner: &str, suffixes: &[String]) -> Vec<OsString> {
    if Path::new(runner).extension().is_some() {
        return vec![OsString::from(runner)];
    }
    suffixes
        .iter()
        .map(|suffix| OsString::from(format!("{runner}{suffix}")))
        .collect()
}

/// Builds the single `/c` operand that runs `program` with `args` verbatim.
///
/// The result is the outer-quoted form `""<program>" "<arg>"…"` that `cmd.exe
/// /d /s /c` expects after stripping one leading and one trailing quote, so the
/// shell only locates the batch file and never re-parses an argument.
///
/// Returns `None` when a part cannot be represented inside a double-quoted
/// `cmd.exe` token. Callers fail closed instead of handing an ambiguous command
/// line to the shell.
pub(super) fn cmd_command_string(program: &Path, args: &[OsString]) -> Option<String> {
    let mut command = String::from("\"");
    for (index, part) in std::iter::once(program.as_os_str())
        .chain(args.iter().map(OsString::as_os_str))
        .enumerate()
    {
        let text = part.to_str()?;
        if !cmd_quoted_operand(text) {
            return None;
        }
        if index > 0 {
            command.push(' ');
        }
        command.push('"');
        command.push_str(text);
        command.push('"');
    }
    command.push('"');
    Some(command)
}

/// Whether `text` round trips through one `"…"` operand of a `cmd.exe /c` line.
fn cmd_quoted_operand(text: &str) -> bool {
    // `%name%` and `!name!` are expanded by `cmd.exe` even inside double quotes, a
    // `"` would close the operand early, control characters cannot appear on a
    // Windows command line, and a trailing `\` merges with the closing quote under
    // the CRT quoting rules. Everything else (`& | < > ( ) ^`, spaces, Unicode) is
    // literal inside double quotes.
    !text
        .chars()
        .any(|character| character.is_control() || matches!(character, '"' | '%' | '!'))
        && !text.ends_with('\\')
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::Path;

    use super::{cmd_command_string, pathext_candidates, pathext_suffixes};

    #[test]
    fn pathext_suffixes_fall_back_to_the_default_search_order() {
        assert_eq!(
            pathext_suffixes(None),
            vec![
                ".COM".to_owned(),
                ".EXE".to_owned(),
                ".BAT".to_owned(),
                ".CMD".to_owned()
            ],
            "a missing PATHEXT keeps .exe ahead of .cmd"
        );
        assert_eq!(
            pathext_suffixes(Some(std::ffi::OsStr::new("  ; ;"))),
            vec![
                ".COM".to_owned(),
                ".EXE".to_owned(),
                ".BAT".to_owned(),
                ".CMD".to_owned()
            ],
            "an empty PATHEXT keeps the default order"
        );
    }

    #[test]
    fn pathext_suffixes_normalize_and_keep_the_declared_order() {
        assert_eq!(
            pathext_suffixes(Some(std::ffi::OsStr::new(".COM;.EXE;;.BAT;.CMD"))),
            vec![
                ".COM".to_owned(),
                ".EXE".to_owned(),
                ".BAT".to_owned(),
                ".CMD".to_owned()
            ]
        );
        assert_eq!(
            pathext_suffixes(Some(std::ffi::OsStr::new("com; EXE "))),
            vec![".com".to_owned(), ".EXE".to_owned()]
        );
    }

    #[test]
    fn pathext_candidates_follow_the_search_order() {
        let suffixes = pathext_suffixes(None);
        assert_eq!(
            pathext_candidates("pytest", &suffixes),
            vec![
                OsString::from("pytest.COM"),
                OsString::from("pytest.EXE"),
                OsString::from("pytest.BAT"),
                OsString::from("pytest.CMD"),
            ]
        );
        assert_eq!(
            pathext_candidates("cargo.exe", &suffixes),
            vec![OsString::from("cargo.exe")]
        );
    }

    #[test]
    fn cmd_command_string_quotes_every_operand() {
        let command = cmd_command_string(
            Path::new(r"C:\Program Files\nodejs\vitest.cmd"),
            &[
                OsString::from("run"),
                OsString::from("test/with space.test.ts"),
                OsString::from("-t"),
                OsString::from("a|b&c"),
            ],
        );
        assert_eq!(
            command.as_deref(),
            Some(concat!(
                "\"\"C:\\Program Files\\nodejs\\vitest.cmd\" \"run\" \"test/with space.test.ts\"",
                " \"-t\" \"a|b&c\"\""
            ))
        );
    }

    #[test]
    fn cmd_command_string_keeps_empty_operands_distinct() {
        assert_eq!(
            cmd_command_string(Path::new(r"C:\tools\npm.cmd"), &[OsString::new()]).as_deref(),
            Some("\"\"C:\\tools\\npm.cmd\" \"\"\""),
            "an empty argument stays its own operand"
        );
    }

    #[test]
    fn cmd_command_string_fails_closed_on_unescapable_parts() {
        let program = Path::new(r"C:\tools\npm.cmd");
        for argument in ["%PATH%", "100%", "wow!", "say \"hi\"", "trailing\\"] {
            assert_eq!(
                cmd_command_string(program, &[OsString::from(argument)]),
                None,
                "{argument} cannot be passed verbatim through cmd.exe"
            );
        }
        assert_eq!(
            cmd_command_string(Path::new(r"C:\tools\100%.cmd"), &[]),
            None,
            "the program path follows the same policy"
        );
        assert_eq!(
            cmd_command_string(program, &[OsString::from("line\nbreak")]),
            None
        );
    }

    #[cfg(unix)]
    #[test]
    fn cmd_command_string_fails_closed_on_non_unicode_arguments() {
        use std::os::unix::ffi::OsStringExt;

        assert_eq!(
            cmd_command_string(
                Path::new(r"C:\tools\npm.cmd"),
                &[OsString::from_vec(vec![0xff, b'x'])]
            ),
            None
        );
    }
}
