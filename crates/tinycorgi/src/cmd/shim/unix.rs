//! Unix shim links: symlinks to the current executable with `execv` pass-through.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};

use anyhow::Context;

use super::DEPTH_ENV;
use crate::cmd::doctor::path_directories;

/// Link file name for `runner`; Unix links carry no extension.
pub(super) fn link_file_name(runner: &str) -> OsString {
    OsString::from(runner)
}

/// Runner name for `argv[0]`, matching the bare link names above.
pub(super) fn shim_name(argv0: &Path) -> Option<String> {
    argv0.file_name()?.to_str().map(str::to_owned)
}

/// Whether `path` is a symlink to the current executable.
pub(super) fn owned_link(path: &Path, executable: &Path) -> bool {
    path.read_link().is_ok_and(|target| target == executable)
}

/// Creates the shim link at `path`.
pub(super) fn create_link(executable: &Path, path: &Path) -> std::io::Result<()> {
    symlink(executable, path)
}

/// Finds the first real runner named `name` on absolute `PATH` entries.
///
/// Candidates resolved to the same `(dev, inode)` as the current executable are
/// skipped, so a shim never forwards to itself.
pub(super) fn locate_real_runner(name: &str, executable: &Path) -> anyhow::Result<PathBuf> {
    let identity = executable.metadata()?;
    path_directories()
        .into_iter()
        .map(|dir| dir.join(name))
        .find(|candidate| {
            candidate.metadata().is_ok_and(|file| {
                file.is_file()
                    && file.permissions().mode() & 0o111 != 0
                    && (file.dev(), file.ino()) != (identity.dev(), identity.ino())
            })
        })
        .with_context(|| {
            format!("could not find a real {name} executable on absolute PATH entries")
        })
}

/// Replaces this process with `program`, keeping argv, streams, and exit status.
pub(super) fn run(program: &Path, args: &[OsString], cwd: &Path, depth: u8) -> i32 {
    run_with_env(program, args, cwd, depth, &BTreeMap::new())
}

pub(super) fn run_with_env(
    program: &Path,
    args: &[OsString],
    cwd: &Path,
    depth: u8,
    env: &BTreeMap<String, String>,
) -> i32 {
    let error = std::process::Command::new(program)
        .args(args)
        .current_dir(cwd)
        .envs(env)
        .env(DEPTH_ENV, depth.to_string())
        .exec();
    eprintln!(
        "[tinycorgi] failed to execute {}: {error}",
        program.display()
    );
    127
}
