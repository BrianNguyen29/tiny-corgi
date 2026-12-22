//! Windows shim links: `.exe` hard links to the current executable plus `PATHEXT`
//! resolution and a fail-closed `cmd.exe` launch path for `.cmd`/`.bat` runners.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, bail};
use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CreateFileW, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL,
    FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FindClose,
    FindFirstFileW, GetFileInformationByHandle, OPEN_EXISTING, WIN32_FIND_DATAW,
};
use windows_sys::Win32::System::Console::{CTRL_BREAK_EVENT, CTRL_C_EVENT, SetConsoleCtrlHandler};
use windows_sys::Win32::System::SystemInformation::GetSystemDirectoryW;

use super::cmd_policy::{cmd_command_string, pathext_candidates, pathext_suffixes};
use super::{BatchLaunch, DEPTH_ENV, EXIT_NOT_RUN};
use crate::cmd::doctor::path_directories;

/// Link file name for `runner`; Windows links must end in `.exe` to be launchable.
pub(super) fn link_file_name(runner: &str) -> OsString {
    OsString::from(format!("{runner}.exe"))
}

/// Runner name for `argv[0]`, ignoring the `.exe` suffix and letter case.
pub(super) fn shim_name(argv0: &Path) -> Option<String> {
    argv0.file_stem()?.to_str().map(str::to_ascii_lowercase)
}

/// Whether `path` is a hard link to the current executable.
pub(super) fn owned_link(path: &Path, executable: &Path) -> bool {
    match (file_identity(path), file_identity(executable)) {
        (Ok(link), Ok(current)) => link == current,
        _ => false,
    }
}

/// Creates the shim hard link at `path`.
///
/// Hard links keep the file index identical, which is what `status` and
/// `uninstall` use to prove ownership. A copy would lose that identity, so a
/// cross-volume `--dir` fails here instead of installing an unverifiable shim.
pub(super) fn create_link(executable: &Path, path: &Path) -> std::io::Result<()> {
    std::fs::hard_link(executable, path).map_err(|error| {
        std::io::Error::new(
            error.kind(),
            format!(
                "hard link to {} failed ({error}); Windows shims must live on the same volume as the tinycorgi binary",
                executable.display()
            ),
        )
    })
}

/// Finds the first real runner named `name` on absolute `PATH` entries.
///
/// Candidates are probed in `PATHEXT` order, so an `.exe` beside a `.cmd` wins.
/// Files with the same volume serial and file index as the current executable are
/// skipped, so a shim never forwards to itself.
pub(super) fn locate_real_runner(name: &str, executable: &Path) -> anyhow::Result<PathBuf> {
    let identity = file_identity(executable)
        .with_context(|| format!("inspect current executable {}", executable.display()))?;
    let suffixes = pathext_suffixes(std::env::var_os("PATHEXT").as_deref());
    let candidates = pathext_candidates(name, &suffixes);
    for directory in path_directories() {
        for candidate_name in &candidates {
            let candidate = directory.join(candidate_name);
            if candidate == executable || matches!(candidate.try_exists(), Ok(false)) {
                continue;
            }
            if file_identity(&candidate).is_ok_and(|file| file != identity) {
                return Ok(with_runner_filename_case(candidate));
            }
        }
    }
    bail!("could not find a real {name} executable on absolute PATH entries")
}

/// Keeps the spelling a direct launch uses, including the suffix passed in argv[0].
pub(super) fn with_runner_filename_case(mut path: PathBuf) -> PathBuf {
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut data = WIN32_FIND_DATAW::default();
    // SAFETY: `wide` is NUL-terminated and `data` is valid writable storage.
    let handle = unsafe { FindFirstFileW(wide.as_ptr(), &raw mut data) };
    if handle != INVALID_HANDLE_VALUE {
        // SAFETY: the successful search gave us ownership of this find handle.
        unsafe { FindClose(handle) };
        let end = data
            .cFileName
            .iter()
            .position(|&unit| unit == 0)
            .unwrap_or(data.cFileName.len());
        let name = OsString::from_wide(&data.cFileName[..end]);
        if path
            .file_name()
            .is_some_and(|current| current.eq_ignore_ascii_case(&name))
        {
            path.set_file_name(name);
        }
    }
    path
}

/// Runs `program` with argv, streams, and exit status preserved.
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
    let _console_handler = ConsoleWaitHandler::install();
    if is_batch_file(program) {
        run_via_cmd(program, args, cwd, depth, env)
    } else {
        run_executable(program, args, cwd, depth, env)
    }
}

/// Keep the waiting shim alive so the runner determines the result of a console interrupt.
struct ConsoleWaitHandler;

impl ConsoleWaitHandler {
    fn install() -> Option<Self> {
        // SAFETY: the handler is a static function and uses no process state.
        // Child processes receive their own console events independently.
        (unsafe { SetConsoleCtrlHandler(Some(ignore_console_interrupt), 1) } != 0).then_some(Self)
    }
}

impl Drop for ConsoleWaitHandler {
    fn drop(&mut self) {
        // SAFETY: this removes the same static handler registered in `install`.
        unsafe { SetConsoleCtrlHandler(Some(ignore_console_interrupt), 0) };
    }
}

extern "system" fn ignore_console_interrupt(event: u32) -> i32 {
    i32::from(matches!(event, CTRL_C_EVENT | CTRL_BREAK_EVENT))
}

fn run_executable(
    program: &Path,
    args: &[OsString],
    cwd: &Path,
    depth: u8,
    env: &BTreeMap<String, String>,
) -> i32 {
    match base_command(program, cwd, depth)
        .envs(env)
        .args(args)
        .status()
    {
        Ok(status) => status.code().unwrap_or(EXIT_NOT_RUN),
        Err(error) => {
            eprintln!(
                "[tinycorgi] failed to execute {}: {error}",
                program.display()
            );
            EXIT_NOT_RUN
        }
    }
}

/// Launches a `.cmd`/`.bat` runner through `cmd.exe /d /s /c` with a verbatim,
/// fully quoted command line; no other shell is involved.
fn run_via_cmd(
    program: &Path,
    args: &[OsString],
    cwd: &Path,
    depth: u8,
    env: &BTreeMap<String, String>,
) -> i32 {
    let (shell, switches, command_line) = match batch_launch(program, args) {
        Ok(launch) => launch.into_prepared_parts(),
        Err(reason) => {
            eprintln!("[tinycorgi] {reason}");
            return EXIT_NOT_RUN;
        }
    };
    match base_command(&shell, cwd, depth)
        .envs(env)
        .args(switches)
        .raw_arg(command_line)
        .status()
    {
        Ok(status) => status.code().unwrap_or(EXIT_NOT_RUN),
        Err(error) => {
            eprintln!(
                "[tinycorgi] failed to execute {} for {}: {error}",
                shell.display(),
                program.display()
            );
            EXIT_NOT_RUN
        }
    }
}

/// Validates and quotes a batch runner launch for either a plain passthrough or a
/// contained managed launch. The command line is the single `/s /c` operand.
pub(crate) fn batch_launch(program: &Path, args: &[OsString]) -> Result<BatchLaunch, String> {
    if in_system_temp_directory(program) {
        return Err(format!(
            "refusing to run {} through cmd.exe: batch runners in the shared temp directory are not trusted",
            program.display()
        ));
    }
    let Some(command_line) = cmd_command_string(program, args) else {
        return Err(format!(
            "refusing to run {} through cmd.exe: an argument cannot be quoted verbatim (no %name%, !name!, double quotes, control characters, or trailing backslash); call the runner directly instead",
            program.display()
        ));
    };
    let shell =
        system_cmd().map_err(|error| format!("failed to resolve the system cmd.exe: {error}"))?;
    Ok(BatchLaunch {
        shell,
        command_line,
    })
}

fn system_cmd() -> std::io::Result<PathBuf> {
    let mut buffer = [0u16; 260];
    // SAFETY: the buffer is writable for the given capacity. The returned length excludes NUL on success.
    let count = unsafe { GetSystemDirectoryW(buffer.as_mut_ptr(), 260) } as usize;
    if count == 0 {
        return Err(std::io::Error::last_os_error());
    }
    if count >= buffer.len() {
        return Err(std::io::Error::other(
            "system directory exceeds the supported path length",
        ));
    }
    Ok(PathBuf::from(OsString::from_wide(&buffer[..count])).join("cmd.exe"))
}

fn base_command(program: &Path, cwd: &Path, depth: u8) -> Command {
    let mut command = Command::new(program);
    command.current_dir(cwd).env(DEPTH_ENV, depth.to_string());
    command
}

pub(super) fn is_batch_file(program: &Path) -> bool {
    program
        .extension()
        .and_then(OsStr::to_str)
        .is_some_and(|extension| {
            extension.eq_ignore_ascii_case("cmd") || extension.eq_ignore_ascii_case("bat")
        })
}

fn in_system_temp_directory(program: &Path) -> bool {
    let Ok(temp) = std::env::temp_dir().canonicalize() else {
        return false;
    };
    program
        .parent()
        .and_then(|parent| parent.canonicalize().ok())
        .is_some_and(|parent| parent == temp)
}

/// Volume serial number and file index of `path`, the Windows stand-in for `(dev, inode)`.
fn file_identity(path: &Path) -> std::io::Result<(u32, u64)> {
    let wide = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect::<Vec<_>>();
    // SAFETY: `wide` is NUL-terminated and outlives the call, the handle is owned
    // by `OwnedHandle` right after creation, and `information` is a valid
    // `BY_HANDLE_FILE_INFORMATION` for the duration of `GetFileInformationByHandle`.
    unsafe {
        let handle = CreateFileW(
            wide.as_ptr(),
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            std::ptr::null_mut(),
        );
        if handle == INVALID_HANDLE_VALUE {
            return Err(std::io::Error::last_os_error());
        }
        let handle = OwnedHandle::from_raw_handle(handle);
        let mut information = std::mem::zeroed::<BY_HANDLE_FILE_INFORMATION>();
        if GetFileInformationByHandle(handle.as_raw_handle(), &raw mut information) == 0 {
            return Err(std::io::Error::last_os_error());
        }
        if information.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "expected a runner file",
            ));
        }
        let file_index =
            (u64::from(information.nFileIndexHigh) << 32) | u64::from(information.nFileIndexLow);
        Ok((information.dwVolumeSerialNumber, file_index))
    }
}
