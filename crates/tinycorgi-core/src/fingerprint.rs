//! Command normalization and fingerprint derivation shared across Git worktrees.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::process::Command;

use tinycorgi_protocol::Fingerprint;

const WORKER_VALUE_FLAGS: &[&str] = &[
    "-j",
    "--jobs",
    "--test-threads",
    "-n",
    "--numprocesses",
    "--maxWorkers",
    "--max-workers",
    "--minWorkers",
    "--min-workers",
    "-w",
    "-parallel",
    "--build-jobs",
];

const WORKER_PREFIX_FLAGS: &[&str] = &[
    "--jobs=",
    "--test-threads=",
    "--numprocesses=",
    "--maxWorkers=",
    "--max-workers=",
    "--minWorkers=",
    "--min-workers=",
    "--build-jobs=",
];

/// Resolves the canonical repository identifier using `git rev-parse --git-common-dir`.
///
/// Using `--git-common-dir` guarantees that all Git worktrees of the same repository share
/// one `repo_id` and therefore share historical peak memory estimates (`ADMISSION_POLICY.md` §3.1).
/// Falls back to hashing the canonical working directory when not inside a Git repository.
#[must_use]
pub fn resolve_repo_id(cwd: &Path) -> String {
    let git_dir = Command::new("git")
        .args(["rev-parse", "--path-format=absolute", "--git-common-dir"])
        .current_dir(cwd)
        .output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| {
            let path = out.stdout.strip_suffix(b"\n").unwrap_or(&out.stdout);
            #[cfg(windows)]
            let path = path.strip_suffix(b"\r").unwrap_or(path);
            if path.is_empty() {
                return None;
            }
            // Keep existing identifiers for UTF-8 paths and hash raw Git output otherwise.
            Some(std::str::from_utf8(path).map_or_else(|_| stable_hash(path), stable_hash))
        });

    let hash = git_dir.unwrap_or_else(|| {
        let canonical = std::fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
        canonical.to_str().map_or_else(
            || stable_hash(canonical.as_os_str().as_encoded_bytes()),
            stable_hash,
        )
    });
    format!("repo_{hash:016x}")
}

/// Resolves the current Git tree hash if `cwd` is inside a Git worktree.
#[must_use]
pub fn resolve_git_tree_hash(cwd: &Path) -> Option<String> {
    let out = Command::new("git")
        .args(["rev-parse", "HEAD^{tree}"])
        .current_dir(cwd)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let hash = String::from_utf8(out.stdout).ok()?.trim().to_string();
    if hash.is_empty() { None } else { Some(hash) }
}

/// Reports whether Git sees changes to tracked, staged, or unignored files in this checkout.
#[must_use]
pub fn git_worktree_is_clean(cwd: &Path) -> bool {
    Command::new("git")
        .args([
            "--no-optional-locks",
            "status",
            "--porcelain",
            "--untracked-files=normal",
            "--ignore-submodules=none",
        ])
        .current_dir(cwd)
        .output()
        .is_ok_and(|output| output.status.success() && output.stdout.is_empty())
}

/// Builds a normalized [`Fingerprint`] stripping worker flags and collapsing leaf test file paths.
#[must_use]
pub fn build_fingerprint(
    repo_id: &str,
    runner: &str,
    subcommand: &str,
    raw_args: &[String],
) -> Fingerprint {
    let normalized_target =
        crate::diagnostics::redact_secrets(&normalize_runner_args(raw_args, runner == "go"));
    Fingerprint {
        repo_id: repo_id.to_string(),
        runner: runner.to_string(),
        subcommand: crate::diagnostics::redact_secrets(subcommand),
        normalized_target,
    }
}

/// Strips worker flags and groups leaf test file paths by parent directory (`tests/api/*`).
#[must_use]
pub fn normalize_target_args(raw_args: &[String]) -> String {
    normalize_runner_args(raw_args, false)
}

fn normalize_runner_args(raw_args: &[String], go: bool) -> String {
    let mut tokens = Vec::new();
    let mut skip_next = false;
    let mut go_options = go;

    for arg in raw_args {
        if skip_next {
            skip_next = false;
            continue;
        }
        if go && matches!(arg.as_str(), "--" | "-args" | "--args") {
            go_options = false;
        }
        if go && !go_options {
            tokens.push(arg.clone());
            continue;
        }
        if WORKER_VALUE_FLAGS.contains(&arg.as_str()) || (go_options && arg == "-p") {
            skip_next = true;
            continue;
        }
        if WORKER_PREFIX_FLAGS.iter().any(|p| arg.starts_with(p))
            || is_short_attached_worker_flag(arg)
            || (go_options && (arg.starts_with("-p=") || arg.starts_with("-parallel=")))
        {
            continue;
        }
        tokens.push(collapse_leaf_test_path(arg));
    }

    if tokens.is_empty() {
        "default".to_string()
    } else {
        tokens.join(" ")
    }
}

fn is_short_attached_worker_flag(arg: &str) -> bool {
    (arg.starts_with("-j") && arg.len() > 2 && arg[2..].bytes().all(|b| b.is_ascii_digit()))
        || (arg.starts_with("-n")
            && arg.len() > 2
            && (arg[2..].bytes().all(|b| b.is_ascii_digit()) || &arg[2..] == "auto"))
}

fn collapse_leaf_test_path(arg: &str) -> String {
    if arg.starts_with('-') || !arg.contains('/') {
        return arg.to_string();
    }
    let path = Path::new(arg);
    let has_test_ext = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| {
            matches!(
                ext,
                "py" | "rs" | "ts" | "tsx" | "js" | "jsx" | "mts" | "cts" | "go"
            )
        });
    if has_test_ext && let Some(parent) = path.parent() {
        let parent_str = parent.to_string_lossy();
        if !parent_str.is_empty() {
            return format!("{parent_str}/*");
        }
    }
    arg.to_string()
}

pub(crate) fn stable_hash<T: Hash + ?Sized>(input: &T) -> u64 {
    let mut hasher = DefaultHasher::new();
    input.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_strips_worker_flags_and_groups_leaf_files() {
        let args_a = vec![
            "-n".to_string(),
            "auto".to_string(),
            "tests/api/test_users.py".to_string(),
        ];
        let args_b = vec!["-n4".to_string(), "tests/api/test_orders.py".to_string()];

        let fp_a = build_fingerprint("repo_1", "pytest", "run", &args_a);
        let fp_b = build_fingerprint("repo_1", "pytest", "run", &args_b);
        assert_eq!(fp_a, fp_b);
        assert_eq!(fp_a.normalized_target, "tests/api/*");
    }

    #[test]
    fn normalize_preserves_package_selectors_and_workspace_flags() {
        let args = vec![
            "nextest".to_string(),
            "run".to_string(),
            "--workspace".to_string(),
            "-j".to_string(),
            "8".to_string(),
            "--test-threads=4".to_string(),
        ];
        assert_eq!(normalize_target_args(&args), "nextest run --workspace");
    }
}
