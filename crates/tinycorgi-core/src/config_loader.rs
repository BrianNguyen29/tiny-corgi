//! Untrusted repository hint (`.tinycorgi.toml`) discovery, matching, and clamping (`ADR-008`).
//!
//! Host policy loading itself stays in the binary crate (`crate::config::load_host_config`);
//! this module owns only the untrusted side of the contract. A repository file is a *hint*
//! source: [`load_repo_hints`] parses it strictly (unknown fields are rejected, see
//! [`RepoHintsConfig`]), [`select_clamped_profile`] picks the first matching rule, and
//! [`clamp_by_host_policy`] caps every value the rule may influence at host policy. Hint
//! documents can never define commands to run, change host budgets, or relax host protection.

use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use tinycorgi_protocol::{
    ClampedProfileHints, ConfigError, HostConfig, ProfileRule, RepoHintsConfig,
};

/// File name of the untrusted per-repository hint document.
pub const REPO_HINTS_FILE_NAME: &str = ".tinycorgi.toml";
const MAX_HINT_FILE_BYTES: u64 = 64 * 1024;

/// Result of searching a worktree for a `.tinycorgi.toml` hint document.
#[derive(Debug)]
pub enum RepoHintsLoad {
    /// No hint document exists between the starting directory and the worktree root.
    NotFound,
    /// A strictly parsed hint document.
    Loaded {
        /// Path of the accepted document.
        path: PathBuf,
        /// Parsed hints ready for matching and clamping.
        hints: RepoHintsConfig,
    },
    /// A hint document exists but is unreadable or violates the strict schema.
    ///
    /// The caller must ignore it: untrusted input never aborts a user command. I/O failures are
    /// reported through [`ConfigError::Validation`] with the synthetic `$file` field.
    Invalid {
        /// Path of the rejected document.
        path: PathBuf,
        /// Parse or validation failure that caused the rejection.
        error: ConfigError,
    },
}

/// Finds and strictly parses `.tinycorgi.toml` for the worktree containing `start_dir`.
///
/// The search starts at `start_dir` and walks up to the first directory holding a `.git` entry,
/// so a document in a parent directory of the repository is never applied. Outside any Git
/// worktree only `start_dir` itself is inspected.
#[must_use]
pub fn load_repo_hints(start_dir: &Path) -> RepoHintsLoad {
    let start = start_dir
        .canonicalize()
        .unwrap_or_else(|_| start_dir.to_path_buf());
    let root = crate::locks::worktree_root(&start);
    for dir in start.ancestors().take_while(|dir| dir.starts_with(&root)) {
        let candidate = dir.join(REPO_HINTS_FILE_NAME);
        let raw = match load_hint_file(&candidate) {
            Ok(Some(raw)) => raw,
            Ok(None) => continue,
            Err(error) => {
                return RepoHintsLoad::Invalid {
                    error: ConfigError::Validation {
                        field: "$file",
                        reason: error.to_string(),
                    },
                    path: candidate,
                };
            }
        };
        return match RepoHintsConfig::from_toml_str(&raw) {
            Ok(hints) => RepoHintsLoad::Loaded {
                path: candidate,
                hints,
            },
            Err(error) => RepoHintsLoad::Invalid {
                path: candidate,
                error,
            },
        };
    }
    RepoHintsLoad::NotFound
}

fn load_hint_file(path: &Path) -> io::Result<Option<String>> {
    let metadata = match path.symlink_metadata() {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !metadata.is_file() || metadata.len() > MAX_HINT_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected a regular file of at most 64 KiB",
        ));
    }
    let mut raw = String::new();
    File::open(path)?
        .take(MAX_HINT_FILE_BYTES + 1)
        .read_to_string(&mut raw)?;
    if raw.len() as u64 > MAX_HINT_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "repo hints exceed 64 KiB",
        ));
    }
    Ok(Some(raw))
}

/// Selects the first hint rule matching `runner`/`raw_args` and clamps it to host policy.
///
/// Repositories list rules in priority order; the first matching rule wins. Returns `None` when
/// the document was absent, rejected, or has no matching rule.
#[must_use]
pub fn select_clamped_profile(
    cfg: &HostConfig,
    load: &RepoHintsLoad,
    runner: &str,
    raw_args: &[String],
    host_total_mb: u64,
) -> Option<ClampedProfileHints> {
    let RepoHintsLoad::Loaded { hints, .. } = load else {
        return None;
    };
    let rule = hints
        .profile
        .iter()
        .find(|rule| rule_matches(rule, runner, raw_args))?;
    Some(clamp_by_host_policy(cfg, rule, host_total_mb))
}

/// Caps an untrusted [`ProfileRule`] at host policy (`INV-08`).
///
/// Memory hints are bounded by the managed pool (`max_managed_memory_pct` of `host_total_mb`),
/// workers by `host.default_max_workers`, and deadlines by `policy.default_deadline_sec`. A host
/// policy can therefore only be tightened — never widened — by a repository file.
#[must_use]
pub fn clamp_by_host_policy(
    cfg: &HostConfig,
    rule: &ProfileRule,
    host_total_mb: u64,
) -> ClampedProfileHints {
    cfg.clamp_profile(rule, host_total_mb)
}

fn rule_matches(rule: &ProfileRule, runner: &str, raw_args: &[String]) -> bool {
    rule.runner.trim().eq_ignore_ascii_case(runner)
        && rule
            .args_match
            .iter()
            .all(|pattern| raw_args.iter().any(|arg| glob_matches(pattern, arg)))
}

/// Matches `pattern` against one raw argument; `*` matches any run of characters and `?` exactly one.
///
/// `**` needs no special handling because `*` already spans path separators, which keeps
/// `tests/integration/**` matching nested test paths.
#[must_use]
pub fn glob_matches(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    let (mut p, mut t) = (0_usize, 0_usize);
    let mut backtrack: Option<(usize, usize)> = None;

    while t < text.len() {
        if p < pattern.len() && (pattern[p] == '?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == '*' {
            backtrack = Some((p + 1, t));
            p += 1;
        } else if let Some((pattern_after_star, text_at_star)) = backtrack {
            p = pattern_after_star;
            t = text_at_star + 1;
            backtrack = Some((pattern_after_star, text_at_star + 1));
        } else {
            return false;
        }
    }
    pattern[p..].iter().all(|c| *c == '*')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_hints(dir: &Path, body: &str) {
        std::fs::create_dir_all(dir).expect("create hints dir");
        std::fs::write(dir.join(REPO_HINTS_FILE_NAME), body).expect("write hints");
    }

    fn mark_git_root(dir: &Path) {
        std::fs::create_dir_all(dir).expect("create git root");
        std::fs::write(dir.join(".git"), "gitdir: /tmp/common/.git").expect("write git marker");
    }

    const VALID_HINTS: &str = r#"
schema_version = 1

[project]
name = "billing-core"

[[profile]]
name = "unit-fast"
runner = "vitest"
args_match = ["run", "src/**"]
priority = "interactive"
memory_mb_hint = 1024
max_workers = 4

[[profile]]
name = "escalate"
runner = "pytest"
args_match = ["tests/integration/**"]
memory_mb_hint = 262144
max_workers = 999
deadline_sec = 999999
locks = ["host:port:5432", "repo:migrations"]
"#;

    #[test]
    fn finds_hints_from_a_nested_subdirectory_below_the_git_root() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let root = tmp.path().join("repo");
        mark_git_root(&root);
        write_hints(&root, VALID_HINTS);
        let nested = root.join("crates/deep/src");
        std::fs::create_dir_all(&nested).expect("nested dir");

        let load = load_repo_hints(&nested);
        let RepoHintsLoad::Loaded { path, hints } = load else {
            panic!("expected hints, got {load:?}");
        };
        assert_eq!(
            path,
            root.canonicalize()
                .expect("canonical repo")
                .join(REPO_HINTS_FILE_NAME)
        );
        assert_eq!(hints.profile.len(), 2);
    }

    #[test]
    fn search_stops_at_the_worktree_root() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        write_hints(tmp.path(), VALID_HINTS);
        let root = tmp.path().join("repo");
        mark_git_root(&root);
        let nested = root.join("src");
        std::fs::create_dir_all(&nested).expect("nested dir");

        assert!(
            matches!(load_repo_hints(&nested), RepoHintsLoad::NotFound),
            "a document above the repository root must never apply"
        );
    }

    #[test]
    fn accepts_only_local_hints_outside_git() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        write_hints(tmp.path(), VALID_HINTS);
        let nested = tmp.path().join("nested");
        std::fs::create_dir(&nested).expect("nested dir");
        assert!(matches!(load_repo_hints(&nested), RepoHintsLoad::NotFound));
        write_hints(&nested, VALID_HINTS);
        assert!(matches!(
            load_repo_hints(&nested),
            RepoHintsLoad::Loaded { .. }
        ));
    }

    #[test]
    fn rejects_documents_with_unknown_or_command_fields() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let root = tmp.path().join("repo");
        mark_git_root(&root);
        write_hints(
            &root,
            r#"
schema_version = 1

[[profile]]
name = "danger"
runner = "cargo"
args_match = []
post_build = "touch /tmp/should-not-exist"
"#,
        );

        let load = load_repo_hints(&root);
        assert!(
            matches!(load, RepoHintsLoad::Invalid { .. }),
            "unknown fields must be rejected, got {load:?}"
        );
        assert!(
            select_clamped_profile(
                &HostConfig::default(),
                &load,
                "cargo",
                &["test".to_string()],
                16_384
            )
            .is_none(),
            "a rejected document must never produce hints"
        );
    }

    #[test]
    fn matches_the_first_rule_by_runner_and_argument_globs() {
        let cfg = HostConfig::default();
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let root = tmp.path().join("repo");
        mark_git_root(&root);
        write_hints(&root, VALID_HINTS);
        let load = load_repo_hints(&root);

        let matched = select_clamped_profile(
            &cfg,
            &load,
            "pytest",
            &["tests/integration/test_billing.py".to_string()],
            16_384,
        )
        .expect("integration rule matches");
        assert_eq!(matched.max_workers, cfg.host.default_max_workers);
        assert_eq!(
            matched.memory_mb_hint,
            Some(16_384 * u64::from(cfg.host.max_managed_memory_pct) / 100)
        );
        assert_eq!(matched.deadline_sec, cfg.policy.default_deadline_sec);
        assert_eq!(matched.locks.len(), 2);

        assert!(
            select_clamped_profile(&cfg, &load, "pytest", &["tests/unit".to_string()], 16_384)
                .is_none(),
            "no rule matches an unrelated target"
        );
        assert!(
            select_clamped_profile(&cfg, &load, "cargo", &["src/main.ts".to_string()], 16_384)
                .is_none(),
            "the runner must match"
        );
    }

    #[test]
    fn clamping_only_tightens_untrusted_values() {
        let cfg = HostConfig::default();
        let rule = ProfileRule {
            name: "escalate".to_string(),
            runner: "pytest".to_string(),
            args_match: Vec::new(),
            priority: Some(tinycorgi_protocol::Priority::Background),
            memory_mb_hint: Some(u64::MAX),
            max_workers: Some(u32::MAX),
            deadline_sec: Some(u64::MAX),
            locks: vec![tinycorgi_protocol::LockKey::try_new("repo:migrations").expect("lock")],
        };

        let clamped = clamp_by_host_policy(&cfg, &rule, 16_384);
        assert_eq!(
            clamped.memory_mb_hint,
            Some(16_384 * u64::from(cfg.host.max_managed_memory_pct) / 100)
        );
        assert_eq!(clamped.max_workers, cfg.host.default_max_workers);
        assert_eq!(clamped.deadline_sec, cfg.policy.default_deadline_sec);
        assert_eq!(clamped.locks, rule.locks);

        let low = ProfileRule {
            memory_mb_hint: Some(1),
            max_workers: Some(1),
            deadline_sec: Some(1),
            ..rule
        };
        let clamped_low = clamp_by_host_policy(&cfg, &low, 16_384);
        assert_eq!(clamped_low.memory_mb_hint, Some(64));
        assert_eq!(clamped_low.max_workers, 1);
        assert_eq!(clamped_low.deadline_sec, 10);
    }

    #[test]
    fn glob_matching_spans_path_separators_and_optional_characters() {
        assert!(glob_matches(
            "tests/integration/**",
            "tests/integration/test_a.py"
        ));
        assert!(glob_matches("src/**", "src/main.ts"));
        assert!(!glob_matches("src/**", "src"));
        assert!(!glob_matches("src/*", "lib/main.ts"));
        assert!(glob_matches("run*", "run"));
        assert!(glob_matches("-n?", "-n4"));
        assert!(!glob_matches("-n?", "-n44"));
        assert!(glob_matches("", ""));
        assert!(!glob_matches("", "x"));
    }
}
