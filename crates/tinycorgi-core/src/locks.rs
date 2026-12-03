//! Hierarchical exclusive lock scoping across the host, repositories, and Git worktrees (`S2.3`).
//!
//! A requested [`LockKey`] carries only its scope prefix and resource name (`repo:migrations`).
//! [`normalize_lock_keys`] expands each key with the identity of the requesting repository or
//! worktree so that:
//!
//! - `host:<namespace>:<name>` stays host-wide and is shared by every repository and worktree.
//! - `repo:<name>` becomes `repo:<git-common-dir-hash>:<name>` and therefore spans all Git
//!   worktrees of one repository while staying independent from other repositories.
//! - `worktree:<name>` (and legacy unprefixed names) becomes
//!   `worktree:<canonical-worktree-root-hash>:<name>` so every subdirectory of one worktree
//!   shares a single identity.
//!
//! Expansion is idempotent: keys that already carry a scope-qualified identity are kept as-is, so
//! a client that normalized its request before a daemon restart can reannounce the same keys.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use tinycorgi_protocol::LockKey;

use crate::fingerprint::stable_hash;

/// Serialized length bound enforced by [`LockKey`].
const MAX_LOCK_KEY_BYTES: usize = 160;
/// Prefix of a repository identity token produced by [`crate::fingerprint::resolve_repo_id`].
const REPO_TOKEN_PREFIX: &str = "repo_";
/// Prefix of a worktree identity token produced by [`worktree_identity`].
const WORKTREE_TOKEN_PREFIX: &str = "wt_";
/// Number of hexadecimal digits in a scope identity token.
const IDENTITY_HEX_DIGITS: usize = 16;

/// Resolves the Git worktree root containing `start_dir`.
///
/// Walks up to the nearest directory holding a `.git` entry, which is a directory in a primary
/// checkout and a file in a linked worktree. Directories outside any Git worktree resolve to
/// their own canonical path.
#[must_use]
pub fn worktree_root(start_dir: &Path) -> PathBuf {
    let Ok(canonical) = std::fs::canonicalize(start_dir) else {
        return start_dir.to_path_buf();
    };
    canonical
        .ancestors()
        .find(|dir| dir.join(".git").exists())
        .map_or_else(|| canonical.clone(), Path::to_path_buf)
}

/// Stable worktree identity token (`wt_<16 hex>`) for the worktree containing `start_dir`.
#[must_use]
pub fn worktree_identity(start_dir: &Path) -> String {
    let root = worktree_root(start_dir);
    format!(
        "{WORKTREE_TOKEN_PREFIX}{:016x}",
        stable_hash(root.as_os_str().as_encoded_bytes())
    )
}

/// Expands one requested lock into its fully scoped [`LockKey`].
///
/// `repo_id` must be the value returned by [`crate::fingerprint::resolve_repo_id`] for the same
/// invocation, and `start_dir` the directory the command runs in. Keys that already carry a
/// qualified `repo_<hex>`/`wt_<hex>` identity use lowercase hex and retain the resource name.
#[must_use]
pub fn normalize_lock_key(key: &LockKey, repo_id: &str, start_dir: &Path) -> LockKey {
    let mut identity: Option<String> = None;
    normalize_lock_key_memoized(key, repo_id, start_dir, &mut identity)
}

/// Expands every requested lock, preserving request order and dropping duplicates.
#[must_use]
pub fn normalize_lock_keys(locks: &[LockKey], repo_id: &str, start_dir: &Path) -> Vec<LockKey> {
    let mut identity: Option<String> = None;
    let mut seen = HashSet::with_capacity(locks.len());
    locks
        .iter()
        .map(|key| normalize_lock_key_memoized(key, repo_id, start_dir, &mut identity))
        .filter(|key| seen.insert(key.clone()))
        .collect()
}

fn normalize_lock_key_memoized(
    key: &LockKey,
    repo_id: &str,
    start_dir: &Path,
    identity: &mut Option<String>,
) -> LockKey {
    let raw = key.as_str();
    if raw.starts_with("host:") {
        return key.clone();
    }
    if let Some(name) = raw.strip_prefix("repo:") {
        if let Some(key) = canonical_qualified("repo:", name, REPO_TOKEN_PREFIX) {
            return key;
        }
        let canonical_id = if is_scope_identity(repo_id, REPO_TOKEN_PREFIX) {
            repo_id.to_ascii_lowercase()
        } else {
            format!("{REPO_TOKEN_PREFIX}{:016x}", stable_hash(repo_id))
        };
        return scoped("repo:", &format!("{canonical_id}:{name}"));
    }
    let name = raw.strip_prefix("worktree:").unwrap_or(raw);
    if let Some(key) = canonical_qualified("worktree:", name, WORKTREE_TOKEN_PREFIX) {
        return key;
    }
    // Resolve the worktree identity at most once per request; host and repo keys never touch it.
    let token = identity.get_or_insert_with(|| worktree_identity(start_dir));
    scoped("worktree:", &format!("{token}:{name}"))
}

fn canonical_qualified(scope: &str, name: &str, token_prefix: &str) -> Option<LockKey> {
    let (token, resource) = name.split_once(':')?;
    if !is_scope_identity(token, token_prefix) {
        return None;
    }
    Some(scoped(
        scope,
        &format!("{}:{resource}", token.to_ascii_lowercase()),
    ))
}

fn is_scope_identity(token: &str, token_prefix: &str) -> bool {
    token.strip_prefix(token_prefix).is_some_and(|hex| {
        hex.len() == IDENTITY_HEX_DIGITS && hex.bytes().all(|b| b.is_ascii_hexdigit())
    })
}

fn scoped(scope: &str, name: &str) -> LockKey {
    let mut raw = format!("{scope}{name}");
    if raw.len() > MAX_LOCK_KEY_BYTES {
        let suffix = format!(":{:016x}", stable_hash(&raw));
        raw.truncate(raw.floor_char_boundary(MAX_LOCK_KEY_BYTES - suffix.len()));
        raw.push_str(&suffix);
    }
    LockKey::try_new(raw).unwrap_or_else(|_| {
        unreachable!("scoped keys are non-empty, whitespace-free, and length-bounded")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(raw: &str) -> LockKey {
        LockKey::try_new(raw).expect("valid lock key")
    }

    fn worktree_fixture(root: &Path) -> PathBuf {
        std::fs::create_dir_all(root.join("nested/deep")).expect("create fixture tree");
        std::fs::write(
            root.join(".git"),
            "gitdir: /tmp/common/.git/worktrees/fixture",
        )
        .expect("write worktree git file");
        root.to_path_buf()
    }

    #[test]
    fn host_locks_stay_identical_across_repositories_and_worktrees() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let a = worktree_fixture(&tmp.path().join("repo_a"));
        let a = a.as_path();
        let b = worktree_fixture(&tmp.path().join("repo_b"));
        let b = b.as_path();
        let lock = key("host:port:5432");

        assert_eq!(normalize_lock_key(&lock, "repo_aaaaaaaaaaaaaaaa", a), lock);
        assert_eq!(normalize_lock_key(&lock, "repo_bbbbbbbbbbbbbbbb", b), lock);
        assert_eq!(normalize_lock_key(&lock, "repo_bbbbbbbbbbbbbbbb", b), lock);
    }

    #[test]
    fn repo_locks_span_worktrees_and_stay_independent_between_repositories() {
        let repo_id = "repo_0123456789abcdef";
        let lock = key("repo:migrations");

        let primary = normalize_lock_key(&lock, repo_id, Path::new("/work/tinycorgi"));
        let worktree = normalize_lock_key(&lock, repo_id, Path::new("/work/tinycorgi-wt-b"));
        let other = normalize_lock_key(&lock, "repo_fedcba9876543210", Path::new("/work/other"));

        assert_eq!(primary, key(&format!("repo:{repo_id}:migrations")));
        assert_eq!(primary, worktree, "one repository shares repo locks");
        assert_ne!(primary, other, "distinct repositories stay independent");
    }

    #[test]
    fn worktree_locks_share_one_identity_inside_a_worktree() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let root = worktree_fixture(&tmp.path().join("wt"));
        let root = root.as_path();
        let identity = worktree_identity(root);

        let at_root = normalize_lock_key(&key("worktree:fixtures"), "repo_x", root);
        let in_subdir = normalize_lock_key(
            &key("worktree:fixtures"),
            "repo_x",
            &root.join("nested/deep"),
        );
        let other_worktree = normalize_lock_key(&key("worktree:fixtures"), "repo_x", tmp.path());

        assert_eq!(
            at_root, in_subdir,
            "subdirectories share the worktree identity"
        );
        assert_eq!(at_root, key(&format!("worktree:{identity}:fixtures")));
        assert_ne!(at_root, other_worktree);
    }

    #[test]
    fn legacy_unprefixed_names_use_worktree_scope() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let root = worktree_fixture(&tmp.path().join("wt"));
        let root = root.as_path();
        let identity = worktree_identity(root);

        let normalized = normalize_lock_key(&key("fixtures"), "repo_x", root);
        assert_eq!(normalized, key(&format!("worktree:{identity}:fixtures")));
        assert_eq!(normalized.scope(), tinycorgi_protocol::LockScope::Worktree);
    }

    #[test]
    fn normalization_is_idempotent_for_qualified_keys() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let root = worktree_fixture(&tmp.path().join("wt"));
        let root = root.as_path();
        let repo_qualified = key("repo:repo_0123456789abcdef:migrations");
        let worktree_qualified = key("worktree:wt_0123456789abcdef:fixtures");

        assert_eq!(
            normalize_lock_key(&repo_qualified, "repo_x", root),
            repo_qualified
        );
        assert_eq!(
            normalize_lock_key(&repo_qualified, "repo_0123456789abcdef", root),
            repo_qualified,
            "a reannounced key must not be re-hashed"
        );
        assert_eq!(
            normalize_lock_key(&worktree_qualified, "repo_x", root),
            worktree_qualified
        );
        assert_eq!(
            normalize_lock_key(&worktree_qualified, "repo_x", &root.join("nested")),
            worktree_qualified
        );
    }

    #[test]
    fn normalize_lock_keys_preserves_order_and_drops_duplicates() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let root = worktree_fixture(&tmp.path().join("wt"));
        let root = root.as_path();
        let locks = vec![
            key("host:port:5432"),
            key("repo:migrations"),
            key("repo:migrations"),
            key("fixtures"),
        ];

        let normalized = normalize_lock_keys(&locks, "repo_x", root);
        assert_eq!(normalized.len(), 3);
        assert_eq!(normalized[0], key("host:port:5432"));
        assert_eq!(
            normalized[1],
            key(&format!(
                "repo:repo_{:016x}:migrations",
                stable_hash("repo_x")
            ))
        );
        assert_eq!(
            normalized[2],
            key(&format!("worktree:{}:fixtures", worktree_identity(root)))
        );
    }

    #[test]
    fn qualified_identity_is_case_canonical_and_valid_for_untrusted_labels() {
        let locks = [
            key("repo:repo_0123456789ABCDEF:Migration"),
            key("repo:Migration"),
            key("worktree:wt_0123456789ABCDEF:Build"),
            key("worktree:wt_0123456789abcdef:Build"),
        ];
        assert_eq!(
            normalize_lock_keys(&locks, "repo_0123456789ABCDEF", Path::new(".")),
            [
                key("repo:repo_0123456789abcdef:Migration"),
                key("worktree:wt_0123456789abcdef:Build"),
            ]
        );
        let raw = normalize_lock_key(&key("repo:build"), "raw client label\n", Path::new("."));
        assert_eq!(
            normalize_lock_key(&raw, "raw client label\n", Path::new(".")),
            raw
        );
    }

    // APFS rejects invalid UTF-8 path components before the application can inspect them.
    #[cfg(target_os = "linux")]
    #[test]
    fn non_utf8_paths_have_distinct_worktree_and_repo_identities() {
        use std::os::unix::ffi::OsStrExt;
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let first = tmp
            .path()
            .join(std::ffi::OsStr::from_bytes(b"fixture-\xff"));
        let second = tmp
            .path()
            .join(std::ffi::OsStr::from_bytes(b"fixture-\xfe"));
        std::fs::create_dir(&first).expect("first directory");
        std::fs::create_dir(&second).expect("second directory");
        assert_ne!(worktree_identity(&first), worktree_identity(&second));
        assert_ne!(
            crate::fingerprint::resolve_repo_id(&first),
            crate::fingerprint::resolve_repo_id(&second)
        );
    }

    #[test]
    fn expanded_keys_stay_within_the_protocol_length_bound() {
        let name = "n".repeat(150);
        let normalized =
            normalize_lock_key(&key(&format!("repo:{name}")), "repo_x", Path::new("."));
        assert_eq!(normalized.as_str().len(), MAX_LOCK_KEY_BYTES);
    }
}
