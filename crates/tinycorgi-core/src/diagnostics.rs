//! Bounded log evidence for daemon diagnostics.

use std::sync::LazyLock;

use regex::{Regex, RegexSet};
use tinycorgi_protocol::{Evidence, OutcomeClass};

/// Upper bound for the client log tail and for untrusted IPC log input.
pub const MAX_LOG_TAIL_BYTES: usize = 64 * 1024;
const MAX_EXCERPT_CHARS: usize = 240;

#[derive(Debug, Clone, Copy)]
enum LogPattern {
    PortOrLock,
    WorkerCrash,
    RuntimeOom,
    XdistWorkerDisconnect,
}

impl LogPattern {
    const ALL: [Self; 4] = [
        Self::PortOrLock,
        Self::WorkerCrash,
        Self::RuntimeOom,
        Self::XdistWorkerDisconnect,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::PortOrLock => "PortOrLockConflict",
            Self::WorkerCrash => "WorkerCrash",
            Self::RuntimeOom => "RuntimeOom",
            Self::XdistWorkerDisconnect => "XdistWorkerDisconnect",
        }
    }
}

static LOG_PATTERNS: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new([
        r"(?i)\bEADDRINUSE\b|address already in use|port is already allocated|only one usage of each socket address|\bdatabase is locked\b",
        r"(?i)maximum crashed workers reached|^worker 'gw[0-9]+' crashed while running '",
        r"(?i)allocation failed - javascript heap out of memory|fatal error: runtime: out of memory|memory allocation of [0-9]+ bytes failed",
        r"^\[gw[0-9]+\] node down: Not properly terminated\s*$",
    ])
    .expect("static diagnostic patterns")
});

static SECRETS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r#"(?i)\bbearer[ \t]+[^\s,;"']+|\b(?:sk-[a-z0-9_-]{8,}|(?:gh[pousr]_|github_pat_)[a-z0-9_]{8,}|(?:AKIA|ASIA)[A-Z0-9]{16})\b|"#,
        r"\b[a-z][a-z0-9+.-]*://[^/\s@]+:[^/\s@]+@|",
        r#"\b(?:password|passwd|api[_-]?key|access[_-]?token|token|secret)\s*[=:]\s*(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s,;&]+)"#,
    ))
    .expect("static secret patterns")
});

/// Redacts credentials matched by the supported token, header, URL and key/value patterns.
#[must_use]
pub fn redact_secrets(text: &str) -> String {
    SECRETS.replace_all(text, "[REDACTED]").into_owned()
}

/// Returns a bounded line-based summary of recognized diagnostic patterns.
/// The input may be a truncated tail, in which case the first partial line is discarded.
#[must_use]
pub fn log_evidence(tail: &str) -> (Option<OutcomeClass>, Vec<Evidence>) {
    let tail = if tail.len() > MAX_LOG_TAIL_BYTES {
        let start = tail.ceil_char_boundary(tail.len() - MAX_LOG_TAIL_BYTES);
        tail[start..].split_once('\n').map_or("", |(_, full)| full)
    } else {
        tail
    };
    let mut hits = [None; LogPattern::ALL.len()];
    for line in tail.lines().rev() {
        for index in LOG_PATTERNS.matches(line) {
            hits[index].get_or_insert(line);
        }
        if hits.iter().all(Option::is_some) {
            break;
        }
    }
    let classification = if hits[0].is_some() {
        Some(OutcomeClass::PortOrLockConflict)
    } else if hits[1].is_some() {
        Some(OutcomeClass::RunnerWorkerCrashHang)
    } else {
        None
    };
    let evidence = hits
        .into_iter()
        .zip(LogPattern::ALL)
        .filter_map(|(line, pattern)| {
            line.map(|line| Evidence::MatchedLogPattern {
                pattern: pattern.name().into(),
                excerpt: redact_secrets(line)
                    .chars()
                    .filter(|character| !character.is_control())
                    .take(MAX_EXCERPT_CHARS)
                    .collect(),
            })
        })
        .collect();
    (classification, evidence)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xdist_disconnect_is_evidence_without_implying_a_crash_loop_or_hang() {
        let (outcome, evidence) = log_evidence("[gw0] node down: Not properly terminated");
        assert_eq!(outcome, None);
        assert!(
            matches!(&evidence[..], [Evidence::MatchedLogPattern { pattern, .. }] if pattern == "XdistWorkerDisconnect")
        );
        assert_eq!(log_evidence("Not properly terminated"), (None, Vec::new()));
    }

    #[test]
    fn log_scanner_detects_xdist_worker_exhaustion_and_eaddrinuse() {
        let (worker, _) = log_evidence("[xdist] maximum crashed workers reached");
        assert_eq!(worker, Some(OutcomeClass::RunnerWorkerCrashHang));
        let (conflict, evidence) = log_evidence("bind failed: EADDRINUSE\nother output");
        assert_eq!(conflict, Some(OutcomeClass::PortOrLockConflict));
        assert!(
            matches!(&evidence[..], [Evidence::MatchedLogPattern { excerpt, .. }] if excerpt == "bind failed: EADDRINUSE")
        );
    }

    #[test]
    fn log_redactor_masks_tokens_and_db_urls_before_persist() {
        let line = "EADDRINUSE postgres://dbuser:db-password@localhost:5432/db Authorization: Bearer secret-token api_key='demo value' ghp_exampletoken123 sk-exampletoken123";
        let (_, evidence) = log_evidence(line);
        let rendered = serde_json::to_string(&evidence).expect("serialize evidence");
        for secret in [
            "dbuser",
            "db-password",
            "secret-token",
            "demo value",
            "exampletoken123",
        ] {
            assert!(!rendered.contains(secret));
        }
        assert!(rendered.contains("EADDRINUSE"));
        assert!(rendered.contains("[REDACTED]"));
    }

    #[test]
    fn log_evidence_discards_an_overlong_first_line() {
        let oversized = format!(
            "EADDRINUSE {}\nordinary failure",
            "x".repeat(MAX_LOG_TAIL_BYTES)
        );
        assert_eq!(log_evidence(&oversized), (None, Vec::new()));
    }
}
