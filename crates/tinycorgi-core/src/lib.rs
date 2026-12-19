//! Core scheduling, estimation, runner shaping, diagnostics, and platform containment.

pub mod adapters;
pub mod agents;
pub mod config_loader;
pub mod diagnostics;
pub mod estimator;
pub mod fingerprint;
pub mod ipc;
pub mod locks;
pub mod platform;
pub mod scheduler;
pub mod scheduler_trace;
pub mod session;
pub mod shadow_trace;
pub mod store;

/// Returns the core crate version string.
#[must_use]
pub const fn core_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}
