//! CLI subcommand implementations.

pub mod cancel;
pub mod daemon;
pub mod doctor;
pub mod explain;
pub mod preset;
pub mod run;
#[cfg(any(unix, windows))]
pub mod shim;
