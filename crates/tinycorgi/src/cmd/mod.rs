//! CLI subcommand implementations.

pub mod agent;
pub mod cancel;
pub mod daemon;
pub mod doctor;
#[cfg(any(unix, windows))]
pub mod exec_detached;
pub mod explain;
pub mod hook;
pub mod init;
pub mod logs;
#[cfg(any(unix, windows))]
pub mod mcp;
pub mod preset;
pub mod run;
#[cfg(any(unix, windows))]
pub mod shim;
pub mod stats;
pub mod status;
#[cfg(any(unix, windows))]
pub mod submit;
pub mod top;
#[cfg(any(unix, windows))]
pub mod wait;
