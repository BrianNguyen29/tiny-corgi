//! Shared socket path and host policy (`config.toml`) resolution helpers.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::Context;
use tinycorgi_protocol::HostConfig;

/// Resolves the active local IPC socket path from `--socket`, `$TINYCORGI_SOCKET`, or platform default.
#[must_use]
pub fn resolve_socket_path(explicit: Option<&Path>) -> PathBuf {
    let raw = if let Some(path) = explicit {
        path.to_path_buf()
    } else if let Some(env_path) = std::env::var_os("TINYCORGI_SOCKET")
        && !env_path.is_empty()
    {
        PathBuf::from(env_path)
    } else {
        default_socket_path()
    };

    #[cfg(windows)]
    {
        PathBuf::from(tinycorgi_core::ipc::windows_pipe::normalize_pipe_path(&raw))
    }
    #[cfg(not(windows))]
    {
        raw
    }
}

#[cfg(unix)]
fn default_socket_path() -> PathBuf {
    tinycorgi_core::ipc::unix::default_socket_path()
}

#[cfg(windows)]
fn default_socket_path() -> PathBuf {
    tinycorgi_core::ipc::windows_pipe::default_pipe_path()
}

#[cfg(not(any(unix, windows)))]
fn default_socket_path() -> PathBuf {
    std::env::temp_dir().join("tinycorgi").join("sock")
}

/// Resolves the host configuration file (`--config`, `$XDG_CONFIG_HOME/tinycorgi/config.toml`,
/// or `$HOME/.config/tinycorgi/config.toml`) and falls back to validated defaults if absent.
pub fn load_host_config(explicit: Option<&Path>) -> anyhow::Result<HostConfig> {
    if let Some(path) = explicit {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file {}", path.display()))?;
        return HostConfig::from_toml_str(&raw)
            .with_context(|| format!("invalid config file {}", path.display()));
    }

    if let Some(default_path) = default_config_path()
        && default_path.exists()
    {
        let raw = fs::read_to_string(&default_path)
            .with_context(|| format!("failed to read config file {}", default_path.display()))?;
        return HostConfig::from_toml_str(&raw)
            .with_context(|| format!("invalid config file {}", default_path.display()));
    }

    let cfg = HostConfig::default();
    cfg.validate().context("default HostConfig invalid")?;
    Ok(cfg)
}

fn default_config_path() -> Option<PathBuf> {
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME")
        && !xdg.is_empty()
    {
        return Some(PathBuf::from(xdg).join("tinycorgi").join("config.toml"));
    }
    std::env::var_os("HOME")
        .filter(|h| !h.is_empty())
        .map(|home| {
            PathBuf::from(home)
                .join(".config")
                .join("tinycorgi")
                .join("config.toml")
        })
}
