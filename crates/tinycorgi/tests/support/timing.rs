use tempfile::TempDir;

pub fn timing_tempdir() -> std::io::Result<TempDir> {
    // Keep small socket and state fixtures off the WSL2 backing disk when tmpfs is available.
    #[cfg(target_os = "linux")]
    if let Ok(dir) = tempfile::tempdir_in("/dev/shm") {
        return Ok(dir);
    }
    TempDir::new()
}
