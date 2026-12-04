//! Local IPC framing and authenticated Unix domain socket / pipe helpers (`INV-01`, `THREAT_MODEL`).

use std::io;
use std::path::PathBuf;

use serde::Serialize;
use serde::de::DeserializeOwned;
use thiserror::Error;
use tinycorgi_protocol::{MAX_IPC_FRAME_BYTES, PROTOCOL_VERSION, WireEnvelope};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Errors produced by local IPC framing, endpoint setup, or peer authentication.
#[derive(Debug, Error)]
pub enum IpcError {
    /// Serialized or declared frame length exceeded [`MAX_IPC_FRAME_BYTES`] (`1 MiB`) or was `0`.
    #[error("IPC frame size {len} bytes is out of valid bounds (1..={max})")]
    FrameTooLarge {
        /// Actual or declared frame size in bytes.
        len: usize,
        /// Hard maximum frame limit in bytes.
        max: usize,
    },
    /// Peer closed the stream before sending a complete frame.
    #[error("unexpected EOF while reading IPC frame")]
    UnexpectedEof,
    /// Remote peer used an incompatible protocol version.
    #[error("unsupported IPC protocol version {actual} (expected {expected})")]
    ProtocolVersionMismatch {
        /// Version required by this binary.
        expected: u16,
        /// Version received on the wire.
        actual: u16,
    },
    /// Remote peer UID did not match our effective UID (`SO_PEERCRED` check failed).
    #[error("IPC peer UID {peer_uid} does not match expected effective UID {expected_uid}")]
    PeerUidMismatch {
        /// Effective UID of this process.
        expected_uid: u32,
        /// Kernel-reported UID of the remote peer.
        peer_uid: u32,
    },
    /// Socket directory or socket file had unsafe ownership, symlink indirection, or permissions.
    #[error("unsafe IPC path permissions or ownership at {path}: {reason}")]
    UnsafePermissions {
        /// Offending filesystem path.
        path: PathBuf,
        /// Detailed reason for rejection.
        reason: String,
    },
    /// Socket path could not be resolved cleanly.
    #[error("invalid IPC endpoint: {0}")]
    InvalidEndpoint(String),
    /// JSON serialization or deserialization failed.
    #[error("IPC JSON codec error: {0}")]
    Serialization(#[from] serde_json::Error),
    /// Underlying OS/socket I/O failure.
    #[error("IPC I/O error: {0}")]
    Io(#[from] io::Error),
}

/// Verified local identity of the connected IPC peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerIdentity {
    /// Kernel-verified effective/real UID reported for the peer socket.
    pub uid: u32,
    /// Kernel-verified GID reported for the peer socket.
    pub gid: u32,
    /// Kernel-reported peer PID when supported by the OS.
    pub pid: Option<u32>,
}

/// Serializes `payload` inside [`WireEnvelope`] and writes a 4-byte big-endian length-prefixed frame.
///
/// Rejects serialized frames larger than [`MAX_IPC_FRAME_BYTES`] before writing any bytes to the stream.
pub async fn write_frame<W, T>(writer: &mut W, payload: &T) -> Result<(), IpcError>
where
    W: AsyncWrite + Unpin + Send,
    T: Serialize + Sync,
{
    let envelope = WireEnvelope::new(payload);
    let encoded = serde_json::to_vec(&envelope)?;
    let len = encoded.len();
    if len == 0 || len > MAX_IPC_FRAME_BYTES {
        return Err(IpcError::FrameTooLarge {
            len,
            max: MAX_IPC_FRAME_BYTES,
        });
    }

    let len_u32 = u32::try_from(len).map_err(|_| IpcError::FrameTooLarge {
        len,
        max: MAX_IPC_FRAME_BYTES,
    })?;
    writer.write_all(&len_u32.to_be_bytes()).await?;
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

/// Reads a single 4-byte big-endian length-prefixed [`WireEnvelope`] frame from `reader`.
///
/// Rejects lengths equal to `0` or exceeding [`MAX_IPC_FRAME_BYTES`] **before** allocating the
/// frame buffer to prevent local `DoS` allocations.
pub async fn read_frame<R, T>(reader: &mut R) -> Result<T, IpcError>
where
    R: AsyncRead + Unpin + Send,
    T: DeserializeOwned,
{
    let mut header = [0u8; 4];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
            return Err(IpcError::UnexpectedEof);
        }
        Err(err) => return Err(IpcError::Io(err)),
    }

    let len = u32::from_be_bytes(header) as usize;
    if len == 0 || len > MAX_IPC_FRAME_BYTES {
        return Err(IpcError::FrameTooLarge {
            len,
            max: MAX_IPC_FRAME_BYTES,
        });
    }

    let mut body = vec![0u8; len];
    match reader.read_exact(&mut body).await {
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
            return Err(IpcError::UnexpectedEof);
        }
        Err(err) => return Err(IpcError::Io(err)),
    }

    let envelope: WireEnvelope<T> = serde_json::from_slice(&body)?;
    if envelope.protocol_version != PROTOCOL_VERSION {
        return Err(IpcError::ProtocolVersionMismatch {
            expected: PROTOCOL_VERSION,
            actual: envelope.protocol_version,
        });
    }
    Ok(envelope.payload)
}

/// Writes a request frame and waits for a single response frame on `stream`.
pub async fn send_and_recv<S, Req, Resp>(stream: &mut S, request: &Req) -> Result<Resp, IpcError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    Req: Serialize + Sync,
    Resp: DeserializeOwned,
{
    write_frame(stream, request).await?;
    read_frame(stream).await
}

/// Unix Domain Socket transport with a `0700` directory, `0600` socket and kernel UID enforcement.
#[cfg(unix)]
pub mod unix {
    use std::fs::{self, Permissions};
    use std::io::{self, ErrorKind};
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
    use std::path::{Path, PathBuf};

    use tokio::net::{UnixListener, UnixStream};

    use super::{IpcError, PeerIdentity};

    /// Returns the effective UID of the current process.
    #[must_use]
    pub fn current_euid() -> u32 {
        nix::unistd::Uid::effective().as_raw()
    }

    /// Resolves the default Unix socket. Respects `XDG_RUNTIME_DIR` when set, then uses
    /// Application Support on macOS or a private per-user directory in `/tmp`.
    #[must_use]
    pub fn default_socket_path() -> PathBuf {
        if let Some(runtime_dir) = std::env::var_os("XDG_RUNTIME_DIR")
            && !runtime_dir.is_empty()
        {
            return PathBuf::from(runtime_dir).join("tinycorgi").join("sock");
        }
        #[cfg(target_os = "macos")]
        if let Some(home) = std::env::var_os("HOME") {
            let socket = Path::new(&home).join("Library/Application Support/tinycorgi/run/sock");
            // Darwin sockaddr_un.sun_path holds 104 bytes including the NUL terminator.
            if socket.is_absolute() && socket.as_os_str().len() < 104 {
                return socket;
            }
        }
        PathBuf::from(format!("/tmp/tinycorgi-{}", current_euid())).join("sock")
    }

    /// Creates `dir` if missing and ensures it is a real directory owned by EUID with mode `0700`.
    pub fn prepare_socket_dir(dir: &Path) -> Result<(), IpcError> {
        fs::create_dir_all(dir)?;
        let meta = fs::symlink_metadata(dir)?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(IpcError::UnsafePermissions {
                path: dir.to_path_buf(),
                reason: "socket directory must be a real directory, not a symlink".to_string(),
            });
        }
        let expected_uid = current_euid();
        if meta.uid() != expected_uid {
            return Err(IpcError::UnsafePermissions {
                path: dir.to_path_buf(),
                reason: format!("owned by UID {} instead of EUID {expected_uid}", meta.uid()),
            });
        }
        fs::set_permissions(dir, Permissions::from_mode(0o700))?;
        let updated = fs::symlink_metadata(dir)?;
        if (updated.mode() & 0o077) != 0 {
            return Err(IpcError::UnsafePermissions {
                path: dir.to_path_buf(),
                reason: format!(
                    "directory mode {:o} allows group/world access",
                    updated.mode() & 0o777
                ),
            });
        }
        Ok(())
    }

    /// Binds a Unix domain socket at `socket_path` inside a `0700` directory with `0600` socket mode.
    ///
    /// Stale dead socket files are removed safely; an already-active daemon causes an `AddrInUse`
    /// error rather than hijacking the socket.
    pub fn bind_listener(socket_path: &Path) -> Result<UnixListener, IpcError> {
        let parent = socket_path.parent().ok_or_else(|| {
            IpcError::InvalidEndpoint(format!(
                "socket path {} has no parent directory",
                socket_path.display()
            ))
        })?;
        prepare_socket_dir(parent)?;

        match fs::symlink_metadata(socket_path) {
            Ok(meta) => {
                if !meta.file_type().is_socket() {
                    return Err(IpcError::UnsafePermissions {
                        path: socket_path.to_path_buf(),
                        reason: "existing path is not a Unix domain socket".to_string(),
                    });
                }
                if meta.uid() != current_euid() {
                    return Err(IpcError::UnsafePermissions {
                        path: socket_path.to_path_buf(),
                        reason: format!(
                            "existing socket is owned by UID {} instead of EUID {}",
                            meta.uid(),
                            current_euid()
                        ),
                    });
                }
                match std::os::unix::net::UnixStream::connect(socket_path) {
                    Ok(_) => {
                        return Err(IpcError::Io(io::Error::new(
                            ErrorKind::AddrInUse,
                            format!(
                                "active daemon already listening on {}",
                                socket_path.display()
                            ),
                        )));
                    }
                    Err(_) => {
                        fs::remove_file(socket_path)?;
                    }
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(IpcError::Io(err)),
        }

        let listener = UnixListener::bind(socket_path)?;
        fs::set_permissions(socket_path, Permissions::from_mode(0o600))?;
        let bound_meta = fs::symlink_metadata(socket_path)?;
        if (bound_meta.mode() & 0o077) != 0 {
            let _ = fs::remove_file(socket_path);
            return Err(IpcError::UnsafePermissions {
                path: socket_path.to_path_buf(),
                reason: format!(
                    "socket mode {:o} exposes group/world bits",
                    bound_meta.mode() & 0o777
                ),
            });
        }
        Ok(listener)
    }

    /// Accepts a connection and enforces `peer_uid == geteuid()` using kernel peer credentials.
    pub async fn accept_verified(
        listener: &UnixListener,
    ) -> Result<(UnixStream, PeerIdentity), IpcError> {
        let (stream, _addr) = listener.accept().await?;
        let identity = verify_stream_peer(&stream)?;
        Ok((stream, identity))
    }

    /// Connects to `socket_path` after verifying parent directory/socket ownership and permissions,
    /// then checks kernel peer UID on the connected socket.
    pub async fn connect_verified(socket_path: &Path) -> Result<UnixStream, IpcError> {
        verify_socket_path_security(socket_path)?;
        let stream = UnixStream::connect(socket_path).await?;
        let _identity = verify_stream_peer(&stream)?;
        Ok(stream)
    }

    fn verify_socket_path_security(socket_path: &Path) -> Result<(), IpcError> {
        let parent = socket_path.parent().ok_or_else(|| {
            IpcError::InvalidEndpoint(format!(
                "socket path {} has no parent directory",
                socket_path.display()
            ))
        })?;
        let expected_uid = current_euid();

        let dir_meta = fs::symlink_metadata(parent)?;
        if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
            return Err(IpcError::UnsafePermissions {
                path: parent.to_path_buf(),
                reason: "socket directory must not be a symlink".to_string(),
            });
        }
        if dir_meta.uid() != expected_uid {
            return Err(IpcError::UnsafePermissions {
                path: parent.to_path_buf(),
                reason: format!("socket directory owned by UID {}", dir_meta.uid()),
            });
        }
        if (dir_meta.mode() & 0o077) != 0 {
            return Err(IpcError::UnsafePermissions {
                path: parent.to_path_buf(),
                reason: format!(
                    "socket directory mode {:o} allows group/world access",
                    dir_meta.mode() & 0o777
                ),
            });
        }

        let sock_meta = fs::symlink_metadata(socket_path)?;
        if !sock_meta.file_type().is_socket() {
            return Err(IpcError::UnsafePermissions {
                path: socket_path.to_path_buf(),
                reason: "target path is not a Unix domain socket".to_string(),
            });
        }
        if sock_meta.uid() != expected_uid {
            return Err(IpcError::UnsafePermissions {
                path: socket_path.to_path_buf(),
                reason: format!("socket owned by UID {}", sock_meta.uid()),
            });
        }
        if (sock_meta.mode() & 0o077) != 0 {
            return Err(IpcError::UnsafePermissions {
                path: socket_path.to_path_buf(),
                reason: format!(
                    "socket mode {:o} allows group/world access",
                    sock_meta.mode() & 0o777
                ),
            });
        }
        Ok(())
    }

    fn verify_stream_peer(stream: &UnixStream) -> Result<PeerIdentity, IpcError> {
        let cred = stream.peer_cred()?;
        let expected_uid = current_euid();
        if cred.uid() != expected_uid {
            return Err(IpcError::PeerUidMismatch {
                expected_uid,
                peer_uid: cred.uid(),
            });
        }
        Ok(PeerIdentity {
            uid: cred.uid(),
            gid: cred.gid(),
            pid: cred.pid().and_then(|raw| u32::try_from(raw).ok()),
        })
    }
}

/// Cross-platform local IPC duplex stream (`UnixStream` on Unix, Named Pipe on Windows).
#[derive(Debug)]
pub enum LocalIpcStream {
    /// Unix domain socket stream.
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
    /// Windows Named Pipe client handle.
    #[cfg(windows)]
    NamedPipeClient(tokio::net::windows::named_pipe::NamedPipeClient),
    /// Windows Named Pipe server handle.
    #[cfg(windows)]
    NamedPipeServer(tokio::net::windows::named_pipe::NamedPipeServer),
}

impl AsyncRead for LocalIpcStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match &mut *self {
            #[cfg(unix)]
            Self::Unix(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            #[cfg(windows)]
            Self::NamedPipeClient(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            #[cfg(windows)]
            Self::NamedPipeServer(s) => std::pin::Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for LocalIpcStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        match &mut *self {
            #[cfg(unix)]
            Self::Unix(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            #[cfg(windows)]
            Self::NamedPipeClient(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            #[cfg(windows)]
            Self::NamedPipeServer(s) => std::pin::Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match &mut *self {
            #[cfg(unix)]
            Self::Unix(s) => std::pin::Pin::new(s).poll_flush(cx),
            #[cfg(windows)]
            Self::NamedPipeClient(s) => std::pin::Pin::new(s).poll_flush(cx),
            #[cfg(windows)]
            Self::NamedPipeServer(s) => std::pin::Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match &mut *self {
            #[cfg(unix)]
            Self::Unix(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            #[cfg(windows)]
            Self::NamedPipeClient(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            #[cfg(windows)]
            Self::NamedPipeServer(s) => std::pin::Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// Connects to the local control plane endpoint and verifies peer ownership.
pub async fn connect_local_verified(
    endpoint: &std::path::Path,
) -> Result<LocalIpcStream, IpcError> {
    #[cfg(unix)]
    {
        Ok(LocalIpcStream::Unix(
            unix::connect_verified(endpoint).await?,
        ))
    }
    #[cfg(windows)]
    {
        Ok(LocalIpcStream::NamedPipeClient(
            windows_pipe::connect_verified(endpoint).await?,
        ))
    }
}

/// Windows Named Pipe transport (`\\.\pipe\tinycorgi-<SID>`) with SID DACL,
/// `PIPE_REJECT_REMOTE_CLIENTS`, `FILE_FLAG_FIRST_PIPE_INSTANCE`, and peer owner checks.
#[cfg(windows)]
pub mod windows_pipe {
    use std::ffi::OsStr;
    use std::mem::size_of;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    use tokio::net::windows::named_pipe::{
        ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions,
    };
    use windows_sys::Win32::Foundation::{ERROR_PIPE_BUSY, HANDLE, LocalFree};
    use windows_sys::Win32::Security::Authorization::{
        ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        GetSecurityInfo, SDDL_REVISION_1, SE_KERNEL_OBJECT,
    };
    use windows_sys::Win32::Security::{
        CreateWellKnownSid, EqualSid, GetTokenInformation, OWNER_SECURITY_INFORMATION,
        PSECURITY_DESCRIPTOR, PSID, SECURITY_ATTRIBUTES, TOKEN_QUERY, TOKEN_USER, TokenUser,
        WinLocalSystemSid,
    };
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    use crate::ipc::IpcError;

    /// Win32 Named Pipe namespace prefix (`\\.\pipe\`).
    const PIPE_NAMESPACE_PREFIX: &str = r"\\.\pipe\";
    /// FNV-1a 64-bit offset basis used to map socket-like paths into the pipe namespace.
    const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    /// FNV-1a 64-bit prime.
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    /// Delay between `ERROR_PIPE_BUSY` retries; the retry loop stays cancellable because every
    /// wait resolves through `tokio::time::sleep` instead of blocking a runtime worker.
    const PIPE_BUSY_RETRY_INTERVAL: Duration = Duration::from_millis(10);
    /// Maximum time to keep retrying a busy pipe before reporting the endpoint as unavailable.
    const PIPE_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

    /// Named Pipe listener managing rotated server instances with explicit SID DACL.
    pub struct PipeListener {
        pipe_name: String,
        next_server: NamedPipeServer,
    }

    impl PipeListener {
        /// Returns the canonical Win32 pipe path backing this listener.
        #[must_use]
        pub fn pipe_name(&self) -> &str {
            &self.pipe_name
        }
    }

    /// Resolves the default user-scoped Named Pipe endpoint (`\\.\pipe\tinycorgi-<SID>`).
    #[must_use]
    pub fn default_pipe_path() -> PathBuf {
        let sid = current_user_sid_string().unwrap_or_else(|_| "unknown".to_string());
        PathBuf::from(format!(r"\\.\pipe\tinycorgi-{sid}"))
    }

    /// Normalizes a user/test endpoint path into a valid `\\.\pipe\...` kernel pipe name.
    ///
    /// Already-namespaced endpoints are kept verbatim (case-insensitively); anything else, including
    /// non-ASCII repository and temp paths, is hashed byte-wise so the UTF-16 pipe name stays valid.
    #[must_use]
    pub fn normalize_pipe_path(endpoint: &Path) -> String {
        let raw = endpoint.to_string_lossy();
        let trimmed = raw.trim();
        // `get(..)` compares a fixed byte prefix without slicing through a multi-byte UTF-8 boundary.
        if trimmed
            .get(..PIPE_NAMESPACE_PREFIX.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(PIPE_NAMESPACE_PREFIX))
        {
            return trimmed.to_string();
        }
        // Deterministically map filesystem-like socket paths (e.g. test TempDir paths) into pipe namespace.
        let mut hash: u64 = FNV_OFFSET_BASIS;
        for byte in trimmed.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        format!(r"\\.\pipe\tinycorgi-{hash:016x}")
    }

    /// Binds a fresh Named Pipe listener locked to `CurrentUser` and `SYSTEM`, rejecting remote clients.
    pub fn bind_listener(endpoint: &Path) -> Result<PipeListener, IpcError> {
        let pipe_name = normalize_pipe_path(endpoint);
        let server = create_pipe_instance(&pipe_name, true)?;
        Ok(PipeListener {
            pipe_name,
            next_server: server,
        })
    }

    /// Accepts one local client connection and immediately pre-creates the next secured pipe instance.
    pub async fn accept_verified(listener: &mut PipeListener) -> Result<NamedPipeServer, IpcError> {
        listener.next_server.connect().await?;
        let next = create_pipe_instance(&listener.pipe_name, false)?;
        Ok(std::mem::replace(&mut listener.next_server, next))
    }

    /// Opens a client connection to `endpoint` and verifies the pipe object owner SID matches self or `SYSTEM`.
    ///
    /// `ERROR_PIPE_BUSY` (every server instance already has a client) is retried with non-blocking
    /// `tokio` sleeps up to [`PIPE_CONNECT_TIMEOUT`], so callers may cancel the future at any await point.
    pub async fn connect_verified(endpoint: &Path) -> Result<NamedPipeClient, IpcError> {
        let pipe_name = normalize_pipe_path(endpoint);
        let busy_code = i32::try_from(ERROR_PIPE_BUSY).unwrap_or(231);
        let deadline = tokio::time::Instant::now() + PIPE_CONNECT_TIMEOUT;

        let client = loop {
            match ClientOptions::new().open(&pipe_name) {
                Ok(client) => break client,
                Err(err) if err.raw_os_error() == Some(busy_code) => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(IpcError::Io(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            format!(
                                "Named Pipe {pipe_name} stayed busy for {}s",
                                PIPE_CONNECT_TIMEOUT.as_secs()
                            ),
                        )));
                    }
                    tokio::time::sleep(PIPE_BUSY_RETRY_INTERVAL).await;
                }
                Err(err) => return Err(err.into()),
            }
        };

        verify_handle_owner_sid(client.as_raw_handle().cast(), endpoint)?;
        Ok(client)
    }

    fn create_pipe_instance(
        pipe_name: &str,
        first_instance: bool,
    ) -> Result<NamedPipeServer, IpcError> {
        let user_sid = current_user_sid_string()?;
        let sd = build_owner_and_system_sd(&user_sid)?;
        let mut attrs = SECURITY_ATTRIBUTES {
            nLength: u32::try_from(size_of::<SECURITY_ATTRIBUTES>()).unwrap_or(0),
            lpSecurityDescriptor: sd.as_ptr(),
            bInheritHandle: 0,
        };

        let mut opts = ServerOptions::new();
        opts.first_pipe_instance(first_instance)
            .access_inbound(true)
            .access_outbound(true)
            .reject_remote_clients(true);

        // SAFETY: `attrs.lpSecurityDescriptor` stays valid and immutable for the synchronous call.
        let server =
            unsafe { opts.create_with_security_attributes_raw(pipe_name, (&raw mut attrs).cast()) };
        server.map_err(|err| {
            if err.kind() == std::io::ErrorKind::PermissionDenied {
                IpcError::UnsafePermissions {
                    path: PathBuf::from(pipe_name),
                    reason: format!("Named Pipe access denied (existing non-owned pipe?): {err}"),
                }
            } else {
                err.into()
            }
        })
    }

    struct LocalFreeGuard(*mut core::ffi::c_void);

    impl LocalFreeGuard {
        const fn as_ptr(&self) -> *mut core::ffi::c_void {
            self.0
        }
    }

    impl Drop for LocalFreeGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: pointer was allocated by Win32 LocalAlloc-backed APIs.
                unsafe {
                    let _ = LocalFree(self.0);
                }
            }
        }
    }

    /// Returns the string SID (`S-1-5-21-...`) of the current process's user token.
    pub fn current_user_sid_string() -> Result<String, IpcError> {
        let (_buf, user_sid) = query_current_user_sid_bytes()?;
        let mut wide_ptr: *mut u16 = std::ptr::null_mut();
        // SAFETY: `user_sid` points inside `_buf` for valid TOKEN_USER SID; `ConvertSidToStringSidW` allocates with `LocalFree`.
        if unsafe { ConvertSidToStringSidW(user_sid, &raw mut wide_ptr) } == 0 || wide_ptr.is_null()
        {
            return Err(std::io::Error::last_os_error().into());
        }
        let _guard = LocalFreeGuard(wide_ptr.cast());
        let mut len = 0usize;
        // SAFETY: NUL-terminated UTF-16 string returned by Win32.
        unsafe {
            while *wide_ptr.add(len) != 0 {
                len += 1;
            }
            let slice = std::slice::from_raw_parts(wide_ptr, len);
            Ok(String::from_utf16_lossy(slice))
        }
    }

    fn verify_handle_owner_sid(handle: HANDLE, endpoint: &Path) -> Result<(), IpcError> {
        let mut owner_sid: PSID = std::ptr::null_mut();
        let mut sec_desc: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
        // SAFETY: `handle` is an open Named Pipe client handle; `sec_desc` is freed via RAII guard below.
        let win_err = unsafe {
            GetSecurityInfo(
                handle,
                SE_KERNEL_OBJECT,
                OWNER_SECURITY_INFORMATION,
                &raw mut owner_sid,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &raw mut sec_desc,
            )
        };
        let _sd_guard = LocalFreeGuard(sec_desc);
        if win_err != 0 || owner_sid.is_null() {
            return Err(IpcError::UnsafePermissions {
                path: endpoint.to_path_buf(),
                reason: format!("GetSecurityInfo failed verifying pipe owner (err={win_err})"),
            });
        }

        let (_user_buf, self_sid) = query_current_user_sid_bytes()?;
        let mut sys_sid_buf = [0u8; 64];
        let mut sys_sid_len = u32::try_from(sys_sid_buf.len()).unwrap_or(64);
        // SAFETY: populates LocalSystem SID in caller buffer.
        let has_sys_sid = unsafe {
            CreateWellKnownSid(
                WinLocalSystemSid,
                std::ptr::null_mut(),
                sys_sid_buf.as_mut_ptr().cast(),
                &raw mut sys_sid_len,
            )
        } != 0;

        // SAFETY: `owner_sid`, `self_sid`, and `sys_sid_buf` are valid Win32 SIDs.
        let owner_matches_self = unsafe { EqualSid(owner_sid, self_sid) } != 0;
        let owner_matches_sys =
            has_sys_sid && unsafe { EqualSid(owner_sid, sys_sid_buf.as_mut_ptr().cast()) } != 0;

        if !owner_matches_self && !owner_matches_sys {
            return Err(IpcError::UnsafePermissions {
                path: endpoint.to_path_buf(),
                reason: "Named Pipe owner SID does not match current user or SYSTEM".to_string(),
            });
        }
        Ok(())
    }

    fn query_current_user_sid_bytes() -> Result<(Vec<usize>, PSID), IpcError> {
        let mut raw_token: HANDLE = std::ptr::null_mut();
        // SAFETY: queries token of current process cleanly.
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &raw mut raw_token) } == 0
            || raw_token.is_null()
        {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: newly opened kernel token handle owned here.
        let token = unsafe { OwnedHandle::from_raw_handle(raw_token.cast()) };

        let mut needed: u32 = 0;
        // SAFETY: initial size probe returns `ERROR_INSUFFICIENT_BUFFER` with required byte count.
        unsafe {
            let _ = GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenUser,
                std::ptr::null_mut(),
                0,
                &raw mut needed,
            );
        }
        let min_bytes = usize::try_from(needed)
            .unwrap_or(128)
            .max(size_of::<TOKEN_USER>());
        let words = min_bytes.div_ceil(size_of::<usize>());
        let mut buf = vec![0usize; words];
        let buf_len = u32::try_from(words * size_of::<usize>()).unwrap_or(128);
        // SAFETY: `buf` is at least `needed` bytes, `usize`-aligned for `TOKEN_USER`, and writable.
        if unsafe {
            GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenUser,
                buf.as_mut_ptr().cast(),
                buf_len,
                &raw mut needed,
            )
        } == 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: `buf` is `usize`-aligned and begins with valid initialized `TOKEN_USER`.
        let token_user = unsafe { &*(buf.as_ptr().cast::<TOKEN_USER>()) };
        let sid = token_user.User.Sid;
        Ok((buf, sid))
    }

    fn build_owner_and_system_sd(user_sid: &str) -> Result<LocalFreeGuard, IpcError> {
        // Elevated tokens can default to the Administrators group as object owner.
        let sddl = format!("O:{user_sid}D:(A;;GA;;;{user_sid})(A;;GA;;;SY)");
        let wide_sddl = encode_wide(&sddl);
        let mut sd: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
        // SAFETY: `wide_sddl` is NUL-terminated SDDL string; allocates SD cleaned via `LocalFreeGuard`.
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                wide_sddl.as_ptr(),
                SDDL_REVISION_1,
                &raw mut sd,
                std::ptr::null_mut(),
            )
        } == 0
            || sd.is_null()
        {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(LocalFreeGuard(sd))
    }

    fn encode_wide<S: AsRef<OsStr>>(s: S) -> Vec<u16> {
        s.as_ref().encode_wide().chain(std::iter::once(0)).collect()
    }
}

#[cfg(test)]
mod tests {
    use tinycorgi_protocol::{ClientMsg, MAX_IPC_FRAME_BYTES};
    use tokio::io::AsyncWriteExt;

    use super::{IpcError, read_frame, write_frame};

    #[tokio::test]
    async fn framing_rejects_zero_and_oversized_frames_before_allocating() {
        let (mut writer, mut reader) = tokio::io::duplex(64);
        writer
            .write_all(&0u32.to_be_bytes())
            .await
            .expect("duplex write should succeed");
        let err = read_frame::<_, ClientMsg>(&mut reader)
            .await
            .expect_err("zero-length frame must fail");
        assert!(matches!(err, IpcError::FrameTooLarge { len: 0, .. }));

        let (mut writer2, mut reader2) = tokio::io::duplex(64);
        let too_big = u32::try_from(MAX_IPC_FRAME_BYTES + 1).expect("fits in u32");
        writer2
            .write_all(&too_big.to_be_bytes())
            .await
            .expect("duplex write should succeed");
        let err2 = read_frame::<_, ClientMsg>(&mut reader2)
            .await
            .expect_err("oversized header must fail immediately");
        assert!(matches!(
            err2,
            IpcError::FrameTooLarge { len, .. } if len == MAX_IPC_FRAME_BYTES + 1
        ));

        let (mut writer3, _reader3) = tokio::io::duplex(64);
        let giant_payload = ClientMsg::QueryStatus {
            session_filter: Some("x".repeat(MAX_IPC_FRAME_BYTES + 32)),
        };
        let write_err = write_frame(&mut writer3, &giant_payload)
            .await
            .expect_err("writer must also reject oversized payload");
        assert!(matches!(write_err, IpcError::FrameTooLarge { .. }));
    }
}
