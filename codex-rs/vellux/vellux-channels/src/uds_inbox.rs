use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use vellux_core::CrossSessionInboundPolicy;
use vellux_core::PeerInboxScope;
use vellux_core::VELLUX_SEMVER;
use vellux_core::atomic_write_bytes;
use vellux_core::sha256_hex;

/// Wire-compatible authentication frame type used by Claude Code UDS peers.
pub const UDS_AUTH_FRAME_TYPE: &str = "auth";
/// Maximum serialized NDJSON line length accepted over local UDS (1 MiB).
pub const MAX_UDS_MESSAGE_BYTES: usize = 1_048_576;
/// Maximum time allowed for a client to send its first complete NDJSON line.
pub const FIRST_LINE_DEADLINE: Duration = Duration::from_secs(5);
/// Per-sender token bucket burst capacity.
pub const DEFAULT_BUCKET_CAPACITY: f64 = 30.0;
/// Per-sender token bucket refill rate (messages/sec).
pub const DEFAULT_REFILL_PER_SEC: f64 = 0.5;
/// Duplicate body suppression window per sender.
pub const DEFAULT_DEDUP_WINDOW: Duration = Duration::from_secs(30);
/// Maximum times a message may traverse the same session.
pub const MAX_SELF_HOPS: usize = 10;
/// Maximum total relay hop-chain length.
pub const MAX_HOP_CHAIN_LEN: usize = 28;
/// Maximum number of tracked senders in admission state.
pub const MAX_TRACKED_SENDERS: usize = 256;

#[derive(Debug, Error)]
pub enum UdsInboxError {
    #[error("local cross-session UDS inbox is disabled by configuration")]
    Disabled,
    #[error("refusing non-local or invalid socket path: {0}")]
    InvalidSocketPath(String),
    #[error("refusing symlink socket path: {0}")]
    SymlinkRejected(String),
    #[error("socket directory ownership or permission verification failed: {0}")]
    UnsafeDirectory(String),
    #[error("message too large for cross-session delivery ({size} bytes > {limit} bytes limit)")]
    MessageTooLarge { size: usize, limit: usize },
    #[error("peer `{query}` not found among live local sessions; call ListAgents to refresh")]
    PeerNotFound { query: String },
    #[error("ambiguous peer name `{query}` matches multiple live sessions:\n{candidates}\nSpecify the exact `name [ref]` token.")]
    AmbiguousPeer { query: String, candidates: String },
    #[error("cannot send a cross-session message to this own session")]
    SelfTarget,
    #[error("connected peer identity check failed: {0}")]
    PeerIdentityMismatch(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("local UDS transport is unsupported on this platform: {0}")]
    UnsupportedPlatform(String),
    #[error("cross-session send cancelled before frame was written")]
    CancelledBeforeWrite,
}

/// Wire-compatible session metadata record stored in `<sessions_dir>/<pid>.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PeerSessionRecord {
    pub pid: u32,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    pub started_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proc_start: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default = "default_peer_protocol")]
    pub peer_protocol: u32,
    #[serde(default)]
    pub peer_features: Vec<String>,
    #[serde(default = "default_kind")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid_domain: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub messaging_socket_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name_since: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_for: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_updated_at: Option<i64>,
}

fn default_peer_protocol() -> u32 {
    1
}

fn default_kind() -> String {
    "interactive".to_string()
}

/// Owner-only `.key` auth file stored at `<sessions_dir>/<pid>.<sha256(socket)>.key`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerAuthKeyFile {
    pub peer_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proc_start: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid_domain: Option<String>,
}

/// A verified, live peer discovered in `<sessions_dir>`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiscoveredPeer {
    pub pid: u32,
    pub session_id: String,
    pub name: String,
    pub short_ref: String,
    pub token: String,
    pub socket_path: String,
    pub address: String,
    pub cwd: Option<String>,
    pub status: String,
    pub entrypoint: String,
    pub version: Option<String>,
}

/// Event pushed from the UDS inbox server to the live Vellux session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundPeerEvent {
    /// Accepted cross-session user message wrapped in `<cross-session-message ...>`.
    PeerMessage {
        msg_id: String,
        target_session_id: String,
        from: String,
        from_name: Option<String>,
        verified_peer_pid: Option<u32>,
        wrapped_content: String,
    },
    /// Delivery status receipt for a message previously sent by this session.
    DeliveryReceipt {
        orig_msg_id: Option<String>,
        status: String,
        reason: Option<String>,
        from: Option<String>,
    },
    /// Local notification that an inbound message was blocked by `hold` or `auto` mode mismatch.
    InboundBlocked {
        msg_id: String,
        from: String,
        from_name: Option<String>,
        status: String,
        reason: String,
    },
    /// Remote peer requested a session rename via control frame.
    RenameRequested { name: String },
}

/// Parsed attributes of a `<cross-session-message ...>` envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrossSessionEnvelope {
    pub from: Option<String>,
    pub from_name: Option<String>,
    pub from_mode: Option<String>,
    pub hop_chain: Vec<String>,
    pub body: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuthFrame {
    #[serde(rename = "type")]
    frame_type: String,
    token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserMessagePayload {
    role: String,
    content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OutboundUserFrame {
    #[serde(rename = "type")]
    frame_type: String,
    msg_id: String,
    message: UserMessagePayload,
    priority: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    local_chain: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OutboundControlFrame {
    #[serde(rename = "type")]
    frame_type: String,
    action: String,
    msg_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    orig_msg_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    drop_reason: Option<String>,
}

/// Deterministic 6-hex-char `[ref]` pin derived from canonical socket path.
#[must_use]
pub fn short_ref_for_socket(socket_path: &str) -> String {
    let canonical = canonicalize_socket_key_path(socket_path);
    sha256_hex(canonical.as_bytes())[..6].to_string()
}

/// Full 24-hex-char hop token derived from peer address (`uds:<socket>`).
#[must_use]
pub fn hop_token_for_address(address: &str) -> String {
    sha256_hex(address.as_bytes())[..24].to_string()
}

/// Lexically normalized socket path matching Claude Code's `path.normalize` input
/// hashed into `<pid>.<sha256>.key` (deliberately does NOT resolve macOS `/tmp -> /private/tmp`).
#[must_use]
pub fn canonicalize_socket_key_path(socket_path: &str) -> String {
    let trimmed = socket_path.trim();
    if let Some(rest) = trimmed
        .strip_prefix(r"\\.\pipe\")
        .or_else(|| trimmed.strip_prefix(r"\\?\pipe\"))
    {
        return format!(r"\\.\pipe\{}", rest.to_ascii_lowercase());
    }
    let mut normalized = PathBuf::new();
    for component in Path::new(trimmed).components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized.to_string_lossy().to_string()
}

/// Key filename matching Claude Code's `<pid>.<sha256(canonical_socket)>.key`.
#[must_use]
pub fn peer_key_filename(pid: u32, socket_path: &str) -> String {
    let digest = sha256_hex(canonicalize_socket_key_path(socket_path).as_bytes());
    format!("{pid}.{digest}.key")
}

/// Formats `uds:<socket_path>`.
#[must_use]
pub fn format_uds_address(socket_path: &str) -> String {
    format!("uds:{socket_path}")
}

/// Resolves the sessions registry directory based on scope.
#[must_use]
pub fn resolve_sessions_dir(scope: PeerInboxScope, codex_home: &Path) -> Option<PathBuf> {
    match scope {
        PeerInboxScope::Off => None,
        PeerInboxScope::VelluxOnly => Some(codex_home.join("vellux-sessions")),
        PeerInboxScope::ClaudeCompatible => {
            if let Ok(explicit) = std::env::var("CLAUDE_CONFIG_DIR")
                && !explicit.trim().is_empty()
            {
                return Some(PathBuf::from(explicit.trim()).join("sessions"));
            }
            dirs::home_dir()
                .map(|home| home.join(".claude").join("sessions"))
                .or_else(|| Some(codex_home.join("vellux-sessions")))
        }
    }
}

/// Resolves the default local socket path for the current process.
#[must_use]
pub fn default_socket_path(scope: PeerInboxScope, explicit: Option<&str>, pid: u32) -> PathBuf {
    if let Some(path) = explicit
        && !path.trim().is_empty()
    {
        return PathBuf::from(path.trim());
    }
    #[cfg(unix)]
    {
        let uid = current_uid();
        if scope == PeerInboxScope::ClaudeCompatible {
            let cc_dir = PathBuf::from("/tmp/cc-socks");
            if ensure_safe_socket_dir(&cc_dir, true).is_ok() {
                return cc_dir.join(format!("{pid}.sock"));
            }
        }
        let fallback_dir = PathBuf::from(format!("/tmp/vellux-socks-{uid}"));
        let _ = ensure_safe_socket_dir(&fallback_dir, true);
        fallback_dir.join(format!("{pid}.sock"))
    }
    #[cfg(windows)]
    {
        if scope == PeerInboxScope::ClaudeCompatible {
            PathBuf::from(format!(
                r"\\.\pipe\LOCAL\cc-msg-{}",
                generate_hex_token_32()
            ))
        } else {
            PathBuf::from(format!(
                r"\\.\pipe\LOCAL\vellux-peer-{pid}-{}",
                &generate_hex_token_32()[..8]
            ))
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = scope;
        PathBuf::from(format!(r"\\.\pipe\vellux-peer-{pid}"))
    }
}

/// Validates that a socket path is strictly local (no UNC remote hosts, no NUL bytes).
pub fn validate_local_socket_path(socket_path: &str) -> Result<(), UdsInboxError> {
    if socket_path.is_empty() || socket_path.contains('\0') {
        return Err(UdsInboxError::InvalidSocketPath(socket_path.to_string()));
    }
    if socket_path.starts_with(r"\\")
        && !socket_path.starts_with(r"\\.\pipe\")
        && !socket_path.starts_with(r"\\?\pipe\")
    {
        return Err(UdsInboxError::InvalidSocketPath(socket_path.to_string()));
    }
    #[cfg(unix)]
    {
        if !socket_path.starts_with('/') {
            return Err(UdsInboxError::InvalidSocketPath(socket_path.to_string()));
        }
    }
    Ok(())
}

/// Scrubs XML attribute values to avoid breaking `<cross-session-message>` attributes.
fn scrub_attr(value: &str) -> String {
    value
        .chars()
        .filter(|ch| !ch.is_control() && !matches!(ch, '"' | '<' | '>'))
        .take(160)
        .collect::<String>()
        .trim()
        .to_string()
}

/// Escapes nested closing tags inside the body so sender-controlled text cannot escape framing.
fn escape_envelope_body(body: &str) -> String {
    body.replace("</cross-session-message>", "&lt;/cross-session-message&gt;")
}

/// Formats a CC-compatible `<cross-session-message ...>` envelope.
#[must_use]
pub fn format_cross_session_message(
    from: Option<&str>,
    from_name: Option<&str>,
    from_mode: Option<&str>,
    hop_chain: &[String],
    body: &str,
) -> String {
    let mut attrs = Vec::new();
    if let Some(f) = from.map(scrub_attr).filter(|s| !s.is_empty()) {
        attrs.push(format!("from=\"{f}\""));
    }
    if !hop_chain.is_empty() {
        let chain = hop_chain
            .iter()
            .map(|h| scrub_attr(h))
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(",");
        if !chain.is_empty() {
            attrs.push(format!("hop-chain=\"{chain}\""));
        }
    }
    if let Some(name) = from_name.map(scrub_attr).filter(|s| !s.is_empty()) {
        attrs.push(format!("from-name=\"{name}\""));
    }
    if let Some(mode) = from_mode.map(scrub_attr).filter(|s| !s.is_empty()) {
        attrs.push(format!("from-mode=\"{mode}\""));
    }
    let attr_str = if attrs.is_empty() {
        String::new()
    } else {
        format!(" {}", attrs.join(" "))
    };
    format!(
        "<cross-session-message{attr_str}>\n{}\n</cross-session-message>",
        escape_envelope_body(body)
    )
}

fn extract_envelope_attr(content: &str, attr: &str) -> Option<String> {
    let trimmed = content.trim_start();
    if !trimmed.starts_with("<cross-session-message") {
        return None;
    }
    let tag_end = trimmed.find('>')?;
    let header = &trimmed[..tag_end];
    let needle = format!("{attr}=\"");
    let start = header.find(&needle)? + needle.len();
    let rest = &header[start..];
    let end = rest.find('"')?;
    let val = rest[..end].trim();
    (!val.is_empty()).then(|| val.to_string())
}

/// Ensures any inbound text is wrapped in `<cross-session-message ...>` if not already wrapped.
#[must_use]
pub fn ensure_cross_session_envelope(
    raw_content: &str,
    from: Option<&str>,
    from_name: Option<&str>,
    from_mode: Option<&str>,
) -> String {
    let trimmed = raw_content.trim();
    if trimmed.starts_with("<cross-session-message")
        && trimmed.ends_with("</cross-session-message>")
    {
        return trimmed.to_string();
    }
    format_cross_session_message(from, from_name, from_mode, &[], raw_content)
}

/// Admission verdict for an inbound cross-session message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerAdmissionVerdict {
    Admit,
    Drop(&'static str),
}

#[derive(Debug, Clone)]
struct SenderBucket {
    tokens: f64,
    last_refill: Instant,
    last_body: Option<String>,
    last_body_at: Option<Instant>,
}

/// Rate-limit, duplicate-suppression, and hop-loop guard for inbound UDS peer messages.
#[derive(Debug)]
pub struct PeerAdmissionGuard {
    senders: HashMap<String, SenderBucket>,
    own_hop_tokens: HashSet<String>,
    bucket_capacity: f64,
    refill_per_sec: f64,
    dedup_window: Duration,
}

impl PeerAdmissionGuard {
    #[must_use]
    pub fn new(own_address: Option<&str>) -> Self {
        let mut own_hop_tokens = HashSet::new();
        if let Some(addr) = own_address {
            own_hop_tokens.insert(hop_token_for_address(addr));
        }
        Self {
            senders: HashMap::new(),
            own_hop_tokens,
            bucket_capacity: DEFAULT_BUCKET_CAPACITY,
            refill_per_sec: DEFAULT_REFILL_PER_SEC,
            dedup_window: DEFAULT_DEDUP_WINDOW,
        }
    }

    pub fn admit(
        &mut self,
        sender_key: &str,
        body: &str,
        hop_chain: &[String],
    ) -> PeerAdmissionVerdict {
        self.admit_at(sender_key, body, hop_chain, Instant::now())
    }

    pub fn admit_at(
        &mut self,
        sender_key: &str,
        body: &str,
        hop_chain: &[String],
        now: Instant,
    ) -> PeerAdmissionVerdict {
        if hop_chain.len() > MAX_HOP_CHAIN_LEN {
            return PeerAdmissionVerdict::Drop("hop-runaway");
        }
        let self_hops = hop_chain
            .iter()
            .filter(|tok| self.own_hop_tokens.contains(tok.as_str()))
            .count();
        if self_hops >= MAX_SELF_HOPS {
            return PeerAdmissionVerdict::Drop("hop-loop");
        }

        if !self.senders.contains_key(sender_key)
            && self.senders.len() >= MAX_TRACKED_SENDERS
            && let Some(oldest_key) = self
                .senders
                .iter()
                .min_by_key(|(_, b)| b.last_refill)
                .map(|(k, _)| k.clone())
        {
            self.senders.remove(&oldest_key);
        }

        let bucket = self
            .senders
            .entry(sender_key.to_string())
            .or_insert_with(|| SenderBucket {
                tokens: self.bucket_capacity,
                last_refill: now,
                last_body: None,
                last_body_at: None,
            });

        if let (Some(prev), Some(prev_at)) = (&bucket.last_body, bucket.last_body_at)
            && prev == body
            && now.saturating_duration_since(prev_at) < self.dedup_window
        {
            return PeerAdmissionVerdict::Drop("duplicate");
        }

        let elapsed = now.saturating_duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.refill_per_sec).min(self.bucket_capacity);
        bucket.last_refill = now;
        if bucket.tokens < 1.0 {
            return PeerAdmissionVerdict::Drop("rate-limited");
        }

        bucket.tokens -= 1.0;
        bucket.last_body = Some(body.to_string());
        bucket.last_body_at = Some(now);
        PeerAdmissionVerdict::Admit
    }
}

/// Checks whether a PID is currently alive on the local host.
#[must_use]
pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(unix)]
    {
        // SAFETY: `kill(pid, 0)` performs a read-only process existence check.
        let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
        if rc == 0 {
            return true;
        }
        let err = std::io::Error::last_os_error();
        err.raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED;
        use windows_sys::Win32::Foundation::GetLastError;
        use windows_sys::Win32::Foundation::STILL_ACTIVE;
        use windows_sys::Win32::System::Threading::GetExitCodeProcess;
        use windows_sys::Win32::System::Threading::OpenProcess;
        use windows_sys::Win32::System::Threading::PROCESS_QUERY_LIMITED_INFORMATION;

        // SAFETY: Read-only query of whether the local Windows process exists and is still active.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            return unsafe { GetLastError() } == ERROR_ACCESS_DENIED;
        }
        let mut exit_code: u32 = 0;
        let ok = unsafe { GetExitCodeProcess(handle, &mut exit_code) };
        unsafe { CloseHandle(handle) };
        ok != 0 && exit_code == STILL_ACTIVE as u32
    }
    #[cfg(not(any(unix, windows)))]
    {
        pid == std::process::id()
    }
}

#[cfg(unix)]
fn current_uid() -> u32 {
    // SAFETY: `geteuid()` is a standard POSIX syscall with no preconditions.
    unsafe { libc::geteuid() }
}

#[cfg(unix)]
fn ensure_safe_socket_dir(dir: &Path, allow_chmod_existing: bool) -> Result<(), UdsInboxError> {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::fs::PermissionsExt;

    if let Ok(meta) = std::fs::symlink_metadata(dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(UdsInboxError::UnsafeDirectory(format!(
                "{} is not a real directory",
                dir.display()
            )));
        }
        let uid = current_uid();
        if meta.uid() != uid {
            return Err(UdsInboxError::UnsafeDirectory(format!(
                "{} is owned by uid {}, expected {}",
                dir.display(),
                meta.uid(),
                uid
            )));
        }
        if allow_chmod_existing {
            let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
        }
        return Ok(());
    }

    std::fs::create_dir_all(dir)?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    Ok(())
}

/// Lists all live local peer sessions in `sessions_dir`, excluding `exclude_pid`.
pub fn list_local_peers(
    sessions_dir: &Path,
    exclude_pid: Option<u32>,
) -> Result<Vec<DiscoveredPeer>, UdsInboxError> {
    if !sessions_dir.exists() {
        return Ok(Vec::new());
    }
    let mut peers = Vec::new();
    let entries = std::fs::read_dir(sessions_dir)?;
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !file_name.ends_with(".json") {
            continue;
        }
        let Ok(raw) = std::fs::read_to_string(&path) else {
            continue;
        };
        let Ok(rec) = serde_json::from_str::<PeerSessionRecord>(&raw) else {
            continue;
        };
        if exclude_pid.is_some_and(|p| p == rec.pid) {
            continue;
        }
        if !is_pid_alive(rec.pid) {
            continue;
        }
        let Some(socket_path) = rec.messaging_socket_path.clone() else {
            continue;
        };
        if validate_local_socket_path(&socket_path).is_err() {
            continue;
        }
        #[cfg(unix)]
        {
            match std::fs::symlink_metadata(&socket_path) {
                Ok(meta) if !meta.file_type().is_symlink() => {}
                _ => continue,
            }
        }
        let short_ref = short_ref_for_socket(&socket_path);
        let name = rec
            .name
            .clone()
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| format!("session-{}", rec.pid));
        let token = format!("{name} [{short_ref}]");
        peers.push(DiscoveredPeer {
            pid: rec.pid,
            session_id: rec.session_id,
            name,
            short_ref,
            token,
            address: format_uds_address(&socket_path),
            socket_path,
            cwd: rec.cwd,
            status: rec.status.unwrap_or_else(|| "idle".to_string()),
            entrypoint: rec.entrypoint.unwrap_or_else(|| "cli".to_string()),
            version: rec.version,
        });
    }
    peers.sort_by(|a, b| a.name.cmp(&b.name).then(a.pid.cmp(&b.pid)));
    Ok(peers)
}

/// Resolves a `to` target (`"name"`, `"name [ref]"`, or `"uds:<socket_path>"`) against live peers.
pub fn resolve_peer_target(
    to: &str,
    peers: &[DiscoveredPeer],
    own_socket_path: Option<&str>,
) -> Result<DiscoveredPeer, UdsInboxError> {
    let trimmed = to.trim();
    if trimmed.is_empty() {
        return Err(UdsInboxError::PeerNotFound {
            query: to.to_string(),
        });
    }
    if let Some(raw_sock) = trimmed.strip_prefix("uds:") {
        validate_local_socket_path(raw_sock)?;
        let target_canon = canonicalize_socket_key_path(raw_sock);
        if let Some(own) = own_socket_path
            && canonicalize_socket_key_path(own) == target_canon
        {
            return Err(UdsInboxError::SelfTarget);
        }
        if let Some(found) = peers
            .iter()
            .find(|p| canonicalize_socket_key_path(&p.socket_path) == target_canon)
        {
            return Ok(found.clone());
        }
        let short_ref = short_ref_for_socket(raw_sock);
        let addr = format_uds_address(raw_sock);
        return Ok(DiscoveredPeer {
            pid: 0,
            session_id: String::new(),
            name: addr.clone(),
            short_ref,
            token: addr.clone(),
            socket_path: raw_sock.to_string(),
            address: addr,
            cwd: None,
            status: "unknown".to_string(),
            entrypoint: "uds".to_string(),
            version: None,
        });
    }

    // Parse optional `name [ref]` suffix.
    if let Some((name_part, rest)) = trimmed.rsplit_once(" [")
        && let Some(ref_part) = rest.strip_suffix(']')
    {
        let name_q = name_part.trim();
        let ref_q = ref_part.trim().to_ascii_lowercase();
        let matches: Vec<&DiscoveredPeer> = peers
            .iter()
            .filter(|p| {
                p.name == name_q && p.short_ref.to_ascii_lowercase().starts_with(&ref_q)
            })
            .collect();
        return match matches.as_slice() {
            [only] => Ok((*only).clone()),
            [] => Err(UdsInboxError::PeerNotFound {
                query: trimmed.to_string(),
            }),
            many => Err(UdsInboxError::AmbiguousPeer {
                query: trimmed.to_string(),
                candidates: format_peer_candidates(many),
            }),
        };
    }

    // Exact bare name match.
    let matches: Vec<&DiscoveredPeer> = peers.iter().filter(|p| p.name == trimmed).collect();
    match matches.as_slice() {
        [only] => Ok((*only).clone()),
        [] => Err(UdsInboxError::PeerNotFound {
            query: trimmed.to_string(),
        }),
        many => Err(UdsInboxError::AmbiguousPeer {
            query: trimmed.to_string(),
            candidates: format_peer_candidates(many),
        }),
    }
}

fn format_peer_candidates(peers: &[&DiscoveredPeer]) -> String {
    peers
        .iter()
        .map(|p| {
            format!(
                "- {} (status={}, cwd={})",
                p.token,
                p.status,
                p.cwd.as_deref().unwrap_or("?")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Looks up the target peer's `.key` auth token in `sessions_dir`, if present.
pub fn lookup_peer_auth_token(sessions_dir: &Path, socket_path: &str) -> Option<String> {
    let primary_digest = sha256_hex(canonicalize_socket_key_path(socket_path).as_bytes());
    let mut suffixes = vec![format!(".{primary_digest}.key")];
    if let Ok(real) = Path::new(socket_path).canonicalize() {
        let real_digest = sha256_hex(real.to_string_lossy().as_bytes());
        if real_digest != primary_digest {
            suffixes.push(format!(".{real_digest}.key"));
        }
    }
    let entries: Vec<_> = std::fs::read_dir(sessions_dir).ok()?.flatten().collect();
    for suffix in &suffixes {
        for entry in &entries {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !name_str.ends_with(suffix.as_str()) {
                continue;
            }
            let pid_prefix = name_str.strip_suffix(suffix.as_str())?;
            if let Ok(pid) = pid_prefix.parse::<u32>()
                && !is_pid_alive(pid)
            {
                continue;
            }
            let raw = std::fs::read_to_string(entry.path()).ok()?;
            if let Ok(key_file) = serde_json::from_str::<PeerAuthKeyFile>(&raw)
                && !key_file.peer_token.is_empty()
            {
                return Some(key_file.peer_token);
            }
        }
    }
    None
}

/// Result of a local UDS `SendMessage` transmission.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UdsSendResult {
    pub msg_id: String,
    pub to_token: String,
    pub to_address: String,
    pub authenticated: bool,
}

/// Sends a CC-compatible user message over local UDS to `target_socket`.
#[allow(clippy::too_many_arguments)]
pub async fn send_uds_user_message(
    sessions_dir: &Path,
    target_socket: &str,
    target_token: &str,
    sender_socket: Option<&str>,
    sender_name: Option<&str>,
    sender_mode: Option<&str>,
    body: &str,
    hop_chain: &[String],
) -> Result<UdsSendResult, UdsInboxError> {
    send_uds_user_message_with_id(
        sessions_dir,
        target_socket,
        target_token,
        sender_socket,
        sender_name,
        sender_mode,
        body,
        hop_chain,
        Uuid::new_v4().to_string(),
        None,
    )
    .await
}

/// Sends a CC-compatible user message with a caller-supplied `msg_id` (allowing owner
/// registration before wire write) and optional pre-write cancellation. Once `write_all`
/// begins, cancellation is not honoured so post-write flush/linger completes cleanly.
#[allow(clippy::too_many_arguments)]
pub async fn send_uds_user_message_with_id(
    sessions_dir: &Path,
    target_socket: &str,
    target_token: &str,
    sender_socket: Option<&str>,
    sender_name: Option<&str>,
    sender_mode: Option<&str>,
    body: &str,
    hop_chain: &[String],
    msg_id: String,
    cancel: Option<&CancellationToken>,
) -> Result<UdsSendResult, UdsInboxError> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(UdsInboxError::CancelledBeforeWrite);
    }
    validate_local_socket_path(target_socket)?;
    let from_addr = sender_socket.map(format_uds_address);
    let mut next_chain = hop_chain.to_vec();
    if let Some(ref addr) = from_addr {
        next_chain.push(hop_token_for_address(addr));
        if next_chain.len() > MAX_HOP_CHAIN_LEN {
            let excess = next_chain.len() - MAX_HOP_CHAIN_LEN;
            next_chain.drain(0..excess);
        }
    }

    let wrapped = format_cross_session_message(
        from_addr.as_deref(),
        sender_name,
        sender_mode,
        &next_chain,
        body,
    );
    let frame = OutboundUserFrame {
        frame_type: "user".to_string(),
        msg_id: msg_id.clone(),
        message: UserMessagePayload {
            role: "user".to_string(),
            content: wrapped,
        },
        priority: "next".to_string(),
        from: from_addr,
        local_chain: if next_chain.is_empty() {
            None
        } else {
            Some(next_chain.join(","))
        },
    };
    let json_line = serde_json::to_string(&frame)?;
    let auth_token = lookup_peer_auth_token(sessions_dir, target_socket);
    let mut wire = String::new();
    if let Some(ref tok) = auth_token {
        let auth_line = serde_json::to_string(&AuthFrame {
            frame_type: UDS_AUTH_FRAME_TYPE.to_string(),
            token: tok.clone(),
        })?;
        wire.push_str(&auth_line);
        wire.push('\n');
    }
    wire.push_str(&json_line);
    wire.push('\n');

    if wire.len() > MAX_UDS_MESSAGE_BYTES {
        return Err(UdsInboxError::MessageTooLarge {
            size: wire.len(),
            limit: MAX_UDS_MESSAGE_BYTES,
        });
    }

    write_uds_payload_cancellable(target_socket, wire.as_bytes(), cancel).await?;
    Ok(UdsSendResult {
        msg_id,
        to_token: target_token.to_string(),
        to_address: format_uds_address(target_socket),
        authenticated: auth_token.is_some(),
    })
}

/// Sends a CC-compatible `control` status receipt (`held` / `refused` / `dropped` / `delivered`).
pub async fn send_uds_status_receipt(
    sessions_dir: &Path,
    target_socket: &str,
    sender_socket: Option<&str>,
    orig_msg_id: Option<&str>,
    status: &str,
    reason: &str,
    drop_reason: Option<&str>,
) -> Result<(), UdsInboxError> {
    validate_local_socket_path(target_socket)?;
    let frame = OutboundControlFrame {
        frame_type: "control".to_string(),
        action: "peer_message_status".to_string(),
        msg_id: Uuid::new_v4().to_string(),
        orig_msg_id: orig_msg_id.map(str::to_string),
        status: Some(status.to_string()),
        reason: Some(reason.to_string()),
        from: sender_socket.map(format_uds_address),
        drop_reason: drop_reason.map(str::to_string),
    };
    let json_line = serde_json::to_string(&frame)?;
    let auth_token = lookup_peer_auth_token(sessions_dir, target_socket);
    let mut wire = String::new();
    if let Some(tok) = auth_token {
        let auth_line = serde_json::to_string(&AuthFrame {
            frame_type: UDS_AUTH_FRAME_TYPE.to_string(),
            token: tok,
        })?;
        wire.push_str(&auth_line);
        wire.push('\n');
    }
    wire.push_str(&json_line);
    wire.push('\n');
    write_uds_payload(target_socket, wire.as_bytes()).await
}

#[cfg(unix)]
async fn write_uds_payload(target_socket: &str, payload: &[u8]) -> Result<(), UdsInboxError> {
    write_uds_payload_cancellable(target_socket, payload, None).await
}

#[cfg(unix)]
async fn write_uds_payload_cancellable(
    target_socket: &str,
    payload: &[u8],
    cancel: Option<&CancellationToken>,
) -> Result<(), UdsInboxError> {
    use tokio::io::AsyncWriteExt;
    use tokio::net::UnixStream;

    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(UdsInboxError::CancelledBeforeWrite);
    }
    let meta = std::fs::symlink_metadata(target_socket)?;
    if meta.file_type().is_symlink() {
        return Err(UdsInboxError::SymlinkRejected(target_socket.to_string()));
    }
    let connect_fut = tokio::time::timeout(Duration::from_secs(5), UnixStream::connect(target_socket));
    let mut stream = if let Some(token) = cancel {
        tokio::select! {
            biased;
            _ = token.cancelled() => return Err(UdsInboxError::CancelledBeforeWrite),
            res = connect_fut => res
                .map_err(|_| {
                    UdsInboxError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!("timed out connecting to {target_socket}"),
                    ))
                })??,
        }
    } else {
        connect_fut.await.map_err(|_| {
            UdsInboxError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("timed out connecting to {target_socket}"),
            ))
        })??
    };

    if let Ok(cred) = stream.peer_cred() {
        let expected_uid = current_uid();
        if cred.uid() != expected_uid {
            return Err(UdsInboxError::PeerIdentityMismatch(format!(
                "endpoint owned by uid {}, expected {expected_uid}",
                cred.uid()
            )));
        }
    }
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(UdsInboxError::CancelledBeforeWrite);
    }

    // Commit point: once frame bytes are written and flushed, return immediately so callers
    // can emit outbound audit records without blocking on macOS post-flush linger.
    stream.write_all(payload).await?;
    stream.flush().await?;
    #[cfg(target_os = "macos")]
    {
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            let _ = stream.shutdown().await;
        });
    }
    #[cfg(not(target_os = "macos"))]
    let _ = stream.shutdown().await;
    Ok(())
}

#[cfg(windows)]
async fn write_uds_payload(target_socket: &str, payload: &[u8]) -> Result<(), UdsInboxError> {
    write_uds_payload_cancellable(target_socket, payload, None).await
}

#[cfg(windows)]
async fn write_uds_payload_cancellable(
    target_socket: &str,
    payload: &[u8],
    cancel: Option<&CancellationToken>,
) -> Result<(), UdsInboxError> {
    use tokio::io::AsyncWriteExt;
    use tokio::net::windows::named_pipe::ClientOptions;

    const ERROR_PIPE_BUSY: i32 = 231;
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut client = loop {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(UdsInboxError::CancelledBeforeWrite);
        }
        match ClientOptions::new().open(target_socket) {
            Ok(pipe) => break pipe,
            Err(err) if err.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                if Instant::now() >= deadline {
                    return Err(UdsInboxError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!("timed out connecting to named pipe {target_socket}"),
                    )));
                }
                if let Some(token) = cancel {
                    tokio::select! {
                        biased;
                        _ = token.cancelled() => return Err(UdsInboxError::CancelledBeforeWrite),
                        _ = tokio::time::sleep(Duration::from_millis(25)) => {}
                    }
                } else {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
            Err(err) => return Err(UdsInboxError::Io(err)),
        }
    };
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(UdsInboxError::CancelledBeforeWrite);
    }

    client.write_all(payload).await?;
    client.flush().await?;
    Ok(())
}

#[cfg(not(any(unix, windows)))]
async fn write_uds_payload(target_socket: &str, payload: &[u8]) -> Result<(), UdsInboxError> {
    write_uds_payload_cancellable(target_socket, payload, None).await
}

#[cfg(not(any(unix, windows)))]
async fn write_uds_payload_cancellable(
    target_socket: &str,
    _payload: &[u8],
    _cancel: Option<&CancellationToken>,
) -> Result<(), UdsInboxError> {
    Err(UdsInboxError::UnsupportedPlatform(format!(
        "local peer inbox send to `{target_socket}` is unsupported on this platform"
    )))
}

/// Atomically snapshotted active-session target identity and inbound policy state so
/// admission decisions always bind to the exact session whose policy evaluated them.
#[derive(Debug, Clone)]
struct ActiveInboundState {
    session_id: String,
    receiver_mode: Option<String>,
    inbound_policy: CrossSessionInboundPolicy,
}

/// Live handle to a running local UDS inbox listener and its registry files.
pub struct UdsInboxHandle {
    pub pid: u32,
    pub session_id: String,
    pub sessions_dir: PathBuf,
    pub socket_path: PathBuf,
    pub session_record_path: PathBuf,
    pub key_file_path: PathBuf,
    pub address: String,
    pub short_ref: String,
    metadata: Arc<Mutex<PeerSessionRecord>>,
    active_inbound: Arc<Mutex<ActiveInboundState>>,
    #[cfg(unix)]
    bound_socket_id: Option<(u64, u64)>,
    cancel: CancellationToken,
}

impl UdsInboxHandle {
    /// Returns the current session display name and `"name [ref]"` token.
    #[must_use]
    pub fn identity_summary(&self) -> (String, String) {
        let name = self
            .metadata
            .lock()
            .ok()
            .and_then(|g| g.name.clone())
            .unwrap_or_else(|| format!("vellux-{}", self.pid));
        let token = format!("{name} [{}]", self.short_ref);
        (name, token)
    }

    /// Atomically updates active inbound target identity + receiver mode + policy together
    /// before persisting `<sessions_dir>/<pid>.json`.
    pub fn update_active_session_atomic(
        &self,
        session_id: &str,
        cwd: &Path,
        explicit_name: Option<&str>,
        receiver_mode: Option<&str>,
        inbound_policy: CrossSessionInboundPolicy,
    ) {
        if let Ok(mut guard) = self.active_inbound.lock() {
            guard.session_id = session_id.to_string();
            guard.receiver_mode = receiver_mode.map(str::to_string);
            guard.inbound_policy = inbound_policy;
        }
        self.persist_session_metadata(session_id, cwd, explicit_name);
    }

    /// Updates the advertised session identity (sessionId, cwd, optional explicit name)
    /// without rebinding or unlinking the existing process socket.
    pub fn update_session(&self, session_id: &str, cwd: &Path, explicit_name: Option<&str>) {
        if let Ok(mut guard) = self.active_inbound.lock() {
            guard.session_id = session_id.to_string();
        }
        self.persist_session_metadata(session_id, cwd, explicit_name);
    }

    fn persist_session_metadata(&self, session_id: &str, cwd: &Path, explicit_name: Option<&str>) {
        let now_ms = Utc::now().timestamp_millis();
        if let Ok(mut guard) = self.metadata.lock() {
            guard.session_id = session_id.to_string();
            guard.cwd = Some(cwd.to_string_lossy().to_string());
            if let Some(name) = explicit_name.map(str::trim).filter(|s| !s.is_empty()) {
                guard.name = Some(name.to_string());
                guard.name_source = Some("user".to_string());
                guard.name_since = Some(now_ms);
            } else {
                guard.name = Some(derive_default_session_name(cwd, self.pid));
                guard.name_source = Some("auto".to_string());
                guard.name_since = Some(now_ms);
            }
            guard.updated_at = Some(now_ms);
            let _ = persist_session_record(&self.session_record_path, &guard);
        }
    }

    /// Updates the advertised session name in `<sessions_dir>/<pid>.json`.
    pub fn update_name(&self, name: &str, source: &str) {
        let clean = name.trim();
        if clean.is_empty() {
            return;
        }
        let now_ms = Utc::now().timestamp_millis();
        if let Ok(mut guard) = self.metadata.lock() {
            guard.name = Some(clean.to_string());
            guard.name_source = Some(source.to_string());
            guard.name_since = Some(now_ms);
            guard.updated_at = Some(now_ms);
            let _ = persist_session_record(&self.session_record_path, &guard);
        }
    }

    /// Updates `"idle"` / `"busy"` / `"waiting"` status and optional `waitingFor` reason
    /// in `<sessions_dir>/<pid>.json`. Preserves `statusUpdatedAt` when `(status, waitingFor)`
    /// is unchanged so external watchers do not reset blocking episode timers.
    pub fn update_status_with_reason(&self, status: &str, waiting_for: Option<&str>) {
        let clean_waiting = waiting_for
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let now_ms = Utc::now().timestamp_millis();
        if let Ok(mut guard) = self.metadata.lock() {
            if guard.status.as_deref() == Some(status) && guard.waiting_for == clean_waiting {
                return;
            }
            guard.status = Some(status.to_string());
            guard.waiting_for = clean_waiting;
            guard.status_updated_at = Some(now_ms);
            guard.updated_at = Some(now_ms);
            let _ = persist_session_record(&self.session_record_path, &guard);
        }
    }

    /// Updates `"idle"` / `"busy"` status in `<sessions_dir>/<pid>.json` and clears `waitingFor`.
    pub fn update_status(&self, status: &str) {
        self.update_status_with_reason(status, None);
    }

    /// Updates the local receiver permission mode (`"bypass"` / `"prompting"`) used by
    /// `CrossSessionInboundPolicy::Auto` when evaluating inbound `from_mode`.
    pub fn set_receiver_mode(&self, mode: Option<&str>) {
        if let Ok(mut guard) = self.active_inbound.lock() {
            guard.receiver_mode = mode.map(str::to_string);
        }
    }

    /// Updates the active inbound policy (`auto` / `accept` / `hold` / `refuse`) when the
    /// active session changes in a multi-session process.
    pub fn set_inbound_policy(&self, policy: CrossSessionInboundPolicy) {
        if let Ok(mut guard) = self.active_inbound.lock() {
            guard.inbound_policy = policy;
        }
    }

    /// Stops the listener and removes the socket (only if it still matches our recorded bound
    /// socket inode on Unix), `.json`, and `.key` files.
    pub fn shutdown(&self) {
        self.cancel.cancel();
        let sock_str = self.socket_path.to_string_lossy();
        if !sock_str.starts_with(r"\\.\pipe\") && !sock_str.starts_with(r"\\?\pipe\") {
            #[cfg(unix)]
            {
                use std::os::unix::fs::FileTypeExt;
                use std::os::unix::fs::MetadataExt;
                if let Some((dev, ino)) = self.bound_socket_id
                    && let Ok(meta) = std::fs::symlink_metadata(&self.socket_path)
                    && meta.file_type().is_socket()
                    && meta.dev() == dev
                    && meta.ino() == ino
                {
                    let _ = std::fs::remove_file(&self.socket_path);
                }
            }
            #[cfg(not(unix))]
            {
                let _ = std::fs::remove_file(&self.socket_path);
            }
        }
        let _ = std::fs::remove_file(&self.session_record_path);
        let _ = std::fs::remove_file(&self.key_file_path);
    }
}

impl Drop for UdsInboxHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn persist_session_record(path: &Path, rec: &PeerSessionRecord) -> Result<(), UdsInboxError> {
    let bytes = serde_json::to_vec_pretty(rec)?;
    atomic_write_bytes(path, &bytes).map_err(|err| UdsInboxError::Io(std::io::Error::other(err)))?;
    Ok(())
}

fn generate_hex_token_32() -> String {
    Uuid::new_v4().simple().to_string()
}

#[cfg(any(unix, windows))]
fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn derive_default_session_name(cwd: &Path, pid: u32) -> String {
    let base = cwd
        .file_name()
        .and_then(|s| s.to_str())
        .map(|s| {
            s.chars()
                .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' })
                .collect::<String>()
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "session".to_string());
    format!("vellux-{base}-{pid}")
}

/// Configuration parameters for starting a local UDS inbox server.
#[derive(Debug, Clone)]
pub struct UdsInboxStartConfig {
    pub scope: PeerInboxScope,
    pub inbound_policy: CrossSessionInboundPolicy,
    pub codex_home: PathBuf,
    pub cwd: PathBuf,
    pub session_id: String,
    pub initial_name: Option<String>,
    pub explicit_socket_path: Option<String>,
    /// Receiver permission mode (`"bypass"` / `"prompting"`) used by `Auto` inbound policy.
    pub receiver_mode: Option<String>,
}

/// Starts a CC-compatible local UDS inbox server and publishes `<pid>.json` + `<pid>.<hash>.key`.
pub fn start_uds_inbox(
    cfg: UdsInboxStartConfig,
) -> Result<(UdsInboxHandle, mpsc::UnboundedReceiver<InboundPeerEvent>), UdsInboxError> {
    let Some(sessions_dir) = resolve_sessions_dir(cfg.scope, &cfg.codex_home) else {
        return Err(UdsInboxError::Disabled);
    };
    std::fs::create_dir_all(&sessions_dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&sessions_dir, std::fs::Permissions::from_mode(0o700));
    }

    let pid = std::process::id();
    let socket_path = default_socket_path(cfg.scope, cfg.explicit_socket_path.as_deref(), pid);
    let socket_str = socket_path.to_string_lossy().to_string();
    validate_local_socket_path(&socket_str)?;

    if let Some(parent) = socket_path.parent() {
        #[cfg(unix)]
        ensure_safe_socket_dir(parent, cfg.explicit_socket_path.is_none())?;
        #[cfg(not(unix))]
        if !socket_str.starts_with(r"\\.\pipe\") && !socket_str.starts_with(r"\\?\pipe\") {
            let _ = std::fs::create_dir_all(parent);
        }
    }

    let peer_token = generate_hex_token_32();
    let child_token = generate_hex_token_32();
    let now_ms = Utc::now().timestamp_millis();
    let (name, name_source) = match cfg.initial_name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(explicit) => (explicit.to_string(), "user".to_string()),
        None => (derive_default_session_name(&cfg.cwd, pid), "auto".to_string()),
    };

    let address = format_uds_address(&socket_str);
    let short_ref = short_ref_for_socket(&socket_str);
    let session_record_path = sessions_dir.join(format!("{pid}.json"));
    let key_file_path = sessions_dir.join(peer_key_filename(pid, &socket_str));

    let record = PeerSessionRecord {
        pid,
        session_id: cfg.session_id.clone(),
        cwd: Some(cfg.cwd.to_string_lossy().to_string()),
        started_at: now_ms,
        proc_start: None,
        version: Some(VELLUX_SEMVER.to_string()),
        peer_protocol: 1,
        peer_features: vec!["notify_idle".to_string()],
        kind: "interactive".to_string(),
        entrypoint: Some("vellux".to_string()),
        pid_domain: Some(std::env::consts::OS.to_string()),
        messaging_socket_path: Some(socket_str.clone()),
        name: Some(name),
        name_source: Some(name_source),
        name_since: Some(now_ms),
        updated_at: Some(now_ms),
        status: Some("idle".to_string()),
        waiting_for: None,
        status_updated_at: Some(now_ms),
    };

    let key_payload = PeerAuthKeyFile {
        peer_token: peer_token.clone(),
        child_token: Some(child_token.clone()),
        proc_start: None,
        pid_domain: Some(std::env::consts::OS.to_string()),
    };

    let (tx, rx) = mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let active_inbound = Arc::new(Mutex::new(ActiveInboundState {
        session_id: cfg.session_id.clone(),
        receiver_mode: cfg.receiver_mode.clone(),
        inbound_policy: cfg.inbound_policy,
    }));
    let metadata = Arc::new(Mutex::new(record));
    #[cfg(unix)]
    let mut bound_socket_id: Option<(u64, u64)> = None;

    #[cfg(unix)]
    {
        use std::os::unix::fs::FileTypeExt;
        use std::os::unix::fs::MetadataExt;
        use std::os::unix::fs::PermissionsExt;
        use tokio::net::UnixListener;

        if let Ok(meta) = std::fs::symlink_metadata(&socket_path) {
            if meta.file_type().is_symlink() {
                return Err(UdsInboxError::SymlinkRejected(socket_str));
            }
            if !meta.file_type().is_socket() {
                return Err(UdsInboxError::InvalidSocketPath(format!(
                    "refusing to overwrite existing non-socket path `{socket_str}`"
                )));
            }
            if cfg.explicit_socket_path.is_some() {
                return Err(UdsInboxError::InvalidSocketPath(format!(
                    "refusing to overwrite existing custom socket path `{socket_str}`"
                )));
            }
            match std::os::unix::net::UnixStream::connect(&socket_path) {
                Ok(_) => {
                    return Err(UdsInboxError::InvalidSocketPath(format!(
                        "refusing to replace active listener socket `{socket_str}`"
                    )));
                }
                Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => {
                    // Only remove when explicitly confirmed stale (ECONNREFUSED).
                    std::fs::remove_file(&socket_path)?;
                }
                Err(err) => {
                    return Err(UdsInboxError::InvalidSocketPath(format!(
                        "cannot safely replace existing socket `{socket_str}`: {err}"
                    )));
                }
            }
        }
        let listener = UnixListener::bind(&socket_path)?;
        let _ = std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600));
        if let Ok(meta) = std::fs::symlink_metadata(&socket_path) {
            bound_socket_id = Some((meta.dev(), meta.ino()));
        }

        // Publish `.key` (`0600`) before `.json` so peers always find auth material.
        let key_bytes = serde_json::to_vec(&key_payload)?;
        atomic_write_bytes(&key_file_path, &key_bytes)
            .map_err(|err| UdsInboxError::Io(std::io::Error::other(err)))?;
        let _ = std::fs::set_permissions(&key_file_path, std::fs::Permissions::from_mode(0o600));
        if let Ok(rec) = metadata.lock() {
            persist_session_record(&session_record_path, &rec)?;
        }

        let guard = Arc::new(Mutex::new(PeerAdmissionGuard::new(Some(&address))));
        let loop_cancel = cancel.clone();
        let own_sock = socket_str;
        let own_sessions_dir = sessions_dir.clone();
        let active_inbound_loop = Arc::clone(&active_inbound);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = loop_cancel.cancelled() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else {
                            continue;
                        };
                        let tx_c = tx.clone();
                        let guard_c = Arc::clone(&guard);
                        let peer_tok = peer_token.clone();
                        let child_tok = child_token.clone();
                        let own_sock_c = own_sock.clone();
                        let own_dir_c = own_sessions_dir.clone();
                        let active_inbound_c = Arc::clone(&active_inbound_loop);
                        tokio::spawn(async move {
                            handle_unix_client(
                                stream,
                                tx_c,
                                guard_c,
                                &peer_tok,
                                &child_tok,
                                active_inbound_c,
                                &own_sock_c,
                                &own_dir_c,
                            )
                            .await;
                        });
                    }
                }
            }
        });
    }

    #[cfg(windows)]
    {
        use tokio::net::windows::named_pipe::ServerOptions;

        let first_server = ServerOptions::new()
            .first_pipe_instance(true)
            .reject_remote_clients(true)
            .create(&socket_str)?;

        let key_bytes = serde_json::to_vec(&key_payload)?;
        atomic_write_bytes(&key_file_path, &key_bytes)
            .map_err(|err| UdsInboxError::Io(std::io::Error::other(err)))?;
        if let Ok(rec) = metadata.lock() {
            persist_session_record(&session_record_path, &rec)?;
        }

        let guard = Arc::new(Mutex::new(PeerAdmissionGuard::new(Some(&address))));
        let loop_cancel = cancel.clone();
        let own_sock = socket_str;
        let own_sessions_dir = sessions_dir.clone();
        let active_inbound_loop = Arc::clone(&active_inbound);

        tokio::spawn(async move {
            let mut server = first_server;
            loop {
                tokio::select! {
                    _ = loop_cancel.cancelled() => break,
                    res = server.connect() => {
                        if let Err(err) = res {
                            tracing::warn!("vellux Windows named pipe accept error: {err}");
                            break;
                        }
                        let connected = server;
                        server = match ServerOptions::new()
                            .reject_remote_clients(true)
                            .create(&own_sock)
                        {
                            Ok(next) => next,
                            Err(err) => {
                                tracing::warn!("vellux Windows named pipe recreate error: {err}");
                                break;
                            }
                        };
                        let tx_c = tx.clone();
                        let guard_c = Arc::clone(&guard);
                        let peer_tok = peer_token.clone();
                        let child_tok = child_token.clone();
                        let own_sock_c = own_sock.clone();
                        let own_dir_c = own_sessions_dir.clone();
                        let active_inbound_c = Arc::clone(&active_inbound_loop);
                        let verified_pid = {
                            use std::os::windows::io::AsRawHandle;
                            use windows_sys::Win32::System::Pipes::GetNamedPipeClientProcessId;
                            let mut client_pid: u32 = 0;
                            // SAFETY: `connected` holds a valid connected named pipe handle.
                            let ok = unsafe {
                                GetNamedPipeClientProcessId(
                                    connected.as_raw_handle(),
                                    &mut client_pid,
                                )
                            };
                            (ok != 0 && client_pid != 0).then_some(client_pid)
                        };
                        tokio::spawn(async move {
                            handle_peer_stream(
                                connected,
                                verified_pid,
                                tx_c,
                                guard_c,
                                &peer_tok,
                                &child_tok,
                                active_inbound_c,
                                &own_sock_c,
                                &own_dir_c,
                            )
                            .await;
                        });
                    }
                }
            }
        });
    }

    #[cfg(not(any(unix, windows)))]
    {
        let key_bytes = serde_json::to_vec(&key_payload)?;
        let _ = atomic_write_bytes(&key_file_path, &key_bytes);
        if let Ok(rec) = metadata.lock() {
            let _ = persist_session_record(&session_record_path, &rec);
        }
        let _ = tx;
    }

    let handle = UdsInboxHandle {
        pid,
        session_id: cfg.session_id,
        sessions_dir,
        socket_path,
        session_record_path,
        key_file_path,
        address,
        short_ref,
        metadata,
        active_inbound,
        #[cfg(unix)]
        bound_socket_id,
        cancel,
    };

    Ok((handle, rx))
}

#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
async fn handle_unix_client(
    stream: tokio::net::UnixStream,
    tx: mpsc::UnboundedSender<InboundPeerEvent>,
    guard: Arc<Mutex<PeerAdmissionGuard>>,
    peer_token: &str,
    child_token: &str,
    active_inbound: Arc<Mutex<ActiveInboundState>>,
    own_socket: &str,
    sessions_dir: &Path,
) {
    let expected_uid = current_uid();
    let verified_pid = match stream.peer_cred() {
        Ok(cred) => {
            if cred.uid() != expected_uid {
                tracing::warn!(
                    peer_uid = cred.uid(),
                    expected_uid,
                    "rejecting UDS peer connection from different OS user"
                );
                return;
            }
            cred.pid().and_then(|p| u32::try_from(p).ok())
        }
        Err(_) => None,
    };

    handle_peer_stream(
        stream,
        verified_pid,
        tx,
        guard,
        peer_token,
        child_token,
        active_inbound,
        own_socket,
        sessions_dir,
    )
    .await;
}

#[cfg(any(unix, windows))]
#[allow(clippy::too_many_arguments)]
async fn handle_peer_stream<S>(
    stream: S,
    verified_pid: Option<u32>,
    tx: mpsc::UnboundedSender<InboundPeerEvent>,
    guard: Arc<Mutex<PeerAdmissionGuard>>,
    peer_token: &str,
    child_token: &str,
    active_inbound: Arc<Mutex<ActiveInboundState>>,
    own_socket: &str,
    sessions_dir: &Path,
) where
    S: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncBufReadExt;
    use tokio::io::BufReader;

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    let mut first_line = true;

    loop {
        line.clear();
        let read_res = if first_line {
            match tokio::time::timeout(FIRST_LINE_DEADLINE, reader.read_line(&mut line)).await {
                Ok(r) => r,
                Err(_) => break,
            }
        } else {
            reader.read_line(&mut line).await
        };
        let Ok(n) = read_res else {
            break;
        };
        if n == 0 {
            break;
        }
        first_line = false;
        if line.len() > MAX_UDS_MESSAGE_BYTES {
            continue;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            continue;
        };
        let Some(frame_type) = val.get("type").and_then(|v| v.as_str()) else {
            continue;
        };

        if frame_type == UDS_AUTH_FRAME_TYPE {
            let presented = val.get("token").and_then(|v| v.as_str()).unwrap_or("");
            if !constant_time_eq(presented, peer_token) && !constant_time_eq(presented, child_token)
            {
                tracing::warn!("rejecting UDS peer with invalid auth token");
                return;
            }
            continue;
        }

        if frame_type == "user" {
            let content = val
                .get("message")
                .and_then(|m| m.get("content"))
                .and_then(|c| c.as_str())
                .unwrap_or("");
            if content.is_empty() {
                continue;
            }
            let msg_id = val
                .get("msg_id")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let from = val
                .get("from")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown")
                .to_string();
            let from_name = val
                .get("from_name")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .or_else(|| extract_envelope_attr(content, "from-name"));
            let hop_chain: Vec<String> = val
                .get("local_chain")
                .and_then(|v| v.as_str())
                .map(|s| {
                    s.split(',')
                        .map(str::trim)
                        .filter(|p| !p.is_empty())
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();

            let reply_socket = from.strip_prefix("uds:").map(str::to_string);

            let (target_session_id, current_policy, current_receiver_mode) = active_inbound
                .lock()
                .map(|g| (g.session_id.clone(), g.inbound_policy, g.receiver_mode.clone()))
                .unwrap_or_else(|_| (String::new(), CrossSessionInboundPolicy::Auto, None));

            if current_policy == CrossSessionInboundPolicy::Refuse {
                if let Some(ref sock) = reply_socket {
                    let _ = send_uds_status_receipt(
                        sessions_dir,
                        sock,
                        Some(own_socket),
                        Some(&msg_id),
                        "refused",
                        "policy_refuse",
                        Some("policy_refuse"),
                    )
                    .await;
                }
                continue;
            }

            if current_policy == CrossSessionInboundPolicy::Hold {
                if let Some(ref sock) = reply_socket {
                    let _ = send_uds_status_receipt(
                        sessions_dir,
                        sock,
                        Some(own_socket),
                        Some(&msg_id),
                        "refused",
                        "policy_hold",
                        Some("policy_hold"),
                    )
                    .await;
                }
                let _ = tx.send(InboundPeerEvent::InboundBlocked {
                    msg_id,
                    from,
                    from_name,
                    status: "refused".to_string(),
                    reason: "policy_hold".to_string(),
                });
                continue;
            }

            if current_policy == CrossSessionInboundPolicy::Auto {
                let sender_mode = val
                    .get("from_mode")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                    .or_else(|| extract_envelope_attr(content, "from-mode"));
                let modes_match = match (current_receiver_mode.as_deref(), sender_mode.as_deref()) {
                    (Some(recv), Some(send)) => recv.eq_ignore_ascii_case(send),
                    _ => false,
                };
                if !modes_match {
                    if let Some(ref sock) = reply_socket {
                        let _ = send_uds_status_receipt(
                            sessions_dir,
                            sock,
                            Some(own_socket),
                            Some(&msg_id),
                            "refused",
                            "mode_mismatch",
                            Some("mode_mismatch"),
                        )
                        .await;
                    }
                    let _ = tx.send(InboundPeerEvent::InboundBlocked {
                        msg_id,
                        from,
                        from_name,
                        status: "refused".to_string(),
                        reason: "mode_mismatch".to_string(),
                    });
                    continue;
                }
            }

            let sender_key = format!(
                "{}:{}",
                from,
                verified_pid.map_or_else(|| "0".to_string(), |p| p.to_string())
            );
            let verdict = guard
                .lock()
                .map(|mut g| g.admit(&sender_key, content, &hop_chain))
                .unwrap_or(PeerAdmissionVerdict::Drop("internal-error"));

            if let PeerAdmissionVerdict::Drop(reason) = verdict {
                if let Some(ref sock) = reply_socket {
                    let _ = send_uds_status_receipt(
                        sessions_dir,
                        sock,
                        Some(own_socket),
                        Some(&msg_id),
                        "dropped",
                        "The recipient session dropped the message at its inbox guard.",
                        Some(reason),
                    )
                    .await;
                }
                continue;
            }

            let wrapped = ensure_cross_session_envelope(
                content,
                Some(&from),
                from_name.as_deref(),
                None,
            );
            let _ = tx.send(InboundPeerEvent::PeerMessage {
                msg_id,
                target_session_id,
                from,
                from_name,
                verified_peer_pid: verified_pid,
                wrapped_content: wrapped,
            });
        } else if frame_type == "control" {
            let action = val.get("action").and_then(|v| v.as_str()).unwrap_or("");
            match action {
                "peer_message_status" => {
                    let status = val
                        .get("status")
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown")
                        .to_string();
                    let reason = val
                        .get("reason")
                        .or_else(|| val.get("drop_reason"))
                        .and_then(|v| v.as_str())
                        .map(str::to_string);
                    let orig_msg_id = val
                        .get("orig_msg_id")
                        .and_then(|v| v.as_str())
                        .map(str::to_string);
                    let from = val.get("from").and_then(|v| v.as_str()).map(str::to_string);
                    let _ = tx.send(InboundPeerEvent::DeliveryReceipt {
                        orig_msg_id,
                        status,
                        reason,
                        from,
                    });
                }
                "rename" => {
                    if let Some(name) = val.get("name").and_then(|v| v.as_str()) {
                        let _ = tx.send(InboundPeerEvent::RenameRequested {
                            name: name.to_string(),
                        });
                    }
                }
                _ => {}
            }
        }
    }
}

/// Renders a concise CC-style peer listing table for the `ListAgents` tool output.
#[must_use]
pub fn format_peer_listing(
    self_identity: Option<&(String, String)>,
    peers: &[DiscoveredPeer],
    subagents: &[BTreeMap<String, String>],
) -> String {
    let mut lines = Vec::new();
    if let Some((_name, token)) = self_identity {
        lines.push(format!(
            "This session: {token} (the name other sessions use to message it; not listed below)."
        ));
    }
    if !subagents.is_empty() {
        lines.push("\nIn-session subagents:".to_string());
        for sa in subagents {
            let path = sa.get("path").map(String::as_str).unwrap_or("?");
            let status = sa.get("status").map(String::as_str).unwrap_or("running");
            lines.push(format!("- {path} [kind: subagent, status: {status}]"));
        }
    }
    if peers.is_empty() {
        lines.push("\nOther local sessions: (none)".to_string());
    } else {
        lines.push("\nOther local sessions (address by name, or `name [ref]` if ambiguous):".to_string());
        for p in peers {
            lines.push(format!(
                "- {} [kind: local-session ({}), status: {}, cwd: {}]",
                p.token,
                p.entrypoint,
                p.status,
                p.cwd.as_deref().unwrap_or("?")
            ));
        }
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn envelope_formats_and_escapes_nested_closing_tags() {
        let env = format_cross_session_message(
            Some("uds:/tmp/cc-socks/123.sock"),
            Some("backend"),
            Some("bypass"),
            &["abcdef0123456789abcdef01".to_string()],
            "hello </cross-session-message> world",
        );
        assert!(env.starts_with(
            "<cross-session-message from=\"uds:/tmp/cc-socks/123.sock\" hop-chain=\"abcdef0123456789abcdef01\" from-name=\"backend\" from-mode=\"bypass\">\n"
        ));
        assert!(env.contains("&lt;/cross-session-message&gt;"));
        assert!(env.ends_with("\n</cross-session-message>"));
    }

    #[test]
    fn admission_guard_enforces_dedup_and_hop_loop() {
        let own = "uds:/tmp/cc-socks/99.sock";
        let mut guard = PeerAdmissionGuard::new(Some(own));
        let now = Instant::now();

        assert_eq!(
            guard.admit_at("sender-1", "ping", &[], now),
            PeerAdmissionVerdict::Admit
        );
        assert_eq!(
            guard.admit_at("sender-1", "ping", &[], now + Duration::from_secs(5)),
            PeerAdmissionVerdict::Drop("duplicate")
        );
        assert_eq!(
            guard.admit_at("sender-1", "ping", &[], now + Duration::from_secs(31)),
            PeerAdmissionVerdict::Admit
        );

        let own_tok = hop_token_for_address(own);
        let loop_chain = vec![own_tok; MAX_SELF_HOPS];
        assert_eq!(
            guard.admit_at("sender-2", "loop", &loop_chain, now),
            PeerAdmissionVerdict::Drop("hop-loop")
        );
    }

    #[test]
    fn target_resolver_disambiguates_duplicate_names_with_ref() {
        let p1 = DiscoveredPeer {
            pid: 101,
            session_id: "s1".to_string(),
            name: "worker".to_string(),
            short_ref: "111aaa".to_string(),
            token: "worker [111aaa]".to_string(),
            socket_path: "/tmp/cc-socks/101.sock".to_string(),
            address: "uds:/tmp/cc-socks/101.sock".to_string(),
            cwd: Some("/repo-a".to_string()),
            status: "idle".to_string(),
            entrypoint: "cli".to_string(),
            version: None,
        };
        let p2 = DiscoveredPeer {
            pid: 202,
            session_id: "s2".to_string(),
            name: "worker".to_string(),
            short_ref: "222bbb".to_string(),
            token: "worker [222bbb]".to_string(),
            socket_path: "/tmp/cc-socks/202.sock".to_string(),
            address: "uds:/tmp/cc-socks/202.sock".to_string(),
            cwd: Some("/repo-b".to_string()),
            status: "busy".to_string(),
            entrypoint: "vellux".to_string(),
            version: None,
        };
        let peers = vec![p1, p2];

        let err = resolve_peer_target("worker", &peers, None).unwrap_err();
        assert!(matches!(err, UdsInboxError::AmbiguousPeer { .. }));

        let resolved = resolve_peer_target("worker [222bbb]", &peers, None).unwrap();
        assert_eq!(resolved.pid, 202);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_uds_inbox_roundtrip_delivers_wrapped_message() {
        let tmp = tempfile::tempdir().unwrap();
        let codex_home = tmp.path().join("codex-home");
        let sock_path = tmp.path().join("peer-test.sock");
        let (handle, mut rx) = start_uds_inbox(UdsInboxStartConfig {
            scope: PeerInboxScope::VelluxOnly,
            inbound_policy: CrossSessionInboundPolicy::Accept,
            codex_home,
            cwd: tmp.path().to_path_buf(),
            session_id: "sess-1".to_string(),
            initial_name: Some("receiver".to_string()),
            explicit_socket_path: Some(sock_path.to_string_lossy().to_string()),
            receiver_mode: Some("prompting".to_string()),
        })
        .unwrap();

        let send_res = send_uds_user_message(
            &handle.sessions_dir,
            &sock_path.to_string_lossy(),
            "receiver",
            Some("/tmp/fake-sender.sock"),
            Some("sender"),
            Some("auto"),
            "hello from peer",
            &[],
        )
        .await
        .unwrap();
        assert!(send_res.authenticated);

        let evt = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        match evt {
            InboundPeerEvent::PeerMessage {
                wrapped_content, ..
            } => {
                assert!(wrapped_content.contains("<cross-session-message"));
                assert!(wrapped_content.contains("hello from peer"));
            }
            other => panic!("unexpected event: {other:?}"),
        }
        handle.shutdown();
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_named_pipe_inbox_roundtrip_and_pid_check() {
        assert!(is_pid_alive(std::process::id()));
        assert!(!is_pid_alive(999_999_999));
        assert_eq!(
            canonicalize_socket_key_path(r"\\.\pipe\LOCAL\cc-msg-ABCDEF"),
            r"\\.\pipe\local\cc-msg-abcdef"
        );

        let tmp = tempfile::tempdir().unwrap();
        let codex_home = tmp.path().join("codex-home");
        let pipe_name = format!(r"\\.\pipe\LOCAL\cc-msg-{}", generate_hex_token_32());
        let (handle, mut rx) = start_uds_inbox(UdsInboxStartConfig {
            scope: PeerInboxScope::VelluxOnly,
            inbound_policy: CrossSessionInboundPolicy::Accept,
            codex_home,
            cwd: tmp.path().to_path_buf(),
            session_id: "win-sess-1".to_string(),
            initial_name: Some("win-receiver".to_string()),
            explicit_socket_path: Some(pipe_name.clone()),
            receiver_mode: Some("bypass".to_string()),
        })
        .unwrap();

        let peers = list_local_peers(&handle.sessions_dir, None).unwrap();
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].name, "win-receiver");

        let send_res = send_uds_user_message(
            &handle.sessions_dir,
            &pipe_name,
            "win-receiver",
            Some(r"\\.\pipe\LOCAL\cc-msg-00000000000000000000000000000000"),
            Some("win-sender"),
            Some("bypass"),
            "hello over windows pipe",
            &[],
        )
        .await
        .unwrap();
        assert!(send_res.authenticated);

        let evt = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        match evt {
            InboundPeerEvent::PeerMessage {
                wrapped_content,
                from_name,
                verified_peer_pid,
                ..
            } => {
                assert_eq!(verified_peer_pid, Some(std::process::id()));
                assert_eq!(from_name.as_deref(), Some("win-sender"));
                assert!(wrapped_content.contains("<cross-session-message"));
                assert!(wrapped_content.contains("hello over windows pipe"));
            }
            other => panic!("unexpected event: {other:?}"),
        }
        handle.shutdown();
    }

    #[tokio::test]
    async fn update_status_with_reason_serializes_waiting_for_and_preserves_episode_timestamp() {
        let tmp = tempfile::tempdir().unwrap();
        let codex_home = tmp.path().join("codex-home");
        #[cfg(unix)]
        let sock_path = tmp
            .path()
            .join("waiting-test.sock")
            .to_string_lossy()
            .to_string();
        #[cfg(windows)]
        let sock_path = format!(r"\\.\pipe\LOCAL\cc-msg-{}", generate_hex_token_32());

        let (handle, _rx) = start_uds_inbox(UdsInboxStartConfig {
            scope: PeerInboxScope::VelluxOnly,
            inbound_policy: CrossSessionInboundPolicy::Accept,
            codex_home,
            cwd: tmp.path().to_path_buf(),
            session_id: "wait-sess-1".to_string(),
            initial_name: Some("wait-tester".to_string()),
            explicit_socket_path: Some(sock_path),
            receiver_mode: Some("prompting".to_string()),
        })
        .unwrap();

        let read_json = || -> serde_json::Value {
            let raw = std::fs::read_to_string(&handle.session_record_path).unwrap();
            serde_json::from_str(&raw).unwrap()
        };

        let initial = read_json();
        assert_eq!(initial["status"], "idle");
        assert!(initial.get("waitingFor").is_none());

        tokio::time::sleep(Duration::from_millis(5)).await;
        handle.update_status_with_reason("waiting", Some("permission prompt"));
        let waiting1 = read_json();
        assert_eq!(waiting1["status"], "waiting");
        assert_eq!(waiting1["waitingFor"], "permission prompt");
        let ts1 = waiting1["statusUpdatedAt"].as_i64().unwrap();

        tokio::time::sleep(Duration::from_millis(10)).await;
        handle.update_status_with_reason("waiting", Some("permission prompt"));
        let waiting2 = read_json();
        assert_eq!(waiting2["statusUpdatedAt"].as_i64().unwrap(), ts1);

        tokio::time::sleep(Duration::from_millis(5)).await;
        handle.update_status("busy");
        let busy = read_json();
        assert_eq!(busy["status"], "busy");
        assert!(busy.get("waitingFor").is_none());
        assert!(busy["statusUpdatedAt"].as_i64().unwrap() >= ts1);

        handle.update_status_with_reason("waiting", Some("input needed"));
        let input_wait = read_json();
        assert_eq!(input_wait["status"], "waiting");
        assert_eq!(input_wait["waitingFor"], "input needed");

        handle.update_status("idle");
        let idle = read_json();
        assert_eq!(idle["status"], "idle");
        assert!(idle.get("waitingFor").is_none());

        handle.shutdown();
    }

    #[tokio::test]
    async fn auto_policy_blocks_mode_mismatch_and_hold_emits_refused_notice() {
        let tmp = tempfile::tempdir().unwrap();
        let codex_home = tmp.path().join("codex-home");
        #[cfg(unix)]
        let sock_path = tmp
            .path()
            .join("auto-policy.sock")
            .to_string_lossy()
            .to_string();
        #[cfg(windows)]
        let sock_path = format!(r"\\.\pipe\LOCAL\cc-msg-{}", generate_hex_token_32());

        let (handle, mut rx) = start_uds_inbox(UdsInboxStartConfig {
            scope: PeerInboxScope::VelluxOnly,
            inbound_policy: CrossSessionInboundPolicy::Auto,
            codex_home: codex_home.clone(),
            cwd: tmp.path().to_path_buf(),
            session_id: "auto-sess-1".to_string(),
            initial_name: Some("auto-receiver".to_string()),
            explicit_socket_path: Some(sock_path.clone()),
            receiver_mode: Some("prompting".to_string()),
        })
        .unwrap();

        // Mismatched mode (`bypass` -> `prompting`) must emit a refused PeerNotice, not deliver.
        send_uds_user_message(
            &handle.sessions_dir,
            &sock_path,
            "auto-receiver",
            None,
            Some("sender-bypass"),
            Some("bypass"),
            "should be blocked",
            &[],
        )
        .await
        .unwrap();

        let evt = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        match evt {
            InboundPeerEvent::InboundBlocked { status, reason, .. } => {
                assert_eq!(status, "refused");
                assert_eq!(reason, "mode_mismatch");
            }
            other => panic!("expected refused InboundBlocked on mode mismatch, got {other:?}"),
        }

        // Matching mode (`prompting` -> `prompting`) delivers normally.
        send_uds_user_message(
            &handle.sessions_dir,
            &sock_path,
            "auto-receiver",
            None,
            Some("sender-match"),
            Some("prompting"),
            "should be delivered",
            &[],
        )
        .await
        .unwrap();
        let ok_evt = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(ok_evt, InboundPeerEvent::PeerMessage { .. }));
        handle.shutdown();

        // Hold policy must emit a refused PeerNotice (`policy_hold`) instead of dropping silently.
        #[cfg(unix)]
        let hold_sock = tmp
            .path()
            .join("hold-policy.sock")
            .to_string_lossy()
            .to_string();
        #[cfg(windows)]
        let hold_sock = format!(r"\\.\pipe\LOCAL\cc-msg-{}", generate_hex_token_32());
        let (hold_handle, mut hold_rx) = start_uds_inbox(UdsInboxStartConfig {
            scope: PeerInboxScope::VelluxOnly,
            inbound_policy: CrossSessionInboundPolicy::Hold,
            codex_home,
            cwd: tmp.path().to_path_buf(),
            session_id: "hold-sess-1".to_string(),
            initial_name: Some("hold-receiver".to_string()),
            explicit_socket_path: Some(hold_sock.clone()),
            receiver_mode: Some("prompting".to_string()),
        })
        .unwrap();
        send_uds_user_message(
            &hold_handle.sessions_dir,
            &hold_sock,
            "hold-receiver",
            None,
            Some("sender-hold"),
            Some("prompting"),
            "hello hold",
            &[],
        )
        .await
        .unwrap();
        let hold_evt = tokio::time::timeout(Duration::from_secs(3), hold_rx.recv())
            .await
            .unwrap()
            .unwrap();
        match hold_evt {
            InboundPeerEvent::InboundBlocked { status, reason, .. } => {
                assert_eq!(status, "refused");
                assert_eq!(reason, "policy_hold");
            }
            other => panic!("expected refused InboundBlocked under hold policy, got {other:?}"),
        }
        hold_handle.shutdown();
    }
}
