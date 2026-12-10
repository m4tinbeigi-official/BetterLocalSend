use serde::{Deserialize, Serialize};

/// Magic header for BetterLocalSend binary framing ("BLS1").
pub const WIRE_MAGIC: &[u8; 4] = b"BLS1";

/// Default TCP/UDP port for BetterLocalSend.
pub const DEFAULT_PORT: u16 = 53318;

/// Default UDP multicast address for LAN discovery.
pub const DEFAULT_MULTICAST_ADDR: &str = "224.0.0.168";

/// Default chunk size for parallel large-file transfers (4 MiB).
pub const DEFAULT_CHUNK_SIZE: usize = 4 * 1024 * 1024;

/// Files at or below this size are eligible for continuous stream batching.
pub const SMALL_FILE_THRESHOLD: u64 = 256 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum DeviceType {
    Android,
    Ios,
    Windows,
    MacOs,
    Linux,
    Cli,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerInfo {
    pub id: String,
    pub alias: String,
    pub device_type: DeviceType,
    pub port: u16,
    pub fingerprint: String,
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub all_ips: Vec<String>,
    #[serde(default)]
    pub receiving: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileManifest {
    pub file_id: String,
    /// Relative path (using forward slashes) to preserve directory structure safely.
    pub relative_path: String,
    pub size: u64,
    pub chunk_size: usize,
    pub total_chunks: u64,
    pub blake3_hash: String,
    pub compressed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferSessionRequest {
    pub session_id: String,
    pub sender_alias: String,
    pub files: Vec<FileManifest>,
    #[serde(default)]
    pub pin: Option<String>,
    /// Sender's ephemeral X25519 public key for this session.
    #[serde(default)]
    pub sender_public_key: Vec<u8>,
}

/// Sent in reply once the receiver has decided, carrying the receiver's public key.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferSessionResponse {
    pub accepted: bool,
    pub session_id: String,
    pub file_statuses: Vec<FileResumeStatus>,
    pub reason: Option<String>,
    /// Receiver's X25519 public key, present only when the session was accepted.
    #[serde(default)]
    pub receiver_public_key: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileResumeStatus {
    pub file_id: String,
    /// Chunk indices already verified and persisted on the receiver.
    pub completed_chunks: Vec<u64>,
    pub already_complete: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkHeader {
    pub session_id: String,
    pub file_id: String,
    pub chunk_index: u64,
    pub raw_len: u32,
    pub wire_len: u32,
    pub compressed: bool,
    pub blake3_hash: String,
    #[serde(default)]
    pub encrypted: bool,
    /// Random per-chunk nonce. Never reused, so keystream reuse is impossible.
    #[serde(default)]
    pub nonce: Vec<u8>,
}

impl ChunkHeader {
    /// Builds the AEAD associated data so lengths and indices are authenticated.
    pub fn aad(&self) -> Vec<u8> {
        format!(
            "{}|{}|{}|{}|{}|{}",
            self.session_id, self.file_id, self.chunk_index, self.raw_len, self.wire_len, self.compressed
        )
        .into_bytes()
    }
}

/// First message on the small-file path, so it can be authenticated the same way
/// as a large-file session instead of bypassing the gate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmallBatchRequest {
    pub session_id: String,
    pub sender_alias: String,
    pub count: u32,
    #[serde(default)]
    pub pin: Option<String>,
    #[serde(default)]
    pub sender_public_key: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmallBatchResponse {
    pub accepted: bool,
    pub reason: Option<String>,
    #[serde(default)]
    pub receiver_public_key: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmallFileEntryHeader {
    pub relative_path: String,
    pub raw_len: u64,
    pub wire_len: u64,
    pub compressed: bool,
    pub blake3_hash: String,
    /// Random per-frame nonce.
    #[serde(default)]
    pub nonce: Vec<u8>,
}

impl SmallFileEntryHeader {
    /// AEAD associated data binding lengths and path to the ciphertext.
    pub fn aad(&self) -> Vec<u8> {
        format!(
            "{}|{}|{}|{}",
            self.relative_path, self.raw_len, self.wire_len, self.compressed
        )
        .into_bytes()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClipboardPayload {
    pub sender_alias: String,
    pub mime_type: String,
    pub data_base64_or_text: String,
    pub timestamp_unix: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteFileEntry {
    pub relative_path: String,
    pub size: u64,
    pub is_dir: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum ControlRequest {
    Ping,
    StartSession(TransferSessionRequest),
    PushChunk(ChunkHeader),
    /// Small-file batch handshake; carries PIN and the sender's public key.
    PushSmallBatch(SmallBatchRequest),
    SyncClipboard(ClipboardPayload),
    ListSharedFolder,
    PullSharedFile { relative_path: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum ControlResponse {
    Pong(PeerInfo),
    SessionAccepted(TransferSessionResponse),
    ChunkAck { file_id: String, chunk_index: u64, ok: bool, error: Option<String> },
    BatchAck { received_count: u32, ok: bool, error: Option<String> },
    /// Reply to a small-file handshake, carrying the receiver's public key when accepted.
    SmallBatchAccepted(SmallBatchResponse),
    ClipboardAck { ok: bool },
    SharedFolderList(Vec<RemoteFileEntry>),
    PullFileReady { size: u64, blake3_hash: String },
    Error(String),
}

/// Sanitizes a relative path from a peer to prevent path traversal attacks
/// and ensure cross-OS filename compatibility (Windows/macOS/Linux/Android/iOS).
pub fn sanitize_relative_path(raw: &str) -> Option<std::path::PathBuf> {
    let normalized = raw.replace('\\', "/");
    let mut clean = std::path::PathBuf::new();
    for segment in normalized.split('/') {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if segment == ".." {
            return None;
        }
        let safe_seg: String = segment
            .chars()
            .map(|c| match c {
                '<' | '>' | ':' | '"' | '|' | '?' | '*' => '_',
                c if c.is_control() => '_',
                c => c,
            })
            .collect();
        let trimmed = safe_seg.trim_end_matches([' ', '.']);
        if trimmed.is_empty() {
            continue;
        }
        clean.push(trimmed);
    }
    if clean.as_os_str().is_empty() {
        None
    } else {
        Some(clean)
    }
}
