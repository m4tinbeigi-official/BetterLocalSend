use crate::compression::{
    compress_adaptive, decrypt_chunk, decompress_exact, encrypt_chunk, should_compress_path,
};
use crate::protocol::{
    sanitize_relative_path, ChunkHeader, ClipboardPayload, ControlRequest, ControlResponse,
    FileManifest, FileResumeStatus, PeerInfo, RemoteFileEntry, SmallFileEntryHeader,
    TransferSessionRequest, TransferSessionResponse, DEFAULT_CHUNK_SIZE, SMALL_FILE_THRESHOLD,
    WIRE_MAGIC,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use thiserror::Error;
use tokio::fs::{self, File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Mutex, RwLock};
use walkdir::WalkDir;

#[derive(Debug, Error)]
pub enum TransferError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON protocol error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Invalid wire magic")]
    InvalidMagic,
    #[error("Integrity mismatch for {0}")]
    IntegrityMismatch(String),
    #[error("Invalid or unsafe path: {0}")]
    UnsafePath(String),
    #[error("Remote error: {0}")]
    Remote(String),
    #[error("Transfer paused")]
    Paused,
    #[error("Transfer cancelled")]
    Cancelled,
}

/// Thread-safe control handle for pausing, cancelling, and tracking live progress of an active transfer.
#[derive(Debug, Default)]
pub struct TransferControl {
    paused: AtomicBool,
    cancelled: AtomicBool,
    bytes_sent: AtomicU64,
    total_bytes: AtomicU64,
}

impl TransferControl {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn pause(&self) {
        self.paused.store(true, Ordering::SeqCst);
    }

    pub fn resume(&self) {
        self.paused.store(false, Ordering::SeqCst);
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    pub fn add_total_bytes(&self, bytes: u64) {
        self.total_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn add_sent_bytes(&self, bytes: u64) {
        self.bytes_sent.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn progress(&self) -> (u64, u64) {
        (
            self.bytes_sent.load(Ordering::Relaxed),
            self.total_bytes.load(Ordering::Relaxed),
        )
    }

    pub fn check(&self) -> Result<()> {
        if self.is_cancelled() {
            return Err(TransferError::Cancelled);
        }
        if self.is_paused() {
            return Err(TransferError::Paused);
        }
        Ok(())
    }
}

pub type Result<T> = std::result::Result<T, TransferError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PartState {
    file_id: String,
    blake3_hash: String,
    total_chunks: u64,
    completed_chunks: HashSet<u64>,
}

#[derive(Debug, Clone)]
pub struct TransferStats {
    pub files_sent: u64,
    pub files_skipped_existing: u64,
    pub bytes_raw: u64,
    pub bytes_wire: u64,
    pub duration_secs: f64,
    pub effective_mbps: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConflictMode {
    SkipIfHashMatches,
    AutoRename,
    Overwrite,
}

impl Default for ConflictMode {
    fn default() -> Self {
        Self::SkipIfHashMatches
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingSessionInfo {
    pub session_id: String,
    pub sender_alias: String,
    pub file_count: usize,
    pub total_bytes: u64,
    pub file_names: Vec<String>,
}

#[derive(Clone)]
pub struct ServerConfig {
    pub local_info: PeerInfo,
    pub receive_dir: PathBuf,
    pub shared_dir: Option<PathBuf>,
    pub quick_save: bool,
    pub conflict_mode: ConflictMode,
    pub require_pin: Option<String>,
}

/// Shared state for a running BetterLocalSend receiver/server node.
pub struct BlsServer {
    config: RwLock<ServerConfig>,
    sessions: Arc<RwLock<HashMap<String, HashMap<String, FileManifest>>>>,
    file_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    part_states: Arc<Mutex<HashMap<String, PartState>>>,
    latest_clipboard: Arc<RwLock<Option<ClipboardPayload>>>,
    pending_approvals: Arc<Mutex<HashMap<String, (PendingSessionInfo, oneshot::Sender<bool>)>>>,
}

impl BlsServer {
    pub fn new(config: ServerConfig) -> Self {
        Self {
            config: RwLock::new(config),
            sessions: Arc::new(RwLock::new(HashMap::new())),
            file_locks: Arc::new(Mutex::new(HashMap::new())),
            part_states: Arc::new(Mutex::new(HashMap::new())),
            latest_clipboard: Arc::new(RwLock::new(None)),
            pending_approvals: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn update_policy(
        &self,
        quick_save: bool,
        conflict_mode: ConflictMode,
        require_pin: Option<String>,
    ) {
        let mut cfg = self.config.write().await;
        cfg.quick_save = quick_save;
        cfg.conflict_mode = conflict_mode;
        cfg.require_pin = require_pin.filter(|p| !p.trim().is_empty());
    }

    pub async fn pending_incoming(&self) -> Vec<PendingSessionInfo> {
        let guard = self.pending_approvals.lock().await;
        guard.values().map(|(info, _)| info.clone()).collect()
    }

    pub async fn respond_incoming(&self, session_id: &str, accept: bool) -> bool {
        let mut guard = self.pending_approvals.lock().await;
        if let Some((_, tx)) = guard.remove(session_id) {
            let _ = tx.send(accept);
            true
        } else {
            false
        }
    }

    pub async fn latest_clipboard(&self) -> Option<ClipboardPayload> {
        self.latest_clipboard.read().await.clone()
    }

    pub async fn serve(self: Arc<Self>, bind_addr: SocketAddr) -> Result<()> {
        let receive_dir = self.config.read().await.receive_dir.clone();
        fs::create_dir_all(&receive_dir).await?;
        let listener = TcpListener::bind(bind_addr).await?;
        tracing::info!("BetterLocalSend server listening on {bind_addr}");

        loop {
            let (stream, peer_addr) = listener.accept().await?;
            let _ = stream.set_nodelay(true);
            let srv = Arc::clone(&self);
            tokio::spawn(async move {
                if let Err(e) = srv.handle_connection(stream).await {
                    tracing::debug!("connection {peer_addr} ended: {e}");
                }
            });
        }
    }

    async fn get_file_lock(&self, key: &str) -> Arc<Mutex<()>> {
        let mut map = self.file_locks.lock().await;
        map.entry(key.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    async fn handle_connection(&self, stream: TcpStream) -> Result<()> {
        let (rx, tx) = stream.into_split();
        let mut reader = BufReader::with_capacity(2 * 1024 * 1024, rx);
        let mut writer = BufWriter::with_capacity(256 * 1024, tx);

        loop {
            let req: ControlRequest = match read_control_frame(&mut reader).await {
                Ok(r) => r,
                Err(TransferError::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(());
                }
                Err(e) => return Err(e),
            };

            match req {
                ControlRequest::Ping => {
                    let info = self.config.read().await.local_info.clone();
                    write_control_frame(&mut writer, &ControlResponse::Pong(info)).await?;
                }
                ControlRequest::StartSession(session_req) => {
                    let resp = self.handle_start_session(session_req).await?;
                    write_control_frame(&mut writer, &ControlResponse::SessionAccepted(resp)).await?;
                }
                ControlRequest::PushChunk(header) => {
                    let mut wire_buf = vec![0u8; header.wire_len as usize];
                    reader.read_exact(&mut wire_buf).await?;
                    let resp = match self.handle_push_chunk(&header, &wire_buf).await {
                        Ok(()) => ControlResponse::ChunkAck {
                            file_id: header.file_id,
                            chunk_index: header.chunk_index,
                            ok: true,
                            error: None,
                        },
                        Err(e) => ControlResponse::ChunkAck {
                            file_id: header.file_id,
                            chunk_index: header.chunk_index,
                            ok: false,
                            error: Some(e.to_string()),
                        },
                    };
                    write_control_frame(&mut writer, &resp).await?;
                }
                ControlRequest::PushSmallBatch { session_id: _, count } => {
                    let resp = match self.handle_small_batch(&mut reader, count).await {
                        Ok(received_count) => ControlResponse::BatchAck {
                            received_count,
                            ok: true,
                            error: None,
                        },
                        Err(e) => ControlResponse::BatchAck {
                            received_count: 0,
                            ok: false,
                            error: Some(e.to_string()),
                        },
                    };
                    write_control_frame(&mut writer, &resp).await?;
                }
                ControlRequest::SyncClipboard(payload) => {
                    *self.latest_clipboard.write().await = Some(payload);
                    write_control_frame(&mut writer, &ControlResponse::ClipboardAck { ok: true }).await?;
                }
                ControlRequest::ListSharedFolder => {
                    let entries = self.list_shared_folder().await?;
                    write_control_frame(&mut writer, &ControlResponse::SharedFolderList(entries)).await?;
                }
                ControlRequest::PullSharedFile { relative_path } => {
                    self.handle_pull_shared_file(&mut writer, &relative_path).await?;
                }
            }
        }
    }

    async fn handle_start_session(&self, req: TransferSessionRequest) -> Result<TransferSessionResponse> {
        let cfg = self.config.read().await.clone();
        if let Some(expected_pin) = &cfg.require_pin {
            if req.pin.as_deref() != Some(expected_pin.as_str()) {
                return Ok(TransferSessionResponse {
                    accepted: false,
                    session_id: req.session_id,
                    file_statuses: Vec::new(),
                    reason: Some("Invalid or missing PIN".into()),
                });
            }
        }

        if !cfg.quick_save {
            let (tx, rx) = oneshot::channel();
            let total_bytes = req.files.iter().map(|f| f.size).sum();
            let info = PendingSessionInfo {
                session_id: req.session_id.clone(),
                sender_alias: req.sender_alias.clone(),
                file_count: req.files.len(),
                total_bytes,
                file_names: req.files.iter().take(5).map(|f| f.relative_path.clone()).collect(),
            };
            self.pending_approvals
                .lock()
                .await
                .insert(req.session_id.clone(), (info, tx));
            let approved = rx.await.unwrap_or(false);
            if !approved {
                return Ok(TransferSessionResponse {
                    accepted: false,
                    session_id: req.session_id,
                    file_statuses: Vec::new(),
                    reason: Some("Declined by receiver".into()),
                });
            }
        }

        let mut session_files = HashMap::new();
        let mut file_statuses = Vec::with_capacity(req.files.len());

        for mut f in req.files {
            let safe_rel = sanitize_relative_path(&f.relative_path)
                .ok_or_else(|| TransferError::UnsafePath(f.relative_path.clone()))?;
            let mut final_path = cfg.receive_dir.join(&safe_rel);
            if let Some(parent) = final_path.parent() {
                fs::create_dir_all(parent).await?;
            }

            let mut already_complete = false;
            if final_path.exists() {
                match cfg.conflict_mode {
                    ConflictMode::SkipIfHashMatches => {
                        if let Ok(existing_hash) = hash_file_blake3(&final_path).await {
                            if existing_hash == f.blake3_hash {
                                already_complete = true;
                            }
                        }
                    }
                    ConflictMode::AutoRename => {
                        final_path = unique_renamed_path(&final_path);
                        if let Ok(rel) = final_path.strip_prefix(&cfg.receive_dir) {
                            f.relative_path = rel.to_string_lossy().replace('\\', "/");
                        }
                    }
                    ConflictMode::Overwrite => {}
                }
            }

            let mut completed_chunks = Vec::new();
            if !already_complete {
                let part_path = part_path_for(&final_path);
                let state_path = state_path_for(&final_path);
                let mut loaded_set = HashSet::new();
                if state_path.exists() {
                    if let Ok(bytes) = fs::read(&state_path).await {
                        if let Ok(state) = serde_json::from_slice::<PartState>(&bytes) {
                            if state.blake3_hash == f.blake3_hash && state.total_chunks == f.total_chunks {
                                loaded_set = state.completed_chunks;
                                completed_chunks = loaded_set.iter().copied().collect();
                                completed_chunks.sort_unstable();
                            }
                        }
                    }
                }
                // Pre-allocate .bls-part once per file instead of checking metadata on every chunk.
                let part_file = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .read(true)
                    .open(&part_path)
                    .await?;
                if part_file.metadata().await?.len() != f.size {
                    part_file.set_len(f.size).await?;
                }
                self.part_states.lock().await.insert(
                    f.file_id.clone(),
                    PartState {
                        file_id: f.file_id.clone(),
                        blake3_hash: f.blake3_hash.clone(),
                        total_chunks: f.total_chunks,
                        completed_chunks: loaded_set,
                    },
                );
            }

            file_statuses.push(FileResumeStatus {
                file_id: f.file_id.clone(),
                completed_chunks,
                already_complete,
            });
            session_files.insert(f.file_id.clone(), f);
        }

        self.sessions.write().await.insert(req.session_id.clone(), session_files);

        Ok(TransferSessionResponse {
            accepted: true,
            session_id: req.session_id,
            file_statuses,
            reason: None,
        })
    }

    async fn handle_push_chunk(&self, header: &ChunkHeader, wire_buf: &[u8]) -> Result<()> {
        let manifest = {
            let sessions = self.sessions.read().await;
            sessions
                .get(&header.session_id)
                .and_then(|m| m.get(&header.file_id))
                .cloned()
                .ok_or_else(|| TransferError::Remote("unknown session or file_id".into()))?
        };

        let decrypted_buf: Option<Vec<u8>> = if header.encrypted {
            Some(decrypt_chunk(&header.session_id, header.chunk_index, wire_buf)?)
        } else {
            None
        };
        let payload_slice: &[u8] = decrypted_buf.as_deref().unwrap_or(wire_buf);

        let raw_data: std::borrow::Cow<'_, [u8]> = if header.compressed {
            std::borrow::Cow::Owned(decompress_exact(payload_slice, header.raw_len as usize)?)
        } else {
            std::borrow::Cow::Borrowed(payload_slice)
        };

        let actual_hash = blake3::hash(&raw_data).to_hex().to_string();
        if actual_hash != header.blake3_hash {
            return Err(TransferError::IntegrityMismatch(format!(
                "chunk {} of {}",
                header.chunk_index, manifest.relative_path
            )));
        }

        let safe_rel = sanitize_relative_path(&manifest.relative_path)
            .ok_or_else(|| TransferError::UnsafePath(manifest.relative_path.clone()))?;
        let receive_dir = self.config.read().await.receive_dir.clone();
        let final_path = receive_dir.join(&safe_rel);
        let part_path = part_path_for(&final_path);
        let state_path = state_path_for(&final_path);

        // Parallel positional write to disjoint chunk offsets without serializing all streams.
        let offset = header.chunk_index * manifest.chunk_size as u64;
        if !raw_data.is_empty() {
            let data_owned = raw_data.into_owned();
            let p_clone = part_path.clone();
            tokio::task::spawn_blocking(move || write_chunk_at(&p_clone, offset, &data_owned))
                .await
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))??;
        }

        let (is_done, snapshot_to_flush) = {
            let mut states = self.part_states.lock().await;
            let state = states.entry(manifest.file_id.clone()).or_insert_with(|| PartState {
                file_id: manifest.file_id.clone(),
                blake3_hash: manifest.blake3_hash.clone(),
                total_chunks: manifest.total_chunks,
                completed_chunks: HashSet::new(),
            });
            state.completed_chunks.insert(header.chunk_index);
            let done_cnt = state.completed_chunks.len() as u64;
            let is_done = done_cnt == manifest.total_chunks;
            let should_flush = is_done || done_cnt % 8 == 0;
            let snap = if should_flush && !is_done {
                Some(state.clone())
            } else {
                None
            };
            (is_done, snap)
        };

        if let Some(state_snap) = snapshot_to_flush {
            let state_json = serde_json::to_vec(&state_snap)?;
            let _ = fs::write(&state_path, &state_json).await;
        }

        if is_done {
            let lock = self.get_file_lock(&manifest.file_id).await;
            let _guard = lock.lock().await;
            if part_path.exists() {
                let full_hash = hash_file_blake3(&part_path).await?;
                if full_hash != manifest.blake3_hash {
                    return Err(TransferError::IntegrityMismatch(manifest.relative_path.clone()));
                }
                fs::rename(&part_path, &final_path).await?;
                let _ = fs::remove_file(&state_path).await;
                self.part_states.lock().await.remove(&manifest.file_id);
            }
        }

        Ok(())
    }

    async fn handle_small_batch<R: AsyncReadExt + Unpin>(
        &self,
        reader: &mut R,
        count: u32,
    ) -> Result<u32> {
        let mut received = 0u32;
        for _ in 0..count {
            let hdr_len = reader.read_u32().await? as usize;
            let mut hdr_buf = vec![0u8; hdr_len];
            reader.read_exact(&mut hdr_buf).await?;
            let entry: SmallFileEntryHeader = serde_json::from_slice(&hdr_buf)?;

            let mut wire_buf = vec![0u8; entry.wire_len as usize];
            reader.read_exact(&mut wire_buf).await?;

            let raw_data = if entry.compressed {
                decompress_exact(&wire_buf, entry.raw_len as usize)?
            } else {
                wire_buf
            };

            let actual_hash = blake3::hash(&raw_data).to_hex().to_string();
            if actual_hash != entry.blake3_hash {
                return Err(TransferError::IntegrityMismatch(entry.relative_path));
            }

            let safe_rel = sanitize_relative_path(&entry.relative_path)
                .ok_or_else(|| TransferError::UnsafePath(entry.relative_path.clone()))?;
            let receive_dir = self.config.read().await.receive_dir.clone();
            let final_path = receive_dir.join(safe_rel);
            if let Some(parent) = final_path.parent() {
                fs::create_dir_all(parent).await?;
            }
            fs::write(&final_path, &raw_data).await?;
            received += 1;
        }
        Ok(received)
    }

    async fn list_shared_folder(&self) -> Result<Vec<RemoteFileEntry>> {
        let shared_opt = self.config.read().await.shared_dir.clone();
        let Some(shared) = shared_opt else {
            return Ok(Vec::new());
        };
        let mut entries = Vec::new();
        for entry in WalkDir::new(&shared).min_depth(1).into_iter().filter_map(|e| e.ok()) {
            let rel = entry
                .path()
                .strip_prefix(&shared)
                .unwrap_or(entry.path())
                .to_string_lossy()
                .replace('\\', "/");
            let meta = entry.metadata().map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
            entries.push(RemoteFileEntry {
                relative_path: rel,
                size: if meta.is_dir() { 0 } else { meta.len() },
                is_dir: meta.is_dir(),
            });
        }
        Ok(entries)
    }

    async fn handle_pull_shared_file<W: AsyncWriteExt + Unpin>(
        &self,
        writer: &mut W,
        relative_path: &str,
    ) -> Result<()> {
        let shared_opt = self.config.read().await.shared_dir.clone();
        let Some(shared) = shared_opt else {
            write_control_frame(writer, &ControlResponse::Error("shared folder disabled".into())).await?;
            return Ok(());
        };
        let Some(safe_rel) = sanitize_relative_path(relative_path) else {
            write_control_frame(writer, &ControlResponse::Error("unsafe path".into())).await?;
            return Ok(());
        };
        let full_path = shared.join(safe_rel);
        if !full_path.is_file() {
            write_control_frame(writer, &ControlResponse::Error("file not found".into())).await?;
            return Ok(());
        }
        let data = fs::read(&full_path).await?;
        let hash = blake3::hash(&data).to_hex().to_string();
        write_control_frame(
            writer,
            &ControlResponse::PullFileReady {
                size: data.len() as u64,
                blake3_hash: hash,
            },
        )
        .await?;
        writer.write_all(&data).await?;
        writer.flush().await?;
        Ok(())
    }
}

/// High-speed parallel multi-stream sender client.
pub struct BlsClient {
    pub sender_alias: String,
    pub streams: usize,
    pub chunk_size: usize,
    pub use_compression: bool,
    pub pin: Option<String>,
}

impl Default for BlsClient {
    fn default() -> Self {
        Self {
            sender_alias: "BetterLocalSend".into(),
            streams: 16,
            chunk_size: DEFAULT_CHUNK_SIZE,
            use_compression: true,
            pin: None,
        }
    }
}

impl BlsClient {
    pub async fn ping(&self, addr: SocketAddr) -> Result<PeerInfo> {
        let stream = TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
        let (rx, tx) = stream.into_split();
        let mut reader = BufReader::new(rx);
        let mut writer = BufWriter::new(tx);
        write_control_frame(&mut writer, &ControlRequest::Ping).await?;
        match read_control_frame::<_, ControlResponse>(&mut reader).await? {
            ControlResponse::Pong(info) => Ok(info),
            ControlResponse::Error(e) => Err(TransferError::Remote(e)),
            _ => Err(TransferError::Remote("unexpected response".into())),
        }
    }

    pub async fn sync_clipboard(&self, addr: SocketAddr, text_or_b64: String, mime_type: String) -> Result<()> {
        let stream = TcpStream::connect(addr).await?;
        let (rx, tx) = stream.into_split();
        let mut reader = BufReader::new(rx);
        let mut writer = BufWriter::new(tx);
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        write_control_frame(
            &mut writer,
            &ControlRequest::SyncClipboard(ClipboardPayload {
                sender_alias: self.sender_alias.clone(),
                mime_type,
                data_base64_or_text: text_or_b64,
                timestamp_unix: ts,
            }),
        )
        .await?;
        match read_control_frame::<_, ControlResponse>(&mut reader).await? {
            ControlResponse::ClipboardAck { ok: true } => Ok(()),
            ControlResponse::Error(e) => Err(TransferError::Remote(e)),
            _ => Err(TransferError::Remote("clipboard sync failed".into())),
        }
    }

    pub async fn list_remote_shared(&self, addr: SocketAddr) -> Result<Vec<RemoteFileEntry>> {
        let stream = TcpStream::connect(addr).await?;
        let (rx, tx) = stream.into_split();
        let mut reader = BufReader::new(rx);
        let mut writer = BufWriter::new(tx);
        write_control_frame(&mut writer, &ControlRequest::ListSharedFolder).await?;
        match read_control_frame::<_, ControlResponse>(&mut reader).await? {
            ControlResponse::SharedFolderList(list) => Ok(list),
            ControlResponse::Error(e) => Err(TransferError::Remote(e)),
            _ => Err(TransferError::Remote("unexpected response".into())),
        }
    }

    pub async fn pull_remote_file(&self, addr: SocketAddr, relative_path: &str, dest_path: &Path) -> Result<()> {
        let stream = TcpStream::connect(addr).await?;
        let (rx, tx) = stream.into_split();
        let mut reader = BufReader::new(rx);
        let mut writer = BufWriter::new(tx);
        write_control_frame(
            &mut writer,
            &ControlRequest::PullSharedFile {
                relative_path: relative_path.to_string(),
            },
        )
        .await?;
        match read_control_frame::<_, ControlResponse>(&mut reader).await? {
            ControlResponse::PullFileReady { size, blake3_hash } => {
                let mut buf = vec![0u8; size as usize];
                reader.read_exact(&mut buf).await?;
                let actual = blake3::hash(&buf).to_hex().to_string();
                if actual != blake3_hash {
                    return Err(TransferError::IntegrityMismatch(relative_path.to_string()));
                }
                if let Some(parent) = dest_path.parent() {
                    fs::create_dir_all(parent).await?;
                }
                fs::write(dest_path, &buf).await?;
                Ok(())
            }
            ControlResponse::Error(e) => Err(TransferError::Remote(e)),
            _ => Err(TransferError::Remote("unexpected response".into())),
        }
    }

    /// Sends one or more files/directories to `addr` using:
    /// - Continuous stream batching for small files (`<= 256 KiB`)
    /// - Parallel multi-stream chunking (`self.streams`) + adaptive Zstd + resume for large files.
    pub async fn send_paths(&self, addr: SocketAddr, paths: &[PathBuf]) -> Result<TransferStats> {
        self.send_paths_with_control(addr, paths, None).await
    }

    /// Sends one or more files/directories with optional pause/cancel control.
    pub async fn send_paths_with_control(
        &self,
        addr: SocketAddr,
        paths: &[PathBuf],
        control: Option<Arc<TransferControl>>,
    ) -> Result<TransferStats> {
        self.send_paths_multipath(&[addr], paths, control).await
    }

    /// Hybrid Multi-Path send: distributes parallel TCP chunk streams across all provided
    /// network addresses (e.g. Wi-Fi + Ethernet + USB/Hotspot simultaneously) for max speed.
    pub async fn send_paths_multipath(
        &self,
        addrs: &[SocketAddr],
        paths: &[PathBuf],
        control: Option<Arc<TransferControl>>,
    ) -> Result<TransferStats> {
        let primary_addr = *addrs.first().ok_or_else(|| {
            TransferError::Remote("No target address provided".into())
        })?;
        let addr = primary_addr;
        if let Some(ctrl) = &control {
            ctrl.check()?;
        }
        let started = Instant::now();
        let mut small_files: Vec<(PathBuf, String)> = Vec::new();
        let mut large_files: Vec<(PathBuf, String, u64)> = Vec::new();

        for p in paths {
            if !p.exists() {
                return Err(TransferError::Io(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("Path does not exist: {}", p.display()),
                )));
            }
            if p.is_file() {
                let name = p
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .to_string();
                let len = fs::metadata(p).await?.len();
                if len <= SMALL_FILE_THRESHOLD && len > 0 {
                    small_files.push((p.clone(), name));
                } else {
                    large_files.push((p.clone(), name, len));
                }
            } else if p.is_dir() {
                let base_name = p
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .to_string();
                for entry in WalkDir::new(p).into_iter().filter_map(|e| e.ok()) {
                    if entry.file_type().is_file() {
                        let rel = entry.path().strip_prefix(p).unwrap_or(entry.path());
                        let rel_str = format!(
                            "{}/{}",
                            base_name,
                            rel.to_string_lossy().replace('\\', "/")
                        );
                        let len = entry.metadata().map(|m| m.len()).unwrap_or(0);
                        if len <= SMALL_FILE_THRESHOLD && len > 0 {
                            small_files.push((entry.path().to_path_buf(), rel_str));
                        } else {
                            large_files.push((entry.path().to_path_buf(), rel_str, len));
                        }
                    }
                }
            }
        }

        let bytes_raw = Arc::new(AtomicU64::new(0));
        let bytes_wire = Arc::new(AtomicU64::new(0));
        if let Some(ctrl) = &control {
            let mut total = 0u64;
            for (p, _) in &small_files {
                total += fs::metadata(p).await.map(|m| m.len()).unwrap_or(0);
            }
            for (_, _, sz) in &large_files {
                total += *sz;
            }
            ctrl.add_total_bytes(total);
        }
        let mut files_sent = 0u64;
        let mut files_skipped_existing = 0u64;
        let session_id = uuid::Uuid::new_v4().to_string();

        // 1. Send all small files in ONE continuous stream batch
        if !small_files.is_empty() {
            let stream = TcpStream::connect(addr).await?;
            let _ = stream.set_nodelay(true);
            let (rx, tx) = stream.into_split();
            let mut reader = BufReader::new(rx);
            let mut writer = BufWriter::with_capacity(512 * 1024, tx);

            write_control_frame(
                &mut writer,
                &ControlRequest::PushSmallBatch {
                    session_id: session_id.clone(),
                    count: small_files.len() as u32,
                },
            )
            .await?;

            for (path, rel_path) in &small_files {
                if let Some(ctrl) = &control {
                    ctrl.check()?;
                }
                let raw = fs::read(path).await?;
                let hash = blake3::hash(&raw).to_hex().to_string();
                let (wire, compressed) = if self.use_compression && should_compress_path(path) {
                    compress_adaptive(&raw)
                } else {
                    (raw.clone(), false)
                };
                bytes_raw.fetch_add(raw.len() as u64, Ordering::Relaxed);
                bytes_wire.fetch_add(wire.len() as u64, Ordering::Relaxed);
                if let Some(ctrl) = &control {
                    ctrl.add_sent_bytes(raw.len() as u64);
                }

                let hdr = SmallFileEntryHeader {
                    relative_path: rel_path.clone(),
                    raw_len: raw.len() as u64,
                    wire_len: wire.len() as u64,
                    compressed,
                    blake3_hash: hash,
                };
                let hdr_bytes = serde_json::to_vec(&hdr)?;
                writer.write_u32(hdr_bytes.len() as u32).await?;
                writer.write_all(&hdr_bytes).await?;
                writer.write_all(&wire).await?;
                files_sent += 1;
            }
            writer.flush().await?;

            match read_control_frame::<_, ControlResponse>(&mut reader).await? {
                ControlResponse::BatchAck { ok: true, .. } => {}
                ControlResponse::BatchAck { error, .. } => {
                    return Err(TransferError::Remote(error.unwrap_or_else(|| "batch failed".into())));
                }
                ControlResponse::Error(e) => return Err(TransferError::Remote(e)),
                _ => return Err(TransferError::Remote("unexpected batch response".into())),
            }
        }

        // 2. Send large files over N parallel streams with chunk-level resume
        if !large_files.is_empty() {
            let mut manifests = Vec::with_capacity(large_files.len());
            let mut path_by_id = HashMap::new();

            for (path, rel_path, size) in &large_files {
                let file_id = uuid::Uuid::new_v4().to_string();
                let hash = hash_file_blake3(path).await?;
                let chunk_sz = self.chunk_size;
                let total_chunks = ((*size + chunk_sz as u64 - 1) / chunk_sz as u64).max(1);
                let compressed = self.use_compression && should_compress_path(path);
                path_by_id.insert(file_id.clone(), (path.clone(), *size, chunk_sz, compressed));
                manifests.push(FileManifest {
                    file_id,
                    relative_path: rel_path.clone(),
                    size: *size,
                    chunk_size: chunk_sz,
                    total_chunks,
                    blake3_hash: hash,
                    compressed,
                });
            }

            // Control handshake
            let ctrl_stream = TcpStream::connect(addr).await?;
            let (rx, tx) = ctrl_stream.into_split();
            let mut reader = BufReader::new(rx);
            let mut writer = BufWriter::new(tx);
            write_control_frame(
                &mut writer,
                &ControlRequest::StartSession(TransferSessionRequest {
                    session_id: session_id.clone(),
                    sender_alias: self.sender_alias.clone(),
                    files: manifests.clone(),
                    pin: self.pin.clone(),
                }),
            )
            .await?;

            let resp = match read_control_frame::<_, ControlResponse>(&mut reader).await? {
                ControlResponse::SessionAccepted(r) => r,
                ControlResponse::Error(e) => return Err(TransferError::Remote(e)),
                _ => return Err(TransferError::Remote("unexpected session response".into())),
            };
            if !resp.accepted {
                return Err(TransferError::Remote(
                    resp.reason.unwrap_or_else(|| "session rejected".into()),
                ));
            }

            // Build work queue of missing chunks
            #[derive(Clone)]
            struct ChunkJob {
                file_id: String,
                path: PathBuf,
                chunk_index: u64,
                offset: u64,
                len: usize,
                try_compress: bool,
            }

            let mut jobs = VecDeque::new();
            for status in resp.file_statuses {
                if status.already_complete {
                    files_skipped_existing += 1;
                    continue;
                }
                files_sent += 1;
                let (path, size, chunk_sz, try_compress) = &path_by_id[&status.file_id];
                let done: HashSet<u64> = status.completed_chunks.into_iter().collect();
                let total_chunks = ((*size + *chunk_sz as u64 - 1) / *chunk_sz as u64).max(1);

                for idx in 0..total_chunks {
                    if done.contains(&idx) {
                        continue;
                    }
                    let offset = idx * (*chunk_sz as u64);
                    let remaining = (*size).saturating_sub(offset);
                    let len = remaining.min(*chunk_sz as u64) as usize;
                    jobs.push_back(ChunkJob {
                        file_id: status.file_id.clone(),
                        path: path.clone(),
                        chunk_index: idx,
                        offset,
                        len,
                        try_compress: *try_compress,
                    });
                }
            }

            let queue = Arc::new(Mutex::new(jobs));
            let worker_count = self.streams.max(1).min(32);
            let mut handles = Vec::with_capacity(worker_count);

            for worker_idx in 0..worker_count {
                let q = Arc::clone(&queue);
                let sid = session_id.clone();
                let b_raw = Arc::clone(&bytes_raw);
                let b_wire = Arc::clone(&bytes_wire);
                let ctrl_clone = control.clone();
                let worker_addr = addrs[worker_idx % addrs.len()];
                handles.push(tokio::spawn(async move {
                    let stream = match TcpStream::connect(worker_addr).await {
                        Ok(s) => s,
                        Err(_) => TcpStream::connect(primary_addr).await?,
                    };
                    let _ = stream.set_nodelay(true);
                    let (rx, tx) = stream.into_split();
                    let mut reader = BufReader::with_capacity(256 * 1024, rx);
                    let mut writer = BufWriter::with_capacity(2 * 1024 * 1024, tx);
                    let mut cached_file: Option<(String, File)> = None;

                    loop {
                        if let Some(ctrl) = &ctrl_clone {
                            ctrl.check()?;
                        }
                        const PIPELINE_DEPTH: usize = 4;
                        let mut batch = Vec::with_capacity(PIPELINE_DEPTH);
                        {
                            let mut guard = q.lock().await;
                            for _ in 0..PIPELINE_DEPTH {
                                if let Some(job) = guard.pop_front() {
                                    batch.push(job);
                                } else {
                                    break;
                                }
                            }
                        }
                        if batch.is_empty() {
                            break;
                        }

                        let mut sent_lens = Vec::with_capacity(batch.len());
                        for job in batch {
                            if let Some(ctrl) = &ctrl_clone {
                                ctrl.check()?;
                            }
                            let mut raw_buf = vec![0u8; job.len];
                            if job.len > 0 {
                                let reopen = cached_file
                                    .as_ref()
                                    .map(|(id, _)| id != &job.file_id)
                                    .unwrap_or(true);
                                if reopen {
                                    let f = File::open(&job.path).await?;
                                    cached_file = Some((job.file_id.clone(), f));
                                }
                                let (_, f) = cached_file.as_mut().expect("cached file");
                                f.seek(std::io::SeekFrom::Start(job.offset)).await?;
                                f.read_exact(&mut raw_buf).await?;
                            }
                            let chunk_hash = blake3::hash(&raw_buf).to_hex().to_string();
                            let raw_len = raw_buf.len() as u64;
                            let (wire_buf, compressed) = if job.try_compress {
                                compress_adaptive(&raw_buf)
                            } else {
                                (raw_buf, false)
                            };
                            let wire_buf = encrypt_chunk(&sid, job.chunk_index, &wire_buf)?;

                            b_raw.fetch_add(raw_len, Ordering::Relaxed);
                            b_wire.fetch_add(wire_buf.len() as u64, Ordering::Relaxed);

                            let hdr = ChunkHeader {
                                session_id: sid.clone(),
                                file_id: job.file_id,
                                chunk_index: job.chunk_index,
                                raw_len: raw_len as u32,
                                wire_len: wire_buf.len() as u32,
                                compressed,
                                blake3_hash: chunk_hash,
                                encrypted: true,
                            };
                            write_control_frame_buffered(&mut writer, &ControlRequest::PushChunk(hdr)).await?;
                            writer.write_all(&wire_buf).await?;
                            sent_lens.push(raw_len);
                        }
                        writer.flush().await?;

                        for raw_len in sent_lens {
                            match read_control_frame::<_, ControlResponse>(&mut reader).await? {
                                ControlResponse::ChunkAck { ok: true, .. } => {
                                    if let Some(ctrl) = &ctrl_clone {
                                        ctrl.add_sent_bytes(raw_len);
                                    }
                                }
                                ControlResponse::ChunkAck { error, .. } => {
                                    return Err(TransferError::Remote(
                                        error.unwrap_or_else(|| "chunk rejected".into()),
                                    ));
                                }
                                ControlResponse::Error(e) => return Err(TransferError::Remote(e)),
                                _ => return Err(TransferError::Remote("unexpected chunk ack".into())),
                            }
                        }
                    }
                    Ok::<(), TransferError>(())
                }));
            }

            for h in handles {
                h.await.map_err(|e| TransferError::Remote(e.to_string()))??;
            }
        }

        let elapsed = started.elapsed().as_secs_f64().max(0.000_001);
        let raw_total = bytes_raw.load(Ordering::Relaxed);
        let wire_total = bytes_wire.load(Ordering::Relaxed);
        let effective_mbps = (raw_total as f64 / (1024.0 * 1024.0)) / elapsed;

        Ok(TransferStats {
            files_sent,
            files_skipped_existing,
            bytes_raw: raw_total,
            bytes_wire: wire_total,
            duration_secs: elapsed,
            effective_mbps,
        })
    }
}

async fn write_control_frame_buffered<W: AsyncWriteExt + Unpin, T: Serialize>(
    writer: &mut W,
    msg: &T,
) -> Result<()> {
    let payload = serde_json::to_vec(msg)?;
    writer.write_all(WIRE_MAGIC).await?;
    writer.write_u32(payload.len() as u32).await?;
    writer.write_all(&payload).await?;
    Ok(())
}

async fn write_control_frame<W: AsyncWriteExt + Unpin, T: Serialize>(
    writer: &mut W,
    msg: &T,
) -> Result<()> {
    write_control_frame_buffered(writer, msg).await?;
    writer.flush().await?;
    Ok(())
}

fn write_chunk_at(path: &Path, offset: u64, data: &[u8]) -> std::io::Result<()> {
    let file = std::fs::OpenOptions::new().write(true).open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.write_all_at(data, offset)?;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut written = 0usize;
        while written < data.len() {
            let n = file.seek_write(&data[written..], offset + written as u64)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write chunk",
                ));
            }
            written += n;
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        use std::io::{Seek, Write};
        let mut f = file;
        f.seek(std::io::SeekFrom::Start(offset))?;
        f.write_all(data)?;
    }
    Ok(())
}

async fn read_control_frame<R: AsyncReadExt + Unpin, T: for<'de> Deserialize<'de>>(
    reader: &mut R,
) -> Result<T> {
    let mut magic = [0u8; 4];
    reader.read_exact(&mut magic).await?;
    if &magic != WIRE_MAGIC {
        return Err(TransferError::InvalidMagic);
    }
    let len = reader.read_u32().await? as usize;
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(serde_json::from_slice(&buf)?)
}

async fn hash_file_blake3(path: &Path) -> Result<String> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut hasher = blake3::Hasher::new();
        let mut file = std::fs::File::open(path)?;
        std::io::copy(&mut file, &mut hasher)?;
        Ok::<String, std::io::Error>(hasher.finalize().to_hex().to_string())
    })
    .await
    .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?
    .map_err(TransferError::Io)
}

fn part_path_for(final_path: &Path) -> PathBuf {
    let mut os = final_path.as_os_str().to_os_string();
    os.push(".bls-part");
    PathBuf::from(os)
}

fn state_path_for(final_path: &Path) -> PathBuf {
    let mut os = final_path.as_os_str().to_os_string();
    os.push(".bls-state.json");
    PathBuf::from(os)
}

fn unique_renamed_path(path: &Path) -> PathBuf {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("file");
    let ext = path.extension().and_then(|e| e.to_str());
    for i in 1..10_000 {
        let candidate_name = match ext {
            Some(e) if !e.is_empty() => format!("{stem} ({i}).{e}"),
            _ => format!("{stem} ({i})"),
        };
        let candidate = parent.join(candidate_name);
        if !candidate.exists() {
            return candidate;
        }
    }
    path.to_path_buf()
}
