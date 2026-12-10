use crate::compression::{compress_adaptive, decompress_exact, should_compress_path};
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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use thiserror::Error;
use tokio::fs::{self, File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, RwLock};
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

#[derive(Clone)]
pub struct ServerConfig {
    pub local_info: PeerInfo,
    pub receive_dir: PathBuf,
    pub shared_dir: Option<PathBuf>,
}

/// Shared state for a running BetterLocalSend receiver/server node.
pub struct BlsServer {
    config: ServerConfig,
    sessions: Arc<RwLock<HashMap<String, HashMap<String, FileManifest>>>>,
    file_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    latest_clipboard: Arc<RwLock<Option<ClipboardPayload>>>,
}

impl BlsServer {
    pub fn new(config: ServerConfig) -> Self {
        Self {
            config,
            sessions: Arc::new(RwLock::new(HashMap::new())),
            file_locks: Arc::new(Mutex::new(HashMap::new())),
            latest_clipboard: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn latest_clipboard(&self) -> Option<ClipboardPayload> {
        self.latest_clipboard.read().await.clone()
    }

    pub async fn serve(self: Arc<Self>, bind_addr: SocketAddr) -> Result<()> {
        fs::create_dir_all(&self.config.receive_dir).await?;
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
                    write_control_frame(&mut writer, &ControlResponse::Pong(self.config.local_info.clone())).await?;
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
                    let entries = self.list_shared_folder()?;
                    write_control_frame(&mut writer, &ControlResponse::SharedFolderList(entries)).await?;
                }
                ControlRequest::PullSharedFile { relative_path } => {
                    self.handle_pull_shared_file(&mut writer, &relative_path).await?;
                }
            }
        }
    }

    async fn handle_start_session(&self, req: TransferSessionRequest) -> Result<TransferSessionResponse> {
        let mut session_files = HashMap::new();
        let mut file_statuses = Vec::with_capacity(req.files.len());

        for f in req.files {
            let safe_rel = sanitize_relative_path(&f.relative_path)
                .ok_or_else(|| TransferError::UnsafePath(f.relative_path.clone()))?;
            let final_path = self.config.receive_dir.join(&safe_rel);
            if let Some(parent) = final_path.parent() {
                fs::create_dir_all(parent).await?;
            }

            // Check if final file already exists with identical BLAKE3 hash
            let mut already_complete = false;
            if final_path.exists() {
                if let Ok(existing_hash) = hash_file_blake3(&final_path).await {
                    if existing_hash == f.blake3_hash {
                        already_complete = true;
                    }
                }
            }

            let mut completed_chunks = Vec::new();
            if !already_complete {
                let state_path = state_path_for(&final_path);
                if state_path.exists() {
                    if let Ok(bytes) = fs::read(&state_path).await {
                        if let Ok(state) = serde_json::from_slice::<PartState>(&bytes) {
                            if state.blake3_hash == f.blake3_hash && state.total_chunks == f.total_chunks {
                                completed_chunks = state.completed_chunks.into_iter().collect();
                                completed_chunks.sort_unstable();
                            }
                        }
                    }
                }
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

        let raw_data = if header.compressed {
            decompress_exact(wire_buf, header.raw_len as usize)?
        } else {
            wire_buf.to_vec()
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
        let final_path = self.config.receive_dir.join(&safe_rel);
        let part_path = part_path_for(&final_path);
        let state_path = state_path_for(&final_path);

        let lock = self.get_file_lock(&manifest.file_id).await;
        let _guard = lock.lock().await;

        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .open(&part_path)
            .await?;

        if file.metadata().await?.len() != manifest.size {
            file.set_len(manifest.size).await?;
        }

        let offset = header.chunk_index * manifest.chunk_size as u64;
        file.seek(std::io::SeekFrom::Start(offset)).await?;
        file.write_all(&raw_data).await?;
        file.flush().await?;

        let mut state = if state_path.exists() {
            let b = fs::read(&state_path).await?;
            serde_json::from_slice::<PartState>(&b).unwrap_or(PartState {
                file_id: manifest.file_id.clone(),
                blake3_hash: manifest.blake3_hash.clone(),
                total_chunks: manifest.total_chunks,
                completed_chunks: HashSet::new(),
            })
        } else {
            PartState {
                file_id: manifest.file_id.clone(),
                blake3_hash: manifest.blake3_hash.clone(),
                total_chunks: manifest.total_chunks,
                completed_chunks: HashSet::new(),
            }
        };

        state.completed_chunks.insert(header.chunk_index);
        let state_json = serde_json::to_vec(&state)?;
        fs::write(&state_path, &state_json).await?;

        if state.completed_chunks.len() as u64 == manifest.total_chunks {
            drop(file);
            let full_hash = hash_file_blake3(&part_path).await?;
            if full_hash != manifest.blake3_hash {
                return Err(TransferError::IntegrityMismatch(manifest.relative_path.clone()));
            }
            fs::rename(&part_path, &final_path).await?;
            let _ = fs::remove_file(&state_path).await;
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
            let final_path = self.config.receive_dir.join(safe_rel);
            if let Some(parent) = final_path.parent() {
                fs::create_dir_all(parent).await?;
            }
            fs::write(&final_path, &raw_data).await?;
            received += 1;
        }
        Ok(received)
    }

    fn list_shared_folder(&self) -> Result<Vec<RemoteFileEntry>> {
        let Some(shared) = &self.config.shared_dir else {
            return Ok(Vec::new());
        };
        let mut entries = Vec::new();
        for entry in WalkDir::new(shared).min_depth(1).into_iter().filter_map(|e| e.ok()) {
            let rel = entry
                .path()
                .strip_prefix(shared)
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
        let Some(shared) = &self.config.shared_dir else {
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
}

impl Default for BlsClient {
    fn default() -> Self {
        Self {
            sender_alias: "BetterLocalSend".into(),
            streams: 12,
            chunk_size: DEFAULT_CHUNK_SIZE,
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
        let started = Instant::now();
        let mut small_files: Vec<(PathBuf, String)> = Vec::new();
        let mut large_files: Vec<(PathBuf, String, u64)> = Vec::new();

        for p in paths {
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
                let raw = fs::read(path).await?;
                let hash = blake3::hash(&raw).to_hex().to_string();
                let (wire, compressed) = if should_compress_path(path) {
                    compress_adaptive(&raw)
                } else {
                    (raw.clone(), false)
                };
                bytes_raw.fetch_add(raw.len() as u64, Ordering::Relaxed);
                bytes_wire.fetch_add(wire.len() as u64, Ordering::Relaxed);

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
                let compressed = should_compress_path(path);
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

            for _ in 0..worker_count {
                let q = Arc::clone(&queue);
                let sid = session_id.clone();
                let b_raw = Arc::clone(&bytes_raw);
                let b_wire = Arc::clone(&bytes_wire);
                handles.push(tokio::spawn(async move {
                    let stream = TcpStream::connect(addr).await?;
                    let _ = stream.set_nodelay(true);
                    let (rx, tx) = stream.into_split();
                    let mut reader = BufReader::with_capacity(256 * 1024, rx);
                    let mut writer = BufWriter::with_capacity(2 * 1024 * 1024, tx);

                    loop {
                        let job = {
                            let mut guard = q.lock().await;
                            guard.pop_front()
                        };
                        let Some(job) = job else {
                            break;
                        };

                        let mut raw_buf = vec![0u8; job.len];
                        if job.len > 0 {
                            let mut f = File::open(&job.path).await?;
                            f.seek(std::io::SeekFrom::Start(job.offset)).await?;
                            f.read_exact(&mut raw_buf).await?;
                        }
                        let chunk_hash = blake3::hash(&raw_buf).to_hex().to_string();
                        let (wire_buf, compressed) = if job.try_compress {
                            compress_adaptive(&raw_buf)
                        } else {
                            (raw_buf.clone(), false)
                        };

                        b_raw.fetch_add(raw_buf.len() as u64, Ordering::Relaxed);
                        b_wire.fetch_add(wire_buf.len() as u64, Ordering::Relaxed);

                        let hdr = ChunkHeader {
                            session_id: sid.clone(),
                            file_id: job.file_id,
                            chunk_index: job.chunk_index,
                            raw_len: raw_buf.len() as u32,
                            wire_len: wire_buf.len() as u32,
                            compressed,
                            blake3_hash: chunk_hash,
                        };
                        write_control_frame(&mut writer, &ControlRequest::PushChunk(hdr)).await?;
                        writer.write_all(&wire_buf).await?;
                        writer.flush().await?;

                        match read_control_frame::<_, ControlResponse>(&mut reader).await? {
                            ControlResponse::ChunkAck { ok: true, .. } => {}
                            ControlResponse::ChunkAck { error, .. } => {
                                return Err(TransferError::Remote(
                                    error.unwrap_or_else(|| "chunk rejected".into()),
                                ));
                            }
                            ControlResponse::Error(e) => return Err(TransferError::Remote(e)),
                            _ => return Err(TransferError::Remote("unexpected chunk ack".into())),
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

async fn write_control_frame<W: AsyncWriteExt + Unpin, T: Serialize>(
    writer: &mut W,
    msg: &T,
) -> Result<()> {
    let payload = serde_json::to_vec(msg)?;
    writer.write_all(WIRE_MAGIC).await?;
    writer.write_u32(payload.len() as u32).await?;
    writer.write_all(&payload).await?;
    writer.flush().await?;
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
