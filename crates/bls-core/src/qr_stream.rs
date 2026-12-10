use crate::compression::{compress_adaptive, decompress_exact};
use crate::protocol::sanitize_relative_path;
use crate::web_share::qr_matrix;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::fs;

const B64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(((input.len() + 2) / 3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64_ALPHABET[((n >> 18) & 0x3F) as usize] as char);
        out.push(B64_ALPHABET[((n >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            B64_ALPHABET[((n >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64_ALPHABET[(n & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn b64_val(c: u8) -> Option<u8> {
    match c {
        b'A'..=b'Z' => Some(c - b'A'),
        b'a'..=b'z' => Some(c - b'a' + 26),
        b'0'..=b'9' => Some(c - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let bytes = s.as_bytes();
    if bytes.len() % 4 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for quad in bytes.chunks(4) {
        let v0 = b64_val(quad[0])? as u32;
        let v1 = b64_val(quad[1])? as u32;
        let pad2 = quad[2] == b'=';
        let pad3 = quad[3] == b'=';
        let v2 = if pad2 { 0 } else { b64_val(quad[2])? as u32 };
        let v3 = if pad3 { 0 } else { b64_val(quad[3])? as u32 };
        let n = (v0 << 18) | (v1 << 12) | (v2 << 6) | v3;
        out.push(((n >> 16) & 0xFF) as u8);
        if !pad2 {
            out.push(((n >> 8) & 0xFF) as u8);
        }
        if !pad3 {
            out.push((n & 0xFF) as u8);
        }
    }
    Some(out)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QrEncodedFrame {
    pub index: usize,
    pub payload: String,
    pub size: usize,
    pub modules: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QrEncodedStream {
    pub session_id: String,
    pub file_name: String,
    pub raw_len: usize,
    pub wire_len: usize,
    pub compressed: bool,
    pub total_chunks: usize,
    pub frames: Vec<QrEncodedFrame>,
}

/// Encodes a file into compressed, BLAKE3-verified QR frames for animated optical transfer.
pub async fn encode_file_to_qr_frames(
    path: &Path,
    chunk_bytes: usize,
) -> std::io::Result<QrEncodedStream> {
    let raw = fs::read(path).await?;
    let raw_len = raw.len();
    let full_hash = blake3::hash(&raw).to_hex().to_string();
    let short_hash: String = full_hash.chars().take(16).collect();
    let (wire, compressed) = compress_adaptive(&raw);
    let wire_len = wire.len();

    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file.bin")
        .replace('|', "_");
    let session_id: String = uuid::Uuid::new_v4()
        .to_string()
        .chars()
        .take(8)
        .collect();

    let step = chunk_bytes.clamp(120, 900);
    let slices: Vec<&[u8]> = if wire.is_empty() {
        vec![&[][..]]
    } else {
        wire.chunks(step).collect()
    };
    let total_chunks = slices.len();
    let comp_flag = if compressed { 1 } else { 0 };

    let mut frames = Vec::with_capacity(total_chunks);
    for (idx, slice) in slices.into_iter().enumerate() {
        let b64 = base64_encode(slice);
        // Compact wire format: BQ1|<sid>|<name>|<raw_len>|<comp>|<total>|<idx>|<hash16>|<b64>
        let payload = format!(
            "BQ1|{session_id}|{file_name}|{raw_len}|{comp_flag}|{total_chunks}|{idx}|{short_hash}|{b64}"
        );
        let (size, modules) = qr_matrix(&payload).unwrap_or((0, Vec::new()));
        frames.push(QrEncodedFrame {
            index: idx,
            payload,
            size,
            modules,
        });
    }

    Ok(QrEncodedStream {
        session_id,
        file_name,
        raw_len,
        wire_len,
        compressed,
        total_chunks,
        frames,
    })
}

#[derive(Debug, Default)]
pub struct QrStreamAssembler {
    sessions: HashMap<String, PartialQrFile>,
}

#[derive(Debug)]
struct PartialQrFile {
    file_name: String,
    raw_len: usize,
    compressed: bool,
    total_chunks: usize,
    short_hash: String,
    chunks: HashMap<usize, Vec<u8>>,
    completed_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QrIngestResult {
    pub ok: bool,
    pub session_id: String,
    pub file_name: String,
    pub received_chunks: usize,
    pub total_chunks: usize,
    pub percent: f64,
    pub completed: bool,
    pub saved_path: Option<String>,
    pub error: Option<String>,
}

impl QrStreamAssembler {
    pub fn new() -> Self {
        Self::default()
    }

    /// Ingests one scanned `BQ1|...` frame. When all chunks arrive, reassembles,
    /// decompresses, verifies BLAKE3, and writes the file into `receive_dir`.
    pub fn ingest(&mut self, frame: &str, receive_dir: &Path) -> QrIngestResult {
        let parts: Vec<&str> = frame.trim().splitn(9, '|').collect();
        if parts.len() != 9 || parts[0] != "BQ1" {
            return QrIngestResult {
                ok: false,
                session_id: String::new(),
                file_name: String::new(),
                received_chunks: 0,
                total_chunks: 0,
                percent: 0.0,
                completed: false,
                saved_path: None,
                error: Some("Invalid BQ1 QR frame".into()),
            };
        }

        let sid = parts[1].to_string();
        let file_name = parts[2].to_string();
        let Ok(raw_len) = parts[3].parse::<usize>() else {
            return Self::err(&sid, &file_name, "Invalid raw_len");
        };
        let compressed = parts[4] == "1";
        let Ok(total_chunks) = parts[5].parse::<usize>() else {
            return Self::err(&sid, &file_name, "Invalid total_chunks");
        };
        let Ok(idx) = parts[6].parse::<usize>() else {
            return Self::err(&sid, &file_name, "Invalid chunk_idx");
        };
        let short_hash = parts[7].to_string();
        let Some(chunk_bytes) = base64_decode(parts[8]) else {
            return Self::err(&sid, &file_name, "Invalid base64 payload");
        };

        let entry = self
            .sessions
            .entry(sid.clone())
            .or_insert_with(|| PartialQrFile {
                file_name: file_name.clone(),
                raw_len,
                compressed,
                total_chunks,
                short_hash,
                chunks: HashMap::new(),
                completed_path: None,
            });

        if let Some(done_path) = &entry.completed_path {
            return QrIngestResult {
                ok: true,
                session_id: sid,
                file_name: entry.file_name.clone(),
                received_chunks: entry.total_chunks,
                total_chunks: entry.total_chunks,
                percent: 100.0,
                completed: true,
                saved_path: Some(done_path.to_string_lossy().to_string()),
                error: None,
            };
        }

        if idx < entry.total_chunks {
            entry.chunks.insert(idx, chunk_bytes);
        }

        let received = entry.chunks.len();
        let total = entry.total_chunks.max(1);
        let percent = ((received as f64 / total as f64) * 100.0).clamp(0.0, 100.0);

        if received < entry.total_chunks {
            return QrIngestResult {
                ok: true,
                session_id: sid,
                file_name: entry.file_name.clone(),
                received_chunks: received,
                total_chunks: entry.total_chunks,
                percent,
                completed: false,
                saved_path: None,
                error: None,
            };
        }

        // All chunks received — reassemble, decompress, verify BLAKE3, and save.
        let mut wire = Vec::new();
        for i in 0..entry.total_chunks {
            if let Some(c) = entry.chunks.get(&i) {
                wire.extend_from_slice(c);
            }
        }

        let raw = if entry.compressed {
            match decompress_exact(&wire, entry.raw_len) {
                Ok(d) => d,
                Err(e) => return Self::err(&sid, &entry.file_name, &format!("Decompress failed: {e}")),
            }
        } else {
            wire
        };

        let actual_short: String = blake3::hash(&raw).to_hex().to_string().chars().take(16).collect();
        if actual_short != entry.short_hash {
            return Self::err(&sid, &entry.file_name, "BLAKE3 integrity mismatch");
        }

        let Some(safe_rel) = sanitize_relative_path(&entry.file_name) else {
            return Self::err(&sid, &entry.file_name, "Unsafe filename");
        };
        if let Err(e) = std::fs::create_dir_all(receive_dir) {
            return Self::err(&sid, &entry.file_name, &e.to_string());
        }
        let dest = receive_dir.join(safe_rel);
        if let Err(e) = std::fs::write(&dest, &raw) {
            return Self::err(&sid, &entry.file_name, &e.to_string());
        }
        entry.completed_path = Some(dest.clone());

        QrIngestResult {
            ok: true,
            session_id: sid,
            file_name: entry.file_name.clone(),
            received_chunks: entry.total_chunks,
            total_chunks: entry.total_chunks,
            percent: 100.0,
            completed: true,
            saved_path: Some(dest.to_string_lossy().to_string()),
            error: None,
        }
    }

    fn err(sid: &str, name: &str, msg: &str) -> QrIngestResult {
        QrIngestResult {
            ok: false,
            session_id: sid.to_string(),
            file_name: name.to_string(),
            received_chunks: 0,
            total_chunks: 0,
            percent: 0.0,
            completed: false,
            saved_path: None,
            error: Some(msg.to_string()),
        }
    }
}
