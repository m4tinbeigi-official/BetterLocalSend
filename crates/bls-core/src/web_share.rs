use crate::protocol::sanitize_relative_path;
use qrcode::render::unicode;
use qrcode::QrCode;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::fs;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

/// Largest accepted browser upload.
const MAX_UPLOAD_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum QrAccessStatus {
    Pending,
    Approved,
    Declined,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QrClientRequest {
    pub client_id: String,
    pub name: String,
    pub ip: String,
    pub status: QrAccessStatus,
}

#[derive(Clone)]
pub struct WebShareConfig {
    pub shared_dir: PathBuf,
    pub receive_dir: PathBuf,
    pub explicit_files: Option<Arc<RwLock<Vec<PathBuf>>>>,
    pub qr_clients: Option<Arc<RwLock<HashMap<String, QrClientRequest>>>>,
    pub require_approval: bool,
}

/// Renders a terminal-friendly Unicode QR code for a URL.
pub fn render_qr_terminal(url: &str) -> String {
    match QrCode::new(url.as_bytes()) {
        Ok(code) => code
            .render::<unicode::Dense1x2>()
            .dark_color(unicode::Dense1x2::Light)
            .light_color(unicode::Dense1x2::Dark)
            .build(),
        Err(_) => url.to_string(),
    }
}

/// Returns `(width, modules_0_or_1)` for rendering a QR code in GUI clients.
pub fn qr_matrix(text: &str) -> Option<(usize, Vec<u8>)> {
    let code = QrCode::new(text.as_bytes()).ok()?;
    let width = code.width();
    let modules = code
        .into_colors()
        .into_iter()
        .map(|c| match c {
            qrcode::Color::Dark => 1u8,
            qrcode::Color::Light => 0u8,
        })
        .collect();
    Some((width, modules))
}

/// Starts a lightweight Two-Way Web Share HTTP/1.1 server:
/// - `GET /` serves an interactive HTML5 drag-and-drop upload & download page
/// - `GET /api/files` lists shared files as JSON
/// - `GET /download/<name>` downloads a shared file
/// - `POST /upload?name=<filename>` saves an uploaded file from any browser
pub async fn serve_web_share(bind_addr: SocketAddr, config: WebShareConfig) -> std::io::Result<()> {
    fs::create_dir_all(&config.shared_dir).await?;
    fs::create_dir_all(&config.receive_dir).await?;
    let listener = TcpListener::bind(bind_addr).await?;
    let config = Arc::new(config);

    loop {
        let (stream, peer_addr) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let cfg = Arc::clone(&config);
        tokio::spawn(async move {
            let _ = handle_http(stream, peer_addr, cfg).await;
        });
    }
}

async fn is_client_approved(cfg: &WebShareConfig, query_or_path: &str) -> bool {
    if !cfg.require_approval {
        return true;
    }
    let Some(lock) = &cfg.qr_clients else {
        return false;
    };
    let cid = query_param(query_or_path, "cid").unwrap_or_default();
    if cid.is_empty() {
        return false;
    }
    let guard = lock.read().await;
    matches!(
        guard.get(&cid).map(|c| c.status),
        Some(QrAccessStatus::Approved)
    )
}

fn query_param(target: &str, key: &str) -> Option<String> {
    let (_, query) = target.split_once('?')?;
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == key {
                return Some(url_decode(v));
            }
        }
    }
    None
}

async fn handle_http(
    stream: TcpStream,
    peer_addr: SocketAddr,
    cfg: Arc<WebShareConfig>,
) -> std::io::Result<()> {
    let (rx, mut tx) = stream.into_split();
    let mut reader = BufReader::new(rx);

    let mut request_line = String::new();
    if reader.read_line(&mut request_line).await? == 0 {
        return Ok(());
    }
    let parts: Vec<&str> = request_line.split_whitespace().collect();
    if parts.len() < 2 {
        return Ok(());
    }
    let method = parts[0];
    let target = parts[1];

    let mut content_length: usize = 0;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse().unwrap_or(0);
            }
        }
    }

    match (method, target) {
        ("GET", "/") => {
            let html = INDEX_HTML.as_bytes();
            let hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                html.len()
            );
            tx.write_all(hdr.as_bytes()).await?;
            tx.write_all(html).await?;
        }
        ("POST", path) if path.starts_with("/api/request-access") => {
            if content_length > 0 {
                let mut discard = vec![0u8; content_length];
                let _ = reader.read_exact(&mut discard).await;
            }
            let ip = peer_addr.ip().to_string();
            let raw_name = query_param(path, "name")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| format!("Device ({ip})"));
            // A client may present its previously-issued id to poll status, but a brand
            // new request always gets a server-generated CSPRNG id. The id is never
            // attacker-chosen, so an id cannot be guessed into someone else's approval.
            let presented = query_param(path, "cid").filter(|s| !s.is_empty());
            let cid = match (&cfg.qr_clients, presented.clone()) {
                (Some(lock), Some(existing)) => {
                    if lock.read().await.contains_key(&existing) {
                        existing
                    } else {
                        uuid::Uuid::new_v4().to_string()
                    }
                }
                _ => uuid::Uuid::new_v4().to_string(),
            };

            let status = if !cfg.require_approval {
                QrAccessStatus::Approved
            } else if let Some(lock) = &cfg.qr_clients {
                let mut guard = lock.write().await;
                let entry = guard.entry(cid.clone()).or_insert_with(|| QrClientRequest {
                    client_id: cid.clone(),
                    name: raw_name.clone(),
                    ip: ip.clone(),
                    status: QrAccessStatus::Pending,
                });
                if entry.name != raw_name && !raw_name.starts_with("Device (") {
                    entry.name = raw_name;
                }
                entry.status
            } else {
                QrAccessStatus::Declined
            };

            let body = serde_json::json!({
                "client_id": cid,
                "status": status,
                "require_approval": cfg.require_approval
            })
            .to_string();
            let hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            tx.write_all(hdr.as_bytes()).await?;
            tx.write_all(body.as_bytes()).await?;
        }
        ("GET", path) if path.starts_with("/api/access-status") => {
            let cid = query_param(path, "cid").unwrap_or_default();
            let status = if !cfg.require_approval {
                QrAccessStatus::Approved
            } else if let Some(lock) = &cfg.qr_clients {
                let guard = lock.read().await;
                guard
                    .get(&cid)
                    .map(|c| c.status)
                    .unwrap_or(QrAccessStatus::Pending)
            } else {
                QrAccessStatus::Declined
            };
            let body = serde_json::json!({
                "status": status,
                "require_approval": cfg.require_approval
            })
            .to_string();
            let hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            tx.write_all(hdr.as_bytes()).await?;
            tx.write_all(body.as_bytes()).await?;
        }
        ("GET", path) if path == "/api/files" || path.starts_with("/api/files?") => {
            if !is_client_approved(&cfg, path).await {
                tx.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 16\r\n\r\nApproval pending").await?;
                return Ok(());
            }
            let mut names = Vec::new();
            let explicit_list = if let Some(lock) = &cfg.explicit_files {
                lock.read().await.clone()
            } else {
                Vec::new()
            };

            if !explicit_list.is_empty() {
                for p in explicit_list {
                    if let Ok(meta) = fs::metadata(&p).await {
                        if meta.is_file() {
                            if let Some(fname) = p.file_name() {
                                names.push(serde_json::json!({
                                    "name": fname.to_string_lossy(),
                                    "size": meta.len()
                                }));
                            }
                        }
                    }
                }
            } else {
                let mut entries = fs::read_dir(&cfg.shared_dir).await?;
                while let Some(entry) = entries.next_entry().await? {
                    if let Ok(meta) = entry.metadata().await {
                        if meta.is_file() {
                            names.push(serde_json::json!({
                                "name": entry.file_name().to_string_lossy(),
                                "size": meta.len()
                            }));
                        }
                    }
                }
            }
            let body = serde_json::to_vec(&names).unwrap_or_else(|_| b"[]".to_vec());
            let hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            tx.write_all(hdr.as_bytes()).await?;
            tx.write_all(&body).await?;
        }
        ("GET", path) if path.starts_with("/download/") => {
            if !is_client_approved(&cfg, path).await {
                tx.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 16\r\n\r\nApproval pending").await?;
                return Ok(());
            }
            let path_only = path.split('?').next().unwrap_or(path);
            let raw_name = url_decode(&path_only["/download/".len()..]);
            let mut target_file: Option<PathBuf> = None;

            if let Some(lock) = &cfg.explicit_files {
                let list = lock.read().await;
                for p in list.iter() {
                    if p.file_name().and_then(|n| n.to_str()) == Some(raw_name.as_str()) && p.is_file() {
                        target_file = Some(p.clone());
                        break;
                    }
                }
            }

            if target_file.is_none() {
                if let Some(safe) = sanitize_relative_path(&raw_name) {
                    let full = cfg.shared_dir.join(safe);
                    if full.is_file() {
                        target_file = Some(full);
                    }
                }
            }

            if let Some(full) = target_file {
                let mut file = fs::File::open(&full).await?;
                let file_len = file.metadata().await?.len();
                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"{}\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    raw_name.replace('"', ""),
                    file_len
                );
                tx.write_all(hdr.as_bytes()).await?;
                let mut buf = vec![0u8; 256 * 1024];
                loop {
                    let n = file.read(&mut buf).await?;
                    if n == 0 {
                        break;
                    }
                    tx.write_all(&buf[..n]).await?;
                }
                tx.flush().await?;
                return Ok(());
            }
            tx.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nNot Found").await?;
        }
        ("POST", path) if path.starts_with("/upload") => {
            // Uploads require the same approval as downloads.
            if !is_client_approved(&cfg, path).await {
                tx.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 16\r\n\r\nApproval pending").await?;
                tx.flush().await?;
                return Ok(());
            }
            if content_length as u64 > MAX_UPLOAD_BYTES {
                tx.write_all(b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 7\r\n\r\nToo big")
                    .await?;
                tx.flush().await?;
                return Ok(());
            }
            let raw_name = query_param(path, "name")
                .unwrap_or_else(|| "upload.bin".to_string());
            if let Some(safe) = sanitize_relative_path(&raw_name) {
                let dest = cfg.receive_dir.join(safe);
                if let Some(parent) = dest.parent() {
                    fs::create_dir_all(parent).await?;
                }
                let mut out_file = fs::File::create(&dest).await?;
                let mut remaining = content_length;
                let mut buf = vec![0u8; 256 * 1024];
                while remaining > 0 {
                    let to_read = remaining.min(buf.len());
                    let n = reader.read(&mut buf[..to_read]).await?;
                    if n == 0 {
                        break;
                    }
                    out_file.write_all(&buf[..n]).await?;
                    remaining -= n;
                }
                out_file.flush().await?;
                tx.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK").await?;
            } else {
                let mut remaining = content_length;
                let mut buf = vec![0u8; 64 * 1024];
                while remaining > 0 {
                    let to_read = remaining.min(buf.len());
                    let n = reader.read(&mut buf[..to_read]).await?;
                    if n == 0 {
                        break;
                    }
                    remaining -= n;
                }
                tx.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 11\r\n\r\nUnsafe Path").await?;
            }
        }
        _ => {
            tx.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nNot Found").await?;
        }
    }
    tx.flush().await?;
    Ok(())
}

fn url_decode(s: &str) -> String {
    // Decode percent escapes into raw bytes, then interpret the whole run as UTF-8.
    // Casting byte-by-byte to char mangles any multi-byte filename.
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                if let (Some(h), Some(l)) = (hi, lo) {
                    out.push((h * 16 + l) as u8);
                    i += 3;
                    continue;
                }
                out.push(b'%');
                i += 1;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

const INDEX_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>BetterLocalSend — Two-Way Web Share</title>
<style>
  body { font-family: system-ui, sans-serif; background: #0f172a; color: #e2e8f0; max-width: 720px; margin: 40px auto; padding: 0 16px; }
  .card { background: #1e293b; border-radius: 14px; padding: 20px; margin-bottom: 20px; border: 1px solid #334155; }
  .drop { border: 2px dashed #38bdf8; border-radius: 12px; padding: 28px; text-align: center; cursor: pointer; }
  a { color: #38bdf8; text-decoration: none; }
  li { margin: 8px 0; display: flex; justify-content: space-between; }
</style>
</head>
<body>
  <h1>BetterLocalSend Web Share</h1>
  <div class="card" id="gateCard">
    <h3>Sender Approval Required</h3>
    <p id="gateStatus">Connecting to sender...</p>
    <div style="display:flex;gap:8px;margin-top:10px;">
      <input id="myName" placeholder="Your name (optional)" style="flex:1;padding:10px;border-radius:8px;border:1px solid #334155;background:#0f172a;color:#e2e8f0;" />
      <button id="reqBtn" style="background:#38bdf8;color:#0f172a;border:none;padding:10px 16px;border-radius:8px;font-weight:700;cursor:pointer;">Request Access</button>
    </div>
  </div>
  <div class="card" id="downloadCard" style="display:none;">
    <div style="display:flex;justify-content:space-between;align-items:center;">
      <h3>Download Shared Files</h3>
      <button id="dlAll" style="background:#38bdf8;color:#0f172a;border:none;padding:8px 14px;border-radius:8px;font-weight:700;cursor:pointer;">Download All</button>
    </div>
    <ul id="files"><li>Loading...</li></ul>
  </div>
  <div class="card">
    <h3>Send Files to Host</h3>
    <div class="drop" id="drop">Drop files here or click to upload<input type="file" id="picker" multiple hidden /></div>
    <p id="status"></p>
  </div>
<script>
const listEl = document.getElementById('files');
const statusEl = document.getElementById('status');
const picker = document.getElementById('picker');
const drop = document.getElementById('drop');
const dlAll = document.getElementById('dlAll');
const gateCard = document.getElementById('gateCard');
const gateStatus = document.getElementById('gateStatus');
const downloadCard = document.getElementById('downloadCard');
const myName = document.getElementById('myName');
const reqBtn = document.getElementById('reqBtn');
let clientId = localStorage.getItem('bls_cid') || '';
let currentItems = [];

async function requestAccess() {
  const name = encodeURIComponent(myName.value.trim());
  const res = await fetch(`/api/request-access?cid=${encodeURIComponent(clientId)}&name=${name}`, { method: 'POST' });
  const data = await res.json();
  clientId = data.client_id;
  localStorage.setItem('bls_cid', clientId);
  updateGate(data.status);
}

function updateGate(st) {
  if (st === 'approved') {
    gateCard.style.display = 'none';
    downloadCard.style.display = 'block';
    loadFiles();
  } else if (st === 'declined') {
    gateCard.style.display = 'block';
    downloadCard.style.display = 'none';
    gateStatus.textContent = 'Access declined by sender.';
  } else {
    gateCard.style.display = 'block';
    downloadCard.style.display = 'none';
    gateStatus.textContent = 'Waiting for sender to approve your device...';
  }
}

async function pollAccess() {
  if (!clientId) {
    await requestAccess();
    return;
  }
  const res = await fetch(`/api/access-status?cid=${encodeURIComponent(clientId)}`);
  const data = await res.json();
  updateGate(data.status);
}

async function loadFiles() {
  const res = await fetch(`/api/files?cid=${encodeURIComponent(clientId)}`);
  if (!res.ok) return;
  const items = await res.json();
  currentItems = items;
  listEl.innerHTML = items.length ? items.map(f =>
    `<li><span>${f.name} (${(f.size/1024).toFixed(1)} KB)</span><a href="/download/${encodeURIComponent(f.name)}?cid=${encodeURIComponent(clientId)}">Download</a></li>`
  ).join('') : '<li>No shared files yet.</li>';
}

dlAll.onclick = async () => {
  for (const f of currentItems) {
    const a = document.createElement('a');
    a.href = `/download/${encodeURIComponent(f.name)}?cid=${encodeURIComponent(clientId)}`;
    a.download = f.name;
    document.body.appendChild(a);
    a.click();
    a.remove();
    await new Promise(r => setTimeout(r, 350));
  }
};
reqBtn.onclick = requestAccess;
async function uploadFiles(fileList) {
  for (const file of fileList) {
    statusEl.textContent = `Uploading ${file.name}...`;
    await fetch(`/upload?name=${encodeURIComponent(file.name)}&cid=${encodeURIComponent(clientId)}`, { method: 'POST', body: file });
  }
  statusEl.textContent = 'Upload complete!';
  loadFiles();
}
drop.onclick = () => picker.click();
picker.onchange = () => uploadFiles(picker.files);
drop.ondragover = e => { e.preventDefault(); };
drop.ondrop = e => { e.preventDefault(); uploadFiles(e.dataTransfer.files); };
pollAccess();
setInterval(pollAccess, 1200);
</script>
</body>
</html>"#;
