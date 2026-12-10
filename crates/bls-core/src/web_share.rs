use crate::protocol::sanitize_relative_path;
use qrcode::render::unicode;
use qrcode::QrCode;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::fs;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone)]
pub struct WebShareConfig {
    pub shared_dir: PathBuf,
    pub receive_dir: PathBuf,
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
        let (stream, _) = listener.accept().await?;
        let cfg = Arc::clone(&config);
        tokio::spawn(async move {
            let _ = handle_http(stream, cfg).await;
        });
    }
}

async fn handle_http(stream: TcpStream, cfg: Arc<WebShareConfig>) -> std::io::Result<()> {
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
        ("GET", "/api/files") => {
            let mut names = Vec::new();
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
            let body = serde_json::to_vec(&names).unwrap_or_else(|_| b"[]".to_vec());
            let hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            tx.write_all(hdr.as_bytes()).await?;
            tx.write_all(&body).await?;
        }
        ("GET", path) if path.starts_with("/download/") => {
            let raw_name = url_decode(&path["/download/".len()..]);
            if let Some(safe) = sanitize_relative_path(&raw_name) {
                let full = cfg.shared_dir.join(safe);
                if full.is_file() {
                    let data = fs::read(&full).await?;
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"{}\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        raw_name.replace('"', ""),
                        data.len()
                    );
                    tx.write_all(hdr.as_bytes()).await?;
                    tx.write_all(&data).await?;
                    return Ok(());
                }
            }
            tx.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nNot Found").await?;
        }
        ("POST", path) if path.starts_with("/upload") => {
            let raw_name = path
                .split("name=")
                .nth(1)
                .map(url_decode)
                .unwrap_or_else(|| "upload.bin".to_string());
            let mut buf = vec![0u8; content_length];
            reader.read_exact(&mut buf).await?;
            if let Some(safe) = sanitize_relative_path(&raw_name) {
                let dest = cfg.receive_dir.join(safe);
                fs::write(&dest, &buf).await?;
                tx.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK").await?;
            } else {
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
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex, 16) {
                    out.push(val as char);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(if bytes[i] == b'+' { ' ' } else { bytes[i] as char });
        i += 1;
    }
    out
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
  <div class="card">
    <h3>Send Files to Host</h3>
    <div class="drop" id="drop">Drop files here or click to upload<input type="file" id="picker" multiple hidden /></div>
    <p id="status"></p>
  </div>
  <div class="card">
    <h3>Download Shared Files</h3>
    <ul id="files"><li>Loading...</li></ul>
  </div>
<script>
const listEl = document.getElementById('files');
const statusEl = document.getElementById('status');
const picker = document.getElementById('picker');
const drop = document.getElementById('drop');
async function loadFiles() {
  const res = await fetch('/api/files');
  const items = await res.json();
  listEl.innerHTML = items.length ? items.map(f =>
    `<li><span>${f.name} (${(f.size/1024).toFixed(1)} KB)</span><a href="/download/${encodeURIComponent(f.name)}">Download</a></li>`
  ).join('') : '<li>No shared files yet.</li>';
}
async function uploadFiles(fileList) {
  for (const file of fileList) {
    statusEl.textContent = `Uploading ${file.name}...`;
    await fetch(`/upload?name=${encodeURIComponent(file.name)}`, { method: 'POST', body: file });
  }
  statusEl.textContent = 'Upload complete!';
  loadFiles();
}
drop.onclick = () => picker.click();
picker.onchange = () => uploadFiles(picker.files);
drop.ondragover = e => { e.preventDefault(); };
drop.ondrop = e => { e.preventDefault(); uploadFiles(e.dataTransfer.files); };
loadFiles();
</script>
</body>
</html>"#;
