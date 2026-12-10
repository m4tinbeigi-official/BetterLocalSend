// Regression tests for the web-share fixes.
use bls_core::web_share::{serve_web_share, QrAccessStatus, QrClientRequest, WebShareConfig};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::RwLock;

async fn start_web(tmp: &std::path::Path) -> (SocketAddr, Arc<RwLock<HashMap<String, QrClientRequest>>>) {
    let shared = tmp.join("shared");
    let recv = tmp.join("recv");
    tokio::fs::create_dir_all(&shared).await.unwrap();
    tokio::fs::create_dir_all(&recv).await.unwrap();
    let clients = Arc::new(RwLock::new(HashMap::new()));
    let cfg = WebShareConfig {
        shared_dir: shared,
        receive_dir: recv,
        explicit_files: None,
        qr_clients: Some(Arc::clone(&clients)),
        require_approval: true,
    };
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    tokio::spawn(async move { let _ = serve_web_share(addr, cfg).await; });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    (addr, clients)
}

async fn raw_request(addr: SocketAddr, req: &str, body: &[u8]) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    s.write_all(body).await.unwrap();
    s.flush().await.unwrap();
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    String::from_utf8_lossy(&out).lines().next().unwrap_or("").to_string()
}

// FIX C3: /upload is now gated behind approval.
#[tokio::test]
async fn c3_upload_requires_approval() {
    let tmp = std::env::temp_dir().join(format!("bls_fix_up_{}", uuid::Uuid::new_v4()));
    let (addr, clients) = start_web(&tmp).await;
    assert!(clients.read().await.is_empty());

    let body = b"attacker payload";
    let req = format!(
        "POST /upload?name=owned.txt HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    let status = raw_request(addr, &req, body).await;
    println!("upload (unapproved) -> {status}");
    assert!(status.contains("403"), "upload must be refused without approval");
    assert!(!tmp.join("recv").join("owned.txt").exists(), "nothing written");
    println!("FIX C3 verified: unapproved /upload refused 403, no file written");
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// FIX M1: UTF-8 filenames survive the round-trip.
#[tokio::test]
async fn m1_utf8_filename_preserved() {
    let tmp = std::env::temp_dir().join(format!("bls_fix_utf8_{}", uuid::Uuid::new_v4()));
    let (addr, clients) = start_web(&tmp).await;
    // Pre-approve a client so the upload passes the gate.
    let mut g = clients.write().await;
    g.insert("ok".into(), QrClientRequest {
        client_id: "ok".into(), name: "n".into(), ip: "127.0.0.1".into(), status: QrAccessStatus::Approved,
    });
    drop(g);

    let encoded = "%D8%AA%D8%B3%D8%AA.txt"; // "تست.txt"
    let body = b"data";
    let req = format!(
        "POST /upload?name={}&cid=ok HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n",
        encoded, body.len()
    );
    let status = raw_request(addr, &req, body).await;
    println!("upload -> {status}");
    let mut found = Vec::new();
    let mut rd = tokio::fs::read_dir(tmp.join("recv")).await.unwrap();
    while let Some(e) = rd.next_entry().await.unwrap() {
        found.push(e.file_name().to_string_lossy().to_string());
    }
    assert_eq!(found, vec!["تست.txt".to_string()], "UTF-8 filename preserved");
    println!("FIX M1 verified: Persian filename decoded correctly: {found:?}");
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// FIX H3: a fresh request cannot choose its own client_id; the server issues one.
#[tokio::test]
async fn h3_client_id_is_server_issued() {
    let tmp = std::env::temp_dir().join(format!("bls_fix_cid_{}", uuid::Uuid::new_v4()));
    let (addr, clients) = start_web(&tmp).await;
    tokio::fs::write(tmp.join("shared").join("secret.txt"), b"s").await.unwrap();

    // Attacker tries to claim a known id.
    let req = "POST /api/request-access?cid=attacker-chosen-id&name=x HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n";
    let resp = raw_request(addr, req, b"").await;
    println!("request-access -> {resp}");
    // The server must NOT have registered the attacker's chosen id.
    assert!(clients.read().await.get("attacker-chosen-id").is_none(), "chosen id rejected");
    assert_eq!(clients.read().await.len(), 1, "a server-generated id was created instead");
    println!("FIX H3 verified: server ignores client-chosen id and mints its own");
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// FIX C3b: /upload rejects a payload declaring more than the cap.
#[tokio::test]
async fn c3_upload_size_capped() {
    let tmp = std::env::temp_dir().join(format!("bls_fix_cap_{}", uuid::Uuid::new_v4()));
    let (addr, clients) = start_web(&tmp).await;
    clients.write().await.insert("ok".into(), QrClientRequest {
        client_id: "ok".into(), name: "n".into(), ip: "127.0.0.1".into(), status: QrAccessStatus::Approved,
    });
    let req = "POST /upload?name=big.bin&cid=ok HTTP/1.1\r\nHost: x\r\nContent-Length: 1099511627776\r\n\r\n";
    let status = raw_request(addr, req, b"").await;
    println!("huge upload -> {status}");
    assert!(status.contains("413"), "oversized upload must be refused");
    println!("FIX C3b verified: oversized upload refused with 413");
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}
