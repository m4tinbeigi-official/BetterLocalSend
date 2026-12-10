// Regression tests: filename sanitisation and approval cleanup.
use bls_core::protocol::{DeviceType, PeerInfo};
use bls_core::transfer::{BlsServer, ConflictMode, ServerConfig};
use bls_core::web_share::{serve_web_share, WebShareConfig};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn raw(addr: SocketAddr, req: &str, body: &[u8]) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    s.write_all(body).await.unwrap();
    s.flush().await.unwrap();
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    String::from_utf8_lossy(&out).to_string()
}

async fn start_open_web(tmp: &std::path::Path) -> SocketAddr {
    let shared = tmp.join("shared");
    let recv = tmp.join("recv");
    tokio::fs::create_dir_all(&shared).await.unwrap();
    tokio::fs::create_dir_all(&recv).await.unwrap();
    let cfg = WebShareConfig {
        shared_dir: shared,
        receive_dir: recv,
        explicit_files: None,
        qr_clients: None,
        require_approval: false,
    };
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    tokio::spawn(async move { let _ = serve_web_share(addr, cfg).await; });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    addr
}

// Sanitiser still neutralises a filename that tries to inject a tag.
#[tokio::test]
async fn xss_via_filename_is_neutralised_by_sanitiser() {
    let tmp = std::env::temp_dir().join(format!("bls_audit11_{}", uuid::Uuid::new_v4()));
    let addr = start_open_web(&tmp).await;

    let evil = "<img src=x onerror=alert(document.domain)>.txt";
    let enc: String = evil
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b == b'.' || b == b'-' || b == b'_' {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect();
    let req = format!(
        "POST /upload?name={} HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\n\r\n",
        enc
    );
    raw(addr, &req, b"x").await;

    let mut names = Vec::new();
    let mut rd = tokio::fs::read_dir(tmp.join("recv")).await.unwrap();
    while let Some(e) = rd.next_entry().await.unwrap() {
        names.push(e.file_name().to_string_lossy().to_string());
    }
    assert!(!names.is_empty());
    assert!(!names[0].contains('<') && !names[0].contains('>'), "angle brackets stripped");
    assert!(!names[0].contains('"'), "quotes stripped");
    println!("VERIFIED: sanitiser neutralises filename XSS: {names:?}");
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

// FIX H2: a parked approval is removed once the user responds (no leak).
#[tokio::test]
async fn h2_pending_approval_cleaned_on_response() {
    let tmp = std::env::temp_dir().join(format!("bls_fix_h2_{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let server = Arc::new(BlsServer::new(ServerConfig {
        local_info: PeerInfo {
            id: "rx".into(), alias: "rx".into(), device_type: DeviceType::Cli, port: 0,
            fingerprint: "fp".into(), capabilities: vec![], all_ips: vec![], receiving: true,
        },
        receive_dir: tmp.clone(),
        shared_dir: None,
        quick_save: false,
        conflict_mode: ConflictMode::SkipIfHashMatches,
        require_pin: None,
    }));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    let s = Arc::clone(&server);
    tokio::spawn(async move { let _ = s.serve(addr).await; });
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    let manifest = bls_core::protocol::FileManifest {
        file_id: "f".into(),
        relative_path: "a.bin".into(),
        size: 8 * 1024 * 1024,
        chunk_size: 4 * 1024 * 1024,
        total_chunks: 2,
        blake3_hash: "h".into(),
        compressed: false,
    };
    let hs = bls_core::crypto::SenderHandshake::new();
    let req = bls_core::protocol::ControlRequest::StartSession(
        bls_core::protocol::TransferSessionRequest {
            session_id: "sess".into(),
            sender_alias: "attacker".into(),
            files: vec![manifest],
            pin: None,
            sender_public_key: hs.public_key().to_vec(),
        },
    );
    let body = serde_json::to_vec(&req).unwrap();
    let mut sock = TcpStream::connect(addr).await.unwrap();
    sock.write_all(bls_core::protocol::WIRE_MAGIC).await.unwrap();
    sock.write_all(&(body.len() as u32).to_be_bytes()).await.unwrap();
    sock.write_all(&body).await.unwrap();
    sock.flush().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    assert_eq!(server.pending_incoming().await.len(), 1, "parked awaiting approval");
    // Decline it; the entry must be gone afterwards.
    assert!(server.respond_incoming("sess", false).await);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(server.pending_incoming().await.len(), 0, "entry cleaned up on response");
    println!("FIX H2 verified: parked approval removed after response");
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}
