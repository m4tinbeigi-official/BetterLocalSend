pub mod compression;
pub mod crypto;
pub mod discovery;
pub mod network;
pub mod protocol;
pub mod qr_stream;
pub mod transfer;
pub mod web_share;

#[cfg(test)]
mod tests {
    use crate::protocol::{DeviceType, PeerInfo};
    use crate::transfer::{BlsClient, BlsServer, ConflictMode, ServerConfig};
    use std::net::SocketAddr;
    use std::sync::Arc;
    use tokio::fs;

    #[tokio::test]
    async fn parallel_large_and_batched_small_transfer_works() {
        let tmp = std::env::temp_dir().join(format!("bls_test_{}", uuid::Uuid::new_v4()));
        let src_dir = tmp.join("src");
        let dst_dir = tmp.join("dst");
        let shared_dir = tmp.join("shared");
        fs::create_dir_all(&src_dir).await.unwrap();
        fs::create_dir_all(&dst_dir).await.unwrap();
        fs::create_dir_all(&shared_dir).await.unwrap();

        // Create 15 small text files (batched stream + Zstd)
        let small_folder = src_dir.join("notes");
        fs::create_dir_all(&small_folder).await.unwrap();
        for i in 0..15 {
            let p = small_folder.join(format!("note_{i}.txt"));
            fs::write(&p, format!("BetterLocalSend note #{i}\n").repeat(20))
                .await
                .unwrap();
        }

        // Create a large file (> 256 KiB) to exercise multi-stream chunking + BLAKE3
        let large_file = src_dir.join("big_payload.bin");
        let large_data = vec![0x42u8; 3 * 1024 * 1024 + 123];
        fs::write(&large_file, &large_data).await.unwrap();

        let server = Arc::new(BlsServer::new(ServerConfig {
            local_info: PeerInfo {
                id: "node-rx".into(),
                alias: "TestReceiver".into(),
                device_type: DeviceType::Cli,
                port: 0,
                fingerprint: "fp-rx".into(),
                capabilities: vec!["parallel".into(), "zstd".into(), "batch".into()],
                all_ips: vec!["127.0.0.1".into()],
                receiving: true,
            },
            receive_dir: dst_dir.clone(),
            shared_dir: Some(shared_dir.clone()),
            quick_save: true,
            conflict_mode: ConflictMode::SkipIfHashMatches,
            require_pin: None,
        }));

        // Bind to ephemeral port
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr: SocketAddr = listener.local_addr().unwrap();
        drop(listener);

        let srv_handle = Arc::clone(&server);
        tokio::spawn(async move {
            let _ = srv_handle.serve(addr).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;

        let client = BlsClient {
            sender_alias: "TestSender".into(),
            streams: 4,
            ..Default::default()
        };

        let stats = client
            .send_paths(addr, &[small_folder, large_file.clone()])
            .await
            .unwrap();
        assert_eq!(stats.files_sent, 16);
        assert_eq!(stats.files_skipped_existing, 0);

        // Verify received files match byte-for-byte
        let received_large = fs::read(dst_dir.join("big_payload.bin")).await.unwrap();
        assert_eq!(received_large, large_data);
        let received_note = fs::read_to_string(dst_dir.join("notes/note_7.txt"))
            .await
            .unwrap();
        assert!(received_note.contains("BetterLocalSend note #7"));

        // Re-sending should skip existing large file via BLAKE3 deduplication
        let stats2 = client.send_paths(addr, &[large_file]).await.unwrap();
        assert_eq!(stats2.files_skipped_existing, 1);

        // Test clipboard sync
        client
            .sync_clipboard(addr, "Hello from BetterLocalSend!".into(), "text/plain".into())
            .await
            .unwrap();
        let clip = server.latest_clipboard().await.unwrap();
        assert_eq!(clip.data_base64_or_text, "Hello from BetterLocalSend!");

        let _ = fs::remove_dir_all(&tmp).await;
    }
}
