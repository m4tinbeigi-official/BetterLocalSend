use anyhow::Result;
use bls_core::discovery::{run_discovery, DiscoveredPeer};
use bls_core::protocol::{DeviceType, PeerInfo, DEFAULT_PORT};
use bls_core::transfer::{BlsClient, BlsServer, ConflictMode, ServerConfig};
use bls_core::web_share::{render_qr_terminal, serve_web_share, WebShareConfig};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::RwLock;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        print_usage();
        return Ok(());
    }

    match args[1].as_str() {
        "listen" => {
            let mut port = DEFAULT_PORT;
            let mut dir = PathBuf::from("./downloads");
            let mut shared: Option<PathBuf> = None;
            let mut alias = "BetterLocalSend-Node".to_string();

            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--port" if i + 1 < args.len() => {
                        port = args[i + 1].parse()?;
                        i += 2;
                    }
                    "--dir" if i + 1 < args.len() => {
                        dir = PathBuf::from(&args[i + 1]);
                        i += 2;
                    }
                    "--share-dir" if i + 1 < args.len() => {
                        shared = Some(PathBuf::from(&args[i + 1]));
                        i += 2;
                    }
                    "--alias" if i + 1 < args.len() => {
                        alias = args[i + 1].clone();
                        i += 2;
                    }
                    _ => i += 1,
                }
            }

            let info = PeerInfo {
                id: uuid::Uuid::new_v4().to_string(),
                alias,
                device_type: DeviceType::Cli,
                port,
                fingerprint: uuid::Uuid::new_v4().to_string(),
                capabilities: vec!["parallel".into(), "zstd".into(), "batch".into(), "clipboard".into(), "multipath".into()],
                all_ips: bls_core::network::inspect_network_health().lan_ips,
                receiving: true,
            };

            let peers: Arc<RwLock<HashMap<String, DiscoveredPeer>>> =
                Arc::new(RwLock::new(HashMap::new()));
            let disc_info = info.clone();
            tokio::spawn(async move {
                let _ = run_discovery(disc_info, peers, Some(port)).await;
            });

            let server = Arc::new(BlsServer::new(ServerConfig {
                local_info: info,
                receive_dir: dir,
                shared_dir: shared,
                quick_save: true,
                conflict_mode: ConflictMode::SkipIfHashMatches,
                require_pin: None,
            }));
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
            server.serve(addr).await?;
        }
        "send" => {
            if args.len() < 4 {
                print_usage();
                return Ok(());
            }
            let addr: SocketAddr = args[2].parse()?;
            let mut streams = 8usize;
            let mut paths = Vec::new();
            let mut i = 3;
            while i < args.len() {
                if args[i] == "--streams" && i + 1 < args.len() {
                    streams = args[i + 1].parse()?;
                    i += 2;
                } else {
                    paths.push(PathBuf::from(&args[i]));
                    i += 1;
                }
            }
            let client = BlsClient {
                streams,
                ..Default::default()
            };
            let stats = client.send_paths(addr, &paths).await?;
            println!(
                "Sent {} files (skipped {}) | Raw: {} B | Wire: {} B | Time: {:.3}s | Speed: {:.2} MB/s",
                stats.files_sent,
                stats.files_skipped_existing,
                stats.bytes_raw,
                stats.bytes_wire,
                stats.duration_secs,
                stats.effective_mbps
            );
        }
        "web-share" => {
            let mut port = 8080u16;
            let mut dir = PathBuf::from("./shared");
            let mut recv = PathBuf::from("./downloads");
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--port" if i + 1 < args.len() => {
                        port = args[i + 1].parse()?;
                        i += 2;
                    }
                    "--dir" if i + 1 < args.len() => {
                        dir = PathBuf::from(&args[i + 1]);
                        i += 2;
                    }
                    "--receive-dir" if i + 1 < args.len() => {
                        recv = PathBuf::from(&args[i + 1]);
                        i += 2;
                    }
                    _ => i += 1,
                }
            }
            let url = format!("http://127.0.0.1:{port}");
            println!("Two-Way Web Share running at {url}\n{}", render_qr_terminal(&url));
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
            serve_web_share(
                addr,
                WebShareConfig {
                    shared_dir: dir,
                    receive_dir: recv,
                    explicit_files: None,
                    qr_clients: None,
                    require_approval: false,
                },
            )
            .await?;
        }
        _ => print_usage(),
    }

    Ok(())
}

fn print_usage() {
    println!(
        "BetterLocalSend CLI\n\
         Usage:\n  \
           bls-cli listen [--port 53318] [--dir ./downloads] [--share-dir ./shared] [--alias Name]\n  \
           bls-cli send <ip:port> <path...> [--streams 8]\n  \
           bls-cli web-share [--port 8080] [--dir ./shared] [--receive-dir ./downloads]"
    );
}
