use crate::network::physical_lan_ipv4s;
use crate::protocol::{PeerInfo, DEFAULT_MULTICAST_ADDR, DEFAULT_PORT};
use crate::transfer::BlsClient;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
pub struct DiscoveredPeer {
    pub info: PeerInfo,
    pub ip: IpAddr,
    pub last_seen: Instant,
}

/// Starts hybrid LAN discovery (UDP Multicast + Global Broadcast + Subnet Broadcast)
/// bound to physical LAN IPv4 interfaces so VPNs do not swallow discovery packets.
pub async fn run_discovery(
    local_info: PeerInfo,
    peers: Arc<RwLock<HashMap<String, DiscoveredPeer>>>,
    multicast_port: Option<u16>,
) -> std::io::Result<()> {
    run_discovery_with_state(Arc::new(RwLock::new(local_info)), peers, multicast_port).await
}

/// Same as `run_discovery`, but reads `local_info` dynamically on every broadcast tick
/// so `receiving` status and `alias` updates propagate within 2 seconds.
pub async fn run_discovery_with_state(
    local_info: Arc<RwLock<PeerInfo>>,
    peers: Arc<RwLock<HashMap<String, DiscoveredPeer>>>,
    multicast_port: Option<u16>,
) -> std::io::Result<()> {
    let port = multicast_port.unwrap_or(DEFAULT_PORT);
    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
    let socket = UdpSocket::bind(bind_addr).await?;
    let _ = socket.set_broadcast(true);
    let multicast_ip: Ipv4Addr = DEFAULT_MULTICAST_ADDR.parse().expect("valid multicast IP");

    let lan_ifaces = physical_lan_ipv4s();
    if lan_ifaces.is_empty() {
        let _ = socket.join_multicast_v4(multicast_ip, Ipv4Addr::UNSPECIFIED);
    } else {
        for lan_ip in &lan_ifaces {
            let _ = socket.join_multicast_v4(multicast_ip, *lan_ip);
        }
    }
    let _ = socket.set_multicast_loop_v4(true);

    let socket = Arc::new(socket);
    let mut targets = vec![
        SocketAddr::new(IpAddr::V4(multicast_ip), port),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), port),
    ];
    for ip in &lan_ifaces {
        let oct = ip.octets();
        let subnet_bcast = Ipv4Addr::new(oct[0], oct[1], oct[2], 255);
        targets.push(SocketAddr::new(IpAddr::V4(subnet_bcast), port));
    }

    // Broadcaster task (every 2s for fast discovery)
    let tx_socket = Arc::clone(&socket);
    let info_tx = Arc::clone(&local_info);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            interval.tick().await;
            let payload = {
                let guard = info_tx.read().await;
                serde_json::to_vec(&*guard).unwrap_or_default()
            };
            for t in &targets {
                let _ = tx_socket.send_to(&payload, *t).await;
            }
        }
    });

    // Listener loop
    let my_id = local_info.read().await.id.clone();
    let mut buf = vec![0u8; 8192];
    loop {
        match socket.recv_from(&mut buf).await {
            Ok((len, addr)) => {
                if let Ok(info) = serde_json::from_slice::<PeerInfo>(&buf[..len]) {
                    if info.id == my_id {
                        continue;
                    }
                    let mut guard = peers.write().await;
                    guard.insert(
                        info.id.clone(),
                        DiscoveredPeer {
                            info,
                            ip: addr.ip(),
                            last_seen: Instant::now(),
                        },
                    );
                }
            }
            Err(e) => {
                tracing::warn!("discovery recv error: {e}");
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    }
}

/// Performs a fast parallel TCP `/24` subnet scan on `port` (180ms timeout per host).
/// Works even on routers that block UDP multicast and broadcast.
pub async fn fast_lan_scan(
    port: u16,
    peers: Arc<RwLock<HashMap<String, DiscoveredPeer>>>,
    self_id: Option<&str>,
) -> usize {
    let lan_ifaces = physical_lan_ipv4s();
    let mut handles = Vec::new();
    let self_id_owned = self_id.map(|s| s.to_string());

    for local_ip in lan_ifaces {
        let oct = local_ip.octets();
        for host in 1u8..=254u8 {
            let ip = Ipv4Addr::new(oct[0], oct[1], oct[2], host);
            if ip == local_ip {
                continue;
            }
            let addr = SocketAddr::new(IpAddr::V4(ip), port);
            let peers_ref = Arc::clone(&peers);
            let sid = self_id_owned.clone();
            handles.push(tokio::spawn(async move {
                let client = BlsClient::default();
                let res = tokio::time::timeout(
                    Duration::from_millis(180),
                    client.ping(addr),
                )
                .await;
                if let Ok(Ok(info)) = res {
                    if sid.as_deref() == Some(info.id.as_str()) {
                        return 0usize;
                    }
                    let mut guard = peers_ref.write().await;
                    guard.insert(
                        info.id.clone(),
                        DiscoveredPeer {
                            info,
                            ip: IpAddr::V4(ip),
                            last_seen: Instant::now(),
                        },
                    );
                    return 1usize;
                }
                0usize
            }));
        }
    }

    let mut found = 0usize;
    for h in handles {
        if let Ok(n) = h.await {
            found += n;
        }
    }
    found
}
