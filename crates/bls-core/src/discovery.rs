use crate::network::physical_lan_ipv4s;
use crate::protocol::{PeerInfo, DEFAULT_MULTICAST_ADDR, DEFAULT_PORT};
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

/// Starts UDP multicast discovery: joins multicast explicitly on each physical LAN
/// IPv4 interface so active VPN tunnels do not swallow LAN discovery packets.
pub async fn run_discovery(
    local_info: PeerInfo,
    peers: Arc<RwLock<HashMap<String, DiscoveredPeer>>>,
    multicast_port: Option<u16>,
) -> std::io::Result<()> {
    let port = multicast_port.unwrap_or(DEFAULT_PORT);
    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
    let socket = UdpSocket::bind(bind_addr).await?;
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
    let target = SocketAddr::new(IpAddr::V4(multicast_ip), port);

    // Broadcaster task
    let tx_socket = Arc::clone(&socket);
    let payload = serde_json::to_vec(&local_info).unwrap_or_default();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(3));
        loop {
            interval.tick().await;
            let _ = tx_socket.send_to(&payload, target).await;
        }
    });

    // Listener loop
    let mut buf = vec![0u8; 8192];
    loop {
        match socket.recv_from(&mut buf).await {
            Ok((len, addr)) => {
                if let Ok(info) = serde_json::from_slice::<PeerInfo>(&buf[..len]) {
                    if info.id == local_info.id {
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
