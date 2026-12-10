use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr};

const VPN_IFACE_PREFIXES: &[&str] = &[
    "utun", "tun", "tap", "ppp", "wg", "wireguard", "nordlynx",
    "tailscale", "proton", "mullvad", "warp", "vpn", "ipsec", "zt",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NetworkHealth {
    pub vpn_detected: bool,
    pub vpn_interfaces: Vec<String>,
    pub lan_ips: Vec<String>,
    pub warning_message: Option<String>,
}

fn is_vpn_interface_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    VPN_IFACE_PREFIXES.iter().any(|p| lower.starts_with(p) || lower.contains("vpn"))
}

fn is_private_lan_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    // 192.168.0.0/16, 10.0.0.0/8, 172.16.0.0/12
    octets[0] == 192 && octets[1] == 168
        || octets[0] == 10
        || (octets[0] == 172 && (16..=31).contains(&octets[1]))
}

fn is_cgnat_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    octets[0] == 100 && (64..=127).contains(&octets[1])
}

/// Inspects local network interfaces to detect active VPN tunnels and collect
/// real physical LAN IPv4 addresses for reliable multicast binding.
pub fn inspect_network_health() -> NetworkHealth {
    let mut vpn_interfaces = Vec::new();
    let mut lan_ips_v4 = Vec::new();

    if let Ok(ifaces) = if_addrs::get_if_addrs() {
        for iface in ifaces {
            if iface.is_loopback() {
                continue;
            }
            let name = iface.name.clone();
            let ip = iface.ip();

            let vpn_by_name = is_vpn_interface_name(&name);
            let vpn_by_ip = matches!(ip, IpAddr::V4(v4) if is_cgnat_ipv4(v4));

            if vpn_by_name || vpn_by_ip {
                if !vpn_interfaces.contains(&name) {
                    vpn_interfaces.push(name);
                }
                continue;
            }

            if let IpAddr::V4(v4) = ip {
                if is_private_lan_ipv4(v4) {
                    let s = v4.to_string();
                    if !lan_ips_v4.contains(&s) {
                        lan_ips_v4.push(s);
                    }
                }
            }
        }
    }

    let vpn_detected = !vpn_interfaces.is_empty();
    let warning_message = if vpn_detected {
        Some(format!(
            "VPN tunnel detected ({}). LAN multicast is bound to your physical Wi-Fi/Ethernet adapter, but if devices do not appear or speed drops, turn off VPN or enable LAN bypass.",
            vpn_interfaces.join(", ")
        ))
    } else if lan_ips_v4.is_empty() {
        Some("No local Wi-Fi or Ethernet LAN IPv4 address found. Connect to the same Wi-Fi/LAN as the other device.".into())
    } else {
        None
    };

    NetworkHealth {
        vpn_detected,
        vpn_interfaces,
        lan_ips: lan_ips_v4,
        warning_message,
    }
}

/// Returns parsed physical LAN IPv4 addresses (excluding VPN/tunnel interfaces).
pub fn physical_lan_ipv4s() -> Vec<Ipv4Addr> {
    inspect_network_health()
        .lan_ips
        .into_iter()
        .filter_map(|s| s.parse::<Ipv4Addr>().ok())
        .collect()
}
