use bls_core::network::inspect_network_health;
use bls_core::protocol::{DeviceType, PeerInfo};
use bls_core::transfer::{BlsClient, BlsServer, ServerConfig};
use bls_core::web_share::{serve_web_share, WebShareConfig};
use std::ffi::{CStr, CString};
use std::net::SocketAddr;
use std::os::raw::c_char;
use std::path::PathBuf;
use std::sync::Arc;

/// Returns the core engine version string for Flutter FFI sanity checks.
#[no_mangle]
pub extern "C" fn bls_engine_version() -> *mut c_char {
    CString::new("0.2.0-rust-core")
        .expect("static string")
        .into_raw()
}

/// Frees a C string allocated by `bls-ffi`.
#[no_mangle]
pub unsafe extern "C" fn bls_free_string(ptr: *mut c_char) {
    if !ptr.is_null() {
        drop(CString::from_raw(ptr));
    }
}

/// Inspects local network interfaces for VPN tunnels and physical LAN IPs.
/// Returns a JSON string that must be freed with `bls_free_string`.
#[no_mangle]
pub extern "C" fn bls_network_health_json() -> *mut c_char {
    let health = inspect_network_health();
    let json = serde_json::to_string(&health).unwrap_or_else(|_| "{}".to_string());
    CString::new(json).expect("json string").into_raw()
}

/// Sends a single file or directory synchronously (blocking FFI wrapper) with `streams` parallel channels.
/// Returns a JSON summary string that must be freed with `bls_free_string`.
#[no_mangle]
pub unsafe extern "C" fn bls_send_path_blocking(
    addr_c: *const c_char,
    path_c: *const c_char,
    streams: u32,
) -> *mut c_char {
    let addr_str = CStr::from_ptr(addr_c).to_string_lossy();
    let path_str = CStr::from_ptr(path_c).to_string_lossy();

    let result_json = match addr_str.parse::<SocketAddr>() {
        Ok(addr) => {
            let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
            let client = BlsClient {
                streams: streams as usize,
                ..Default::default()
            };
            match rt.block_on(client.send_paths(addr, &[PathBuf::from(path_str.as_ref())])) {
                Ok(stats) => serde_json::json!({
                    "ok": true,
                    "files_sent": stats.files_sent,
                    "files_skipped": stats.files_skipped_existing,
                    "bytes_raw": stats.bytes_raw,
                    "bytes_wire": stats.bytes_wire,
                    "duration_secs": stats.duration_secs,
                    "effective_mbps": stats.effective_mbps
                })
                .to_string(),
                Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
            }
        }
        Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
    };

    CString::new(result_json)
        .expect("json string")
        .into_raw()
}

/// Starts a background receiver server on `bind_addr_c` saving into `receive_dir_c`.
#[no_mangle]
pub unsafe extern "C" fn bls_start_receiver_detached(
    bind_addr_c: *const c_char,
    receive_dir_c: *const c_char,
    alias_c: *const c_char,
) -> i32 {
    let Ok(addr) = CStr::from_ptr(bind_addr_c).to_string_lossy().parse::<SocketAddr>() else {
        return -1;
    };
    let receive_dir = PathBuf::from(CStr::from_ptr(receive_dir_c).to_string_lossy().as_ref());
    let alias = CStr::from_ptr(alias_c).to_string_lossy().to_string();

    std::thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
        rt.block_on(async move {
            let server = Arc::new(BlsServer::new(ServerConfig {
                local_info: PeerInfo {
                    id: uuid::Uuid::new_v4().to_string(),
                    alias,
                    device_type: DeviceType::MacOs,
                    port: addr.port(),
                    fingerprint: uuid::Uuid::new_v4().to_string(),
                    capabilities: vec!["parallel".into(), "zstd".into(), "batch".into()],
                },
                receive_dir,
                shared_dir: None,
            }));
            let _ = server.serve(addr).await;
        });
    });
    0
}

/// Starts a background Two-Way Web Share HTTP server on `bind_addr_c`.
#[no_mangle]
pub unsafe extern "C" fn bls_start_web_share_detached(
    bind_addr_c: *const c_char,
    shared_dir_c: *const c_char,
    receive_dir_c: *const c_char,
) -> i32 {
    let Ok(addr) = CStr::from_ptr(bind_addr_c).to_string_lossy().parse::<SocketAddr>() else {
        return -1;
    };
    let shared_dir = PathBuf::from(CStr::from_ptr(shared_dir_c).to_string_lossy().as_ref());
    let receive_dir = PathBuf::from(CStr::from_ptr(receive_dir_c).to_string_lossy().as_ref());

    std::thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
        rt.block_on(async move {
            let _ = serve_web_share(addr, WebShareConfig { shared_dir, receive_dir }).await;
        });
    });
    0
}
