use bls_core::discovery::{fast_lan_scan, run_discovery, DiscoveredPeer};
use bls_core::network::inspect_network_health;
use bls_core::protocol::{DeviceType, PeerInfo};
use bls_core::qr_stream::{encode_file_to_qr_frames, QrStreamAssembler};
use bls_core::transfer::{
    BlsClient, BlsServer, ConflictMode, ServerConfig, TransferControl, TransferError,
};
use bls_core::web_share::{
    qr_matrix, serve_web_share, QrAccessStatus, QrClientRequest, WebShareConfig,
};
use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::net::SocketAddr;
use std::os::raw::c_char;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::RwLock;

fn current_device_type() -> DeviceType {
    if cfg!(target_os = "android") {
        DeviceType::Android
    } else if cfg!(target_os = "ios") {
        DeviceType::Ios
    } else if cfg!(target_os = "windows") {
        DeviceType::Windows
    } else if cfg!(target_os = "macos") {
        DeviceType::MacOs
    } else if cfg!(target_os = "linux") {
        DeviceType::Linux
    } else {
        DeviceType::Cli
    }
}

struct JobEntry {
    control: Arc<TransferControl>,
    status_json: Arc<Mutex<Option<String>>>,
    started: std::time::Instant,
}

static NEXT_JOB_ID: AtomicU64 = AtomicU64::new(1);
static JOBS: OnceLock<Mutex<HashMap<u64, JobEntry>>> = OnceLock::new();
static DISCOVERED_PEERS: OnceLock<Arc<RwLock<HashMap<String, DiscoveredPeer>>>> = OnceLock::new();
static ACTIVE_SERVER: OnceLock<Mutex<Option<Arc<BlsServer>>>> = OnceLock::new();
static QR_SHARE_FILES: OnceLock<Arc<RwLock<Vec<PathBuf>>>> = OnceLock::new();
static QR_CLIENTS: OnceLock<Arc<RwLock<HashMap<String, QrClientRequest>>>> = OnceLock::new();
static QR_ASSEMBLER: OnceLock<Mutex<QrStreamAssembler>> = OnceLock::new();

fn qr_assembler() -> &'static Mutex<QrStreamAssembler> {
    QR_ASSEMBLER.get_or_init(|| Mutex::new(QrStreamAssembler::new()))
}

fn active_server_slot() -> &'static Mutex<Option<Arc<BlsServer>>> {
    ACTIVE_SERVER.get_or_init(|| Mutex::new(None))
}

fn qr_share_files_store() -> &'static Arc<RwLock<Vec<PathBuf>>> {
    QR_SHARE_FILES.get_or_init(|| Arc::new(RwLock::new(Vec::new())))
}

fn qr_clients_store() -> &'static Arc<RwLock<HashMap<String, QrClientRequest>>> {
    QR_CLIENTS.get_or_init(|| Arc::new(RwLock::new(HashMap::new())))
}

fn jobs_map() -> &'static Mutex<HashMap<u64, JobEntry>> {
    JOBS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn peers_store() -> &'static Arc<RwLock<HashMap<String, DiscoveredPeer>>> {
    DISCOVERED_PEERS.get_or_init(|| Arc::new(RwLock::new(HashMap::new())))
}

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
                    device_type: current_device_type(),
                    port: addr.port(),
                    fingerprint: uuid::Uuid::new_v4().to_string(),
                    capabilities: vec!["parallel".into(), "zstd".into(), "batch".into(), "multipath".into()],
                    all_ips: inspect_network_health().lan_ips,
                },
                receive_dir,
                shared_dir: None,
                quick_save: true,
                conflict_mode: ConflictMode::SkipIfHashMatches,
                require_pin: None,
            }));
            if let Ok(mut slot) = active_server_slot().lock() {
                *slot = Some(Arc::clone(&server));
            }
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

    let explicit = Arc::clone(qr_share_files_store());
    let clients = Arc::clone(qr_clients_store());
    std::thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
        rt.block_on(async move {
            let _ = serve_web_share(
                addr,
                WebShareConfig {
                    shared_dir,
                    receive_dir,
                    explicit_files: Some(explicit),
                    qr_clients: Some(clients),
                    require_approval: true,
                },
            )
            .await;
        });
    });
    0
}

/// Returns a JSON list of all QR-code visitors requesting access to download files.
#[no_mangle]
pub extern "C" fn bls_qr_requests_json() -> *mut c_char {
    let store = Arc::clone(qr_clients_store());
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let list: Vec<QrClientRequest> = rt.block_on(async move {
        let guard = store.read().await;
        guard.values().cloned().collect()
    });
    let json = serde_json::to_string(&list).unwrap_or_else(|_| "[]".to_string());
    CString::new(json).expect("json string").into_raw()
}

/// Encodes a file into compressed, BLAKE3-verified QR frames for optical camera transfer.
#[no_mangle]
pub unsafe extern "C" fn bls_qr_stream_encode_file_json(
    path_c: *const c_char,
    chunk_bytes: u32,
) -> *mut c_char {
    let path = PathBuf::from(CStr::from_ptr(path_c).to_string_lossy().as_ref());
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let json = match rt.block_on(encode_file_to_qr_frames(&path, chunk_bytes as usize)) {
        Ok(stream) => serde_json::json!({ "ok": true, "stream": stream }).to_string(),
        Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
    };
    CString::new(json).expect("json string").into_raw()
}

/// Ingests one scanned `BQ1|...` QR frame and returns live assembly progress JSON.
#[no_mangle]
pub unsafe extern "C" fn bls_qr_stream_ingest_json(
    frame_c: *const c_char,
    receive_dir_c: *const c_char,
) -> *mut c_char {
    let frame = CStr::from_ptr(frame_c).to_string_lossy().to_string();
    let receive_dir = PathBuf::from(CStr::from_ptr(receive_dir_c).to_string_lossy().as_ref());
    let res = {
        let mut guard = qr_assembler().lock().expect("qr assembler lock");
        guard.ingest(&frame, &receive_dir)
    };
    let json = serde_json::to_string(&res).unwrap_or_else(|_| r#"{"ok":false}"#.to_string());
    CString::new(json).expect("json string").into_raw()
}

/// Approves (`approve != 0`) or declines (`approve == 0`) a QR visitor's download request.
#[no_mangle]
pub unsafe extern "C" fn bls_respond_qr_client(
    client_id_c: *const c_char,
    approve: i32,
) -> i32 {
    let cid = CStr::from_ptr(client_id_c).to_string_lossy().to_string();
    let store = Arc::clone(qr_clients_store());
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let ok = rt.block_on(async move {
        let mut guard = store.write().await;
        if let Some(entry) = guard.get_mut(&cid) {
            entry.status = if approve != 0 {
                QrAccessStatus::Approved
            } else {
                QrAccessStatus::Declined
            };
            true
        } else {
            false
        }
    });
    if ok { 0 } else { -1 }
}

/// Sets the explicit list of file paths (JSON array of strings) served by the Web Share QR endpoint.
/// Pass `[]` to fall back to listing `shared_dir`.
#[no_mangle]
pub unsafe extern "C" fn bls_set_qr_share_files(paths_json_c: *const c_char) -> i32 {
    let raw = CStr::from_ptr(paths_json_c).to_string_lossy();
    let Ok(list) = serde_json::from_str::<Vec<String>>(&raw) else {
        return -1;
    };
    let store = Arc::clone(qr_share_files_store());
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    rt.block_on(async move {
        let mut guard = store.write().await;
        *guard = list.into_iter().map(PathBuf::from).collect();
    });
    0
}

/// Starts an asynchronous controllable send job and returns its numeric job ID (0 on invalid args).
#[no_mangle]
pub unsafe extern "C" fn bls_start_send_job(
    addr_c: *const c_char,
    path_c: *const c_char,
    alias_c: *const c_char,
    streams: u32,
) -> u64 {
    bls_start_send_job_ex(addr_c, path_c, alias_c, std::ptr::null(), streams, 1, 4)
}

/// Extended controllable send job with optional PIN, adaptive compression toggle, and chunk size (MiB).
#[no_mangle]
pub unsafe extern "C" fn bls_start_send_job_ex(
    addr_c: *const c_char,
    path_c: *const c_char,
    alias_c: *const c_char,
    pin_c: *const c_char,
    streams: u32,
    use_compression: i32,
    chunk_mb: u32,
) -> u64 {
    let addr_str = CStr::from_ptr(addr_c).to_string_lossy().to_string();
    let path_str = CStr::from_ptr(path_c).to_string_lossy().to_string();
    let alias_str = if alias_c.is_null() {
        "BetterLocalSend".to_string()
    } else {
        CStr::from_ptr(alias_c).to_string_lossy().to_string()
    };
    let pin = if pin_c.is_null() {
        None
    } else {
        let s = CStr::from_ptr(pin_c).to_string_lossy().trim().to_string();
        if s.is_empty() { None } else { Some(s) }
    };
    let addrs: Vec<SocketAddr> = addr_str
        .split([',', ';', ' '])
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .filter_map(|s| s.parse::<SocketAddr>().ok())
        .collect();
    if addrs.is_empty() {
        return 0;
    }

    let job_id = NEXT_JOB_ID.fetch_add(1, Ordering::SeqCst);
    let control = Arc::new(TransferControl::new());
    let status_json = Arc::new(Mutex::new(None));

    {
        let mut map = jobs_map().lock().expect("jobs lock");
        map.insert(
            job_id,
            JobEntry {
                control: Arc::clone(&control),
                status_json: Arc::clone(&status_json),
                started: std::time::Instant::now(),
            },
        );
    }

    let chunk_bytes = (chunk_mb.clamp(1, 32) as usize) * 1024 * 1024;
    std::thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
        let client = BlsClient {
            sender_alias: alias_str,
            streams: streams as usize,
            chunk_size: chunk_bytes,
            use_compression: use_compression != 0,
            pin,
        };
        let result = rt.block_on(client.send_paths_multipath(
            &addrs,
            &[PathBuf::from(path_str)],
            Some(Arc::clone(&control)),
        ));

        let final_json = match result {
            Ok(stats) => serde_json::json!({
                "state": "done",
                "ok": true,
                "files_sent": stats.files_sent,
                "files_skipped": stats.files_skipped_existing,
                "bytes_raw": stats.bytes_raw,
                "bytes_wire": stats.bytes_wire,
                "duration_secs": stats.duration_secs,
                "effective_mbps": stats.effective_mbps
            })
            .to_string(),
            Err(TransferError::Paused) => serde_json::json!({
                "state": "paused",
                "ok": false,
                "error": "Paused by user"
            })
            .to_string(),
            Err(TransferError::Cancelled) => serde_json::json!({
                "state": "cancelled",
                "ok": false,
                "error": "Cancelled by user"
            })
            .to_string(),
            Err(e) => serde_json::json!({
                "state": "error",
                "ok": false,
                "error": e.to_string()
            })
            .to_string(),
        };

        if let Ok(mut guard) = status_json.lock() {
            *guard = Some(final_json);
        }
    });

    job_id
}

/// Signals an active send job to pause (preserving `.bls-part` resume state).
#[no_mangle]
pub extern "C" fn bls_pause_job(job_id: u64) -> i32 {
    let map = jobs_map().lock().expect("jobs lock");
    if let Some(entry) = map.get(&job_id) {
        entry.control.pause();
        0
    } else {
        -1
    }
}

/// Signals an active send job to cancel.
#[no_mangle]
pub extern "C" fn bls_cancel_job(job_id: u64) -> i32 {
    let map = jobs_map().lock().expect("jobs lock");
    if let Some(entry) = map.get(&job_id) {
        entry.control.cancel();
        0
    } else {
        -1
    }
}

/// Returns the JSON status of a send job (`running`, `done`, `paused`, `cancelled`, or `error`),
/// including live `bytes_sent`, `total_bytes`, `percent`, and `live_mbps` while running.
#[no_mangle]
pub extern "C" fn bls_job_status_json(job_id: u64) -> *mut c_char {
    let raw = {
        let map = jobs_map().lock().expect("jobs lock");
        if let Some(entry) = map.get(&job_id) {
            let final_opt = entry.status_json.lock().ok().and_then(|g| g.clone());
            if let Some(done_json) = final_opt {
                done_json
            } else {
                let (sent, total) = entry.control.progress();
                let elapsed = entry.started.elapsed().as_secs_f64().max(0.05);
                let live_mbps = (sent as f64 / (1024.0 * 1024.0)) / elapsed;
                let percent = if total > 0 {
                    ((sent as f64 / total as f64) * 100.0).clamp(0.0, 100.0)
                } else {
                    0.0
                };
                serde_json::json!({
                    "state": "running",
                    "bytes_sent": sent,
                    "total_bytes": total,
                    "percent": percent,
                    "live_mbps": live_mbps
                })
                .to_string()
            }
        } else {
            r#"{"state":"error","error":"unknown job_id"}"#.to_string()
        }
    };
    CString::new(raw).expect("json string").into_raw()
}

/// Updates live receiver policy (`quick_save`, `conflict_mode`: 0=Skip, 1=AutoRename, 2=Overwrite, `pin`).
#[no_mangle]
pub unsafe extern "C" fn bls_set_receiver_policy(
    quick_save: i32,
    conflict_mode: i32,
    pin_c: *const c_char,
) -> i32 {
    let srv_opt = active_server_slot().lock().ok().and_then(|g| g.clone());
    let Some(srv) = srv_opt else {
        return -1;
    };
    let pin = if pin_c.is_null() {
        None
    } else {
        Some(CStr::from_ptr(pin_c).to_string_lossy().to_string())
    };
    let mode = match conflict_mode {
        1 => ConflictMode::AutoRename,
        2 => ConflictMode::Overwrite,
        _ => ConflictMode::SkipIfHashMatches,
    };
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    rt.block_on(srv.update_policy(quick_save != 0, mode, pin));
    0
}

/// Returns pending incoming transfer requests waiting for user approval when Quick Save is off.
#[no_mangle]
pub extern "C" fn bls_pending_incoming_json() -> *mut c_char {
    let srv_opt = active_server_slot().lock().ok().and_then(|g| g.clone());
    let json = if let Some(srv) = srv_opt {
        let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
        let list = rt.block_on(srv.pending_incoming());
        serde_json::to_string(&list).unwrap_or_else(|_| "[]".to_string())
    } else {
        "[]".to_string()
    };
    CString::new(json).expect("json string").into_raw()
}

/// Accepts (`accept != 0`) or declines (`accept == 0`) a pending incoming transfer session.
#[no_mangle]
pub unsafe extern "C" fn bls_respond_incoming(session_id_c: *const c_char, accept: i32) -> i32 {
    let srv_opt = active_server_slot().lock().ok().and_then(|g| g.clone());
    let Some(srv) = srv_opt else {
        return -1;
    };
    let sid = CStr::from_ptr(session_id_c).to_string_lossy().to_string();
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    if rt.block_on(srv.respond_incoming(&sid, accept != 0)) {
        0
    } else {
        -1
    }
}

/// Encodes `text_c` into a QR code matrix JSON `{"size": N, "modules": [0|1, ...]}`.
#[no_mangle]
pub unsafe extern "C" fn bls_qr_matrix_json(text_c: *const c_char) -> *mut c_char {
    let text = CStr::from_ptr(text_c).to_string_lossy();
    let json = match qr_matrix(&text) {
        Some((size, modules)) => serde_json::json!({ "size": size, "modules": modules }).to_string(),
        None => r#"{"size":0,"modules":[]}"#.to_string(),
    };
    CString::new(json).expect("json string").into_raw()
}

/// Pings a target peer address and returns its PeerInfo as JSON.
#[no_mangle]
pub unsafe extern "C" fn bls_ping_peer_json(addr_c: *const c_char) -> *mut c_char {
    let addr_str = CStr::from_ptr(addr_c).to_string_lossy();
    let json = match addr_str.parse::<SocketAddr>() {
        Ok(addr) => {
            let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
            let client = BlsClient::default();
            match rt.block_on(client.ping(addr)) {
                Ok(info) => serde_json::json!({ "ok": true, "peer": info }).to_string(),
                Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
            }
        }
        Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
    };
    CString::new(json).expect("json string").into_raw()
}

/// Sends clipboard text to a target peer address.
#[no_mangle]
pub unsafe extern "C" fn bls_sync_clipboard_json(
    addr_c: *const c_char,
    text_c: *const c_char,
    alias_c: *const c_char,
) -> *mut c_char {
    let addr_str = CStr::from_ptr(addr_c).to_string_lossy();
    let text = CStr::from_ptr(text_c).to_string_lossy().to_string();
    let alias = CStr::from_ptr(alias_c).to_string_lossy().to_string();
    let json = match addr_str.parse::<SocketAddr>() {
        Ok(addr) => {
            let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
            let client = BlsClient {
                sender_alias: alias,
                ..Default::default()
            };
            match rt.block_on(client.sync_clipboard(addr, text, "text/plain".into())) {
                Ok(()) => serde_json::json!({ "ok": true }).to_string(),
                Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
            }
        }
        Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
    };
    CString::new(json).expect("json string").into_raw()
}

/// Starts background UDP multicast LAN discovery bound to physical LAN adapters.
#[no_mangle]
pub unsafe extern "C" fn bls_start_discovery_detached(alias_c: *const c_char, port: u16) -> i32 {
    let alias = CStr::from_ptr(alias_c).to_string_lossy().to_string();
    let peers = Arc::clone(peers_store());
    std::thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
        rt.block_on(async move {
            let info = PeerInfo {
                id: uuid::Uuid::new_v4().to_string(),
                alias,
                device_type: current_device_type(),
                port,
                fingerprint: uuid::Uuid::new_v4().to_string(),
                capabilities: vec!["parallel".into(), "zstd".into(), "batch".into(), "multipath".into()],
                all_ips: inspect_network_health().lan_ips,
            };
            let _ = run_discovery(info, peers, Some(port)).await;
        });
    });
    0
}

/// Runs a fast parallel TCP `/24` subnet scan on `port` and returns discovered peers JSON.
#[no_mangle]
pub extern "C" fn bls_fast_scan_lan_json(port: u16) -> *mut c_char {
    let peers = Arc::clone(peers_store());
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    rt.block_on(async move {
        let _ = fast_lan_scan(port, peers, None).await;
    });
    bls_discovered_peers_json()
}

/// Returns currently discovered LAN peers as a JSON array.
#[no_mangle]
pub extern "C" fn bls_discovered_peers_json() -> *mut c_char {
    let peers = Arc::clone(peers_store());
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let list: Vec<serde_json::Value> = rt.block_on(async move {
        let guard = peers.read().await;
        guard
            .values()
            .filter(|p| p.last_seen.elapsed().as_secs() < 20)
            .map(|p| {
                serde_json::json!({
                    "id": p.info.id,
                    "alias": p.info.alias,
                    "ip": p.ip.to_string(),
                    "port": p.info.port,
                    "device_type": format!("{:?}", p.info.device_type),
                    "all_ips": p.info.all_ips,
                })
            })
            .collect()
    });
    let json = serde_json::to_string(&list).unwrap_or_else(|_| "[]".to_string());
    CString::new(json).expect("json string").into_raw()
}

/// Encodes a file into compressed, BLAKE3-verified QR frames for optical camera transfer.
#[no_mangle]
pub unsafe extern "C" fn bls_qr_stream_encode_file_json(
    path_c: *const c_char,
    chunk_bytes: u32,
) -> *mut c_char {
    let path = PathBuf::from(CStr::from_ptr(path_c).to_string_lossy().as_ref());
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let json = match rt.block_on(encode_file_to_qr_frames(&path, chunk_bytes as usize)) {
        Ok(stream) => serde_json::json!({ "ok": true, "stream": stream }).to_string(),
        Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
    };
    CString::new(json).expect("json string").into_raw()
}

/// Ingests one scanned `BQ1|...` QR frame and returns live assembly progress JSON.
#[no_mangle]
pub unsafe extern "C" fn bls_qr_stream_ingest_json(
    frame_c: *const c_char,
    receive_dir_c: *const c_char,
) -> *mut c_char {
    let frame = CStr::from_ptr(frame_c).to_string_lossy().to_string();
    let receive_dir = PathBuf::from(CStr::from_ptr(receive_dir_c).to_string_lossy().as_ref());
    let res = {
        let mut guard = qr_assembler().lock().expect("qr assembler lock");
        guard.ingest(&frame, &receive_dir)
    };
    let json = serde_json::to_string(&res).unwrap_or_else(|_| r#"{"ok":false}"#.to_string());
    CString::new(json).expect("json string").into_raw()
}
