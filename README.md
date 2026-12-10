<div align="center">
  <img src="docs/assets/icon.png" alt="BetterLocalSend Icon" width="112" height="112" />
  <h1>BetterLocalSend</h1>
  <p>
    <strong>Ultra-fast, open-source, cross-platform local file transfer &amp; sync engine</strong><br/>
    Built with <strong>Rust</strong> (<code>bls-core</code>) and <strong>Flutter</strong> (<code>app/</code>) for <strong>Android, iOS, macOS, Linux, and Windows</strong>.
  </p>
  <p>
    🌐 <a href="https://m4tinbeigi-official.github.io/BetterLocalSend/"><strong>Project Page</strong></a> &nbsp;•&nbsp;
    📦 <a href="https://github.com/m4tinbeigi-official/BetterLocalSend/releases"><strong>Releases</strong></a> &nbsp;•&nbsp;
    👤 <a href="#creator"><strong>Creator: Rick Sanchez</strong></a>
  </p>
  <br/>
  <img src="docs/assets/hero-showcase.png" alt="BetterLocalSend Cross-Platform Showcase" width="820" />
</div>

---

## How BetterLocalSend Compares to Alternatives

| Capability | BetterLocalSend | LocalSend | SHAREit | Zapya | Snapdrop / PairDrop | AirDrop / Quick Share | KDE Connect |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Open Source & Ad-Free** | **Yes (MIT, zero ads)** | Yes (MIT) | No (heavy ads) | No (ads) | Yes | No (proprietary) | Yes (GPL) |
| **Cross-OS Support** | **Android, iOS, macOS, Linux, Windows** | All 5 OSes | Android, iOS, Win, Mac | Android, iOS, Win, Mac | Any browser | Apple-only / Android+Win | Linux, Android, Win, Mac |
| **Large File Transport** | **4–32 parallel TCP chunk streams** | HTTP(S) streams | Single TCP / Wi-Fi Direct | Wi-Fi Direct / Hotspot | WebRTC single channel | AWDL / Wi-Fi Direct | Single TLS/TCP socket |
| **Many Small Files** | **Continuous binary stream batching (&le;256 KiB)** | Per-file HTTP handshake | Per-file | Per-file | Per-file WebRTC | Sequential/bundled | Per-file |
| **Hybrid Multi-Link** | **Yes (Wi-Fi + Ethernet + USB/Hotspot)** | No | No | No | No | No | No |
| **Chunk Resume & Dedup** | **BLAKE3 chunk resume (`.bls-part`) + hash skip** | Full-file retry | Basic retry | Basic retry | No | No | No |
| **Adaptive Compression** | **Zstd Level 1 (skips media/APKs/zips)** | None | None | None | None | None | None |
| **Dynamic Queue** | **Add mid-transfer + single/batch Pause & Cancel** | Static queue | Basic | Basic | No | Cancel all only | No queue control |
| **Multi-Recipient Broadcast** | **Simultaneous or Priority (*Send First*)** | 1-to-1 only | Group (no priority) | Group (no priority) | 1-to-1 | 1-to-1 | 1-to-1 |
| **QR Share + Approval Gate** | **Two-way Web Share + QR with Approve/Decline** | Download-only link | App/QR join | App required | Room link (no gate) | No browser QR | No |
| **Discovery Reliability** | **3-Layer (Multicast + Broadcast + `/24` TCP Scan)** | Multicast only | Hotspot | Hotspot | Public signaling | BLE + AWDL | UDP broadcast |
| **Extras** | **APK/IPA + PIN + Profile/Photo + Clipboard** | Text clip | APK share | APK share | Text clip | Links | Clipboard + notifications |

---

## Complete Feature & Options Guide

### 1. High-Speed Multi-Stream & Hybrid Multi-Link Send
- **Parallel Streams (`4x` to `32x`):** Saturates Wi-Fi 5/6 and Gigabit Ethernet using 4–32 concurrent TCP workers with 2 MiB socket buffers.
- **Selectable Chunk Size (`4 MiB`, `8 MiB`, `16 MiB`):** Tune chunk granularity for mobile vs. desktop NVMe/Gigabit links.
- **Hybrid Multi-Link Transfer:** Enter comma-separated `IP:Port` targets (or tap a discovered peer with multiple links) to split chunks across Wi-Fi + Ethernet + USB Tethering simultaneously.
- **Mobile Apps & Any File Type:** First-class support for `.apk`, `.aab`, `.xapk`, `.apkm`, `.apks`, `.ipa`, media, archives, documents, and nested folders—with native file/folder pickers on desktop and a built-in folder browser on mobile.

### 2. Dynamic Bulk Transfer Queue (Single & Batch Control)
- **Add Files Mid-Transfer:** Paste or browse additional files/folders while the queue is already running—they are picked up automatically.
- **Per-File Controls:** Pause/Stop, Resume (resuming from `.bls-part` without re-sending completed chunks), or Cancel any individual file.
- **Batch Controls:** Select multiple items with checkboxes (`Select All / Deselect All`) and **Pause Selected**, **Resume Selected**, **Cancel Selected**, or **Clear Finished**.
- **Live Telemetry:** Real-time progress bar, percentage, and `MB/s` speed per active file.

### 3. Multi-Recipient Live Broadcast & Priority Control
- **Send to Multiple People at Once:** Add multiple LAN devices (`Add` or `Add All LAN`) and broadcast your selected files.
- **Two Live Modes:**
  - **Simultaneous Mode:** Sends to all selected recipients concurrently.
  - **Priority Order Mode:** Sends in ranked order—tap **Send First** on any recipient at any time to move them to the top of the queue.
- **Per-Recipient Dashboard:** Track individual status (`Waiting`, `Sending...`, `Paused`, `Done`, `Cancelled`, `Error`), file index (`File 2/5`), live progress bar, and per-person Pause/Resume/Cancel controls.

### 4. Instant QR Share with Mandatory Sender Approval
- **1-Click QR Generation:** Tap **Instant QR for Selected Files** to generate a scannable QR code for the exact files in your queue.
- **Zero Auto-Download (Approval Gate):** Anyone who scans the QR code sees a **Sender Approval Required** screen (`403 Forbidden` on file endpoints until approved).
- **Real-Time Visitor List:** The sender sees every person requesting access (Name + IP + Status) in real time and must explicitly tap **Approve** or **Decline** for each visitor.
- **Download All + Two-Way Upload:** Approved browsers can download files individually or all at once (`Download All`), or drag-and-drop upload files back.

### 5. 3-Layer Fast LAN Discovery & Network Diagnostics
- **Multicast + Broadcast + TCP Scan:** Combines UDP Multicast (`224.0.0.168:53318`), Global/Subnet Broadcast (`255.255.255.255` & `x.x.x.255`), and **Fast Scan LAN** (parallel `/24` TCP probe with 180ms timeout) so devices appear even on strict routers.
- **VPN Interference Detection:** Detects `utun`, `tun`, `wg`, `tailscale`, `warp`, etc., binds discovery to physical LAN adapters, and warns the user.
- **Ping & Favorites:** Test reachability with `Ping` before sending, and star (`★`) favorite targets for 1-tap selection.

### 6. Receive Node, Security & Customization
- **Custom User Profile:** Defaults to your device/system hostname (`Platform.localHostname`), with editable **Profile Name** and **Custom Photo Avatar** persisted locally.
- **Quick Save & Interactive Approval:** When **Quick Save** is off, incoming transfers pop up an **Accept / Decline** dialog showing sender name, file count, and total size.
- **Optional PIN Protection:** Require a PIN on the receiver (and enter it on the sender) to block unauthorized LAN transfers.
- **Duplicate File Handling (`ConflictMode`):**
  - *Skip if BLAKE3 hash matches* (instant deduplication)
  - *Auto-rename incoming duplicates* (`file (1).ext`)
  - *Overwrite existing files*
- **Extra Utilities:** Live Clipboard Sync, Keep Screen Awake toggle, Adaptive Zstd toggle, Sound Notification toggle, Light/Dark theme, and Session Transfer History.

---

## Cross-Platform Builds (Any OS &harr; Any OS)

Automated GitHub Actions builds in [`.github/workflows/release.yml`](.github/workflows/release.yml) produce native packages for all 5 platforms with required LAN/multicast/storage permissions:
- **Android:** `BetterLocalSend-android.apk` (with `CHANGE_WIFI_MULTICAST_STATE`, `WAKE_LOCK`, and storage permissions)
- **iOS:** `BetterLocalSend-ios-unsigned.ipa` (with `NSLocalNetworkUsageDescription`, `NSBonjourServices`, and `UIFileSharingEnabled`)
- **macOS:** `BetterLocalSend-macos-apple-silicon.dmg` &amp; `BetterLocalSend-macos-intel.dmg`
- **Linux:** `BetterLocalSend-linux-amd64.deb` (Debian/Ubuntu/Mint installer) &amp; `BetterLocalSend-linux-x86_64.tar.gz`
- **Windows:** `BetterLocalSend-windows-x64-setup.exe` &amp; `BetterLocalSend-windows-x86-cli.exe`

---

## Architecture & Quick Start (Rust Core &amp; CLI)

- `crates/bls-core` — Rust networking, 3-layer discovery, parallel &amp; multipath chunked transfer, adaptive Zstd, BLAKE3 verification, approval-gated Two-Way Web Share, clipboard sync, and remote folder browser.
- `crates/bls-cli` — Standalone CLI &amp; headless daemon.
- `crates/bls-ffi` — C-ABI / Flutter FFI bridge for Android, iOS, macOS, Linux, and Windows.
- `app/` — Cross-platform Flutter UI.

```bash
# Run all unit & integration tests
cargo test --workspace

# Start a receiver / node
cargo run -p bls-cli -- listen --dir ./downloads --port 53318

# Send a file or directory using 12 parallel streams + adaptive Zstd
cargo run -p bls-cli -- send 127.0.0.1:53318 ./path/to/file_or_folder --streams 12

# Start Two-Way Web Share (browser upload & download + terminal QR code)
cargo run -p bls-cli -- web-share --dir ./shared --port 8080
```

---

## Creator

Created and maintained by **ریک سانچز (Rick Sanchez)**:
- **Twitter / X:** [x.com/m4tinbeigi](https://x.com/m4tinbeigi)
- **Instagram:** [instagram.com/m4tinbeigi](https://instagram.com/m4tinbeigi)
- **Telegram:** [t.me/m4tinbeigi](https://t.me/m4tinbeigi)
- **LinkedIn:** [linkedin.com/in/matinbeigi-official](https://linkedin.com/in/matinbeigi-official)
- **GitHub:** [github.com/m4tinbeigi-official](https://github.com/m4tinbeigi-official)

## License

MIT
