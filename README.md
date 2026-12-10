# BetterLocalSend

Ultra-fast, open-source, cross-platform local file transfer & sync engine built with **Rust** (`bls-core`) and **Flutter** (`app/`), targeting **Android, iOS, Windows, and macOS**.

🌐 **Project Page:** [m4tinbeigi-official.github.io/BetterLocalSend](https://m4tinbeigi-official.github.io/BetterLocalSend/)

## Why BetterLocalSend?

| Feature | LocalSend | BetterLocalSend |
| :--- | :--- | :--- |
| **Transfer Transport** | Single/limited HTTP(S) streams | **Parallel Multi-Stream Chunking** (4–16 concurrent TCP/QUIC-style channels) |
| **Many Small Files** | Per-file HTTP handshake overhead | **Continuous Binary Stream Batching** (zero per-file round-trip) |
| **Compression** | None | **Adaptive Zstd** (compresses text/code/logs on the fly, skips `.mp4`/`.zip`/`.jpg`) |
| **Integrity & Resume** | Basic retry | **BLAKE3 Chunk Hashing + Pause/Resume** (`.bls-part` state) |
| **Web Share** | Download-only link | **Two-Way Web Share** (browser upload + download + QR code) |
| **Extra Tools** | Text sharing | **Live Clipboard Sync + Permissioned Remote Folder Browser** |

## Architecture

- `crates/bls-core` — High-performance Rust networking, discovery, parallel chunked transfer, adaptive Zstd compression, BLAKE3 verification, two-way Web Share server, clipboard sync, and remote folder browser.
- `crates/bls-cli` — Standalone CLI & headless daemon for benchmarking, terminal transfers, and Web Share hosting.
- `crates/bls-ffi` — C-ABI / Flutter FFI bridge for Android, iOS, Windows, and macOS.
- `app/` — Cross-platform Flutter UI (Send, Receive, Web Share, Clipboard, Remote Browser, Settings).

## Quick Start (Rust Core & CLI)

```bash
# Run all unit & integration tests
cargo test --workspace

# Start a receiver / node
cargo run -p bls-cli -- listen --dir ./downloads --port 53318

# Send a file or directory using 8 parallel streams + adaptive Zstd
cargo run -p bls-cli -- send 127.0.0.1:53318 ./path/to/file_or_folder --streams 8

# Start Two-Way Web Share (browser upload & download + QR code)
cargo run -p bls-cli -- web-share --dir ./shared --port 8080
```

## License

MIT
