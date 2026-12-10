use std::path::Path;

/// Extensions that are already compressed; skipping Zstd saves CPU and keeps speed maximal.
const INCOMPRESSIBLE_EXTENSIONS: &[&str] = &[
    "mp4", "mkv", "mov", "avi", "webm", "mp3", "aac", "flac", "ogg", "opus",
    "jpg", "jpeg", "png", "webp", "avif", "heic", "gif",
    "zip", "gz", "bz2", "xz", "zst", "7z", "rar", "tar",
    "apk", "aab", "xapk", "apkm", "apks", "ipa", "dmg", "exe", "msi", "deb", "rpm", "pdf", "woff2",
];

/// Determines whether a file should use adaptive Zstd compression.
pub fn should_compress_path(path: &Path) -> bool {
    match path.extension().and_then(|e| e.to_str()) {
        Some(ext) => {
            let lower = ext.to_ascii_lowercase();
            !INCOMPRESSIBLE_EXTENSIONS.contains(&lower.as_str())
        }
        None => true,
    }
}

/// Compresses a buffer with high-speed Zstd (level 1).
/// If compressed output is not smaller than input, returns `(input.to_vec(), false)`.
pub fn compress_adaptive(input: &[u8]) -> (Vec<u8>, bool) {
    if input.len() < 128 {
        return (input.to_vec(), false);
    }
    match zstd::bulk::compress(input, 1) {
        Ok(compressed) if compressed.len() < input.len() => (compressed, true),
        _ => (input.to_vec(), false),
    }
}

/// Decompresses a Zstd-compressed buffer with an explicit expected raw size cap.
pub fn decompress_exact(input: &[u8], expected_raw_len: usize) -> std::io::Result<Vec<u8>> {
    zstd::bulk::decompress(input, expected_raw_len)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

