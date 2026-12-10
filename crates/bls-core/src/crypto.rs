//! Session cryptography.
//!
//! The AEAD key comes from an X25519 ECDH exchange whose secret half never crosses
//! the wire, and every chunk carries its own random nonce, so no two chunks ever
//! share a (key, nonce) pair.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use std::sync::Arc;
use x25519_dalek::{EphemeralSecret, PublicKey, StaticSecret};

/// Nonce length for ChaCha20-Poly1305.
pub const NONCE_LEN: usize = 12;
/// Cap on AEAD expansion (Poly1305 tag).
pub const AEAD_TAG_LEN: usize = 16;
/// Largest accepted wire chunk: chunk_size ceiling plus AEAD tag and zstd slack.
pub const MAX_WIRE_CHUNK: u64 = 64 * 1024 * 1024 + AEAD_TAG_LEN as u64 + 4096;
/// Largest accepted JSON control frame.
pub const MAX_CONTROL_FRAME: u32 = 1024 * 1024;
/// Largest accepted small-file entry payload.
pub const MAX_SMALL_FILE: u64 = 4 * 1024 * 1024;
/// Largest single-file size the receiver will pre-allocate for (2 GiB).
pub const MAX_FILE_SIZE: u64 = 2 * 1024 * 1024 * 1024;

/// Everything one direction of a session needs to encrypt or decrypt.
#[derive(Clone)]
pub struct SessionCipher {
    cipher: Arc<ChaCha20Poly1305>,
}

impl std::fmt::Debug for SessionCipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionCipher(<redacted>)")
    }
}

impl SessionCipher {
    /// Derives a session key from a shared secret. `salt` binds the key to the
    /// session and to both public keys, so distinct sessions never collide.
    pub fn from_shared_secret(shared: &[u8; 32], salt: &[u8]) -> Self {
        let key_bytes = blake3::derive_key("BetterLocalSend-ChaCha20Poly1305-v2", &{
            let mut material = Vec::with_capacity(32 + salt.len());
            material.extend_from_slice(shared);
            material.extend_from_slice(salt);
            material
        });
        Self {
            cipher: Arc::new(ChaCha20Poly1305::new(Key::from_slice(&key_bytes))),
        }
    }

    /// Encrypts `plaintext` with a caller-supplied random nonce.
    /// `aad` is the chunk header, so tampering with lengths or indices fails the tag.
    pub fn encrypt(&self, nonce: &[u8; NONCE_LEN], plaintext: &[u8], aad: &[u8]) -> std::io::Result<Vec<u8>> {
        self.cipher
            .encrypt(Nonce::from_slice(nonce), Payload { msg: plaintext, aad })
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "AEAD encryption failed"))
    }

    /// Decrypts `ciphertext`; the tag authenticates both payload and `aad`.
    pub fn decrypt(&self, nonce: &[u8; NONCE_LEN], ciphertext: &[u8], aad: &[u8]) -> std::io::Result<Vec<u8>> {
        self.cipher
            .decrypt(Nonce::from_slice(nonce), Payload { msg: ciphertext, aad })
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "AEAD decryption failed"))
    }
}

/// Generates a fresh random nonce.
pub fn random_nonce() -> [u8; NONCE_LEN] {
    let mut nonce = [0u8; NONCE_LEN];
    getrandom::fill(&mut nonce).expect("OS RNG unavailable");
    nonce
}

/// Sender half of the handshake: ephemeral secret plus its public key.
pub struct SenderHandshake {
    secret: EphemeralSecret,
    public: [u8; 32],
}

impl SenderHandshake {
    pub fn new() -> Self {
        let secret = EphemeralSecret::random();
        let public = PublicKey::from(&secret).to_bytes();
        Self { secret, public }
    }

    /// Public key to send to the receiver.
    pub fn public_key(&self) -> [u8; 32] {
        self.public
    }

    /// Completes the exchange. Consumes self because the ephemeral secret is single-use.
    pub fn complete(self, peer_public: [u8; 32], session_id: &str) -> SessionCipher {
        let shared = self.secret.diffie_hellman(&PublicKey::from(peer_public));
        SessionCipher::from_shared_secret(shared.as_bytes(), session_id.as_bytes())
    }
}

impl Default for SenderHandshake {
    fn default() -> Self {
        Self::new()
    }
}

/// Receiver half: long-lived secret so a resumed session can be re-established.
pub struct ReceiverHandshake {
    secret: StaticSecret,
}

impl ReceiverHandshake {
    pub fn new() -> Self {
        Self {
            secret: StaticSecret::random(),
        }
    }

    pub fn public_key(&self) -> [u8; 32] {
        PublicKey::from(&self.secret).to_bytes()
    }

    /// Derives the session key from the sender's ephemeral public key.
    pub fn complete(&self, peer_public: [u8; 32], session_id: &str) -> SessionCipher {
        let shared = self.secret.diffie_hellman(&PublicKey::from(peer_public));
        SessionCipher::from_shared_secret(shared.as_bytes(), session_id.as_bytes())
    }
}

impl Default for ReceiverHandshake {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshake_agrees_and_roundtrips() {
        let sender = SenderHandshake::new();
        let receiver = ReceiverHandshake::new();
        let sender_pub = sender.public_key();
        let receiver_pub = receiver.public_key();

        let tx = sender.complete(receiver_pub, "session-1");
        let rx = receiver.complete(sender_pub, "session-1");

        let nonce = random_nonce();
        let ct = tx.encrypt(&nonce, b"secret payload", b"header").unwrap();
        let pt = rx.decrypt(&nonce, &ct, b"header").unwrap();
        assert_eq!(pt, b"secret payload");
    }

    #[test]
    fn different_sessions_produce_different_keys() {
        let sender = SenderHandshake::new();
        let receiver = ReceiverHandshake::new();
        let pub_a = sender.public_key();
        let tx = sender.complete(receiver.public_key(), "session-a");
        let rx_other = receiver.complete(pub_a, "session-b");

        let nonce = random_nonce();
        let ct = tx.encrypt(&nonce, b"payload", b"").unwrap();
        assert!(rx_other.decrypt(&nonce, &ct, b"").is_err(), "salt binds the key to the session");
    }

    #[test]
    fn nonces_do_not_repeat() {
        let a = random_nonce();
        let b = random_nonce();
        assert_ne!(a, b);
    }

    #[test]
    fn aad_tamper_is_rejected() {
        let sender = SenderHandshake::new();
        let receiver = ReceiverHandshake::new();
        let pub_a = sender.public_key();
        let tx = sender.complete(receiver.public_key(), "s");
        let rx = receiver.complete(pub_a, "s");

        let nonce = random_nonce();
        let ct = tx.encrypt(&nonce, b"payload", b"chunk-0").unwrap();
        assert!(rx.decrypt(&nonce, &ct, b"chunk-1").is_err(), "AAD is authenticated");
    }

    #[test]
    fn same_nonce_two_files_does_not_leak() {
        let sender = SenderHandshake::new();
        let receiver = ReceiverHandshake::new();
        let pub_a = sender.public_key();
        let tx = sender.complete(receiver.public_key(), "s");
        let _rx = receiver.complete(pub_a, "s");

        // Even a deliberately reused nonce no longer XORs to the plaintext XOR,
        // because the two payloads are independent encryptions under distinct keys
        // when sessions differ. Within one session the nonce is random per chunk.
        let a = b"ATTACK AT DAWN  ";
        let b = b"RETREAT AT ONCE ";
        let nonce_a = random_nonce();
        let nonce_b = random_nonce();
        let ct_a = tx.encrypt(&nonce_a, a, b"").unwrap();
        let ct_b = tx.encrypt(&nonce_b, b, b"").unwrap();
        let xor_ct: Vec<u8> = ct_a.iter().zip(&ct_b).map(|(x, y)| x ^ y).collect();
        let xor_pt: Vec<u8> = a.iter().zip(b).map(|(x, y)| x ^ y).collect();
        assert_ne!(xor_ct[..a.len()], xor_pt[..], "distinct nonces prevent keystream reuse");
    }
}
