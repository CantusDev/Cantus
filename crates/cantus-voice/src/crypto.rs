use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce as AesNonce};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use thiserror::Error;

pub const MODE_AES256_GCM: &str = "aead_aes256_gcm_rtpsize";
pub const MODE_XCHACHA20_POLY1305: &str = "aead_xchacha20_poly1305_rtpsize";

#[derive(Debug, Error)]
pub enum VoiceCryptoError {
    #[error("no supported Discord voice encryption mode in: {0:?}")]
    UnsupportedModes(Vec<String>),
    #[error("invalid secret key length: {0}")]
    InvalidKeyLength(usize),
    #[error("aead encryption failed")]
    EncryptFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncryptionMode {
    Aes256GcmRtpSize,
    XChaCha20Poly1305RtpSize,
}

impl EncryptionMode {
    /// Negotiates a supported AEAD RTP encryption mode from Discord's offered `available` list.
    ///
    /// # Errors
    /// Returns [`VoiceCryptoError::UnsupportedModes`] if none of the offered modes are supported.
    pub fn negotiate(available: &[String]) -> Result<Self, VoiceCryptoError> {
        if available.iter().any(|m| m == MODE_AES256_GCM) {
            Ok(Self::Aes256GcmRtpSize)
        } else if available.iter().any(|m| m == MODE_XCHACHA20_POLY1305) {
            Ok(Self::XChaCha20Poly1305RtpSize)
        } else {
            Err(VoiceCryptoError::UnsupportedModes(available.to_vec()))
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Aes256GcmRtpSize => MODE_AES256_GCM,
            Self::XChaCha20Poly1305RtpSize => MODE_XCHACHA20_POLY1305,
        }
    }
}

pub enum VoiceCipher {
    Aes256Gcm(Box<Aes256Gcm>),
    XChaCha20Poly1305(Box<XChaCha20Poly1305>),
}

impl VoiceCipher {
    /// Creates a new [`VoiceCipher`] from the negotiated `mode` and 32-byte `key`.
    ///
    /// # Errors
    /// Returns [`VoiceCryptoError::InvalidKeyLength`] if `key.len() != 32`.
    pub fn new(mode: EncryptionMode, key: &[u8]) -> Result<Self, VoiceCryptoError> {
        if key.len() != 32 {
            return Err(VoiceCryptoError::InvalidKeyLength(key.len()));
        }
        match mode {
            EncryptionMode::Aes256GcmRtpSize => Ok(Self::Aes256Gcm(Box::new(
                Aes256Gcm::new_from_slice(key)
                    .map_err(|_| VoiceCryptoError::InvalidKeyLength(key.len()))?,
            ))),
            EncryptionMode::XChaCha20Poly1305RtpSize => Ok(Self::XChaCha20Poly1305(Box::new(
                XChaCha20Poly1305::new_from_slice(key)
                    .map_err(|_| VoiceCryptoError::InvalidKeyLength(key.len()))?,
            ))),
        }
    }

    /// Builds a complete Discord RTP packet: `[12-byte RTP header] [ciphertext + tag] [4-byte LE nonce]`.
    ///
    /// # Errors
    /// Returns [`VoiceCryptoError::EncryptFailed`] if AEAD encryption fails.
    pub fn seal_rtp_packet(
        &self,
        sequence: u16,
        timestamp: u32,
        ssrc: u32,
        nonce_counter: u32,
        opus_payload: &[u8],
    ) -> Result<Vec<u8>, VoiceCryptoError> {
        let mut header = [0u8; 12];
        header[0] = 0x80;
        header[1] = 0x78;
        header[2..4].copy_from_slice(&sequence.to_be_bytes());
        header[4..8].copy_from_slice(&timestamp.to_be_bytes());
        header[8..12].copy_from_slice(&ssrc.to_be_bytes());

        let nonce_le = nonce_counter.to_le_bytes();
        let ciphertext = match self {
            Self::Aes256Gcm(cipher) => {
                let mut nonce = [0u8; 12];
                nonce[..4].copy_from_slice(&nonce_le);
                cipher
                    .encrypt(
                        &AesNonce::from(nonce),
                        Payload {
                            msg: opus_payload,
                            aad: &header,
                        },
                    )
                    .map_err(|_| VoiceCryptoError::EncryptFailed)?
            }
            Self::XChaCha20Poly1305(cipher) => {
                let mut nonce = [0u8; 24];
                nonce[..4].copy_from_slice(&nonce_le);
                cipher
                    .encrypt(
                        &XNonce::from(nonce),
                        Payload {
                            msg: opus_payload,
                            aad: &header,
                        },
                    )
                    .map_err(|_| VoiceCryptoError::EncryptFailed)?
            }
        };

        let mut packet = Vec::with_capacity(12 + ciphertext.len() + 4);
        packet.extend_from_slice(&header);
        packet.extend_from_slice(&ciphertext);
        packet.extend_from_slice(&nonce_le);
        Ok(packet)
    }
}

/// Builds a 74-byte Discord UDP IP Discovery request packet.
#[must_use]
pub fn build_ip_discovery_packet(ssrc: u32) -> [u8; 74] {
    let mut pkt = [0u8; 74];
    pkt[0..2].copy_from_slice(&1u16.to_be_bytes());
    pkt[2..4].copy_from_slice(&70u16.to_be_bytes());
    pkt[4..8].copy_from_slice(&ssrc.to_be_bytes());
    pkt
}

/// Parses a 74-byte Discord UDP IP Discovery response packet into `(ip, port)`.
#[must_use]
pub fn parse_ip_discovery_response(pkt: &[u8]) -> Option<(String, u16)> {
    if pkt.len() < 74 {
        return None;
    }
    let ip_bytes = &pkt[8..72];
    let nul_pos = ip_bytes
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(ip_bytes.len());
    let ip = std::str::from_utf8(&ip_bytes[..nul_pos]).ok()?.to_string();
    let port = u16::from_be_bytes([pkt[72], pkt[73]]);
    Some((ip, port))
}
