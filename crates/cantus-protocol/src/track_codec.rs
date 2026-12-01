use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::{Buf, BufMut, BytesMut};
use thiserror::Error;

pub const TRACK_INFO_VERSIONED: u32 = 1;
pub const TRACK_INFO_VERSION: u8 = 3;

#[derive(Debug, Error)]
pub enum TrackCodecError {
    #[error("invalid base64 track string: {0}")]
    Base64(#[from] base64::DecodeError),
    #[error("unexpected end of track data")]
    UnexpectedEof,
    #[error("empty track message")]
    EmptyMessage,
    #[error("invalid modified UTF-8 string")]
    InvalidUtf8,
    #[error("string too long for Java DataOutput.writeUTF ({0} bytes)")]
    StringTooLong(usize),
    #[error("unsupported track info version: {0}")]
    UnsupportedVersion(u8),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedTrackData {
    pub version: u8,
    pub title: String,
    pub author: String,
    pub length: i64,
    pub identifier: String,
    pub is_stream: bool,
    pub uri: Option<String>,
    pub artwork_url: Option<String>,
    pub isrc: Option<String>,
    pub source_name: String,
    /// Source-specific binary payload (e.g. probeInfo for HTTP/Local).
    pub source_details: Vec<u8>,
    pub position: i64,
}

impl DecodedTrackData {
    /// Encodes the track metadata into a base64 binary payload.
    ///
    /// # Errors
    /// Returns [`TrackCodecError`] if any string exceeds Java Modified UTF-8 length limits.
    pub fn encode_base64(&self) -> Result<String, TrackCodecError> {
        let mut msg = BytesMut::with_capacity(256);
        msg.put_u8(TRACK_INFO_VERSION);
        write_java_utf(&mut msg, &self.title)?;
        write_java_utf(&mut msg, &self.author)?;
        msg.put_i64(self.length);
        write_java_utf(&mut msg, &self.identifier)?;
        msg.put_u8(u8::from(self.is_stream));
        write_nullable_text(&mut msg, self.uri.as_deref())?;
        write_nullable_text(&mut msg, self.artwork_url.as_deref())?;
        write_nullable_text(&mut msg, self.isrc.as_deref())?;
        write_java_utf(&mut msg, &self.source_name)?;
        msg.extend_from_slice(&self.source_details);
        msg.put_i64(self.position);

        let msg_len =
            u32::try_from(msg.len()).map_err(|_| TrackCodecError::StringTooLong(msg.len()))?;
        let header = ((TRACK_INFO_VERSIONED) << 30) | (msg_len & 0x3FFF_FFFF);
        let mut out = BytesMut::with_capacity(4 + msg.len());
        out.put_u32(header);
        out.extend_from_slice(&msg);

        Ok(STANDARD.encode(&out))
    }

    /// Decodes a base64 binary track payload.
    ///
    /// # Errors
    /// Returns [`TrackCodecError`] if the base64 or binary structure is invalid or truncated.
    pub fn decode_base64(encoded: &str) -> Result<Self, TrackCodecError> {
        let raw = STANDARD.decode(encoded.trim())?;
        let mut buf = &raw[..];
        if buf.remaining() < 4 {
            return Err(TrackCodecError::UnexpectedEof);
        }

        let header = buf.get_u32();
        let flags = (header & 0xC000_0000) >> 30;
        let size = (header & 0x3FFF_FFFF) as usize;
        if size == 0 {
            return Err(TrackCodecError::EmptyMessage);
        }
        if buf.remaining() < size {
            return Err(TrackCodecError::UnexpectedEof);
        }

        let mut msg = &buf[..size];
        let version = if (flags & TRACK_INFO_VERSIONED) != 0 {
            read_u8(&mut msg)?
        } else {
            1
        };
        if version == 0 || version > TRACK_INFO_VERSION {
            return Err(TrackCodecError::UnsupportedVersion(version));
        }

        let title = read_java_utf(&mut msg)?;
        let author = read_java_utf(&mut msg)?;
        let length = read_i64(&mut msg)?;
        let identifier = read_java_utf(&mut msg)?;
        let is_stream = read_u8(&mut msg)? != 0;
        let uri = if version >= 2 {
            read_nullable_text(&mut msg)?
        } else {
            None
        };
        let artwork_url = if version >= 3 {
            read_nullable_text(&mut msg)?
        } else {
            None
        };
        let isrc = if version >= 3 {
            read_nullable_text(&mut msg)?
        } else {
            None
        };

        let source_name = read_java_utf(&mut msg)?;
        if msg.remaining() < 8 {
            return Err(TrackCodecError::UnexpectedEof);
        }
        let details_len = msg.remaining() - 8;
        let source_details = msg[..details_len].to_vec();
        msg.advance(details_len);
        let position = read_i64(&mut msg)?;

        Ok(Self {
            version,
            title,
            author,
            length,
            identifier,
            is_stream,
            uri,
            artwork_url,
            isrc,
            source_name,
            source_details,
            position,
        })
    }
}

fn read_u8(buf: &mut &[u8]) -> Result<u8, TrackCodecError> {
    if buf.remaining() < 1 {
        return Err(TrackCodecError::UnexpectedEof);
    }
    Ok(buf.get_u8())
}

fn read_i64(buf: &mut &[u8]) -> Result<i64, TrackCodecError> {
    if buf.remaining() < 8 {
        return Err(TrackCodecError::UnexpectedEof);
    }
    Ok(buf.get_i64())
}

fn write_nullable_text(buf: &mut BytesMut, text: Option<&str>) -> Result<(), TrackCodecError> {
    if let Some(s) = text {
        buf.put_u8(1);
        write_java_utf(buf, s)
    } else {
        buf.put_u8(0);
        Ok(())
    }
}

fn read_nullable_text(buf: &mut &[u8]) -> Result<Option<String>, TrackCodecError> {
    let exists = read_u8(buf)? != 0;
    if exists {
        Ok(Some(read_java_utf(buf)?))
    } else {
        Ok(None)
    }
}

/// Encodes a Rust string using Java's Modified UTF-8 (`DataOutput.writeUTF`).
///
/// # Errors
/// Returns [`TrackCodecError::StringTooLong`] if the encoded byte length exceeds `u16::MAX`.
pub fn write_java_utf(buf: &mut BytesMut, s: &str) -> Result<(), TrackCodecError> {
    let mut encoded = Vec::with_capacity(s.len());
    for code_unit in s.encode_utf16() {
        if (0x0001..=0x007F).contains(&code_unit) {
            encoded.push(code_unit.to_le_bytes()[0]);
        } else if code_unit <= 0x07FF {
            encoded.push((0xC0 | ((code_unit >> 6) & 0x1F)).to_le_bytes()[0]);
            encoded.push((0x80 | (code_unit & 0x3F)).to_le_bytes()[0]);
        } else {
            encoded.push((0xE0 | ((code_unit >> 12) & 0x0F)).to_le_bytes()[0]);
            encoded.push((0x80 | ((code_unit >> 6) & 0x3F)).to_le_bytes()[0]);
            encoded.push((0x80 | (code_unit & 0x3F)).to_le_bytes()[0]);
        }
    }
    let len_u16 =
        u16::try_from(encoded.len()).map_err(|_| TrackCodecError::StringTooLong(encoded.len()))?;
    buf.put_u16(len_u16);
    buf.extend_from_slice(&encoded);
    Ok(())
}

/// Decodes Java's Modified UTF-8 (`DataInput.readUTF`).
///
/// # Errors
/// Returns [`TrackCodecError`] if the buffer is truncated or contains invalid Modified UTF-8.
pub fn read_java_utf(buf: &mut &[u8]) -> Result<String, TrackCodecError> {
    if buf.remaining() < 2 {
        return Err(TrackCodecError::UnexpectedEof);
    }
    let len = buf.get_u16() as usize;
    if buf.remaining() < len {
        return Err(TrackCodecError::UnexpectedEof);
    }
    let bytes = &buf[..len];
    buf.advance(len);

    // Fast path: pure standard UTF-8 without 0xC0 0x80 or 3-byte surrogate pairs.
    if let Ok(s) = std::str::from_utf8(bytes) {
        return Ok(s.to_string());
    }

    // Modified UTF-8 fallback (CESU-8 + 0xC0 0x80 for NUL).
    let mut utf16 = Vec::with_capacity(len);
    let mut i = 0;
    while i < bytes.len() {
        let b0 = bytes[i];
        if b0 < 0x80 {
            utf16.push(u16::from(b0));
            i += 1;
        } else if (b0 & 0xE0) == 0xC0 {
            if i + 1 >= bytes.len() {
                return Err(TrackCodecError::InvalidUtf8);
            }
            let b1 = bytes[i + 1];
            if (b1 & 0xC0) != 0x80 {
                return Err(TrackCodecError::InvalidUtf8);
            }
            utf16.push((u16::from(b0 & 0x1F) << 6) | u16::from(b1 & 0x3F));
            i += 2;
        } else if (b0 & 0xF0) == 0xE0 {
            if i + 2 >= bytes.len() {
                return Err(TrackCodecError::InvalidUtf8);
            }
            let b1 = bytes[i + 1];
            let b2 = bytes[i + 2];
            if (b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 {
                return Err(TrackCodecError::InvalidUtf8);
            }
            utf16.push(
                (u16::from(b0 & 0x0F) << 12) | (u16::from(b1 & 0x3F) << 6) | u16::from(b2 & 0x3F),
            );
            i += 3;
        } else {
            return Err(TrackCodecError::InvalidUtf8);
        }
    }

    String::from_utf16(&utf16).map_err(|_| TrackCodecError::InvalidUtf8)
}
