use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use cantus_protocol::TrackCodecError;
use cantus_protocol::track_codec::{DecodedTrackData, TRACK_INFO_VERSION};

fn sample() -> DecodedTrackData {
    DecodedTrackData {
        version: TRACK_INFO_VERSION,
        title: "Sample title".into(),
        author: "Sample author".into(),
        length: 123_456,
        identifier: "abc123".into(),
        is_stream: false,
        uri: Some("https://example.invalid/stream".into()),
        artwork_url: Some("https://example.invalid/art.png".into()),
        isrc: Some("US-ABC-12-34567".into()),
        source_name: "http".into(),
        source_details: vec![0, 1, 2, 3, 255],
        position: 42,
    }
}

struct Lcg(u64);

impl Lcg {
    fn next_byte(&mut self) -> u8 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        u8::try_from((self.0 >> 56) & 0xFF).unwrap()
    }

    fn fill(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next_byte()).collect()
    }
}

#[test]
fn unicode_and_modified_utf8_roundtrip() {
    let strings = [
        "plain ascii",
        "日本語のタイトル",
        "emoji 🎵🔥 and more",
        "nul\u{0}inside",
        "𝄞 non-BMP surrogate pair",
        "éèêë",
    ];
    for text in strings {
        let mut data = sample();
        data.title = text.to_string();
        data.author = text.to_string();
        data.identifier = text.to_string();
        let encoded = data.encode_base64().unwrap();
        let decoded = DecodedTrackData::decode_base64(&encoded).unwrap();
        assert_eq!(decoded.title, text);
        assert_eq!(decoded.author, text);
        assert_eq!(decoded.identifier, text);
    }
}

#[test]
fn malformed_base64_is_an_error_not_a_panic() {
    let inputs = [
        "",
        " ",
        "!",
        "====",
        "not base64 at all",
        "AAAA",
        "////",
        "A",
        "QAAA",
    ];
    for input in inputs {
        assert!(DecodedTrackData::decode_base64(input).is_err());
    }
}

#[test]
fn every_truncation_of_a_valid_payload_is_rejected() {
    let encoded = sample().encode_base64().unwrap();
    let raw = STANDARD.decode(&encoded).unwrap();
    for cut in 0..raw.len() {
        let truncated = STANDARD.encode(&raw[..cut]);
        assert!(
            DecodedTrackData::decode_base64(&truncated).is_err(),
            "payload truncated to {cut} bytes should not decode"
        );
    }
}

#[test]
fn arbitrary_payload_bytes_never_panic() {
    let mut rng = Lcg(0x5EED_CAFE);
    for len in 0..256usize {
        let mut raw = Vec::with_capacity(4 + len);
        let header = (1u32 << 30) | u32::try_from(len).unwrap();
        raw.extend_from_slice(&header.to_be_bytes());
        raw.extend_from_slice(&rng.fill(len));
        let encoded = STANDARD.encode(&raw);
        if let Ok(decoded) = DecodedTrackData::decode_base64(&encoded) {
            let _ = decoded.encode_base64();
        }
    }
}

#[test]
fn corrupted_versions_are_reported() {
    for version in [0u8, 4, 255] {
        let mut raw = Vec::new();
        let header = (1u32 << 30) | 4;
        raw.extend_from_slice(&header.to_be_bytes());
        raw.push(version);
        raw.extend_from_slice(&[0, 0, 0]);
        let encoded = STANDARD.encode(&raw);
        assert!(matches!(
            DecodedTrackData::decode_base64(&encoded),
            Err(TrackCodecError::UnsupportedVersion(v)) if v == version
        ));
    }
}

#[test]
fn large_source_details_roundtrip() {
    let mut rng = Lcg(42);
    let mut data = sample();
    data.source_details = rng.fill(1024 * 1024);
    let encoded = data.encode_base64().unwrap();
    let decoded = DecodedTrackData::decode_base64(&encoded).unwrap();
    assert_eq!(decoded.source_details, data.source_details);
}

#[test]
fn oversized_strings_are_rejected() {
    let mut data = sample();
    data.title = "a".repeat(70_000);
    assert!(matches!(
        data.encode_base64(),
        Err(TrackCodecError::StringTooLong(_))
    ));

    let mut data = sample();
    data.title = "\u{0}".repeat(40_000);
    assert!(matches!(
        data.encode_base64(),
        Err(TrackCodecError::StringTooLong(_))
    ));
}

#[test]
fn optional_fields_stay_none() {
    let mut data = sample();
    data.uri = None;
    data.artwork_url = None;
    data.isrc = None;
    data.source_details.clear();
    let decoded = DecodedTrackData::decode_base64(&data.encode_base64().unwrap()).unwrap();
    assert_eq!(decoded, data);
}
