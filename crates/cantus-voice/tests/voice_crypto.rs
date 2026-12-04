use cantus_voice::{
    EncryptionMode, VoiceCipher, build_ip_discovery_packet, parse_ip_discovery_response,
};

#[test]
fn negotiates_modern_aead_modes() {
    let modes = vec![
        "xsalsa20_poly1305".to_string(),
        "aead_xchacha20_poly1305_rtpsize".to_string(),
        "aead_aes256_gcm_rtpsize".to_string(),
    ];
    assert_eq!(
        EncryptionMode::negotiate(&modes).unwrap(),
        EncryptionMode::Aes256GcmRtpSize
    );

    let fallback = vec!["aead_xchacha20_poly1305_rtpsize".to_string()];
    assert_eq!(
        EncryptionMode::negotiate(&fallback).unwrap(),
        EncryptionMode::XChaCha20Poly1305RtpSize
    );
}

#[test]
fn rtp_seal_aes_and_xchacha_produce_valid_packets() {
    let key = [42u8; 32];
    let opus = [0xF8u8, 0xFF, 0xFE];

    let aes = VoiceCipher::new(EncryptionMode::Aes256GcmRtpSize, &key).unwrap();
    let pkt_aes = aes.seal_rtp_packet(1, 960, 12345, 7, &opus).unwrap();
    // 12 header + 3 payload + 16 tag + 4 nonce = 35 bytes
    assert_eq!(pkt_aes.len(), 35);
    assert_eq!(&pkt_aes[31..35], &7u32.to_le_bytes());

    let xchacha = VoiceCipher::new(EncryptionMode::XChaCha20Poly1305RtpSize, &key).unwrap();
    let pkt_xc = xchacha.seal_rtp_packet(2, 1920, 12345, 8, &opus).unwrap();
    assert_eq!(pkt_xc.len(), 35);
    assert_eq!(&pkt_xc[31..35], &8u32.to_le_bytes());
}

#[test]
fn ip_discovery_roundtrip() {
    let mut pkt = build_ip_discovery_packet(0x1122_3344);
    assert_eq!(&pkt[0..2], &1u16.to_be_bytes());
    assert_eq!(&pkt[4..8], &0x1122_3344_u32.to_be_bytes());

    let ip = b"203.0.113.5";
    pkt[8..8 + ip.len()].copy_from_slice(ip);
    pkt[72..74].copy_from_slice(&50001u16.to_be_bytes());

    let (parsed_ip, parsed_port) = parse_ip_discovery_response(&pkt).unwrap();
    assert_eq!(parsed_ip, "203.0.113.5");
    assert_eq!(parsed_port, 50001);
}
