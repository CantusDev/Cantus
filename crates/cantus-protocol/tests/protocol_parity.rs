use cantus_protocol::omissible::Omissible;
use cantus_protocol::track_codec::{DecodedTrackData, TRACK_INFO_VERSION};
use cantus_protocol::*;

#[test]
fn player_update_omissible_semantics() {
    let raw = r#"{"track":{"encoded":null},"endTime":null,"volume":80}"#;
    let update: PlayerUpdate = serde_json::from_str(raw).unwrap();

    assert_eq!(
        update.track,
        Omissible::Present(PlayerUpdateTrack {
            encoded: Omissible::Present(None),
            identifier: Omissible::Omitted,
            user_data: Omissible::Omitted,
        })
    );
    assert_eq!(update.end_time, Omissible::Present(None));
    assert_eq!(update.volume, Omissible::Present(80));
    assert_eq!(update.paused, Omissible::Omitted);
    assert_eq!(update.position, Omissible::Omitted);

    let reserialized = serde_json::to_string(&update).unwrap();
    assert!(!reserialized.contains("paused"));
    assert!(!reserialized.contains("position"));
    assert!(reserialized.contains(r#""endTime":null"#));
}

#[test]
fn filters_validation_and_defaults() {
    let raw = r#"{"volume":1.2,"karaoke":{"level":0.5},"timescale":null}"#;
    let filters: Filters = serde_json::from_str(raw).unwrap();

    assert_eq!(filters.volume, Omissible::Present(1.2));
    assert_eq!(
        filters.karaoke,
        Omissible::Present(Some(Karaoke {
            level: 0.5,
            mono_level: 1.0,
            filter_band: 220.0,
            filter_width: 100.0,
        }))
    );
    assert_eq!(filters.timescale, Omissible::Present(None));
    assert_eq!(filters.tremolo, Omissible::Omitted);

    let disabled = vec!["karaoke".to_string(), "lowPass".to_string()];
    assert_eq!(filters.validate(&disabled), vec!["karaoke"]);
}

#[test]
fn load_result_tagged_serialization() {
    let empty = LoadResult::empty();
    let empty_json = serde_json::to_string(&empty).unwrap();
    assert_eq!(empty_json, r#"{"loadType":"empty","data":null}"#);
    assert_eq!(
        serde_json::from_str::<LoadResult>(&empty_json).unwrap(),
        empty
    );

    let err = LoadResult::Error(Exception {
        message: Some("boom".into()),
        severity: Severity::Common,
        cause: "java.lang.RuntimeException".into(),
        cause_stack_trace: String::new(),
    });
    let err_json = serde_json::to_string(&err).unwrap();
    assert!(err_json.contains(r#""loadType":"error""#));
    assert!(err_json.contains(r#""severity":"common""#));
    assert_eq!(serde_json::from_str::<LoadResult>(&err_json).unwrap(), err);
}

#[test]
fn websocket_message_roundtrip() {
    let msg = Message::Event(Box::new(EmittedEvent::TrackEnd {
        guild_id: "123456".into(),
        track: Track {
            encoded: "QAAA...".into(),
            info: TrackInfo {
                identifier: "dQw4w9WgXcQ".into(),
                is_seekable: true,
                author: "Rick Astley".into(),
                length: 212_000,
                is_stream: false,
                position: 0,
                title: "Never Gonna Give You Up".into(),
                uri: Some("https://www.youtube.com/watch?v=dQw4w9WgXcQ".into()),
                source_name: "youtube".into(),
                artwork_url: None,
                isrc: None,
            },
            plugin_info: serde_json::Map::default(),
            user_data: serde_json::Map::default(),
        },
        reason: AudioTrackEndReason::Finished,
    }));

    let json = serde_json::to_string(&msg).unwrap();
    assert!(json.contains(r#""op":"event""#));
    assert!(json.contains(r#""type":"TrackEndEvent""#));
    assert!(json.contains(r#""reason":"finished""#));
    assert_eq!(serde_json::from_str::<Message>(&json).unwrap(), msg);
}

#[test]
fn track_binary_codec_roundtrip_with_unicode_and_emoji() {
    let track = DecodedTrackData {
        version: TRACK_INFO_VERSION,
        title: "Test Song 🎵 日本語".into(),
        author: "Artist".into(),
        length: 185_000,
        identifier: "abc123".into(),
        is_stream: false,
        uri: Some("https://example.com/audio.mp3".into()),
        artwork_url: Some("https://example.com/art.jpg".into()),
        isrc: Some("USRC17607839".into()),
        source_name: "http".into(),
        source_details: vec![1, 0, 3, b'm', b'p', b'3'],
        position: 42_000,
    };

    let b64 = track.encode_base64().unwrap();
    let decoded = DecodedTrackData::decode_base64(&b64).unwrap();
    assert_eq!(decoded, track);
}

#[test]
fn version_semver_ordering() {
    let v4_0_0 = Version::from_semver("4.0.0");
    let v4_0_0_rc1 = Version::from_semver("4.0.0-rc.1");
    let v4_0_0_rc2 = Version::from_semver("4.0.0-rc.2");
    assert!(v4_0_0_rc1 < v4_0_0_rc2);
    assert!(v4_0_0_rc2 < v4_0_0);
}
