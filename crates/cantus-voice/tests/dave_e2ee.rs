use cantus_audio::SILENCE_OPUS_FRAME;
use cantus_voice::{DaveManager, DaveOutgoing};

#[test]
fn dave_manager_emits_key_package_on_v1_session_description() {
    let mut mgr = DaveManager::new(111_222_333, 444_555_666);
    assert_eq!(DaveManager::max_protocol_version(), 1);
    assert_eq!(mgr.protocol_version(), 0);

    let out = mgr.on_session_description(1);
    assert_eq!(mgr.protocol_version(), 1);
    assert_eq!(out.len(), 1);

    match &out[0] {
        DaveOutgoing::Binary(bytes) => {
            assert_eq!(bytes[0], 26); // OP 26: dave_mls_key_package
            assert!(bytes.len() > 32);
        }
        other @ DaveOutgoing::Json(_) => panic!("expected OP 26 Binary frame, got {other:?}"),
    }
}

#[test]
fn dave_manager_handles_downgrade_transition_and_silence_passthrough() {
    let mut mgr = DaveManager::new(1001, 2002);
    let _ = mgr.on_session_description(1);

    // Silence packet must never be encrypted
    let out_silence = mgr.encrypt_audio_frame(&SILENCE_OPUS_FRAME);
    assert_eq!(out_silence.as_ref(), &SILENCE_OPUS_FRAME);

    // Prepare transition to protocol_version 0 (downgrade)
    let out = mgr.on_prepare_transition(42, 0);
    assert_eq!(out.len(), 1);
    match &out[0] {
        DaveOutgoing::Json(json) => {
            assert!(json.contains(r#""op":23"#));
            assert!(json.contains(r#""transition_id":42"#));
        }
        other @ DaveOutgoing::Binary(_) => panic!("expected OP 23 Json, got {other:?}"),
    }

    mgr.on_execute_transition(42);
    assert_eq!(mgr.protocol_version(), 0);
    assert!(!mgr.is_e2ee_active());
}

#[test]
fn dave_manager_tracks_recognized_users_and_prepare_epoch() {
    let mut mgr = DaveManager::new(100, 200);
    mgr.add_user(101);
    mgr.add_user(102);
    mgr.remove_user(101);

    let out = mgr.on_prepare_epoch(1, 1);
    assert_eq!(out.len(), 1);
    assert!(matches!(&out[0], DaveOutgoing::Binary(b) if b[0] == 26));
}
