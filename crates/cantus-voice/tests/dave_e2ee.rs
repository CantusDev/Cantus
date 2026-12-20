use cantus_audio::SILENCE_OPUS_FRAME;
use cantus_voice::{DaveManager, DaveOutgoing};
use openmls::prelude::tls_codec::{DeserializeBytes, Serialize};
use openmls::prelude::{
    BasicCredential, Ciphersuite, ExternalProposal, ExternalSender, GroupEpoch, GroupId,
    KeyPackageIn, MlsMessageIn, OpenMlsProvider, ProtocolVersion, SenderExtensionIndex, VLBytes,
};
use openmls_basic_credential::SignatureKeyPair;
use openmls_rust_crypto::OpenMlsRustCrypto;
use serde_json::Value;

const GROUP_ID: u64 = 444_555_666;
const USER_A: u64 = 111_222_333;
const USER_B: u64 = 222_333_444;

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

/// Plays the role of the voice gateway's external sender for MLS test groups.
struct TestExternalSender {
    provider: OpenMlsRustCrypto,
    group_id: GroupId,
    signer: SignatureKeyPair,
    external_sender: ExternalSender,
}

impl TestExternalSender {
    fn new(group_id: u64) -> Self {
        let ciphersuite = Ciphersuite::MLS_128_DHKEMP256_AES128GCM_SHA256_P256;
        let signer = SignatureKeyPair::new(ciphersuite.signature_algorithm()).unwrap();
        let external_sender = ExternalSender::new(
            signer.public().into(),
            BasicCredential::new(vec![0x00, 0x01, 0x01, 0x00]).into(),
        );

        Self {
            provider: OpenMlsRustCrypto::default(),
            group_id: GroupId::from_slice(&group_id.to_be_bytes()),
            signer,
            external_sender,
        }
    }

    fn marshalled_external_sender(&self) -> Vec<u8> {
        self.external_sender.tls_serialize_detached().unwrap()
    }

    /// Returns an append `dave_mls_proposals` payload proposing to add `key_package`.
    fn propose_add(&self, epoch: u64, key_package: &[u8]) -> Vec<u8> {
        let key_package = KeyPackageIn::tls_deserialize_exact_bytes(key_package)
            .unwrap()
            .validate(self.provider.crypto(), ProtocolVersion::Mls10)
            .unwrap();

        let message = ExternalProposal::new_add::<OpenMlsRustCrypto>(
            key_package,
            self.group_id.clone(),
            GroupEpoch::from(epoch),
            &self.signer,
            SenderExtensionIndex::new(0),
        )
        .unwrap();

        VLBytes::new(message.tls_serialize_detached().unwrap())
            .tls_serialize_detached()
            .unwrap()
    }
}

fn dave_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(3 + payload.len());
    frame.extend_from_slice(&[0, 0, opcode]);
    frame.extend_from_slice(payload);
    frame
}

fn expect_key_package(out: &[DaveOutgoing]) -> Vec<u8> {
    let [DaveOutgoing::Binary(frame)] = out else {
        panic!("expected one OP 26 binary frame, got {out:?}");
    };
    assert_eq!(frame[0], 26);
    frame[1..].to_vec()
}

fn expect_ready(out: &[DaveOutgoing], transition_id: u16) {
    let [DaveOutgoing::Json(raw)] = out else {
        panic!("expected one OP 23 JSON frame, got {out:?}");
    };
    let value: Value = serde_json::from_str(raw).expect("OP 23 must be valid JSON");
    assert_eq!(value.get("op").and_then(Value::as_u64), Some(23));
    assert_eq!(
        value.pointer("/d/transition_id").and_then(Value::as_u64),
        Some(u64::from(transition_id))
    );
}

fn split_commit_welcome(body: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let (_, welcome) = MlsMessageIn::tls_deserialize_bytes(body)
        .expect("OP 28 must contain a serialized MLS commit followed by a welcome");
    let commit_len = body.len() - welcome.len();
    let (commit, welcome) = body.split_at(commit_len);
    (commit.to_vec(), welcome.to_vec())
}

fn establish_pair(user_a: u64, user_b: u64, transition_id: u16) -> (DaveManager, DaveManager) {
    let sender = TestExternalSender::new(GROUP_ID);
    let mut a = DaveManager::new(user_a, GROUP_ID);
    let mut b = DaveManager::new(user_b, GROUP_ID);

    let _ = a.on_session_description(1);
    let b_key_package = expect_key_package(&b.on_session_description(1));
    a.add_user(user_b);
    b.add_user(user_a);

    let external_sender = sender.marshalled_external_sender();
    assert_eq!(
        a.on_binary_frame(&dave_frame(25, &external_sender)),
        Vec::new()
    );
    assert_eq!(
        b.on_binary_frame(&dave_frame(25, &external_sender)),
        Vec::new()
    );

    let proposal = sender.propose_add(0, &b_key_package);
    let mut proposals_payload = vec![0];
    proposals_payload.extend_from_slice(&proposal);
    let commit_welcome = a.on_binary_frame(&dave_frame(27, &proposals_payload));
    let [DaveOutgoing::Binary(frame28)] = commit_welcome.as_slice() else {
        panic!("expected OP 28 binary frame, got {commit_welcome:?}");
    };
    assert_eq!(frame28[0], 28);
    let (commit, welcome) = split_commit_welcome(&frame28[1..]);

    let mut commit_payload = transition_id.to_be_bytes().to_vec();
    commit_payload.extend_from_slice(&commit);
    let ready_a = a.on_binary_frame(&dave_frame(29, &commit_payload));
    expect_ready(&ready_a, transition_id);
    assert!(!a.is_e2ee_active()); // keys switch only on execute_transition
    a.on_execute_transition(transition_id);
    assert!(a.is_e2ee_active());

    let mut welcome_payload = transition_id.to_be_bytes().to_vec();
    welcome_payload.extend_from_slice(&welcome);
    let ready_b = b.on_binary_frame(&dave_frame(30, &welcome_payload));
    expect_ready(&ready_b, transition_id);
    assert!(!b.is_e2ee_active());
    b.on_execute_transition(transition_id);
    assert!(b.is_e2ee_active());

    (a, b)
}

#[test]
fn dave_manager_ignores_commit_without_queued_proposals_and_keeps_ratchet() {
    let (mut a, _b) = establish_pair(USER_A, USER_B, 1);
    let opus = [0xf8, 0xff, 0xfe, 0x01, 0x02];
    let encrypted = a.encrypt_audio_frame(&opus);
    assert_ne!(encrypted.as_ref(), &opus[..]);

    // OP 24 with epoch 1 recreates the MLS group, keeping old keys usable until
    // the next transition executes.
    let out = a.on_prepare_epoch(1, 1);
    let _key_package = expect_key_package(&out);
    assert!(a.is_e2ee_active());

    // a commit for a pending group without queued proposals is ignored by
    // davey. it must not produce OP 23 or clear the existing key ratchet.
    let mut commit_payload = 2u16.to_be_bytes().to_vec();
    commit_payload.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
    let ignored = a.on_binary_frame(&dave_frame(29, &commit_payload));
    assert_eq!(
        ignored,
        Vec::new(),
        "ignored commit must not ready a transition"
    );
    a.on_execute_transition(2);
    assert!(
        a.is_e2ee_active(),
        "ignored commit must not clear the active key ratchet"
    );
    let encrypted = a.encrypt_audio_frame(&opus);
    assert_ne!(encrypted.as_ref(), &opus[..]);
}

#[test]
fn dave_manager_keeps_ratchet_across_sole_member_reset() {
    let (mut a, _b) = establish_pair(USER_A, USER_B, 1);
    let opus = [0xf8, 0xff, 0xfe, 0x01, 0x02];
    let encrypted = a.encrypt_audio_frame(&opus);
    assert_ne!(encrypted.as_ref(), &opus[..]);

    let out = a.on_prepare_epoch(1, 1);
    let _key_package = expect_key_package(&out);
    assert_eq!(a.on_prepare_transition(0, 1), Vec::new());
    assert!(
        a.is_e2ee_active(),
        "sole-member reset must keep the previous ratchet until a new group is committed"
    );
    let encrypted = a.encrypt_audio_frame(&opus);
    assert_ne!(encrypted.as_ref(), &opus[..]);
}

#[test]
fn dave_manager_reports_invalid_welcome_and_resends_key_package() {
    let sender = TestExternalSender::new(GROUP_ID);
    let mut mgr = DaveManager::new(USER_A, GROUP_ID);
    let _ = mgr.on_session_description(1);
    assert_eq!(
        mgr.on_binary_frame(&dave_frame(25, &sender.marshalled_external_sender())),
        Vec::new()
    );

    let mut payload = 7u16.to_be_bytes().to_vec();
    payload.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
    let out = mgr.on_binary_frame(&dave_frame(30, &payload));
    assert_eq!(
        out.len(),
        2,
        "expected OP 31 plus a new key package: {out:?}"
    );
    let [DaveOutgoing::Json(op31), DaveOutgoing::Binary(key_package)] = out.as_slice() else {
        panic!("expected OP 31 JSON then OP 26 binary, got {out:?}");
    };
    let value: Value = serde_json::from_str(op31).expect("OP 31 must be valid JSON");
    assert_eq!(value.get("op").and_then(Value::as_u64), Some(31));
    assert_eq!(
        value.pointer("/d/transition_id").and_then(Value::as_u64),
        Some(7)
    );
    assert_eq!(key_package[0], 26);
    assert!(!mgr.is_e2ee_active());
}
