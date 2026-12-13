use crate::crypto::VoiceCipher;
use crate::dave::DaveManager;
use cantus_audio::{FRAME_DURATION_MS, FRAME_SAMPLES, SILENCE_OPUS_FRAME, SharedAudioPlayer};
use parking_lot::Mutex;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tracing::{debug, warn};

const STATS_INTERVAL: u64 = 500;
const STARVATION_FRAMES: u64 = 250;
const DAVE_WAIT_WARN_FRAMES: u64 = 500;
const SILENCE_HOLD_FRAMES: u8 = 5;

pub struct RtpPacerParams {
    pub ssrc: u32,
    pub socket: Arc<UdpSocket>,
    pub cipher: VoiceCipher,
    pub player: SharedAudioPlayer,
    pub dave: Arc<Mutex<DaveManager>>,
    pub speaking_active: Arc<AtomicBool>,
    pub ws_out: mpsc::UnboundedSender<WsMessage>,
    pub shutdown_rx: watch::Receiver<bool>,
}

struct PacerState {
    seq: u16,
    timestamp: u32,
    nonce: u32,
    speaking: bool,
    silence_left: u8,
    sent: u64,
    sent_real: u64,
    sent_silence: u64,
    dropped_dave: u64,
    starved: u64,
    send_errors: u64,
}

impl PacerState {
    const fn new() -> Self {
        Self {
            seq: 0,
            timestamp: 0,
            nonce: 1,
            speaking: false,
            silence_left: 0,
            sent: 0,
            sent_real: 0,
            sent_silence: 0,
            dropped_dave: 0,
            starved: 0,
            send_errors: 0,
        }
    }
}

fn update_speaking(params: &RtpPacerParams, state: &mut PacerState, active: bool) {
    state.speaking = active;
    params.speaking_active.store(active, Ordering::Relaxed);
    let msg = json!({
        "op": 5,
        "d": { "speaking": u8::from(active), "delay": 0, "ssrc": params.ssrc }
    });
    let _ = params.ws_out.send(WsMessage::Text(msg.to_string().into()));
}

fn frame_payload(params: &RtpPacerParams, state: &mut PacerState, pkt: &[u8]) -> Option<Vec<u8>> {
    let mut dave = params.dave.lock();
    if dave.protocol_version() > 0 && !dave.is_e2ee_active() {
        state.dropped_dave = state.dropped_dave.saturating_add(1);
        if state.dropped_dave == DAVE_WAIT_WARN_FRAMES {
            warn!(
                ssrc = params.ssrc,
                dropped = state.dropped_dave,
                "voice audio is waiting for a DAVE key ratchet"
            );
        }
        return None;
    }
    let e2ee = dave.encrypt_audio_frame(pkt).into_owned();
    drop(dave);

    state.starved = 0;
    state.sent_real = state.sent_real.saturating_add(1);
    if !state.speaking {
        update_speaking(params, state, true);
    }
    state.silence_left = SILENCE_HOLD_FRAMES;
    Some(e2ee)
}

fn silence_payload(
    params: &RtpPacerParams,
    state: &mut PacerState,
    playing: bool,
) -> Option<Vec<u8>> {
    if !playing {
        if state.silence_left == 0 {
            return None;
        }
        state.silence_left -= 1;
        if state.silence_left == 0 && state.speaking {
            update_speaking(params, state, false);
        }
        state.sent_silence = state.sent_silence.saturating_add(1);
        return Some(SILENCE_OPUS_FRAME.to_vec());
    }
    if !state.speaking {
        update_speaking(params, state, true);
    }
    state.silence_left = SILENCE_HOLD_FRAMES;
    state.starved = state.starved.saturating_add(1);
    if state.starved.is_multiple_of(STARVATION_FRAMES) {
        warn!(
            ssrc = params.ssrc,
            frames = state.starved,
            "voice pacer has no decoded audio while a track is playing"
        );
    }
    state.sent_silence = state.sent_silence.saturating_add(1);
    Some(SILENCE_OPUS_FRAME.to_vec())
}

async fn send_payload(params: &RtpPacerParams, state: &mut PacerState, opus: &[u8]) {
    let Ok(rtp) =
        params
            .cipher
            .seal_rtp_packet(state.seq, state.timestamp, params.ssrc, state.nonce, opus)
    else {
        return;
    };
    if let Err(error) = params.socket.send(&rtp).await {
        state.send_errors = state.send_errors.saturating_add(1);
        if state.send_errors == 1 {
            warn!(ssrc = params.ssrc, %error, "voice RTP send failed");
        }
    }
    state.seq = state.seq.wrapping_add(1);
    state.timestamp = state
        .timestamp
        .wrapping_add(u32::try_from(FRAME_SAMPLES).unwrap_or(960));
    state.nonce = state.nonce.wrapping_add(1);
    state.sent = state.sent.saturating_add(1);
    if state.sent.is_multiple_of(STATS_INTERVAL) {
        debug!(
            ssrc = params.ssrc,
            sent = state.sent,
            real = state.sent_real,
            silence = state.sent_silence,
            dropped_dave = state.dropped_dave,
            starved = state.starved,
            send_errors = state.send_errors,
            "voice RTP pacing stats"
        );
    }
}

pub async fn run_rtp_pacer(mut params: RtpPacerParams) {
    let mut state = PacerState::new();
    let mut interval = tokio::time::interval(Duration::from_millis(FRAME_DURATION_MS));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = params.shutdown_rx.changed() => {
                if *params.shutdown_rx.borrow() {
                    if state.speaking {
                        update_speaking(&params, &mut state, false);
                    }
                    break;
                }
            }
            _ = interval.tick() => {
                let (maybe_opus, playing) = {
                    let mut guard = params.player.lock();
                    (guard.provide_opus_frame(), guard.is_playing())
                };
                let payload = match maybe_opus {
                    Some(pkt) => frame_payload(&params, &mut state, &pkt)
                        .or_else(|| silence_payload(&params, &mut state, playing)),
                    None => silence_payload(&params, &mut state, playing),
                };
                if let Some(opus) = payload {
                    send_payload(&params, &mut state, &opus).await;
                }
            }
        }
    }
}
