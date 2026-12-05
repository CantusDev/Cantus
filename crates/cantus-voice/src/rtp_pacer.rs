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

pub async fn run_rtp_pacer(mut params: RtpPacerParams) {
    let mut seq: u16 = 0;
    let mut timestamp: u32 = 0;
    let mut nonce: u32 = 1;
    let mut speaking = false;
    let mut silence_left: u8 = 0;

    let mut interval = tokio::time::interval(Duration::from_millis(FRAME_DURATION_MS));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);

    loop {
        tokio::select! {
            _ = params.shutdown_rx.changed() => {
                if *params.shutdown_rx.borrow() {
                    break;
                }
            }
            _ = interval.tick() => {
                let maybe_opus = {
                    let mut guard = params.player.lock();
                    guard.provide_opus_frame()
                };

                let payload_opt = match maybe_opus {
                    Some(pkt) => {
                        if !speaking {
                            speaking = true;
                            params.speaking_active.store(true, Ordering::Relaxed);
                            let msg = json!({
                                "op": 5,
                                "d": { "speaking": 1, "delay": 0, "ssrc": params.ssrc }
                            });
                            let _ = params.ws_out.send(WsMessage::Text(msg.to_string().into()));
                        }
                        silence_left = 5;
                        Some(pkt)
                    }
                    None if silence_left > 0 => {
                        silence_left -= 1;
                        if silence_left == 0 && speaking {
                            speaking = false;
                            params.speaking_active.store(false, Ordering::Relaxed);
                        }
                        Some(SILENCE_OPUS_FRAME.to_vec())
                    }
                    None => None,
                };

                if let Some(opus) = payload_opt {
                    let e2ee_frame = params.dave.lock().encrypt_audio_frame(&opus).into_owned();
                    if let Ok(rtp) = params.cipher.seal_rtp_packet(seq, timestamp, params.ssrc, nonce, &e2ee_frame) {
                        let _ = params.socket.send(&rtp).await;
                        seq = seq.wrapping_add(1);
                        timestamp = timestamp.wrapping_add(u32::try_from(FRAME_SAMPLES).unwrap_or(960));
                        nonce = nonce.wrapping_add(1);
                    }
                }
            }
        }
    }
}
