use crate::crypto::VoiceCipher;
use crate::dave::DaveManager;
use cantus_audio::{FRAME_DURATION_MS, FRAME_SAMPLES, SILENCE_OPUS_FRAME, SharedAudioPlayer};
use parking_lot::Mutex;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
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
    starve_streak: u64,
    dave_wait_streak: u64,
    stats: WindowStats,
    window_started: Option<Instant>,
}

/// Counters for one report window, reset every `STATS_INTERVAL` frames.
/// Invariant: `sent == real + starved + dave_wait + silence`.
#[derive(Default)]
struct WindowStats {
    sent: u64,
    real: u64,
    /// Opus silence sent because the player had no decoded frame while playing.
    starved: u64,
    /// Opus silence sent because DAVE had no key ratchet for the decoded frame.
    dave_wait: u64,
    /// Opus silence sent while no track was playing (the speaking tail).
    silence: u64,
    send_errors: u64,
}

impl PacerState {
    fn new() -> Self {
        Self {
            seq: 0,
            timestamp: 0,
            nonce: 1,
            speaking: false,
            silence_left: 0,
            starve_streak: 0,
            dave_wait_streak: 0,
            stats: WindowStats::default(),
            window_started: None,
        }
    }

    fn reset_window(&mut self) {
        self.stats = WindowStats::default();
        self.window_started = None;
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

fn frame_payload(
    params: &RtpPacerParams,
    state: &mut PacerState,
    dave: &mut DaveManager,
    pkt: &[u8],
) -> Option<Vec<u8>> {
    if dave.protocol_version() > 0 && !dave.is_e2ee_active() {
        return None;
    }
    let e2ee = dave.encrypt_audio_frame(pkt).into_owned();

    state.starve_streak = 0;
    state.dave_wait_streak = 0;
    state.stats.real = state.stats.real.saturating_add(1);
    if !state.speaking {
        update_speaking(params, state, true);
    }
    state.silence_left = SILENCE_HOLD_FRAMES;
    Some(e2ee)
}

#[derive(Clone, Copy)]
enum SilenceKind {
    /// The player had no decoded frame ready while a track was playing.
    PlayerStarved,
    /// The player had a frame, but DAVE has no key ratchet to encrypt it.
    DaveWait,
}

fn silence_payload(
    params: &RtpPacerParams,
    state: &mut PacerState,
    playing: bool,
    kind: SilenceKind,
) -> Option<Vec<u8>> {
    if !playing {
        if state.silence_left == 0 {
            return None;
        }
        state.silence_left -= 1;
        if state.silence_left == 0 && state.speaking {
            update_speaking(params, state, false);
        }
        state.stats.silence = state.stats.silence.saturating_add(1);
        return Some(SILENCE_OPUS_FRAME.to_vec());
    }
    if !state.speaking {
        update_speaking(params, state, true);
    }
    state.silence_left = SILENCE_HOLD_FRAMES;
    match kind {
        SilenceKind::PlayerStarved => {
            state.dave_wait_streak = 0;
            state.stats.starved = state.stats.starved.saturating_add(1);
            state.starve_streak = state.starve_streak.saturating_add(1);
            if state.starve_streak.is_multiple_of(STARVATION_FRAMES) {
                warn!(
                    ssrc = params.ssrc,
                    frames = state.starve_streak,
                    "voice pacer has no decoded audio while a track is playing"
                );
            }
        }
        SilenceKind::DaveWait => {
            state.starve_streak = 0;
            state.stats.dave_wait = state.stats.dave_wait.saturating_add(1);
            state.dave_wait_streak = state.dave_wait_streak.saturating_add(1);
            if state.dave_wait_streak == DAVE_WAIT_WARN_FRAMES {
                warn!(
                    ssrc = params.ssrc,
                    frames = state.dave_wait_streak,
                    "voice audio is waiting for a DAVE key ratchet"
                );
            }
        }
    }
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
    if state.window_started.is_none() {
        state.window_started = Some(Instant::now());
    }
    if let Err(error) = params.socket.send(&rtp).await {
        state.stats.send_errors = state.stats.send_errors.saturating_add(1);
        if state.stats.send_errors == 1 {
            warn!(ssrc = params.ssrc, %error, "voice RTP send failed");
        }
    }
    state.seq = state.seq.wrapping_add(1);
    state.timestamp = state
        .timestamp
        .wrapping_add(u32::try_from(FRAME_SAMPLES).unwrap_or(960));
    state.nonce = state.nonce.wrapping_add(1);
    state.stats.sent = state.stats.sent.saturating_add(1);
    if state.stats.sent >= STATS_INTERVAL {
        report_stats(params, state);
    }
}

fn report_stats(params: &RtpPacerParams, state: &mut PacerState) {
    let window = std::mem::take(&mut state.stats);
    let elapsed_ms = state.window_started.take().map_or(0, |started| {
        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
    });
    let fps = window
        .sent
        .saturating_mul(1000)
        .checked_div(elapsed_ms)
        .unwrap_or(0);
    debug!(
        ssrc = params.ssrc,
        sent = window.sent,
        real = window.real,
        silence = window.silence,
        dave_wait = window.dave_wait,
        starved = window.starved,
        send_errors = window.send_errors,
        elapsed_ms,
        fps,
        "voice RTP pacing stats"
    );
}

struct PacerLease {
    player: SharedAudioPlayer,
}

impl PacerLease {
    fn acquire(player: SharedAudioPlayer) -> Self {
        player.lock().pacer_attached();
        Self { player }
    }
}

impl Drop for PacerLease {
    fn drop(&mut self) {
        self.player.lock().pacer_detached();
    }
}

pub struct PacerTask {
    handle: tokio::task::JoinHandle<()>,
}

impl PacerTask {
    pub fn abort(self) {
        self.handle.abort();
    }
}

impl Drop for PacerTask {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub fn spawn_rtp_pacer(params: RtpPacerParams) -> PacerTask {
    let lease = PacerLease::acquire(Arc::clone(&params.player));
    let handle = tokio::spawn(async move {
        let _lease = lease;
        run_rtp_pacer(params).await;
    });
    PacerTask { handle }
}

async fn run_rtp_pacer(mut params: RtpPacerParams) {
    let mut state = PacerState::new();
    let pacer_notify = params.player.lock().pacer_notify();
    let mut interval = tokio::time::interval(Duration::from_millis(FRAME_DURATION_MS));
    // Media pacing has to catch up, never skip: a tick that lands more than 20ms
    // late would drop the whole 20ms frame with `Skip`, so the receiver gets less
    // audio than real time and its jitter buffer underruns. `Burst` replays the
    // missed slots from the decode-ahead buffer instead.
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);

    loop {
        // Register the wake-up before checking playback state so a track that
        // starts between the check and the await cannot be missed.
        let notified = pacer_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let active = state.speaking || state.silence_left > 0 || params.player.lock().is_playing();

        if !active {
            // Idle or paused: no frames to send and no silence tail left, so
            // sleep until playback starts instead of ticking at 50 Hz per guild.
            state.reset_window();
            tokio::select! {
                changed = params.shutdown_rx.changed() => {
                    if changed.is_err() || *params.shutdown_rx.borrow() {
                        if state.speaking {
                            update_speaking(&params, &mut state, false);
                        }
                        break;
                    }
                }
                () = notified.as_mut() => {
                    interval.reset();
                }
            }
            continue;
        }

        tokio::select! {
            changed = params.shutdown_rx.changed() => {
                if changed.is_err() || *params.shutdown_rx.borrow() {
                    if state.speaking {
                        update_speaking(&params, &mut state, false);
                    }
                    break;
                }
            }
            _ = interval.tick() => {
                // Always consume a decoded frame on every 20ms tick so the
                // player's position and track-end events follow wall time even
                // while DAVE has no usable ratchet or its lock is busy. If the
                // frame cannot be encrypted, it is dropped and replaced with
                // silence instead of freezing playback.
                let (maybe_opus, playing) = {
                    let mut guard = params.player.lock();
                    (guard.provide_opus_frame(), guard.is_playing())
                };
                let payload = match maybe_opus {
                    Some(pkt) => {
                        let mut dave = params.dave.try_lock();
                        let ready = dave.as_deref().is_some_and(|d| {
                            d.protocol_version() == 0 || d.is_e2ee_active()
                        });
                        if ready
                            && let Some(dave) = dave.as_deref_mut()
                        {
                            frame_payload(&params, &mut state, dave, &pkt).or_else(|| {
                                silence_payload(
                                    &params,
                                    &mut state,
                                    playing,
                                    SilenceKind::DaveWait,
                                )
                            })
                        } else {
                            silence_payload(
                                &params,
                                &mut state,
                                playing,
                                SilenceKind::DaveWait,
                            )
                        }
                    }
                    None => silence_payload(
                        &params,
                        &mut state,
                        playing,
                        SilenceKind::PlayerStarved,
                    ),
                };
                if let Some(opus) = payload {
                    send_payload(&params, &mut state, &opus).await;
                } else {
                    // Nothing to send: drop the partial window so idle time is
                    // never part of the next pacing report.
                    state.reset_window();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::EncryptionMode;
    use cantus_audio::{AudioPlayer, PlayerEvent, SAMPLE_RATE, open_decoder};
    use cantus_protocol::{AudioTrackEndReason, Track, TrackInfo};
    use std::collections::HashMap;
    use std::io::Cursor;
    use tokio::sync::mpsc;

    fn make_silence_wav(duration_ms: u32) -> Vec<u8> {
        let num_samples = usize::try_from(SAMPLE_RATE * duration_ms / 1000).unwrap();
        let data_size = u32::try_from(num_samples * 2 * 2).unwrap();
        let mut buf = Vec::with_capacity(44 + usize::try_from(data_size).unwrap());
        buf.extend_from_slice(b"RIFF");
        buf.extend_from_slice(&(36 + data_size).to_le_bytes());
        buf.extend_from_slice(b"WAVEfmt ");
        buf.extend_from_slice(&16u32.to_le_bytes());
        buf.extend_from_slice(&1u16.to_le_bytes());
        buf.extend_from_slice(&2u16.to_le_bytes());
        buf.extend_from_slice(&SAMPLE_RATE.to_le_bytes());
        buf.extend_from_slice(&(SAMPLE_RATE * 4).to_le_bytes());
        buf.extend_from_slice(&4u16.to_le_bytes());
        buf.extend_from_slice(&16u16.to_le_bytes());
        buf.extend_from_slice(b"data");
        buf.extend_from_slice(&data_size.to_le_bytes());
        for _ in 0..num_samples {
            buf.extend_from_slice(&0i16.to_le_bytes());
            buf.extend_from_slice(&0i16.to_le_bytes());
        }
        buf
    }

    fn test_track(length_ms: i64) -> Track {
        Track {
            encoded: "test".into(),
            info: TrackInfo {
                identifier: "test".into(),
                is_seekable: true,
                author: "Tester".into(),
                length: length_ms,
                is_stream: false,
                position: 0,
                title: "Silence".into(),
                uri: None,
                source_name: "local".into(),
                artwork_url: None,
                isrc: None,
            },
            plugin_info: serde_json::Map::default(),
            user_data: serde_json::Map::default(),
        }
    }

    #[tokio::test]
    async fn idle_pacer_wakes_when_playback_starts() {
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let player = Arc::new(Mutex::new(
            AudioPlayer::new(
                "session".into(),
                "999".into(),
                Arc::new(HashMap::new()),
                events_tx,
                5000,
                10,
            )
            .unwrap(),
        ));

        let receiver = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        sender
            .connect(receiver.local_addr().unwrap())
            .await
            .unwrap();
        let (ws_tx, _ws_rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = spawn_rtp_pacer(RtpPacerParams {
            ssrc: 4321,
            socket: Arc::new(sender),
            cipher: VoiceCipher::new(EncryptionMode::Aes256GcmRtpSize, &[9u8; 32]).unwrap(),
            player: Arc::clone(&player),
            dave: Arc::new(Mutex::new(DaveManager::new(1, 2))),
            speaking_active: Arc::new(AtomicBool::new(false)),
            ws_out: ws_tx,
            shutdown_rx,
        });

        let mut idle_buf = [0u8; 512];
        assert!(
            tokio::time::timeout(
                Duration::from_millis(100),
                receiver.recv_from(&mut idle_buf)
            )
            .await
            .is_err(),
            "idle pacer should not send RTP packets"
        );

        let decoder = open_decoder(
            Box::new(Cursor::new(make_silence_wav(100))),
            Some("wav"),
            None,
            Vec::new(),
            None,
        )
        .unwrap();
        player
            .lock()
            .play_decoder(test_track(100), decoder, None, None)
            .unwrap();

        let ended = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match events_rx.recv().await {
                    Some(PlayerEvent::TrackEnd {
                        reason: AudioTrackEndReason::Finished,
                        ..
                    }) => break true,
                    Some(_) => {}
                    None => break false,
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(ended, "pacer should wake up and drive playback");
        let _ = shutdown_tx.send(true);
        task.abort();
    }

    #[tokio::test]
    async fn pacer_advances_playback_while_dave_cannot_encrypt() {
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let player = Arc::new(Mutex::new(
            AudioPlayer::new(
                "session".into(),
                "999".into(),
                Arc::new(HashMap::new()),
                events_tx,
                5000,
                10,
            )
            .unwrap(),
        ));
        let decoder = open_decoder(
            Box::new(Cursor::new(make_silence_wav(100))),
            Some("wav"),
            None,
            Vec::new(),
            None,
        )
        .unwrap();
        player
            .lock()
            .play_decoder(test_track(100), decoder, None, None)
            .unwrap();

        let mut dave = DaveManager::new(1, 2);
        assert_eq!(dave.on_prepare_epoch(0, 1), Vec::new());

        assert_eq!(dave.protocol_version(), 1);
        assert!(!dave.is_e2ee_active());

        let receiver = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        sender
            .connect(receiver.local_addr().unwrap())
            .await
            .unwrap();
        let (ws_tx, _ws_rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = spawn_rtp_pacer(RtpPacerParams {
            ssrc: 1234,
            socket: Arc::new(sender),
            cipher: VoiceCipher::new(EncryptionMode::Aes256GcmRtpSize, &[7u8; 32]).unwrap(),
            player: Arc::clone(&player),
            dave: Arc::new(Mutex::new(dave)),
            speaking_active: Arc::new(AtomicBool::new(false)),
            ws_out: ws_tx,
            shutdown_rx,
        });

        let ended = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match events_rx.recv().await {
                    Some(PlayerEvent::TrackEnd {
                        reason: AudioTrackEndReason::Finished,
                        ..
                    }) => break true,
                    Some(_) => {}
                    None => break false,
                }
            }
        })
        .await
        .unwrap();
        assert!(ended);
        assert!(player.lock().current_track().is_none());
        let _ = shutdown_tx.send(true);
        task.abort();
    }
}
