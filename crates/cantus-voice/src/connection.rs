use crate::crypto::{
    EncryptionMode, VoiceCipher, build_ip_discovery_packet, parse_ip_discovery_response,
};
use crate::dave::{DaveManager, DaveOutgoing};
use crate::gateway::{
    GatewayPayload, HelloData, IdentifyData, ReadyData, SessionDescriptionData, VoiceEvent,
};
use crate::rtp_pacer::{RtpPacerParams, run_rtp_pacer};
use cantus_audio::SharedAudioPlayer;
use cantus_protocol::VoiceState;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tracing::{error, info, warn};

pub struct VoiceConnection {
    guild_id: String,
    connected: Arc<AtomicBool>,
    ping_ms: Arc<AtomicI64>,
    shutdown_tx: watch::Sender<bool>,
}

impl VoiceConnection {
    pub fn connect(
        session_id: String,
        guild_id: String,
        user_id: String,
        voice_state: VoiceState,
        player: SharedAudioPlayer,
        events_tx: mpsc::UnboundedSender<VoiceEvent>,
    ) -> Self {
        let connected = Arc::new(AtomicBool::new(false));
        let ping_ms = Arc::new(AtomicI64::new(-1));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let conn_flag = Arc::clone(&connected);
        let ping_ref = Arc::clone(&ping_ms);
        let gid = guild_id.clone();

        tokio::spawn(async move {
            run_voice_session(VoiceSessionConfig {
                session_id,
                guild_id: gid,
                user_id,
                voice_state,
                player,
                events_tx,
                connected: conn_flag,
                ping_ms: ping_ref,
                shutdown_rx,
            })
            .await;
        });

        Self {
            guild_id,
            connected,
            ping_ms,
            shutdown_tx,
        }
    }

    #[must_use]
    pub fn guild_id(&self) -> &str {
        &self.guild_id
    }

    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn ping_ms(&self) -> i64 {
        self.ping_ms.load(Ordering::Relaxed)
    }

    pub fn disconnect(&self) {
        let _ = self.shutdown_tx.send(true);
        self.connected.store(false, Ordering::Relaxed);
    }
}

impl Drop for VoiceConnection {
    fn drop(&mut self) {
        self.disconnect();
    }
}

async fn handle_ready_op(
    guild_id: &str,
    ready: ReadyData,
    out_tx: &mpsc::UnboundedSender<WsMessage>,
) -> Option<(u32, EncryptionMode, Arc<UdpSocket>)> {
    let mode = match EncryptionMode::negotiate(&ready.modes) {
        Ok(m) => m,
        Err(e) => {
            warn!(guild_id = %guild_id, error = %e, "unsupported voice modes");
            return None;
        }
    };

    let remote: SocketAddr = format!("{}:{}", ready.ip, ready.port).parse().ok()?;
    let sock = UdpSocket::bind("0.0.0.0:0").await.ok()?;
    sock.connect(remote).await.ok()?;
    let disc = build_ip_discovery_packet(ready.ssrc);
    sock.send(&disc).await.ok()?;
    let mut resp = [0u8; 74];
    let n = tokio::time::timeout(Duration::from_secs(5), sock.recv(&mut resp))
        .await
        .ok()?
        .ok()?;
    let Some((ext_ip, ext_port)) = parse_ip_discovery_response(&resp[..n]) else {
        warn!(guild_id = %guild_id, "failed to parse UDP IP discovery response");
        return None;
    };
    info!(guild_id = %guild_id, ext_ip = %ext_ip, ext_port, mode = mode.as_str(), "voice UDP IP discovered");

    let sock = Arc::new(sock);
    let b = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or([0u8; 16], |d| d.as_nanos().to_le_bytes());
    let rtc_connection_id = format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-4{:01x}{:02x}-8{:01x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[15],
        b[14],
        b[13],
        b[12],
        b[11],
        b[10],
        b[9] & 0x0f,
        b[8],
        b[7] & 0x0f,
        b[6],
        b[5],
        b[4],
        b[3],
        b[2],
        b[1],
        b[0],
    );
    let select = json!({
        "op": 1,
        "d": {
            "protocol": "udp",
            "codecs": [{
                "name": "opus",
                "type": "audio",
                "priority": 1000,
                "payload_type": 120
            }],
            "rtc_connection_id": rtc_connection_id,
            "data": {
                "address": ext_ip,
                "port": ext_port,
                "mode": mode.as_str()
            },
            "address": ext_ip,
            "port": ext_port,
            "mode": mode.as_str()
        }
    });
    info!(guild_id = %guild_id, mode = mode.as_str(), "sending OP 1 SelectProtocol");
    let _ = out_tx.send(WsMessage::Text(select.to_string().into()));

    let video = json!({
        "op": 12,
        "d": {
            "audio_ssrc": ready.ssrc,
            "video_ssrc": 0,
            "rtx_ssrc": 0
        }
    });
    let _ = out_tx.send(WsMessage::Text(video.to_string().into()));
    Some((ready.ssrc, mode, sock))
}

struct VoiceSessionCtx<'a> {
    session_id: &'a str,
    guild_id: &'a str,
    player: &'a SharedAudioPlayer,
    dave: &'a Arc<Mutex<DaveManager>>,
    connected: &'a AtomicBool,
    speaking_active: &'a Arc<AtomicBool>,
    out_tx: &'a mpsc::UnboundedSender<WsMessage>,
    shutdown_rx: &'a watch::Receiver<bool>,
}

fn handle_session_description_op(
    ctx: &VoiceSessionCtx<'_>,
    sd: &SessionDescriptionData,
    negotiated_mode: Option<EncryptionMode>,
    udp_socket: Option<&Arc<UdpSocket>>,
    ready_ssrc: u32,
    sender_handle: &mut Option<tokio::task::JoinHandle<()>>,
) -> bool {
    let (Some(mode), Some(sock)) = (negotiated_mode, udp_socket.cloned()) else {
        warn!(guild_id = %ctx.guild_id, "received OP 4 before OP 2 Ready");
        return true;
    };
    let Ok(cipher) = VoiceCipher::new(mode, &sd.secret_key) else {
        warn!(guild_id = %ctx.guild_id, key_len = sd.secret_key.len(), "invalid voice secret_key");
        return false;
    };
    let dave_ver = sd.dave_protocol_version.unwrap_or(0);
    ctx.connected.store(true, Ordering::Relaxed);
    info!(guild_id = %ctx.guild_id, mode = mode.as_str(), dave_version = dave_ver, ssrc = ready_ssrc, "voice connection ready");

    let outgoing = ctx.dave.lock().on_session_description(dave_ver);
    send_dave_outgoing(ctx.out_tx, outgoing);

    if ctx.speaking_active.load(Ordering::Relaxed) {
        let msg = json!({
            "op": 5,
            "d": { "speaking": 1, "delay": 0, "ssrc": ready_ssrc }
        });
        let _ = ctx.out_tx.send(WsMessage::Text(msg.to_string().into()));
    }

    if let Some(h) = sender_handle.take() {
        h.abort();
    }
    *sender_handle = Some(tokio::spawn(run_rtp_pacer(RtpPacerParams {
        ssrc: ready_ssrc,
        socket: sock,
        cipher,
        player: Arc::clone(ctx.player),
        dave: Arc::clone(ctx.dave),
        speaking_active: Arc::clone(ctx.speaking_active),
        ws_out: ctx.out_tx.clone(),
        shutdown_rx: ctx.shutdown_rx.clone(),
    })));
    true
}

fn handle_dave_json_op(
    dave: &Mutex<DaveManager>,
    out_tx: &mpsc::UnboundedSender<WsMessage>,
    op: u8,
    d: &Value,
) {
    let u16_field =
        |k: &str| u16::try_from(d.get(k).and_then(Value::as_u64).unwrap_or(0)).unwrap_or(0);
    match op {
        11 => {
            if let Some(ids) = d.get("user_ids").and_then(Value::as_array) {
                let mut guard = dave.lock();
                for id in ids {
                    if let Some(uid) = id.as_str().and_then(|s| s.parse::<u64>().ok()) {
                        guard.add_user(uid);
                    }
                }
            }
        }
        13 => {
            if let Some(uid) = d
                .get("user_id")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<u64>().ok())
            {
                dave.lock().remove_user(uid);
            }
        }
        21 => {
            let outgoing = dave
                .lock()
                .on_prepare_transition(u16_field("transition_id"), u16_field("protocol_version"));
            send_dave_outgoing(out_tx, outgoing);
        }
        22 => dave
            .lock()
            .on_execute_transition(u16_field("transition_id")),
        24 => {
            let epoch = d.get("epoch").and_then(Value::as_u64).unwrap_or(0);
            let outgoing = dave
                .lock()
                .on_prepare_epoch(epoch, u16_field("protocol_version"));
            send_dave_outgoing(out_tx, outgoing);
        }
        _ => {}
    }
}

type VoiceWsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect_and_identify(
    session_id: &str,
    guild_id: &str,
    user_id: &str,
    voice_state: &VoiceState,
    events_tx: &mpsc::UnboundedSender<VoiceEvent>,
) -> Option<VoiceWsStream> {
    let host = voice_state
        .endpoint
        .strip_prefix("wss://")
        .or_else(|| voice_state.endpoint.strip_prefix("ws://"))
        .unwrap_or(&voice_state.endpoint);
    let host = host.strip_suffix(":80").unwrap_or(host);
    let url = format!("wss://{host}/?v=8");
    info!(guild_id = %guild_id, url = %url, "connecting to Discord voice websocket");

    let (mut ws_stream, _) = match connect_async(&url).await {
        Ok(res) => res,
        Err(e) => {
            error!(guild_id = %guild_id, error = %e, "failed to connect voice websocket");
            let _ = events_tx.send(VoiceEvent::WebSocketClosed {
                session_id: session_id.to_string(),
                guild_id: guild_id.to_string(),
                code: 4000,
                reason: e.to_string(),
                by_remote: false,
            });
            return None;
        }
    };

    let identify = json!({
        "op": 0,
        "d": IdentifyData {
            server_id: guild_id,
            user_id,
            session_id: &voice_state.session_id,
            token: &voice_state.token,
            max_dave_protocol_version: DaveManager::max_protocol_version(),
        }
    });
    ws_stream
        .send(WsMessage::Text(identify.to_string().into()))
        .await
        .ok()
        .map(|()| ws_stream)
}

struct VoiceSessionState {
    heartbeat_interval_ms: Option<u64>,
    last_heartbeat_sent: Option<Instant>,
    last_seq: i64,
    negotiated_mode: Option<EncryptionMode>,
    ready_ssrc: u32,
    udp_socket: Option<Arc<UdpSocket>>,
    sender_handle: Option<tokio::task::JoinHandle<()>>,
    hb_timer: tokio::time::Interval,
}

async fn handle_text_payload(
    ctx: &VoiceSessionCtx<'_>,
    ping_ms: &AtomicI64,
    st: &mut VoiceSessionState,
    txt: &str,
) -> bool {
    let Ok(payload) = serde_json::from_str::<GatewayPayload>(txt) else {
        return true;
    };
    if let Some(s) = payload.seq {
        st.last_seq = s;
    }
    match payload.op {
        8 => {
            if let Ok(hello) = serde_json::from_value::<HelloData>(payload.d) {
                st.heartbeat_interval_ms = Some(hello.heartbeat_interval);
                let interval = Duration::from_millis(hello.heartbeat_interval);
                st.hb_timer =
                    tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
                st.hb_timer
                    .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            }
        }
        2 => {
            let Ok(ready) = serde_json::from_value::<ReadyData>(payload.d) else {
                return true;
            };
            let Some((ssrc, mode, sock)) = handle_ready_op(ctx.guild_id, ready, ctx.out_tx).await
            else {
                return false;
            };
            st.ready_ssrc = ssrc;
            st.negotiated_mode = Some(mode);
            st.udp_socket = Some(sock);
        }
        4 => {
            let sd = match serde_json::from_value::<SessionDescriptionData>(payload.d.clone()) {
                Ok(s) => s,
                Err(e) => {
                    warn!(guild_id = %ctx.guild_id, error = %e, payload = %payload.d, "failed to parse OP 4 SessionDescription");
                    return true;
                }
            };
            return handle_session_description_op(
                ctx,
                &sd,
                st.negotiated_mode,
                st.udp_socket.as_ref(),
                st.ready_ssrc,
                &mut st.sender_handle,
            );
        }
        6 => {
            if let Some(sent) = st.last_heartbeat_sent.take() {
                ping_ms.store(
                    i64::try_from(sent.elapsed().as_millis()).unwrap_or(i64::MAX),
                    Ordering::Relaxed,
                );
            }
        }
        12 => {
            if ctx.speaking_active.load(Ordering::Relaxed) && st.ready_ssrc != 0 {
                let msg = json!({
                    "op": 5,
                    "d": { "speaking": 1, "delay": 0, "ssrc": st.ready_ssrc }
                });
                let _ = ctx.out_tx.send(WsMessage::Text(msg.to_string().into()));
            }
        }
        11 | 13 | 21 | 22 | 24 => {
            handle_dave_json_op(ctx.dave, ctx.out_tx, payload.op, &payload.d);
        }
        _ => {
            info!(guild_id = %ctx.guild_id, op = payload.op, "received voice gateway op");
        }
    }
    true
}

async fn handle_ws_msg(
    ctx: &VoiceSessionCtx<'_>,
    events_tx: &mpsc::UnboundedSender<VoiceEvent>,
    ping_ms: &AtomicI64,
    st: &mut VoiceSessionState,
    msg: Result<WsMessage, tokio_tungstenite::tungstenite::Error>,
) -> bool {
    match msg {
        Ok(WsMessage::Text(txt)) => handle_text_payload(ctx, ping_ms, st, &txt).await,
        Ok(WsMessage::Binary(bin)) => {
            if bin.len() >= 3 {
                info!(guild_id = %ctx.guild_id, op = bin[2], len = bin.len(), "voice binary DAVE frame");
            }
            let outgoing = ctx.dave.lock().on_binary_frame(&bin);
            send_dave_outgoing(ctx.out_tx, outgoing);
            true
        }
        Ok(WsMessage::Close(frame)) => {
            let (code, reason) = frame.map_or((1000, String::new()), |f| {
                (f.code.into(), f.reason.to_string())
            });
            warn!(guild_id = %ctx.guild_id, code, reason = %reason, "voice websocket closed by remote");
            let _ = events_tx.send(VoiceEvent::WebSocketClosed {
                session_id: ctx.session_id.to_string(),
                guild_id: ctx.guild_id.to_string(),
                code,
                reason,
                by_remote: true,
            });
            false
        }
        Err(e) => {
            let _ = events_tx.send(VoiceEvent::WebSocketClosed {
                session_id: ctx.session_id.to_string(),
                guild_id: ctx.guild_id.to_string(),
                code: 1006,
                reason: e.to_string(),
                by_remote: false,
            });
            false
        }
        _ => true,
    }
}

struct VoiceSessionConfig {
    session_id: String,
    guild_id: String,
    user_id: String,
    voice_state: VoiceState,
    player: SharedAudioPlayer,
    events_tx: mpsc::UnboundedSender<VoiceEvent>,
    connected: Arc<AtomicBool>,
    ping_ms: Arc<AtomicI64>,
    shutdown_rx: watch::Receiver<bool>,
}

async fn run_voice_session(config: VoiceSessionConfig) {
    let mut shutdown_rx = config.shutdown_rx;
    let Some(ws_stream) = connect_and_identify(
        &config.session_id,
        &config.guild_id,
        &config.user_id,
        &config.voice_state,
        &config.events_tx,
    )
    .await
    else {
        return;
    };
    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    let uid_num = config.user_id.parse::<u64>().unwrap_or(0);
    let cid_num = config
        .voice_state
        .channel_id
        .as_deref()
        .and_then(|c| c.parse::<u64>().ok())
        .unwrap_or_else(|| config.guild_id.parse::<u64>().unwrap_or(0));
    let dave = Arc::new(Mutex::new(DaveManager::new(uid_num, cid_num)));
    let speaking_active = Arc::new(AtomicBool::new(false));

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<WsMessage>();
    let writer_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if ws_tx.send(msg).await.is_err() {
                break;
            }
        }
    });

    let mut hb_timer = tokio::time::interval(Duration::from_secs(30));
    hb_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut st = VoiceSessionState {
        heartbeat_interval_ms: None,
        last_heartbeat_sent: None,
        last_seq: -1,
        negotiated_mode: None,
        ready_ssrc: 0,
        udp_socket: None,
        sender_handle: None,
        hb_timer,
    };

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    let _ = out_tx.send(WsMessage::Close(None));
                    break;
                }
            }
            _ = st.hb_timer.tick(), if st.heartbeat_interval_ms.is_some() => {
                let nonce = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(0));
                st.last_heartbeat_sent = Some(Instant::now());
                let hb = json!({
                    "op": 3,
                    "d": {
                        "t": nonce,
                        "seq_ack": st.last_seq
                    }
                });
                if out_tx.send(WsMessage::Text(hb.to_string().into())).is_err() {
                    break;
                }
            }
            msg = ws_rx.next() => {
                let Some(msg) = msg else {
                    let _ = config.events_tx.send(VoiceEvent::WebSocketClosed {
                        session_id: config.session_id.clone(),
                        guild_id: config.guild_id.clone(),
                        code: 1006,
                        reason: "voice websocket closed".into(),
                        by_remote: true,
                    });
                    break;
                };

                let ctx = VoiceSessionCtx {
                    session_id: &config.session_id,
                    guild_id: &config.guild_id,
                    player: &config.player,
                    dave: &dave,
                    connected: &config.connected,
                    speaking_active: &speaking_active,
                    out_tx: &out_tx,
                    shutdown_rx: &shutdown_rx,
                };
                if !handle_ws_msg(&ctx, &config.events_tx, &config.ping_ms, &mut st, msg).await {
                    break;
                }
            }
        }
    }

    config.connected.store(false, Ordering::Relaxed);
    if let Some(h) = st.sender_handle {
        h.abort();
    }
    writer_task.abort();
}

fn send_dave_outgoing(out_tx: &mpsc::UnboundedSender<WsMessage>, items: Vec<DaveOutgoing>) {
    for item in items {
        let msg = match item {
            DaveOutgoing::Binary(b) => WsMessage::Binary(b.into()),
            DaveOutgoing::Json(j) => WsMessage::Text(j.into()),
        };
        let _ = out_tx.send(msg);
    }
}
