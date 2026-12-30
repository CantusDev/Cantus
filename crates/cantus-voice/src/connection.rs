use crate::crypto::{
    EncryptionMode, VoiceCipher, build_ip_discovery_packet, parse_ip_discovery_response,
};
use crate::dave::{DaveManager, DaveOutgoing};
use crate::gateway::{
    GatewayPayload, HelloData, IdentifyData, ReadyData, ResumeData, SessionDescriptionData,
    VoiceEvent,
};
use crate::rtp_pacer::{PacerTask, RtpPacerParams, spawn_rtp_pacer};
use bytes::Bytes;
use cantus_audio::SharedAudioPlayer;
use cantus_protocol::VoiceState;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::io::ErrorKind;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::mpsc as std_mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::error::ProtocolError;
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};
use tracing::{debug, error, info, trace, warn};

const DAVE_SLOW_EVENT_MS: u64 = 500;
const MAX_RECONNECT_ATTEMPTS: u32 = 3;
const RECONNECT_DELAYS: [Duration; 3] = [
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
];

const fn is_normal_close_code(code: u16) -> bool {
    matches!(code, 1000 | 4006 | 4014 | 4022)
}

const fn is_resumable_close_code(code: u16) -> bool {
    matches!(code, 1006 | 4015)
}

fn reconnect_delay(attempt: u32) -> Duration {
    let index = usize::try_from(attempt.saturating_sub(1))
        .unwrap_or(0)
        .min(RECONNECT_DELAYS.len() - 1);
    RECONNECT_DELAYS[index]
}

fn is_transient_ws_error(error: &WsError) -> bool {
    match error {
        WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake)
        | WsError::ConnectionClosed
        | WsError::AlreadyClosed => true,
        WsError::Io(error) => matches!(
            error.kind(),
            ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
                | ErrorKind::UnexpectedEof
                | ErrorKind::TimedOut
        ),
        _ => false,
    }
}

pub struct VoiceConnection {
    guild_id: String,
    connected: Arc<AtomicBool>,
    active: Arc<AtomicBool>,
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
        let active = Arc::new(AtomicBool::new(true));
        let ping_ms = Arc::new(AtomicI64::new(-1));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let conn_flag = Arc::clone(&connected);
        let active_flag = Arc::clone(&active);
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
                active: active_flag,
                ping_ms: ping_ref,
                shutdown_rx,
            })
            .await;
        });

        Self {
            guild_id,
            connected,
            active,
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

    /// Whether this connection's voice session is still alive (including handshaking).
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn ping_ms(&self) -> i64 {
        self.ping_ms.load(Ordering::Relaxed)
    }

    pub fn disconnect(&self) {
        let _ = self.shutdown_tx.send(true);
        self.connected.store(false, Ordering::Relaxed);
        self.active.store(false, Ordering::Relaxed);
    }
}

impl Drop for VoiceConnection {
    fn drop(&mut self) {
        self.disconnect();
    }
}

const DISCOVERY_ATTEMPTS: u32 = 10;
const DISCOVERY_INTERVAL: Duration = Duration::from_secs(1);

fn udp_endpoints(ip: &str, port: u16) -> Result<(SocketAddr, SocketAddr), String> {
    let ip: IpAddr = ip
        .parse()
        .map_err(|_| format!("voice UDP address is not an IP: {ip}"))?;
    let remote = SocketAddr::new(ip, port);
    let bind = match ip {
        IpAddr::V4(_) => SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0),
        IpAddr::V6(_) => SocketAddr::new(IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED), 0),
    };
    Ok((remote, bind))
}

async fn discover_udp_address(
    guild_id: &str,
    sock: &UdpSocket,
    ssrc: u32,
) -> Result<(String, u16), String> {
    let packet = build_ip_discovery_packet(ssrc);
    let mut response = [0u8; 74];
    for attempt in 1..=DISCOVERY_ATTEMPTS {
        sock.send(&packet)
            .await
            .map_err(|e| format!("voice UDP discovery send failed: {e}"))?;
        match tokio::time::timeout(DISCOVERY_INTERVAL, sock.recv(&mut response)).await {
            Ok(Ok(n)) => {
                if let Some((ip, port)) = parse_ip_discovery_response(&response[..n]) {
                    debug!(
                        guild_id = %guild_id,
                        attempt,
                        ext_ip = %ip,
                        ext_port = port,
                        "voice UDP IP discovered"
                    );
                    return Ok((ip, port));
                }
                debug!(
                    guild_id = %guild_id,
                    attempt,
                    bytes = n,
                    "ignoring unexpected UDP packet during voice IP discovery"
                );
            }
            Ok(Err(e)) => return Err(format!("voice UDP discovery receive failed: {e}")),
            Err(_) => debug!(
                guild_id = %guild_id,
                attempt, "voice UDP IP discovery timed out, retrying"
            ),
        }
    }
    Err(format!(
        "voice UDP IP discovery failed after {DISCOVERY_ATTEMPTS} attempts"
    ))
}

async fn handle_ready_op(
    guild_id: &str,
    ready: ReadyData,
    out_tx: &mpsc::UnboundedSender<WsMessage>,
) -> Result<(u32, EncryptionMode, Arc<UdpSocket>), String> {
    debug!(
        guild_id = %guild_id,
        ip = %ready.ip,
        port = ready.port,
        modes = ?ready.modes,
        "voice ready received"
    );
    let mode = EncryptionMode::negotiate(&ready.modes)
        .map_err(|e| format!("unsupported voice modes: {e}"))?;

    let (remote, bind) = udp_endpoints(&ready.ip, ready.port)?;
    let sock = UdpSocket::bind(bind)
        .await
        .map_err(|e| format!("voice UDP bind {bind} failed: {e}"))?;
    sock.connect(remote)
        .await
        .map_err(|e| format!("voice UDP connect {remote} failed: {e}"))?;
    let (ext_ip, ext_port) = discover_udp_address(guild_id, &sock, ready.ssrc).await?;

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
    let backend = json!({ "op": 16, "d": {} });
    let _ = out_tx.send(WsMessage::Text(backend.to_string().into()));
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
    debug!(guild_id = %guild_id, mode = mode.as_str(), "sending OP 1 SelectProtocol");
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
    Ok((ready.ssrc, mode, sock))
}

struct VoiceSessionCtx<'a> {
    session_id: &'a str,
    guild_id: &'a str,
    player: &'a SharedAudioPlayer,
    dave: &'a Arc<Mutex<DaveManager>>,
    dave_dispatch: &'a DaveDispatcher,
    connected: &'a AtomicBool,
    speaking_active: &'a Arc<AtomicBool>,
    out_tx: &'a mpsc::UnboundedSender<WsMessage>,
    events_tx: &'a mpsc::UnboundedSender<VoiceEvent>,
    shutdown_rx: &'a watch::Receiver<bool>,
}

fn handle_session_description_op(
    ctx: &VoiceSessionCtx<'_>,
    sd: &SessionDescriptionData,
    negotiated_mode: Option<EncryptionMode>,
    udp_socket: Option<&Arc<UdpSocket>>,
    ready_ssrc: u32,
    sender_handle: &mut Option<PacerTask>,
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
    if !*ctx.shutdown_rx.borrow() && !ctx.connected.swap(true, Ordering::Relaxed) {
        let _ = ctx.events_tx.send(VoiceEvent::Ready {
            session_id: ctx.session_id.to_string(),
            guild_id: ctx.guild_id.to_string(),
        });
    }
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

    let next = spawn_rtp_pacer(RtpPacerParams {
        ssrc: ready_ssrc,
        socket: sock,
        cipher,
        player: Arc::clone(ctx.player),
        dave: Arc::clone(ctx.dave),
        speaking_active: Arc::clone(ctx.speaking_active),
        ws_out: ctx.out_tx.clone(),
        shutdown_rx: ctx.shutdown_rx.clone(),
    });
    if let Some(old) = sender_handle.replace(next) {
        old.abort();
    }
    true
}

enum DaveEvent {
    Json { op: u8, d: Value },
    Binary(Bytes),
}

fn process_dave_event(dave: &Mutex<DaveManager>, event: DaveEvent) -> Vec<DaveOutgoing> {
    let mut guard = dave.lock();
    match event {
        DaveEvent::Json { op, d } => {
            let u16_field =
                |k: &str| u16::try_from(d.get(k).and_then(Value::as_u64).unwrap_or(0)).unwrap_or(0);
            match op {
                11 => {
                    if let Some(ids) = d.get("user_ids").and_then(Value::as_array) {
                        for id in ids {
                            if let Some(uid) = id.as_str().and_then(|s| s.parse::<u64>().ok()) {
                                guard.add_user(uid);
                            }
                        }
                    }
                    Vec::new()
                }
                13 => {
                    if let Some(uid) = d
                        .get("user_id")
                        .and_then(Value::as_str)
                        .and_then(|s| s.parse::<u64>().ok())
                    {
                        guard.remove_user(uid);
                    }
                    Vec::new()
                }
                21 => guard.on_prepare_transition(
                    u16_field("transition_id"),
                    u16_field("protocol_version"),
                ),
                22 => {
                    guard.on_execute_transition(u16_field("transition_id"));
                    Vec::new()
                }
                24 => {
                    let epoch = d.get("epoch").and_then(Value::as_u64).unwrap_or(0);
                    guard.on_prepare_epoch(epoch, u16_field("protocol_version"))
                }
                _ => Vec::new(),
            }
        }
        DaveEvent::Binary(bytes) => guard.on_binary_frame(&bytes),
    }
}

fn handle_dave_event(
    guild_id: &str,
    dave: &Mutex<DaveManager>,
    out_tx: &mpsc::UnboundedSender<WsMessage>,
    event: DaveEvent,
) {
    let started = Instant::now();
    let json_op = match &event {
        DaveEvent::Json { op, .. } => Some(*op),
        DaveEvent::Binary(_) => None,
    };
    let outgoing = process_dave_event(dave, event);
    let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    if elapsed_ms >= DAVE_SLOW_EVENT_MS {
        if let Some(op) = json_op {
            warn!(
                guild_id,
                op, elapsed_ms, "DAVE json event processing was slow"
            );
        } else {
            warn!(
                guild_id,
                elapsed_ms, "DAVE binary event processing was slow"
            );
        }
    }
    send_dave_outgoing(out_tx, outgoing);
}

/// Serializes all DAVE JSON and binary events on one blocking worker thread so
/// MLS handshakes never run on a runtime thread or race each other out of order.
struct DaveDispatcher {
    tx: Option<std_mpsc::Sender<DaveEvent>>,
    dave: Arc<Mutex<DaveManager>>,
    out_tx: mpsc::UnboundedSender<WsMessage>,
    guild_id: String,
}

impl DaveDispatcher {
    fn spawn(
        dave: &Arc<Mutex<DaveManager>>,
        out_tx: &mpsc::UnboundedSender<WsMessage>,
        guild_id: &str,
    ) -> Self {
        let dave = Arc::clone(dave);
        let out_tx = out_tx.clone();
        let guild_id = guild_id.to_string();
        let (tx, rx) = std_mpsc::channel::<DaveEvent>();
        let worker_dave = Arc::clone(&dave);
        let worker_out = out_tx.clone();
        let worker_guild = guild_id.clone();
        let spawned = std::thread::Builder::new()
            .name("cantus-dave".into())
            .spawn(move || {
                while let Ok(event) = rx.recv() {
                    handle_dave_event(&worker_guild, &worker_dave, &worker_out, event);
                }
            });
        let tx = match spawned {
            Ok(_) => Some(tx),
            Err(error) => {
                warn!(
                    guild_id = %guild_id,
                    %error,
                    "failed to spawn DAVE worker; processing inline"
                );
                None
            }
        };
        Self {
            tx,
            dave,
            out_tx,
            guild_id,
        }
    }

    fn dispatch(&self, event: DaveEvent) {
        if let Some(tx) = &self.tx {
            match tx.send(event) {
                Ok(()) => return,
                Err(std_mpsc::SendError(event)) => {
                    handle_dave_event(&self.guild_id, &self.dave, &self.out_tx, event);
                    return;
                }
            }
        }
        handle_dave_event(&self.guild_id, &self.dave, &self.out_tx, event);
    }
}

type VoiceWsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Builds the voice WebSocket URL from a Discord `VOICE_SERVER_UPDATE` endpoint.
///
/// Discord may include a path component such as `seas.discord.media:443/<channel_id>`; the path
/// must be preserved and `?v=8` appended directly, while pathless endpoints keep the `/` path.
fn voice_ws_url(endpoint: &str) -> String {
    let endpoint = endpoint.trim();
    let endpoint = endpoint
        .strip_prefix("wss://")
        .or_else(|| endpoint.strip_prefix("ws://"))
        .unwrap_or(endpoint);
    let (base, query) = endpoint.split_once('?').unwrap_or((endpoint, ""));
    let base = base.trim_end_matches('/');
    let base = if base.contains('/') {
        base.to_string()
    } else {
        format!("{base}/")
    };
    let mut query_parts: Vec<&str> = query
        .split('&')
        .filter(|part| !part.is_empty() && !part.starts_with("v="))
        .collect();
    query_parts.push("v=8");
    format!("wss://{base}?{}", query_parts.join("&"))
}

async fn connect_voice_websocket(
    guild_id: &str,
    voice_state: &VoiceState,
) -> Result<VoiceWsStream, WsError> {
    let url = voice_ws_url(&voice_state.endpoint);
    debug!(guild_id = %guild_id, url = %url, "connecting to Discord voice websocket");
    let (ws_stream, _) = connect_async(&url).await?;
    Ok(ws_stream)
}

fn identify_or_resume_payload(
    guild_id: &str,
    user_id: &str,
    voice_state: &VoiceState,
    resume: bool,
    seq_ack: i64,
) -> Value {
    if resume {
        json!({
            "op": 7,
            "d": ResumeData {
                server_id: guild_id,
                session_id: &voice_state.session_id,
                token: &voice_state.token,
                seq_ack,
            }
        })
    } else {
        json!({
            "op": 0,
            "d": IdentifyData {
                server_id: guild_id,
                user_id,
                session_id: &voice_state.session_id,
                token: &voice_state.token,
                max_dave_protocol_version: DaveManager::max_protocol_version(),
            }
        })
    }
}

struct VoiceSessionState {
    heartbeat_interval_ms: Option<u64>,
    last_heartbeat_sent: Option<Instant>,
    last_seq: i64,
    negotiated_mode: Option<EncryptionMode>,
    ready_ssrc: u32,
    udp_socket: Option<Arc<UdpSocket>>,
    sender_handle: Option<PacerTask>,
    hb_timer: tokio::time::Interval,
    resumable: bool,
    reconnect_attempts: u32,
}

#[derive(Debug)]
enum ConnectionEnd {
    Shutdown,
    ConnectFailed(String),
    Closed {
        code: u16,
        reason: String,
        by_remote: bool,
    },
}

fn transport_closed(guild_id: &str, error: &WsError) -> ConnectionEnd {
    if is_transient_ws_error(error) {
        debug!(guild_id = %guild_id, code = 1006, error = %error, "voice websocket reset");
    } else {
        warn!(guild_id = %guild_id, code = 1006, error = %error, "voice websocket error");
    }
    ConnectionEnd::Closed {
        code: 1006,
        reason: error.to_string(),
        by_remote: false,
    }
}

fn send_speaking(ctx: &VoiceSessionCtx<'_>, ssrc: u32) {
    if ctx.speaking_active.load(Ordering::Relaxed) && ssrc != 0 {
        let msg = json!({
            "op": 5,
            "d": { "speaking": 1, "delay": 0, "ssrc": ssrc }
        });
        let _ = ctx.out_tx.send(WsMessage::Text(msg.to_string().into()));
    }
}

async fn handle_text_payload(
    ctx: &VoiceSessionCtx<'_>,
    ping_ms: &AtomicI64,
    st: &mut VoiceSessionState,
    txt: &str,
) -> Option<ConnectionEnd> {
    let Ok(payload) = serde_json::from_str::<GatewayPayload>(txt) else {
        return None;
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
            let Ok(ready) = serde_json::from_value::<ReadyData>(payload.d.clone()) else {
                warn!(guild_id = %ctx.guild_id, payload = %payload.d, "failed to parse voice OP 2 Ready");
                return Some(ConnectionEnd::Closed {
                    code: 4000,
                    reason: "failed to parse voice OP 2 Ready".into(),
                    by_remote: false,
                });
            };
            match handle_ready_op(ctx.guild_id, ready, ctx.out_tx).await {
                Ok((ssrc, mode, sock)) => {
                    st.ready_ssrc = ssrc;
                    st.negotiated_mode = Some(mode);
                    st.udp_socket = Some(sock);
                    st.resumable = true;
                }
                Err(error) => {
                    warn!(guild_id = %ctx.guild_id, %error, "voice UDP setup failed");
                    return Some(ConnectionEnd::Closed {
                        code: 4000,
                        reason: error,
                        by_remote: false,
                    });
                }
            }
        }
        4 => {
            let sd = match serde_json::from_value::<SessionDescriptionData>(payload.d.clone()) {
                Ok(s) => s,
                Err(e) => {
                    warn!(guild_id = %ctx.guild_id, error = %e, payload = %payload.d, "failed to parse OP 4 SessionDescription");
                    return None;
                }
            };
            if !handle_session_description_op(
                ctx,
                &sd,
                st.negotiated_mode,
                st.udp_socket.as_ref(),
                st.ready_ssrc,
                &mut st.sender_handle,
            ) {
                return Some(ConnectionEnd::Closed {
                    code: 4000,
                    reason: "invalid voice session description".into(),
                    by_remote: false,
                });
            }
            st.reconnect_attempts = 0;
        }
        6 => {
            if let Some(sent) = st.last_heartbeat_sent.take() {
                ping_ms.store(
                    i64::try_from(sent.elapsed().as_millis()).unwrap_or(i64::MAX),
                    Ordering::Relaxed,
                );
            }
        }
        9 => {
            st.reconnect_attempts = 0;
            info!(guild_id = %ctx.guild_id, seq = st.last_seq, "voice websocket resumed");
            if !*ctx.shutdown_rx.borrow() && !ctx.connected.swap(true, Ordering::Relaxed) {
                let _ = ctx.events_tx.send(VoiceEvent::Ready {
                    session_id: ctx.session_id.to_string(),
                    guild_id: ctx.guild_id.to_string(),
                });
            }
            send_speaking(ctx, st.ready_ssrc);
        }
        12 => send_speaking(ctx, st.ready_ssrc),
        11 | 13 | 21 | 22 | 24 => {
            ctx.dave_dispatch.dispatch(DaveEvent::Json {
                op: payload.op,
                d: payload.d,
            });
        }
        _ => {
            debug!(guild_id = %ctx.guild_id, op = payload.op, "received voice gateway op");
        }
    }
    None
}

async fn handle_ws_msg(
    ctx: &VoiceSessionCtx<'_>,
    ping_ms: &AtomicI64,
    st: &mut VoiceSessionState,
    msg: Result<WsMessage, tokio_tungstenite::tungstenite::Error>,
) -> Option<ConnectionEnd> {
    match msg {
        Ok(WsMessage::Text(txt)) => handle_text_payload(ctx, ping_ms, st, &txt).await,
        Ok(WsMessage::Binary(bin)) => {
            if bin.len() >= 2 {
                st.last_seq = i64::from(u16::from_be_bytes([bin[0], bin[1]]));
            }
            if bin.len() >= 3 {
                trace!(guild_id = %ctx.guild_id, op = bin[2], len = bin.len(), "voice binary DAVE frame");
            }
            ctx.dave_dispatch.dispatch(DaveEvent::Binary(bin));
            None
        }
        Ok(WsMessage::Close(frame)) => {
            let (code, reason) = frame.map_or((1000, String::new()), |f| {
                (f.code.into(), f.reason.to_string())
            });
            if is_normal_close_code(code) {
                info!(guild_id = %ctx.guild_id, code, reason = %reason, "voice websocket closed by remote");
            } else {
                warn!(guild_id = %ctx.guild_id, code, reason = %reason, "voice websocket closed by remote");
            }
            Some(ConnectionEnd::Closed {
                code,
                reason,
                by_remote: true,
            })
        }
        Err(e) => Some(transport_closed(ctx.guild_id, &e)),
        _ => None,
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
    active: Arc<AtomicBool>,
    ping_ms: Arc<AtomicI64>,
    shutdown_rx: watch::Receiver<bool>,
}

struct VoiceRuntime {
    dave: Arc<Mutex<DaveManager>>,
    dave_dispatch: DaveDispatcher,
    speaking_active: Arc<AtomicBool>,
    out_tx: mpsc::UnboundedSender<WsMessage>,
    out_rx: mpsc::UnboundedReceiver<WsMessage>,
}

struct VoiceSessionGuard {
    connected: Arc<AtomicBool>,
    active: Arc<AtomicBool>,
    ping_ms: Arc<AtomicI64>,
}

impl VoiceSessionGuard {
    fn new(config: &VoiceSessionConfig) -> Self {
        Self {
            connected: Arc::clone(&config.connected),
            active: Arc::clone(&config.active),
            ping_ms: Arc::clone(&config.ping_ms),
        }
    }
}

impl Drop for VoiceSessionGuard {
    fn drop(&mut self) {
        self.connected.store(false, Ordering::Relaxed);
        self.active.store(false, Ordering::Relaxed);
        self.ping_ms.store(-1, Ordering::Relaxed);
    }
}

async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown_rx.borrow() {
            return;
        }
        if shutdown_rx.changed().await.is_err() {
            return;
        }
    }
}

async fn connect_voice_stream(
    config: &VoiceSessionConfig,
    st: &mut VoiceSessionState,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<VoiceWsStream, ConnectionEnd> {
    let resume = st.resumable;
    if !resume {
        st.last_seq = -1;
    }
    if *shutdown_rx.borrow() {
        return Err(ConnectionEnd::Shutdown);
    }
    let mut ws_stream = match tokio::select! {
        result = connect_voice_websocket(&config.guild_id, &config.voice_state) => result,
        () = wait_for_shutdown(&mut *shutdown_rx) => return Err(ConnectionEnd::Shutdown),
    } {
        Ok(stream) => stream,
        Err(error) => {
            if *shutdown_rx.borrow() {
                return Err(ConnectionEnd::Shutdown);
            }
            error!(guild_id = %config.guild_id, error = %error, "failed to connect voice websocket");
            return Err(ConnectionEnd::ConnectFailed(error.to_string()));
        }
    };
    let payload = identify_or_resume_payload(
        &config.guild_id,
        &config.user_id,
        &config.voice_state,
        resume,
        st.last_seq,
    );
    let sent = tokio::select! {
        result = ws_stream.send(WsMessage::Text(payload.to_string().into())) => result,
        () = wait_for_shutdown(&mut *shutdown_rx) => return Err(ConnectionEnd::Shutdown),
    };
    if let Err(error) = sent {
        return Err(transport_closed(&config.guild_id, &error));
    }
    if resume {
        info!(guild_id = %config.guild_id, seq_ack = st.last_seq, "resuming voice websocket");
    }
    Ok(ws_stream)
}

async fn run_voice_connection(
    config: &VoiceSessionConfig,
    runtime: &mut VoiceRuntime,
    st: &mut VoiceSessionState,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> ConnectionEnd {
    st.heartbeat_interval_ms = None;
    st.last_heartbeat_sent = None;
    st.hb_timer = tokio::time::interval(Duration::from_secs(30));
    st.hb_timer
        .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let ws_stream = match connect_voice_stream(config, st, shutdown_rx).await {
        Ok(stream) => stream,
        Err(end) => return end,
    };
    let (mut ws_tx, mut ws_rx) = ws_stream.split();
    while runtime.out_rx.try_recv().is_ok() {}

    loop {
        tokio::select! {
            () = wait_for_shutdown(&mut *shutdown_rx) => {
                let _ = ws_tx.send(WsMessage::Close(None)).await;
                return ConnectionEnd::Shutdown;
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
                if let Err(error) = ws_tx.send(WsMessage::Text(hb.to_string().into())).await {
                    return transport_closed(&config.guild_id, &error);
                }
            }
            msg = runtime.out_rx.recv() => {
                if let Some(msg) = msg
                    && let Err(error) = ws_tx.send(msg).await
                {
                    return transport_closed(&config.guild_id, &error);
                }
            }
            msg = ws_rx.next() => {
                let Some(msg) = msg else {
                    debug!(guild_id = %config.guild_id, "voice websocket stream ended");
                    return ConnectionEnd::Closed {
                        code: 1006,
                        reason: "voice websocket closed".into(),
                        by_remote: false,
                    };
                };
                let ctx = VoiceSessionCtx {
                    session_id: &config.session_id,
                    guild_id: &config.guild_id,
                    player: &config.player,
                    dave: &runtime.dave,
                    dave_dispatch: &runtime.dave_dispatch,
                    connected: &config.connected,
                    speaking_active: &runtime.speaking_active,
                    out_tx: &runtime.out_tx,
                    events_tx: &config.events_tx,
                    shutdown_rx,
                };
                if let Some(end) = handle_ws_msg(&ctx, &config.ping_ms, st, msg).await {
                    return end;
                }
            }
        }
    }
}

async fn wait_before_reconnect(
    guild_id: &str,
    shutdown_rx: &mut watch::Receiver<bool>,
    attempt: u32,
) -> bool {
    let delay = reconnect_delay(attempt);
    debug!(
        guild_id = %guild_id,
        attempt,
        max_attempts = MAX_RECONNECT_ATTEMPTS,
        delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
        "waiting to reconnect voice websocket"
    );
    tokio::select! {
        () = tokio::time::sleep(delay) => !*shutdown_rx.borrow(),
        () = wait_for_shutdown(&mut *shutdown_rx) => false,
    }
}

const fn should_reconnect_after_close(st: &VoiceSessionState, code: u16) -> bool {
    st.resumable && is_resumable_close_code(code)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloseAction {
    Reconnect,
    EmitClosed,
}

const fn close_action(st: &VoiceSessionState, code: u16) -> CloseAction {
    if should_reconnect_after_close(st, code) && st.reconnect_attempts < MAX_RECONNECT_ATTEMPTS {
        CloseAction::Reconnect
    } else {
        CloseAction::EmitClosed
    }
}

fn emit_websocket_closed(config: &VoiceSessionConfig, code: u16, reason: String, by_remote: bool) {
    let _ = config.events_tx.send(VoiceEvent::WebSocketClosed {
        session_id: config.session_id.clone(),
        guild_id: config.guild_id.clone(),
        code,
        reason,
        by_remote,
    });
}

async fn run_voice_session(config: VoiceSessionConfig) {
    let _guard = VoiceSessionGuard::new(&config);
    let mut shutdown_rx = config.shutdown_rx.clone();

    let uid_num = config.user_id.parse::<u64>().unwrap_or(0);
    let cid_num = config
        .voice_state
        .channel_id
        .as_deref()
        .and_then(|c| c.parse::<u64>().ok())
        .unwrap_or_else(|| config.guild_id.parse::<u64>().unwrap_or(0));
    let guild_num = config.guild_id.parse::<u64>().unwrap_or(0);
    let dave = Arc::new(Mutex::new(
        DaveManager::new(uid_num, cid_num).with_guild_id(guild_num),
    ));

    let (out_tx, out_rx) = mpsc::unbounded_channel::<WsMessage>();
    let dave_dispatch = DaveDispatcher::spawn(&dave, &out_tx, &config.guild_id);
    let mut runtime = VoiceRuntime {
        dave,
        dave_dispatch,
        speaking_active: Arc::new(AtomicBool::new(false)),
        out_tx,
        out_rx,
    };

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
        resumable: false,
        reconnect_attempts: 0,
    };

    loop {
        if st.reconnect_attempts > 0
            && !wait_before_reconnect(&config.guild_id, &mut shutdown_rx, st.reconnect_attempts)
                .await
        {
            break;
        }

        match run_voice_connection(&config, &mut runtime, &mut st, &mut shutdown_rx).await {
            ConnectionEnd::Shutdown => break,
            ConnectionEnd::ConnectFailed(reason) => {
                if *shutdown_rx.borrow() {
                    break;
                }
                emit_websocket_closed(&config, 4000, reason, false);
                break;
            }
            ConnectionEnd::Closed {
                code,
                reason,
                by_remote,
            } => {
                config.connected.store(false, Ordering::Relaxed);
                config.ping_ms.store(-1, Ordering::Relaxed);
                if *shutdown_rx.borrow() {
                    break;
                }
                match close_action(&st, code) {
                    CloseAction::Reconnect => {
                        st.reconnect_attempts = st.reconnect_attempts.saturating_add(1);
                        debug!(
                            guild_id = %config.guild_id,
                            code,
                            attempt = st.reconnect_attempts,
                            "reconnecting voice websocket after close"
                        );
                    }
                    CloseAction::EmitClosed => {
                        if should_reconnect_after_close(&st, code) {
                            warn!(
                                guild_id = %config.guild_id,
                                code,
                                attempts = st.reconnect_attempts,
                                "voice websocket reconnect attempts exhausted"
                            );
                        }
                        emit_websocket_closed(&config, code, reason, by_remote);
                        break;
                    }
                }
            }
        }
    }

    if let Some(h) = st.sender_handle.take() {
        h.abort();
    }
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

#[cfg(test)]
mod tests {
    use super::{
        is_normal_close_code, is_resumable_close_code, is_transient_ws_error, reconnect_delay,
        udp_endpoints, voice_ws_url,
    };
    use std::io::{Error, ErrorKind};
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Error as WsError;
    use tokio_tungstenite::tungstenite::error::ProtocolError;

    fn test_session_state(resumable: bool, reconnect_attempts: u32) -> super::VoiceSessionState {
        super::VoiceSessionState {
            heartbeat_interval_ms: None,
            last_heartbeat_sent: None,
            last_seq: -1,
            negotiated_mode: None,
            ready_ssrc: 0,
            udp_socket: None,
            sender_handle: None,
            hb_timer: tokio::time::interval(Duration::from_secs(30)),
            resumable,
            reconnect_attempts,
        }
    }

    fn test_voice_state() -> cantus_protocol::VoiceState {
        cantus_protocol::VoiceState {
            token: "token".into(),
            endpoint: "voice.example.com".into(),
            session_id: "voice-session".into(),
            channel_id: Some("42".into()),
        }
    }

    #[test]
    fn voice_ws_url_preserves_endpoint_path() {
        assert_eq!(
            voice_ws_url("seas.discord.media:443/1281127763079725142"),
            "wss://seas.discord.media:443/1281127763079725142?v=8"
        );
        assert_eq!(
            voice_ws_url("wss://seas.discord.media:443/1281127763079725142/"),
            "wss://seas.discord.media:443/1281127763079725142?v=8"
        );
    }

    #[test]
    fn voice_ws_url_keeps_root_for_pathless_endpoints() {
        assert_eq!(
            voice_ws_url("seas.discord.media:443"),
            "wss://seas.discord.media:443/?v=8"
        );
        assert_eq!(
            voice_ws_url("seas.discord.media"),
            "wss://seas.discord.media/?v=8"
        );
        assert_eq!(
            voice_ws_url("ws://seas.discord.media:443/"),
            "wss://seas.discord.media:443/?v=8"
        );
    }

    #[test]
    fn voice_ws_url_replaces_existing_version_query() {
        assert_eq!(
            voice_ws_url("seas.discord.media:443/123?v=4&foo=bar"),
            "wss://seas.discord.media:443/123?foo=bar&v=8"
        );
    }

    #[test]
    fn udp_endpoints_ipv4() {
        let (remote, bind) = udp_endpoints("203.0.113.7", 50000).unwrap();
        assert_eq!(remote, SocketAddr::from(([203, 0, 113, 7], 50000)));
        assert_eq!(bind, SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)));
    }

    #[test]
    fn udp_endpoints_ipv6() {
        let (remote, bind) = udp_endpoints("2001:db8::5", 50000).unwrap();
        assert_eq!(
            remote,
            SocketAddr::new(IpAddr::V6("2001:db8::5".parse().unwrap()), 50000)
        );
        assert_eq!(bind, SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0));
    }

    #[test]
    fn normal_voice_close_codes_are_expected() {
        assert!(is_normal_close_code(1000));
        assert!(is_normal_close_code(4006));
        assert!(is_normal_close_code(4014));
        assert!(is_normal_close_code(4022));
        assert!(!is_normal_close_code(1006));
        assert!(!is_normal_close_code(4004));
    }

    #[test]
    fn classifies_transient_websocket_errors() {
        assert!(is_transient_ws_error(&WsError::Protocol(
            ProtocolError::ResetWithoutClosingHandshake
        )));
        assert!(is_transient_ws_error(&WsError::Io(Error::new(
            ErrorKind::ConnectionReset,
            "reset"
        ))));
        assert!(!is_transient_ws_error(&WsError::Protocol(
            ProtocolError::InvalidOpcode(1)
        )));
    }

    #[test]
    fn classifies_resumable_close_codes() {
        for code in [1006, 4015] {
            assert!(is_resumable_close_code(code), "{code}");
        }
        for code in [
            1000, 1001, 4000, 4001, 4002, 4003, 4004, 4005, 4006, 4009, 4012, 4016, 4020, 4021,
            4022,
        ] {
            assert!(!is_resumable_close_code(code), "{code}");
        }
    }

    #[test]
    fn reconnect_delay_backs_off_and_clamps() {
        assert_eq!(reconnect_delay(1), Duration::from_millis(500));
        assert_eq!(reconnect_delay(2), Duration::from_secs(1));
        assert_eq!(reconnect_delay(3), Duration::from_secs(2));
        assert_eq!(reconnect_delay(4), Duration::from_secs(2));
    }

    #[test]
    fn resume_payload_carries_last_sequence() {
        let voice = cantus_protocol::VoiceState {
            token: "token".into(),
            endpoint: "voice.example.com".into(),
            session_id: "session".into(),
            channel_id: Some("42".into()),
        };
        let payload = super::identify_or_resume_payload("7", "9", &voice, true, 123);
        assert_eq!(payload["op"], 7);
        assert_eq!(payload["d"]["server_id"], "7");
        assert_eq!(payload["d"]["session_id"], "session");
        assert_eq!(payload["d"]["token"], "token");
        assert_eq!(payload["d"]["seq_ack"], 123);

        let identify = super::identify_or_resume_payload("7", "9", &voice, false, 123);
        assert_eq!(identify["op"], 0);
        assert_eq!(identify["d"]["user_id"], "9");
        assert!(identify["d"].get("seq_ack").is_none());
    }

    #[test]
    fn udp_endpoints_rejects_hostname() {
        assert!(udp_endpoints("voice.example.com", 50000).is_err());
    }

    #[tokio::test]
    async fn close_policy_reconnects_only_resumable_transient_codes() {
        use super::{
            CloseAction, MAX_RECONNECT_ATTEMPTS, close_action, should_reconnect_after_close,
        };

        let resumable = test_session_state(true, 0);
        for code in [1006, 4015] {
            assert!(should_reconnect_after_close(&resumable, code), "{code}");
            assert_eq!(
                close_action(&resumable, code),
                CloseAction::Reconnect,
                "{code}"
            );
        }
        for code in [1000, 1001, 4004, 4006, 4014, 4022] {
            assert!(!should_reconnect_after_close(&resumable, code), "{code}");
            assert_eq!(
                close_action(&resumable, code),
                CloseAction::EmitClosed,
                "{code}"
            );
        }

        let not_resumable = test_session_state(false, 0);
        for code in [1006, 4015] {
            assert_eq!(
                close_action(&not_resumable, code),
                CloseAction::EmitClosed,
                "{code}"
            );
        }

        let last_attempt = test_session_state(true, MAX_RECONNECT_ATTEMPTS - 1);
        assert_eq!(close_action(&last_attempt, 4015), CloseAction::Reconnect);
        let exhausted = test_session_state(true, MAX_RECONNECT_ATTEMPTS);
        for code in [1006, 4015] {
            assert_eq!(
                close_action(&exhausted, code),
                CloseAction::EmitClosed,
                "{code}"
            );
        }
    }

    #[tokio::test]
    async fn close_frames_report_remote_code_and_emit_closed_event() {
        use super::{ConnectionEnd, DaveDispatcher, VoiceEvent, VoiceSessionCtx, handle_ws_msg};
        use cantus_audio::{AudioPlayer, SharedAudioPlayer};
        use parking_lot::Mutex;
        use std::collections::HashMap;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicI64};
        use tokio::sync::{mpsc, watch};
        use tokio_tungstenite::tungstenite::Message as WsMessage;
        use tokio_tungstenite::tungstenite::protocol::CloseFrame;
        use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

        let (player_events_tx, _player_events_rx) = mpsc::unbounded_channel();
        let player: SharedAudioPlayer = Arc::new(Mutex::new(
            AudioPlayer::new(
                "session".into(),
                "guild".into(),
                Arc::new(HashMap::new()),
                player_events_tx,
                0,
                0,
            )
            .unwrap(),
        ));
        let dave = Arc::new(Mutex::new(super::DaveManager::new(1, 42)));
        let (out_tx, _out_rx) = mpsc::unbounded_channel();
        let dave_dispatch = DaveDispatcher {
            tx: None,
            dave: Arc::clone(&dave),
            out_tx: out_tx.clone(),
            guild_id: "guild".into(),
        };
        let connected = AtomicBool::new(false);
        let speaking_active = Arc::new(AtomicBool::new(false));
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let ctx = VoiceSessionCtx {
            session_id: "session",
            guild_id: "guild",
            player: &player,
            dave: &dave,
            dave_dispatch: &dave_dispatch,
            connected: &connected,
            speaking_active: &speaking_active,
            out_tx: &out_tx,
            events_tx: &events_tx,
            shutdown_rx: &shutdown_rx,
        };
        let ping_ms = AtomicI64::new(-1);
        let mut st = test_session_state(true, 0);

        for code in [4022u16, 4006, 4014, 4015] {
            let msg = WsMessage::Close(Some(CloseFrame {
                code: CloseCode::from(code),
                reason: "Call terminated.".into(),
            }));
            let end = handle_ws_msg(&ctx, &ping_ms, &mut st, Ok(msg)).await;
            match end {
                Some(ConnectionEnd::Closed {
                    code: got,
                    reason,
                    by_remote,
                }) => {
                    assert_eq!(got, code);
                    assert_eq!(reason, "Call terminated.");
                    assert!(by_remote);
                }
                other => panic!("expected remote close for {code}, got {other:?}"),
            }
        }

        let config = super::VoiceSessionConfig {
            session_id: "session".into(),
            guild_id: "guild".into(),
            user_id: "1".into(),
            voice_state: test_voice_state(),
            player,
            events_tx,
            connected: Arc::new(AtomicBool::new(false)),
            active: Arc::new(AtomicBool::new(false)),
            ping_ms: Arc::new(AtomicI64::new(-1)),
            shutdown_rx,
        };
        super::emit_websocket_closed(&config, 4022, "Call terminated.".into(), true);
        match events_rx.try_recv().unwrap() {
            VoiceEvent::WebSocketClosed {
                session_id,
                guild_id,
                code,
                reason,
                by_remote,
            } => {
                assert_eq!(session_id, "session");
                assert_eq!(guild_id, "guild");
                assert_eq!(code, 4022);
                assert_eq!(reason, "Call terminated.");
                assert!(by_remote);
            }
            other @ VoiceEvent::Ready { .. } => {
                panic!("expected WebSocketClosed, got {other:?}")
            }
        }
    }

    #[tokio::test]
    async fn superseded_connection_does_not_emit_closed_event() {
        use super::VoiceConnection;
        use cantus_audio::{AudioPlayer, SharedAudioPlayer};
        use cantus_protocol::VoiceState;
        use parking_lot::Mutex;
        use std::collections::HashMap;
        use std::sync::Arc;
        use tokio::net::TcpListener;
        use tokio::sync::{mpsc, oneshot};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (accepted_tx, accepted_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let _ = accepted_tx.send(());
            let _ = release_rx.await;
            drop(socket);
        });

        let (player_events_tx, _player_events_rx) = mpsc::unbounded_channel();
        let player: SharedAudioPlayer = Arc::new(Mutex::new(
            AudioPlayer::new(
                "session".into(),
                "guild".into(),
                Arc::new(HashMap::new()),
                player_events_tx,
                0,
                0,
            )
            .unwrap(),
        ));
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let connection = VoiceConnection::connect(
            "session".into(),
            "guild".into(),
            "1".into(),
            VoiceState {
                token: "token".into(),
                endpoint: addr.to_string(),
                session_id: "voice-session".into(),
                channel_id: Some("42".into()),
            },
            player,
            events_tx,
        );
        tokio::time::timeout(Duration::from_secs(2), accepted_rx)
            .await
            .expect("voice websocket connect did not start")
            .unwrap();

        connection.disconnect();
        let event = tokio::time::timeout(Duration::from_millis(300), events_rx.recv()).await;
        let _ = release_tx.send(());
        assert!(
            matches!(event, Ok(None)),
            "connection task did not stop cleanly: {event:?}"
        );
    }
}
