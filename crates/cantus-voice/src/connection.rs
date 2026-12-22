use crate::crypto::{
    EncryptionMode, VoiceCipher, build_ip_discovery_packet, parse_ip_discovery_response,
};
use crate::dave::{DaveManager, DaveOutgoing};
use crate::gateway::{
    GatewayPayload, HelloData, IdentifyData, ReadyData, SessionDescriptionData, VoiceEvent,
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

const fn is_normal_close_code(code: u16) -> bool {
    matches!(code, 1000 | 4006 | 4014 | 4022)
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
    if !ctx.connected.swap(true, Ordering::Relaxed) {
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

async fn connect_and_identify(
    session_id: &str,
    guild_id: &str,
    user_id: &str,
    voice_state: &VoiceState,
    events_tx: &mpsc::UnboundedSender<VoiceEvent>,
) -> Option<VoiceWsStream> {
    let url = voice_ws_url(&voice_state.endpoint);
    debug!(guild_id = %guild_id, url = %url, "connecting to Discord voice websocket");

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
    sender_handle: Option<PacerTask>,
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
            let Ok(ready) = serde_json::from_value::<ReadyData>(payload.d.clone()) else {
                warn!(guild_id = %ctx.guild_id, payload = %payload.d, "failed to parse voice OP 2 Ready");
                return false;
            };
            match handle_ready_op(ctx.guild_id, ready, ctx.out_tx).await {
                Ok((ssrc, mode, sock)) => {
                    st.ready_ssrc = ssrc;
                    st.negotiated_mode = Some(mode);
                    st.udp_socket = Some(sock);
                }
                Err(error) => {
                    warn!(guild_id = %ctx.guild_id, %error, "voice UDP setup failed");
                    return false;
                }
            }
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
            ctx.dave_dispatch.dispatch(DaveEvent::Json {
                op: payload.op,
                d: payload.d,
            });
        }
        _ => {
            debug!(guild_id = %ctx.guild_id, op = payload.op, "received voice gateway op");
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
                trace!(guild_id = %ctx.guild_id, op = bin[2], len = bin.len(), "voice binary DAVE frame");
            }
            ctx.dave_dispatch.dispatch(DaveEvent::Binary(bin));
            true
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
            if is_transient_ws_error(&e) {
                debug!(guild_id = %ctx.guild_id, code = 1006, error = %e, "voice websocket reset");
            } else {
                warn!(guild_id = %ctx.guild_id, code = 1006, error = %e, "voice websocket error");
            }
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

async fn run_ws_writer(
    mut ws_tx: futures_util::stream::SplitSink<VoiceWsStream, WsMessage>,
    mut out_rx: mpsc::UnboundedReceiver<WsMessage>,
) {
    while let Some(msg) = out_rx.recv().await {
        if ws_tx.send(msg).await.is_err() {
            break;
        }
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

async fn run_voice_session(config: VoiceSessionConfig) {
    let _guard = VoiceSessionGuard::new(&config);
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
    let (ws_tx, mut ws_rx) = ws_stream.split();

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
    let speaking_active = Arc::new(AtomicBool::new(false));

    let (out_tx, out_rx) = mpsc::unbounded_channel::<WsMessage>();
    let writer_task = tokio::spawn(run_ws_writer(ws_tx, out_rx));
    let dave_dispatch = DaveDispatcher::spawn(&dave, &out_tx, &config.guild_id);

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
                    dave_dispatch: &dave_dispatch,
                    connected: &config.connected,
                    speaking_active: &speaking_active,
                    out_tx: &out_tx,
                    events_tx: &config.events_tx,
                    shutdown_rx: &shutdown_rx,
                };
                if !handle_ws_msg(&ctx, &config.events_tx, &config.ping_ms, &mut st, msg).await {
                    break;
                }
            }
        }
    }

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

#[cfg(test)]
mod tests {
    use super::{is_normal_close_code, is_transient_ws_error, udp_endpoints, voice_ws_url};
    use std::io::{Error, ErrorKind};
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
    use tokio_tungstenite::tungstenite::Error as WsError;
    use tokio_tungstenite::tungstenite::error::ProtocolError;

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
    fn udp_endpoints_rejects_hostname() {
        assert!(udp_endpoints("voice.example.com", 50000).is_err());
    }
}
