use cantus::{config, routes, state};

use cantus_audio::PlayerEvent;
use cantus_plugin_host::PluginHost;
use cantus_protocol::{EmittedEvent, Message};
use cantus_sources::{
    BandcampAudioSourceManager, HttpAudioSourceManager, LocalAudioSourceManager, RoutePlanner,
    SoundCloudAudioSourceManager, SourceManagerRegistry,
};
use cantus_voice::VoiceEvent;
use parking_lot::Mutex;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::info;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

fn build_sources(cfg: &config::AppConfig, http_client: &reqwest::Client) -> SourceManagerRegistry {
    let mut sources = SourceManagerRegistry::new();
    let enabled = |name: &str, default: bool| {
        cfg.lavalink
            .server
            .sources
            .get(name)
            .copied()
            .unwrap_or(default)
    };
    if enabled("soundcloud", true) {
        sources.register(Arc::new(SoundCloudAudioSourceManager::new(
            http_client.clone(),
        )));
    }
    if enabled("bandcamp", true) {
        sources.register(Arc::new(BandcampAudioSourceManager::new(
            http_client.clone(),
        )));
    }
    if enabled("local", false) {
        sources.register(Arc::new(LocalAudioSourceManager));
    }
    sources
}

fn collect_expired_sessions(
    state: &Arc<state::AppState>,
) -> Vec<(String, Arc<Mutex<state::ClientSession>>)> {
    let mut to_remove = Vec::new();
    let sessions = state.sessions.read();
    for (id, sess) in sessions.iter() {
        let g = sess.lock();
        if g.ws_tx.is_some() {
            continue;
        }
        let timeout = if g.resuming { g.timeout_secs } else { 0 };
        let expired = g
            .disconnected_at
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(timeout));
        drop(g);
        if expired {
            to_remove.push((id.clone(), Arc::clone(sess)));
        }
    }
    drop(sessions);
    to_remove
}

fn take_expired_session(
    state: &Arc<state::AppState>,
    id: &str,
    sess: &Arc<Mutex<state::ClientSession>>,
) -> Option<HashMap<String, state::GuildPlayer>> {
    let players = {
        let mut sessions = state.sessions.write();
        let cur = sessions.get(id)?;
        if !Arc::ptr_eq(cur, sess) {
            return None;
        }
        let mut g = cur.lock();
        if g.ws_tx.is_some() {
            return None;
        }
        let timeout = if g.resuming { g.timeout_secs } else { 0 };
        let expired = g
            .disconnected_at
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(timeout));
        if !expired {
            return None;
        }
        let players = std::mem::take(&mut g.players);
        drop(g);
        sessions.remove(id);
        players
    };
    Some(players)
}

fn spawn_session_cleanup(state: Arc<state::AppState>) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        loop {
            tick.tick().await;
            for (id, sess) in collect_expired_sessions(&state) {
                let Some(players) = take_expired_session(&state, &id, &sess) else {
                    continue;
                };
                for (_, gp) in players {
                    gp.audio.lock().stop();
                    if let Some(vc) = gp.voice_conn {
                        vc.disconnect();
                    }
                }
            }
        }
    });
}

fn spawn_background_tasks(
    state: Arc<state::AppState>,
    player_interval_secs: u64,
    mut player_events_rx: mpsc::UnboundedReceiver<PlayerEvent>,
    mut voice_events_rx: mpsc::UnboundedReceiver<VoiceEvent>,
) {
    spawn_session_cleanup(Arc::clone(&state));

    let ev_state = Arc::clone(&state);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(ev) = player_events_rx.recv() => {
                    let (session_id, emitted) = match ev {
                        PlayerEvent::TrackStart { session_id, guild_id, track } => (session_id, EmittedEvent::TrackStart { guild_id, track }),
                        PlayerEvent::TrackEnd { session_id, guild_id, track, reason } => (session_id, EmittedEvent::TrackEnd { guild_id, track, reason }),
                        PlayerEvent::TrackException { session_id, guild_id, track, exception } => (session_id, EmittedEvent::TrackException { guild_id, track, exception }),
                        PlayerEvent::TrackStuck { session_id, guild_id, track, threshold_ms } => (session_id, EmittedEvent::TrackStuck { guild_id, track, threshold_ms }),
                    };
                    ev_state.send_player_event(&session_id, emitted);
                }
                Some(vev) = voice_events_rx.recv() => {
                    let VoiceEvent::WebSocketClosed { session_id, guild_id, code, reason, by_remote } = vev;
                    {
                        let sessions = ev_state.sessions.read();
                        if let Some(sess) = sessions.get(&session_id) {
                            let mut guard = sess.lock();
                            if let Some(gp) = guard.players.get_mut(&guild_id)
                                && gp.voice_conn.as_ref().is_some_and(|c| !c.is_connected())
                            {
                                gp.voice_conn = None;
                            }
                        }
                    }
                    ev_state.send_player_event(&session_id, EmittedEvent::WebSocketClosed { guild_id, code, reason, by_remote });
                }
                else => break,
            }
        }
    });

    tokio::spawn(async move {
        let mut stats_tick = tokio::time::interval(Duration::from_secs(60));
        let mut player_tick = tokio::time::interval(Duration::from_secs(player_interval_secs));
        loop {
            tokio::select! {
                _ = stats_tick.tick() => {
                    let server_stats = state.collect_stats(true);
                    let msg = Message::Stats(server_stats);
                    let sessions = state.sessions.read();
                    for sess in sessions.values() {
                        sess.lock().send_ws(msg.clone());
                    }
                }
                _ = player_tick.tick() => {
                    let now = state::now_ms();
                    let sessions = state.sessions.read();
                    for sess in sessions.values() {
                        let guard = sess.lock();
                        for gp in guard.players.values() {
                            let (connected, ping) = gp
                                .voice_conn
                                .as_ref()
                                .map_or((false, -1), |c| (c.is_connected(), c.ping_ms()));
                            let ps = gp.audio.lock().state(connected, ping, now);
                            guard.send_ws(Message::PlayerUpdate {
                                state: ps,
                                guild_id: gp.guild_id.clone(),
                            });
                        }
                    }
                }
            }
        }
    });
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(8 * 1024 * 1024)
        .build()
        .expect("failed to build Tokio runtime");
    runtime.block_on(async_main());
}

async fn async_main() {
    let _ = std::fs::create_dir_all("plugins");
    let _ = std::fs::create_dir_all("logs");

    let file_appender = tracing_appender::rolling::daily("logs", "cantus.log");
    let (file_writer, _log_guard) = tracing_appender::non_blocking(file_appender);
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "info,symphonia_format_isomp4=warn,symphonia_core=warn".into());
    tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(file_writer),
        )
        .init();

    let cfg = config::AppConfig::load_or_default(Path::new("cantus.toml"));
    if !cfg.plugins.is_empty() {
        let mut keys: Vec<&str> = cfg.plugins.keys().map(String::as_str).collect();
        keys.sort_unstable();
        info!(plugins = ?keys, "loaded plugin configs from cantus.toml");
    }
    let mut sources = build_sources(&cfg, &reqwest::Client::new());

    let plugin_host =
        PluginHost::load_directory_with_config(Path::new("plugins"), &mut sources, &cfg.plugins)
            .await
            .unwrap_or_default();
    if !plugin_host.plugin_infos.is_empty() {
        let names: Vec<&str> = plugin_host
            .plugin_infos
            .iter()
            .map(|p| p.name.as_str())
            .collect();
        info!(count = names.len(), plugins = ?names, "loaded plugins");
    }
    if cfg
        .lavalink
        .server
        .sources
        .get("http")
        .copied()
        .unwrap_or(true)
    {
        sources.register(Arc::new(
            HttpAudioSourceManager::new(reqwest::Client::new()),
        ));
    }

    let route_planner = cfg
        .route_planner_config()
        .map(|rp_cfg| Arc::new(RoutePlanner::new(rp_cfg)));

    let (player_events_tx, player_events_rx) = mpsc::unbounded_channel::<PlayerEvent>();
    let (voice_events_tx, voice_events_rx) = mpsc::unbounded_channel::<VoiceEvent>();

    let sources = Arc::new(sources);
    plugin_host.set_mirror_registry(Arc::clone(&sources));

    let state = Arc::new(state::AppState {
        config: cfg.clone(),
        sessions: RwLock::new(HashMap::new()),
        sources,
        route_planner,
        plugin_host: Arc::new(plugin_host),
        player_events_tx,
        voice_events_tx,
        started_at: Instant::now(),
    });

    spawn_background_tasks(
        Arc::clone(&state),
        cfg.lavalink.server.player_update_interval.max(1),
        player_events_rx,
        voice_events_rx,
    );

    let addr: SocketAddr = format!("{}:{}", cfg.server.address, cfg.server.port)
        .parse()
        .expect("invalid server address/port");
    let app = routes::build_router(state);
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind TCP listener");
    info!(%addr, "Cantus audio server listening");
    axum::serve(listener, app).await.expect("server error");
}
