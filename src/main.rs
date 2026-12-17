use cantus::{config, routes, state};

use cantus_audio::PlayerEvent;
use cantus_plugin_host::PluginHost;
use cantus_protocol::{EmittedEvent, Message};
use cantus_sources::{
    BandcampAudioSourceManager, HttpAudioSourceManager, LocalAudioSourceManager,
    NicoAudioSourceManager, RoutePlanner, SoundCloudAudioSourceManager, SourceManagerRegistry,
    TwitchAudioSourceManager, VimeoAudioSourceManager,
};
use cantus_voice::VoiceEvent;
use parking_lot::Mutex;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::info;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

mod watchdog;

fn source_enabled(cfg: &config::AppConfig, names: &[&str], default: bool) -> bool {
    names
        .iter()
        .find_map(|name| cfg.lavalink.server.sources.get(*name))
        .copied()
        .unwrap_or(default)
}

fn build_sources(cfg: &config::AppConfig, http_client: &reqwest::Client) -> SourceManagerRegistry {
    let mut sources = SourceManagerRegistry::new();
    let enabled = |name: &str, default: bool| source_enabled(cfg, &[name], default);
    if enabled("soundcloud", true) {
        sources.register(Arc::new(SoundCloudAudioSourceManager::new(
            http_client.clone(),
            cfg.lavalink.server.soundcloud_search_enabled,
            cfg.lavalink.server.soundcloud_filter_out_preview_tracks,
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
    if enabled("twitch", true) {
        sources.register(Arc::new(TwitchAudioSourceManager::new(http_client.clone())));
    }
    if enabled("vimeo", true) {
        sources.register(Arc::new(VimeoAudioSourceManager::new(http_client.clone())));
    }
    if source_enabled(cfg, &["niconico", "nico"], false) {
        sources.register(Arc::new(NicoAudioSourceManager::new(http_client.clone())));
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
                cantus::lyrics::clear_session(&state, &id);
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
                        PlayerEvent::TrackEnd { session_id, guild_id, track, reason } => {
                            tracing::debug!(guild_id = %guild_id, reason = ?reason, "track ended");
                            (session_id, EmittedEvent::TrackEnd { guild_id, track, reason })
                        }
                        PlayerEvent::TrackException { session_id, guild_id, track, exception } => (session_id, EmittedEvent::TrackException { guild_id, track, exception }),
                        PlayerEvent::TrackStuck { session_id, guild_id, track, threshold_ms } => (session_id, EmittedEvent::TrackStuck { guild_id, track, threshold_ms }),
                    };
                    let start = match &emitted {
                        EmittedEvent::TrackStart { guild_id, track } => {
                            Some((guild_id.clone(), track.encoded.clone()))
                        }
                        _ => None,
                    };
                    ev_state.send_player_event(&session_id, emitted);
                    if let Some((guild_id, encoded)) = start {
                        cantus::lyrics::on_track_start(&ev_state, &session_id, &guild_id, &encoded);
                    }
                }
                Some(vev) = voice_events_rx.recv() => match vev {
                    VoiceEvent::Ready { session_id, guild_id } => {
                        ev_state.send_player_update(&session_id, &guild_id);
                    }
                    VoiceEvent::WebSocketClosed { session_id, guild_id, code, reason, by_remote } => {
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
                        ev_state.send_player_update(&session_id, &guild_id);
                        ev_state.send_player_event(&session_id, EmittedEvent::WebSocketClosed { guild_id, code, reason, by_remote });
                    }
                },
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
        .thread_name_fn(|| {
            static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            format!("cantus-rt-{id}")
        })
        .enable_all()
        .thread_stack_size(8 * 1024 * 1024)
        .build()
        .expect("failed to build Tokio runtime");
    runtime.block_on(async_main());
}

fn load_config_or_exit() -> (config::AppConfig, Vec<String>) {
    match config::AppConfig::load(Path::new("cantus.toml")) {
        Ok(loaded) => loaded,
        Err(error) => {
            eprintln!("cantus: {error}");
            std::process::exit(1);
        }
    }
}

async fn async_main() {
    let _ = std::fs::create_dir_all("plugins");
    let _ = std::fs::create_dir_all("logs");

    let (cfg, config_warnings) = load_config_or_exit();

    let file_appender = tracing_appender::rolling::daily("logs", "cantus.log");
    let (file_writer, _log_guard) = tracing_appender::non_blocking(file_appender);
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| cfg.log_filter().into());
    tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(file_writer),
        )
        .init();

    for warning in &config_warnings {
        tracing::warn!("{warning}");
    }

    if cfg.lavalink.server.password == "youshallnotpass" {
        tracing::warn!(
            "server.password is still the default value; set a unique password before exposing this node"
        );
    }
    watchdog::start();
    if !cfg.plugins.is_empty() {
        let mut keys: Vec<&str> = cfg.plugins.keys().map(String::as_str).collect();
        keys.sort_unstable();
        info!(plugins = ?keys, "loaded plugin configs from cantus.toml");
    }
    let mut sources = build_sources(&cfg, &cfg.http_client());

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
        sources.register(Arc::new(HttpAudioSourceManager::new(
            cfg.http_source_client(),
        )));
    }

    let route_planner = cfg
        .route_planner_config()
        .map(|rp_cfg| Arc::new(RoutePlanner::new(rp_cfg)));
    if let Some(planner) = &route_planner {
        let strict = cfg
            .lavalink
            .server
            .ratelimit
            .as_ref()
            .is_some_and(|ratelimit| ratelimit.strict_plugin_route_planner);
        plugin_host.set_route_planner(Arc::clone(planner), strict);
    }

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
        lyrics_subscriptions: Mutex::new(HashMap::new()),
        lyrics_token: AtomicU64::new(0),
        started_at: Instant::now(),
        cpu_sample: Mutex::new(state::initial_cpu_sample()),
        metrics: state::MetricsCounters::default(),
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
    run_server(state, addr).await;
}

async fn run_server(state: Arc<state::AppState>, addr: SocketAddr) {
    let app = routes::build_router(Arc::clone(&state));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind TCP listener");
    info!(%addr, "Cantus audio server listening");

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let mut server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });
    shutdown_signal().await;
    info!("shutdown signal received; stopping players");
    stop_all(&state);
    let _ = shutdown_tx.send(());
    match tokio::time::timeout(Duration::from_secs(5), &mut server).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(err))) => tracing::error!(error = %err, "server error"),
        Ok(Err(err)) => tracing::error!(error = %err, "server task failed"),
        Err(_) => tracing::warn!("open connections did not close within 5s; stopping anyway"),
    }
    info!("Cantus audio server stopped");
}

fn stop_all(state: &Arc<state::AppState>) {
    let sessions: Vec<(String, Arc<Mutex<state::ClientSession>>)> = state
        .sessions
        .read()
        .iter()
        .map(|(id, sess)| (id.clone(), Arc::clone(sess)))
        .collect();
    for (id, sess) in sessions {
        cantus::lyrics::clear_session(state, &id);
        let players = std::mem::take(&mut sess.lock().players);
        for gp in players.into_values() {
            gp.audio.lock().stop();
            if let Some(vc) = gp.voice_conn {
                vc.disconnect();
            }
        }
    }
    state.sessions.write().clear();
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(err) => {
                tracing::warn!(error = %err, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lavalink_nico_key_is_accepted() {
        let cfg: config::AppConfig =
            toml::from_str("[cantus.server.sources]\nnico = false\n").unwrap();
        assert!(!source_enabled(&cfg, &["niconico", "nico"], true));
    }

    #[test]
    fn niconico_key_wins_over_nico_alias() {
        let cfg: config::AppConfig =
            toml::from_str("[cantus.server.sources]\nniconico = true\nnico = false\n").unwrap();
        assert!(source_enabled(&cfg, &["niconico", "nico"], false));
    }
}
