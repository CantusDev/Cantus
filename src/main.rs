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
use tracing_subscriber::Layer;
use tracing_subscriber::filter::filter_fn;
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

const STARTUP_ASCII: &str = r"   ___            _
  / __\__ _ _ __ | |_ _   _ ___
 / /  / _` | '_ \| __| | | / __|
/ /__| (_| | | | | |_| |_| \__ \
\____/\__,_|_| |_|\__|\__,_|___/";
const BANNER_CONSOLE_TARGET: &str = "cantus::banner";
const BANNER_FILE_TARGET: &str = "cantus::banner_file";

struct BannerStyle {
    reset: &'static str,
    bold: &'static str,
    cyan: &'static str,
    green: &'static str,
    dim: &'static str,
}

const COLOR_BANNER: BannerStyle = BannerStyle {
    reset: "\x1b[0m",
    bold: "\x1b[1m",
    cyan: "\x1b[1;36m",
    green: "\x1b[1;32m",
    dim: "\x1b[2m",
};

const PLAIN_BANNER: BannerStyle = BannerStyle {
    reset: "",
    bold: "",
    cyan: "",
    green: "",
    dim: "",
};

fn is_not_banner(meta: &tracing::Metadata<'_>) -> bool {
    meta.target() != BANNER_CONSOLE_TARGET && meta.target() != BANNER_FILE_TARGET
}

fn is_console_banner(meta: &tracing::Metadata<'_>) -> bool {
    meta.target() == BANNER_CONSOLE_TARGET
}

fn is_file_banner(meta: &tracing::Metadata<'_>) -> bool {
    meta.target() == BANNER_FILE_TARGET
}

fn format_timestamp_ms(ms: u64) -> String {
    if ms == 0 {
        return "unknown".to_string();
    }
    let secs = ms / 1000;
    let days = secs / 86_400;
    let time = secs % 86_400;
    let hour = time / 3600;
    let minute = (time % 3600) / 60;
    let second = time % 60;
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02} UTC")
}

fn format_total_memory(bytes: u64) -> String {
    let mib = bytes / (1024 * 1024);
    if mib >= 1024 {
        format!("{}.{} GiB", mib / 1024, (mib % 1024) * 10 / 1024)
    } else {
        format!("{mib} MiB")
    }
}

fn total_memory_bytes() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let line = meminfo.lines().find(|l| l.starts_with("MemTotal:"))?;
    let kib = line.split_whitespace().nth(1)?.parse::<u64>().ok()?;
    Some(kib * 1024)
}

struct BannerData {
    version: &'static str,
    git_branch: &'static str,
    git_commit: &'static str,
    commit_time: String,
    build_time: String,
    rustc: &'static str,
    os: &'static str,
    arch: &'static str,
    pid: u32,
    cores: usize,
    ram: String,
    cwd: String,
    plugins: String,
    sources: String,
}

impl BannerData {
    fn collect(plugin_host: &PluginHost, sources: &SourceManagerRegistry) -> Self {
        let mut plugins: Vec<String> = plugin_host
            .plugin_infos
            .iter()
            .map(|p| format!("{} {}", p.name, p.version))
            .collect();
        plugins.sort_unstable();
        let source_names = sources.source_names();
        Self {
            version: env!("CARGO_PKG_VERSION"),
            git_branch: option_env!("CANTUS_GIT_BRANCH").unwrap_or("unknown"),
            git_commit: option_env!("CANTUS_GIT_COMMIT").unwrap_or("unknown"),
            commit_time: format_timestamp_ms(
                option_env!("CANTUS_GIT_COMMIT_TIME_MS")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0),
            ),
            build_time: format_timestamp_ms(
                option_env!("CANTUS_BUILD_TIME_MS")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0),
            ),
            rustc: option_env!("CANTUS_RUSTC_VERSION").unwrap_or("unknown"),
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            pid: std::process::id(),
            cores: std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get),
            ram: total_memory_bytes().map_or_else(|| "unknown".to_string(), format_total_memory),
            cwd: std::env::current_dir()
                .map_or_else(|_| "unknown".to_string(), |p| p.display().to_string()),
            plugins: plugins.join(", "),
            sources: source_names.join(", "),
        }
    }

    fn render(&self, style: &BannerStyle) -> String {
        let BannerStyle {
            reset,
            bold,
            cyan,
            green,
            dim,
        } = style;
        let plugins = if self.plugins.is_empty() {
            format!("{dim}(none){reset}")
        } else {
            self.plugins.clone()
        };
        let sources = if self.sources.is_empty() {
            format!("{dim}(none){reset}")
        } else {
            self.sources.clone()
        };
        let version = self.version;
        let git_branch = self.git_branch;
        let git_commit = self.git_commit;
        let commit_time = &self.commit_time;
        let build_time = &self.build_time;
        let rustc = self.rustc;
        let os = self.os;
        let arch = self.arch;
        let pid = self.pid;
        let cores = self.cores;
        let ram = &self.ram;
        let cwd = &self.cwd;
        format!(
            "\n{cyan}{STARTUP_ASCII}{reset}\n\
             \n\
             \x20 {bold}Cantus{reset} v{version}\n\
             \x20 {green}Git{reset}      {git_branch} @ {git_commit} ({commit_time})\n\
             \x20 {green}Build{reset}    {build_time}\n\
             \n\
             \x20 {bold}Environment{reset}\n\
             \x20   {green}OS{reset}       {os} {arch}\n\
             \x20   {green}Rust{reset}     {rustc}\n\
             \x20   {green}PID{reset}      {pid}\n\
             \x20   {green}CPU{reset}      {cores} cores\n\
             \x20   {green}RAM{reset}      {ram}\n\
             \x20   {green}CWD{reset}      {cwd}\n\
             \n\
             \x20 {bold}Plugins{reset}  {plugins}\n\
             \x20 {bold}Sources{reset}  {sources}\n"
        )
    }
}

fn log_startup_banner(plugin_host: &PluginHost, sources: &SourceManagerRegistry) {
    let banner = BannerData::collect(plugin_host, sources);
    info!(
        target: BANNER_CONSOLE_TARGET,
        "{}",
        banner.render(&COLOR_BANNER)
    );
    info!(
        target: BANNER_FILE_TARGET,
        "{}",
        banner.render(&PLAIN_BANNER)
    );
}

fn init_tracing(cfg: &config::AppConfig) -> tracing_appender::non_blocking::WorkerGuard {
    let retention_days = usize::try_from(cfg.logging.retention_days).unwrap_or(usize::MAX);
    let file_appender = tracing_appender::rolling::RollingFileAppender::builder()
        .rotation(tracing_appender::rolling::Rotation::DAILY)
        .filename_prefix("cantus.log")
        .max_log_files(retention_days)
        .build("logs")
        .expect("initializing rolling file appender failed");
    let (file_writer, log_guard) = tracing_appender::non_blocking(file_appender);
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| cfg.log_filter().into());
    let banner_file_writer = file_writer.clone();
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi_sanitization(true)
                .with_filter(env_filter.clone())
                .with_filter(filter_fn(is_not_banner)),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi_sanitization(false)
                .with_filter(filter_fn(is_console_banner)),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_ansi_sanitization(true)
                .with_writer(file_writer)
                .with_filter(env_filter)
                .with_filter(filter_fn(is_not_banner)),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_ansi_sanitization(true)
                .with_writer(banner_file_writer)
                .with_filter(filter_fn(is_file_banner)),
        )
        .init();
    log_guard
}

async fn async_main() {
    let _ = std::fs::create_dir_all("plugins");
    let _ = std::fs::create_dir_all("logs");

    let (cfg, config_warnings) = load_config_or_exit();

    let _log_guard = init_tracing(&cfg);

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
    plugin_host
        .host_bridge
        .set_http_client(cfg.http_source_client());
    let dsp_factories = Arc::new(plugin_host.dsp_factories.clone());
    plugin_host.host_bridge.set_dsp_factories(dsp_factories);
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
    log_startup_banner(&plugin_host, &sources);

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
    state
        .plugin_host
        .host_bridge
        .set_core_api(Arc::new(cantus::plugin_host_api::AppHostApi::new(
            Arc::downgrade(&state),
        )));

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
    fn formats_utc_timestamp() {
        assert_eq!(format_timestamp_ms(0), "unknown");
        assert_eq!(format_timestamp_ms(1_000), "1970-01-01 00:00:01 UTC");
        assert_eq!(
            format_timestamp_ms(1_797_785_618_000),
            "2026-12-20 16:53:38 UTC"
        );
    }

    #[test]
    fn plain_banner_has_no_ansi_escapes() {
        let banner = BannerData {
            version: "0.1.0",
            git_branch: "master",
            git_commit: "abc1234",
            commit_time: "2026-12-20 16:53:38 UTC".to_string(),
            build_time: "2026-12-20 17:12:27 UTC".to_string(),
            rustc: "rustc 1.98.0",
            os: "linux",
            arch: "x86_64",
            pid: 42,
            cores: 4,
            ram: "8.0 GiB".to_string(),
            cwd: "/tmp/cantus".to_string(),
            plugins: "cantus-yt 0.1.0".to_string(),
            sources: "http".to_string(),
        };
        let plain = banner.render(&PLAIN_BANNER);
        assert!(!plain.contains('\x1b'));
        assert!(plain.contains("master @ abc1234"));
        let colored = banner.render(&COLOR_BANNER);
        assert!(colored.contains("\x1b[1;36m"));
    }

    #[test]
    fn formats_total_memory() {
        assert_eq!(format_total_memory(0), "0 MiB");
        assert_eq!(format_total_memory(512 * 1024 * 1024), "512 MiB");
        assert_eq!(format_total_memory(1536 * 1024 * 1024), "1.5 GiB");
    }

    #[test]
    fn niconico_key_wins_over_nico_alias() {
        let cfg: config::AppConfig =
            toml::from_str("[cantus.server.sources]\nniconico = true\nnico = false\n").unwrap();
        assert!(source_enabled(&cfg, &["niconico", "nico"], false));
    }
}
