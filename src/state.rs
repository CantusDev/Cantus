use crate::config::AppConfig;
use cantus_audio::{AudioPlayer, PlayerEvent, SharedAudioPlayer};
use cantus_plugin_host::PluginHost;
use cantus_protocol::{Cpu, EmittedEvent, FrameStats, Memory, Message, Player, Stats, VoiceState};
use cantus_sources::{RoutePlanner, SourceManagerRegistry};
use cantus_voice::{VoiceConnection, VoiceEvent};
use parking_lot::{Mutex, RwLock};
use std::collections::{HashMap, VecDeque};
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

pub struct GuildPlayer {
    pub guild_id: String,
    pub audio: SharedAudioPlayer,
    pub voice_state: VoiceState,
    pub voice_conn: Option<VoiceConnection>,
}

impl GuildPlayer {
    #[must_use]
    pub fn to_protocol_player(&self) -> Player {
        let now = now_ms();
        let (connected, ping) = self
            .voice_conn
            .as_ref()
            .map_or((false, -1), |c| (c.is_connected(), c.ping_ms()));
        let guard = self.audio.lock();
        Player {
            guild_id: self.guild_id.clone(),
            track: guard.current_track(),
            volume: guard.volume(),
            paused: guard.is_paused(),
            state: guard.state(connected, ping, now),
            voice: self.voice_state.clone(),
            filters: guard.filters().clone(),
        }
    }
}

pub const MAX_PENDING_EVENTS: usize = 64;

pub struct ClientSession {
    pub user_id: String,
    pub resuming: bool,
    pub timeout_secs: u64,
    pub disconnected_at: Option<Instant>,
    pub players: HashMap<String, GuildPlayer>,
    pub ws_tx: Option<mpsc::UnboundedSender<Message>>,
    pub pending_events: Mutex<VecDeque<Message>>,
    pub pending_drops: AtomicU64,
    pub events_sent: AtomicU64,
}

impl ClientSession {
    fn push_pending(&self, msg: Message) {
        let mut q = self.pending_events.lock();
        if q.len() >= MAX_PENDING_EVENTS {
            q.pop_front();
            self.pending_drops.fetch_add(1, Ordering::Relaxed);
        }
        q.push_back(msg);
    }

    pub fn send_ws(&self, msg: Message) {
        self.events_sent.fetch_add(1, Ordering::Relaxed);
        if let Some(tx) = &self.ws_tx {
            if let Err(err) = tx.send(msg)
                && self.resuming
            {
                self.push_pending(err.0);
            }
        } else if self.resuming {
            self.push_pending(msg);
        }
    }
}

pub struct AppState {
    pub config: AppConfig,
    pub sessions: RwLock<HashMap<String, Arc<Mutex<ClientSession>>>>,
    pub sources: Arc<SourceManagerRegistry>,
    pub route_planner: Option<Arc<RoutePlanner>>,
    pub plugin_host: Arc<PluginHost>,
    pub player_events_tx: mpsc::UnboundedSender<PlayerEvent>,
    pub voice_events_tx: mpsc::UnboundedSender<VoiceEvent>,
    pub lyrics_subscriptions: Mutex<HashMap<(String, String), LyricsSubscription>>,
    pub lyrics_token: AtomicU64,
    pub started_at: Instant,
    pub cpu_sample: Mutex<CpuSample>,
    pub metrics: MetricsCounters,
}

pub struct LyricsSubscription {
    pub skip_track_source: bool,
    pub token: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct CpuSample {
    pub wall: Instant,
    pub proc_jiffies: u64,
    pub system_total: u64,
    pub system_idle: u64,
    pub last_system_load: f64,
    pub last_lavalink_load: f64,
}

#[derive(Default)]
pub struct MetricsCounters {
    tracks_played: Mutex<HashMap<(String, String), u64>>,
    load_results: Mutex<HashMap<(String, String), u64>>,
}

impl MetricsCounters {
    pub fn record_play(&self, source: &str, guild_id: &str) {
        *self
            .tracks_played
            .lock()
            .entry((source.to_string(), guild_id.to_string()))
            .or_insert(0) += 1;
    }

    pub fn record_load_result(&self, source: &str, result: &str) {
        *self
            .load_results
            .lock()
            .entry((source.to_string(), result.to_string()))
            .or_insert(0) += 1;
    }

    #[must_use]
    pub fn tracks_played(&self) -> Vec<((String, String), u64)> {
        self.tracks_played
            .lock()
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect()
    }

    #[must_use]
    pub fn load_results(&self) -> Vec<((String, String), u64)> {
        self.load_results
            .lock()
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect()
    }
}

impl AppState {
    pub fn next_lyrics_token(&self) -> u64 {
        self.lyrics_token.fetch_add(1, Ordering::Relaxed)
    }

    pub fn send_player_update(&self, session_id: &str, guild_id: &str) {
        let Some(sess) = self.sessions.read().get(session_id).cloned() else {
            return;
        };
        let now = now_ms();
        let guard = sess.lock();
        let Some(gp) = guard.players.get(guild_id) else {
            return;
        };
        let (connected, ping) = gp
            .voice_conn
            .as_ref()
            .map_or((false, -1), |c| (c.is_connected(), c.ping_ms()));
        let state = gp.audio.lock().state(connected, ping, now);
        guard.send_ws(Message::PlayerUpdate {
            state,
            guild_id: gp.guild_id.clone(),
        });
    }

    pub fn record_play(&self, source: &str, guild_id: &str) {
        self.metrics.record_play(source, guild_id);
    }

    pub fn record_load_result(&self, source: &str, result: &str) {
        self.metrics.record_load_result(source, result);
    }
    pub fn collect_stats(&self, include_frame_stats: bool) -> Stats {
        let sessions = self.sessions.read();
        let mut total_players = 0u32;
        let mut playing_players = 0u32;
        let mut frame_players = 0u64;
        let mut frame_sent = 0u64;
        let mut frame_nulled = 0u64;

        for sess in sessions.values() {
            let guard = sess.lock();
            for gp in guard.players.values() {
                total_players += 1;
                let audio = gp.audio.lock();
                if audio.is_playing() {
                    playing_players += 1;
                }
                if include_frame_stats && let Some(fs) = audio.frame_stats() {
                    frame_players += 1;
                    frame_sent += u64::try_from(fs.sent.max(0)).unwrap_or(0);
                    frame_nulled += u64::try_from(fs.nulled.max(0)).unwrap_or(0);
                }
            }
        }
        drop(sessions);

        let frame_stats = if include_frame_stats && frame_players > 0 {
            let expected = frame_players * 3000;
            let deficit = expected.saturating_sub(frame_sent + frame_nulled);
            Some(FrameStats {
                sent: i32::try_from(frame_sent / frame_players).unwrap_or(i32::MAX),
                nulled: i32::try_from(frame_nulled / frame_players).unwrap_or(i32::MAX),
                deficit: i32::try_from(deficit / frame_players).unwrap_or(i32::MAX),
            })
        } else {
            None
        };

        let cores = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        let (system_load, lavalink_load) = self.sample_cpu_load(cores);
        let plugin_pids: Vec<u32> = self
            .plugin_host
            .status()
            .into_iter()
            .map(|plugin| plugin.pid)
            .filter(|pid| *pid > 0)
            .collect();

        Stats {
            frame_stats,
            players: total_players,
            playing_players,
            uptime: u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX),
            memory: read_memory_stats(&plugin_pids, self.config.lavalink.server.memory_budget),
            cpu: Cpu {
                cores,
                system_load,
                lavalink_load,
            },
        }
    }

    fn sample_cpu_load(&self, cores: usize) -> (f64, f64) {
        let mut sample = self.cpu_sample.lock();
        let now = Instant::now();
        let elapsed = now.duration_since(sample.wall).as_secs_f64().max(0.001);
        let proc_jiffies = read_process_jiffies().unwrap_or(sample.proc_jiffies);
        let (system_total, system_idle) =
            read_system_times().unwrap_or((sample.system_total, sample.system_idle));
        let tick_hz = proc_tick_hz().max(1.0);

        let proc_delta = u32::try_from(
            proc_jiffies
                .saturating_sub(sample.proc_jiffies)
                .min(u64::from(u32::MAX)),
        )
        .unwrap_or(u32::MAX);
        let cores_u32 = u32::try_from(cores).unwrap_or(u32::MAX).max(1);
        let lavalink_load =
            (f64::from(proc_delta) / tick_hz / elapsed / f64::from(cores_u32)).clamp(0.0, 1.0);

        let total_delta = u32::try_from(
            system_total
                .saturating_sub(sample.system_total)
                .min(u64::from(u32::MAX)),
        )
        .unwrap_or(u32::MAX);
        let idle_delta = u32::try_from(
            system_idle
                .saturating_sub(sample.system_idle)
                .min(u64::from(u32::MAX)),
        )
        .unwrap_or(u32::MAX);
        let system_load = if total_delta > 0 {
            let busy = total_delta.saturating_sub(idle_delta);
            (f64::from(busy) / f64::from(total_delta)).clamp(0.0, 1.0)
        } else {
            sample.last_system_load
        };

        sample.wall = now;
        sample.proc_jiffies = proc_jiffies;
        sample.system_total = system_total;
        sample.system_idle = system_idle;
        sample.last_system_load = system_load;
        sample.last_lavalink_load = lavalink_load;
        drop(sample);
        (system_load, lavalink_load)
    }

    pub fn send_player_event(&self, session_id: &str, event: EmittedEvent) {
        let name = match &event {
            EmittedEvent::TrackStart { .. } => "TrackStartEvent",
            EmittedEvent::TrackEnd { .. } => "TrackEndEvent",
            EmittedEvent::TrackException { .. } => "TrackExceptionEvent",
            EmittedEvent::TrackStuck { .. } => "TrackStuckEvent",
            EmittedEvent::WebSocketClosed { .. } => "WebSocketClosedEvent",
            EmittedEvent::LyricsFound { .. } => "LyricsFoundEvent",
            EmittedEvent::LyricsNotFound { .. } => "LyricsNotFoundEvent",
            EmittedEvent::LyricsLine { .. } => "LyricsLineEvent",
        };
        let msg = Message::Event(Box::new(event));
        let session = self.sessions.read().get(session_id).cloned();
        let attached = session
            .as_ref()
            .is_some_and(|sess| sess.lock().ws_tx.is_some());
        tracing::debug!(
            session_id = %session_id,
            event = name,
            session_found = session.is_some(),
            attached,
            "player event dispatched"
        );
        if let Some(sess) = session {
            sess.lock().send_ws(msg.clone());
        }
        let host = Arc::clone(&self.plugin_host);
        tokio::spawn(async move {
            host.dispatch_event(&msg).await;
        });
    }

    pub fn dispatch_plugin_event(&self, event: serde_json::Value) {
        let host = Arc::clone(&self.plugin_host);
        tokio::spawn(async move {
            host.dispatch_json(&event).await;
        });
    }

    /// Creates a new [`SharedAudioPlayer`] for the given session and guild.
    ///
    /// # Errors
    /// Returns an error string if the Opus encoder or audio player fails to initialize.
    pub fn new_audio_player(
        &self,
        session_id: String,
        guild_id: String,
    ) -> Result<SharedAudioPlayer, String> {
        let player = AudioPlayer::new(
            session_id,
            guild_id,
            Arc::new(self.plugin_host.dsp_factories.clone()),
            self.player_events_tx.clone(),
            self.config.lavalink.server.track_stuck_threshold_ms,
            self.config.lavalink.server.opus_encoding_quality,
        )
        .map_err(|e| e.to_string())?;
        let player = Arc::new(Mutex::new(player));
        cantus_audio::spawn_playback_clock(&player);
        Ok(player)
    }
}

#[must_use]
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

#[must_use]
pub fn initial_cpu_sample() -> CpuSample {
    let (system_total, system_idle) = read_system_times().unwrap_or((0, 0));
    CpuSample {
        wall: Instant::now(),
        proc_jiffies: read_process_jiffies().unwrap_or(0),
        system_total,
        system_idle,
        last_system_load: 0.0,
        last_lavalink_load: 0.0,
    }
}

fn read_system_times() -> Option<(u64, u64)> {
    let stat = fs::read_to_string("/proc/stat").ok()?;
    let line = stat.lines().find(|l| l.starts_with("cpu "))?;
    let fields: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|v| v.parse::<u64>().ok())
        .take(8)
        .collect();
    if fields.len() < 4 {
        return None;
    }
    let total: u64 = fields.iter().sum();
    let idle = fields.get(3).copied().unwrap_or(0) + fields.get(4).copied().unwrap_or(0);
    Some((total, idle))
}

fn read_memory_stats(extra_pids: &[u32], budget: Option<u64>) -> Memory {
    let mut total = 0_u64;
    let mut available = 0_u64;
    if let Ok(meminfo) = fs::read_to_string("/proc/meminfo") {
        for line in meminfo.lines() {
            if let Some(v) = line.strip_prefix("MemTotal:") {
                total = parse_meminfo_kib(v);
            } else if let Some(v) = line.strip_prefix("MemAvailable:") {
                available = parse_meminfo_kib(v);
            }
        }
    }

    let mut used = read_process_rss_bytes().unwrap_or(0);
    for pid in extra_pids {
        used = used.saturating_add(read_pid_rss_bytes(*pid).unwrap_or(0));
    }
    let reservable = budget.unwrap_or(total).max(used);
    let free = if budget.is_some() {
        reservable.saturating_sub(used)
    } else {
        available.min(reservable)
    };
    Memory {
        free,
        used,
        allocated: reservable,
        reservable,
    }
}

fn parse_meminfo_kib(v: &str) -> u64 {
    v.split_whitespace()
        .next()
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0)
        * 1024
}

fn read_process_rss_bytes() -> Option<u64> {
    read_rss_bytes("/proc/self/statm")
}

fn read_pid_rss_bytes(pid: u32) -> Option<u64> {
    read_rss_bytes(&format!("/proc/{pid}/statm"))
}

fn read_rss_bytes(path: &str) -> Option<u64> {
    let statm = fs::read_to_string(path).ok()?;
    let rss_pages = statm.split_whitespace().nth(1)?.parse::<u64>().ok()?;
    Some(rss_pages.saturating_mul(page_size_bytes()))
}

fn read_process_jiffies() -> Option<u64> {
    let stat = fs::read_to_string("/proc/self/stat").ok()?;
    let end = stat.rfind(')')?;
    let rest = stat.get(end + 2..)?;
    let parts: Vec<&str> = rest.split_whitespace().collect();
    let utime = parts.get(11)?.parse::<u64>().ok()?;
    let stime = parts.get(12)?.parse::<u64>().ok()?;
    Some(utime.saturating_add(stime))
}

fn page_size_bytes() -> u64 {
    #[cfg(unix)]
    unsafe {
        let v = libc_page_size();
        if v > 0 {
            return u64::try_from(v).unwrap_or(4096);
        }
    }
    4096
}

#[cfg(unix)]
unsafe fn libc_page_size() -> LibcLikeLong {
    unsafe extern "C" {
        fn sysconf(name: i32) -> LibcLikeLong;
    }
    const SC_PAGESIZE: i32 = 30;
    // SAFETY: sysconf is a POSIX query with a constant name.
    unsafe { sysconf(SC_PAGESIZE) }
}

#[cfg(unix)]
type LibcLikeLong = i64;
#[cfg(not(unix))]
type LibcLikeLong = i64;

fn proc_tick_hz() -> f64 {
    #[cfg(unix)]
    {
        unsafe extern "C" {
            fn sysconf(name: i32) -> LibcLikeLong;
        }
        const SC_CLK_TCK: i32 = 2;
        let v = unsafe { sysconf(SC_CLK_TCK) };
        if v > 0 {
            return f64::from(i32::try_from(v).unwrap_or(100));
        }
    }
    100.0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resuming_session() -> ClientSession {
        ClientSession {
            user_id: "1".into(),
            resuming: true,
            timeout_secs: 60,
            disconnected_at: None,
            players: HashMap::new(),
            ws_tx: None,
            pending_events: Mutex::new(VecDeque::new()),
            pending_drops: AtomicU64::new(0),
            events_sent: AtomicU64::new(0),
        }
    }

    fn ready(id: &str) -> Message {
        Message::Ready {
            resumed: true,
            session_id: id.into(),
        }
    }

    #[test]
    fn pending_events_drop_oldest_and_count_drops() {
        let session = resuming_session();
        for i in 0..MAX_PENDING_EVENTS + 6 {
            session.send_ws(ready(&i.to_string()));
        }

        assert_eq!(session.pending_events.lock().len(), MAX_PENDING_EVENTS);
        assert_eq!(session.pending_drops.load(Ordering::Relaxed), 6);

        let queue = session.pending_events.lock();
        match queue.front().unwrap() {
            Message::Ready { session_id, .. } => assert_eq!(session_id, "6"),
            other => panic!("unexpected message: {other:?}"),
        }
        match queue.back().unwrap() {
            Message::Ready { session_id, .. } => {
                assert_eq!(session_id, &(MAX_PENDING_EVENTS + 5).to_string());
            }
            other => panic!("unexpected message: {other:?}"),
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn memory_stats_reflect_process_footprint() {
        let stats = read_memory_stats(&[], None);
        assert!(stats.used > 0, "process rss should be reported");
        assert!(stats.used <= stats.allocated);
        assert_eq!(stats.allocated, stats.reservable);
        assert!(stats.free <= stats.reservable);

        let budget = 8_u64 << 30;
        let budgeted = read_memory_stats(&[], Some(budget));
        assert_eq!(budgeted.allocated, budget);
        assert_eq!(budgeted.reservable, budget);
        assert_eq!(budgeted.free, budget - budgeted.used);
    }
}
