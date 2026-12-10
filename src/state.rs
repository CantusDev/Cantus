use crate::config::AppConfig;
use cantus_audio::{AudioPlayer, PlayerEvent, SharedAudioPlayer};
use cantus_plugin_host::PluginHost;
use cantus_protocol::{Cpu, EmittedEvent, FrameStats, Memory, Message, Player, Stats, VoiceState};
use cantus_sources::{RoutePlanner, SourceManagerRegistry};
use cantus_voice::{VoiceConnection, VoiceEvent};
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::sync::Arc;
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

pub struct ClientSession {
    pub user_id: String,
    pub resuming: bool,
    pub timeout_secs: u64,
    pub disconnected_at: Option<Instant>,
    pub players: HashMap<String, GuildPlayer>,
    pub ws_tx: Option<mpsc::UnboundedSender<Message>>,
    pub pending_events: Mutex<Vec<Message>>,
}

impl ClientSession {
    pub fn send_ws(&self, msg: Message) {
        if let Some(tx) = &self.ws_tx {
            if let Err(err) = tx.send(msg)
                && self.resuming
            {
                let mut q = self.pending_events.lock();
                if q.len() < 64 {
                    q.push(err.0);
                }
            }
        } else if self.resuming {
            let mut q = self.pending_events.lock();
            if q.len() < 64 {
                q.push(msg);
            }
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
    pub started_at: Instant,
}

impl AppState {
    pub fn collect_stats(&self, include_frame_stats: bool) -> Stats {
        let sessions = self.sessions.read();
        let mut total_players = 0u32;
        let mut playing_players = 0u32;
        let mut frame_acc = FrameStats {
            sent: 0,
            nulled: 0,
            deficit: 0,
        };

        for sess in sessions.values() {
            let guard = sess.lock();
            for gp in guard.players.values() {
                total_players += 1;
                let mut audio = gp.audio.lock();
                if audio.is_playing() {
                    playing_players += 1;
                }
                if include_frame_stats {
                    let fs = audio.take_frame_stats();
                    drop(audio);
                    frame_acc.sent += fs.sent;
                    frame_acc.nulled += fs.nulled;
                    frame_acc.deficit += fs.deficit;
                }
            }
        }
        drop(sessions);

        Stats {
            frame_stats: (include_frame_stats && total_players > 0).then_some(frame_acc),
            players: total_players,
            playing_players,
            uptime: u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX),
            memory: Memory {
                free: 0,
                used: 0,
                allocated: 0,
                reservable: 0,
            },
            cpu: Cpu {
                cores: std::thread::available_parallelism().map_or(1, std::num::NonZero::get),
                system_load: 0.0,
                lavalink_load: 0.0,
            },
        }
    }

    pub fn broadcast_player_event(&self, guild_id: &str, event: EmittedEvent) {
        let msg = Message::Event(Box::new(event));
        let sessions = self.sessions.read();
        for sess in sessions.values() {
            let guard = sess.lock();
            if guard.players.contains_key(guild_id) {
                guard.send_ws(msg.clone());
            }
        }
        drop(sessions);
        let host = Arc::clone(&self.plugin_host);
        tokio::spawn(async move {
            host.dispatch_event(&msg).await;
        });
    }

    /// Creates a new [`SharedAudioPlayer`] for the given guild.
    ///
    /// # Errors
    /// Returns an error string if the Opus encoder or audio player fails to initialize.
    pub fn new_audio_player(&self, guild_id: String) -> Result<SharedAudioPlayer, String> {
        let player = AudioPlayer::new(
            guild_id,
            Arc::new(self.plugin_host.dsp_factories.clone()),
            self.player_events_tx.clone(),
            self.config.lavalink.server.track_stuck_threshold_ms,
        )
        .map_err(|e| e.to_string())?;
        Ok(Arc::new(Mutex::new(player)))
    }
}

#[must_use]
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}
