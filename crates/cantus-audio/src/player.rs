use crate::decoder::{AnyDecoder, AudioDecodeError, OpusFrameEncoder, open_decoder};
use crate::filters::{DspPluginFactory, FilterChain};
use crate::format::{FRAME_DURATION_MS, FRAME_SAMPLES, PcmBuffer};
use cantus_protocol::{AudioTrackEndReason, Exception, Filters, PlayerState, Severity, Track};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use symphonia::core::io::MediaSource;
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub enum PlayerEvent {
    TrackStart {
        session_id: String,
        guild_id: String,
        track: Track,
    },
    TrackEnd {
        session_id: String,
        guild_id: String,
        track: Track,
        reason: AudioTrackEndReason,
    },
    TrackException {
        session_id: String,
        guild_id: String,
        track: Track,
        exception: Exception,
    },
    TrackStuck {
        session_id: String,
        guild_id: String,
        track: Track,
        threshold_ms: u64,
    },
}

struct ActiveTrack {
    track: Track,
    decoder: AnyDecoder,
    position_ms: u64,
    end_time_ms: Option<u64>,
    stuck_frames: u64,
}

pub struct AudioPlayer {
    session_id: String,
    guild_id: String,
    volume: i32,
    paused: bool,
    filter_chain: FilterChain,
    plugin_factories: Arc<HashMap<String, Arc<dyn DspPluginFactory>>>,
    active: Option<ActiveTrack>,
    encoder: OpusFrameEncoder,
    pcm_scratch: PcmBuffer,
    events_tx: mpsc::UnboundedSender<PlayerEvent>,
    stuck_threshold_frames: u64,
    frame_stats: FrameCounters,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct FrameCounters {
    pub sent: i32,
    pub nulled: i32,
    pub deficit: i32,
}

impl AudioPlayer {
    /// Creates a new [`AudioPlayer`] instance.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError`] if the Opus encoder fails to initialize.
    pub fn new(
        session_id: String,
        guild_id: String,
        plugin_factories: Arc<HashMap<String, Arc<dyn DspPluginFactory>>>,
        events_tx: mpsc::UnboundedSender<PlayerEvent>,
        track_stuck_threshold_ms: u64,
    ) -> Result<Self, AudioDecodeError> {
        Ok(Self {
            session_id,
            guild_id,
            volume: 100,
            paused: false,
            filter_chain: FilterChain::default(),
            plugin_factories,
            active: None,
            encoder: OpusFrameEncoder::new()?,
            pcm_scratch: PcmBuffer::with_capacity(FRAME_SAMPLES),
            events_tx,
            stuck_threshold_frames: (track_stuck_threshold_ms / FRAME_DURATION_MS).max(1),
            frame_stats: FrameCounters::default(),
        })
    }

    /// Starts playing a decoded media source.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError`] if probing or seeking the source fails.
    pub fn play(
        &mut self,
        track: Track,
        source: Box<dyn MediaSource>,
        hint_ext: Option<&str>,
        start_position_ms: Option<u64>,
        end_time_ms: Option<u64>,
    ) -> Result<(), AudioDecodeError> {
        let decoder = open_decoder(source, hint_ext, None, Vec::new(), start_position_ms)?;
        self.play_decoder(track, decoder, start_position_ms, end_time_ms);
        Ok(())
    }

    pub fn play_decoder(
        &mut self,
        track: Track,
        decoder: AnyDecoder,
        start_position_ms: Option<u64>,
        end_time_ms: Option<u64>,
    ) {
        if let Some(prev) = self.active.take() {
            let _ = self.events_tx.send(PlayerEvent::TrackEnd {
                session_id: self.session_id.clone(),
                guild_id: self.guild_id.clone(),
                track: prev.track,
                reason: AudioTrackEndReason::Replaced,
            });
        }

        let pos = start_position_ms.unwrap_or(0);
        self.filter_chain.reset();
        let _ = self.events_tx.send(PlayerEvent::TrackStart {
            session_id: self.session_id.clone(),
            guild_id: self.guild_id.clone(),
            track: track.clone(),
        });

        self.active = Some(ActiveTrack {
            track,
            decoder,
            position_ms: pos,
            end_time_ms,
            stuck_frames: 0,
        });
    }

    pub fn stop(&mut self) {
        if let Some(prev) = self.active.take() {
            let _ = self.events_tx.send(PlayerEvent::TrackEnd {
                session_id: self.session_id.clone(),
                guild_id: self.guild_id.clone(),
                track: prev.track,
                reason: AudioTrackEndReason::Stopped,
            });
        }
    }

    pub const fn set_paused(&mut self, paused: bool) {
        self.paused = paused;
    }

    #[must_use]
    pub const fn is_paused(&self) -> bool {
        self.paused
    }

    pub fn set_volume(&mut self, volume: i32) {
        self.volume = volume.clamp(0, 1000);
    }

    #[must_use]
    pub const fn volume(&self) -> i32 {
        self.volume
    }

    pub fn set_filters(&mut self, filters: Filters) {
        self.filter_chain = FilterChain::from_protocol(filters, &self.plugin_factories);
    }

    #[must_use]
    pub const fn filters(&self) -> &Filters {
        &self.filter_chain.raw
    }

    /// Seeks the active track to `position_ms`.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError`] if seeking fails.
    pub fn seek(&mut self, position_ms: u64) -> Result<(), AudioDecodeError> {
        if let Some(active) = &mut self.active {
            active.decoder.seek(position_ms)?;
            active.position_ms = position_ms;
            self.filter_chain.reset();
        }
        Ok(())
    }

    pub const fn set_end_time(&mut self, end_time_ms: Option<u64>) {
        if let Some(active) = &mut self.active {
            active.end_time_ms = end_time_ms;
        }
    }

    #[must_use]
    pub fn current_track(&self) -> Option<Track> {
        self.active.as_ref().map(|a| {
            let mut t = a.track.clone();
            t.info.position = i64::try_from(a.position_ms).unwrap_or(i64::MAX);
            t
        })
    }

    #[must_use]
    pub fn position_ms(&self) -> i64 {
        self.active
            .as_ref()
            .map_or(0, |a| i64::try_from(a.position_ms).unwrap_or(i64::MAX))
    }

    #[must_use]
    pub const fn is_playing(&self) -> bool {
        self.active.is_some() && !self.paused
    }

    pub fn take_frame_stats(&mut self) -> FrameCounters {
        let stats = self.frame_stats;
        self.frame_stats = FrameCounters::default();
        stats
    }

    #[must_use]
    pub fn state(&self, connected: bool, ping: i64, now_ms: i64) -> PlayerState {
        PlayerState {
            time: now_ms,
            position: self.position_ms(),
            connected,
            ping,
        }
    }

    /// Provides the next 20ms Opus-encoded packet if a track is actively playing.
    /// Returns `None` when paused or idle.
    pub fn provide_opus_frame(&mut self) -> Option<Vec<u8>> {
        if self.paused {
            return None;
        }
        let active = self.active.as_mut()?;

        if let Some(end_ms) = active.end_time_ms
            && active.position_ms >= end_ms
        {
            if let Some(finished) = self.active.take() {
                let _ = self.events_tx.send(PlayerEvent::TrackEnd {
                    session_id: self.session_id.clone(),
                    guild_id: self.guild_id.clone(),
                    track: finished.track,
                    reason: AudioTrackEndReason::Finished,
                });
            }
            return None;
        }

        match active.decoder.read_frame(&mut self.pcm_scratch) {
            Ok(true) => {
                active.stuck_frames = 0;
                active.position_ms += FRAME_DURATION_MS;

                if self.volume != 100 {
                    let scale = f32::from(i16::try_from(self.volume).unwrap_or(100)) / 100.0;
                    for ch in &mut self.pcm_scratch.channels {
                        for s in ch.iter_mut() {
                            *s *= scale;
                        }
                    }
                }

                if self.filter_chain.is_enabled() {
                    self.filter_chain
                        .process(&mut self.pcm_scratch.channels, 0, FRAME_SAMPLES);
                }

                if let Ok(opus) = self.encoder.encode_pcm(&self.pcm_scratch) {
                    self.frame_stats.sent += 1;
                    Some(opus)
                } else {
                    self.frame_stats.nulled += 1;
                    None
                }
            }
            Ok(false) => {
                if let Some(finished) = self.active.take() {
                    let _ = self.events_tx.send(PlayerEvent::TrackEnd {
                        session_id: self.session_id.clone(),
                        guild_id: self.guild_id.clone(),
                        track: finished.track,
                        reason: AudioTrackEndReason::Finished,
                    });
                }
                None
            }
            Err(err) => {
                active.stuck_frames += 1;
                self.frame_stats.nulled += 1;
                if active.stuck_frames >= self.stuck_threshold_frames
                    && let Some(stuck) = self.active.take()
                {
                    let threshold_ms = self.stuck_threshold_frames * FRAME_DURATION_MS;
                    let _ = self.events_tx.send(PlayerEvent::TrackException {
                        session_id: self.session_id.clone(),
                        guild_id: self.guild_id.clone(),
                        track: stuck.track.clone(),
                        exception: Exception {
                            message: Some(err.to_string()),
                            severity: Severity::Fault,
                            cause: "cantus_audio::AudioDecodeError".into(),
                            cause_stack_trace: String::new(),
                        },
                    });
                    let _ = self.events_tx.send(PlayerEvent::TrackStuck {
                        session_id: self.session_id.clone(),
                        guild_id: self.guild_id.clone(),
                        track: stuck.track.clone(),
                        threshold_ms,
                    });
                    let _ = self.events_tx.send(PlayerEvent::TrackEnd {
                        session_id: self.session_id.clone(),
                        guild_id: self.guild_id.clone(),
                        track: stuck.track,
                        reason: AudioTrackEndReason::LoadFailed,
                    });
                }
                None
            }
        }
    }
}

pub type SharedAudioPlayer = Arc<Mutex<AudioPlayer>>;
