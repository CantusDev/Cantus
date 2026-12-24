use crate::decoder::{AnyDecoder, AudioDecodeError, NextFrame, OpusFrameEncoder, open_decoder};
use crate::filters::{DspPluginFactory, FilterChain};
use crate::format::{FRAME_DURATION_MS, FRAME_SAMPLES, PcmBuffer};
use cantus_protocol::{AudioTrackEndReason, Exception, Filters, PlayerState, Severity, Track};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, SyncSender, sync_channel};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use symphonia::core::io::MediaSource;
use tokio::sync::{Notify, mpsc};

const DECODE_AHEAD_FRAMES: usize = 250;
/// Frames a fresh decode worker may emit immediately before pacing kicks in.
const DECODE_PREFILL_FRAMES: f64 = 10.0;
/// Decode-ahead fill rate in frames per second (2x realtime at 50 fps).
const DECODE_PACE_FRAMES_PER_SEC: f64 = 100.0;
const FIRST_FRAME_WAIT_MS: u64 = 5;
const SEEK_ACK_WAIT_MS: u64 = 200;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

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

enum WorkerOutput {
    Frame {
        opus: Vec<u8>,
        position_ms: u64,
        epoch: u64,
    },
    Loss {
        epoch: u64,
    },
    End {
        epoch: u64,
    },
    Error {
        message: String,
        epoch: u64,
    },
}

enum WorkerCommand {
    Seek {
        position_ms: u64,
        epoch: u64,
        ack: SyncSender<Result<(), String>>,
    },
    Volume {
        volume: i32,
        epoch: u64,
    },
    Filters {
        filters: Box<FilterChain>,
        epoch: u64,
    },
    Stop,
}

struct ActiveTrack {
    track: Track,
    frames: Receiver<WorkerOutput>,
    controls: Sender<WorkerCommand>,
    position_ms: u64,
    end_time_ms: Option<u64>,
    epoch: u64,
}

impl ActiveTrack {
    fn shutdown(&self) {
        let _ = self.controls.send(WorkerCommand::Stop);
    }
}

fn positioned_track(active: &ActiveTrack) -> Track {
    let mut track = active.track.clone();
    track.info.position = i64::try_from(active.position_ms).unwrap_or(i64::MAX);
    track
}

pub struct AudioPlayer {
    session_id: String,
    guild_id: String,
    volume: i32,
    paused: bool,
    filter_chain: FilterChain,
    plugin_factories: Arc<HashMap<String, Arc<dyn DspPluginFactory>>>,
    active: Option<ActiveTrack>,
    events_tx: mpsc::UnboundedSender<PlayerEvent>,
    stuck_threshold_ms: u64,
    opus_encoding_quality: u8,
    loss: AudioLossCounter,
    pacer_count: usize,
    clock_notify: Arc<Notify>,
    pacer_notify: Arc<Notify>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct FrameCounters {
    pub sent: i32,
    pub nulled: i32,
    pub deficit: i32,
}

#[derive(Debug, Default)]
struct AudioLossCounter {
    cur_minute: i64,
    cur_sent: u64,
    cur_nulled: u64,
    last_sent: u64,
    last_nulled: u64,
    playing_since_ms: Option<i64>,
    last_started_ms: Option<i64>,
    last_ended_ms: Option<i64>,
}

impl AudioLossCounter {
    fn check_minute(&mut self) {
        let minute = now_ms() / 60_000;
        if self.cur_minute != minute {
            if self.cur_minute != 0 {
                self.last_sent = self.cur_sent;
                self.last_nulled = self.cur_nulled;
            }
            self.cur_sent = 0;
            self.cur_nulled = 0;
            self.cur_minute = minute;
        }
    }

    fn on_success(&mut self) {
        self.check_minute();
        self.cur_sent += 1;
    }

    fn on_loss(&mut self) {
        self.check_minute();
        self.cur_nulled += 1;
    }

    fn on_start(&mut self) {
        let now = now_ms();
        self.last_started_ms = Some(now);
        let gap = self
            .last_ended_ms
            .map_or(i64::MAX, |ended| now.saturating_sub(ended));
        if gap > 100 || self.playing_since_ms.is_none() {
            self.playing_since_ms = Some(now);
            self.last_ended_ms = None;
        }
    }

    fn on_end(&mut self) {
        self.last_ended_ms = Some(now_ms());
    }

    fn snapshot(&self, playing: bool) -> Option<FrameCounters> {
        if !playing {
            return None;
        }
        let since = self.playing_since_ms?;
        if now_ms().saturating_sub(since) < 60_000 {
            return None;
        }
        Some(FrameCounters {
            sent: i32::try_from(self.last_sent).unwrap_or(i32::MAX),
            nulled: i32::try_from(self.last_nulled).unwrap_or(i32::MAX),
            deficit: 0,
        })
    }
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
        opus_encoding_quality: u8,
    ) -> Result<Self, AudioDecodeError> {
        Ok(Self {
            session_id,
            guild_id,
            volume: 100,
            paused: false,
            filter_chain: FilterChain::default(),
            plugin_factories,
            active: None,
            events_tx,
            stuck_threshold_ms: track_stuck_threshold_ms,
            opus_encoding_quality,
            loss: AudioLossCounter::default(),
            pacer_count: 0,
            clock_notify: Arc::new(Notify::new()),
            pacer_notify: Arc::new(Notify::new()),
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
        self.play_decoder(track, decoder, start_position_ms, end_time_ms)
    }

    /// Starts playing an already opened decoder.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError`] if the Opus encoder or decode worker cannot start.
    pub fn play_decoder(
        &mut self,
        track: Track,
        decoder: AnyDecoder,
        start_position_ms: Option<u64>,
        end_time_ms: Option<u64>,
    ) -> Result<(), AudioDecodeError> {
        if let Some(prev) = self.active.take() {
            prev.shutdown();
            self.loss.on_end();
            let _ = self.events_tx.send(PlayerEvent::TrackEnd {
                session_id: self.session_id.clone(),
                guild_id: self.guild_id.clone(),
                track: positioned_track(&prev),
                reason: AudioTrackEndReason::Replaced,
            });
        }

        let encoder = OpusFrameEncoder::new(self.opus_encoding_quality)?;
        let filters =
            FilterChain::from_protocol(self.filter_chain.raw.clone(), &self.plugin_factories);
        let (frame_tx, frame_rx) = sync_channel(DECODE_AHEAD_FRAMES);
        let (control_tx, control_rx) = std::sync::mpsc::channel();
        let volume = self.volume;
        let position_ms = start_position_ms.unwrap_or(0);
        let stuck_threshold_frames = (self.stuck_threshold_ms / FRAME_DURATION_MS).max(1);
        let worker_name = format!("cantus-decode-{}", self.guild_id);
        std::thread::Builder::new()
            .name(worker_name)
            .spawn(move || {
                decode_worker(
                    WorkerParams {
                        decoder,
                        encoder,
                        filters,
                        volume,
                        position_ms,
                        stuck_threshold_frames,
                    },
                    &frame_tx,
                    &control_rx,
                );
            })
            .map_err(|e| AudioDecodeError::Worker(e.to_string()))?;

        self.filter_chain.reset();
        self.loss.on_start();
        let mut start_track = track.clone();
        start_track.info.position = i64::try_from(position_ms).unwrap_or(i64::MAX);
        let _ = self.events_tx.send(PlayerEvent::TrackStart {
            session_id: self.session_id.clone(),
            guild_id: self.guild_id.clone(),
            track: start_track,
        });

        self.active = Some(ActiveTrack {
            track,
            frames: frame_rx,
            controls: control_tx,
            position_ms,
            end_time_ms,
            epoch: 1,
        });
        self.clock_notify.notify_one();
        self.pacer_notify.notify_waiters();
        Ok(())
    }

    pub fn stop(&mut self) {
        if let Some(prev) = self.active.take() {
            prev.shutdown();
            self.loss.on_end();
            let _ = self.events_tx.send(PlayerEvent::TrackEnd {
                session_id: self.session_id.clone(),
                guild_id: self.guild_id.clone(),
                track: positioned_track(&prev),
                reason: AudioTrackEndReason::Stopped,
            });
            self.clock_notify.notify_one();
            self.pacer_notify.notify_waiters();
        }
    }

    pub fn set_paused(&mut self, paused: bool) {
        if paused == self.paused {
            return;
        }
        if paused {
            self.loss.on_end();
        } else {
            self.loss.on_start();
        }
        self.paused = paused;
        self.clock_notify.notify_one();
        self.pacer_notify.notify_waiters();
    }

    pub fn pacer_attached(&mut self) {
        self.pacer_count = self.pacer_count.saturating_add(1);
        self.clock_notify.notify_one();
    }

    pub fn pacer_detached(&mut self) {
        self.pacer_count = self.pacer_count.saturating_sub(1);
        self.clock_notify.notify_one();
    }

    #[must_use]
    pub const fn has_pacer(&self) -> bool {
        self.pacer_count > 0
    }

    #[must_use]
    pub fn clock_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.clock_notify)
    }

    #[must_use]
    pub fn pacer_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.pacer_notify)
    }

    #[must_use]
    pub const fn is_paused(&self) -> bool {
        self.paused
    }

    pub fn set_volume(&mut self, volume: i32) {
        let volume = volume.clamp(0, 1000);
        if volume == self.volume {
            return;
        }
        self.volume = volume;
        if let Some(active) = &mut self.active {
            let _ = active.controls.send(WorkerCommand::Volume {
                volume,
                epoch: active.epoch,
            });
        }
    }

    #[must_use]
    pub const fn volume(&self) -> i32 {
        self.volume
    }

    pub fn set_filters(&mut self, filters: Filters) {
        if self.filter_chain.raw == filters {
            return;
        }
        self.filter_chain = FilterChain::from_protocol(filters, &self.plugin_factories);
        if let Some(active) = &mut self.active {
            let _ = active.controls.send(WorkerCommand::Filters {
                filters: Box::new(FilterChain::from_protocol(
                    self.filter_chain.raw.clone(),
                    &self.plugin_factories,
                )),
                epoch: active.epoch,
            });
        }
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
        let Some(active) = &mut self.active else {
            return Ok(());
        };
        let next_epoch = active.epoch + 1;
        let (ack_tx, ack_rx) = sync_channel(1);
        active
            .controls
            .send(WorkerCommand::Seek {
                position_ms,
                epoch: next_epoch,
                ack: ack_tx,
            })
            .map_err(|_| AudioDecodeError::Worker("decode worker stopped unexpectedly".into()))?;
        active.epoch = next_epoch;
        active.position_ms = position_ms;
        self.filter_chain.reset();
        match ack_rx.recv_timeout(Duration::from_millis(SEEK_ACK_WAIT_MS)) {
            Ok(Ok(())) | Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => Ok(()),
            Ok(Err(message)) => Err(AudioDecodeError::Seek(message)),
        }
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

    pub fn set_user_data(&mut self, user_data: serde_json::Map<String, serde_json::Value>) {
        if let Some(active) = &mut self.active {
            active.track.user_data = user_data;
        }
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

    #[must_use]
    pub fn frame_stats(&self) -> Option<FrameCounters> {
        self.loss.snapshot(self.is_playing())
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
        loop {
            let active = self.active.as_mut()?;
            if let Some(end_ms) = active.end_time_ms
                && active.position_ms >= end_ms
            {
                let finished = self.active.take()?;
                finished.shutdown();
                self.finish_track(&finished);
                return None;
            }

            let epoch = active.epoch;
            let output = active
                .frames
                .recv_timeout(Duration::from_millis(FIRST_FRAME_WAIT_MS));
            match output {
                Ok(WorkerOutput::Frame {
                    opus,
                    position_ms,
                    epoch: frame_epoch,
                }) => {
                    if frame_epoch != epoch {
                        continue;
                    }
                    active.position_ms = position_ms.saturating_add(FRAME_DURATION_MS);
                    self.loss.on_success();
                    return Some(opus);
                }
                Ok(WorkerOutput::Loss { epoch: loss_epoch }) => {
                    if loss_epoch == epoch {
                        self.loss.on_loss();
                    }
                    return None;
                }
                Ok(WorkerOutput::End { epoch: end_epoch }) => {
                    if end_epoch != epoch {
                        continue;
                    }
                    let finished = self.active.take()?;
                    self.finish_track(&finished);
                    return None;
                }
                Ok(WorkerOutput::Error {
                    message,
                    epoch: error_epoch,
                }) => {
                    if error_epoch != epoch {
                        continue;
                    }
                    let failed = self.active.take()?;
                    self.fail_track(&failed, message);
                    return None;
                }
                Err(RecvTimeoutError::Timeout) => return None,
                Err(RecvTimeoutError::Disconnected) => {
                    let failed = self.active.take()?;
                    self.fail_track(&failed, "decode worker stopped unexpectedly".into());
                    return None;
                }
            }
        }
    }

    fn finish_track(&mut self, finished: &ActiveTrack) {
        self.loss.on_end();
        let _ = self.events_tx.send(PlayerEvent::TrackEnd {
            session_id: self.session_id.clone(),
            guild_id: self.guild_id.clone(),
            track: positioned_track(finished),
            reason: AudioTrackEndReason::Finished,
        });
    }

    fn fail_track(&mut self, failed: &ActiveTrack, message: String) {
        self.loss.on_end();
        let threshold_ms = (self.stuck_threshold_ms / FRAME_DURATION_MS).max(1) * FRAME_DURATION_MS;
        let _ = self.events_tx.send(PlayerEvent::TrackException {
            session_id: self.session_id.clone(),
            guild_id: self.guild_id.clone(),
            track: positioned_track(failed),
            exception: Exception {
                message: Some(message),
                severity: Severity::Fault,
                cause: "cantus_audio::AudioDecodeError".into(),
                cause_stack_trace: String::new(),
            },
        });
        let _ = self.events_tx.send(PlayerEvent::TrackStuck {
            session_id: self.session_id.clone(),
            guild_id: self.guild_id.clone(),
            track: positioned_track(failed),
            threshold_ms,
        });
        let _ = self.events_tx.send(PlayerEvent::TrackEnd {
            session_id: self.session_id.clone(),
            guild_id: self.guild_id.clone(),
            track: positioned_track(failed),
            reason: AudioTrackEndReason::LoadFailed,
        });
    }
}

impl Drop for AudioPlayer {
    fn drop(&mut self) {
        if let Some(active) = self.active.take() {
            active.shutdown();
        }
    }
}

enum CommandOutcome {
    Continue,
    Stop,
    SeekApplied,
    SeekFailed,
}

fn apply_command(state: &mut DecodeState, command: WorkerCommand) -> CommandOutcome {
    match command {
        WorkerCommand::Stop => return CommandOutcome::Stop,
        WorkerCommand::Seek {
            position_ms: target,
            epoch: next_epoch,
            ack,
        } => {
            state.epoch = next_epoch;
            let result = state.decoder.seek(target);
            let applied = result.is_ok();
            if applied {
                state.position_ms = target;
                state.filters.reset();
                state.pending.clear();
                state.pending_opus = None;
                state.input_eof = false;
                state.pace.reset();
            }
            let _ = ack.send(result.map_err(|e| e.to_string()));
            return if applied {
                CommandOutcome::SeekApplied
            } else {
                CommandOutcome::SeekFailed
            };
        }
        WorkerCommand::Volume {
            volume: next_volume,
            epoch: next_epoch,
        } => {
            state.epoch = next_epoch;
            state.volume = next_volume;
        }
        WorkerCommand::Filters {
            filters: next_filters,
            epoch: next_epoch,
        } => {
            state.epoch = next_epoch;
            state.filters = *next_filters;
        }
    }
    CommandOutcome::Continue
}

struct WorkerParams {
    decoder: AnyDecoder,
    encoder: OpusFrameEncoder,
    filters: FilterChain,
    volume: i32,
    position_ms: u64,
    stuck_threshold_frames: u64,
}

/// Keeps decode-ahead buffering from turning jitter recovery or track start
/// into a CPU burst. Frames accumulate at [`DECODE_PACE_FRAMES_PER_SEC`]
/// (above realtime) with a small token bucket, so the 250-frame buffer still
/// fills smoothly without decoding seconds of audio in one go.
struct DecodePacer {
    tokens: f64,
    last: Instant,
}

impl DecodePacer {
    fn new() -> Self {
        Self {
            tokens: DECODE_PREFILL_FRAMES,
            last: Instant::now(),
        }
    }

    fn reset(&mut self) {
        self.tokens = DECODE_PREFILL_FRAMES;
        self.last = Instant::now();
    }

    /// Returns `None` when a frame token was consumed, otherwise how long to
    /// wait before retrying.
    fn take(&mut self) -> Option<Duration> {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last).as_secs_f64();
        self.last = now;
        self.tokens = elapsed
            .mul_add(DECODE_PACE_FRAMES_PER_SEC, self.tokens)
            .min(DECODE_PREFILL_FRAMES);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            None
        } else {
            Some(Duration::from_secs_f64(
                (1.0 - self.tokens) / DECODE_PACE_FRAMES_PER_SEC,
            ))
        }
    }
}

struct DecodeState {
    decoder: AnyDecoder,
    encoder: OpusFrameEncoder,
    filters: FilterChain,
    volume: i32,
    epoch: u64,
    position_ms: u64,
    pending: PcmBuffer,
    pending_opus: Option<Vec<u8>>,
    input_eof: bool,
    stuck: u64,
    pace: DecodePacer,
    pcm: PcmBuffer,
    output: PcmBuffer,
}

impl DecodeState {
    fn new(params: WorkerParams) -> Self {
        Self {
            decoder: params.decoder,
            encoder: params.encoder,
            filters: params.filters,
            volume: params.volume,
            epoch: 1,
            position_ms: params.position_ms,
            pending: PcmBuffer::with_capacity(FRAME_SAMPLES * 2),
            pending_opus: None,
            input_eof: false,
            stuck: 0,
            pace: DecodePacer::new(),
            pcm: PcmBuffer::with_capacity(FRAME_SAMPLES),
            output: PcmBuffer::with_capacity(FRAME_SAMPLES),
        }
    }

    fn emit_passthrough(&mut self, opus: Vec<u8>, frames: &SyncSender<WorkerOutput>) -> bool {
        if frames
            .send(WorkerOutput::Frame {
                opus,
                position_ms: self.position_ms,
                epoch: self.epoch,
            })
            .is_err()
        {
            return false;
        }
        self.position_ms = self.position_ms.saturating_add(FRAME_DURATION_MS);
        true
    }

    fn emit_pending(&mut self, frames: &SyncSender<WorkerOutput>) -> bool {
        let take = self.pending.len().min(FRAME_SAMPLES);
        for (output, pending) in self
            .output
            .channels
            .iter_mut()
            .zip(&mut self.pending.channels)
        {
            output.clear();
            output.extend(pending.drain(..take));
            if take < FRAME_SAMPLES {
                output.resize(FRAME_SAMPLES, 0.0);
            }
        }
        if self.filters.is_enabled() {
            self.filters
                .process_output(&mut self.output.channels, 0, FRAME_SAMPLES);
        }
        if let Ok(opus) = self.encoder.encode_pcm(&self.output) {
            if frames
                .send(WorkerOutput::Frame {
                    opus,
                    position_ms: self.position_ms,
                    epoch: self.epoch,
                })
                .is_err()
            {
                return false;
            }
            self.position_ms = self.position_ms.saturating_add(FRAME_DURATION_MS);
            true
        } else {
            frames
                .send(WorkerOutput::Loss { epoch: self.epoch })
                .is_ok()
        }
    }
}

fn scale_volume(pcm: &mut PcmBuffer, volume: i32) {
    if volume == 100 {
        return;
    }
    let scale = f32::from(i16::try_from(volume).unwrap_or(100)) / 100.0;
    for channel in &mut pcm.channels {
        for sample in channel.iter_mut() {
            *sample *= scale;
        }
    }
}

fn drain_worker_controls(state: &mut DecodeState, controls: &Receiver<WorkerCommand>) -> bool {
    while let Ok(command) = controls.try_recv() {
        if matches!(apply_command(state, command), CommandOutcome::Stop) {
            return false;
        }
    }
    true
}

fn wait_after_eof(
    state: &mut DecodeState,
    frames: &SyncSender<WorkerOutput>,
    controls: &Receiver<WorkerCommand>,
) -> bool {
    let mut end_epoch = state.epoch;
    loop {
        let Ok(command) = controls.recv() else {
            return false;
        };
        match apply_command(state, command) {
            CommandOutcome::Stop => return false,
            CommandOutcome::SeekApplied => return true,
            CommandOutcome::Continue | CommandOutcome::SeekFailed => {
                if state.epoch != end_epoch {
                    if frames
                        .send(WorkerOutput::End { epoch: state.epoch })
                        .is_err()
                    {
                        return false;
                    }
                    end_epoch = state.epoch;
                }
            }
        }
    }
}

fn decode_worker(
    params: WorkerParams,
    frames: &SyncSender<WorkerOutput>,
    controls: &Receiver<WorkerCommand>,
) {
    let stuck_threshold_frames = params.stuck_threshold_frames;
    let mut state = DecodeState::new(params);

    loop {
        if !drain_worker_controls(&mut state, controls) {
            return;
        }

        let ready = state.pending_opus.is_some()
            || state.pending.len() >= FRAME_SAMPLES
            || (state.input_eof && !state.pending.is_empty());
        if ready {
            if let Some(wait) = state.pace.take() {
                match controls.recv_timeout(wait) {
                    Ok(command) => {
                        if matches!(apply_command(&mut state, command), CommandOutcome::Stop) {
                            return;
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => return,
                }
                continue;
            }
            let ok = if let Some(opus) = state.pending_opus.take() {
                state.emit_passthrough(opus, frames)
            } else {
                state.emit_pending(frames)
            };
            if !ok {
                return;
            }
            continue;
        }

        if state.input_eof {
            if frames
                .send(WorkerOutput::End { epoch: state.epoch })
                .is_err()
            {
                return;
            }
            if !wait_after_eof(&mut state, frames, controls) {
                return;
            }
            state.pace.reset();
            continue;
        }

        let passthrough_allowed = state.volume == 100 && !state.filters.is_enabled();
        match state.decoder.read_next(&mut state.pcm, passthrough_allowed) {
            Ok(NextFrame::Opus(opus)) => {
                state.stuck = 0;
                state.pending_opus = Some(opus);
            }
            Ok(NextFrame::Pcm) => {
                state.stuck = 0;
                scale_volume(&mut state.pcm, state.volume);
                state.filters.process_input(
                    &mut state.pcm.channels,
                    0,
                    FRAME_SAMPLES,
                    &mut state.pending,
                );
            }
            Ok(NextFrame::Eof) => {
                state.input_eof = true;
                state.filters.flush(&mut state.pending);
            }
            Err(error) => {
                state.stuck += 1;
                if state.stuck >= stuck_threshold_frames {
                    let _ = frames.send(WorkerOutput::Error {
                        message: error.to_string(),
                        epoch: state.epoch,
                    });
                    return;
                }
                if frames
                    .send(WorkerOutput::Loss { epoch: state.epoch })
                    .is_err()
                {
                    return;
                }
                std::thread::sleep(Duration::from_millis(FRAME_DURATION_MS));
            }
        }
    }
}

/// Keeps an active track advancing in real time while no RTP pacer is attached.
///
/// The voice pacer normally pulls one frame every 20ms. When the voice connection
/// is absent or reconnecting, this driver drains and discards frames at the same
/// cadence so playback position and track-end events stay aligned with wall time.
pub fn spawn_playback_clock(player: &SharedAudioPlayer) {
    let weak = Arc::downgrade(player);
    let notify = player.lock().clock_notify();
    tokio::spawn(async move {
        let mut deadline: Option<tokio::time::Instant> = None;
        loop {
            let Some(player) = weak.upgrade() else {
                break;
            };
            let now = tokio::time::Instant::now();
            let driving = {
                let mut guard = player.lock();
                let eligible = !guard.paused && guard.active.is_some() && !guard.has_pacer();
                if eligible && deadline.is_none_or(|d| now >= d) {
                    let _ = guard.provide_opus_frame();
                    let base = deadline.unwrap_or(now);
                    deadline = Some(base + Duration::from_millis(FRAME_DURATION_MS));
                }
                let driving = !guard.paused && guard.active.is_some() && !guard.has_pacer();
                if !driving {
                    deadline = None;
                }
                drop(guard);
                driving
            };
            drop(player);
            if driving {
                let next = deadline.unwrap_or(now);
                tokio::select! {
                    () = tokio::time::sleep_until(next) => {}
                    () = notify.notified() => {}
                }
            } else {
                notify.notified().await;
            }
        }
    });
}

pub type SharedAudioPlayer = Arc<Mutex<AudioPlayer>>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decoder::open_decoder;
    use crate::format::SAMPLE_RATE;
    use std::io::Cursor;

    fn make_test_wav(duration_ms: u32) -> Vec<u8> {
        let samples = SAMPLE_RATE * duration_ms / 1000;
        let data_size = samples * 4;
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
        buf.resize(44 + usize::try_from(data_size).unwrap(), 0);
        buf
    }

    #[test]
    fn decode_worker_paces_initial_prefill() {
        let wav = make_test_wav(3_000);
        let decoder = open_decoder(
            Box::new(Cursor::new(wav)),
            Some("wav"),
            None,
            Vec::new(),
            None,
        )
        .unwrap();
        let (frame_tx, frame_rx) = sync_channel(DECODE_AHEAD_FRAMES);
        let (control_tx, control_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            decode_worker(
                WorkerParams {
                    decoder,
                    encoder: OpusFrameEncoder::new(10).unwrap(),
                    filters: FilterChain::default(),
                    volume: 100,
                    position_ms: 0,
                    stuck_threshold_frames: 25,
                },
                &frame_tx,
                &control_rx,
            );
        });
        std::thread::sleep(Duration::from_millis(150));
        let mut queued = 0usize;
        while frame_rx.try_recv().is_ok() {
            queued += 1;
        }
        assert!(queued >= 1, "decode worker must keep frames flowing");
        assert!(
            queued <= 40,
            "decode prefill burst too large: {queued} frames in 150ms"
        );
        control_tx.send(WorkerCommand::Stop).unwrap();
        worker.join().unwrap();
    }
}
