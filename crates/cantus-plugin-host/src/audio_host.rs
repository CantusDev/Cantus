use crate::host_bridge::HostCallError;
use crate::ipc_client::StreamPolicy;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use cantus_audio::filters::DspPluginFactory;
use cantus_audio::{
    AnyDecoder, AudioDecodeError, CHANNELS, FRAME_DURATION_MS, FRAME_SAMPLES, FilterChain,
    OpusFrameEncoder, PcmBuffer, SAMPLE_RATE, open_decoder,
};
use cantus_protocol::{DecodedTrackData, Filters};
use cantus_sources::{HttpRangeSource, OpenedAudioStream, SourceManagerRegistry};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::Cursor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use symphonia::core::io::MediaSource;

const MAX_READ_FRAMES: u64 = 50;
const SAMPLES_PER_MS: u64 = SAMPLE_RATE as u64 / 1000;
const MAX_SESSIONS_PER_PLUGIN: usize = 16;
const SESSION_IDLE_TTL: Duration = Duration::from_secs(300);
const MAX_OPEN_BYTES: usize = 32 * 1024 * 1024;
const MAX_PROCESS_PCM_BYTES: usize = 1024 * 1024;
const MAX_OUTPUT_PCM_BYTES: usize = 8 * 1024 * 1024;

type DspFactories = Arc<HashMap<String, Arc<dyn DspPluginFactory>>>;

struct AudioSessionEntry {
    owner: String,
    last_used: Instant,
    session: Arc<Mutex<AudioSession>>,
}

#[derive(Default)]
pub struct AudioHost {
    sessions: Mutex<HashMap<String, AudioSessionEntry>>,
    next_id: AtomicU64,
    http: OnceLock<reqwest::Client>,
    dsp: OnceLock<DspFactories>,
}

struct AudioSession {
    decoder: AnyDecoder,
    filters: FilterChain,
    dsp: DspFactories,
    pending: PcmBuffer,
    input_eof: bool,
    /// Output timeline position in sample frames, starting at `startMs`.
    position_samples: u64,
    end_ms: Option<u64>,
    end_samples: Option<u64>,
    duration_ms: Option<u64>,
    seekable: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PcmFormat {
    S16Le,
    F32Le,
    Opus,
}

impl PcmFormat {
    fn parse(value: Option<&Value>) -> Result<Self, HostCallError> {
        match value {
            None | Some(Value::Null) => Ok(Self::S16Le),
            Some(Value::String(name)) => match name.as_str() {
                "s16le" | "pcm_s16le" | "raw" | "pcm" => Ok(Self::S16Le),
                "f32le" | "pcm_f32le" => Ok(Self::F32Le),
                "opus" => Ok(Self::Opus),
                other => Err(invalid_request(format!(
                    "`format` must be `s16le`, `f32le`, or `opus`, got `{other}`"
                ))),
            },
            Some(_) => Err(invalid_request("`format` must be a string")),
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::S16Le => "s16le",
            Self::F32Le => "f32le",
            Self::Opus => "opus",
        }
    }

    const fn sample_bytes(self) -> usize {
        match self {
            Self::S16Le | Self::Opus => 2,
            Self::F32Le => 4,
        }
    }

    fn parse_pcm(value: Option<&Value>) -> Result<Self, HostCallError> {
        let format = Self::parse(value)?;
        if format == Self::Opus {
            return Err(invalid_request(
                "PCM input/output format must be `s16le` or `f32le`",
            ));
        }
        Ok(format)
    }
}

enum ReadData {
    Bytes(Vec<u8>),
    Packets(Vec<Vec<u8>>),
}

struct ReadResult {
    data: ReadData,
    frame_count: usize,
    eof: bool,
    position_ms: u64,
    next_position_ms: u64,
}

impl AudioSession {
    fn new(
        decoder: AnyDecoder,
        filters: Filters,
        dsp: DspFactories,
        position_ms: u64,
        end_ms: Option<u64>,
    ) -> Self {
        let seekable = decoder.is_seekable();
        let duration_ms = decoder.duration_ms();
        Self {
            decoder,
            filters: FilterChain::from_protocol(filters, &dsp),
            dsp,
            pending: PcmBuffer::with_capacity(FRAME_SAMPLES * 2),
            input_eof: false,
            position_samples: position_ms.saturating_mul(SAMPLES_PER_MS),
            end_ms,
            end_samples: end_ms.map(|end| end.saturating_mul(SAMPLES_PER_MS)),
            duration_ms,
            seekable,
        }
    }

    const fn position_ms(&self) -> u64 {
        self.position_samples / SAMPLES_PER_MS
    }

    fn end_reached(&self) -> bool {
        self.end_samples
            .is_some_and(|end| self.position_samples >= end)
    }

    fn allowed_samples(&self) -> Option<usize> {
        self.end_samples.map_or(Some(usize::MAX), |end| {
            let remaining = end.saturating_sub(self.position_samples);
            if remaining == 0 {
                None
            } else {
                Some(usize::try_from(remaining).unwrap_or(usize::MAX))
            }
        })
    }

    fn emit_frame(&mut self, take: usize) -> PcmBuffer {
        let mut frame = PcmBuffer::with_capacity(take);
        for channel in 0..CHANNELS {
            let pending = &mut self.pending.channels[channel];
            let len = take.min(pending.len());
            frame.channels[channel].extend(pending.drain(..len));
        }
        if self.filters.is_enabled() && take > 0 {
            self.filters.process_output(&mut frame.channels, 0, take);
        }
        self.position_samples = self
            .position_samples
            .saturating_add(u64::try_from(take).unwrap_or(u64::MAX));
        frame
    }

    fn decode_frames(&mut self, count: usize) -> Result<(Vec<PcmBuffer>, bool), AudioDecodeError> {
        let mut frames = Vec::with_capacity(count);
        let mut reached_end = false;
        while frames.len() < count {
            let Some(allowed) = self.allowed_samples() else {
                reached_end = true;
                break;
            };
            if allowed == 0 {
                reached_end = true;
                break;
            }
            if self.pending.len() >= FRAME_SAMPLES {
                let take = FRAME_SAMPLES.min(allowed);
                frames.push(self.emit_frame(take));
                continue;
            }
            if self.input_eof {
                if self.pending.is_empty() {
                    reached_end = true;
                    break;
                }
                let take = self.pending.len().min(allowed);
                frames.push(self.emit_frame(take));
                continue;
            }
            let mut pcm = PcmBuffer::with_capacity(FRAME_SAMPLES);
            let len = self.decoder.read_frame_exact(&mut pcm)?;
            if len > 0 {
                self.filters
                    .process_input(&mut pcm.channels, 0, len, &mut self.pending);
            } else {
                self.input_eof = true;
                self.filters.flush(&mut self.pending);
            }
        }
        let eof = reached_end || self.end_reached() || (self.input_eof && self.pending.is_empty());
        Ok((frames, eof))
    }

    fn seek(&mut self, position_ms: u64) -> Result<(), AudioDecodeError> {
        self.decoder.seek(position_ms)?;
        self.pending.clear();
        self.input_eof = false;
        self.filters.reset();
        self.position_samples = position_ms.saturating_mul(SAMPLES_PER_MS);
        Ok(())
    }

    fn set_filters(&mut self, filters: Filters) {
        self.filters = FilterChain::from_protocol(filters, &self.dsp);
    }
}

impl AudioHost {
    pub fn set_http_client(&self, client: reqwest::Client) {
        let _ = self.http.set(client);
    }

    pub fn set_dsp_factories(&self, factories: DspFactories) {
        let _ = self.dsp.set(factories);
    }

    pub fn release_plugin(&self, owner: &str) {
        self.sessions.lock().retain(|_, entry| entry.owner != owner);
    }

    fn dsp_factories(&self) -> DspFactories {
        self.dsp.get().cloned().unwrap_or_default()
    }

    fn http_client(&self) -> reqwest::Client {
        self.http
            .get()
            .cloned()
            .unwrap_or_else(reqwest::Client::new)
    }

    fn prune_sessions(sessions: &mut HashMap<String, AudioSessionEntry>, now: Instant) {
        sessions
            .retain(|_, entry| now.saturating_duration_since(entry.last_used) < SESSION_IDLE_TTL);
    }

    fn take_session(
        &self,
        caller: &str,
        params: &Value,
    ) -> Result<Arc<Mutex<AudioSession>>, HostCallError> {
        let id = required_str(params, "id")?;
        let now = Instant::now();
        let mut sessions = self.sessions.lock();
        Self::prune_sessions(&mut sessions, now);
        let Some(entry) = sessions.get_mut(id) else {
            return Err(not_found(format!("audio session `{id}` not found")));
        };
        if entry.owner != caller {
            return Err(not_found(format!("audio session `{id}` not found")));
        }
        entry.last_used = now;
        let session = Arc::clone(&entry.session);
        drop(sessions);
        Ok(session)
    }

    fn ensure_capacity(&self, caller: &str) -> Result<(), HostCallError> {
        let now = Instant::now();
        let active = {
            let mut sessions = self.sessions.lock();
            Self::prune_sessions(&mut sessions, now);
            sessions
                .values()
                .filter(|entry| entry.owner == caller)
                .count()
        };
        if active >= MAX_SESSIONS_PER_PLUGIN {
            return Err(HostCallError::new(
                "unavailable",
                format!(
                    "plugin `{caller}` already has {MAX_SESSIONS_PER_PLUGIN} audio sessions open"
                ),
            ));
        }
        Ok(())
    }

    fn insert_session(
        &self,
        caller: &str,
        id: String,
        session: Arc<Mutex<AudioSession>>,
    ) -> Result<(), HostCallError> {
        let now = Instant::now();
        let mut sessions = self.sessions.lock();
        Self::prune_sessions(&mut sessions, now);
        let active = sessions
            .values()
            .filter(|entry| entry.owner == caller)
            .count();
        if active >= MAX_SESSIONS_PER_PLUGIN {
            return Err(HostCallError::new(
                "unavailable",
                format!(
                    "plugin `{caller}` already has {MAX_SESSIONS_PER_PLUGIN} audio sessions open"
                ),
            ));
        }
        sessions.insert(
            id,
            AudioSessionEntry {
                owner: caller.to_string(),
                last_used: now,
                session,
            },
        );
        drop(sessions);
        Ok(())
    }

    pub async fn call(
        &self,
        caller: &str,
        sources: Option<&SourceManagerRegistry>,
        policy: &StreamPolicy,
        function: &str,
        params: &Value,
    ) -> Result<Value, HostCallError> {
        match function {
            "audio.open" => self.open(caller, sources, policy, params).await,
            "audio.read" => self.read(caller, params).await,
            "audio.seek" => self.seek(caller, params).await,
            "audio.update" => self.update(caller, params).await,
            "audio.close" => self.close(caller, params),
            "audio.list" => Ok(self.list(caller)),
            "audio.process" => self.process(params).await,
            "audio.encode_opus" => self.encode_opus(params).await,
            other => Err(HostCallError::new(
                "unknown_method",
                format!("unknown host function `{other}`"),
            )),
        }
    }

    async fn open(
        &self,
        caller: &str,
        sources: Option<&SourceManagerRegistry>,
        policy: &StreamPolicy,
        params: &Value,
    ) -> Result<Value, HostCallError> {
        let filters = parse_filters(params)?;
        let start_ms = optional_u64(params, "startMs")?;
        let end_ms = optional_u64(params, "endMs")?;
        let start = start_ms.unwrap_or(0);
        if let Some(end) = end_ms {
            if end == 0 {
                return Err(invalid_request("`endMs` must be greater than 0"));
            }
            if end <= start {
                return Err(invalid_request("`endMs` must be greater than `startMs`"));
            }
        }
        self.ensure_capacity(caller)?;
        let (source, hint_ext, duration_hint) =
            self.open_source(caller, sources, policy, params).await?;
        let hint_for_response = hint_ext.clone();
        let dsp = self.dsp_factories();
        let session = tokio::task::spawn_blocking(move || {
            let mut decoder = open_decoder(source, hint_ext.as_deref(), None, Vec::new(), None)
                .map_err(|error| {
                    HostCallError::new("source_error", format!("failed to open audio: {error}"))
                })?;
            let mut effective_start = start;
            if let Some(duration) = decoder.duration_ms().or(duration_hint) {
                effective_start = effective_start.min(duration);
            }
            if effective_start > 0 {
                if !decoder.is_seekable() {
                    return Err(HostCallError::new(
                        "invalid_request",
                        "audio stream is not seekable",
                    ));
                }
                decoder.seek(effective_start).map_err(|error| {
                    HostCallError::new("source_error", format!("failed to seek audio: {error}"))
                })?;
            }
            let mut session = AudioSession::new(decoder, filters, dsp, effective_start, end_ms);
            session.duration_ms = session.duration_ms.or(duration_hint);
            Ok::<_, HostCallError>(session)
        })
        .await
        .map_err(|error| {
            HostCallError::new("internal", format!("audio open task failed: {error}"))
        })??;

        let seekable = session.seekable;
        let duration_ms = session.duration_ms;
        let position_ms = session.position_ms();
        let id = format!("audio-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        self.insert_session(caller, id.clone(), Arc::new(Mutex::new(session)))?;
        Ok(json!({
            "id": id,
            "sampleRate": SAMPLE_RATE,
            "channels": CHANNELS,
            "frameSamples": FRAME_SAMPLES,
            "frameDurationMs": FRAME_DURATION_MS,
            "seekable": seekable,
            "positionMs": position_ms,
            "endMs": end_ms,
            "durationMs": duration_ms,
            "hintExt": hint_for_response,
        }))
    }

    async fn open_source(
        &self,
        caller: &str,
        sources: Option<&SourceManagerRegistry>,
        policy: &StreamPolicy,
        params: &Value,
    ) -> Result<(Box<dyn MediaSource>, Option<String>, Option<u64>), HostCallError> {
        let track = params
            .get("track")
            .or_else(|| params.get("encoded"))
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty());
        let url = params
            .get("url")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty());
        let bytes = params
            .get("bytesBase64")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty());
        let modes = usize::from(track.is_some())
            + usize::from(url.is_some())
            + usize::from(bytes.is_some());
        if modes != 1 {
            return Err(invalid_request(
                "audio.open requires exactly one of `track`, `url`, or `bytesBase64`",
            ));
        }
        let hint_ext = optional_string(params, "hintExt")?;

        if let Some(encoded) = track {
            let Some(sources) = sources else {
                return Err(HostCallError::new(
                    "unsupported",
                    "host source functions are not initialized",
                ));
            };
            let decoded = DecodedTrackData::decode_base64(encoded)
                .map_err(|error| invalid_request(error.to_string()))?;
            if decoded.source_name == "http" {
                let target = decoded.uri.as_deref().unwrap_or(&decoded.identifier);
                ensure_stream_allowed(caller, policy, target)?;
            }
            let exclude = (!caller.is_empty()).then_some(caller);
            let stream = sources
                .open_stream_excluding(&decoded, exclude)
                .await
                .map_err(|error| HostCallError::new("source_error", error.to_string()))?;
            if let Some(url) = &stream.url {
                ensure_stream_allowed(caller, policy, url)?;
            }
            let duration_hint = u64::try_from(decoded.length)
                .ok()
                .filter(|length| *length > 0);
            let OpenedAudioStream {
                source,
                hint_ext: stream_hint,
                ..
            } = stream;
            return Ok((source, stream_hint.or(hint_ext), duration_hint));
        }

        if let Some(raw) = bytes {
            if raw.len() > max_base64_len(MAX_OPEN_BYTES) {
                return Err(invalid_request(format!(
                    "audio payload exceeds {MAX_OPEN_BYTES} bytes"
                )));
            }
            let decoded = STANDARD
                .decode(raw)
                .map_err(|error| invalid_request(format!("invalid base64 audio: {error}")))?;
            if decoded.len() > MAX_OPEN_BYTES {
                return Err(invalid_request(format!(
                    "audio payload exceeds {MAX_OPEN_BYTES} bytes"
                )));
            }
            return Ok((Box::new(Cursor::new(decoded)), hint_ext, None));
        }

        let url = url.ok_or_else(|| invalid_request("`url` is required"))?;
        ensure_stream_allowed(caller, policy, url)?;
        let headers = parse_headers(params)?;
        let client = self.http_client();
        let source = HttpRangeSource::open(client, url.to_string(), headers)
            .await
            .map_err(|error| HostCallError::new("source_error", error.to_string()))?;
        let hint_ext = hint_ext.or_else(|| hint_from_url(url));
        Ok((Box::new(source), hint_ext, None))
    }

    async fn read(&self, caller: &str, params: &Value) -> Result<Value, HostCallError> {
        let session = self.take_session(caller, params)?;
        let frames = optional_u64(params, "frames")?.unwrap_or(1);
        if frames == 0 || frames > MAX_READ_FRAMES {
            return Err(invalid_request(format!(
                "`frames` must be between 1 and {MAX_READ_FRAMES}"
            )));
        }
        let quality = optional_u64(params, "quality")?.unwrap_or(10);
        if quality > 10 {
            return Err(invalid_request("`quality` must be between 0 and 10"));
        }
        let format = PcmFormat::parse(params.get("format"))?;
        let count = usize::try_from(frames).unwrap_or(1);
        let quality = u8::try_from(quality).unwrap_or(10);
        let result = tokio::task::spawn_blocking(move || {
            let mut session = session.lock();
            let position_ms = session.position_ms();
            let (frames, reached_eof) = session.decode_frames(count)?;
            let next_position_ms = session.position_ms();
            drop(session);
            let data = match format {
                PcmFormat::S16Le | PcmFormat::F32Le => {
                    ReadData::Bytes(encode_frames(&frames, format))
                }
                PcmFormat::Opus => ReadData::Packets(encode_opus_frames(&frames, quality)?),
            };
            Ok::<_, AudioDecodeError>(ReadResult {
                data,
                frame_count: frames.len(),
                eof: reached_eof,
                position_ms,
                next_position_ms,
            })
        })
        .await
        .map_err(|error| {
            HostCallError::new("internal", format!("audio read task failed: {error}"))
        })?
        .map_err(|error| HostCallError::new("source_error", error.to_string()))?;

        let mut response = json!({
            "format": format.as_str(),
            "frames": result.frame_count,
            "sampleRate": SAMPLE_RATE,
            "channels": CHANNELS,
            "frameSamples": FRAME_SAMPLES,
            "frameDurationMs": FRAME_DURATION_MS,
            "positionMs": result.position_ms,
            "nextPositionMs": result.next_position_ms,
            "eof": result.eof,
        });
        match result.data {
            ReadData::Bytes(bytes) => {
                let len = bytes.len();
                response["data"] = Value::String(STANDARD.encode(bytes));
                response["bytes"] = json!(len);
            }
            ReadData::Packets(packets) => {
                let len: usize = packets.iter().map(Vec::len).sum();
                let encoded: Vec<String> = packets
                    .iter()
                    .map(|packet| STANDARD.encode(packet))
                    .collect();
                response["packets"] = json!(encoded);
                response["bytes"] = json!(len);
            }
        }
        Ok(response)
    }

    async fn seek(&self, caller: &str, params: &Value) -> Result<Value, HostCallError> {
        let session = self.take_session(caller, params)?;
        let position_ms = required_u64(params, "positionMs")?;
        let seekable = session.lock().seekable;
        if !seekable {
            return Err(HostCallError::new(
                "invalid_request",
                "audio stream is not seekable",
            ));
        }
        let position_ms = tokio::task::spawn_blocking(move || {
            let mut session = session.lock();
            session.seek(position_ms)?;
            Ok::<_, AudioDecodeError>(session.position_ms())
        })
        .await
        .map_err(|error| {
            HostCallError::new("internal", format!("audio seek task failed: {error}"))
        })?
        .map_err(|error| HostCallError::new("source_error", error.to_string()))?;
        Ok(json!({ "positionMs": position_ms }))
    }

    async fn update(&self, caller: &str, params: &Value) -> Result<Value, HostCallError> {
        let session = self.take_session(caller, params)?;
        let filters = parse_optional_filters(params)?;
        let end_ms = match params.get("endMs") {
            None => None,
            Some(Value::Null) => Some(None),
            Some(value) => {
                let end = value
                    .as_u64()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| invalid_request("`endMs` must be a positive integer or null"))?;
                Some(Some(end))
            }
        };
        let (position_ms, current_end_ms) = tokio::task::spawn_blocking(move || {
            let mut session = session.lock();
            if let Some(filters) = filters {
                session.set_filters(filters);
            }
            if let Some(end) = end_ms {
                session.end_ms = end;
                session.end_samples = end.map(|value| value.saturating_mul(SAMPLES_PER_MS));
            }
            (session.position_ms(), session.end_ms)
        })
        .await
        .map_err(|error| {
            HostCallError::new("internal", format!("audio update task failed: {error}"))
        })?;
        Ok(json!({
            "id": required_str(params, "id")?,
            "positionMs": position_ms,
            "endMs": current_end_ms,
        }))
    }

    fn close(&self, caller: &str, params: &Value) -> Result<Value, HostCallError> {
        let id = required_str(params, "id")?;
        let mut sessions = self.sessions.lock();
        let owns = sessions.get(id).is_some_and(|entry| entry.owner == caller);
        if !owns {
            return Err(not_found(format!("audio session `{id}` not found")));
        }
        let closed = sessions.remove(id).is_some();
        drop(sessions);
        Ok(json!({ "closed": closed }))
    }

    fn list(&self, caller: &str) -> Value {
        let now = Instant::now();
        let mut sessions = self.sessions.lock();
        Self::prune_sessions(&mut sessions, now);
        let owned: Vec<(String, Arc<Mutex<AudioSession>>)> = sessions
            .iter()
            .filter(|(_, entry)| entry.owner == caller)
            .map(|(id, entry)| (id.clone(), Arc::clone(&entry.session)))
            .collect();
        drop(sessions);
        let mut output = Vec::with_capacity(owned.len());
        for (id, session) in owned {
            let session = session.lock();
            output.push(json!({
                "id": id,
                "seekable": session.seekable,
                "positionMs": session.position_ms(),
                "endMs": session.end_ms,
                "durationMs": session.duration_ms,
            }));
        }
        Value::Array(output)
    }

    async fn process(&self, params: &Value) -> Result<Value, HostCallError> {
        let filters = parse_filters(params)?;
        let input_format = PcmFormat::parse_pcm(params.get("format"))?;
        let output_format = match params.get("outputFormat") {
            None | Some(Value::Null) => input_format,
            Some(value) => PcmFormat::parse_pcm(Some(value))?,
        };
        let flush = optional_bool(params, "flush")?.unwrap_or(true);
        let raw = decode_base64_param(params)?;
        if raw.len() > MAX_PROCESS_PCM_BYTES {
            return Err(invalid_request(format!(
                "PCM payload exceeds {MAX_PROCESS_PCM_BYTES} bytes"
            )));
        }
        let dsp = self.dsp_factories();
        let (output, frame_count) = tokio::task::spawn_blocking(move || {
            process_pcm(&raw, input_format, output_format, filters, flush, &dsp)
        })
        .await
        .map_err(|error| {
            HostCallError::new("internal", format!("audio process task failed: {error}"))
        })??;
        Ok(json!({
            "data": STANDARD.encode(&output),
            "format": output_format.as_str(),
            "bytes": output.len(),
            "frames": frame_count,
            "sampleRate": SAMPLE_RATE,
            "channels": CHANNELS,
            "frameSamples": FRAME_SAMPLES,
            "frameDurationMs": FRAME_DURATION_MS,
        }))
    }

    async fn encode_opus(&self, params: &Value) -> Result<Value, HostCallError> {
        let input_format = PcmFormat::parse_pcm(params.get("format"))?;
        let quality = optional_u64(params, "quality")?.unwrap_or(10);
        if quality > 10 {
            return Err(invalid_request("`quality` must be between 0 and 10"));
        }
        let raw = decode_base64_param(params)?;
        if raw.len() > MAX_PROCESS_PCM_BYTES {
            return Err(invalid_request(format!(
                "PCM payload exceeds {MAX_PROCESS_PCM_BYTES} bytes"
            )));
        }
        let quality = u8::try_from(quality).unwrap_or(10);
        let (packets, frame_count) = tokio::task::spawn_blocking(move || {
            let pcm = decode_interleaved(&raw, input_format)?;
            if !pcm.len().is_multiple_of(FRAME_SAMPLES) {
                return Err(invalid_request(format!(
                    "PCM must contain a multiple of {FRAME_SAMPLES} stereo frames"
                )));
            }
            let mut encoder = OpusFrameEncoder::new(quality)
                .map_err(|error| HostCallError::new("source_error", error.to_string()))?;
            let mut packets = Vec::new();
            for chunk in pcm.channels[0].chunks(FRAME_SAMPLES) {
                let mut frame = PcmBuffer::with_capacity(FRAME_SAMPLES);
                frame.channels[0].extend_from_slice(chunk);
                let start = packets.len() * FRAME_SAMPLES;
                let end = start + chunk.len();
                frame.channels[1].extend_from_slice(&pcm.channels[1][start..end]);
                let packet = encoder
                    .encode_pcm(&frame)
                    .map_err(|error| HostCallError::new("source_error", error.to_string()))?;
                packets.push(packet);
            }
            let count = packets.len();
            Ok::<_, HostCallError>((packets, count))
        })
        .await
        .map_err(|error| {
            HostCallError::new("internal", format!("audio encode task failed: {error}"))
        })??;
        let encoded: Vec<String> = packets
            .iter()
            .map(|packet| STANDARD.encode(packet))
            .collect();
        let bytes: usize = packets.iter().map(Vec::len).sum();
        Ok(json!({
            "packets": encoded,
            "frames": frame_count,
            "bytes": bytes,
            "sampleRate": SAMPLE_RATE,
            "channels": CHANNELS,
            "frameSamples": FRAME_SAMPLES,
            "frameDurationMs": FRAME_DURATION_MS,
        }))
    }
}

fn invalid_request(message: impl Into<String>) -> HostCallError {
    HostCallError::new("invalid_request", message)
}

fn ensure_stream_allowed(
    caller: &str,
    policy: &StreamPolicy,
    url: &str,
) -> Result<(), HostCallError> {
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Ok(());
    }
    policy.denied_host(url).map_or(Ok(()), |host| {
        Err(HostCallError::new(
            "forbidden",
            format!("plugin `{caller}` may not stream from {host} (see [plugins.{caller}.host])"),
        ))
    })
}

fn not_found(message: impl Into<String>) -> HostCallError {
    HostCallError::new("not_found", message)
}

fn required_str<'a>(params: &'a Value, key: &str) -> Result<&'a str, HostCallError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid_request(format!("`{key}` must be a non-empty string")))
}

fn optional_string(params: &Value, key: &str) -> Result<Option<String>, HostCallError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(invalid_request(format!("`{key}` must be a string"))),
    }
}

fn optional_u64(params: &Value, key: &str) -> Result<Option<u64>, HostCallError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| invalid_request(format!("`{key}` must be a non-negative integer"))),
    }
}

fn required_u64(params: &Value, key: &str) -> Result<u64, HostCallError> {
    params
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_request(format!("`{key}` must be a non-negative integer")))
}

fn optional_bool(params: &Value, key: &str) -> Result<Option<bool>, HostCallError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_bool()
            .map(Some)
            .ok_or_else(|| invalid_request(format!("`{key}` must be a boolean"))),
    }
}

fn parse_filters(params: &Value) -> Result<Filters, HostCallError> {
    match params.get("filters") {
        None | Some(Value::Null) => Ok(Filters::default()),
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|error| invalid_request(format!("invalid filters: {error}"))),
    }
}

fn parse_optional_filters(params: &Value) -> Result<Option<Filters>, HostCallError> {
    match params.get("filters") {
        None => Ok(None),
        Some(Value::Null) => Ok(Some(Filters::default())),
        Some(value) => serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|error| invalid_request(format!("invalid filters: {error}"))),
    }
}

fn parse_headers(params: &Value) -> Result<Vec<(String, String)>, HostCallError> {
    match params.get("headers") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Object(map)) => map
            .iter()
            .map(|(name, value)| {
                value
                    .as_str()
                    .map(|value| (name.clone(), value.to_string()))
                    .ok_or_else(|| invalid_request("header values must be strings"))
            })
            .collect(),
        Some(_) => Err(invalid_request("`headers` must be an object")),
    }
}

fn hint_from_url(url: &str) -> Option<String> {
    let parsed = reqwest::Url::parse(url).ok()?;
    let name = parsed.path_segments()?.next_back()?;
    let (_, ext) = name.rsplit_once('.')?;
    (!ext.is_empty()).then(|| ext.to_ascii_lowercase())
}

const fn max_base64_len(decoded_bytes: usize) -> usize {
    decoded_bytes.div_ceil(3).saturating_mul(4)
}

fn decode_base64_param(params: &Value) -> Result<Vec<u8>, HostCallError> {
    let raw = params
        .get("pcmBase64")
        .or_else(|| params.get("bytesBase64"))
        .or_else(|| params.get("data"))
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid_request("`pcmBase64` is required"))?;
    if raw.len() > max_base64_len(MAX_PROCESS_PCM_BYTES) {
        return Err(invalid_request(format!(
            "PCM payload exceeds {MAX_PROCESS_PCM_BYTES} bytes"
        )));
    }
    STANDARD
        .decode(raw)
        .map_err(|error| invalid_request(format!("invalid base64 PCM: {error}")))
}

fn decode_interleaved(bytes: &[u8], format: PcmFormat) -> Result<PcmBuffer, HostCallError> {
    let sample_size = format.sample_bytes();
    let frame_bytes = CHANNELS * sample_size;
    if !bytes.len().is_multiple_of(frame_bytes) {
        return Err(invalid_request(format!(
            "PCM byte length must be a multiple of {frame_bytes}"
        )));
    }
    let frames = bytes.len() / frame_bytes;
    let mut pcm = PcmBuffer::with_capacity(frames);
    for frame in bytes.chunks_exact(frame_bytes) {
        let (left, right) = match format {
            PcmFormat::S16Le => (
                f32::from(i16::from_le_bytes([frame[0], frame[1]])) / 32_768.0,
                f32::from(i16::from_le_bytes([frame[2], frame[3]])) / 32_768.0,
            ),
            PcmFormat::F32Le => (
                f32::from_le_bytes([frame[0], frame[1], frame[2], frame[3]]),
                f32::from_le_bytes([frame[4], frame[5], frame[6], frame[7]]),
            ),
            PcmFormat::Opus => return Err(invalid_request("`opus` is not a PCM format")),
        };
        pcm.channels[0].push(if left.is_finite() { left } else { 0.0 });
        pcm.channels[1].push(if right.is_finite() { right } else { 0.0 });
    }
    Ok(pcm)
}

fn process_pcm(
    raw: &[u8],
    input_format: PcmFormat,
    output_format: PcmFormat,
    filters: Filters,
    flush: bool,
    dsp: &HashMap<String, Arc<dyn DspPluginFactory>>,
) -> Result<(Vec<u8>, usize), HostCallError> {
    let input = decode_interleaved(raw, input_format)?;
    let mut chain = FilterChain::from_protocol(filters, dsp);
    let mut pending = PcmBuffer::with_capacity(FRAME_SAMPLES * 2);
    let mut offset = 0usize;
    while offset < input.len() {
        let take = FRAME_SAMPLES.min(input.len() - offset);
        let mut frame = PcmBuffer::with_capacity(take);
        frame.channels[0].extend_from_slice(&input.channels[0][offset..offset + take]);
        frame.channels[1].extend_from_slice(&input.channels[1][offset..offset + take]);
        chain.process_input(&mut frame.channels, 0, take, &mut pending);
        offset += take;
    }
    if flush {
        chain.flush(&mut pending);
    }
    let total = pending.len();
    let mut offset = 0usize;
    while offset < total {
        let take = FRAME_SAMPLES.min(total - offset);
        chain.process_output(&mut pending.channels, offset, take);
        offset += take;
    }
    let output_bytes = total
        .checked_mul(CHANNELS)
        .and_then(|value| value.checked_mul(output_format.sample_bytes()))
        .ok_or_else(|| invalid_request("processed audio is too large"))?;
    if output_bytes > MAX_OUTPUT_PCM_BYTES {
        return Err(invalid_request(format!(
            "processed audio exceeds {MAX_OUTPUT_PCM_BYTES} bytes; stream long audio with audio.open/audio.read"
        )));
    }
    let mut output = Vec::with_capacity(output_bytes);
    append_interleaved(&pending, output_format, &mut output);
    Ok((output, total))
}

fn append_interleaved(pcm: &PcmBuffer, format: PcmFormat, out: &mut Vec<u8>) {
    let [left, right] = &pcm.channels;
    for (&left, &right) in left.iter().zip(right.iter()) {
        for sample in [left, right] {
            let sample = if sample.is_finite() { sample } else { 0.0 };
            match format {
                PcmFormat::S16Le => out.extend_from_slice(&sample_to_i16(sample).to_le_bytes()),
                PcmFormat::F32Le => out.extend_from_slice(&sample.to_le_bytes()),
                PcmFormat::Opus => {}
            }
        }
    }
}

fn encode_frames(frames: &[PcmBuffer], format: PcmFormat) -> Vec<u8> {
    let sample_bytes = format.sample_bytes();
    let capacity = frames
        .iter()
        .map(|frame| frame.len().saturating_mul(CHANNELS * sample_bytes))
        .sum();
    let mut out = Vec::with_capacity(capacity);
    for frame in frames {
        append_interleaved(frame, format, &mut out);
    }
    out
}

fn encode_opus_frames(frames: &[PcmBuffer], quality: u8) -> Result<Vec<Vec<u8>>, AudioDecodeError> {
    if frames.is_empty() {
        return Ok(Vec::new());
    }
    let mut encoder = OpusFrameEncoder::new(quality)?;
    frames
        .iter()
        .map(|frame| {
            if frame.len() == FRAME_SAMPLES {
                return encoder.encode_pcm(frame);
            }
            let mut padded = PcmBuffer::with_capacity(FRAME_SAMPLES);
            for (channel, source) in frame.channels.iter().enumerate() {
                let mut samples = source.clone();
                samples.resize(FRAME_SAMPLES, 0.0);
                padded.channels[channel] = samples;
            }
            encoder.encode_pcm(&padded)
        })
        .collect()
}

fn sample_to_i16(sample: f32) -> i16 {
    if !sample.is_finite() {
        return 0;
    }
    let scaled = (sample.clamp(-1.0, 1.0) * 32_767.0).round();
    let rounded = f32_to_i32(scaled);
    i16::try_from(rounded).unwrap_or(if rounded < 0 { i16::MIN } else { i16::MAX })
}

fn f32_to_i32(value: f32) -> i32 {
    if !value.is_finite() || value.abs() < 0.5 {
        return 0;
    }
    let bits = value.to_bits();
    let negative = (bits >> 31) != 0;
    let exponent_bits = (bits >> 23) & 0xFF;
    if exponent_bits == 0 {
        return 0;
    }
    let exponent = i32::try_from(exponent_bits).unwrap_or(127) - 127;
    if exponent < 0 {
        return 0;
    }
    let mantissa = (bits & 0x007F_FFFF) | 0x0080_0000;
    let magnitude = if exponent >= 23 {
        let shift = u32::try_from(exponent - 23).unwrap_or(0);
        mantissa.checked_shl(shift).unwrap_or(u32::MAX)
    } else {
        let shift = u32::try_from(23 - exponent).unwrap_or(23);
        mantissa >> shift
    };
    let magnitude = i32::try_from(magnitude).unwrap_or(i32::MAX);
    if negative { -magnitude } else { magnitude }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Seek, SeekFrom};

    fn test_wav(duration_ms: u32, sample_value: i16) -> Vec<u8> {
        let sample_rate = 48_000_u32;
        let num_samples = sample_rate * duration_ms / 1000;
        let data_size = num_samples * 4;
        let mut buf = Vec::new();
        buf.extend_from_slice(b"RIFF");
        buf.extend_from_slice(&(36 + data_size).to_le_bytes());
        buf.extend_from_slice(b"WAVEfmt ");
        buf.extend_from_slice(&16_u32.to_le_bytes());
        buf.extend_from_slice(&1_u16.to_le_bytes());
        buf.extend_from_slice(&2_u16.to_le_bytes());
        buf.extend_from_slice(&sample_rate.to_le_bytes());
        buf.extend_from_slice(&(sample_rate * 4).to_le_bytes());
        buf.extend_from_slice(&4_u16.to_le_bytes());
        buf.extend_from_slice(&16_u16.to_le_bytes());
        buf.extend_from_slice(b"data");
        buf.extend_from_slice(&data_size.to_le_bytes());
        for _ in 0..num_samples {
            buf.extend_from_slice(&sample_value.to_le_bytes());
            buf.extend_from_slice(&sample_value.to_le_bytes());
        }
        buf
    }

    fn wav_base64(duration_ms: u32, sample_value: i16) -> String {
        STANDARD.encode(test_wav(duration_ms, sample_value))
    }

    fn decode_base64(value: &Value) -> Vec<u8> {
        STANDARD.decode(value.as_str().unwrap()).unwrap()
    }

    struct NonSeekableSource {
        inner: Cursor<Vec<u8>>,
    }

    impl Read for NonSeekableSource {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.inner.read(buf)
        }
    }

    impl Seek for NonSeekableSource {
        fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
            self.inner.seek(pos)
        }
    }

    impl MediaSource for NonSeekableSource {
        fn is_seekable(&self) -> bool {
            false
        }

        fn byte_len(&self) -> Option<u64> {
            Some(self.inner.get_ref().len() as u64)
        }
    }

    #[test]
    fn pcm_s16_conversion_handles_extremes_and_rounds() {
        assert_eq!(sample_to_i16(0.0), 0);
        assert_eq!(sample_to_i16(1.0), 32_767);
        assert_eq!(sample_to_i16(-1.0), -32_767);
        assert_eq!(sample_to_i16(2.0), 32_767);
        assert_eq!(sample_to_i16(-2.0), -32_767);
        assert_eq!(sample_to_i16(f32::NAN), 0);
        assert_eq!(sample_to_i16(0.5), 16_384);
    }

    #[tokio::test]
    async fn audio_open_end_limit_and_volume_filter_are_applied() {
        let host = AudioHost::default();
        let opened = host
            .open(
                "plugin",
                None,
                &StreamPolicy::default(),
                &json!({
                    "bytesBase64": wav_base64(200, 1000),
                    "hintExt": "wav",
                    "endMs": 100,
                    "filters": { "volume": 0.5 }
                }),
            )
            .await
            .unwrap();
        let id = opened["id"].as_str().unwrap();
        let read = host
            .read(
                "plugin",
                &json!({ "id": id, "frames": 10, "format": "s16le" }),
            )
            .await
            .unwrap();
        assert_eq!(read["frames"], 5);
        assert_eq!(read["eof"], true);
        assert_eq!(read["positionMs"], 0);
        assert_eq!(read["nextPositionMs"], 100);
        let bytes = decode_base64(&read["data"]);
        assert_eq!(bytes.len(), 5 * FRAME_SAMPLES * 4);
        let left = i16::from_le_bytes([bytes[0], bytes[1]]);
        assert!((left - 500).abs() <= 1, "filtered sample = {left}");
    }

    #[tokio::test]
    async fn audio_open_timescale_changes_output_length() {
        let host = AudioHost::default();
        let opened = host
            .open(
                "plugin",
                None,
                &StreamPolicy::default(),
                &json!({
                    "bytesBase64": wav_base64(200, 1000),
                    "hintExt": "wav",
                    "filters": { "timescale": { "speed": 2.0, "pitch": 1.0, "rate": 1.0 } }
                }),
            )
            .await
            .unwrap();
        assert_eq!(opened["durationMs"], 200);
        let id = opened["id"].as_str().unwrap();
        let read = host
            .read(
                "plugin",
                &json!({ "id": id, "frames": 20, "format": "s16le" }),
            )
            .await
            .unwrap();
        let frames = read["frames"].as_u64().unwrap();
        assert!(
            frames > 0 && frames < 10,
            "timescale output frames = {frames}"
        );
        assert_eq!(read["eof"], true);
        assert_eq!(
            decode_base64(&read["data"]).len(),
            usize::try_from(frames).unwrap() * FRAME_SAMPLES * 4
        );
    }

    #[tokio::test]
    async fn non_seekable_session_rejects_seek_requests() {
        let host = AudioHost::default();
        let wav = test_wav(100, 0);
        let decoder = open_decoder(
            Box::new(NonSeekableSource {
                inner: Cursor::new(wav),
            }),
            Some("wav"),
            None,
            Vec::new(),
            None,
        )
        .unwrap();
        assert!(!decoder.is_seekable());
        let session = AudioSession::new(
            decoder,
            Filters::default(),
            Arc::new(HashMap::new()),
            0,
            None,
        );
        host.sessions.lock().insert(
            "non-seek".to_string(),
            AudioSessionEntry {
                owner: "plugin".to_string(),
                last_used: Instant::now(),
                session: Arc::new(Mutex::new(session)),
            },
        );
        let error = host
            .seek("plugin", &json!({ "id": "non-seek", "positionMs": 50 }))
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_request");
        assert_eq!(error.message, "audio stream is not seekable");
    }

    #[test]
    fn oversized_base64_is_rejected_before_decoding() {
        assert_eq!(max_base64_len(0), 0);
        assert_eq!(max_base64_len(1), 4);
        assert_eq!(max_base64_len(3), 4);
        assert_eq!(max_base64_len(4), 8);
        let oversized = "A".repeat(max_base64_len(MAX_PROCESS_PCM_BYTES) + 1);
        let error = decode_base64_param(&json!({ "pcmBase64": oversized })).unwrap_err();
        assert_eq!(error.code, "invalid_request");
        assert!(error.message.contains("exceeds"));
    }

    #[tokio::test]
    async fn audio_sessions_are_capped_and_pruned() {
        let host = AudioHost::default();
        let wav = wav_base64(20, 0);
        for _ in 0..MAX_SESSIONS_PER_PLUGIN {
            host.open(
                "plugin",
                None,
                &StreamPolicy::default(),
                &json!({ "bytesBase64": wav, "hintExt": "wav" }),
            )
            .await
            .unwrap();
        }
        let error = host
            .open(
                "plugin",
                None,
                &StreamPolicy::default(),
                &json!({ "bytesBase64": wav, "hintExt": "wav" }),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "unavailable");
        assert_eq!(
            host.list("plugin").as_array().unwrap().len(),
            MAX_SESSIONS_PER_PLUGIN
        );
        let future = Instant::now() + SESSION_IDLE_TTL + Duration::from_secs(1);
        let empty = {
            let mut sessions = host.sessions.lock();
            AudioHost::prune_sessions(&mut sessions, future);
            sessions.is_empty()
        };
        assert!(empty);
    }
}
