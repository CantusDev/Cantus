use crate::audio_host::AudioHost;
use crate::ipc_client::StreamPolicy;
use async_trait::async_trait;
use base64::Engine as _;
use cantus_audio::DspPluginFactory;
use cantus_protocol::{DecodedTrackData, LoadResult, SearchType};
use cantus_sources::{OpenedAudioStream, SourceManagerRegistry};
use parking_lot::RwLock;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use tracing::warn;

const DEFAULT_HOST_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const MAX_HOST_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(Debug, Clone)]
pub struct HostCallError {
    pub code: &'static str,
    pub message: String,
}

impl HostCallError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// Node-side host functions beyond source lookups. Implemented by the binary so
/// this crate stays independent of `AppState`.
#[async_trait]
pub trait CoreHostApi: Send + Sync {
    async fn call(&self, function: &str, params: Value) -> Result<Value, HostCallError>;
}

#[derive(Debug, Clone)]
struct HostFunctionPolicy {
    allow: Vec<String>,
    deny: Vec<String>,
    stream_policy: StreamPolicy,
}

impl Default for HostFunctionPolicy {
    fn default() -> Self {
        Self {
            allow: vec!["*".to_string()],
            deny: Vec::new(),
            stream_policy: StreamPolicy::default(),
        }
    }
}

impl HostFunctionPolicy {
    fn from_config(config: Option<&Value>) -> Self {
        let host = config.and_then(|value| value.get("host"));
        let read = |key: &str| {
            host.and_then(|value| value.get(key)).map(|value| {
                value.as_array().map_or_default(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::trim)
                        .filter(|item| !item.is_empty())
                        .map(str::to_string)
                        .collect::<Vec<_>>()
                })
            })
        };
        Self {
            allow: read("allowHostFunctions").unwrap_or_else(|| vec!["*".to_string()]),
            deny: read("denyHostFunctions").unwrap_or_default(),
            stream_policy: StreamPolicy::from_config(config),
        }
    }

    fn allows(&self, function: &str) -> bool {
        if self
            .deny
            .iter()
            .any(|pattern| matches_function(pattern, function))
        {
            return false;
        }
        self.allow
            .iter()
            .any(|pattern| matches_function(pattern, function))
    }
}

fn matches_function(pattern: &str, function: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    pattern.strip_suffix('*').map_or_else(
        || pattern == function,
        |prefix| function.starts_with(prefix),
    )
}

#[derive(Default)]
pub struct HostBridge {
    sources: OnceLock<Arc<SourceManagerRegistry>>,
    core: OnceLock<Arc<dyn CoreHostApi>>,
    audio: AudioHost,
    policies: RwLock<HashMap<String, HostFunctionPolicy>>,
}

impl HostBridge {
    pub fn set_sources(&self, sources: Arc<SourceManagerRegistry>) {
        let _ = self.sources.set(sources);
    }

    pub fn set_core_api(&self, core: Arc<dyn CoreHostApi>) {
        let _ = self.core.set(core);
    }

    pub fn set_http_client(&self, client: reqwest::Client) {
        self.audio.set_http_client(client);
    }

    pub fn set_dsp_factories(&self, factories: Arc<HashMap<String, Arc<dyn DspPluginFactory>>>) {
        self.audio.set_dsp_factories(factories);
    }

    pub fn release_plugin(&self, plugin: &str) {
        self.audio.release_plugin(plugin);
    }

    pub fn configure_plugin(&self, plugin: &str, config: Option<&Value>) {
        self.policies
            .write()
            .insert(plugin.to_string(), HostFunctionPolicy::from_config(config));
    }

    fn allowed(&self, caller: &str, function: &str) -> bool {
        let policies = self.policies.read();
        policies
            .get(caller)
            .is_none_or(|policy| policy.allows(function))
    }

    fn stream_policy(&self, caller: &str) -> StreamPolicy {
        self.policies
            .read()
            .get(caller)
            .map_or_else(StreamPolicy::default, |policy| policy.stream_policy.clone())
    }

    /// Dispatches a host function call from a plugin. `caller` names the calling plugin so source
    /// lookups skip that plugin's own providers and cannot recurse.
    ///
    /// # Errors
    /// Returns [`HostCallError`] when the function is forbidden, unknown, the host is not
    /// initialized, or the arguments or upstream source call fail.
    pub async fn call(
        &self,
        caller: &str,
        function: &str,
        params: Value,
    ) -> Result<Value, HostCallError> {
        if !self.allowed(caller, function) {
            return Err(HostCallError::new(
                "forbidden",
                format!("host function `{function}` is not allowed for plugin `{caller}`"),
            ));
        }
        match function {
            "sources.load_item"
            | "sources.load_search"
            | "sources.load_lyrics"
            | "sources.open_stream"
            | "sources.open_stream_bytes" => self.call_sources(caller, function, params).await,
            other if other.starts_with("audio.") => self.call_audio(caller, other, params).await,
            other if other.starts_with("sessions.") || other.starts_with("players.") => {
                let Some(core) = self.core.get() else {
                    return Err(HostCallError::new(
                        "unsupported",
                        "core host functions are not initialized",
                    ));
                };
                core.call(other, params).await
            }
            other => Err(HostCallError::new(
                "unknown_method",
                format!("unknown host function `{other}`"),
            )),
        }
    }

    async fn call_sources(
        &self,
        caller: &str,
        function: &str,
        params: Value,
    ) -> Result<Value, HostCallError> {
        let Some(sources) = self.sources.get() else {
            return Err(HostCallError::new(
                "unsupported",
                "host source functions are not initialized",
            ));
        };
        let exclude = (!caller.is_empty()).then_some(caller);
        let policy = self.stream_policy(caller);
        match function {
            "sources.load_item" => load_item(sources, &params, exclude).await,
            "sources.load_search" => load_search(sources, &params, exclude).await,
            "sources.load_lyrics" => load_lyrics(sources, &params, exclude).await,
            "sources.open_stream" => open_stream(sources, &params, exclude, caller, &policy).await,
            "sources.open_stream_bytes" => {
                open_stream_bytes(sources, &params, exclude, caller, &policy).await
            }
            other => Err(HostCallError::new(
                "unknown_method",
                format!("unknown host function `{other}`"),
            )),
        }
    }

    async fn call_audio(
        &self,
        caller: &str,
        function: &str,
        params: Value,
    ) -> Result<Value, HostCallError> {
        let sources = self.sources.get().cloned();
        let policy = self.stream_policy(caller);
        self.audio
            .call(caller, sources.as_deref(), &policy, function, &params)
            .await
    }
}

pub(crate) fn parse_timeout(params: &Value) -> std::time::Duration {
    params
        .get("timeoutMs")
        .and_then(Value::as_u64)
        .map_or(DEFAULT_HOST_CALL_TIMEOUT, |millis| {
            std::time::Duration::from_millis(millis)
                .clamp(std::time::Duration::from_millis(1), MAX_HOST_CALL_TIMEOUT)
        })
}

fn required_str<'a>(params: &'a Value, key: &str) -> Result<&'a str, HostCallError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| HostCallError::new("invalid_request", format!("`{key}` is required")))
}

fn encoded_track(params: &Value) -> Result<DecodedTrackData, HostCallError> {
    let encoded = params
        .get("track")
        .or_else(|| params.get("encoded"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| HostCallError::new("invalid_request", "`track` is required"))?;
    DecodedTrackData::decode_base64(encoded)
        .map_err(|error| HostCallError::new("invalid_request", error.to_string()))
}

fn to_json<T: serde::Serialize>(value: &T) -> Result<Value, HostCallError> {
    serde_json::to_value(value)
        .map_err(|error| HostCallError::new("internal", format!("serialize result: {error}")))
}

async fn load_item(
    sources: &SourceManagerRegistry,
    params: &Value,
    exclude: Option<&str>,
) -> Result<Value, HostCallError> {
    let identifier = required_str(params, "identifier")?;
    let result = sources.load_item_excluding(identifier, exclude).await;
    if let LoadResult::Error(exception) = &result {
        warn!(
            target: "cantus::plugin",
            error = ?exception.message,
            "host sources.load_item returned an error result"
        );
    }
    to_json(&result)
}

async fn load_search(
    sources: &SourceManagerRegistry,
    params: &Value,
    exclude: Option<&str>,
) -> Result<Value, HostCallError> {
    let query = required_str(params, "query")?;
    let types: Vec<SearchType> =
        params
            .get("types")
            .and_then(Value::as_array)
            .map_or_else(Vec::new, |items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .filter_map(SearchType::from_name)
                    .collect()
            });
    sources
        .load_search_excluding(query, &types, exclude)
        .await
        .map(|result| json!(result))
        .map_err(|error| HostCallError::new("source_error", error.to_string()))
}

async fn load_lyrics(
    sources: &SourceManagerRegistry,
    params: &Value,
    exclude: Option<&str>,
) -> Result<Value, HostCallError> {
    let track = encoded_track(params)?;
    let skip_track_source = params
        .get("skipTrackSource")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    sources
        .load_lyrics_excluding(&track, skip_track_source, exclude)
        .await
        .map(|lyrics| json!(lyrics))
        .map_err(|error| HostCallError::new("source_error", error.to_string()))
}

fn ensure_stream_url_allowed(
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

async fn open_stream(
    sources: &SourceManagerRegistry,
    params: &Value,
    exclude: Option<&str>,
    caller: &str,
    policy: &StreamPolicy,
) -> Result<Value, HostCallError> {
    let track = encoded_track(params)?;
    if track.source_name == "http" {
        let target = track.uri.as_deref().unwrap_or(&track.identifier);
        ensure_stream_url_allowed(caller, policy, target)?;
    }
    let stream = sources
        .open_stream_excluding(&track, exclude)
        .await
        .map_err(|error| HostCallError::new("source_error", error.to_string()))?;
    let Some(url) = stream.url else {
        return Err(HostCallError::new(
            "unsupported",
            "opened stream is not URL-backed",
        ));
    };
    ensure_stream_url_allowed(caller, policy, &url)?;
    let headers: serde_json::Map<String, Value> = stream
        .headers
        .into_iter()
        .map(|(name, value)| (name, Value::String(value)))
        .collect();
    Ok(json!({
        "url": url,
        "headers": headers,
        "hintExt": stream.hint_ext,
    }))
}

async fn open_stream_bytes(
    sources: &SourceManagerRegistry,
    params: &Value,
    exclude: Option<&str>,
    caller: &str,
    policy: &StreamPolicy,
) -> Result<Value, HostCallError> {
    let track = encoded_track(params)?;
    if track.source_name == "http" {
        let target = track.uri.as_deref().unwrap_or(&track.identifier);
        ensure_stream_url_allowed(caller, policy, target)?;
    }
    let max_bytes = params
        .get("maxBytes")
        .and_then(Value::as_u64)
        .unwrap_or(4 * 1024 * 1024);
    if max_bytes == 0 || max_bytes > 8 * 1024 * 1024 {
        return Err(HostCallError::new(
            "invalid_request",
            "`maxBytes` must be between 1 and 8388608",
        ));
    }
    let OpenedAudioStream {
        source,
        hint_ext,
        url,
        headers,
    } = sources
        .open_stream_excluding(&track, exclude)
        .await
        .map_err(|error| HostCallError::new("source_error", error.to_string()))?;
    if let Some(url) = &url {
        ensure_stream_url_allowed(caller, policy, url)?;
    }
    let limit = usize::try_from(max_bytes).unwrap_or(usize::MAX);
    let bytes = tokio::task::spawn_blocking(move || {
        use std::io::Read as _;
        let take = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
        let mut reader = std::io::Read::take(source, take);
        let mut buffer = Vec::new();
        reader
            .read_to_end(&mut buffer)
            .map_err(|error| HostCallError::new("source_error", error.to_string()))?;
        if buffer.len() > limit {
            return Err(HostCallError::new(
                "invalid_request",
                format!("stream exceeds maxBytes ({limit})"),
            ));
        }
        Ok::<_, HostCallError>(buffer)
    })
    .await
    .map_err(|error| {
        HostCallError::new("internal", format!("stream read task failed: {error}"))
    })??;
    let headers: serde_json::Map<String, Value> = headers
        .into_iter()
        .map(|(name, value)| (name, Value::String(value)))
        .collect();
    Ok(json!({
        "bytesBase64": base64::engine::general_purpose::STANDARD.encode(&bytes),
        "byteLength": bytes.len(),
        "hintExt": hint_ext,
        "url": url,
        "headers": headers,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use cantus_protocol::LoadResult;
    use cantus_sources::{OpenedAudioStream, SourceError, SourceManager};

    struct FakeSource;

    #[async_trait]
    impl SourceManager for FakeSource {
        fn source_name(&self) -> &'static str {
            "fake"
        }

        async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
            if identifier == "empty" {
                Ok(None)
            } else {
                Err(SourceError::Internal("boom".into()))
            }
        }

        async fn open_stream(
            &self,
            _track: &DecodedTrackData,
        ) -> Result<OpenedAudioStream, SourceError> {
            Err(SourceError::Internal("unused".into()))
        }
    }

    #[tokio::test]
    async fn source_functions_are_exposed_and_unknown_function_errors() {
        let mut registry = SourceManagerRegistry::new();
        registry.register(Arc::new(FakeSource));
        let bridge = HostBridge::default();
        bridge.set_sources(Arc::new(registry));

        let result = bridge
            .call(
                "test-plugin",
                "sources.load_item",
                json!({ "identifier": "empty" }),
            )
            .await
            .unwrap();
        assert_eq!(result["loadType"], "empty");

        let error = bridge
            .call("test-plugin", "sources.nope", json!({}))
            .await
            .unwrap_err();
        assert_eq!(error.code, "unknown_method");
    }

    struct ByteSource;

    #[async_trait]
    impl SourceManager for ByteSource {
        fn source_name(&self) -> &'static str {
            "bytestest"
        }

        async fn load_item(&self, _identifier: &str) -> Result<Option<LoadResult>, SourceError> {
            Ok(None)
        }

        async fn open_stream(
            &self,
            _track: &DecodedTrackData,
        ) -> Result<OpenedAudioStream, SourceError> {
            Ok(OpenedAudioStream {
                source: Box::new(std::io::Cursor::new(b"audio-bytes".to_vec())),
                hint_ext: Some("wav".to_string()),
                url: None,
                headers: vec![("X-Test".to_string(), "yes".to_string())],
            })
        }
    }

    #[tokio::test]
    async fn open_stream_bytes_reads_and_limits_non_url_sources() {
        let mut registry = SourceManagerRegistry::new();
        registry.register(Arc::new(ByteSource));
        let bridge = HostBridge::default();
        bridge.set_sources(Arc::new(registry));
        let track = DecodedTrackData {
            version: 1,
            title: "bytes".to_string(),
            author: "author".to_string(),
            length: 1000,
            identifier: "id".to_string(),
            is_stream: false,
            uri: None,
            artwork_url: None,
            isrc: None,
            source_name: "bytestest".to_string(),
            source_details: Vec::new(),
            position: 0,
        }
        .encode_base64()
        .unwrap();
        let result = bridge
            .call(
                "test-plugin",
                "sources.open_stream_bytes",
                json!({ "track": track, "maxBytes": 64 }),
            )
            .await
            .unwrap();
        assert_eq!(result["byteLength"], 11);
        assert_eq!(result["hintExt"], "wav");
        assert_eq!(
            decode_base64(&result["bytesBase64"]),
            b"audio-bytes".to_vec()
        );
        let error = bridge
            .call(
                "test-plugin",
                "sources.open_stream_bytes",
                json!({ "track": track, "maxBytes": 1 }),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_request");
    }

    struct FakeCore;

    #[async_trait]
    impl CoreHostApi for FakeCore {
        async fn call(&self, function: &str, params: Value) -> Result<Value, HostCallError> {
            Ok(json!({ "function": function, "params": params }))
        }
    }

    fn test_wav(duration_ms: u32) -> Vec<u8> {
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
        for index in 0..num_samples {
            let sample = i16::try_from(index % 1000).unwrap();
            buf.extend_from_slice(&sample.to_le_bytes());
            buf.extend_from_slice(&sample.to_le_bytes());
        }
        buf
    }

    fn decode_base64(value: &Value) -> Vec<u8> {
        base64::engine::general_purpose::STANDARD
            .decode(value.as_str().unwrap())
            .unwrap()
    }

    #[tokio::test]
    async fn audio_host_decodes_seeks_processes_and_closes_sessions() {
        let bridge = HostBridge::default();
        let wav = base64::engine::general_purpose::STANDARD.encode(test_wav(200));
        let opened = bridge
            .call(
                "audio-plugin",
                "audio.open",
                json!({ "bytesBase64": wav, "hintExt": "wav" }),
            )
            .await
            .unwrap();
        assert_eq!(opened["sampleRate"], 48_000);
        assert_eq!(opened["channels"], 2);
        assert_eq!(opened["frameSamples"], 960);
        assert_eq!(opened["frameDurationMs"], 20);
        let id = opened["id"].as_str().unwrap().to_string();

        let first = bridge
            .call(
                "audio-plugin",
                "audio.read",
                json!({ "id": id, "frames": 1, "format": "s16le" }),
            )
            .await
            .unwrap();
        assert_eq!(first["frames"], 1);
        assert_eq!(first["eof"], false);
        assert_eq!(first["positionMs"], 0);
        assert_eq!(first["nextPositionMs"], 20);
        assert_eq!(decode_base64(&first["data"]).len(), 960 * 2 * 2);

        let sought = bridge
            .call(
                "audio-plugin",
                "audio.seek",
                json!({ "id": id, "positionMs": 100 }),
            )
            .await
            .unwrap();
        assert_eq!(sought["positionMs"], 100);

        let rest = bridge
            .call(
                "audio-plugin",
                "audio.read",
                json!({ "id": id, "frames": 20, "format": "s16le" }),
            )
            .await
            .unwrap();
        assert_eq!(rest["eof"], true);
        assert!(rest["frames"].as_u64().unwrap() >= 5);

        let listed = bridge
            .call("audio-plugin", "audio.list", json!({}))
            .await
            .unwrap();
        assert_eq!(listed.as_array().unwrap().len(), 1);

        let denied_owner = bridge
            .call("other-plugin", "audio.read", json!({ "id": id }))
            .await
            .unwrap_err();
        assert_eq!(denied_owner.code, "not_found");

        let closed = bridge
            .call("audio-plugin", "audio.close", json!({ "id": id }))
            .await
            .unwrap();
        assert_eq!(closed["closed"], true);
        let missing = bridge
            .call("audio-plugin", "audio.read", json!({ "id": id }))
            .await
            .unwrap_err();
        assert_eq!(missing.code, "not_found");
    }

    #[tokio::test]
    async fn audio_host_processes_pcm_and_encodes_opus() {
        let bridge = HostBridge::default();
        let mut pcm = Vec::new();
        for _ in 0..960 {
            pcm.extend_from_slice(&1000_i16.to_le_bytes());
            pcm.extend_from_slice(&1000_i16.to_le_bytes());
        }
        let encoded = base64::engine::general_purpose::STANDARD.encode(&pcm);
        let processed = bridge
            .call(
                "audio-plugin",
                "audio.process",
                json!({
                    "pcmBase64": encoded,
                    "format": "s16le",
                    "outputFormat": "s16le",
                    "filters": { "volume": 0.5 }
                }),
            )
            .await
            .unwrap();
        assert_eq!(processed["frames"], 960);
        let output = decode_base64(&processed["data"]);
        let left = i16::from_le_bytes([output[0], output[1]]);
        assert_eq!(left, 500);

        let opus = bridge
            .call(
                "audio-plugin",
                "audio.encode_opus",
                json!({ "pcmBase64": encoded, "format": "s16le", "quality": 5 }),
            )
            .await
            .unwrap();
        assert_eq!(opus["frames"], 1);
        assert_eq!(opus["packets"].as_array().unwrap().len(), 1);
        assert_ne!(decode_base64(&opus["packets"][0]).len(), 0);
    }

    #[tokio::test]
    async fn audio_policy_gates_functions_and_stream_hosts() {
        let bridge = HostBridge::default();
        bridge.configure_plugin(
            "restricted-audio",
            Some(&json!({
                "host": {
                    "allowHostFunctions": ["sources.*"],
                    "denyStreamHosts": ["example.com"]
                }
            })),
        );
        let denied = bridge
            .call("restricted-audio", "audio.read", json!({ "id": "x" }))
            .await
            .unwrap_err();
        assert_eq!(denied.code, "forbidden");

        bridge.configure_plugin(
            "stream-restricted",
            Some(&json!({ "host": { "denyStreamHosts": ["example.com"] } })),
        );
        let blocked = bridge
            .call(
                "stream-restricted",
                "audio.open",
                json!({ "url": "https://example.com/song.mp3" }),
            )
            .await
            .unwrap_err();
        assert_eq!(blocked.code, "forbidden");
    }

    #[tokio::test]
    async fn core_functions_dispatch_and_policies_gate_plugins() {
        let bridge = HostBridge::default();
        bridge.set_core_api(Arc::new(FakeCore));

        let result = bridge
            .call("test-plugin", "players.get", json!({ "guildId": "1" }))
            .await
            .unwrap();
        assert_eq!(result["function"], "players.get");
        assert_eq!(result["params"]["guildId"], "1");

        bridge.configure_plugin(
            "restricted",
            Some(&json!({
                "host": {
                    "allowHostFunctions": ["players.*"],
                    "denyHostFunctions": ["players.destroy"],
                }
            })),
        );
        let allowed = bridge
            .call("restricted", "players.get", json!({}))
            .await
            .unwrap();
        assert_eq!(allowed["function"], "players.get");

        let denied = bridge
            .call("restricted", "players.destroy", json!({}))
            .await
            .unwrap_err();
        assert_eq!(denied.code, "forbidden");

        let source_denied = bridge
            .call("restricted", "sources.load_item", json!({}))
            .await
            .unwrap_err();
        assert_eq!(source_denied.code, "forbidden");

        bridge.configure_plugin(
            "locked",
            Some(&json!({ "host": { "allowHostFunctions": [] } })),
        );
        let locked = bridge
            .call("locked", "players.get", json!({}))
            .await
            .unwrap_err();
        assert_eq!(locked.code, "forbidden");
    }
}
