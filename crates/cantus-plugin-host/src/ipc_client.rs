use async_trait::async_trait;
use cantus_plugin_api::proto::{HandshakeResponse, HttpRequest, HttpResponse};
use cantus_protocol::track_codec::TRACK_INFO_VERSION;
use cantus_protocol::{DecodedTrackData, LoadResult, Message, Track};
use cantus_sources::{OpenedAudioStream, SourceError, SourceManager, SourceManagerRegistry};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::Cursor;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;

#[derive(Debug, Error)]
pub enum PluginHostError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("TOML parse error: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("plugin error: {0}")]
    Plugin(String),
    #[error("DSP error: {0}")]
    Dsp(String),
}

pub struct IpcPluginHandle {
    pub name: String,
    pub handshake: HandshakeResponse,
    _child: Mutex<Child>,
    io: Mutex<(ChildStdin, BufReader<ChildStdout>)>,
}

impl IpcPluginHandle {
    /// Spawns an out-of-process IPC plugin and performs the initial handshake.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if spawning the child process or the handshake RPC fails.
    pub async fn spawn(
        name: &str,
        command: &[String],
        working_dir: &Path,
        env: &HashMap<String, String>,
        plugin_config: Option<&Value>,
    ) -> Result<Arc<Self>, PluginHostError> {
        let (prog, args) = command
            .split_first()
            .ok_or_else(|| PluginHostError::Plugin("empty plugin command".into()))?;

        let abs_workdir =
            std::fs::canonicalize(working_dir).unwrap_or_else(|_| working_dir.to_path_buf());
        let prog_path = Path::new(prog);
        let program = if prog_path.is_relative() && (prog.contains('/') || prog.contains('\\')) {
            abs_workdir.join(prog_path)
        } else {
            prog_path.to_path_buf()
        };

        let mut cmd = Command::new(program);
        cmd.args(args)
            .current_dir(working_dir)
            .envs(env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());

        let mut child = cmd.spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| PluginHostError::Plugin("missing child stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| PluginHostError::Plugin("missing child stdout".into()))?;

        let mut io = (stdin, BufReader::new(stdout));
        let handshake_req = json!({
            "method": "handshake",
            "params": { "config": plugin_config.cloned().unwrap_or(Value::Null) }
        });
        let resp = Self::rpc_call(&mut io, &handshake_req).await?;
        let handshake: HandshakeResponse = serde_json::from_value(resp)?;

        Ok(Arc::new(Self {
            name: name.to_string(),
            handshake,
            _child: Mutex::new(child),
            io: Mutex::new(io),
        }))
    }

    async fn rpc_call(
        io: &mut (ChildStdin, BufReader<ChildStdout>),
        req: &Value,
    ) -> Result<Value, PluginHostError> {
        let mut line = serde_json::to_string(req)?;
        line.push('\n');
        io.0.write_all(line.as_bytes()).await?;
        io.0.flush().await?;

        let mut resp_line = String::new();
        let n = io.1.read_line(&mut resp_line).await?;
        if n == 0 {
            return Err(PluginHostError::Plugin("plugin closed stdout".into()));
        }
        let val: Value = serde_json::from_str(&resp_line)?;
        if let Some(err) = val.get("error").and_then(|e| e.as_str()) {
            return Err(PluginHostError::Plugin(err.to_string()));
        }
        Ok(val.get("result").cloned().unwrap_or(Value::Null))
    }

    pub async fn on_event(&self, json_payload: String) {
        let req = json!({ "method": "on_event", "params": json_payload });
        let mut io = self.io.lock().await;
        let _ = Self::rpc_call(&mut io, &req).await;
    }

    /// Dispatches a serialized player or server event to the plugin.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if the RPC call fails.
    pub async fn dispatch_event(&self, message: &Message) -> Result<(), PluginHostError> {
        let req = json!({ "method": "on_event", "params": message });
        let mut io = self.io.lock().await;
        let _ = Self::rpc_call(&mut io, &req).await?;
        Ok(())
    }

    /// Forwards an HTTP request to the plugin's `handle_http` handler.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if the RPC call or response deserialization fails.
    pub async fn handle_http(&self, req: HttpRequest) -> Result<HttpResponse, PluginHostError> {
        let rpc_req = json!({ "method": "handle_http", "params": req });
        let mut io = self.io.lock().await;
        let resp = Self::rpc_call(&mut io, &rpc_req).await?;
        drop(io);
        Ok(serde_json::from_value(resp)?)
    }
}

pub struct IpcSourceManager {
    name: String,
    handle: Arc<IpcPluginHandle>,
    http: reqwest::Client,
    mirror_registry: Arc<OnceLock<Arc<SourceManagerRegistry>>>,
}

impl IpcSourceManager {
    #[must_use]
    pub fn new(
        name: String,
        handle: Arc<IpcPluginHandle>,
        mirror_registry: Arc<OnceLock<Arc<SourceManagerRegistry>>>,
    ) -> Self {
        Self {
            name,
            handle,
            http: reqwest::Client::new(),
            mirror_registry,
        }
    }
}

fn ensure_track_encoded(track: &mut Track) -> Result<(), SourceError> {
    if !track.encoded.trim().is_empty() {
        return Ok(());
    }
    let encoded = DecodedTrackData {
        version: TRACK_INFO_VERSION,
        title: track.info.title.clone(),
        author: track.info.author.clone(),
        length: track.info.length,
        identifier: track.info.identifier.clone(),
        is_stream: track.info.is_stream,
        uri: track.info.uri.clone(),
        artwork_url: track.info.artwork_url.clone(),
        isrc: track.info.isrc.clone(),
        source_name: track.info.source_name.clone(),
        source_details: Vec::new(),
        position: track.info.position,
    }
    .encode_base64()
    .map_err(|e| SourceError::Internal(e.to_string()))?;
    track.encoded = encoded;
    Ok(())
}

pub(crate) fn ensure_load_result_encoded(result: &mut LoadResult) -> Result<(), SourceError> {
    match result {
        LoadResult::Track(track) => ensure_track_encoded(track),
        LoadResult::Search(tracks) => tracks.iter_mut().try_for_each(ensure_track_encoded),
        LoadResult::Playlist(playlist) => {
            playlist.tracks.iter_mut().try_for_each(ensure_track_encoded)
        }
        LoadResult::Empty(_) | LoadResult::Error(_) => Ok(()),
    }
}

pub(crate) async fn fetch_audio_stream(
    http: &reqwest::Client,
    identifier: &str,
    resp: &Value,
) -> Result<OpenedAudioStream, SourceError> {
    let hint_ext = resp
        .get("hint_ext")
        .and_then(|v| v.as_str())
        .map(str::to_string);

    if let Some(b64) = resp.get("bytes_base64").and_then(|v| v.as_str()) {
        use base64::Engine as _;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .map_err(|e| SourceError::Internal(format!("invalid bytes_base64: {e}")))?;
        return Ok(OpenedAudioStream {
            source: Box::new(Cursor::new(bytes)),
            hint_ext,
        });
    }

    let url = resp
        .get("url")
        .and_then(|v| v.as_str())
        .ok_or_else(|| SourceError::Internal("plugin open_stream missing url".into()))?;

    let mut req = http.get(url);
    if let Some(hdrs) = resp.get("headers").and_then(|v| v.as_object()) {
        for (k, v) in hdrs {
            if let Some(val) = v.as_str() {
                req = req.header(k.as_str(), val);
            }
        }
    } else if url.contains("googlevideo.com") {
        req = req
            .header("Origin", "https://www.youtube.com")
            .header("Referer", "https://www.youtube.com/");
    }
    let mut http_resp = req
        .send()
        .await
        .map_err(|e| SourceError::Http(format!("stream request failed: {e}")))?;
    if http_resp.status() == reqwest::StatusCode::FORBIDDEN {
        let mut retry_req = http.get(url).header(reqwest::header::RANGE, "bytes=0-");
        if let Some(hdrs) = resp.get("headers").and_then(|v| v.as_object()) {
            for (k, v) in hdrs {
                if let Some(val) = v.as_str() {
                    retry_req = retry_req.header(k.as_str(), val);
                }
            }
        }
        if let Ok(r2) = retry_req.send().await {
            http_resp = r2;
        }
    }
    if !http_resp.status().is_success() {
        let status = http_resp.status();
        let err_body = http_resp.text().await.unwrap_or_default();
        let preview: String = err_body.chars().take(200).collect();
        tracing::error!(
            identifier = %identifier,
            status = %status,
            url_prefix = %url.chars().take(90).collect::<String>(),
            body_preview = %preview,
            "plugin stream HTTP failure"
        );
        return Err(SourceError::Http(format!("HTTP {status} ({preview})")));
    }
    let bytes = http_resp
        .bytes()
        .await
        .map_err(|e| SourceError::Http(e.to_string()))?;

    Ok(OpenedAudioStream {
        source: Box::new(Cursor::new(bytes.to_vec())),
        hint_ext,
    })
}

fn decoded_from_track(track: &Track) -> Result<DecodedTrackData, SourceError> {
    if !track.encoded.trim().is_empty() {
        return DecodedTrackData::decode_base64(&track.encoded)
            .map_err(|e| SourceError::Internal(e.to_string()));
    }
    Ok(DecodedTrackData {
        version: TRACK_INFO_VERSION,
        title: track.info.title.clone(),
        author: track.info.author.clone(),
        length: track.info.length,
        identifier: track.info.identifier.clone(),
        is_stream: track.info.is_stream,
        uri: track.info.uri.clone(),
        artwork_url: track.info.artwork_url.clone(),
        isrc: track.info.isrc.clone(),
        source_name: track.info.source_name.clone(),
        source_details: Vec::new(),
        position: track.info.position,
    })
}

pub(crate) async fn resolve_open_stream(
    http: &reqwest::Client,
    mirror_registry: &OnceLock<Arc<SourceManagerRegistry>>,
    identifier: &str,
    resp: &Value,
) -> Result<OpenedAudioStream, SourceError> {
    if let Some(mirror_val) = resp.get("mirror") {
        let registry = mirror_registry
            .get()
            .ok_or_else(|| SourceError::Internal("mirror registry not initialized".into()))?;
        let queries: Vec<&str> = match mirror_val {
            Value::String(s) => vec![s.as_str()],
            Value::Array(arr) => arr.iter().filter_map(|v| v.as_str()).collect(),
            _ => Vec::new(),
        };
        for query in queries {
            let loaded = Box::pin(registry.load_item(query)).await;
            let track = match loaded {
                LoadResult::Track(t) => Some(t),
                LoadResult::Search(mut list) | LoadResult::Playlist(cantus_protocol::Playlist { tracks: mut list, .. }) => {
                    if list.is_empty() { None } else { Some(list.swap_remove(0)) }
                }
                LoadResult::Empty(_) | LoadResult::Error(_) => None,
            };
            if let Some(t) = track {
                let decoded = decoded_from_track(&t)?;
                if let Ok(stream) = Box::pin(registry.open_stream(&decoded)).await {
                    return Ok(stream);
                }
            }
        }
        return Err(SourceError::Internal("no mirror provider matched track".into()));
    }
    fetch_audio_stream(http, identifier, resp).await
}

#[async_trait]
impl SourceManager for IpcSourceManager {
    fn source_name(&self) -> &str {
        &self.name
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        let req = json!({ "method": "load_item", "params": { "identifier": identifier } });
        let mut io = self.handle.io.lock().await;
        let resp = IpcPluginHandle::rpc_call(&mut io, &req)
            .await
            .map_err(|e| SourceError::Internal(e.to_string()))?;
        drop(io);
        let mut result: Option<LoadResult> =
            serde_json::from_value(resp).map_err(|e| SourceError::Internal(e.to_string()))?;
        if let Some(res) = result.as_mut() {
            ensure_load_result_encoded(res)?;
        }
        Ok(result)
    }

    async fn open_stream(
        &self,
        track: &DecodedTrackData,
    ) -> Result<OpenedAudioStream, SourceError> {
        let req = json!({
            "method": "open_stream",
            "params": {
                "identifier": track.identifier,
                "uri": track.uri,
                "title": track.title,
                "author": track.author,
                "isrc": track.isrc,
                "length": track.length
            }
        });
        let resp = {
            let mut io = self.handle.io.lock().await;
            IpcPluginHandle::rpc_call(&mut io, &req)
                .await
                .map_err(|e| SourceError::Internal(e.to_string()))?
        };
        resolve_open_stream(&self.http, &self.mirror_registry, &track.identifier, &resp).await
    }

    async fn load_lyrics(
        &self,
        track: &DecodedTrackData,
    ) -> Result<Option<cantus_protocol::Lyrics>, SourceError> {
        let req = json!({
            "method": "load_lyrics",
            "params": {
                "identifier": track.identifier,
                "uri": track.uri,
                "title": track.title,
                "author": track.author,
                "isrc": track.isrc,
                "length": track.length,
                "sourceName": track.source_name
            }
        });
        let resp = {
            let mut io = self.handle.io.lock().await;
            match IpcPluginHandle::rpc_call(&mut io, &req).await {
                Ok(val) => val,
                Err(e) if e.to_string().contains("unknown method") => return Ok(None),
                Err(e) => return Err(SourceError::Internal(e.to_string())),
            }
        };
        serde_json::from_value(resp).map_err(|e| SourceError::Internal(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cantus_protocol::TrackInfo;

    fn sample_track(encoded: &str) -> Track {
        Track {
            encoded: encoded.to_string(),
            info: TrackInfo {
                identifier: "WSDBj5M1bL4".into(),
                is_seekable: true,
                author: "Asmik Ace".into(),
                length: 198_000,
                is_stream: false,
                position: 0,
                title: "Test Track".into(),
                uri: Some("https://www.youtube.com/watch?v=WSDBj5M1bL4".into()),
                artwork_url: None,
                isrc: None,
                source_name: "youtube".into(),
            },
            plugin_info: serde_json::Map::default(),
            user_data: serde_json::Map::default(),
        }
    }

    #[test]
    fn ensure_load_result_encoded_fills_empty_encoded_tracks() {
        let mut res = LoadResult::Search(vec![sample_track("")]);
        ensure_load_result_encoded(&mut res).unwrap();

        let LoadResult::Search(tracks) = res else {
            panic!("expected search");
        };
        assert!(!tracks[0].encoded.is_empty());
        let decoded = DecodedTrackData::decode_base64(&tracks[0].encoded).unwrap();
        assert_eq!(decoded.identifier, "WSDBj5M1bL4");
        assert_eq!(decoded.source_name, "youtube");
        assert_eq!(decoded.length, 198_000);
    }
}
