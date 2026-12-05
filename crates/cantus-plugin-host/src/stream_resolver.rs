use crate::hls::HlsMediaSource;
use cantus_protocol::track_codec::TRACK_INFO_VERSION;
use cantus_protocol::{DecodedTrackData, LoadResult, Track};
use cantus_sources::{OpenedAudioStream, SourceError, SourceManagerRegistry};
use serde_json::Value;
use std::io::Cursor;
use std::sync::{Arc, OnceLock};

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

    let is_hls = resp
        .get("is_hls")
        .and_then(Value::as_bool)
        .unwrap_or_else(|| url.contains(".m3u8"));
    if is_hls {
        let mut headers = Vec::new();
        if let Some(hdrs) = resp.get("headers").and_then(|v| v.as_object()) {
            for (k, v) in hdrs {
                if let Some(val) = v.as_str() {
                    headers.push((k.clone(), val.to_string()));
                }
            }
        }
        let hls_hint = match hint_ext.as_deref() {
            Some("ts") | None => Some("aac".to_string()),
            _ => hint_ext,
        };
        return Ok(OpenedAudioStream {
            source: Box::new(HlsMediaSource::spawn(
                http.clone(),
                url.to_string(),
                headers,
            )),
            hint_ext: hls_hint,
        });
    }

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
                LoadResult::Search(mut list)
                | LoadResult::Playlist(cantus_protocol::Playlist {
                    tracks: mut list, ..
                }) => {
                    if list.is_empty() {
                        None
                    } else {
                        Some(list.swap_remove(0))
                    }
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
