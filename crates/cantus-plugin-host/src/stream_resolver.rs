use cantus_protocol::track_codec::TRACK_INFO_VERSION;
use cantus_protocol::{DecodedTrackData, LoadResult, Track};
use cantus_sources::{
    HlsMediaSource, HttpRangeSource, OpenedAudioStream, SourceError, SourceManagerRegistry,
};
use serde_json::Value;
use std::collections::HashSet;
use std::io::Cursor;
use std::sync::{Arc, OnceLock};

const MAX_MIRROR_HOPS: usize = 8;

tokio::task_local! {
    static MIRROR_CHAIN: HashSet<String>;
}

fn mirror_chain_key(track: &DecodedTrackData) -> String {
    format!("{}:{}", track.source_name, track.identifier)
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
        LoadResult::Playlist(playlist) => playlist
            .tracks
            .iter_mut()
            .try_for_each(ensure_track_encoded),
        LoadResult::Empty(_) | LoadResult::Error(_) => Ok(()),
    }
}

fn ensure_stream_allowed(
    url: &str,
    plugin: &str,
    stream_policy: &crate::ipc_client::StreamPolicy,
) -> Result<(), SourceError> {
    stream_policy.denied_host(url).map_or(Ok(()), |host| {
        Err(SourceError::Internal(format!(
            "plugin {plugin} may not stream from {host} (see [plugins.{plugin}.host])"
        )))
    })
}

pub(crate) async fn fetch_audio_stream(
    http: &reqwest::Client,
    identifier: &str,
    resp: &Value,
    plugin: &str,
    stream_policy: &crate::ipc_client::StreamPolicy,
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
            url: None,
            headers: Vec::new(),
        });
    }

    let url = resp.get("url").and_then(|v| v.as_str()).ok_or_else(|| {
        SourceError::Internal(format!("plugin open_stream missing url for {identifier}"))
    })?;
    ensure_stream_allowed(url, plugin, stream_policy)?;

    let is_hls = resp
        .get("is_hls")
        .and_then(Value::as_bool)
        .unwrap_or_else(|| url.contains(".m3u8"));
    let mut headers = Vec::new();
    if let Some(hdrs) = resp.get("headers").and_then(|v| v.as_object()) {
        for (k, v) in hdrs {
            if let Some(val) = v.as_str() {
                headers.push((k.clone(), val.to_string()));
            }
        }
    } else if url.contains("googlevideo.com") {
        headers.push(("Origin".to_string(), "https://www.youtube.com".to_string()));
        headers.push((
            "Referer".to_string(),
            "https://www.youtube.com/".to_string(),
        ));
    }
    if is_hls {
        let hls_hint = match hint_ext.as_deref() {
            Some("ts") | None => Some("aac".to_string()),
            _ => hint_ext.clone(),
        };
        return Ok(OpenedAudioStream {
            source: Box::new(HlsMediaSource::spawn(
                http.clone(),
                url.to_string(),
                headers.clone(),
            )),
            hint_ext: hls_hint,
            url: Some(url.to_string()),
            headers,
        });
    }

    let source = HttpRangeSource::open(http.clone(), url.to_string(), headers.clone())
        .await
        .map_err(|error| {
            tracing::error!(
                identifier = %identifier,
                url_prefix = %url.chars().take(90).collect::<String>(),
                error = %error,
                "plugin stream HTTP failure"
            );
            error
        })?;

    Ok(OpenedAudioStream {
        source: Box::new(source),
        hint_ext,
        url: Some(url.to_string()),
        headers,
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

fn normalize_words(s: &str) -> Vec<String> {
    s.to_ascii_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| w.len() >= 2)
        .map(str::to_string)
        .collect()
}

fn score_mirror_candidate(original: &DecodedTrackData, cand: &cantus_protocol::Track) -> i64 {
    let mut score: i64 = 0;

    // Heavily penalize ~30s preview clips when original track is > 60s.
    if original.length > 60_000 && cand.info.length > 0 && cand.info.length < 45_000 {
        score -= 10_000;
    }

    if original.length > 0 && cand.info.length > 0 {
        let diff_secs = original.length.abs_diff(cand.info.length) / 1000;
        if diff_secs <= 5 {
            score += 500;
        } else if diff_secs <= 15 {
            score += 250;
        } else if diff_secs > 60 {
            score -= i64::try_from(diff_secs.min(1000)).unwrap_or(1000);
        }
    }

    let orig_title = normalize_words(&original.title);
    let cand_title = normalize_words(&cand.info.title);
    for w in &orig_title {
        if cand_title.contains(w) {
            score += 100;
        }
    }

    let orig_author = normalize_words(&original.author);
    let cand_author = normalize_words(&cand.info.author);
    for w in &orig_author {
        if cand_author.contains(w) || cand_title.contains(w) {
            score += 60;
        }
    }

    score
}

pub(crate) async fn resolve_open_stream(
    http: &reqwest::Client,
    mirror_registry: &OnceLock<Arc<SourceManagerRegistry>>,
    original: &DecodedTrackData,
    resp: &Value,
    plugin: &str,
    stream_policy: &crate::ipc_client::StreamPolicy,
) -> Result<OpenedAudioStream, SourceError> {
    if let Some(mirror_val) = resp.get("mirror") {
        let registry = mirror_registry
            .get()
            .ok_or_else(|| SourceError::Internal("mirror registry not initialized".into()))?;
        let mut chain = MIRROR_CHAIN
            .try_with(std::clone::Clone::clone)
            .unwrap_or_default();
        if chain.len() >= MAX_MIRROR_HOPS || !chain.insert(mirror_chain_key(original)) {
            return Err(SourceError::Internal(format!(
                "mirror resolution loop detected for {}:{}",
                original.source_name, original.identifier
            )));
        }
        return MIRROR_CHAIN
            .scope(chain, async {
                let queries: Vec<&str> = match mirror_val {
                    Value::String(s) => vec![s.as_str()],
                    Value::Array(arr) => arr.iter().filter_map(|v| v.as_str()).collect(),
                    _ => Vec::new(),
                };
                for query in queries {
                    let loaded = Box::pin(registry.load_item(query)).await;
                    let mut candidates = match loaded {
                        LoadResult::Track(t) => vec![t],
                        LoadResult::Search(list)
                        | LoadResult::Playlist(cantus_protocol::Playlist {
                            tracks: list, ..
                        }) => list,
                        LoadResult::Empty(_) | LoadResult::Error(_) => Vec::new(),
                    };
                    if candidates.len() > 1 {
                        candidates.sort_by_key(|c| {
                            std::cmp::Reverse(score_mirror_candidate(original, c))
                        });
                    }
                    for t in candidates.into_iter().take(5) {
                        if original.length > 60_000 && t.info.length > 0 && t.info.length < 45_000 {
                            continue;
                        }
                        let decoded = decoded_from_track(&t)?;
                        if let Ok(stream) = Box::pin(registry.open_stream(&decoded)).await {
                            return Ok(stream);
                        }
                    }
                }
                Err(SourceError::Internal(
                    "no mirror provider matched track".into(),
                ))
            })
            .await;
    }
    fetch_audio_stream(http, &original.identifier, resp, plugin, stream_policy).await
}
