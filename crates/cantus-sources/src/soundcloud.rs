use crate::registry::{OpenedAudioStream, SourceError, SourceManager};
use async_trait::async_trait;
use cantus_protocol::{
    DecodedTrackData, LoadResult, Playlist, PlaylistInfo, Track, TrackInfo,
    track_codec::TRACK_INFO_VERSION,
};
use parking_lot::Mutex;
use reqwest::Client;
use serde::Deserialize;
use std::io::Cursor;

pub struct SoundCloudAudioSourceManager {
    client: Client,
    client_id: Mutex<Option<String>>,
}

#[derive(Deserialize)]
struct ScTranscoding {
    url: String,
    #[serde(default)]
    drm: bool,
    #[serde(default)]
    encryption_type: Option<String>,
    #[serde(default)]
    snipped: bool,
    format: ScFormat,
}

#[derive(Deserialize)]
struct ScFormat {
    protocol: String,
    #[serde(default)]
    mime_type: String,
}

#[derive(Deserialize)]
struct ScMedia {
    transcodings: Vec<ScTranscoding>,
}

#[derive(Deserialize)]
struct ScUser {
    username: String,
}

#[derive(Deserialize)]
struct ScTrack {
    id: u64,
    title: String,
    duration: i64,
    permalink_url: String,
    artwork_url: Option<String>,
    user: ScUser,
    media: Option<ScMedia>,
}

#[derive(Deserialize)]
struct ScSearchResponse {
    collection: Vec<ScTrack>,
}

#[derive(Deserialize)]
struct ScStreamUrl {
    url: String,
}

impl SoundCloudAudioSourceManager {
    #[must_use]
    pub const fn new(client: Client) -> Self {
        Self {
            client,
            client_id: Mutex::new(None),
        }
    }

    async fn get_client_id(&self) -> Result<String, SourceError> {
        let cached = self.client_id.lock().clone();
        if let Some(id) = cached {
            return Ok(id);
        }

        let html = self
            .client
            .get("https://soundcloud.com")
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?
            .text()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        // Find script URLs like https://a-v2.sndcdn.com/assets/...js
        let mut idx = 0;
        while let Some(pos) = html[idx..].find("https://a-v2.sndcdn.com/assets/") {
            let start = idx + pos;
            if let Some(end_rel) = html[start..].find('"') {
                let script_url = &html[start..start + end_rel];
                if std::path::Path::new(script_url)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("js"))
                    && let Ok(resp) = self.client.get(script_url).send().await
                    && let Ok(js) = resp.text().await
                    && let Some(cid_pos) = js.find("client_id:\"")
                {
                    let val_start = cid_pos + "client_id:\"".len();
                    if let Some(val_end) = js[val_start..].find('"') {
                        let cid = js[val_start..val_start + val_end].to_string();
                        *self.client_id.lock() = Some(cid.clone());
                        return Ok(cid);
                    }
                }
                idx = start + end_rel;
            } else {
                break;
            }
        }

        Err(SourceError::Internal(
            "failed to extract SoundCloud client_id".into(),
        ))
    }

    fn to_protocol_track(t: &ScTrack) -> Result<Track, SourceError> {
        let id_str = t.id.to_string();
        let encoded = DecodedTrackData {
            version: TRACK_INFO_VERSION,
            title: t.title.clone(),
            author: t.user.username.clone(),
            length: t.duration,
            identifier: id_str.clone(),
            is_stream: false,
            uri: Some(t.permalink_url.clone()),
            artwork_url: t
                .artwork_url
                .as_deref()
                .map(|u| u.replace("-large.", "-t500x500.")),
            isrc: None,
            source_name: "soundcloud".into(),
            source_details: Vec::new(),
            position: 0,
        }
        .encode_base64()
        .map_err(|e| SourceError::Internal(e.to_string()))?;

        Ok(Track {
            encoded,
            info: TrackInfo {
                identifier: id_str,
                is_seekable: true,
                author: t.user.username.clone(),
                length: t.duration,
                is_stream: false,
                position: 0,
                title: t.title.clone(),
                uri: Some(t.permalink_url.clone()),
                source_name: "soundcloud".into(),
                artwork_url: t
                    .artwork_url
                    .as_deref()
                    .map(|u| u.replace("-large.", "-t500x500.")),
                isrc: None,
            },
            plugin_info: serde_json::Map::default(),
            user_data: serde_json::Map::default(),
        })
    }

    async fn load_search(&self, query: &str) -> Result<Option<LoadResult>, SourceError> {
        let cid = self.get_client_id().await?;
        let url = url::Url::parse_with_params(
            "https://api-v2.soundcloud.com/search/tracks",
            &[("q", query), ("client_id", &cid), ("limit", "10")],
        )
        .map_err(|e| SourceError::Internal(e.to_string()))?;
        let resp: ScSearchResponse = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?
            .json()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        let mut tracks = Vec::with_capacity(resp.collection.len());
        for item in &resp.collection {
            tracks.push(Self::to_protocol_track(item)?);
        }
        Ok(Some(if tracks.is_empty() {
            LoadResult::empty()
        } else {
            LoadResult::Search(tracks)
        }))
    }

    async fn fetch_hls_fmp4(
        &self,
        transcoding_url_raw: &str,
        cid: &str,
    ) -> Result<OpenedAudioStream, SourceError> {
        let transcoding_url =
            url::Url::parse_with_params(transcoding_url_raw, &[("client_id", cid)])
                .map_err(|e| SourceError::Internal(e.to_string()))?;
        let stream_info: ScStreamUrl = self
            .client
            .get(transcoding_url)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?
            .json()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        let m3u8 = self
            .client
            .get(&stream_info.url)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?
            .text()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        let mut init_url: Option<String> = None;
        let mut segments: Vec<String> = Vec::new();
        for line in m3u8.lines() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("#EXT-X-MAP:URI=\"")
                && let Some(end) = rest.find('"')
            {
                init_url = Some(rest[..end].to_string());
            } else if !trimmed.is_empty() && !trimmed.starts_with('#') {
                segments.push(trimmed.to_string());
            }
        }

        let mut buf = Vec::new();
        if let Some(init) = init_url {
            let init_bytes = self
                .client
                .get(&init)
                .send()
                .await
                .map_err(|e| SourceError::Http(e.to_string()))?
                .bytes()
                .await
                .map_err(|e| SourceError::Http(e.to_string()))?;
            buf.extend_from_slice(&init_bytes);
        }
        for seg in segments {
            let seg_bytes = self
                .client
                .get(&seg)
                .send()
                .await
                .map_err(|e| SourceError::Http(e.to_string()))?
                .bytes()
                .await
                .map_err(|e| SourceError::Http(e.to_string()))?;
            buf.extend_from_slice(&seg_bytes);
        }

        Ok(OpenedAudioStream {
            source: Box::new(Cursor::new(buf)),
            hint_ext: Some("mp4".into()),
            url: None,
            headers: Vec::new(),
        })
    }
}

#[async_trait]
impl SourceManager for SoundCloudAudioSourceManager {
    fn source_name(&self) -> &'static str {
        "soundcloud"
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        if let Some(query) = identifier.strip_prefix("scsearch:") {
            return self.load_search(query).await;
        }

        if !(identifier.starts_with("https://soundcloud.com/")
            || identifier.starts_with("https://m.soundcloud.com/")
            || identifier.starts_with("https://on.soundcloud.com/"))
        {
            return Ok(None);
        }

        let cid = self.get_client_id().await?;
        let resolve_url = url::Url::parse_with_params(
            "https://api-v2.soundcloud.com/resolve",
            &[("url", identifier), ("client_id", &cid)],
        )
        .map_err(|e| SourceError::Internal(e.to_string()))?;
        let val: serde_json::Value = self
            .client
            .get(resolve_url)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?
            .json()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        if val.get("kind").and_then(|v| v.as_str()) == Some("playlist") {
            let name = val
                .get("title")
                .and_then(|v| v.as_str())
                .unwrap_or("SoundCloud Playlist")
                .to_string();
            let raw_tracks = val
                .get("tracks")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let mut tracks = Vec::new();
            for rt in raw_tracks {
                if let Ok(sc_track) = serde_json::from_value::<ScTrack>(rt) {
                    tracks.push(Self::to_protocol_track(&sc_track)?);
                }
            }
            return Ok(Some(LoadResult::Playlist(Playlist {
                info: PlaylistInfo {
                    name,
                    selected_track: 0,
                },
                plugin_info: serde_json::Map::default(),
                tracks,
            })));
        }

        let sc_track: ScTrack =
            serde_json::from_value(val).map_err(|e| SourceError::Internal(e.to_string()))?;
        Ok(Some(LoadResult::Track(Self::to_protocol_track(&sc_track)?)))
    }

    async fn open_stream(
        &self,
        track: &DecodedTrackData,
    ) -> Result<OpenedAudioStream, SourceError> {
        let cid = self.get_client_id().await?;
        let api_url = url::Url::parse_with_params(
            &format!("https://api-v2.soundcloud.com/tracks/{}", track.identifier),
            &[("client_id", &cid)],
        )
        .map_err(|e| SourceError::Internal(e.to_string()))?;
        let sc_track: ScTrack = self
            .client
            .get(api_url)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?
            .json()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        let transcodings = sc_track.media.map(|m| m.transcodings).unwrap_or_default();

        // Prefer full non-DRM tracks; avoid preview/snipped transcodings.
        let full = |t: &ScTranscoding| {
            !t.drm && !t.snipped && t.encryption_type.as_deref().is_none_or(str::is_empty)
        };

        let hls_fmp4 = transcodings.iter().find(|t| {
            full(t)
                && t.format.protocol == "hls"
                && t.format
                    .mime_type
                    .to_ascii_lowercase()
                    .contains("audio/mp4")
        });

        if let Some(transcoding) = hls_fmp4 {
            return self.fetch_hls_fmp4(&transcoding.url, &cid).await;
        }

        let transcoding = transcodings
            .iter()
            .find(|t| full(t) && t.format.protocol == "progressive")
            .or_else(|| {
                transcodings
                    .iter()
                    .find(|t| !t.drm && !t.snipped && t.format.protocol == "progressive")
            })
            .ok_or_else(|| SourceError::Internal("no playable SoundCloud stream".into()))?;

        let transcoding_url = url::Url::parse_with_params(&transcoding.url, &[("client_id", &cid)])
            .map_err(|e| SourceError::Internal(e.to_string()))?;
        let stream_info: ScStreamUrl = self
            .client
            .get(transcoding_url)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?
            .json()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        let bytes = self
            .client
            .get(&stream_info.url)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?
            .bytes()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        Ok(OpenedAudioStream {
            source: Box::new(Cursor::new(bytes.to_vec())),
            hint_ext: Some("mp3".into()),
            url: Some(stream_info.url.clone()),
            headers: Vec::new(),
        })
    }
}
