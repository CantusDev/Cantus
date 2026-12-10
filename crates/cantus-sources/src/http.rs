use crate::registry::{OpenedAudioStream, SourceError, SourceManager};
use async_trait::async_trait;
use cantus_protocol::{
    DecodedTrackData, LoadResult, Playlist, PlaylistInfo, Track, TrackInfo,
    track_codec::TRACK_INFO_VERSION,
};
use reqwest::Client;
use std::io::Cursor;
use url::Url;

pub struct HttpAudioSourceManager {
    client: Client,
}

impl HttpAudioSourceManager {
    #[must_use]
    pub const fn new(client: Client) -> Self {
        Self { client }
    }

    fn is_supported_media(content_type: Option<&str>, ext: Option<&str>) -> bool {
        if ext.is_some() {
            return true;
        }
        let Some(ct) = content_type else {
            return false;
        };
        let mime = ct
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        mime.starts_with("audio/")
            || mime.starts_with("video/")
            || mime == "application/ogg"
            || mime == "application/octet-stream"
            || mime == "binary/octet-stream"
    }

    fn guess_ext(url: &str, content_type: Option<&str>) -> Option<String> {
        if let Some(ct) = content_type {
            let ct = ct
                .split(';')
                .next()
                .unwrap_or(ct)
                .trim()
                .to_ascii_lowercase();
            match ct.as_str() {
                "audio/mpeg" | "audio/mp3" => return Some("mp3".into()),
                "audio/ogg" | "application/ogg" => return Some("ogg".into()),
                "audio/flac" => return Some("flac".into()),
                "audio/wav" | "audio/x-wav" => return Some("wav".into()),
                "audio/aac" | "audio/mp4" => return Some("m4a".into()),
                "audio/webm" | "video/webm" => return Some("webm".into()),
                _ => {}
            }
        }
        if let Ok(parsed) = Url::parse(url)
            && let Some(seg) = parsed.path_segments().and_then(|mut s| s.next_back())
            && let Some((_, ext)) = seg.rsplit_once('.')
        {
            return Some(ext.to_ascii_lowercase());
        }
        None
    }

    fn build_track(url: &str, title: String, ext: Option<&str>) -> Result<Track, SourceError> {
        let mut details = Vec::new();
        if let Some(e) = ext {
            details.push(1);
            let bytes = e.as_bytes();
            let len = u16::try_from(bytes.len()).unwrap_or(u16::MAX).to_be_bytes();
            details.extend_from_slice(&len);
            details.extend_from_slice(bytes);
        }

        let encoded = DecodedTrackData {
            version: TRACK_INFO_VERSION,
            title: title.clone(),
            author: "Unknown artist".into(),
            length: i64::MAX,
            identifier: url.to_string(),
            is_stream: false,
            uri: Some(url.to_string()),
            artwork_url: None,
            isrc: None,
            source_name: "http".into(),
            source_details: details,
            position: 0,
        }
        .encode_base64()
        .map_err(|e| SourceError::Internal(e.to_string()))?;

        Ok(Track {
            encoded,
            info: TrackInfo {
                identifier: url.to_string(),
                is_seekable: true,
                author: "Unknown artist".into(),
                length: i64::MAX,
                is_stream: false,
                position: 0,
                title,
                uri: Some(url.to_string()),
                source_name: "http".into(),
                artwork_url: None,
                isrc: None,
            },
            plugin_info: serde_json::Map::default(),
            user_data: serde_json::Map::default(),
        })
    }
}

#[async_trait]
impl SourceManager for HttpAudioSourceManager {
    fn source_name(&self) -> &'static str {
        "http"
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        if !(identifier.starts_with("http://") || identifier.starts_with("https://")) {
            return Ok(None);
        }

        let resp = self
            .client
            .head(identifier)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        if !resp.status().is_success() && resp.status().as_u16() != 405 {
            return Err(SourceError::Http(format!("HTTP {}", resp.status())));
        }

        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        // Handle M3U playlist if detected
        if let Some(ct) = &content_type
            && (ct.contains("mpegurl")
                || std::path::Path::new(identifier)
                    .extension()
                    .is_some_and(|ext| {
                        ext.eq_ignore_ascii_case("m3u") || ext.eq_ignore_ascii_case("m3u8")
                    }))
        {
            let body = self
                .client
                .get(identifier)
                .send()
                .await
                .map_err(|e| SourceError::Http(e.to_string()))?
                .text()
                .await
                .map_err(|e| SourceError::Http(e.to_string()))?;

            let mut tracks = Vec::new();
            for line in body.lines() {
                let trimmed = line.trim();
                if trimmed.is_empty() || trimmed.starts_with('#') {
                    continue;
                }
                if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
                    tracks.push(Self::build_track(trimmed, trimmed.to_string(), None)?);
                }
            }
            if !tracks.is_empty() {
                return Ok(Some(LoadResult::Playlist(Playlist {
                    info: PlaylistInfo {
                        name: "Playlist".into(),
                        selected_track: 0,
                    },
                    plugin_info: serde_json::Map::default(),
                    tracks,
                })));
            }
        }

        let ext = Self::guess_ext(identifier, content_type.as_deref());
        if !Self::is_supported_media(content_type.as_deref(), ext.as_deref()) {
            return Ok(None);
        }
        let title = Url::parse(identifier)
            .ok()
            .and_then(|u| {
                u.path_segments()
                    .and_then(|mut s| s.next_back().map(str::to_string))
            })
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "Unknown title".into());

        let track = Self::build_track(identifier, title, ext.as_deref())?;
        Ok(Some(LoadResult::Track(track)))
    }

    async fn open_stream(
        &self,
        track: &DecodedTrackData,
    ) -> Result<OpenedAudioStream, SourceError> {
        let url = track.uri.as_deref().unwrap_or(&track.identifier);
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(SourceError::Http(format!("HTTP {}", resp.status())));
        }
        let ct = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let hint_ext = Self::guess_ext(url, ct.as_deref());
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        Ok(OpenedAudioStream {
            source: Box::new(Cursor::new(bytes.to_vec())),
            hint_ext,
            url: Some(url.to_string()),
            headers: Vec::new(),
        })
    }
}
