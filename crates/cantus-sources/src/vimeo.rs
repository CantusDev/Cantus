use crate::hls;
use crate::http_range::HttpRangeSource;
use crate::live_hls::HlsMediaSource;
use crate::registry::{OpenedAudioStream, SourceError, SourceManager};
use async_trait::async_trait;
use cantus_protocol::{
    DecodedTrackData, LoadResult, Track, TrackInfo, track_codec::TRACK_INFO_VERSION,
};
use reqwest::Client;
use serde_json::Value;
use url::Url;

const API_BASE: &str = "https://api.vimeo.com";
const VIEWER_URL: &str = "https://vimeo.com/_next/viewer";
const FIELDS: &str = "config_url,name,uploader.name,duration,pictures";

pub struct VimeoAudioSourceManager {
    client: Client,
}

impl VimeoAudioSourceManager {
    #[must_use]
    pub const fn new(client: Client) -> Self {
        Self { client }
    }

    #[must_use]
    pub fn video_id(identifier: &str) -> Option<String> {
        let url = Url::parse(identifier).ok()?;
        if url.scheme() != "https" && url.scheme() != "http" {
            return None;
        }
        if url.host_str() != Some("vimeo.com") && url.host_str() != Some("www.vimeo.com") {
            return None;
        }
        let mut segments = url.path_segments()?;
        let id = segments.next()?;
        if segments.next().is_some() || id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        Some(id.to_string())
    }

    async fn viewer_jwt(&self) -> Result<String, SourceError> {
        let response = self
            .client
            .get(VIEWER_URL)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        if !response.status().is_success() {
            return Err(SourceError::Http(format!("HTTP {}", response.status())));
        }
        let value: Value = response
            .json()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        value
            .get("jwt")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| SourceError::Internal("Vimeo viewer response has no jwt".into()))
    }

    async fn video_data(&self, video_id: &str) -> Result<Value, SourceError> {
        let jwt = self.viewer_jwt().await?;
        let url = Url::parse_with_params(
            &format!("{API_BASE}/videos/{video_id}"),
            &[("fields", FIELDS)],
        )
        .map_err(|e| SourceError::Internal(e.to_string()))?;
        let response = self
            .client
            .get(url)
            .header("Authorization", format!("jwt {jwt}"))
            .header("Accept", "application/json")
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        if !response.status().is_success() {
            return Err(SourceError::Http(format!("HTTP {}", response.status())));
        }
        response
            .json()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))
    }

    fn to_track(video_id: &str, video: &Value) -> Result<Track, SourceError> {
        let title = video
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| SourceError::Internal("Vimeo video has no name".into()))?
            .to_string();
        let author = video
            .get("uploader")
            .and_then(|u| u.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("Unknown artist")
            .to_string();
        let length = video
            .get("duration")
            .and_then(Value::as_i64)
            .map_or(0, |seconds| seconds.saturating_mul(1000));
        let artwork_url = video
            .get("pictures")
            .and_then(|p| p.get("base_link"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let uri = format!("https://vimeo.com/{video_id}");

        let encoded = DecodedTrackData {
            version: TRACK_INFO_VERSION,
            title: title.clone(),
            author: author.clone(),
            length,
            identifier: video_id.to_string(),
            is_stream: false,
            uri: Some(uri.clone()),
            artwork_url: artwork_url.clone(),
            isrc: None,
            source_name: "vimeo".into(),
            source_details: Vec::new(),
            position: 0,
        }
        .encode_base64()
        .map_err(|e| SourceError::Internal(e.to_string()))?;

        Ok(Track {
            encoded,
            info: TrackInfo {
                identifier: video_id.to_string(),
                is_seekable: true,
                author,
                length,
                is_stream: false,
                position: 0,
                title,
                uri: Some(uri),
                source_name: "vimeo".into(),
                artwork_url,
                isrc: None,
            },
            plugin_info: serde_json::Map::default(),
            user_data: serde_json::Map::default(),
        })
    }

    async fn playback_format(&self, config_url: &str) -> Result<(String, bool), SourceError> {
        let response = self
            .client
            .get(config_url)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        if !response.status().is_success() {
            return Err(SourceError::Http(format!("HTTP {}", response.status())));
        }
        let value: Value = response
            .json()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        playback_format_from_config(&value)
    }
}

fn playback_format_from_config(value: &Value) -> Result<(String, bool), SourceError> {
    let files = value
        .get("request")
        .and_then(|request| request.get("files"))
        .ok_or_else(|| SourceError::Internal("Vimeo config has no files".into()))?;

    if let Some(url) = files
        .get("progressive")
        .and_then(Value::as_array)
        .and_then(|items| items.first())
        .and_then(|item| item.get("url"))
        .and_then(Value::as_str)
    {
        return Ok((url.to_string(), false));
    }

    if let Some(hls) = files.get("hls") {
        let default_cdn = hls
            .get("default_cdn")
            .and_then(Value::as_str)
            .ok_or_else(|| SourceError::Internal("Vimeo HLS has no default CDN".into()))?;
        let url = hls
            .get("cdns")
            .and_then(|cdns| cdns.get(default_cdn))
            .and_then(|cdn| cdn.get("url"))
            .and_then(Value::as_str)
            .ok_or_else(|| SourceError::Internal("Vimeo HLS has no CDN URL".into()))?;
        return Ok((url.to_string(), true));
    }

    Err(SourceError::Internal(
        "Vimeo video has no playable format".into(),
    ))
}

#[async_trait]
impl SourceManager for VimeoAudioSourceManager {
    fn source_name(&self) -> &'static str {
        "vimeo"
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        let Some(video_id) = Self::video_id(identifier) else {
            return Ok(None);
        };
        let video = self.video_data(&video_id).await?;
        Ok(Some(LoadResult::Track(Self::to_track(&video_id, &video)?)))
    }

    async fn open_stream(
        &self,
        track: &DecodedTrackData,
    ) -> Result<OpenedAudioStream, SourceError> {
        let video = self.video_data(&track.identifier).await?;
        let config_url = video.get("config_url").and_then(Value::as_str).map_or_else(
            || format!("https://player.vimeo.com/video/{}/config", track.identifier),
            str::to_string,
        );
        let (url, is_hls) = self.playback_format(&config_url).await?;

        if is_hls {
            let hint = hls::probe_hint(&self.client, &url, &[]).await?;
            let source = if hint.as_deref() == Some("aac") {
                HlsMediaSource::spawn_seekable(self.client.clone(), url.clone(), Vec::new())
            } else {
                HlsMediaSource::spawn(self.client.clone(), url.clone(), Vec::new())
            };
            return Ok(OpenedAudioStream {
                source: Box::new(source),
                hint_ext: hint,
                url: Some(url),
                headers: Vec::new(),
            });
        }

        let source = HttpRangeSource::open(self.client.clone(), url.clone(), Vec::new()).await?;
        Ok(OpenedAudioStream {
            source: Box::new(source),
            hint_ext: Some("mp4".into()),
            url: Some(url),
            headers: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_vimeo_urls() {
        assert_eq!(
            VimeoAudioSourceManager::video_id("https://vimeo.com/123456789").as_deref(),
            Some("123456789")
        );
        assert_eq!(
            VimeoAudioSourceManager::video_id("https://www.vimeo.com/42?share=copy").as_deref(),
            Some("42")
        );
        assert!(
            VimeoAudioSourceManager::video_id("https://vimeo.com/channels/staffpicks").is_none()
        );
        assert!(VimeoAudioSourceManager::video_id("https://example.com/123").is_none());
        assert!(VimeoAudioSourceManager::video_id("https://vimeo.com/12ab").is_none());
    }

    #[test]
    fn prefers_progressive_playback() {
        let config = serde_json::json!({
            "request": { "files": {
                "progressive": [{ "url": "https://cdn.example/video.mp4" }],
                "hls": { "default_cdn": "fastly", "cdns": { "fastly": { "url": "https://cdn.example/master.m3u8" } } }
            }}
        });
        assert_eq!(
            playback_format_from_config(&config).unwrap(),
            ("https://cdn.example/video.mp4".to_string(), false)
        );
    }

    #[test]
    fn falls_back_to_the_default_hls_cdn() {
        let config = serde_json::json!({
            "request": { "files": {
                "hls": { "default_cdn": "fastly", "cdns": { "fastly": { "url": "https://cdn.example/master.m3u8" } } }
            }}
        });
        assert_eq!(
            playback_format_from_config(&config).unwrap(),
            ("https://cdn.example/master.m3u8".to_string(), true)
        );
    }

    #[test]
    fn builds_track_metadata_from_the_api_payload() {
        let video = serde_json::json!({
            "name": "A video",
            "uploader": { "name": "Uploader" },
            "duration": 12,
            "pictures": { "base_link": "https://i.example/p.jpg" }
        });
        let track = VimeoAudioSourceManager::to_track("99", &video).unwrap();
        assert_eq!(track.info.title, "A video");
        assert_eq!(track.info.author, "Uploader");
        assert_eq!(track.info.length, 12_000);
        assert_eq!(track.info.identifier, "99");
        assert!(track.info.uri.as_deref().unwrap().contains("vimeo.com/99"));
        let decoded = DecodedTrackData::decode_base64(&track.encoded).unwrap();
        assert_eq!(decoded.source_name, "vimeo");
    }
}
