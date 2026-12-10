use crate::registry::{OpenedAudioStream, SourceError, SourceManager};
use async_trait::async_trait;
use cantus_protocol::{
    DecodedTrackData, LoadResult, Playlist, PlaylistInfo, Track, TrackInfo,
    track_codec::TRACK_INFO_VERSION,
};
use reqwest::Client;
use serde::Deserialize;
use std::collections::HashMap;
use std::io::Cursor;

pub struct BandcampAudioSourceManager {
    client: Client,
}

#[derive(Deserialize)]
struct BcTralbum {
    artist: Option<String>,
    current: Option<BcCurrent>,
    art_id: Option<u64>,
    #[serde(default)]
    trackinfo: Vec<BcTrackInfo>,
}

#[derive(Deserialize)]
struct BcCurrent {
    title: Option<String>,
}

#[derive(Deserialize)]
struct BcTrackInfo {
    title: String,
    duration: Option<f64>,
    title_link: Option<String>,
    file: Option<HashMap<String, String>>,
}

impl BandcampAudioSourceManager {
    #[must_use]
    pub const fn new(client: Client) -> Self {
        Self { client }
    }

    fn extract_tralbum_json(html: &str) -> Option<String> {
        let marker = "data-tralbum=\"";
        let start = html.find(marker)? + marker.len();
        let end = html[start..].find('"')?;
        let raw = &html[start..start + end];
        Some(raw.replace("&quot;", "\"").replace("&amp;", "&"))
    }

    fn build_track(
        stream_url: &str,
        title: String,
        author: String,
        duration_ms: i64,
        page_url: String,
        artwork_url: Option<String>,
    ) -> Result<Track, SourceError> {
        let encoded = DecodedTrackData {
            version: TRACK_INFO_VERSION,
            title: title.clone(),
            author: author.clone(),
            length: duration_ms,
            identifier: stream_url.to_string(),
            is_stream: false,
            uri: Some(page_url.clone()),
            artwork_url: artwork_url.clone(),
            isrc: None,
            source_name: "bandcamp".into(),
            source_details: Vec::new(),
            position: 0,
        }
        .encode_base64()
        .map_err(|e| SourceError::Internal(e.to_string()))?;

        Ok(Track {
            encoded,
            info: TrackInfo {
                identifier: stream_url.to_string(),
                is_seekable: true,
                author,
                length: duration_ms,
                is_stream: false,
                position: 0,
                title,
                uri: Some(page_url),
                source_name: "bandcamp".into(),
                artwork_url,
                isrc: None,
            },
            plugin_info: serde_json::Map::default(),
            user_data: serde_json::Map::default(),
        })
    }
}

#[async_trait]
impl SourceManager for BandcampAudioSourceManager {
    fn source_name(&self) -> &'static str {
        "bandcamp"
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        if !(identifier.contains(".bandcamp.com/track/")
            || identifier.contains(".bandcamp.com/album/"))
        {
            return Ok(None);
        }

        let html = self
            .client
            .get(identifier)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?
            .text()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        let json_str = Self::extract_tralbum_json(&html)
            .ok_or_else(|| SourceError::Internal("missing Bandcamp tralbum metadata".into()))?;
        let tralbum: BcTralbum =
            serde_json::from_str(&json_str).map_err(|e| SourceError::Internal(e.to_string()))?;

        let artist = tralbum
            .artist
            .unwrap_or_else(|| "Unknown artist".to_string());
        let artwork_url = tralbum
            .art_id
            .map(|id| format!("https://f4.bcbits.com/img/a{id}_10.jpg"));

        let mut tracks = Vec::new();
        for ti in tralbum.trackinfo {
            let Some(stream_url) = ti.file.and_then(|mut f| f.remove("mp3-128")) else {
                continue;
            };
            let duration_ms = format!("{:.0}", ti.duration.unwrap_or(0.0).max(0.0) * 1000.0)
                .parse::<i64>()
                .unwrap_or(0);
            let page_url = ti
                .title_link
                .unwrap_or_else(|| identifier.to_string());
            tracks.push(Self::build_track(
                &stream_url,
                ti.title,
                artist.clone(),
                duration_ms,
                page_url,
                artwork_url.clone(),
            )?);
        }

        if tracks.is_empty() {
            return Ok(Some(LoadResult::empty()));
        }

        if identifier.contains("/album/") {
            let name = tralbum
                .current
                .and_then(|c| c.title)
                .unwrap_or_else(|| "Bandcamp Album".into());
            Ok(Some(LoadResult::Playlist(Playlist {
                info: PlaylistInfo {
                    name,
                    selected_track: 0,
                },
                plugin_info: serde_json::Map::default(),
                tracks,
            })))
        } else {
            Ok(Some(LoadResult::Track(tracks.remove(0))))
        }
    }

    async fn open_stream(&self, track: &DecodedTrackData) -> Result<OpenedAudioStream, SourceError> {
        let bytes = self
            .client
            .get(&track.identifier)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?
            .bytes()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;

        Ok(OpenedAudioStream {
            source: Box::new(Cursor::new(bytes.to_vec())),
            hint_ext: Some("mp3".into()),
            url: Some(track.identifier.clone()),
            headers: Vec::new(),
        })
    }
}
