use crate::registry::{OpenedAudioStream, SourceError, SourceManager};
use async_trait::async_trait;
use cantus_protocol::{
    DecodedTrackData, LoadResult, Track, TrackInfo, track_codec::TRACK_INFO_VERSION,
};
use std::path::Path;

pub struct LocalAudioSourceManager;

#[async_trait]
impl SourceManager for LocalAudioSourceManager {
    fn source_name(&self) -> &'static str {
        "local"
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        let path = Path::new(identifier);
        if !path.exists() || !path.is_file() {
            return Ok(None);
        }

        let title = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("Local file")
            .to_string();

        let encoded = DecodedTrackData {
            version: TRACK_INFO_VERSION,
            title: title.clone(),
            author: "Unknown artist".into(),
            length: i64::MAX,
            identifier: identifier.to_string(),
            is_stream: false,
            uri: Some(identifier.to_string()),
            artwork_url: None,
            isrc: None,
            source_name: "local".into(),
            source_details: Vec::new(),
            position: 0,
        }
        .encode_base64()
        .map_err(|e| SourceError::Internal(e.to_string()))?;

        Ok(Some(LoadResult::Track(Track {
            encoded,
            info: TrackInfo {
                identifier: identifier.to_string(),
                is_seekable: true,
                author: "Unknown artist".into(),
                length: i64::MAX,
                is_stream: false,
                position: 0,
                title,
                uri: Some(identifier.to_string()),
                source_name: "local".into(),
                artwork_url: None,
                isrc: None,
            },
            plugin_info: serde_json::Map::default(),
            user_data: serde_json::Map::default(),
        })))
    }

    async fn open_stream(
        &self,
        track: &DecodedTrackData,
    ) -> Result<OpenedAudioStream, SourceError> {
        let path = Path::new(&track.identifier);
        let hint_ext = path
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase);
        let file = std::fs::File::open(path).map_err(|e| SourceError::Io(e.to_string()))?;
        Ok(OpenedAudioStream {
            source: Box::new(file),
            hint_ext,
            url: Some(path.to_string_lossy().to_string()),
            headers: Vec::new(),
        })
    }
}
