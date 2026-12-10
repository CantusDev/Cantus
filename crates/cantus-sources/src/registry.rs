use async_trait::async_trait;
use cantus_protocol::{
    DecodedTrackData, Exception, LoadResult, Lyrics, Playlist, SearchResult, SearchType, Severity,
};
use std::sync::Arc;
use symphonia::core::io::MediaSource;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SourceError {
    #[error("HTTP error: {0}")]
    Http(String),
    #[error("IO error: {0}")]
    Io(String),
    #[error("No source manager found for '{0}'")]
    UnknownSource(String),
    #[error("Internal source error: {0}")]
    Internal(String),
}

pub struct OpenedAudioStream {
    pub source: Box<dyn MediaSource>,
    pub hint_ext: Option<String>,
    pub url: Option<String>,
    pub headers: Vec<(String, String)>,
}

#[async_trait]
pub trait SourceManager: Send + Sync {
    fn source_name(&self) -> &str;
    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError>;
    async fn open_stream(&self, track: &DecodedTrackData) -> Result<OpenedAudioStream, SourceError>;
    async fn load_search(
        &self,
        _query: &str,
        _types: &[SearchType],
    ) -> Result<Option<SearchResult>, SourceError> {
        Ok(None)
    }
    async fn load_lyrics(&self, _track: &DecodedTrackData) -> Result<Option<Lyrics>, SourceError> {
        Ok(None)
    }
}

#[derive(Default)]
pub struct SourceManagerRegistry {
    managers: Vec<Arc<dyn SourceManager>>,
}

impl SourceManagerRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, manager: Arc<dyn SourceManager>) {
        self.managers.push(manager);
    }

    #[must_use]
    pub fn source_names(&self) -> Vec<String> {
        self.managers
            .iter()
            .map(|m| m.source_name().to_string())
            .collect()
    }

    pub async fn load_item(&self, identifier: &str) -> LoadResult {
        for mgr in &self.managers {
            match mgr.load_item(identifier).await {
                Ok(Some(res)) => return res,
                Ok(None) => {}
                Err(err) => {
                    return LoadResult::Error(Exception {
                        message: Some(err.to_string()),
                        severity: Severity::Common,
                        cause: "cantus_sources::SourceError".into(),
                        cause_stack_trace: String::new(),
                    });
                }
            }
        }
        LoadResult::empty()
    }

    /// Searches across registered source managers, falling back to `load_item` when no manager
    /// implements native multi-type search.
    ///
    /// # Errors
    /// Returns [`SourceError`] if a source manager fails during search or loading.
    pub async fn load_search(
        &self,
        query: &str,
        types: &[SearchType],
    ) -> Result<Option<SearchResult>, SourceError> {
        for mgr in &self.managers {
            if let Some(res) = mgr.load_search(query, types).await? {
                return Ok(Some(res));
            }
        }

        // shortcut: falls back to load_item (track/playlist only); upgrade when sources implement native multi-type search
        let wants_track = types.is_empty() || types.contains(&SearchType::Track);
        let wants_playlist = types.is_empty() || types.contains(&SearchType::Playlist);
        if !wants_track && !wants_playlist {
            return Ok(None);
        }

        match self.load_item(query).await {
            LoadResult::Search(tracks) if wants_track && !tracks.is_empty() => {
                Ok(Some(SearchResult {
                    tracks,
                    ..SearchResult::default()
                }))
            }
            LoadResult::Track(track) if wants_track => Ok(Some(SearchResult {
                tracks: vec![track],
                ..SearchResult::default()
            })),
            LoadResult::Playlist(pl) if wants_playlist => Ok(Some(SearchResult {
                playlists: vec![Playlist {
                    info: pl.info,
                    plugin_info: pl.plugin_info,
                    tracks: Vec::new(),
                }],
                ..SearchResult::default()
            })),
            LoadResult::Error(err) => {
                Err(SourceError::Internal(err.message.unwrap_or(err.cause)))
            }
            _ => Ok(None),
        }
    }

    /// Fetches lyrics for `track`, trying `track.source_name` first unless `skip_track_source` is set.
    ///
    /// # Errors
    /// Returns [`SourceError`] if a source manager fails while fetching lyrics.
    pub async fn load_lyrics(
        &self,
        track: &DecodedTrackData,
        skip_track_source: bool,
    ) -> Result<Option<Lyrics>, SourceError> {
        if !skip_track_source {
            for mgr in &self.managers {
                if mgr.source_name() == track.source_name
                    && let Some(lyrics) = mgr.load_lyrics(track).await?
                {
                    return Ok(Some(lyrics));
                }
            }
        }
        for mgr in &self.managers {
            if !skip_track_source && mgr.source_name() == track.source_name {
                continue;
            }
            if let Some(lyrics) = mgr.load_lyrics(track).await? {
                return Ok(Some(lyrics));
            }
        }
        Ok(None)
    }

    /// Opens an audio stream for the given decoded track.
    ///
    /// # Errors
    /// Returns [`SourceError::UnknownSource`] if no manager matches `track.source_name`,
    /// or a source-specific [`SourceError`] if opening fails.
    pub async fn open_stream(
        &self,
        track: &DecodedTrackData,
    ) -> Result<OpenedAudioStream, SourceError> {
        for mgr in &self.managers {
            if mgr.source_name() == track.source_name {
                return mgr.open_stream(track).await;
            }
        }
        Err(SourceError::UnknownSource(track.source_name.clone()))
    }
}
