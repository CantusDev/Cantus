use async_trait::async_trait;
use cantus_protocol::{
    DecodedTrackData, Exception, LoadResult, Lyrics, Playlist, SearchResult, SearchType, Severity,
};
use std::collections::HashSet;
use std::sync::Arc;
use symphonia::core::io::MediaSource;
use thiserror::Error;
use tracing::warn;

#[derive(Debug, Error)]
pub enum SourceError {
    #[error("HTTP error: {0}")]
    Http(String),
    #[error("IO error: {0}")]
    Io(String),
    #[error("No source manager found for '{0}'")]
    UnknownSource(String),
    #[error("{0}")]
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
    async fn open_stream(&self, track: &DecodedTrackData)
    -> Result<OpenedAudioStream, SourceError>;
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
    /// Identifies managers that share one upstream provider (for example, one plugin
    /// advertising several source names), so a lookup asks that provider only once.
    fn provider_key(&self) -> Option<&str> {
        None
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

    /// Loads a track, playlist, or search result for `identifier`.
    ///
    /// Source managers sharing a [`SourceManager::provider_key`] are queried only once per
    /// request. Errors from individual providers are logged and skipped; an error is returned only
    /// when no provider produced a result and at least one provider failed.
    pub async fn load_item(&self, identifier: &str) -> LoadResult {
        let mut tried_providers: HashSet<&str> = HashSet::new();
        let mut last_error: Option<SourceError> = None;
        for mgr in &self.managers {
            if let Some(provider) = mgr.provider_key()
                && !tried_providers.insert(provider)
            {
                continue;
            }
            match mgr.load_item(identifier).await {
                Ok(Some(res)) => return res,
                Ok(None) => {}
                Err(err) => {
                    warn!(
                        source = %mgr.source_name(),
                        error = %err,
                        "source provider failed; trying next source"
                    );
                    last_error = Some(err);
                }
            }
        }
        last_error.map_or_else(LoadResult::empty, |err| {
            LoadResult::Error(Exception {
                message: Some(err.to_string()),
                severity: Severity::Common,
                cause: "cantus_sources::SourceError".into(),
                cause_stack_trace: String::new(),
            })
        })
    }

    /// Searches across registered source managers, falling back to `load_item` when no manager
    /// implements native multi-type search.
    ///
    /// Source managers sharing a [`SourceManager::provider_key`] are queried only once per
    /// request. Errors from individual providers are logged and skipped; an error is returned only
    /// when no provider produced a result and at least one provider failed.
    ///
    /// # Errors
    /// Returns [`SourceError`] if no manager produced a result and at least one failed.
    pub async fn load_search(
        &self,
        query: &str,
        types: &[SearchType],
    ) -> Result<Option<SearchResult>, SourceError> {
        let mut tried_providers: HashSet<&str> = HashSet::new();
        let mut last_error: Option<SourceError> = None;
        for mgr in &self.managers {
            if let Some(provider) = mgr.provider_key()
                && !tried_providers.insert(provider)
            {
                continue;
            }
            match mgr.load_search(query, types).await {
                Ok(Some(res)) => return Ok(Some(res)),
                Ok(None) => {}
                Err(err) => {
                    warn!(
                        source = %mgr.source_name(),
                        error = %err,
                        "search provider failed; trying next source"
                    );
                    last_error = Some(err);
                }
            }
        }

        // shortcut: falls back to load_item (track/playlist only); upgrade when sources implement native multi-type search
        let wants_track = types.is_empty() || types.contains(&SearchType::Track);
        let wants_playlist = types.is_empty() || types.contains(&SearchType::Playlist);
        if !wants_track && !wants_playlist {
            return last_error.map_or(Ok(None), Err);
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
            LoadResult::Error(err) => Err(SourceError::Internal(err.message.unwrap_or(err.cause))),
            _ => last_error.map_or(Ok(None), Err),
        }
    }

    /// Fetches lyrics for `track`, trying `track.source_name` first unless `skip_track_source` is set.
    ///
    /// Source managers sharing a [`SourceManager::provider_key`] are queried only once per
    /// request. Errors from individual providers are logged and skipped; an error is returned only
    /// when no lyrics were found and at least one provider failed.
    ///
    /// # Errors
    /// Returns [`SourceError`] if no provider produced lyrics and at least one provider failed.
    pub async fn load_lyrics(
        &self,
        track: &DecodedTrackData,
        skip_track_source: bool,
    ) -> Result<Option<Lyrics>, SourceError> {
        let mut order: Vec<&Arc<dyn SourceManager>> = Vec::with_capacity(self.managers.len());
        if !skip_track_source {
            for mgr in &self.managers {
                if mgr.source_name() == track.source_name {
                    order.push(mgr);
                }
            }
        }
        for mgr in &self.managers {
            if mgr.source_name() == track.source_name {
                continue;
            }
            order.push(mgr);
        }

        let mut tried_providers: HashSet<&str> = HashSet::new();
        let mut last_error: Option<SourceError> = None;

        for mgr in order {
            if let Some(provider) = mgr.provider_key()
                && !tried_providers.insert(provider)
            {
                continue;
            }
            match mgr.load_lyrics(track).await {
                Ok(Some(lyrics)) => return Ok(Some(lyrics)),
                Ok(None) => {}
                Err(err) => {
                    warn!(
                        source = %mgr.source_name(),
                        error = %err,
                        "lyrics provider failed; trying next source"
                    );
                    last_error = Some(err);
                }
            }
        }

        last_error.map_or(Ok(None), Err)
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    enum Behavior {
        NotFound,
        Lyrics(&'static str),
        Fail,
        Item,
        Search,
    }

    struct FakeManager {
        name: &'static str,
        provider: Option<&'static str>,
        behavior: Behavior,
        calls: Arc<AtomicUsize>,
    }

    impl FakeManager {
        fn new(
            name: &'static str,
            provider: Option<&'static str>,
            behavior: Behavior,
        ) -> (Arc<Self>, Arc<AtomicUsize>) {
            let calls = Arc::new(AtomicUsize::new(0));
            let manager = Arc::new(Self {
                name,
                provider,
                behavior,
                calls: Arc::clone(&calls),
            });
            (manager, calls)
        }
    }

    #[async_trait]
    impl SourceManager for FakeManager {
        fn source_name(&self) -> &str {
            self.name
        }

        async fn load_item(&self, _identifier: &str) -> Result<Option<LoadResult>, SourceError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            match self.behavior {
                Behavior::Fail => Err(SourceError::Internal("provider boom".into())),
                Behavior::Item => Ok(Some(LoadResult::Search(Vec::new()))),
                Behavior::NotFound | Behavior::Lyrics(_) | Behavior::Search => Ok(None),
            }
        }

        async fn load_search(
            &self,
            _query: &str,
            _types: &[SearchType],
        ) -> Result<Option<SearchResult>, SourceError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            match self.behavior {
                Behavior::Fail => Err(SourceError::Internal("provider boom".into())),
                Behavior::Search => Ok(Some(SearchResult::default())),
                Behavior::NotFound | Behavior::Lyrics(_) | Behavior::Item => Ok(None),
            }
        }

        async fn open_stream(
            &self,
            track: &DecodedTrackData,
        ) -> Result<OpenedAudioStream, SourceError> {
            Err(SourceError::UnknownSource(track.source_name.clone()))
        }

        async fn load_lyrics(
            &self,
            _track: &DecodedTrackData,
        ) -> Result<Option<Lyrics>, SourceError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            match self.behavior {
                Behavior::Lyrics(text) => Ok(Some(Lyrics {
                    source_name: self.name.to_string(),
                    provider: Some("Test".into()),
                    text: Some(text.into()),
                    lines: Vec::new(),
                    plugin: serde_json::Map::new(),
                })),
                Behavior::Fail => Err(SourceError::Internal("provider boom".into())),
                Behavior::NotFound | Behavior::Item | Behavior::Search => Ok(None),
            }
        }

        fn provider_key(&self) -> Option<&str> {
            self.provider
        }
    }

    fn track(source_name: &str) -> DecodedTrackData {
        DecodedTrackData {
            version: 3,
            title: "Song".into(),
            author: "Artist".into(),
            length: 180_000,
            identifier: "abc".into(),
            is_stream: false,
            uri: None,
            artwork_url: None,
            isrc: None,
            source_name: source_name.into(),
            source_details: Vec::new(),
            position: 0,
        }
    }

    #[tokio::test]
    async fn failed_provider_falls_back_to_next_manager() {
        let (bad, bad_calls) = FakeManager::new("youtube", None, Behavior::Fail);
        let (lyrics, lyrics_calls) =
            FakeManager::new("lyrics", None, Behavior::Lyrics("fallback lyrics"));

        let mut registry = SourceManagerRegistry::new();
        registry.register(bad);
        registry.register(lyrics);

        let result = registry
            .load_lyrics(&track("youtube"), false)
            .await
            .unwrap();
        assert_eq!(
            result.and_then(|l| l.text),
            Some("fallback lyrics".to_string())
        );
        assert_eq!(bad_calls.load(Ordering::Relaxed), 1);
        assert_eq!(lyrics_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn shared_provider_key_is_queried_only_once_per_request() {
        let (first, first_calls) =
            FakeManager::new("spotify", Some("cantus-src"), Behavior::NotFound);
        let (second, second_calls) =
            FakeManager::new("deezer", Some("cantus-src"), Behavior::NotFound);
        let (third, third_calls) =
            FakeManager::new("lyrics", Some("cantus-lyrics"), Behavior::Lyrics("found"));

        let mut registry = SourceManagerRegistry::new();
        registry.register(first);
        registry.register(second);
        registry.register(third);

        let result = registry
            .load_lyrics(&track("spotify"), false)
            .await
            .unwrap();
        assert_eq!(result.and_then(|l| l.text), Some("found".to_string()));
        assert_eq!(first_calls.load(Ordering::Relaxed), 1);
        assert_eq!(second_calls.load(Ordering::Relaxed), 0);
        assert_eq!(third_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn shared_provider_key_is_queried_only_once_for_load_item() {
        let (first, first_calls) =
            FakeManager::new("spotify", Some("cantus-src"), Behavior::NotFound);
        let (second, second_calls) =
            FakeManager::new("deezer", Some("cantus-src"), Behavior::NotFound);
        let (third, third_calls) =
            FakeManager::new("youtube", Some("cantus-yt"), Behavior::NotFound);

        let mut registry = SourceManagerRegistry::new();
        registry.register(first);
        registry.register(second);
        registry.register(third);

        let result = registry.load_item("ytsearch:test").await;
        assert!(matches!(result, LoadResult::Empty(_)));
        assert_eq!(first_calls.load(Ordering::Relaxed), 1);
        assert_eq!(second_calls.load(Ordering::Relaxed), 0);
        assert_eq!(third_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn failed_provider_falls_back_on_load_item() {
        let (bad, bad_calls) = FakeManager::new("bad", Some("bad"), Behavior::Fail);
        let (good, good_calls) = FakeManager::new("good", Some("good"), Behavior::Item);

        let mut registry = SourceManagerRegistry::new();
        registry.register(bad);
        registry.register(good);

        let result = registry.load_item("ytsearch:test").await;
        assert!(matches!(result, LoadResult::Search(_)));
        assert_eq!(bad_calls.load(Ordering::Relaxed), 1);
        assert_eq!(good_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn failed_provider_falls_back_on_load_search() {
        let (bad, bad_calls) = FakeManager::new("bad", Some("bad"), Behavior::Fail);
        let (good, good_calls) = FakeManager::new("good", Some("good"), Behavior::Search);

        let mut registry = SourceManagerRegistry::new();
        registry.register(bad);
        registry.register(good);

        let result = registry.load_search("test", &[]).await.unwrap();
        assert!(result.is_some());
        assert_eq!(bad_calls.load(Ordering::Relaxed), 1);
        assert_eq!(good_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn returns_error_only_when_no_result_and_provider_failed() {
        let (bad, _) = FakeManager::new("bad", None, Behavior::Fail);
        let mut registry = SourceManagerRegistry::new();
        registry.register(bad);
        assert!(matches!(
            registry.load_item("test").await,
            LoadResult::Error(_)
        ));
        assert!(registry.load_search("test", &[]).await.is_err());

        let (missing, _) = FakeManager::new("missing", None, Behavior::NotFound);
        let mut registry = SourceManagerRegistry::new();
        registry.register(missing);
        assert!(matches!(
            registry.load_item("test").await,
            LoadResult::Empty(_)
        ));
        assert!(registry.load_search("test", &[]).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn skip_track_source_skips_matching_manager() {
        let (source, source_calls) =
            FakeManager::new("youtube", None, Behavior::Lyrics("track source lyrics"));
        let (fallback, fallback_calls) =
            FakeManager::new("lyrics", None, Behavior::Lyrics("provider lyrics"));

        let mut registry = SourceManagerRegistry::new();
        registry.register(source);
        registry.register(fallback);

        let result = registry.load_lyrics(&track("youtube"), true).await.unwrap();
        assert_eq!(
            result.and_then(|l| l.text),
            Some("provider lyrics".to_string())
        );
        assert_eq!(source_calls.load(Ordering::Relaxed), 0);
        assert_eq!(fallback_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn returns_error_only_when_no_lyrics_and_a_provider_failed() {
        let (bad, _) = FakeManager::new("youtube", None, Behavior::Fail);
        let mut registry = SourceManagerRegistry::new();
        registry.register(bad);
        assert!(
            registry
                .load_lyrics(&track("youtube"), false)
                .await
                .is_err()
        );

        let (missing, _) = FakeManager::new("youtube", None, Behavior::NotFound);
        let mut registry = SourceManagerRegistry::new();
        registry.register(missing);
        assert!(
            registry
                .load_lyrics(&track("youtube"), false)
                .await
                .unwrap()
                .is_none()
        );
    }
}
