use async_trait::async_trait;
use cantus_protocol::{DecodedTrackData, Exception, LoadResult, Severity};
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
}

#[async_trait]
pub trait SourceManager: Send + Sync {
    fn source_name(&self) -> &str;
    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError>;
    async fn open_stream(&self, track: &DecodedTrackData) -> Result<OpenedAudioStream, SourceError>;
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
