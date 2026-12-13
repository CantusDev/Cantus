use crate::HlsMediaSource;
use crate::registry::{OpenedAudioStream, SourceError, SourceManager};
use async_trait::async_trait;
use cantus_protocol::{
    DecodedTrackData, LoadResult, Track, TrackInfo, track_codec::TRACK_INFO_VERSION,
};
use reqwest::Client;
use serde_json::{Value, json};
use url::Url;

const GQL_URL: &str = "https://gql.twitch.tv/gql";
const CLIENT_ID: &str = "kimne78kx3ncx6brgo4mv6wki5h1ko";
const USHER_URL: &str = "https://usher.ttvnw.net/api/channel/hls";

pub struct TwitchAudioSourceManager {
    client: Client,
}

impl TwitchAudioSourceManager {
    #[must_use]
    pub const fn new(client: Client) -> Self {
        Self { client }
    }

    #[must_use]
    pub fn channel_name(identifier: &str) -> Option<String> {
        let url = identifier.parse::<Url>().ok()?;
        if url.scheme() != "https" {
            return None;
        }
        let host = url.host_str()?;
        if !matches!(
            host,
            "twitch.tv" | "www.twitch.tv" | "m.twitch.tv" | "go.twitch.tv"
        ) {
            return None;
        }
        let mut segments = url.path_segments()?;
        let channel = segments.next()?;
        if channel.is_empty() || segments.next().is_some() {
            return None;
        }
        Some(channel.to_ascii_lowercase())
    }

    async fn gql(&self, body: &Value) -> Result<Value, SourceError> {
        let response = self
            .client
            .post(GQL_URL)
            .header("Client-ID", CLIENT_ID)
            .header("Content-Type", "application/json")
            .json(body)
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

    async fn channel_info(&self, channel: &str) -> Result<Option<Track>, SourceError> {
        let body = json!({
            "operationName": "StreamMetadata",
            "variables": { "channelLogin": channel },
            "extensions": { "persistedQuery": {
                "version": 1,
                "sha256Hash": "ad022ca32220d5523d03a23cbcb5beaa1e0999889c1f8f78f9f2520dafb5cae6"
            }}
        });
        let value = self.gql(&body).await?;
        let user = value.get("data").and_then(|data| data.get("user"));
        let Some(user) = user else {
            return Ok(None);
        };
        if user.get("stream").is_none_or(Value::is_null) {
            return Ok(None);
        }
        let title = user
            .get("lastBroadcast")
            .and_then(|broadcast| broadcast.get("title"))
            .and_then(Value::as_str)
            .filter(|title| !title.is_empty())
            .unwrap_or(channel);
        Ok(Some(track(channel, title)?))
    }

    async fn access_token(&self, channel: &str) -> Result<(String, String), SourceError> {
        let body = json!({
            "operationName": "PlaybackAccessToken_Template",
            "query": "query PlaybackAccessToken_Template($login: String!,$isLive:Boolean!,$vodID:ID!,$isVod:Boolean!,$playerType:String!){streamPlaybackAccessToken(channelName:$login,params:{platform:\"web\",playerBackend:\"mediaplayer\",playerType:$playerType})@include(if:$isLive){value signature __typename}videoPlaybackAccessToken(id:$vodID,params:{platform:\"web\",playerBackend:\"mediaplayer\",playerType:$playerType})@include(if:$isVod){value signature __typename}}",
            "variables": {
                "isLive": true,
                "login": channel,
                "isVod": false,
                "vodID": "",
                "playerType": "site"
            }
        });
        let value = self.gql(&body).await?;
        let token = value
            .get("data")
            .and_then(|data| data.get("streamPlaybackAccessToken"))
            .ok_or_else(|| SourceError::Internal("Twitch playback token is missing".into()))?;
        let value = token
            .get("value")
            .and_then(Value::as_str)
            .ok_or_else(|| SourceError::Internal("Twitch token value is missing".into()))?;
        let signature = token
            .get("signature")
            .and_then(Value::as_str)
            .ok_or_else(|| SourceError::Internal("Twitch token signature is missing".into()))?;
        Ok((value.to_string(), signature.to_string()))
    }

    async fn stream_playlist_url(&self, channel: &str) -> Result<String, SourceError> {
        let (token, signature) = self.access_token(channel).await?;
        Url::parse_with_params(
            &format!("{USHER_URL}/{channel}.m3u8"),
            &[
                ("token", token.as_str()),
                ("sig", signature.as_str()),
                ("allow_source", "true"),
                ("allow_spectre", "true"),
                ("allow_audio_only", "true"),
                ("player_backend", "html5"),
                ("expgroup", "regular"),
            ],
        )
        .map(|url| url.to_string())
        .map_err(|e| SourceError::Internal(e.to_string()))
    }
}

fn track(channel: &str, title: &str) -> Result<Track, SourceError> {
    let uri = format!("https://www.twitch.tv/{channel}");
    let artwork_url =
        format!("https://static-cdn.jtvnw.net/previews-ttv/live_user_{channel}-440x248.jpg");
    let encoded = DecodedTrackData {
        version: TRACK_INFO_VERSION,
        title: title.to_string(),
        author: channel.to_string(),
        length: i64::MAX,
        identifier: uri.clone(),
        is_stream: true,
        uri: Some(uri.clone()),
        artwork_url: Some(artwork_url.clone()),
        isrc: None,
        source_name: "twitch".into(),
        source_details: Vec::new(),
        position: 0,
    }
    .encode_base64()
    .map_err(|e| SourceError::Internal(e.to_string()))?;

    Ok(Track {
        encoded,
        info: TrackInfo {
            identifier: uri.clone(),
            is_seekable: false,
            author: channel.to_string(),
            length: i64::MAX,
            is_stream: true,
            position: 0,
            title: title.to_string(),
            uri: Some(uri),
            source_name: "twitch".into(),
            artwork_url: Some(artwork_url),
            isrc: None,
        },
        plugin_info: serde_json::Map::default(),
        user_data: serde_json::Map::default(),
    })
}

#[async_trait]
impl SourceManager for TwitchAudioSourceManager {
    fn source_name(&self) -> &'static str {
        "twitch"
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        let Some(channel) = Self::channel_name(identifier) else {
            return Ok(None);
        };
        Ok(self.channel_info(&channel).await?.map(LoadResult::Track))
    }

    async fn open_stream(
        &self,
        track: &DecodedTrackData,
    ) -> Result<OpenedAudioStream, SourceError> {
        let channel = Self::channel_name(&track.identifier)
            .or_else(|| Self::channel_name(track.uri.as_deref().unwrap_or_default()))
            .ok_or_else(|| SourceError::Internal("invalid Twitch track identifier".into()))?;
        let playlist = self.stream_playlist_url(&channel).await?;
        Ok(OpenedAudioStream {
            source: Box::new(HlsMediaSource::spawn_with_variant(
                self.client.clone(),
                playlist.clone(),
                Vec::new(),
                Some("audio_only".into()),
            )),
            hint_ext: Some("aac".into()),
            url: Some(playlist),
            headers: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_twitch_channel_urls() {
        assert_eq!(
            TwitchAudioSourceManager::channel_name("https://twitch.tv/Monstercat").as_deref(),
            Some("monstercat")
        );
        assert_eq!(
            TwitchAudioSourceManager::channel_name("https://www.twitch.tv/some_channel").as_deref(),
            Some("some_channel")
        );
        assert!(TwitchAudioSourceManager::channel_name("https://twitch.tv/a/b").is_none());
        assert!(TwitchAudioSourceManager::channel_name("http://twitch.tv/a").is_none());
        assert!(TwitchAudioSourceManager::channel_name("https://example.com/a").is_none());
    }

    #[test]
    fn builds_live_track_metadata() {
        let track = track("monstercat", "Live show").unwrap();
        assert!(track.info.is_stream);
        assert_eq!(track.info.author, "monstercat");
        assert_eq!(track.info.title, "Live show");
        assert_eq!(track.info.length, i64::MAX);
        assert_eq!(track.info.source_name, "twitch");
        let decoded = DecodedTrackData::decode_base64(&track.encoded).unwrap();
        assert!(decoded.is_stream);
        assert_eq!(decoded.identifier, "https://www.twitch.tv/monstercat");
    }
}
