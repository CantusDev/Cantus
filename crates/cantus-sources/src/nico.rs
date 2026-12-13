use crate::hls;
use crate::live_hls::HlsMediaSource;
use crate::registry::{OpenedAudioStream, SourceError, SourceManager};
use async_trait::async_trait;
use cantus_protocol::{
    DecodedTrackData, LoadResult, Track, TrackInfo, track_codec::TRACK_INFO_VERSION,
};
use reqwest::Client;
use serde_json::{Value, json};
use url::Url;

const THUMBINFO_URL: &str = "https://ext.nicovideo.jp/api/getthumbinfo";
const WATCH_API_URL: &str = "https://www.nicovideo.jp/api/watch/v3_guest";
const ACCESS_RIGHTS_URL: &str = "https://nvapi.nicovideo.jp/v1/watch";
const USER_AGENT: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36";

pub struct NicoAudioSourceManager {
    client: Client,
}

struct Playback {
    url: String,
    cookie: Option<String>,
}

impl NicoAudioSourceManager {
    #[must_use]
    pub const fn new(client: Client) -> Self {
        Self { client }
    }

    #[must_use]
    pub fn video_id(identifier: &str) -> Option<String> {
        let url = identifier.parse::<Url>().ok()?;
        let host = url.host_str()?;
        if host != "nicovideo.jp" && host != "www.nicovideo.jp" {
            return None;
        }
        let mut segments = url.path_segments()?;
        if segments.next()? != "watch" {
            return None;
        }
        let id = segments.next()?;
        if segments.next().is_some() {
            return None;
        }
        let mut chars = id.chars();
        let prefix: String = chars.by_ref().take(2).collect();
        let digits: String = chars.collect();
        if prefix.len() == 2
            && prefix.chars().all(|c| c.is_ascii_alphabetic())
            && !digits.is_empty()
            && digits.chars().all(|c| c.is_ascii_digit())
        {
            Some(id.to_string())
        } else {
            None
        }
    }

    async fn thumbinfo(&self, video_id: &str) -> Result<Option<Track>, SourceError> {
        let response = self
            .client
            .get(format!("{THUMBINFO_URL}/{video_id}"))
            .header(reqwest::header::USER_AGENT, USER_AGENT)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(SourceError::Http(format!("HTTP {}", response.status())));
        }
        let xml = response
            .text()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        track_from_thumbinfo(video_id, &xml)
    }

    async fn playback(&self, video_id: &str) -> Result<Playback, SourceError> {
        let action_track_id = format!(
            "AAAAAAAAAA_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_millis())
        );
        let url = Url::parse_with_params(
            &format!("{WATCH_API_URL}/{video_id}"),
            &[
                ("_frontendId", "6"),
                ("_frontendVersion", "0"),
                ("actionTrackId", action_track_id.as_str()),
                ("i18nLanguage", "en-us"),
            ],
        )
        .map_err(|e| SourceError::Internal(e.to_string()))?;
        let response = self
            .client
            .get(url)
            .header(reqwest::header::USER_AGENT, USER_AGENT)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(SourceError::Http(format!("HTTP {status}: {body}")));
        }
        let value: Value = response
            .json()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        let data = value
            .get("data")
            .ok_or_else(|| SourceError::Internal("NicoNico watch response has no data".into()))?;
        let domand = data
            .get("media")
            .and_then(|media| media.get("domand"))
            .ok_or_else(|| SourceError::Internal("NicoNico watch response has no domand".into()))?;
        let access_key = domand
            .get("accessRightKey")
            .and_then(Value::as_str)
            .ok_or_else(|| SourceError::Internal("NicoNico domand has no access key".into()))?;
        let track_id = data
            .get("client")
            .and_then(|client| client.get("watchTrackId"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                SourceError::Internal("NicoNico watch response has no track id".into())
            })?;
        let outputs = hls_outputs(domand)?;

        let url = Url::parse_with_params(
            &format!("{ACCESS_RIGHTS_URL}/{video_id}/access-rights/hls"),
            &[("actionTrackId", track_id)],
        )
        .map_err(|e| SourceError::Internal(e.to_string()))?;
        let response = self
            .client
            .post(url)
            .header(reqwest::header::USER_AGENT, USER_AGENT)
            .header("Accept", "application/json;charset=utf-8")
            .header("Content-Type", "application/json")
            .header("X-Access-Right-Key", access_key)
            .header("X-Request-With", "https://www.nicovideo.jp")
            .header("X-Frontend-ID", "6")
            .header("X-Frontend-Version", "0")
            .header("X-Niconico-Language", "en-us")
            .json(&json!({ "outputs": outputs }))
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(SourceError::Http(format!("HTTP {status}: {body}")));
        }
        let cookie = domand_cookie(response.headers());
        let value: Value = response
            .json()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        let url = value
            .get("data")
            .and_then(|data| data.get("contentUrl"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                SourceError::Internal("NicoNico HLS response has no content URL".into())
            })?
            .to_string();
        Ok(Playback { url, cookie })
    }
}

fn hls_outputs(domand: &Value) -> Result<Vec<[String; 2]>, SourceError> {
    let video = available_id(domand, "videos")?;
    let audio = available_id(domand, "audios")?;
    Ok(vec![[video, audio]])
}

fn available_id(domand: &Value, key: &str) -> Result<String, SourceError> {
    domand
        .get(key)
        .and_then(Value::as_array)
        .and_then(|items| {
            items
                .iter()
                .find(|item| item.get("isAvailable").and_then(Value::as_bool) == Some(true))
                .and_then(|item| item.get("id"))
                .and_then(Value::as_str)
        })
        .map(str::to_string)
        .ok_or_else(|| SourceError::Internal(format!("NicoNico domand has no available {key}")))
}

fn domand_cookie(headers: &reqwest::header::HeaderMap) -> Option<String> {
    headers
        .get_all(reqwest::header::SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .find_map(|value| {
            value
                .strip_prefix("domand_bid=")
                .and_then(|rest| rest.split(';').next())
                .map(|bid| format!("domand_bid={bid}"))
        })
}

fn track_from_thumbinfo(video_id: &str, xml: &str) -> Result<Option<Track>, SourceError> {
    let Some(title) = tag(xml, "title") else {
        return Ok(None);
    };
    if xml.contains("<error>") {
        return Ok(None);
    }
    let author = tag(xml, "user_nickname").unwrap_or_else(|| "Unknown artist".into());
    let length = tag(xml, "length").map_or(0, |text| duration_ms(&text));
    let artwork_url = tag(xml, "thumbnail_url");
    let uri = format!("https://www.nicovideo.jp/watch/{video_id}");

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
        source_name: "niconico".into(),
        source_details: Vec::new(),
        position: 0,
    }
    .encode_base64()
    .map_err(|e| SourceError::Internal(e.to_string()))?;

    Ok(Some(Track {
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
            source_name: "niconico".into(),
            artwork_url,
            isrc: None,
        },
        plugin_info: serde_json::Map::default(),
        user_data: serde_json::Map::default(),
    }))
}

fn tag(xml: &str, name: &str) -> Option<String> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(unescape(&xml[start..end]))
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn duration_ms(text: &str) -> i64 {
    text.split(':').fold(0i64, |total, part| {
        total
            .saturating_mul(60)
            .saturating_add(part.trim().parse::<i64>().unwrap_or(0))
    }) * 1000
}

#[async_trait]
impl SourceManager for NicoAudioSourceManager {
    fn source_name(&self) -> &'static str {
        "niconico"
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        let Some(video_id) = Self::video_id(identifier) else {
            return Ok(None);
        };
        Ok(self.thumbinfo(&video_id).await?.map(LoadResult::Track))
    }

    async fn open_stream(
        &self,
        track: &DecodedTrackData,
    ) -> Result<OpenedAudioStream, SourceError> {
        let playback = self.playback(&track.identifier).await?;
        let headers = playback
            .cookie
            .map(|cookie| vec![("Cookie".to_string(), cookie)])
            .unwrap_or_default();
        let hint = hls::probe_hint(&self.client, &playback.url, &headers).await?;
        let source = if hint.as_deref() == Some("aac") {
            HlsMediaSource::spawn_seekable(
                self.client.clone(),
                playback.url.clone(),
                headers.clone(),
            )
        } else {
            HlsMediaSource::spawn(self.client.clone(), playback.url.clone(), headers.clone())
        };
        Ok(OpenedAudioStream {
            source: Box::new(source),
            hint_ext: hint,
            url: Some(playback.url),
            headers,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const THUMB: &str = "<nicovideo_thumb_response status=\"ok\">\
        <thumb>\
        <video_id>sm9</video_id>\
        <title>Test &amp; video</title>\
        <thumbnail_url>https://i.example/thumb.jpg</thumbnail_url>\
        <length>05:03</length>\
        <user_nickname>Uploader</user_nickname>\
        </thumb>\
        </nicovideo_thumb_response>";

    #[test]
    fn parses_niconico_urls() {
        assert_eq!(
            NicoAudioSourceManager::video_id("https://www.nicovideo.jp/watch/sm9").as_deref(),
            Some("sm9")
        );
        assert_eq!(
            NicoAudioSourceManager::video_id("https://nicovideo.jp/watch/so12345?from=share")
                .as_deref(),
            Some("so12345")
        );
        assert!(NicoAudioSourceManager::video_id("https://www.nicovideo.jp/watch/").is_none());
        assert!(NicoAudioSourceManager::video_id("https://example.com/watch/sm9").is_none());
        assert!(NicoAudioSourceManager::video_id("https://www.nicovideo.jp/user/1").is_none());
    }

    #[test]
    fn parses_thumbinfo_xml() {
        let track = track_from_thumbinfo("sm9", THUMB).unwrap().unwrap();
        assert_eq!(track.info.title, "Test & video");
        assert_eq!(track.info.author, "Uploader");
        assert_eq!(track.info.length, 303_000);
        assert_eq!(track.info.identifier, "sm9");
        assert_eq!(track.info.source_name, "niconico");
        assert_eq!(
            track.info.artwork_url.as_deref(),
            Some("https://i.example/thumb.jpg")
        );
        let decoded = DecodedTrackData::decode_base64(&track.encoded).unwrap();
        assert_eq!(
            decoded.uri.as_deref(),
            Some("https://www.nicovideo.jp/watch/sm9")
        );
    }

    #[test]
    fn missing_thumb_returns_no_track() {
        assert!(track_from_thumbinfo("sm0", "<error/>").unwrap().is_none());
    }

    #[test]
    fn builds_hls_outputs_from_available_sources() {
        let domand = serde_json::json!({
            "videos": [
                { "id": "video-h264-360p", "isAvailable": false },
                { "id": "video-h264-360p-lowest", "isAvailable": true }
            ],
            "audios": [
                { "id": "audio-aac-128kbps", "isAvailable": true },
                { "id": "audio-aac-64kbps", "isAvailable": true }
            ]
        });
        assert_eq!(
            hls_outputs(&domand).unwrap(),
            vec![[
                "video-h264-360p-lowest".to_string(),
                "audio-aac-128kbps".to_string()
            ]]
        );
    }

    #[test]
    fn missing_hls_sources_are_reported() {
        let domand = serde_json::json!({ "videos": [], "audios": [] });
        assert!(hls_outputs(&domand).is_err());
    }

    #[test]
    fn extracts_the_domand_cookie() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.append(
            reqwest::header::SET_COOKIE,
            "domand_bid=abc123; expires=Thu, 17 Dec 2026 20:38:04 GMT; path=/"
                .parse()
                .unwrap(),
        );
        assert_eq!(
            domand_cookie(&headers).as_deref(),
            Some("domand_bid=abc123")
        );
        assert!(domand_cookie(&reqwest::header::HeaderMap::new()).is_none());
    }

    #[test]
    fn parses_durations() {
        assert_eq!(duration_ms("05:03"), 303_000);
        assert_eq!(duration_ms("1:02:03"), 3_723_000);
    }
}
