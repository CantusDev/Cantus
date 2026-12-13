use crate::registry::SourceError;
use reqwest::Client;
use url::Url;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MediaPlaylist {
    pub init: Option<String>,
    pub segments: Vec<String>,
    pub end_list: bool,
}

#[must_use]
pub fn is_master_playlist(text: &str) -> bool {
    text.lines().any(|line| {
        let line = line.trim_start();
        line.starts_with("#EXT-X-STREAM-INF") || line.starts_with("#EXT-X-MEDIA:")
    })
}

fn attribute<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let needle = format!("{name}=");
    let start = line.find(&needle)? + needle.len();
    let rest = &line[start..];
    if let Some(stripped) = rest.strip_prefix('"') {
        let end = stripped.find('"')?;
        Some(&stripped[..end])
    } else {
        let end = rest.find(',').unwrap_or(rest.len());
        Some(&rest[..end])
    }
}

#[must_use]
pub fn parse_master_audio_uri(text: &str, variant_hint: Option<&str>) -> Option<String> {
    let lines: Vec<&str> = text.lines().map(str::trim).collect();

    if let Some(hint) = variant_hint {
        for (index, line) in lines.iter().enumerate() {
            if line.starts_with("#EXT-X-STREAM-INF") && line.contains(hint) {
                return lines[index + 1..]
                    .iter()
                    .find(|candidate| !candidate.is_empty() && !candidate.starts_with('#'))
                    .map(|candidate| (*candidate).to_string());
            }
        }
    }

    for line in &lines {
        if line.starts_with("#EXT-X-MEDIA:") && attribute(line, "TYPE") == Some("AUDIO") {
            return attribute(line, "URI").map(str::to_string);
        }
    }

    for (index, line) in lines.iter().enumerate() {
        if line.starts_with("#EXT-X-MEDIA:") && line.contains("TYPE=AUDIO") {
            return attribute(line, "URI").map(str::to_string);
        }
        if line.starts_with("#EXT-X-STREAM-INF") {
            return lines[index + 1..]
                .iter()
                .find(|candidate| !candidate.is_empty() && !candidate.starts_with('#'))
                .map(|candidate| (*candidate).to_string());
        }
    }
    None
}

#[must_use]
pub fn parse_media_playlist(text: &str) -> MediaPlaylist {
    let mut playlist = MediaPlaylist::default();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with("#EXT-X-MAP:") {
            if let Some(uri) = attribute(line, "URI") {
                playlist.init = Some(uri.to_string());
            }
        } else if line == "#EXT-X-ENDLIST" {
            playlist.end_list = true;
        } else if !line.starts_with('#') {
            playlist.segments.push(line.to_string());
        }
    }
    playlist
}

fn extension(url: &str) -> Option<String> {
    let path = Url::parse(url).ok()?.path().to_ascii_lowercase();
    let name = path.rsplit('/').next()?;
    let (_, ext) = name.rsplit_once('.')?;
    Some(ext.to_string())
}

fn get<'a>(
    client: &'a Client,
    url: &str,
    headers: &'a [(String, String)],
) -> reqwest::RequestBuilder {
    let mut request = client.get(url);
    for (key, value) in headers {
        request = request.header(key.as_str(), value.as_str());
    }
    request
}

/// Detects the container of a finite or live HLS playback stream.
///
/// # Errors
/// Returns [`SourceError`] when the playlist cannot be fetched or resolved.
pub async fn probe_hint(
    client: &Client,
    master_url: &str,
    headers: &[(String, String)],
) -> Result<Option<String>, SourceError> {
    let master = get(client, master_url, headers)
        .send()
        .await
        .map_err(|e| SourceError::Http(e.to_string()))?;
    if !master.status().is_success() {
        return Err(SourceError::Http(format!("HTTP {}", master.status())));
    }
    let master_text = master
        .text()
        .await
        .map_err(|e| SourceError::Http(e.to_string()))?;

    let (media_url, media_text) = if is_master_playlist(&master_text) {
        let audio = parse_master_audio_uri(&master_text, None)
            .ok_or_else(|| SourceError::Internal("no playable HLS rendition".into()))?;
        let resolved = resolve(master_url, &audio)?;
        let response = get(client, &resolved, headers)
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        if !response.status().is_success() {
            return Err(SourceError::Http(format!(
                "HTTP {} for {resolved}",
                response.status()
            )));
        }
        let text = response
            .text()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        (resolved, text)
    } else {
        (master_url.to_string(), master_text)
    };

    let playlist = parse_media_playlist(&media_text);
    if playlist.init.is_some() {
        return Ok(Some("mp4".into()));
    }
    let Some(first) = playlist.segments.first() else {
        return Ok(None);
    };
    let hint = extension(&resolve(&media_url, first)?);
    Ok(match hint.as_deref() {
        Some("ts") => Some("aac".into()),
        other => other.map(str::to_string),
    })
}

/// Resolves a possibly relative HLS URL against its playlist URL.
///
/// # Errors
/// Returns [`SourceError`] when either URL is invalid.
pub fn resolve(base: &str, relative: &str) -> Result<String, SourceError> {
    if relative.starts_with("http://") || relative.starts_with("https://") {
        return Ok(relative.to_string());
    }
    let base = Url::parse(base).map_err(|e| SourceError::Internal(e.to_string()))?;
    base.join(relative)
        .map(|url| url.to_string())
        .map_err(|e| SourceError::Internal(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MASTER: &str = "#EXTM3U\n\
        #EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"English\",DEFAULT=YES,URI=\"audio/index.m3u8\"\n\
        #EXT-X-STREAM-INF:BANDWIDTH=128000,CODECS=\"mp4a.40.2\",AUDIO=\"audio\"\n\
        video/index.m3u8\n";

    const MEDIA: &str = "#EXTM3U\n\
        #EXT-X-MAP:URI=\"init.mp4\"\n\
        #EXTINF:4.0,\n\
        segment-1.m4s\n\
        #EXTINF:4.0,\n\
        segment-2.m4s\n\
        #EXT-X-ENDLIST\n";

    #[test]
    fn parses_audio_rendition_from_master() {
        assert!(is_master_playlist(MASTER));
        assert_eq!(
            parse_master_audio_uri(MASTER, None).as_deref(),
            Some("audio/index.m3u8")
        );
    }

    #[test]
    fn parses_variant_matching_a_hint() {
        let master = "#EXTM3U\n\
            #EXT-X-STREAM-INF:BANDWIDTH=128000,VIDEO=\"audio_only\"\n\
            audio.m3u8\n\
            #EXT-X-STREAM-INF:BANDWIDTH=2000000\n\
            video.m3u8\n";
        assert_eq!(
            parse_master_audio_uri(master, Some("audio_only")).as_deref(),
            Some("audio.m3u8")
        );
    }

    #[test]
    fn parses_media_playlist_with_init_and_endlist() {
        assert!(!is_master_playlist(MEDIA));
        let playlist = parse_media_playlist(MEDIA);
        assert_eq!(playlist.init.as_deref(), Some("init.mp4"));
        assert_eq!(playlist.segments, vec!["segment-1.m4s", "segment-2.m4s"]);
        assert!(playlist.end_list);
    }

    #[test]
    fn resolves_relative_segment_urls() {
        assert_eq!(
            resolve("https://cdn.example/a/b/index.m3u8", "seg.m4s").unwrap(),
            "https://cdn.example/a/b/seg.m4s"
        );
        assert_eq!(
            resolve("https://cdn.example/a/b/index.m3u8", "/x/seg.m4s").unwrap(),
            "https://cdn.example/x/seg.m4s"
        );
    }

    #[test]
    fn live_playlists_are_not_treated_as_finite_vod() {
        let live = "#EXTM3U\n#EXTINF:2.0,\nsegment-1.ts\n";
        assert!(!parse_media_playlist(live).end_list);
    }
}
