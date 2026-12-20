use cantus_protocol::track_codec::TRACK_INFO_VERSION;
use cantus_protocol::{DecodedTrackData, LoadResult, Track};
use cantus_sources::{
    HlsMediaSource, HttpRangeSource, OpenedAudioStream, SourceError, SourceManagerRegistry,
};
use serde_json::Value;
use std::collections::HashSet;
use std::io::Cursor;
use std::sync::{Arc, OnceLock};

const MAX_MIRROR_HOPS: usize = 8;
/// Minimum score for a mirror candidate to count as a confident match.
const MIN_MIRROR_SCORE: i64 = 600;
/// Score high enough to stop trying the remaining mirror queries.
const STRONG_MIRROR_SCORE: i64 = 900;
/// Candidates scoring at or below this are never selected.
const REJECTED_MIRROR_SCORE: i64 = i64::MIN / 2;
/// Maximum number of ranked candidates tried per mirror resolution.
const MAX_MIRROR_CANDIDATES: usize = 5;

const TITLE_WEIGHT: i64 = 1_000;
const AUTHOR_WEIGHT: i64 = 400;
const MAX_TITLE_WEIGHT_TOKENS: usize = 4;
const NO_TITLE_MATCH_PENALTY: i64 = 600;
const MISSING_AUTHOR_PENALTY: i64 = 300;
const VARIANT_MARKER_PENALTY: i64 = 250;
const EXTRA_WORD_PENALTY: i64 = 30;

/// Words that carry no identifying information in a title or artist name.
const NOISE_WORDS: &[&str] = &[
    "a",
    "an",
    "and",
    "the",
    "of",
    "by",
    "feat",
    "ft",
    "prod",
    "dj",
    "mc",
    "official",
    "video",
    "audio",
    "lyrics",
    "lyric",
    "topic",
    "music",
    "hd",
    "hq",
    "mv",
    "remaster",
    "remastered",
    "version",
];

/// Markers of a modified version; candidates carrying one the original lacks rank lower.
const VARIANT_MARKERS: &[&str] = &[
    "slowed",
    "speed",
    "sped",
    "nightcore",
    "reverb",
    "bassboost",
    "bass",
    "boosted",
    "8d",
    "instrumental",
    "karaoke",
    "cover",
    "remix",
    "mashup",
    "extended",
    "outro",
    "intro",
    "edit",
    "radio",
    "live",
    "acoustic",
    "super",
    "ultra",
    "lofi",
];

tokio::task_local! {
    static MIRROR_CHAIN: HashSet<String>;
}

fn mirror_chain_key(track: &DecodedTrackData) -> String {
    format!("{}:{}", track.source_name, track.identifier)
}

fn ensure_track_encoded(track: &mut Track) -> Result<(), SourceError> {
    if !track.encoded.trim().is_empty() {
        return Ok(());
    }
    let encoded = DecodedTrackData {
        version: TRACK_INFO_VERSION,
        title: track.info.title.clone(),
        author: track.info.author.clone(),
        length: track.info.length,
        identifier: track.info.identifier.clone(),
        is_stream: track.info.is_stream,
        uri: track.info.uri.clone(),
        artwork_url: track.info.artwork_url.clone(),
        isrc: track.info.isrc.clone(),
        source_name: track.info.source_name.clone(),
        source_details: Vec::new(),
        position: track.info.position,
    }
    .encode_base64()
    .map_err(|e| SourceError::Internal(e.to_string()))?;
    track.encoded = encoded;
    Ok(())
}

pub(crate) fn ensure_load_result_encoded(result: &mut LoadResult) -> Result<(), SourceError> {
    match result {
        LoadResult::Track(track) => ensure_track_encoded(track),
        LoadResult::Search(tracks) => tracks.iter_mut().try_for_each(ensure_track_encoded),
        LoadResult::Playlist(playlist) => playlist
            .tracks
            .iter_mut()
            .try_for_each(ensure_track_encoded),
        LoadResult::Empty(_) | LoadResult::Error(_) => Ok(()),
    }
}

fn ensure_stream_allowed(
    url: &str,
    plugin: &str,
    stream_policy: &crate::ipc_client::StreamPolicy,
) -> Result<(), SourceError> {
    stream_policy.denied_host(url).map_or(Ok(()), |host| {
        Err(SourceError::Internal(format!(
            "plugin {plugin} may not stream from {host} (see [plugins.{plugin}.host])"
        )))
    })
}

pub(crate) async fn fetch_audio_stream(
    http: &reqwest::Client,
    identifier: &str,
    resp: &Value,
    plugin: &str,
    stream_policy: &crate::ipc_client::StreamPolicy,
) -> Result<OpenedAudioStream, SourceError> {
    let hint_ext = resp
        .get("hint_ext")
        .and_then(|v| v.as_str())
        .map(str::to_string);

    if let Some(b64) = resp.get("bytes_base64").and_then(|v| v.as_str()) {
        use base64::Engine as _;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .map_err(|e| SourceError::Internal(format!("invalid bytes_base64: {e}")))?;
        return Ok(OpenedAudioStream {
            source: Box::new(Cursor::new(bytes)),
            hint_ext,
            url: None,
            headers: Vec::new(),
        });
    }

    let url = resp.get("url").and_then(|v| v.as_str()).ok_or_else(|| {
        SourceError::Internal(format!("plugin open_stream missing url for {identifier}"))
    })?;
    ensure_stream_allowed(url, plugin, stream_policy)?;

    let is_hls = resp
        .get("is_hls")
        .and_then(Value::as_bool)
        .unwrap_or_else(|| url.contains(".m3u8"));
    let mut headers = Vec::new();
    if let Some(hdrs) = resp.get("headers").and_then(|v| v.as_object()) {
        for (k, v) in hdrs {
            if let Some(val) = v.as_str() {
                headers.push((k.clone(), val.to_string()));
            }
        }
    } else if url.contains("googlevideo.com") {
        headers.push(("Origin".to_string(), "https://www.youtube.com".to_string()));
        headers.push((
            "Referer".to_string(),
            "https://www.youtube.com/".to_string(),
        ));
    }
    if is_hls {
        let hls_hint = match hint_ext.as_deref() {
            Some("ts") | None => Some("aac".to_string()),
            _ => hint_ext.clone(),
        };
        return Ok(OpenedAudioStream {
            source: Box::new(HlsMediaSource::spawn(
                http.clone(),
                url.to_string(),
                headers.clone(),
            )),
            hint_ext: hls_hint,
            url: Some(url.to_string()),
            headers,
        });
    }

    let source = HttpRangeSource::open(http.clone(), url.to_string(), headers.clone())
        .await
        .map_err(|error| {
            tracing::error!(
                identifier = %identifier,
                url_prefix = %url.chars().take(90).collect::<String>(),
                error = %error,
                "plugin stream HTTP failure"
            );
            error
        })?;

    Ok(OpenedAudioStream {
        source: Box::new(source),
        hint_ext,
        url: Some(url.to_string()),
        headers,
    })
}

fn decoded_from_track(track: &Track) -> Result<DecodedTrackData, SourceError> {
    if !track.encoded.trim().is_empty() {
        return DecodedTrackData::decode_base64(&track.encoded)
            .map_err(|e| SourceError::Internal(e.to_string()));
    }
    Ok(DecodedTrackData {
        version: TRACK_INFO_VERSION,
        title: track.info.title.clone(),
        author: track.info.author.clone(),
        length: track.info.length,
        identifier: track.info.identifier.clone(),
        is_stream: track.info.is_stream,
        uri: track.info.uri.clone(),
        artwork_url: track.info.artwork_url.clone(),
        isrc: track.info.isrc.clone(),
        source_name: track.info.source_name.clone(),
        source_details: Vec::new(),
        position: track.info.position,
    })
}

fn normalize_words(s: &str) -> Vec<String> {
    use unicode_normalization::UnicodeNormalization as _;
    use unicode_normalization::char::is_combining_mark;

    let folded: String = s
        .nfd()
        .filter(|c| !is_combining_mark(*c))
        .flat_map(char::to_lowercase)
        .collect();
    folded
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.chars().count() >= 2 || !w.is_ascii())
        .map(str::to_string)
        .collect()
}

fn unique_words(words: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::with_capacity(words.len());
    words
        .into_iter()
        .filter(|w| seen.insert(w.clone()))
        .collect()
}

fn meaningful_words(s: &str) -> Vec<String> {
    let words = normalize_words(s);
    let meaningful: Vec<String> = words
        .iter()
        .filter(|w| !NOISE_WORDS.contains(&w.as_str()))
        .cloned()
        .collect();
    if meaningful.is_empty() {
        unique_words(words)
    } else {
        unique_words(meaningful)
    }
}

fn score_mirror_candidate(original: &DecodedTrackData, cand: &Track) -> i64 {
    // ~30s preview clips are never a valid mirror for a full-length original.
    if original.length > 60_000 && cand.info.length > 0 && cand.info.length < 45_000 {
        return REJECTED_MIRROR_SCORE;
    }

    let isrc_match = matches!(
        (original.isrc.as_deref(), cand.info.isrc.as_deref()),
        (Some(a), Some(b)) if !a.is_empty() && a.eq_ignore_ascii_case(b)
    );
    if isrc_match {
        return STRONG_MIRROR_SCORE + 1_000;
    }

    let orig_title = meaningful_words(&original.title);
    let cand_title = unique_words(normalize_words(&cand.info.title));
    let cand_title_set: HashSet<&str> = cand_title.iter().map(String::as_str).collect();

    let orig_author = meaningful_words(&original.author);
    let cand_author = unique_words(normalize_words(&cand.info.author));
    let cand_author_set: HashSet<&str> = cand_author.iter().map(String::as_str).collect();

    let title_hits = orig_title
        .iter()
        .filter(|w| cand_title_set.contains(w.as_str()))
        .count();
    let author_hits = orig_author
        .iter()
        .filter(|w| cand_author_set.contains(w.as_str()) || cand_title_set.contains(w.as_str()))
        .count();

    // Nothing in common: an unrelated result that must never be played.
    if title_hits == 0 && author_hits == 0 {
        return REJECTED_MIRROR_SCORE;
    }

    let mut score: i64 = 0;

    if !orig_title.is_empty() {
        // Short titles carry less evidence than long ones, so weight them down.
        let max_tokens = i64::try_from(MAX_TITLE_WEIGHT_TOKENS).unwrap_or(1);
        let title_tokens = i64::try_from(orig_title.len()).unwrap_or(1).min(max_tokens);
        let weight = TITLE_WEIGHT * title_tokens / max_tokens;
        let hits = i64::try_from(title_hits).unwrap_or(0);
        let total = i64::try_from(orig_title.len()).unwrap_or(1);
        score += hits * weight / total;
        if title_hits == 0 {
            score -= NO_TITLE_MATCH_PENALTY;
        }
    }

    if orig_author.is_empty() {
        score += AUTHOR_WEIGHT;
    } else {
        let hits = i64::try_from(author_hits).unwrap_or(0);
        let total = i64::try_from(orig_author.len()).unwrap_or(1);
        score += hits * AUTHOR_WEIGHT / total;
        if author_hits == 0 {
            score -= MISSING_AUTHOR_PENALTY;
        }
    }

    if original.length > 0 && cand.info.length > 0 {
        let diff_secs = original.length.abs_diff(cand.info.length) / 1000;
        score += match diff_secs {
            0..=3 => 300,
            4..=8 => 200,
            9..=20 => 100,
            21..=40 => 0,
            41..=90 => -200,
            _ => -500,
        };
    }

    let orig_words: HashSet<&str> = orig_title
        .iter()
        .chain(orig_author.iter())
        .map(String::as_str)
        .collect();

    let unexpected_markers = cand_title
        .iter()
        .filter(|w| !orig_words.contains(w.as_str()) && VARIANT_MARKERS.contains(&w.as_str()))
        .count();
    score -= i64::try_from(unexpected_markers.min(3)).unwrap_or(0) * VARIANT_MARKER_PENALTY;

    let extra_words = cand_title
        .iter()
        .filter(|w| {
            !orig_words.contains(w.as_str())
                && !NOISE_WORDS.contains(&w.as_str())
                && !VARIANT_MARKERS.contains(&w.as_str())
        })
        .count();
    score -= i64::try_from(extra_words.min(4)).unwrap_or(0) * EXTRA_WORD_PENALTY;

    score
}

async fn open_mirror(
    registry: &SourceManagerRegistry,
    original: &DecodedTrackData,
    mirror_val: &Value,
) -> Result<OpenedAudioStream, SourceError> {
    let queries: Vec<&str> = match mirror_val {
        Value::String(s) => vec![s.as_str()],
        Value::Array(arr) => arr.iter().filter_map(|v| v.as_str()).collect(),
        _ => Vec::new(),
    };
    let mut ranked: Vec<(i64, Track)> = Vec::new();
    for query in queries {
        let loaded = Box::pin(registry.load_item(query)).await;
        let candidates = match loaded {
            LoadResult::Track(t) => vec![t],
            LoadResult::Search(list)
            | LoadResult::Playlist(cantus_protocol::Playlist { tracks: list, .. }) => list,
            LoadResult::Empty(_) | LoadResult::Error(_) => Vec::new(),
        };
        let mut scored: Vec<(i64, Track)> = candidates
            .into_iter()
            .map(|track| (score_mirror_candidate(original, &track), track))
            .filter(|(score, _)| *score > REJECTED_MIRROR_SCORE)
            .collect();
        scored.sort_by_key(|(score, _)| std::cmp::Reverse(*score));
        let strong = scored
            .first()
            .is_some_and(|(score, _)| *score >= STRONG_MIRROR_SCORE);
        ranked.extend(scored.into_iter().take(MAX_MIRROR_CANDIDATES));
        if strong {
            break;
        }
    }
    ranked.sort_by_key(|(score, _)| std::cmp::Reverse(*score));
    let mut seen = HashSet::new();
    ranked.retain(|(_, track)| seen.insert(track.info.identifier.clone()));
    let best_score = ranked
        .first()
        .map_or(REJECTED_MIRROR_SCORE, |(score, _)| *score);
    let confident = best_score >= MIN_MIRROR_SCORE;
    let floor = if confident {
        MIN_MIRROR_SCORE
    } else {
        REJECTED_MIRROR_SCORE + 1
    };
    for (score, track) in ranked
        .iter()
        .filter(|(score, _)| *score >= floor)
        .take(MAX_MIRROR_CANDIDATES)
    {
        let decoded = match decoded_from_track(track) {
            Ok(decoded) => decoded,
            Err(error) => {
                tracing::debug!(
                    target: "cantus::plugin",
                    title = %track.info.title,
                    %error,
                    "mirror candidate could not be decoded"
                );
                continue;
            }
        };
        match Box::pin(registry.open_stream(&decoded)).await {
            Ok(stream) => {
                tracing::debug!(
                    target: "cantus::plugin",
                    title = %original.title,
                    author = %original.author,
                    mirror_title = %track.info.title,
                    mirror_author = %track.info.author,
                    score,
                    "mirror resolved"
                );
                return Ok(stream);
            }
            Err(error) => {
                tracing::debug!(
                    target: "cantus::plugin",
                    title = %track.info.title,
                    score,
                    %error,
                    "mirror candidate failed to open"
                );
            }
        }
    }
    tracing::warn!(
        target: "cantus::plugin",
        title = %original.title,
        author = %original.author,
        best_score,
        confident,
        "no mirror candidate matched track"
    );
    Err(SourceError::Internal(
        "no mirror provider matched track".into(),
    ))
}

pub(crate) async fn resolve_open_stream(
    http: &reqwest::Client,
    mirror_registry: &OnceLock<Arc<SourceManagerRegistry>>,
    original: &DecodedTrackData,
    resp: &Value,
    plugin: &str,
    stream_policy: &crate::ipc_client::StreamPolicy,
) -> Result<OpenedAudioStream, SourceError> {
    if let Some(mirror_val) = resp.get("mirror") {
        let registry = mirror_registry
            .get()
            .ok_or_else(|| SourceError::Internal("mirror registry not initialized".into()))?;
        let mut chain = MIRROR_CHAIN
            .try_with(std::clone::Clone::clone)
            .unwrap_or_default();
        if chain.len() >= MAX_MIRROR_HOPS || !chain.insert(mirror_chain_key(original)) {
            return Err(SourceError::Internal(format!(
                "mirror resolution loop detected for {}:{}",
                original.source_name, original.identifier
            )));
        }
        return MIRROR_CHAIN
            .scope(chain, async {
                open_mirror(registry, original, mirror_val).await
            })
            .await;
    }
    fetch_audio_stream(http, &original.identifier, resp, plugin, stream_policy).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use cantus_protocol::TrackInfo;
    use cantus_sources::SourceManager;
    use serde_json::Map;

    fn original(title: &str, author: &str, length: i64) -> DecodedTrackData {
        DecodedTrackData {
            version: TRACK_INFO_VERSION,
            title: title.to_string(),
            author: author.to_string(),
            length,
            identifier: "original".to_string(),
            is_stream: false,
            uri: None,
            artwork_url: None,
            isrc: None,
            source_name: "spotify".to_string(),
            source_details: Vec::new(),
            position: 0,
        }
    }

    fn candidate(title: &str, author: &str, length: i64) -> Track {
        candidate_with_id(title, author, length, &format!("{title}-{author}"))
    }

    fn candidate_with_id(title: &str, author: &str, length: i64, id: &str) -> Track {
        Track {
            encoded: String::new(),
            info: TrackInfo {
                identifier: id.to_string(),
                is_seekable: true,
                author: author.to_string(),
                length,
                is_stream: false,
                position: 0,
                title: title.to_string(),
                uri: None,
                source_name: "youtube".to_string(),
                artwork_url: None,
                isrc: None,
            },
            plugin_info: Map::new(),
            user_data: Map::new(),
        }
    }

    struct FakeSearch;

    #[async_trait::async_trait]
    impl SourceManager for FakeSearch {
        fn source_name(&self) -> &'static str {
            "youtube"
        }

        async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
            let (title, author, length, id) = if identifier.starts_with("ytmsearch:") {
                (
                    "Redline Horizon",
                    "MAULIDYA PUTRI PRATIWI 4RX",
                    157_000,
                    "noise",
                )
            } else if identifier.starts_with("ytsearch:") {
                ("DJ Gontran - Redline", "frozenwave.", 170_000, "good")
            } else {
                return Ok(None);
            };
            Ok(Some(LoadResult::Search(vec![candidate_with_id(
                title, author, length, id,
            )])))
        }

        async fn open_stream(
            &self,
            track: &DecodedTrackData,
        ) -> Result<OpenedAudioStream, SourceError> {
            if track.identifier == "good" {
                Ok(OpenedAudioStream {
                    source: Box::new(Cursor::new(Vec::new())),
                    hint_ext: Some("opus".to_string()),
                    url: Some("https://example.test/good".to_string()),
                    headers: Vec::new(),
                })
            } else {
                Err(SourceError::Internal("unexpected candidate".to_string()))
            }
        }
    }

    #[tokio::test]
    async fn mirror_resolution_skips_weak_search_engine_results() {
        let mut registry = SourceManagerRegistry::new();
        registry.register(Arc::new(FakeSearch));
        let track = original("Redline", "DJ Gontran", 170_000);
        let queries = serde_json::json!([
            "ytmsearch:redline dj gontran",
            "ytsearch:redline dj gontran",
        ]);

        let stream = open_mirror(&registry, &track, &queries)
            .await
            .expect("mirror should resolve");
        assert_eq!(stream.url.as_deref(), Some("https://example.test/good"));
    }

    #[test]
    fn youtube_music_noise_loses_to_youtube_match() {
        let track = original("Redline", "DJ Gontran", 170_000);
        let noise = candidate("Redline Horizon", "MAULIDYA PUTRI PRATIWI 4RX", 157_000);
        let match_ = candidate("DJ Gontran - Redline", "frozenwave.", 170_000);

        let noise_score = score_mirror_candidate(&track, &noise);
        let match_score = score_mirror_candidate(&track, &match_);

        assert!(noise_score < MIN_MIRROR_SCORE, "noise scored {noise_score}");
        assert!(
            match_score >= STRONG_MIRROR_SCORE,
            "match scored {match_score}"
        );
        assert!(match_score > noise_score);
    }

    #[test]
    fn preview_clips_are_rejected() {
        let track = original("Song", "Artist", 180_000);
        let preview = candidate("Song", "Artist", 30_000);
        assert_eq!(
            score_mirror_candidate(&track, &preview),
            REJECTED_MIRROR_SCORE
        );
    }

    #[test]
    fn unrelated_results_are_rejected() {
        let track = original("Redline", "DJ Gontran", 170_000);
        let unrelated = candidate("Limerence", "Dr. Deimos", 254_000);
        assert_eq!(
            score_mirror_candidate(&track, &unrelated),
            REJECTED_MIRROR_SCORE
        );
    }

    #[test]
    fn unexpected_variants_rank_below_the_clean_match() {
        let track = original("SOLO FUNK", "DJREWM", 115_000);
        let clean = candidate("SOLO FUNK", "DJREWM", 115_000);
        let slowed = candidate("SOLO FUNK (SLOWED)", "DJREWM", 129_000);

        let clean_score = score_mirror_candidate(&track, &clean);
        let slowed_score = score_mirror_candidate(&track, &slowed);

        assert!(
            clean_score >= STRONG_MIRROR_SCORE,
            "clean scored {clean_score}"
        );
        assert!(
            clean_score > slowed_score,
            "{clean_score} <= {slowed_score}"
        );
    }

    #[test]
    fn other_songs_by_the_same_artist_are_not_confident_matches() {
        let track = original("SOLO FUNK", "avior", 133_000);
        let other = candidate("FUNKY", "avior", 136_000);
        let score = score_mirror_candidate(&track, &other);
        assert!(score < MIN_MIRROR_SCORE, "other song scored {score}");
    }

    #[test]
    fn isrc_match_wins() {
        let mut track = original("Redline", "DJ Gontran", 170_000);
        track.isrc = Some("USUM71703861".to_string());
        let mut other = candidate("Some Upload", "Some Channel", 500_000);
        other.info.isrc = Some("usum71703861".to_string());

        let score = score_mirror_candidate(&track, &other);
        assert!(score >= STRONG_MIRROR_SCORE, "isrc score {score}");
    }

    #[test]
    fn folded_unicode_and_author_in_title_match() {
        let track = original("Café", "Beyoncé", 200_000);
        let cand = candidate("Beyonce - Cafe", "Beyonce", 200_000);
        let score = score_mirror_candidate(&track, &cand);
        assert!(score >= STRONG_MIRROR_SCORE, "unicode score {score}");
    }

    #[test]
    fn cjk_titles_match() {
        let track = original("夜に駆ける", "YOASOBI", 261_000);
        let cand = candidate("YOASOBI - 夜に駆ける", "Ayase", 261_000);
        let score = score_mirror_candidate(&track, &cand);
        assert!(score >= STRONG_MIRROR_SCORE, "cjk score {score}");
    }
}
