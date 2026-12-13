use super::{ApiError, json_error};
use crate::state::AppState;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use cantus_protocol::{DecodedTrackData, LoadResult, SearchType, Track, TrackInfo};
use serde::Deserialize;
use std::sync::Arc;
use tracing::debug;

#[derive(Deserialize)]
pub(super) struct LoadTracksQuery {
    identifier: String,
}

pub(super) async fn load_tracks(
    State(state): State<Arc<AppState>>,
    Query(q): Query<LoadTracksQuery>,
) -> Json<LoadResult> {
    let res = state.sources.load_item(&q.identifier).await;
    let source = match &res {
        LoadResult::Track(t) => t.info.source_name.clone(),
        LoadResult::Playlist(pl) => pl
            .tracks
            .first()
            .map_or_else(String::new, |t| t.info.source_name.clone()),
        LoadResult::Search(list) => list
            .first()
            .map_or_else(String::new, |t| t.info.source_name.clone()),
        LoadResult::Empty(_) | LoadResult::Error(_) => String::new(),
    };
    let result_type = match &res {
        LoadResult::Track(_) => "track",
        LoadResult::Playlist(_) => "playlist",
        LoadResult::Search(_) => "search",
        LoadResult::Empty(_) => "empty",
        LoadResult::Error(_) => "error",
    };
    state.record_load_result(&source, result_type);
    debug!(identifier = %q.identifier, "loadtracks request completed");
    Json(res)
}

#[derive(Deserialize)]
pub(super) struct LoadSearchQuery {
    query: String,
    #[serde(default)]
    types: Option<String>,
}

pub(super) async fn load_search(
    State(state): State<Arc<AppState>>,
    Query(q): Query<LoadSearchQuery>,
) -> Result<Response, ApiError> {
    let types: Vec<SearchType> = q
        .types
        .as_deref()
        .unwrap_or("")
        .split(',')
        .filter_map(SearchType::from_name)
        .collect();

    match state.sources.load_search(&q.query, &types).await {
        Ok(Some(res)) => {
            debug!(query = %q.query, "loadsearch request completed");
            Ok((StatusCode::OK, Json(res)).into_response())
        }
        Ok(None) => Ok(StatusCode::NO_CONTENT.into_response()),
        Err(err) => Err(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &err.to_string(),
            "/v4/loadsearch",
        )),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LyricsQuery {
    track: String,
    #[serde(default)]
    skip_track_source: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PlayerLyricsQuery {
    #[serde(default)]
    skip_track_source: bool,
}

pub(super) async fn get_lyrics(
    State(state): State<Arc<AppState>>,
    Query(q): Query<LyricsQuery>,
) -> Result<Response, ApiError> {
    let decoded = DecodedTrackData::decode_base64(&q.track)
        .map_err(|e| json_error(StatusCode::BAD_REQUEST, &e.to_string(), "/v4/lyrics"))?;
    match state
        .sources
        .load_lyrics(&decoded, q.skip_track_source)
        .await
    {
        Ok(Some(lyrics)) => Ok((StatusCode::OK, Json(lyrics)).into_response()),
        Ok(None) => Ok(StatusCode::NO_CONTENT.into_response()),
        Err(err) => Err(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &err.to_string(),
            "/v4/lyrics",
        )),
    }
}

pub(super) async fn get_player_lyrics(
    State(state): State<Arc<AppState>>,
    Path((session_id, guild_id)): Path<(String, String)>,
    Query(q): Query<PlayerLyricsQuery>,
) -> Result<Response, ApiError> {
    let path = format!("/v4/sessions/{session_id}/players/{guild_id}/track/lyrics");
    let track = {
        let sessions = state.sessions.read();
        let session = sessions
            .get(&session_id)
            .ok_or_else(|| json_error(StatusCode::NOT_FOUND, "Session not found", &path))?;
        let session_guard = session.lock();
        let player = session_guard
            .players
            .get(&guild_id)
            .ok_or_else(|| json_error(StatusCode::NOT_FOUND, "Player not found", &path))?;
        let audio = Arc::clone(&player.audio);
        drop(session_guard);
        drop(sessions);
        audio
            .lock()
            .current_track()
            .ok_or_else(|| json_error(StatusCode::NOT_FOUND, "No track playing", &path))?
    };
    let decoded = DecodedTrackData::decode_base64(&track.encoded)
        .map_err(|e| json_error(StatusCode::BAD_REQUEST, &e.to_string(), &path))?;
    match state
        .sources
        .load_lyrics(&decoded, q.skip_track_source)
        .await
    {
        Ok(Some(lyrics)) => Ok((StatusCode::OK, Json(lyrics)).into_response()),
        Ok(None) => Ok(StatusCode::NO_CONTENT.into_response()),
        Err(err) => Err(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &err.to_string(),
            &path,
        )),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LyricsSubscribeQuery {
    #[serde(default)]
    skip_track_source: bool,
}

pub(super) async fn subscribe_lyrics(
    State(state): State<Arc<AppState>>,
    Path((session_id, guild_id)): Path<(String, String)>,
    Query(q): Query<LyricsSubscribeQuery>,
) -> Result<StatusCode, ApiError> {
    let path = format!("/v4/sessions/{session_id}/players/{guild_id}/lyrics/subscribe");
    let sessions = state.sessions.read();
    let session = sessions
        .get(&session_id)
        .ok_or_else(|| json_error(StatusCode::NOT_FOUND, "Session not found", &path))?;
    let has_player = session.lock().players.contains_key(&guild_id);
    drop(sessions);
    if !has_player {
        return Err(json_error(StatusCode::NOT_FOUND, "Player not found", &path));
    }
    crate::lyrics::subscribe(&state, &session_id, &guild_id, q.skip_track_source);
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn unsubscribe_lyrics(
    State(state): State<Arc<AppState>>,
    Path((session_id, guild_id)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let path = format!("/v4/sessions/{session_id}/players/{guild_id}/lyrics/subscribe");
    let sessions = state.sessions.read();
    let session = sessions
        .get(&session_id)
        .ok_or_else(|| json_error(StatusCode::NOT_FOUND, "Session not found", &path))?;
    let has_player = session.lock().players.contains_key(&guild_id);
    drop(sessions);
    if !has_player {
        return Err(json_error(StatusCode::NOT_FOUND, "Player not found", &path));
    }
    crate::lyrics::unsubscribe(&state, &session_id, &guild_id);
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DecodeTrackQuery {
    #[serde(default)]
    encoded_track: Option<String>,
    #[serde(default)]
    track: Option<String>,
}

pub(super) async fn decode_track(
    Query(q): Query<DecodeTrackQuery>,
) -> Result<Json<Track>, ApiError> {
    let Some(encoded) = q.encoded_track.or(q.track) else {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "No track to decode provided.",
            "/v4/decodetrack",
        ));
    };
    decode_to_protocol_track(&encoded)
        .map(Json)
        .map_err(|e| json_error(StatusCode::BAD_REQUEST, &e, "/v4/decodetrack"))
}

pub(super) async fn decode_tracks(
    Json(encoded_list): Json<Vec<String>>,
) -> Result<Json<Vec<Track>>, ApiError> {
    if encoded_list.is_empty() {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "No tracks to decode provided.",
            "/v4/decodetracks",
        ));
    }
    let mut out = Vec::with_capacity(encoded_list.len());
    for enc in &encoded_list {
        match decode_to_protocol_track(enc) {
            Ok(t) => out.push(t),
            Err(e) => return Err(json_error(StatusCode::BAD_REQUEST, &e, "/v4/decodetracks")),
        }
    }
    Ok(Json(out))
}

pub(super) fn decode_to_protocol_track(encoded: &str) -> Result<Track, String> {
    let d = DecodedTrackData::decode_base64(encoded).map_err(|e| e.to_string())?;
    Ok(Track {
        encoded: encoded.to_string(),
        info: TrackInfo {
            identifier: d.identifier,
            is_seekable: !d.is_stream,
            author: d.author,
            length: d.length,
            is_stream: d.is_stream,
            position: d.position,
            title: d.title,
            uri: d.uri,
            source_name: d.source_name,
            artwork_url: d.artwork_url,
            isrc: d.isrc,
        },
        plugin_info: serde_json::Map::default(),
        user_data: serde_json::Map::default(),
    })
}
