use crate::state::{AppState, ClientSession, GuildPlayer, now_ms};
use axum::body::Bytes;
use axum::extract::ws::{Message as WsMsg, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, patch, post};
use axum::{Json, Router, middleware};
use cantus_plugin_api::proto::HttpRequest as PluginHttpRequest;
use cantus_protocol::{
    DecodedTrackData, ErrorResponse, Git, Info, LoadResult, Message, Omissible, Player,
    PlayerUpdate, RoutePlannerFreeAddress, SearchType, Session, SessionUpdate, Track, TrackInfo,
    Version, VoiceState,
};
use cantus_voice::VoiceConnection;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde::Deserialize;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use tokio::sync::mpsc;
use tower_http::trace::TraceLayer;
use tracing::{info, warn};
use uuid::Uuid;

pub fn build_router(state: Arc<AppState>) -> Router {
    let api = Router::new()
        .route("/version", get(get_version))
        .route("/v4/info", get(get_info))
        .route("/v4/stats", get(get_stats))
        .route("/v4/loadtracks", get(load_tracks))
        .route("/v4/loadsearch", get(load_search))
        .route("/v4/lyrics", get(get_lyrics))
        .route(
            "/v4/sessions/{session_id}/players/{guild_id}/track/lyrics",
            get(get_player_lyrics),
        )
        .route(
            "/v4/sessions/{session_id}/players/{guild_id}/lyrics/subscribe",
            post(subscribe_lyrics).delete(unsubscribe_lyrics),
        )
        .route("/v4/decodetrack", get(decode_track))
        .route("/v4/decodetracks", post(decode_tracks))
        .route("/v4/sessions/{session_id}", patch(update_session))
        .route("/v4/sessions/{session_id}/players", get(get_players))
        .route(
            "/v4/sessions/{session_id}/players/{guild_id}",
            get(get_player).patch(update_player).delete(destroy_player),
        )
        .route("/v4/routeplanner/status", get(routeplanner_status))
        .route("/v4/routeplanner/free/address", post(routeplanner_free_addr))
        .route("/v4/routeplanner/free/all", post(routeplanner_free_all))
        .route("/v4/plugins/{plugin}/{*path}", any(plugin_http_proxy))
        .route("/v4/websocket", get(ws_handler))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            auth_middleware,
        ));

    let mut router = api;
    if state.config.metrics.prometheus.enabled {
        let ep = state.config.metrics.prometheus.endpoint.clone();
        router = router.route(&ep, get(get_metrics));
    }

    router
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn auth_middleware(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let path = req.uri().path().to_string();
    let expected = &state.config.lavalink.server.password;
    let provided = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok());

    if provided != Some(expected.as_str()) {
        return Err(json_error(
            StatusCode::UNAUTHORIZED,
            "Invalid password.",
            &path,
        ));
    }
    Ok(next.run(req).await)
}

struct ApiError(Box<Response>);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        *self.0
    }
}

fn json_error(status: StatusCode, message: &str, path: &str) -> ApiError {
    let body = ErrorResponse {
        timestamp: now_ms(),
        status: status.as_u16(),
        error: status.canonical_reason().unwrap_or("Error").to_string(),
        trace: None,
        message: message.to_string(),
        path: path.to_string(),
    };
    ApiError(Box::new((status, Json(body)).into_response()))
}

async fn get_version() -> &'static str {
    "4.0.0"
}

async fn get_info(State(state): State<Arc<AppState>>) -> Json<Info> {
    let disabled = state.config.disabled_filters();
    let all_filters = [
        "volume",
        "equalizer",
        "karaoke",
        "timescale",
        "tremolo",
        "vibrato",
        "distortion",
        "rotation",
        "channelMix",
        "lowPass",
    ];
    let mut filters: Vec<String> = all_filters
        .into_iter()
        .filter(|f| !disabled.iter().any(|d| d == f))
        .map(str::to_string)
        .collect();
    filters.extend(state.plugin_host.dsp_factories.keys().cloned());

    let mut plugins = state.plugin_host.plugin_infos.clone();
    for builtin in ["lavasearch-plugin", "lavalyrics-plugin", "lavasrc-plugin"] {
        if !plugins.iter().any(|p| p.name == builtin) {
            plugins.push(cantus_protocol::PluginInfo {
                name: builtin.into(),
                version: "1.0.0".into(),
            });
        }
    }

    Json(Info {
        version: Version::from_semver("4.0.0"),
        build_time: 0,
        git: Git {
            branch: "main".into(),
            commit: "cantus".into(),
            commit_time: 0,
        },
        jvm: "rustc-native".into(),
        lavaplayer: "cantus-audio-0.1.0".into(),
        source_managers: state.sources.source_names(),
        filters,
        plugins,
    })
}

async fn get_stats(State(state): State<Arc<AppState>>) -> Json<cantus_protocol::Stats> {
    Json(state.collect_stats(false))
}

#[derive(Deserialize)]
struct LoadTracksQuery {
    identifier: String,
}

async fn load_tracks(
    State(state): State<Arc<AppState>>,
    Query(q): Query<LoadTracksQuery>,
) -> Json<LoadResult> {
    let res = state.sources.load_item(&q.identifier).await;
    info!(identifier = %q.identifier, "loadtracks request completed");
    Json(res)
}

#[derive(Deserialize)]
struct LoadSearchQuery {
    query: String,
    #[serde(default)]
    types: Option<String>,
}

async fn load_search(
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
            info!(query = %q.query, "loadsearch request completed");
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
struct LyricsQuery {
    track: String,
    #[serde(default)]
    skip_track_source: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlayerLyricsQuery {
    #[serde(default)]
    skip_track_source: bool,
}

async fn get_lyrics(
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

async fn get_player_lyrics(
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

async fn subscribe_lyrics(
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
    Ok(StatusCode::NO_CONTENT)
}

async fn unsubscribe_lyrics(
    State(state): State<Arc<AppState>>,
    Path((session_id, guild_id)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    subscribe_lyrics(State(state), Path((session_id, guild_id))).await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DecodeTrackQuery {
    encoded_track: String,
}

async fn decode_track(
    Query(q): Query<DecodeTrackQuery>,
) -> Result<Json<Track>, ApiError> {
    decode_to_protocol_track(&q.encoded_track)
        .map(Json)
        .map_err(|e| json_error(StatusCode::BAD_REQUEST, &e, "/v4/decodetrack"))
}

async fn decode_tracks(Json(encoded_list): Json<Vec<String>>) -> Result<Json<Vec<Track>>, ApiError> {
    let mut out = Vec::with_capacity(encoded_list.len());
    for enc in &encoded_list {
        match decode_to_protocol_track(enc) {
            Ok(t) => out.push(t),
            Err(e) => return Err(json_error(StatusCode::BAD_REQUEST, &e, "/v4/decodetracks")),
        }
    }
    Ok(Json(out))
}

fn decode_to_protocol_track(encoded: &str) -> Result<Track, String> {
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

async fn update_session(
    State(state): State<Arc<AppState>>,
    Path(session_id): Path<String>,
    Json(update): Json<SessionUpdate>,
) -> Result<Json<Session>, ApiError> {
    let Some(sess) = state.sessions.read().get(&session_id).cloned() else {
        return Err(json_error(
            StatusCode::NOT_FOUND,
            "Session not found.",
            &format!("/v4/sessions/{session_id}"),
        ));
    };
    let mut guard = sess.lock();
    if let Omissible::Present(r) = update.resuming {
        guard.resuming = r;
    }
    if let Omissible::Present(t) = update.timeout {
        guard.timeout_secs = t;
    }
    let resp = Session {
        resuming: guard.resuming,
        timeout: guard.timeout_secs,
    };
    drop(guard);
    Ok(Json(resp))
}

async fn get_players(
    State(state): State<Arc<AppState>>,
    Path(session_id): Path<String>,
) -> Result<Json<Vec<Player>>, ApiError> {
    let Some(sess) = state.sessions.read().get(&session_id).cloned() else {
        return Err(json_error(
            StatusCode::NOT_FOUND,
            "Session not found.",
            &format!("/v4/sessions/{session_id}/players"),
        ));
    };
    let players = sess
        .lock()
        .players
        .values()
        .map(GuildPlayer::to_protocol_player)
        .collect();
    Ok(Json(players))
}

async fn get_player(
    State(state): State<Arc<AppState>>,
    Path((session_id, guild_id)): Path<(String, String)>,
) -> Result<Json<Player>, ApiError> {
    let Some(sess) = state.sessions.read().get(&session_id).cloned() else {
        return Err(json_error(
            StatusCode::NOT_FOUND,
            "Session not found.",
            &format!("/v4/sessions/{session_id}/players/{guild_id}"),
        ));
    };
    let guard = sess.lock();
    let Some(gp) = guard.players.get(&guild_id) else {
        return Err(json_error(
            StatusCode::NOT_FOUND,
            "Player not found.",
            &format!("/v4/sessions/{session_id}/players/{guild_id}"),
        ));
    };
    let player = gp.to_protocol_player();
    drop(guard);
    Ok(Json(player))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdatePlayerQuery {
    #[serde(default)]
    no_replace: bool,
}

fn apply_player_sync_updates(
    state: &AppState,
    sess_arc: &Mutex<ClientSession>,
    guild_id: &str,
    path: &str,
    body: &PlayerUpdate,
) -> Result<cantus_audio::SharedAudioPlayer, ApiError> {
    let mut sess = sess_arc.lock();
    let uid = sess.user_id.clone();
    if !sess.players.contains_key(guild_id) {
        let audio = state
            .new_audio_player(guild_id.to_string())
            .map_err(|e| json_error(StatusCode::INTERNAL_SERVER_ERROR, &e, path))?;
        sess.players.insert(
            guild_id.to_string(),
            GuildPlayer {
                guild_id: guild_id.to_string(),
                audio,
                voice_state: VoiceState {
                    token: String::new(),
                    endpoint: String::new(),
                    session_id: String::new(),
                    channel_id: None,
                },
                voice_conn: None,
            },
        );
    }
    let gp = sess.players.get_mut(guild_id).unwrap();

    if let Omissible::Present(vol) = body.volume {
        gp.audio.lock().set_volume(vol);
    }
    if let Omissible::Present(paused) = body.paused {
        gp.audio.lock().set_paused(paused);
    }
    if let Omissible::Present(ref filters) = body.filters {
        gp.audio.lock().set_filters(filters.clone());
    }
    if let Omissible::Present(ref voice) = body.voice {
        let same_voice = gp.voice_state == *voice && gp.voice_conn.is_some();
        info!(
            guild_id = %guild_id,
            endpoint = %voice.endpoint,
            channel_id = ?voice.channel_id,
            session_id = %voice.session_id,
            same_voice,
            "received voice state update"
        );
        if !same_voice {
            gp.voice_state = voice.clone();
            gp.voice_conn = Some(VoiceConnection::connect(
                guild_id.to_string(),
                uid,
                voice.clone(),
                Arc::clone(&gp.audio),
                state.voice_events_tx.clone(),
            ));
        }
    }
    if let Omissible::Present(end_time) = body.end_time {
        gp.audio
            .lock()
            .set_end_time(end_time.map(|v| v.max(0).cast_unsigned()));
    }

    let audio_player = Arc::clone(&gp.audio);
    drop(sess);
    Ok(audio_player)
}

async fn start_proto_track(
    state: &AppState,
    audio_player: &cantus_audio::SharedAudioPlayer,
    guild_id: &str,
    path: &str,
    proto_track: Track,
    bounds: (Option<u64>, Option<u64>),
) -> Result<(), ApiError> {
    let (start_pos, end_ms) = bounds;
    let decoded = DecodedTrackData::decode_base64(&proto_track.encoded).map_err(|e| {
        tracing::error!(guild_id = %guild_id, error = %e, "failed to decode track");
        json_error(StatusCode::BAD_REQUEST, &e.to_string(), path)
    })?;
    let opened = state.sources.open_stream(&decoded).await.map_err(|e| {
        tracing::error!(guild_id = %guild_id, identifier = %decoded.identifier, error = %e, "failed to open stream");
        json_error(StatusCode::BAD_REQUEST, &e.to_string(), path)
    })?;
    let title = proto_track.info.title.clone();
    audio_player
        .lock()
        .play(
            proto_track,
            opened.source,
            opened.hint_ext.as_deref(),
            start_pos,
            end_ms,
        )
        .map_err(|e| {
            tracing::error!(guild_id = %guild_id, title = %title, error = %e, "failed to start audio player");
            json_error(StatusCode::BAD_REQUEST, &e.to_string(), path)
        })?;
    info!(guild_id = %guild_id, title = %title, "started playing track");
    Ok(())
}

async fn resolve_and_play_track(
    state: &AppState,
    audio_player: &cantus_audio::SharedAudioPlayer,
    guild_id: &str,
    path: &str,
    no_replace: bool,
    body: PlayerUpdate,
) -> Result<(), ApiError> {
    let track_action = match body.track {
        Omissible::Present(t) => Some((t.encoded, t.identifier, t.user_data)),
        Omissible::Omitted => match (body.encoded_track, body.identifier) {
            (Omissible::Present(enc), id) => Some((Omissible::Present(enc), id, Omissible::Omitted)),
            (Omissible::Omitted, Omissible::Present(id)) => {
                Some((Omissible::Omitted, Omissible::Present(id), Omissible::Omitted))
            }
            (Omissible::Omitted, Omissible::Omitted) => None,
        },
    };

    if let Some((enc_opt, id_opt, user_data_opt)) = track_action {
        let already_playing = audio_player.lock().current_track().is_some();
        if !(no_replace && already_playing) {
            let bounds = (
                body.position.into_option().map(|p| p.max(0).cast_unsigned()),
                body.end_time
                    .into_option()
                    .flatten()
                    .map(|e| e.max(0).cast_unsigned()),
            );
            match (enc_opt, id_opt) {
                (Omissible::Present(None), _) => {
                    audio_player.lock().stop();
                }
                (Omissible::Present(Some(encoded)), _) => {
                    let mut proto_track = decode_to_protocol_track(&encoded)
                        .map_err(|e| json_error(StatusCode::BAD_REQUEST, &e, path))?;
                    if let Omissible::Present(ud) = user_data_opt {
                        proto_track.user_data = ud;
                    }
                    start_proto_track(state, audio_player, guild_id, path, proto_track, bounds)
                        .await?;
                }
                (Omissible::Omitted, Omissible::Present(identifier)) => {
                    let loaded = state.sources.load_item(&identifier).await;
                    let mut proto_track = match loaded {
                        LoadResult::Track(t) => t,
                        LoadResult::Search(mut list) if !list.is_empty() => list.remove(0),
                        LoadResult::Playlist(mut pl) if !pl.tracks.is_empty() => pl.tracks.remove(0),
                        _ => {
                            return Err(json_error(
                                StatusCode::BAD_REQUEST,
                                "No track found for identifier.",
                                path,
                            ));
                        }
                    };
                    if let Omissible::Present(ud) = user_data_opt {
                        proto_track.user_data = ud;
                    }
                    start_proto_track(state, audio_player, guild_id, path, proto_track, bounds)
                        .await?;
                }
                (Omissible::Omitted, Omissible::Omitted) => {}
            }
        }
    } else if let Omissible::Present(pos) = body.position {
        audio_player
            .lock()
            .seek(pos.max(0).cast_unsigned())
            .map_err(|e| json_error(StatusCode::BAD_REQUEST, &e.to_string(), path))?;
    }
    Ok(())
}

async fn update_player(
    State(state): State<Arc<AppState>>,
    Path((session_id, guild_id)): Path<(String, String)>,
    Query(query): Query<UpdatePlayerQuery>,
    Json(body): Json<PlayerUpdate>,
) -> Result<Json<Player>, ApiError> {
    let path = format!("/v4/sessions/{session_id}/players/{guild_id}");
    if let Omissible::Present(ref filters) = body.filters {
        let invalid = filters.validate(&state.config.disabled_filters());
        if !invalid.is_empty() {
            return Err(json_error(
                StatusCode::BAD_REQUEST,
                &format!("Disabled filters used: {}", invalid.join(", ")),
                &path,
            ));
        }
    }

    let sess_arc = {
        let sessions = state.sessions.read();
        sessions
            .get(&session_id)
            .cloned()
            .ok_or_else(|| json_error(StatusCode::NOT_FOUND, "Session not found.", &path))?
    };

    let audio_player = apply_player_sync_updates(&state, &sess_arc, &guild_id, &path, &body)?;
    resolve_and_play_track(&state, &audio_player, &guild_id, &path, query.no_replace, body)
        .await?;

    let sess = sess_arc.lock();
    let gp = sess.players.get(&guild_id).unwrap();
    if gp.audio.lock().current_track().is_some()
        && !gp.voice_conn.as_ref().is_some_and(cantus_voice::VoiceConnection::is_connected)
    {
        warn!(guild_id = %guild_id, "track is playing but voice connection is not ready yet");
    }
    let proto = gp.to_protocol_player();
    drop(sess);
    Ok(Json(proto))
}

async fn destroy_player(
    State(state): State<Arc<AppState>>,
    Path((session_id, guild_id)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let Some(sess) = state.sessions.read().get(&session_id).cloned() else {
        return Err(json_error(
            StatusCode::NOT_FOUND,
            "Session not found.",
            &format!("/v4/sessions/{session_id}/players/{guild_id}"),
        ));
    };
    let removed = sess.lock().players.remove(&guild_id);
    if let Some(gp) = removed {
        gp.audio.lock().stop();
        if let Some(vc) = gp.voice_conn {
            vc.disconnect();
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn routeplanner_status(State(state): State<Arc<AppState>>) -> Response {
    state.route_planner.as_ref().and_then(|rp| rp.status()).map_or_else(
        || StatusCode::NO_CONTENT.into_response(),
        |st| Json(st).into_response(),
    )
}

async fn routeplanner_free_addr(
    State(state): State<Arc<AppState>>,
    Json(body): Json<RoutePlannerFreeAddress>,
) -> Result<StatusCode, ApiError> {
    let Some(rp) = &state.route_planner else {
        return Err(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Route planner is not enabled.",
            "/v4/routeplanner/free/address",
        ));
    };
    let ip: IpAddr = body.address.parse().map_err(|_| {
        json_error(
            StatusCode::BAD_REQUEST,
            "Invalid IP address.",
            "/v4/routeplanner/free/address",
        )
    })?;
    rp.free_address(ip);
    Ok(StatusCode::NO_CONTENT)
}

async fn routeplanner_free_all(State(state): State<Arc<AppState>>) -> Result<StatusCode, ApiError> {
    let Some(rp) = &state.route_planner else {
        return Err(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Route planner is not enabled.",
            "/v4/routeplanner/free/all",
        ));
    };
    rp.free_all();
    Ok(StatusCode::NO_CONTENT)
}

async fn plugin_http_proxy(
    State(state): State<Arc<AppState>>,
    Path((plugin, subpath)): Path<(String, String)>,
    req: Request,
) -> Response {
    let method = req.method().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let mut headers = HashMap::new();
    for (k, v) in req.headers() {
        if let Ok(val) = v.to_str() {
            headers.insert(k.to_string(), val.to_string());
        }
    }
    let body: Bytes = axum::body::to_bytes(req.into_body(), 10 * 1024 * 1024)
        .await
        .unwrap_or_default();

    let plugin_req = PluginHttpRequest {
        method,
        path: format!("/{subpath}"),
        query,
        headers,
        body: body.to_vec(),
    };

    match state.plugin_host.handle_http(&plugin, plugin_req).await {
        Some(Ok(resp)) => {
            let status = u16::try_from(resp.status)
                .ok()
                .and_then(|c| StatusCode::from_u16(c).ok())
                .unwrap_or(StatusCode::OK);
            (status, resp.body).into_response()
        }
        Some(Err(e)) => json_error(
            StatusCode::BAD_GATEWAY,
            &e.to_string(),
            &format!("/v4/plugins/{plugin}/{subpath}"),
        )
        .into_response(),
        None => json_error(
            StatusCode::NOT_FOUND,
            "Plugin not found.",
            &format!("/v4/plugins/{plugin}/{subpath}"),
        )
        .into_response(),
    }
}

async fn get_metrics(State(state): State<Arc<AppState>>) -> String {
    let st = state.collect_stats(false);
    format!(
        "# HELP lavalink_players_total Total number of players\n\
         # TYPE lavalink_players_total gauge\n\
         lavalink_players_total {}\n\
         # HELP lavalink_playing_players Number of playing players\n\
         # TYPE lavalink_playing_players gauge\n\
         lavalink_playing_players {}\n\
         # HELP lavalink_uptime_ms Server uptime in milliseconds\n\
         # TYPE lavalink_uptime_ms counter\n\
         lavalink_uptime_ms {}\n",
        st.players, st.playing_players, st.uptime
    )
}

async fn ws_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    let user_id = headers
        .get("user-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .ok_or_else(|| json_error(StatusCode::BAD_REQUEST, "Missing User-Id header.", "/v4/websocket"))?;

    let client_name = headers
        .get("client-name")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();

    let resume_id = headers
        .get("session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    Ok(ws.on_upgrade(move |socket| handle_ws(socket, state, user_id, client_name, resume_id)))
}

async fn handle_ws(
    socket: WebSocket,
    state: Arc<AppState>,
    user_id: String,
    client_name: String,
    resume_id: Option<String>,
) {
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
    let (session_id, resumed) = {
        let mut sessions = state.sessions.write();
        if let Some(id) = resume_id.as_deref()
            && let Some(existing) = sessions.get(id)
            && existing.lock().resuming
        {
            existing.lock().ws_tx = Some(tx.clone());
            (id.to_string(), true)
        } else {
            let new_id = Uuid::new_v4().to_string();
            sessions.insert(
                new_id.clone(),
                Arc::new(Mutex::new(ClientSession {
                    user_id,
                    resuming: false,
                    timeout_secs: 60,
                    players: HashMap::new(),
                    ws_tx: Some(tx.clone()),
                })),
            );
            drop(sessions);
            (new_id, false)
        }
    };

    info!(
        session_id = %session_id,
        client_name = %client_name,
        resumed,
        "WebSocket client connected"
    );
    let _ = tx.send(Message::Ready {
        resumed,
        session_id: session_id.clone(),
    });

    let (mut ws_tx, mut ws_rx) = socket.split();
    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if let Ok(json) = serde_json::to_string(&msg)
                && ws_tx.send(WsMsg::Text(json.into())).await.is_err()
            {
                break;
            }
        }
    });

    while let Some(Ok(msg)) = ws_rx.next().await {
        if matches!(msg, WsMsg::Close(_)) {
            break;
        }
    }

    writer.abort();
    let should_remove = {
        let sessions = state.sessions.read();
        sessions
            .get(&session_id)
            .is_some_and(|s| {
                let mut g = s.lock();
                g.ws_tx = None;
                !g.resuming
            })
    };
    if should_remove {
        state.sessions.write().remove(&session_id);
    }
    info!(session_id = %session_id, "WebSocket client disconnected");
}
