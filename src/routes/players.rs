use super::tracks::decode_to_protocol_track;
use super::{ApiError, json_error};
use crate::state::{AppState, ClientSession, GuildPlayer};
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use cantus_audio::PlayerEvent;
use cantus_protocol::{
    AudioTrackEndReason, DecodedTrackData, Exception, LoadResult, Omissible, Player, PlayerUpdate,
    Session, SessionUpdate, Severity, Track, VoiceState,
};
use cantus_voice::VoiceConnection;
use parking_lot::Mutex;
use serde::Deserialize;
use std::sync::Arc;
use tracing::{info, warn};

pub(super) async fn update_session(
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

pub(super) async fn get_players(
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

pub(super) async fn get_player(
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
pub(super) struct UpdatePlayerQuery {
    #[serde(default)]
    no_replace: bool,
}

fn apply_player_sync_updates(
    state: &AppState,
    sess_arc: &Mutex<ClientSession>,
    session_id: &str,
    guild_id: &str,
    path: &str,
    body: &PlayerUpdate,
) -> Result<cantus_audio::SharedAudioPlayer, ApiError> {
    let mut sess = sess_arc.lock();
    let uid = sess.user_id.clone();
    if !sess.players.contains_key(guild_id) {
        let audio = state
            .new_audio_player(session_id.to_string(), guild_id.to_string())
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
                session_id.to_string(),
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

fn emit_track_load_failed(
    state: &AppState,
    session_id: &str,
    guild_id: &str,
    track: Track,
    message: String,
    cause: &str,
) {
    let _ = state.player_events_tx.send(PlayerEvent::TrackException {
        session_id: session_id.to_string(),
        guild_id: guild_id.to_string(),
        track: track.clone(),
        exception: Exception {
            message: Some(message),
            severity: Severity::Common,
            cause: cause.to_string(),
            cause_stack_trace: String::new(),
        },
    });
    let _ = state.player_events_tx.send(PlayerEvent::TrackEnd {
        session_id: session_id.to_string(),
        guild_id: guild_id.to_string(),
        track,
        reason: AudioTrackEndReason::LoadFailed,
    });
}

async fn start_proto_track(
    state: &AppState,
    audio_player: &cantus_audio::SharedAudioPlayer,
    session_id: &str,
    guild_id: &str,
    path: &str,
    proto_track: Track,
    bounds: (Option<u64>, Option<u64>),
) -> Result<(), ApiError> {
    let (start_pos, end_ms) = bounds;
    tracing::debug!(guild_id = %guild_id, title = %proto_track.info.title, "decoding track");
    let decoded = match DecodedTrackData::decode_base64(&proto_track.encoded) {
        Ok(d) => d,
        Err(e) => {
            tracing::error!(guild_id = %guild_id, error = %e, "failed to decode track");
            let msg = e.to_string();
            emit_track_load_failed(
                state,
                session_id,
                guild_id,
                proto_track,
                msg.clone(),
                "cantus_protocol::TrackCodecError",
            );
            return Err(json_error(StatusCode::BAD_REQUEST, &msg, path));
        }
    };
    tracing::debug!(guild_id = %guild_id, source = %decoded.source_name, identifier = %decoded.identifier, "opening stream");
    let opened = match state.sources.open_stream(&decoded).await {
        Ok(o) => o,
        Err(e) => {
            tracing::error!(guild_id = %guild_id, identifier = %decoded.identifier, error = %e, "failed to open stream");
            let msg = e.to_string();
            emit_track_load_failed(
                state,
                session_id,
                guild_id,
                proto_track,
                msg.clone(),
                "cantus_sources::SourceError",
            );
            return Err(json_error(StatusCode::BAD_REQUEST, &msg, path));
        }
    };
    let title = proto_track.info.title.clone();
    tracing::debug!(guild_id = %guild_id, title = %title, hint_ext = ?opened.hint_ext, "starting audio decoder");
    let player_clone = Arc::clone(audio_player);
    let title_err = title.clone();
    let track_for_play = proto_track.clone();
    let decode_res = tokio::task::spawn_blocking(move || {
        let audio_decoder = cantus_audio::open_decoder(
            opened.source,
            opened.hint_ext.as_deref(),
            opened.url.clone(),
            opened.headers.clone(),
            start_pos,
        )?;
        player_clone
            .lock()
            .play_decoder(track_for_play, audio_decoder, start_pos, end_ms);
        Ok::<(), cantus_audio::AudioDecodeError>(())
    })
    .await;

    match decode_res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::error!(guild_id = %guild_id, title = %title_err, error = %e, "failed to start audio player");
            let msg = e.to_string();
            emit_track_load_failed(
                state,
                session_id,
                guild_id,
                proto_track,
                msg.clone(),
                "cantus_audio::AudioDecodeError",
            );
            return Err(json_error(StatusCode::BAD_REQUEST, &msg, path));
        }
        Err(e) => {
            tracing::error!(guild_id = %guild_id, title = %title_err, error = %e, "audio decoder task panicked");
            let msg = e.to_string();
            emit_track_load_failed(
                state,
                session_id,
                guild_id,
                proto_track,
                msg.clone(),
                "tokio::task::JoinError",
            );
            return Err(json_error(StatusCode::INTERNAL_SERVER_ERROR, &msg, path));
        }
    }
    info!(guild_id = %guild_id, title = %title, "started playing track");
    Ok(())
}

async fn resolve_and_play_track(
    state: &AppState,
    audio_player: &cantus_audio::SharedAudioPlayer,
    session_id: &str,
    guild_id: &str,
    path: &str,
    no_replace: bool,
    body: PlayerUpdate,
) -> Result<(), ApiError> {
    let track_action = match body.track {
        Omissible::Present(t) => Some((t.encoded, t.identifier, t.user_data)),
        Omissible::Omitted => match (body.encoded_track, body.identifier) {
            (Omissible::Present(enc), id) => {
                Some((Omissible::Present(enc), id, Omissible::Omitted))
            }
            (Omissible::Omitted, Omissible::Present(id)) => Some((
                Omissible::Omitted,
                Omissible::Present(id),
                Omissible::Omitted,
            )),
            (Omissible::Omitted, Omissible::Omitted) => None,
        },
    };

    if let Some((enc_opt, id_opt, user_data_opt)) = track_action {
        let already_playing = audio_player.lock().current_track().is_some();
        if !(no_replace && already_playing) {
            let bounds = (
                body.position
                    .into_option()
                    .map(|p| p.max(0).cast_unsigned()),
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
                    start_proto_track(
                        state,
                        audio_player,
                        session_id,
                        guild_id,
                        path,
                        proto_track,
                        bounds,
                    )
                    .await?;
                }
                (Omissible::Omitted, Omissible::Present(identifier)) => {
                    let loaded = state.sources.load_item(&identifier).await;
                    let mut proto_track = match loaded {
                        LoadResult::Track(t) => t,
                        LoadResult::Search(mut list) if !list.is_empty() => list.remove(0),
                        LoadResult::Playlist(mut pl) if !pl.tracks.is_empty() => {
                            pl.tracks.remove(0)
                        }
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
                    start_proto_track(
                        state,
                        audio_player,
                        session_id,
                        guild_id,
                        path,
                        proto_track,
                        bounds,
                    )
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

pub(super) async fn update_player(
    State(state): State<Arc<AppState>>,
    Path((session_id, guild_id)): Path<(String, String)>,
    Query(query): Query<UpdatePlayerQuery>,
    Json(body): Json<PlayerUpdate>,
) -> Result<Json<Player>, ApiError> {
    let path = format!("/v4/sessions/{session_id}/players/{guild_id}");
    tracing::debug!(
        guild_id = %guild_id,
        has_track = matches!(body.track, Omissible::Present(_)),
        has_encoded = matches!(body.encoded_track, Omissible::Present(_)),
        has_identifier = matches!(body.identifier, Omissible::Present(_)),
        has_voice = matches!(body.voice, Omissible::Present(_)),
        "received update_player"
    );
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

    let audio_player =
        apply_player_sync_updates(&state, &sess_arc, &session_id, &guild_id, &path, &body)?;
    let bg_state = Arc::clone(&state);
    let bg_audio = Arc::clone(&audio_player);
    let bg_session = session_id.clone();
    let bg_guild = guild_id.clone();
    let bg_path = path;
    tokio::spawn(async move {
        if let Err(err) = resolve_and_play_track(
            &bg_state,
            &bg_audio,
            &bg_session,
            &bg_guild,
            &bg_path,
            query.no_replace,
            body,
        )
        .await
        {
            tracing::error!(guild_id = %bg_guild, "background track resolve/play failed (status={:?})", err.into_response().status());
        }
    });

    let sess = sess_arc.lock();
    let gp = sess.players.get(&guild_id).unwrap();
    if gp.audio.lock().current_track().is_some()
        && !gp
            .voice_conn
            .as_ref()
            .is_some_and(cantus_voice::VoiceConnection::is_connected)
    {
        warn!(guild_id = %guild_id, "track is playing but voice connection is not ready yet");
    }
    let proto = gp.to_protocol_player();
    drop(sess);
    Ok(Json(proto))
}

pub(super) async fn destroy_player(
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
