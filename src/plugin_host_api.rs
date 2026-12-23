use crate::routes::{ApiError, destroy_player_state, update_player_state, update_session_state};
use crate::state::AppState;
use crate::state::GuildPlayer;
use async_trait::async_trait;
use cantus_plugin_host::{CoreHostApi, HostCallError};
use cantus_protocol::{Omissible, PlayerUpdate, SessionUpdate};
use serde_json::{Value, json};
use std::sync::{Arc, Weak};

/// Bridges host functions implemented by the Cantus binary into the plugin host.
pub struct AppHostApi {
    state: Weak<AppState>,
}

impl AppHostApi {
    #[must_use]
    pub const fn new(state: Weak<AppState>) -> Self {
        Self { state }
    }
}

#[async_trait]
impl CoreHostApi for AppHostApi {
    async fn call(&self, function: &str, params: Value) -> Result<Value, HostCallError> {
        let state = self.state.upgrade().ok_or_else(|| {
            HostCallError::new("unavailable", "Cantus host state is no longer available")
        })?;
        match function {
            "sessions.list" => Ok(sessions_list(&state)),
            "sessions.get" => sessions_get(&state, &params),
            "sessions.update" => sessions_update(&state, &params),
            "players.list" => players_list(&state, &params),
            "players.get" => players_get(&state, &params),
            "players.update" => players_update(&state, &params).await,
            "players.destroy" => players_destroy(&state, &params),
            other => Err(HostCallError::new(
                "unknown_method",
                format!("unknown host function `{other}`"),
            )),
        }
    }
}

fn invalid_request(message: impl Into<String>) -> HostCallError {
    HostCallError::new("invalid_request", message)
}

fn not_found(message: impl Into<String>) -> HostCallError {
    HostCallError::new("not_found", message)
}

fn require_str<'a>(params: &'a Value, key: &str) -> Result<&'a str, HostCallError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid_request(format!("`{key}` must be a non-empty string")))
}

fn optional_bool(params: &Value, key: &str) -> Result<Option<bool>, HostCallError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_bool()
            .map(Some)
            .ok_or_else(|| invalid_request(format!("`{key}` must be a boolean"))),
    }
}

fn map_api_error(error: &ApiError) -> HostCallError {
    let code = match error.status().as_u16() {
        400 | 422 => "invalid_request",
        404 => "not_found",
        403 => "forbidden",
        _ => "internal",
    };
    HostCallError::new(code, error.message().to_string())
}

fn session_summary(state: &AppState, session_id: &str) -> Result<Value, HostCallError> {
    let Some(session) = state.sessions.read().get(session_id).cloned() else {
        return Err(not_found(format!("session `{session_id}` not found")));
    };
    let (resuming, timeout, players) = {
        let guard = session.lock();
        let mut players: Vec<String> = guard.players.keys().cloned().collect();
        players.sort_unstable();
        (guard.resuming, guard.timeout_secs, players)
    };
    Ok(json!({
        "sessionId": session_id,
        "resuming": resuming,
        "timeout": timeout,
        "players": players,
    }))
}

fn sessions_list(state: &AppState) -> Value {
    let mut sessions: Vec<_> = state
        .sessions
        .read()
        .iter()
        .map(|(id, session)| (id.clone(), Arc::clone(session)))
        .collect();
    sessions.sort_by(|left, right| left.0.cmp(&right.0));
    let mut output = Vec::with_capacity(sessions.len());
    for (session_id, session) in sessions {
        let (resuming, timeout, players) = {
            let guard = session.lock();
            let mut players: Vec<String> = guard.players.keys().cloned().collect();
            players.sort_unstable();
            (guard.resuming, guard.timeout_secs, players)
        };
        output.push(json!({
            "sessionId": session_id,
            "resuming": resuming,
            "timeout": timeout,
            "players": players,
        }));
    }
    Value::Array(output)
}

fn sessions_get(state: &AppState, params: &Value) -> Result<Value, HostCallError> {
    let session_id = require_str(params, "sessionId")?;
    session_summary(state, session_id)
}

fn sessions_update(state: &AppState, params: &Value) -> Result<Value, HostCallError> {
    let session_id = require_str(params, "sessionId")?;
    let mut update = SessionUpdate::default();
    if let Some(value) = params.get("resuming").filter(|value| !value.is_null()) {
        let resuming = value
            .as_bool()
            .ok_or_else(|| invalid_request("`resuming` must be a boolean"))?;
        update.resuming = Omissible::Present(resuming);
    }
    if let Some(value) = params.get("timeout").filter(|value| !value.is_null()) {
        let timeout = value
            .as_i64()
            .ok_or_else(|| invalid_request("`timeout` must be an integer"))?;
        update.timeout = Omissible::Present(timeout);
    }
    let session =
        update_session_state(state, session_id, &update).map_err(|error| map_api_error(&error))?;
    serde_json::to_value(session).map_err(|error| HostCallError::new("internal", error.to_string()))
}

fn players_list(state: &AppState, params: &Value) -> Result<Value, HostCallError> {
    let requested_session = match params.get("sessionId") {
        None | Some(Value::Null) => None,
        Some(_) => Some(require_str(params, "sessionId")?.to_string()),
    };
    if let Some(session_id) = requested_session {
        let Some(session) = state.sessions.read().get(&session_id).cloned() else {
            return Err(not_found(format!("session `{session_id}` not found")));
        };
        let mut players: Vec<_> = {
            let guard = session.lock();
            guard
                .players
                .values()
                .map(GuildPlayer::to_protocol_player)
                .collect()
        };
        players.sort_by(|left, right| left.guild_id.cmp(&right.guild_id));
        return players
            .into_iter()
            .map(|player| encode_player(&session_id, player))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array);
    }

    let mut sessions: Vec<_> = state
        .sessions
        .read()
        .iter()
        .map(|(id, session)| (id.clone(), Arc::clone(session)))
        .collect();
    sessions.sort_by(|left, right| left.0.cmp(&right.0));
    let mut output = Vec::new();
    for (session_id, session) in sessions {
        let mut players: Vec<_> = {
            let guard = session.lock();
            guard
                .players
                .values()
                .map(GuildPlayer::to_protocol_player)
                .collect()
        };
        players.sort_by(|left, right| left.guild_id.cmp(&right.guild_id));
        for player in players {
            output.push(encode_player(&session_id, player)?);
        }
    }
    Ok(Value::Array(output))
}

fn encode_player(
    session_id: &str,
    player: cantus_protocol::Player,
) -> Result<Value, HostCallError> {
    let player = serde_json::to_value(player)
        .map_err(|error| HostCallError::new("internal", error.to_string()))?;
    Ok(json!({
        "sessionId": session_id,
        "player": player,
    }))
}

fn players_get(state: &AppState, params: &Value) -> Result<Value, HostCallError> {
    let session_id = require_str(params, "sessionId")?;
    let guild_id = require_str(params, "guildId")?;
    let Some(session) = state.sessions.read().get(session_id).cloned() else {
        return Err(not_found(format!("session `{session_id}` not found")));
    };
    let player = session
        .lock()
        .players
        .get(guild_id)
        .map(GuildPlayer::to_protocol_player);
    let Some(player) = player else {
        return Err(not_found(format!(
            "player `{guild_id}` not found in session `{session_id}`"
        )));
    };
    serde_json::to_value(player).map_err(|error| HostCallError::new("internal", error.to_string()))
}

async fn players_update(state: &AppState, params: &Value) -> Result<Value, HostCallError> {
    let session_id = require_str(params, "sessionId")?;
    let guild_id = require_str(params, "guildId")?;
    let no_replace = optional_bool(params, "noReplace")?.unwrap_or(false);
    let body_value = params.get("body").cloned().unwrap_or_else(|| json!({}));
    let body: PlayerUpdate = serde_json::from_value(body_value)
        .map_err(|error| invalid_request(format!("invalid player update body: {error}")))?;
    let player = update_player_state(state, session_id, guild_id, no_replace, body)
        .await
        .map_err(|error| map_api_error(&error))?;
    serde_json::to_value(player).map_err(|error| HostCallError::new("internal", error.to_string()))
}

fn players_destroy(state: &AppState, params: &Value) -> Result<Value, HostCallError> {
    let session_id = require_str(params, "sessionId")?;
    let guild_id = require_str(params, "guildId")?;
    let destroyed =
        destroy_player_state(state, session_id, guild_id).map_err(|error| map_api_error(&error))?;
    Ok(json!({ "destroyed": destroyed }))
}
