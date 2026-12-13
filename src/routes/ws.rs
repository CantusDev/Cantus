use super::{ApiError, json_error};
use crate::state::{AppState, ClientSession, now_ms};
use axum::extract::State;
use axum::extract::ws::{Message as WsMsg, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use cantus_protocol::Message;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use tokio::sync::mpsc;
use tracing::{info, warn};
use uuid::Uuid;

pub(super) async fn ws_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    let user_id = headers
        .get("user-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .ok_or_else(|| {
            json_error(
                StatusCode::BAD_REQUEST,
                "Missing User-Id header.",
                "/v4/websocket",
            )
        })?;
    if user_id.parse::<u64>().map_or(true, |id| id == 0) {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "Invalid User-Id header.",
            "/v4/websocket",
        ));
    }

    let client_name = headers
        .get("client-name")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();

    let resume_id = headers
        .get("session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let resumed = resume_id.as_deref().is_some_and(|id| {
        state
            .sessions
            .read()
            .get(id)
            .is_some_and(|sess| sess.lock().resuming)
    });

    let mut response =
        ws.on_upgrade(move |socket| handle_ws(socket, state, user_id, client_name, resume_id));
    response.headers_mut().insert(
        "session-resumed",
        HeaderValue::from_static(if resumed { "true" } else { "false" }),
    );
    Ok(response)
}

fn setup_session(
    state: &Arc<AppState>,
    tx: &mpsc::UnboundedSender<Message>,
    user_id: String,
    resume_id: Option<&str>,
) -> (String, bool) {
    let mut sessions = state.sessions.write();
    if let Some(id) = resume_id
        && let Some(existing) = sessions.get(id)
        && existing.lock().resuming
    {
        let mut g = existing.lock();
        g.ws_tx = Some(tx.clone());
        g.disconnected_at = None;
        drop(g);
        return (id.to_owned(), true);
    }

    let new_id = Uuid::new_v4().to_string();
    sessions.insert(
        new_id.clone(),
        Arc::new(Mutex::new(ClientSession {
            user_id,
            resuming: false,
            timeout_secs: 60,
            disconnected_at: None,
            players: HashMap::new(),
            ws_tx: Some(tx.clone()),
            pending_events: Mutex::new(VecDeque::new()),
            pending_drops: AtomicU64::new(0),
            events_sent: AtomicU64::new(0),
        })),
    );
    drop(sessions);
    (new_id, false)
}

fn resume_messages(state: &AppState, session_id: &str) -> Vec<Message> {
    let pending = {
        let sessions = state.sessions.read();
        sessions
            .get(session_id)
            .map(|s| std::mem::take(&mut *s.lock().pending_events.lock()))
            .unwrap_or_default()
    };
    let now = now_ms();
    let updates: Vec<Message> = {
        let sessions = state.sessions.read();
        sessions
            .get(session_id)
            .map(|sess| {
                let guard = sess.lock();
                guard
                    .players
                    .values()
                    .map(|gp| {
                        let (connected, ping) = gp
                            .voice_conn
                            .as_ref()
                            .map_or((false, -1), |c| (c.is_connected(), c.ping_ms()));
                        Message::PlayerUpdate {
                            state: gp.audio.lock().state(connected, ping, now),
                            guild_id: gp.guild_id.clone(),
                        }
                    })
                    .collect()
            })
            .unwrap_or_default()
    };
    pending.into_iter().chain(updates).collect()
}

async fn handle_ws(
    socket: WebSocket,
    state: Arc<AppState>,
    user_id: String,
    client_name: String,
    resume_id: Option<String>,
) {
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
    let (session_id, resumed) = setup_session(&state, &tx, user_id.clone(), resume_id.as_deref());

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
    state.dispatch_plugin_event(serde_json::json!({
        "type": "WebSocketOpenEvent",
        "sessionId": session_id,
        "userId": user_id,
    }));
    if resumed {
        for msg in resume_messages(&state, &session_id) {
            let _ = tx.send(msg);
        }
    }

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

    let mut close_code = 1000u16;
    let mut close_reason = String::new();
    let mut by_remote = false;
    while let Some(Ok(msg)) = ws_rx.next().await {
        match msg {
            WsMsg::Close(frame) => {
                if let Some(frame) = frame {
                    close_code = frame.code;
                    close_reason = frame.reason.to_string();
                    by_remote = true;
                }
                break;
            }
            WsMsg::Text(text) => {
                warn!(session_id = %session_id, message = %text, "Ignoring text message from client (binary messages only)");
            }
            WsMsg::Binary(_) | WsMsg::Ping(_) | WsMsg::Pong(_) => {}
        }
    }
    state.dispatch_plugin_event(serde_json::json!({
        "type": "WebSocketClosedEvent",
        "sessionId": session_id,
        "code": close_code,
        "reason": close_reason,
        "byRemote": by_remote,
    }));

    writer.abort();
    let should_remove = {
        let sessions = state.sessions.read();
        sessions.get(&session_id).is_some_and(|s| {
            let mut g = s.lock();
            g.ws_tx = None;
            if g.resuming {
                g.disconnected_at = Some(std::time::Instant::now());
                false
            } else {
                true
            }
        })
    };
    let removed = if should_remove {
        state.sessions.write().remove(&session_id)
    } else {
        None
    };
    if let Some(sess) = removed {
        let players = {
            let mut g = sess.lock();
            std::mem::take(&mut g.players)
        };
        for (_, gp) in players {
            gp.audio.lock().stop();
            if let Some(vc) = gp.voice_conn {
                vc.disconnect();
            }
        }
    }
    info!(session_id = %session_id, "WebSocket client disconnected");
}
