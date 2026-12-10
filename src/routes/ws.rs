use super::{ApiError, json_error};
use crate::state::{AppState, ClientSession};
use axum::extract::State;
use axum::extract::ws::{Message as WsMsg, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use cantus_protocol::Message;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::info;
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
            pending_events: Mutex::new(Vec::new()),
        })),
    );
    drop(sessions);
    (new_id, false)
}

async fn handle_ws(
    socket: WebSocket,
    state: Arc<AppState>,
    user_id: String,
    client_name: String,
    resume_id: Option<String>,
) {
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
    let (session_id, resumed) = setup_session(&state, &tx, user_id, resume_id.as_deref());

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
    if resumed {
        let pending = {
            let sessions = state.sessions.read();
            sessions
                .get(&session_id)
                .map(|s| std::mem::take(&mut *s.lock().pending_events.lock()))
                .unwrap_or_default()
        };
        for ev in pending {
            let _ = tx.send(ev);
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

    while let Some(Ok(msg)) = ws_rx.next().await {
        if matches!(msg, WsMsg::Close(_)) {
            break;
        }
    }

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
