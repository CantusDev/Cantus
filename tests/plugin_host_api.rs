use cantus::config::AppConfig;
use cantus::plugin_host_api::AppHostApi;
use cantus::state::{self, AppState};
use cantus_plugin_host::{HostBridge, PluginHost};
use cantus_sources::{LocalAudioSourceManager, SourceManagerRegistry};
use parking_lot::{Mutex, RwLock};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Instant;
use tokio::sync::mpsc;

fn test_state() -> Arc<AppState> {
    let (player_events_tx, _prx) = mpsc::unbounded_channel();
    let (voice_events_tx, _vrx) = mpsc::unbounded_channel();
    let mut sources = SourceManagerRegistry::new();
    sources.register(Arc::new(LocalAudioSourceManager));
    Arc::new(AppState {
        config: AppConfig::default(),
        sessions: RwLock::new(HashMap::new()),
        sources: Arc::new(sources),
        route_planner: None,
        plugin_host: Arc::new(PluginHost::default()),
        player_events_tx,
        voice_events_tx,
        lyrics_subscriptions: Mutex::new(HashMap::new()),
        lyrics_token: AtomicU64::new(0),
        started_at: Instant::now(),
        cpu_sample: Mutex::new(state::initial_cpu_sample()),
        metrics: state::MetricsCounters::default(),
    })
}

async fn call(bridge: &HostBridge, function: &str, params: Value) -> Result<Value, String> {
    bridge
        .call("test-plugin", function, params)
        .await
        .map_err(|error| format!("{}: {}", error.code, error.message))
}

#[tokio::test]
async fn host_api_manages_sessions_and_players() {
    let state = test_state();
    let session = Arc::new(Mutex::new(state::ClientSession {
        user_id: "1".into(),
        resuming: false,
        timeout_secs: 60,
        disconnected_at: None,
        players: HashMap::new(),
        ws_tx: None,
        pending_events: Mutex::new(VecDeque::new()),
        pending_drops: AtomicU64::new(0),
        events_sent: AtomicU64::new(0),
    }));
    state
        .sessions
        .write()
        .insert("session-1".to_string(), session);

    let bridge = HostBridge::default();
    bridge.set_core_api(Arc::new(AppHostApi::new(Arc::downgrade(&state))));

    let sessions = call(&bridge, "sessions.list", json!({})).await.unwrap();
    assert_eq!(sessions.as_array().unwrap().len(), 1);
    assert_eq!(sessions[0]["sessionId"], "session-1");
    assert_eq!(sessions[0]["timeout"], 60);
    assert_eq!(sessions[0]["players"], json!([]));

    let updated = call(
        &bridge,
        "sessions.update",
        json!({ "sessionId": "session-1", "resuming": true, "timeout": 30 }),
    )
    .await
    .unwrap();
    assert_eq!(updated, json!({ "resuming": true, "timeout": 30 }));
    let fetched = call(&bridge, "sessions.get", json!({ "sessionId": "session-1" }))
        .await
        .unwrap();
    assert_eq!(fetched["resuming"], true);
    assert_eq!(fetched["timeout"], 30);

    let created = call(
        &bridge,
        "players.update",
        json!({
            "sessionId": "session-1",
            "guildId": "guild-1",
            "body": { "volume": 75, "paused": true },
        }),
    )
    .await
    .unwrap();
    assert_eq!(created["guildId"], "guild-1");
    assert_eq!(created["volume"], 75);
    assert_eq!(created["paused"], true);

    let listed = call(&bridge, "players.list", json!({ "sessionId": "session-1" }))
        .await
        .unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["sessionId"], "session-1");
    assert_eq!(listed[0]["player"]["guildId"], "guild-1");

    let player = call(
        &bridge,
        "players.get",
        json!({ "sessionId": "session-1", "guildId": "guild-1" }),
    )
    .await
    .unwrap();
    assert_eq!(player["volume"], 75);

    let destroyed = call(
        &bridge,
        "players.destroy",
        json!({ "sessionId": "session-1", "guildId": "guild-1" }),
    )
    .await
    .unwrap();
    assert_eq!(destroyed, json!({ "destroyed": true }));
    let again = call(
        &bridge,
        "players.destroy",
        json!({ "sessionId": "session-1", "guildId": "guild-1" }),
    )
    .await
    .unwrap();
    assert_eq!(again, json!({ "destroyed": false }));

    let missing = call(&bridge, "sessions.get", json!({ "sessionId": "missing" }))
        .await
        .unwrap_err();
    assert!(missing.starts_with("not_found:"));
    let invalid = call(&bridge, "players.get", json!({ "sessionId": "session-1" }))
        .await
        .unwrap_err();
    assert!(invalid.starts_with("invalid_request:"));
}
