use cantus::config::AppConfig;
use cantus::routes::build_router;
use cantus::state::AppState;
use cantus_plugin_host::PluginHost;
use cantus_protocol::{Info, Message, Player, Stats};
use cantus_sources::SourceManagerRegistry;
use futures_util::StreamExt;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

#[tokio::test]
async fn v4_rest_and_websocket_parity() {
    let mut cfg = AppConfig::default();
    cfg.lavalink.server.password = "secret-pass".into();

    let (player_events_tx, _prx) = mpsc::unbounded_channel();
    let (voice_events_tx, _vrx) = mpsc::unbounded_channel();

    let state = Arc::new(AppState {
        config: cfg,
        sessions: RwLock::new(HashMap::new()),
        sources: Arc::new(SourceManagerRegistry::new()),
        route_planner: None,
        plugin_host: Arc::new(PluginHost::default()),
        player_events_tx,
        voice_events_tx,
        started_at: Instant::now(),
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router(state);
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = reqwest::Client::new();
    let base = format!("http://{addr}");

    let unauth = client.get(format!("{base}/v4/info")).send().await.unwrap();
    assert_eq!(unauth.status(), 401);

    let ver = client
        .get(format!("{base}/version"))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(ver, "4.0.0");

    let info: Info = client
        .get(format!("{base}/v4/info"))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(info.version.semver, "4.0.0");
    assert!(info.filters.contains(&"equalizer".to_string()));

    let server_stats: Stats = client
        .get(format!("{base}/v4/stats"))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(server_stats.players, 0);

    let mut req = format!("ws://{addr}/v4/websocket")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("Authorization", "secret-pass".parse().unwrap());
    req.headers_mut()
        .insert("User-Id", "123456789".parse().unwrap());
    req.headers_mut()
        .insert("Client-Name", "cantus-test/0.1".parse().unwrap());

    let (mut ws, _) = connect_async(req).await.unwrap();
    let first = ws.next().await.unwrap().unwrap().into_text().unwrap();
    let ready: Message = serde_json::from_str(&first).unwrap();
    let session_id = match ready {
        Message::Ready {
            resumed,
            session_id,
        } => {
            assert!(!resumed);
            session_id
        }
        other => panic!("expected Ready, got {other:?}"),
    };

    let player: Player = client
        .patch(format!("{base}/v4/sessions/{session_id}/players/987654321"))
        .header("Authorization", "secret-pass")
        .json(&serde_json::json!({
            "volume": 75,
            "paused": true,
            "filters": { "volume": 0.9 }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(player.guild_id, "987654321");
    assert_eq!(player.volume, 75);
    assert!(player.paused);
}

#[test]
fn parses_toml_config() {
    let raw = r#"
[server]
port = 2333
address = "0.0.0.0"

[cantus.server]
password = "youshallnotpass"
"#;
    let cfg: AppConfig = toml::from_str(raw).expect("toml config should parse");
    assert_eq!(cfg.server.port, 2333);
    assert_eq!(cfg.lavalink.server.password, "youshallnotpass");
}

#[tokio::test]
async fn loadsearch_returns_no_content_when_empty() {
    let mut cfg = AppConfig::default();
    cfg.lavalink.server.password = "secret-pass".into();

    let (player_events_tx, _prx) = mpsc::unbounded_channel();
    let (voice_events_tx, _vrx) = mpsc::unbounded_channel();

    let state = Arc::new(AppState {
        config: cfg,
        sessions: RwLock::new(HashMap::new()),
        sources: Arc::new(SourceManagerRegistry::new()),
        route_planner: None,
        plugin_host: Arc::new(PluginHost::default()),
        player_events_tx,
        voice_events_tx,
        started_at: Instant::now(),
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, build_router(state)).await.unwrap();
    });

    let res = reqwest::Client::new()
        .get(format!(
            "http://{addr}/v4/loadsearch?query=ytsearch:hello&types=track,playlist"
        ))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);

    let player_lyrics = reqwest::Client::new()
        .get(format!(
            "http://{addr}/v4/sessions/missing/players/123/track/lyrics"
        ))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap();
    assert_eq!(player_lyrics.status(), 404);
}
