use cantus::config::AppConfig;
use cantus::routes::build_router;
use cantus::state::{self, AppState};
use cantus_plugin_host::PluginHost;
use cantus_protocol::{Info, Message, Player, Stats};
use cantus_sources::{LocalAudioSourceManager, SourceManagerRegistry};
use futures_util::StreamExt;
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

async fn start_server() -> String {
    let mut cfg = AppConfig::default();
    cfg.lavalink.server.password = "secret-pass".into();
    start_server_with_config(cfg).await
}

async fn start_server_with_config(cfg: AppConfig) -> String {
    let (player_events_tx, _prx) = mpsc::unbounded_channel();
    let (voice_events_tx, _vrx) = mpsc::unbounded_channel();

    let mut sources = SourceManagerRegistry::new();
    sources.register(Arc::new(LocalAudioSourceManager));

    let state = Arc::new(AppState {
        config: cfg,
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
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, build_router(state)).await.unwrap();
    });
    format!("http://{addr}")
}

async fn assert_player_endpoints(base: &str, client: &reqwest::Client, session_id: &str) {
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

    let players: Vec<Player> = client
        .get(format!("{base}/v4/sessions/{session_id}/players"))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(players.len(), 1);
    assert_eq!(players[0].guild_id, "987654321");
}

#[tokio::test]
async fn v4_rest_and_websocket_parity() {
    let base = start_server().await;
    let client = reqwest::Client::new();

    let health = client.get(format!("{base}/health")).send().await.unwrap();
    assert_eq!(health.status(), 200);
    let health: serde_json::Value = health.json().await.unwrap();
    assert_eq!(health["status"], "ok");
    assert!(health["players"].is_u64());

    let unauth = client.get(format!("{base}/v4/info")).send().await.unwrap();
    assert_eq!(unauth.status(), 401);
    assert_eq!(
        unauth
            .headers()
            .get("lavalink-api-version")
            .and_then(|v| v.to_str().ok()),
        Some("4")
    );

    let forbidden = client
        .get(format!("{base}/v4/info"))
        .header("Authorization", "wrong-pass")
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden.status(), 403);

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

    let info_res = client
        .get(format!("{base}/v4/info"))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap();
    assert_eq!(
        info_res
            .headers()
            .get("lavalink-api-version")
            .and_then(|v| v.to_str().ok()),
        Some("4")
    );
    let info: Info = info_res.json().await.unwrap();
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

    let ws_host = base.strip_prefix("http://").unwrap();
    let mut req = format!("ws://{ws_host}/v4/websocket")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("Authorization", "secret-pass".parse().unwrap());
    req.headers_mut()
        .insert("User-Id", "123456789".parse().unwrap());
    req.headers_mut()
        .insert("Client-Name", "cantus-test/0.1".parse().unwrap());

    let (mut ws, ws_resp) = connect_async(req).await.unwrap();
    assert_eq!(
        ws_resp
            .headers()
            .get("session-resumed")
            .and_then(|v| v.to_str().ok()),
        Some("false")
    );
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

    assert_player_endpoints(&base, &client, &session_id).await;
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
    let base = start_server().await;

    let res = reqwest::Client::new()
        .get(format!(
            "{base}/v4/loadsearch?query=ytsearch:hello&types=track,playlist"
        ))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);

    let player_lyrics = reqwest::Client::new()
        .get(format!(
            "{base}/v4/sessions/missing/players/123/track/lyrics"
        ))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap();
    assert_eq!(player_lyrics.status(), 404);
}

fn ws_request(
    host: &str,
    session_id: Option<&str>,
) -> tokio_tungstenite::tungstenite::handshake::client::Request {
    let mut req = format!("ws://{host}/v4/websocket")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("Authorization", "secret-pass".parse().unwrap());
    req.headers_mut()
        .insert("User-Id", "123456789".parse().unwrap());
    req.headers_mut()
        .insert("Client-Name", "cantus-test/0.1".parse().unwrap());
    if let Some(id) = session_id {
        req.headers_mut().insert("Session-Id", id.parse().unwrap());
    }
    req
}

async fn next_message(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> Message {
    let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
    serde_json::from_str(&text).unwrap()
}

#[tokio::test]
async fn websocket_resume_replays_pending_events_and_survives_soak() {
    let base = start_server().await;
    let client = reqwest::Client::new();
    let ws_host = base.strip_prefix("http://").unwrap();

    let (mut ws, _) = connect_async(ws_request(ws_host, None)).await.unwrap();
    let session_id = match next_message(&mut ws).await {
        Message::Ready {
            resumed,
            session_id,
        } => {
            assert!(!resumed);
            session_id
        }
        other => panic!("expected Ready, got {other:?}"),
    };

    let create = client
        .patch(format!("{base}/v4/sessions/{session_id}/players/424242"))
        .header("Authorization", "secret-pass")
        .json(&serde_json::json!({ "volume": 50 }))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), 200);

    let resume = client
        .patch(format!("{base}/v4/sessions/{session_id}"))
        .header("Authorization", "secret-pass")
        .json(&serde_json::json!({ "resuming": true, "timeout": 30 }))
        .send()
        .await
        .unwrap()
        .json::<cantus_protocol::Session>()
        .await
        .unwrap();
    assert!(resume.resuming);

    ws.close(None).await.unwrap();
    drop(ws);
    tokio::time::sleep(Duration::from_millis(200)).await;

    for volume in [0.1, 0.2, 0.3] {
        let res = client
            .patch(format!("{base}/v4/sessions/{session_id}/players/424242"))
            .header("Authorization", "secret-pass")
            .json(&serde_json::json!({ "filters": { "volume": volume } }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
    }

    let (mut ws, response) = connect_async(ws_request(ws_host, Some(&session_id)))
        .await
        .unwrap();
    assert_eq!(
        response
            .headers()
            .get("session-resumed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    match next_message(&mut ws).await {
        Message::Ready {
            resumed,
            session_id: resumed_id,
        } => {
            assert!(resumed);
            assert_eq!(resumed_id, session_id);
        }
        other => panic!("expected resumed Ready, got {other:?}"),
    }
    for _ in 0..4 {
        match next_message(&mut ws).await {
            Message::PlayerUpdate { guild_id, .. } => assert_eq!(guild_id, "424242"),
            other => panic!("expected PlayerUpdate, got {other:?}"),
        }
    }
    ws.close(None).await.unwrap();
    drop(ws);

    for _ in 0..20 {
        let (mut ws, _) = connect_async(ws_request(ws_host, None)).await.unwrap();
        match next_message(&mut ws).await {
            Message::Ready { .. } => {}
            other => panic!("expected Ready, got {other:?}"),
        }
        ws.close(None).await.unwrap();
        drop(ws);
    }

    let stats = client
        .get(format!("{base}/v4/stats"))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap();
    assert_eq!(stats.status(), 200);
}

async fn open_session(
    base: &str,
) -> (
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    String,
) {
    let ws_host = base.strip_prefix("http://").unwrap();
    let (mut ws, _) = connect_async(ws_request(ws_host, None)).await.unwrap();
    let session_id = match next_message(&mut ws).await {
        Message::Ready { session_id, .. } => session_id,
        other => panic!("expected Ready, got {other:?}"),
    };
    (ws, session_id)
}

fn write_wav(name: &str, ms: u32) -> String {
    let path = std::env::temp_dir().join(format!(
        "cantus-{}-{}-{name}.wav",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let rate = 8000u32;
    let samples = rate * ms / 1000;
    let data_len = samples * 2;
    let mut buf = Vec::with_capacity(44 + data_len as usize);
    buf.extend(b"RIFF");
    buf.extend(&(36 + data_len).to_le_bytes());
    buf.extend(b"WAVEfmt ");
    buf.extend(&16u32.to_le_bytes());
    buf.extend(&1u16.to_le_bytes());
    buf.extend(&1u16.to_le_bytes());
    buf.extend(&rate.to_le_bytes());
    buf.extend(&(rate * 2).to_le_bytes());
    buf.extend(&2u16.to_le_bytes());
    buf.extend(&16u16.to_le_bytes());
    buf.extend(b"data");
    buf.extend(&data_len.to_le_bytes());
    for i in 0..samples {
        let value: i16 = if (i / 20) % 2 == 0 { 1000 } else { -1000 };
        buf.extend(&value.to_le_bytes());
    }
    std::fs::write(&path, &buf).unwrap();
    path.to_string_lossy().to_string()
}

async fn patch_player(
    client: &reqwest::Client,
    base: &str,
    session_id: &str,
    guild_id: &str,
    query: &str,
    body: serde_json::Value,
) -> reqwest::Response {
    client
        .patch(format!(
            "{base}/v4/sessions/{session_id}/players/{guild_id}{query}"
        ))
        .header("Authorization", "secret-pass")
        .json(&body)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn player_rest_rejects_conflicting_track_fields() {
    let base = start_server().await;
    let client = reqwest::Client::new();
    let (_ws, session_id) = open_session(&base).await;

    let res = patch_player(
        &client,
        &base,
        &session_id,
        "1",
        "",
        serde_json::json!({ "track": { "encoded": null }, "encodedTrack": null }),
    )
    .await;
    assert_eq!(res.status(), 400);
    let body: cantus_protocol::ErrorResponse = res.json().await.unwrap();
    assert_eq!(body.status, 400);
    assert_eq!(body.path, format!("/v4/sessions/{session_id}/players/1"));
    assert!(body.message.contains("Cannot specify both"));

    for body in [
        serde_json::json!({ "encodedTrack": null, "identifier": "anything" }),
        serde_json::json!({ "track": { "encoded": null, "identifier": "anything" } }),
        serde_json::json!({ "endTime": 0 }),
    ] {
        let res = patch_player(&client, &base, &session_id, "1", "", body).await;
        assert_eq!(res.status(), 400);
    }

    let res = patch_player(
        &client,
        &base,
        "missing-session",
        "1",
        "",
        serde_json::json!({ "volume": 10 }),
    )
    .await;
    assert_eq!(res.status(), 404);
}

#[tokio::test]
async fn player_rest_clamps_volume_and_accepts_null_end_time() {
    let base = start_server().await;
    let client = reqwest::Client::new();
    let (_ws, session_id) = open_session(&base).await;

    for (volume, expected) in [(5000, 1000), (-20, 0)] {
        let res = patch_player(
            &client,
            &base,
            &session_id,
            "1",
            "",
            serde_json::json!({ "volume": volume }),
        )
        .await;
        assert_eq!(res.status(), 200);
        let player: Player = res.json().await.unwrap();
        assert_eq!(player.volume, expected);
    }

    let res = patch_player(
        &client,
        &base,
        &session_id,
        "1",
        "",
        serde_json::json!({ "position": 5000 }),
    )
    .await;
    assert_eq!(res.status(), 200);
    let player: Player = res.json().await.unwrap();
    assert!(player.track.is_none());

    let res = patch_player(
        &client,
        &base,
        &session_id,
        "1",
        "",
        serde_json::json!({ "endTime": null }),
    )
    .await;
    assert_eq!(res.status(), 200);

    let res = client
        .delete(format!("{base}/v4/sessions/{session_id}/players/1"))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);
}

#[tokio::test]
async fn player_rest_disabled_filters_are_rejected() {
    let mut cfg = AppConfig::default();
    cfg.lavalink.server.password = "secret-pass".into();
    cfg.lavalink
        .server
        .filters
        .insert("volume".to_string(), false);
    let base = start_server_with_config(cfg).await;
    let client = reqwest::Client::new();
    let (_ws, session_id) = open_session(&base).await;

    let res = patch_player(
        &client,
        &base,
        &session_id,
        "1",
        "",
        serde_json::json!({ "filters": { "volume": 0.5 } }),
    )
    .await;
    assert_eq!(res.status(), 400);
    let body: cantus_protocol::ErrorResponse = res.json().await.unwrap();
    assert!(body.message.contains("volume"));

    let info: Info = client
        .get(format!("{base}/v4/info"))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!info.filters.contains(&"volume".to_string()));
}

#[tokio::test]
async fn player_rest_plays_local_track_and_honors_no_replace_and_stop() {
    let base = start_server().await;
    let client = reqwest::Client::new();
    let (_ws, session_id) = open_session(&base).await;

    let first = write_wav("first", 200);
    let second = write_wav("second", 200);

    let res = patch_player(
        &client,
        &base,
        &session_id,
        "2",
        "",
        serde_json::json!({ "identifier": first, "volume": 80 }),
    )
    .await;
    assert_eq!(res.status(), 200);
    let player: Player = res.json().await.unwrap();
    let first_track = player.track.expect("local track should play");
    assert_eq!(first_track.info.identifier, first);
    assert_eq!(player.volume, 80);

    let res = patch_player(
        &client,
        &base,
        &session_id,
        "2",
        "?noReplace=true",
        serde_json::json!({ "identifier": second }),
    )
    .await;
    assert_eq!(res.status(), 200);
    let player: Player = res.json().await.unwrap();
    assert_eq!(
        player.track.expect("track should stay").encoded,
        first_track.encoded
    );

    let res = patch_player(
        &client,
        &base,
        &session_id,
        "2",
        "",
        serde_json::json!({ "track": { "encoded": null } }),
    )
    .await;
    assert_eq!(res.status(), 200);
    let player: Player = res.json().await.unwrap();
    assert!(player.track.is_none());

    let res = patch_player(
        &client,
        &base,
        &session_id,
        "2",
        "",
        serde_json::json!({ "identifier": second }),
    )
    .await;
    assert_eq!(res.status(), 200);
    let player: Player = res.json().await.unwrap();
    let second_track = player.track.expect("second track should play");
    assert_eq!(second_track.info.identifier, second);

    let res = patch_player(
        &client,
        &base,
        &session_id,
        "2",
        "",
        serde_json::json!({
            "track": { "encoded": second_track.encoded, "userData": { "marker": 7 } },
            "position": 20,
            "endTime": 150
        }),
    )
    .await;
    assert_eq!(res.status(), 200);
    let player: Player = res.json().await.unwrap();
    let track = player.track.expect("track should play");
    assert_eq!(track.user_data.get("marker"), Some(&serde_json::json!(7)));
    assert!(track.info.position >= 20);
}

#[tokio::test]
async fn error_trace_is_only_included_when_requested() {
    let base = start_server().await;
    let client = reqwest::Client::new();

    let plain: serde_json::Value = client
        .get(format!("{base}/v4/sessions/missing/players/1"))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(plain["status"], 404);
    assert!(plain["trace"].is_null());

    let traced: serde_json::Value = client
        .get(format!("{base}/v4/sessions/missing/players/1?trace=true"))
        .header("Authorization", "secret-pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(traced["status"], 404);
    let trace = traced["trace"].as_str().expect("trace should be present");
    assert!(trace.contains("src/routes/"), "unexpected trace: {trace}");
}
