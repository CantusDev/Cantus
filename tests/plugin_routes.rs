use cantus::config::AppConfig;
use cantus::routes::build_router;
use cantus::state::{self, AppState};
use cantus_plugin_host::PluginHost;
use cantus_sources::{LocalAudioSourceManager, SourceManagerRegistry};
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

struct TestDir(PathBuf);

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
        let _ = std::fs::remove_file("logs/plugins/root-plugin.log");
    }
}

const ROOT_PLUGIN: &str = r#"
import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def reply(rid, result=None, error=None):
    send({"id": rid, "result": result, "error": error})

for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    if method == "handshake":
        reply(rid, {
            "name": "root-plugin",
            "version": "1.0.0",
            "source_names": [],
            "protocol": 1,
            "routes": [
                {"path": "/v4/plugin-root/{name}", "methods": ["GET"]},
                {"path": "/v4/plugin-root-any/{*rest}"},
                {"path": "/v4/plugin-stream", "methods": ["GET"], "streaming": True},
                {"path": "/v4/plugin-host-call", "methods": ["GET"]},
                {"path": "/v4/info", "methods": ["GET"]}
            ],
            "limits": {"max_inflight": 4}
        })
    elif method == "ping":
        reply(rid, "pong")
    elif method == "handle_http":
        params = req.get("params", {})
        if params.get("path") == "/v4/plugin-host-call":
            send({"id": "h:1", "method": "host_call", "params": {
                "function": "sessions.list", "params": {}}})
            host_reply = json.loads(sys.stdin.readline())
            body = list(json.dumps(host_reply).encode())
        else:
            payload = {
                "method": params.get("method"),
                "path": params.get("path"),
                "query": params.get("query"),
                "params": params.get("params"),
            }
            body = list(json.dumps(payload).encode())
        reply(rid, {
            "status": 200,
            "headers": {
                "content-type": "application/json",
                "x-plugin": "root-plugin",
            },
            "body": body,
        })
    elif method == "handle_http_stream":
        params = req.get("params", {})
        sid = params.get("stream_id")
        reply(rid, {"status": 200, "headers": {
            "content-type": "text/plain", "x-stream": "root-plugin"}})
        send({"method": "http_stream_chunk", "params": {
            "stream_id": sid, "data": list(b"hello ")}})
        send({"method": "http_stream_chunk", "params": {
            "stream_id": sid, "data": list(b"stream")}})
        send({"method": "http_stream_end", "params": {"stream_id": sid}})
    else:
        reply(rid, error={"code": "unknown_method", "message": method})
"#;

fn python_available() -> bool {
    std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|output| output.status.success())
}

async fn start_server() -> (String, TestDir) {
    let dir = std::env::temp_dir().join(format!("cantus-plugin-routes-{}", std::process::id()));
    let plugin_dir = dir.join("root-plugin");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    std::fs::write(
        plugin_dir.join("plugin.toml"),
        r#"
name = "root-plugin"
manifest_version = 1
version = "1.0.0"
description = "root route test"

[runtime]
kind = "ipc_process"
command = ["python3", "main.py"]
"#,
    )
    .unwrap();
    std::fs::write(plugin_dir.join("main.py"), ROOT_PLUGIN).unwrap();

    let mut sources = SourceManagerRegistry::new();
    sources.register(Arc::new(LocalAudioSourceManager));
    let plugin_host = PluginHost::load_directory_with_config(&dir, &mut sources, &HashMap::new())
        .await
        .unwrap();
    let sources = Arc::new(sources);
    plugin_host.set_mirror_registry(Arc::clone(&sources));

    let (player_events_tx, _prx) = tokio::sync::mpsc::unbounded_channel();
    let (voice_events_tx, _vrx) = tokio::sync::mpsc::unbounded_channel();
    let state = Arc::new(AppState {
        config: AppConfig::default(),
        sessions: RwLock::new(HashMap::new()),
        sources,
        route_planner: None,
        plugin_host: Arc::new(plugin_host),
        player_events_tx,
        voice_events_tx,
        lyrics_subscriptions: Mutex::new(HashMap::new()),
        lyrics_token: AtomicU64::new(0),
        started_at: Instant::now(),
        cpu_sample: Mutex::new(state::initial_cpu_sample()),
        metrics: state::MetricsCounters::default(),
    });
    state
        .plugin_host
        .host_bridge
        .set_core_api(Arc::new(cantus::plugin_host_api::AppHostApi::new(
            Arc::downgrade(&state),
        )));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, build_router(state)).await.unwrap();
    });
    (format!("http://{addr}"), TestDir(dir))
}

#[tokio::test]
async fn plugin_can_export_authenticated_root_routes() {
    if !python_available() {
        return;
    }
    let (base, _dir) = start_server().await;
    let client = reqwest::Client::new();

    let unauth = client
        .get(format!("{base}/v4/plugin-root/demo"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);

    let response = client
        .get(format!("{base}/v4/plugin-root/demo?x=1"))
        .header("Authorization", "youshallnotpass")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    assert_eq!(
        response
            .headers()
            .get("x-plugin")
            .and_then(|value| value.to_str().ok()),
        Some("root-plugin")
    );
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["method"], "GET");
    assert_eq!(body["path"], "/v4/plugin-root/demo");
    assert_eq!(body["query"], "x=1");
    assert_eq!(body["params"]["name"], "demo");

    let wildcard: serde_json::Value = client
        .get(format!("{base}/v4/plugin-root-any/a/b?q=2"))
        .header("Authorization", "youshallnotpass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(wildcard["params"]["rest"], "a/b");
    assert_eq!(wildcard["query"], "q=2");

    let method = client
        .post(format!("{base}/v4/plugin-root/demo"))
        .header("Authorization", "youshallnotpass")
        .send()
        .await
        .unwrap();
    assert_eq!(method.status(), 405);
    assert_eq!(
        method
            .headers()
            .get("allow")
            .and_then(|value| value.to_str().ok()),
        Some("GET")
    );

    let core: serde_json::Value = client
        .get(format!("{base}/v4/info"))
        .header("Authorization", "youshallnotpass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(core.get("sourceManagers").is_some());

    let missing = client
        .get(format!("{base}/v4/plugin-missing"))
        .header("Authorization", "youshallnotpass")
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);

    streaming_and_host_call_routes(&client, &base).await;
}

async fn streaming_and_host_call_routes(client: &reqwest::Client, base: &str) {
    let streamed = client
        .get(format!("{base}/v4/plugin-stream"))
        .header("Authorization", "youshallnotpass")
        .send()
        .await
        .unwrap();
    assert_eq!(streamed.status(), 200);
    assert_eq!(
        streamed
            .headers()
            .get("x-stream")
            .and_then(|value| value.to_str().ok()),
        Some("root-plugin")
    );
    assert_eq!(streamed.text().await.unwrap(), "hello stream");

    let host_call: serde_json::Value = client
        .get(format!("{base}/v4/plugin-host-call"))
        .header("Authorization", "youshallnotpass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(host_call["result"], serde_json::json!([]));
}
