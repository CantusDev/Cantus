use cantus_plugin_api::proto::HttpRequest;
use cantus_plugin_host::{Broker, HostBridge, IpcPluginHandle, IpcSourceManager, ServicePolicy};
use cantus_protocol::{DecodedTrackData, LoadResult};
use cantus_sources::{
    LocalAudioSourceManager, PlannerStrategy, RoutePlanner, RoutePlannerConfig, SourceManager,
    SourceManagerRegistry,
};
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

static SCRIPT_SEQ: AtomicU64 = AtomicU64::new(0);

fn python_available() -> bool {
    std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|output| output.status.success())
}

fn write_script(name: &str, body: &str) -> PathBuf {
    let seq = SCRIPT_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("cantus-ipc-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{seq}-{name}"));
    std::fs::write(&path, body).unwrap();
    path
}

const TEST_PLUGIN: &str = r#"
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    if method == "handshake":
        send({"id": rid, "result": {
            "name": "mock-plugin", "version": "1.0.0", "source_names": ["mock"],
            "protocol": 1,
            "capabilities": {"routeplanner": True},
            "limits": {"max_inflight": 4},
        }})
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    elif method == "load_item":
        send({"id": rid, "result": None})
    elif method == "log_test":
        print("WARN hello from mock", file=sys.stderr, flush=True)
        send({"id": rid, "result": True})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown method"}})
"#;

const NO_CAPABILITY_PLUGIN: &str = r#"
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    if method == "handshake":
        send({"id": rid, "result": {"name": "mock-plain", "version": "1.0.0", "source_names": [], "protocol": 1}})
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown method"}})
"#;

const NO_PROTOCOL_PLUGIN: &str = r#"
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    if method == "handshake":
        send({"id": rid, "result": {"name": "mock-old", "version": "0.9.0", "source_names": []}})
    else:
        send({"id": rid, "result": "pong"})
"#;

#[tokio::test]
async fn plugin_roundtrip_and_log_capture() {
    if !python_available() {
        return;
    }
    let script = write_script("mock_plugin.py", TEST_PLUGIN);
    let handle = IpcPluginHandle::spawn(
        "mock-plugin",
        &["python3".to_string(), script.to_string_lossy().to_string()],
        script.parent().unwrap(),
        &HashMap::new(),
        None,
    )
    .await
    .unwrap();

    assert_eq!(handle.handshake.protocol, Some(1));
    assert!(handle.supports_route_planner());
    assert_eq!(
        handle.call_method("ping", json!({})).await.unwrap(),
        json!("pong")
    );
    assert_eq!(
        handle
            .call_method("load_item", json!({"identifier": "x"}))
            .await
            .unwrap(),
        json!(null)
    );

    handle.call_method("log_test", json!({})).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let tail = handle.tail();
    assert!(
        tail.iter().any(|line| line.contains("hello from mock")),
        "missing captured log: {tail:?}"
    );
}

#[tokio::test]
async fn strict_route_planner_rejects_plugin_without_capability() {
    if !python_available() {
        return;
    }
    let script = write_script("mock_strict.py", NO_CAPABILITY_PLUGIN);
    let handle = IpcPluginHandle::spawn(
        "mock-strict",
        &["python3".to_string(), script.to_string_lossy().to_string()],
        script.parent().unwrap(),
        &HashMap::new(),
        None,
    )
    .await
    .unwrap();

    let planner = Arc::new(OnceLock::new());
    assert!(
        planner
            .set(Arc::new(RoutePlanner::new(RoutePlannerConfig {
                cidrs: vec!["127.0.0.1/32".parse().unwrap()],
                exclude_ips: Vec::new(),
                strategy: PlannerStrategy::Rotating,
                retry_limit: -1,
            })))
            .is_ok()
    );
    let manager = IpcSourceManager::new(
        "mock-strict".to_string(),
        handle,
        planner,
        Arc::new(AtomicBool::new(true)),
        Arc::new(OnceLock::new()),
    );

    let error = manager.load_item("x").await.unwrap_err().to_string();
    assert!(error.contains("routeplanner"), "unexpected error: {error}");
}

#[tokio::test]
async fn plugin_without_protocol_is_rejected() {
    if !python_available() {
        return;
    }
    let script = write_script("mock_no_protocol.py", NO_PROTOCOL_PLUGIN);
    let result = IpcPluginHandle::spawn(
        "mock-old",
        &["python3".to_string(), script.to_string_lossy().to_string()],
        script.parent().unwrap(),
        &HashMap::new(),
        None,
    )
    .await;

    let error = result.err().expect("plugin should be rejected").to_string();
    assert!(error.contains("protocol"), "unexpected error: {error}");
}

const SERVICE_PLUGIN: &str = r#"
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def relay(rid):
    send({"id": "p:1", "method": "call_service", "params": {
        "service": "mock-service", "method": "js.eval", "params": {"code": "self"}}})
    reply = json.loads(sys.stdin.readline())
    send({"id": rid, "result": reply})

for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    if method == "handshake":
        send({"id": rid, "result": {
            "name": "mock-service", "version": "1.0.0", "source_names": [],
            "roles": ["service"], "protocol": 1, "limits": {"max_inflight": 4},
        }})
    elif method == "js.eval":
        send({"id": rid, "result": {"method": "js.eval", "params": req.get("params")}})
    elif method == "relay":
        relay(rid)
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown"}})
"#;

const CALLER_PLUGIN: &str = r#"
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    if method == "handshake":
        send({"id": rid, "result": {
            "name": "mock-caller", "version": "1.0.0", "source_names": [],
            "protocol": 1, "limits": {"max_inflight": 4},
        }})
    elif method == "relay":
        send({"id": "p:1", "method": "call_service", "params": req.get("params")})
        reply = json.loads(sys.stdin.readline())
        send({"id": rid, "result": reply})
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown"}})
"#;

async fn spawn_script(name: &str, script: &str, broker: &Arc<Broker>) -> Arc<IpcPluginHandle> {
    let path = write_script(script_file(name), script);
    IpcPluginHandle::spawn_with_broker(
        name,
        &["python3".to_string(), path.to_string_lossy().to_string()],
        path.parent().unwrap(),
        &HashMap::new(),
        None,
        Some(Arc::clone(broker)),
    )
    .await
    .unwrap()
}

fn script_file(name: &str) -> &str {
    match name {
        "mock-service" => "mock_service.py",
        "mock-caller" => "mock_caller.py",
        _ => "mock_plugin.py",
    }
}

#[tokio::test]
async fn service_broker_relays_calls_between_plugins() {
    if !python_available() {
        return;
    }
    let broker = Arc::new(Broker::default());
    let provider = spawn_script("mock-service", SERVICE_PLUGIN, &broker).await;
    broker.register_service(
        "mock-service".to_string(),
        Arc::downgrade(&provider),
        ServicePolicy::default(),
    );
    let caller = spawn_script("mock-caller", CALLER_PLUGIN, &broker).await;

    let reply = caller
        .call_method(
            "relay",
            json!({"service": "mock-service", "method": "js.eval", "params": {"code": "1+1"}}),
        )
        .await
        .unwrap();

    assert_eq!(reply["result"]["method"], json!("js.eval"));
    assert_eq!(reply["result"]["params"]["code"], json!("1+1"));
}

#[tokio::test]
async fn service_broker_enforces_allow_callers() {
    if !python_available() {
        return;
    }
    let broker = Arc::new(Broker::default());
    let provider = spawn_script("mock-service", SERVICE_PLUGIN, &broker).await;
    broker.register_service(
        "mock-service".to_string(),
        Arc::downgrade(&provider),
        ServicePolicy {
            allow_callers: vec!["someone-else".to_string()],
            max_request_bytes: 1024,
        },
    );
    let caller = spawn_script("mock-caller", CALLER_PLUGIN, &broker).await;

    let reply = caller
        .call_method(
            "relay",
            json!({"service": "mock-service", "method": "js.eval", "params": {}}),
        )
        .await
        .unwrap();

    assert_eq!(reply["error"]["code"], json!("service_denied"));
}

#[tokio::test]
async fn service_plugins_cannot_call_services() {
    if !python_available() {
        return;
    }
    let broker = Arc::new(Broker::default());
    let provider = spawn_script("mock-service", SERVICE_PLUGIN, &broker).await;
    broker.register_service(
        "mock-service".to_string(),
        Arc::downgrade(&provider),
        ServicePolicy::default(),
    );

    let reply = provider.call_method("relay", json!({})).await.unwrap();

    assert_eq!(reply["error"]["code"], json!("service_depth"));
}

const HOST_CALLER_PLUGIN: &str = r#"
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    if method == "handshake":
        send({"id": rid, "result": {
            "name": "mock-host-caller", "version": "1.0.0", "source_names": [],
            "protocol": 1, "limits": {"max_inflight": 4},
        }})
    elif method == "relay_host":
        send({"id": "h:1", "method": "host_call", "params": req.get("params")})
        reply = json.loads(sys.stdin.readline())
        send({"id": rid, "result": reply})
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown"}})
"#;

#[tokio::test]
async fn host_call_dispatches_source_functions() {
    if !python_available() {
        return;
    }
    let host = Arc::new(HostBridge::default());
    let mut sources = SourceManagerRegistry::new();
    sources.register(Arc::new(LocalAudioSourceManager));
    host.set_sources(Arc::new(sources));

    let path = write_script("mock_host_caller.py", HOST_CALLER_PLUGIN);
    let handle = IpcPluginHandle::spawn_with_broker_and_host(
        "mock-host-caller",
        &["python3".to_string(), path.to_string_lossy().to_string()],
        path.parent().unwrap(),
        &HashMap::new(),
        None,
        None,
        host,
    )
    .await
    .unwrap();

    let reply = handle
        .call_method(
            "relay_host",
            json!({
                "function": "sources.load_item",
                "params": { "identifier": "/nonexistent/cantus-host-call-test.mp3" }
            }),
        )
        .await
        .unwrap();
    assert_eq!(reply["result"]["loadType"], json!("empty"));

    let reply = handle
        .call_method(
            "relay_host",
            json!({ "function": "sources.unknown", "params": {} }),
        )
        .await
        .unwrap();
    assert_eq!(reply["error"]["code"], json!("unknown_method"));
}

const MIRROR_LOOP_PLUGIN: &str = r#"
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    if method == "handshake":
        send({"id": rid, "result": {
            "name": "mock-loop", "version": "1.0.0", "source_names": ["mock-loop"],
            "protocol": 1, "limits": {"max_inflight": 4},
        }})
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    elif method == "load_item":
        send({"id": rid, "result": {
            "loadType": "track",
            "data": {
                "encoded": "",
                "info": {
                    "identifier": "1", "isSeekable": True, "author": "Mock",
                    "length": 180000, "isStream": False, "position": 0,
                    "title": "Loop", "uri": "mock://1", "sourceName": "mock-loop",
                },
                "pluginInfo": {},
            },
        }})
    elif method == "open_stream":
        send({"id": rid, "result": {"mirror": ["mock-loop:1"]}})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown method"}})
"#;

#[tokio::test]
async fn mirror_resolution_stops_when_a_source_loops_back_to_itself() {
    if !python_available() {
        return;
    }
    let script = write_script("mirror_loop_plugin.py", MIRROR_LOOP_PLUGIN);
    let handle = IpcPluginHandle::spawn(
        "mock-loop",
        &["python3".to_string(), script.to_string_lossy().to_string()],
        script.parent().unwrap(),
        &HashMap::new(),
        None,
    )
    .await
    .unwrap();
    let mirror_registry = Arc::new(OnceLock::new());
    let manager = Arc::new(IpcSourceManager::new(
        "mock-loop".to_string(),
        handle,
        Arc::new(OnceLock::new()),
        Arc::new(AtomicBool::new(false)),
        Arc::clone(&mirror_registry),
    ));
    let mut sources = SourceManagerRegistry::new();
    sources.register(manager);
    let sources = Arc::new(sources);
    assert!(mirror_registry.set(Arc::clone(&sources)).is_ok());

    let loaded = sources.load_item("mock-loop:1").await;
    let LoadResult::Track(track) = loaded else {
        panic!("expected a mock track, got {loaded:?}");
    };
    let decoded = DecodedTrackData::decode_base64(&track.encoded).unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        sources.open_stream(&decoded),
    )
    .await
    .expect("mirror resolution did not stop");
    match result {
        Err(error) => assert!(
            error.to_string().contains("no mirror provider"),
            "unexpected error: {error}"
        ),
        Ok(_) => panic!("mirror loop unexpectedly resolved a stream"),
    }
}

const STREAM_PLUGIN: &str = r#"
import sys, json

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

cancelled = []
for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    params = req.get("params", {})
    if method == "handshake":
        send({"id": rid, "result": {
            "name": "mock-stream", "version": "1.0.0", "source_names": [],
            "protocol": 1, "limits": {"max_inflight": 4},
            "routes": [{"path": "/v4/stream", "methods": ["GET"], "streaming": True}],
        }})
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    elif method == "handle_http_stream":
        sid = params.get("stream_id")
        path = params.get("path", "")
        send({"id": rid, "result": {"status": 200, "headers": {"content-type": "application/octet-stream"}}})
        if path == "/v4/stream/error":
            send({"method": "http_stream_chunk", "params": {"stream_id": sid, "data": [1]}})
            send({"method": "http_stream_error", "params": {"stream_id": sid, "message": "boom"}})
        elif path == "/v4/stream/cancel":
            send({"method": "http_stream_chunk", "params": {"stream_id": sid, "data": [1]}})
        else:
            send({"method": "http_stream_chunk", "params": {"stream_id": sid, "data": [1, 2, 3]}})
            send({"method": "http_stream_chunk", "params": {"stream_id": sid, "data": [4, 5]}})
            send({"method": "http_stream_end", "params": {"stream_id": sid}})
    elif method == "http_cancel":
        cancelled.append(params.get("stream_id"))
    elif method == "cancel_state":
        send({"id": rid, "result": {"cancelled": cancelled}})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown method"}})
"#;

async fn spawn_stream_plugin() -> Arc<IpcPluginHandle> {
    let script = write_script("mock_stream.py", STREAM_PLUGIN);
    IpcPluginHandle::spawn(
        "mock-stream",
        &["python3".to_string(), script.to_string_lossy().to_string()],
        script.parent().unwrap(),
        &HashMap::new(),
        None,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn streaming_http_route_forwards_chunks() {
    if !python_available() {
        return;
    }
    let handle = spawn_stream_plugin().await;
    assert!(handle.handshake.routes[0].streaming);

    let mut stream = handle
        .handle_http_stream(HttpRequest {
            method: "GET".into(),
            path: "/v4/stream".into(),
            ..HttpRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(stream.status, 200);
    assert_eq!(
        stream.headers.get("content-type").map(String::as_str),
        Some("application/octet-stream")
    );
    let mut body = Vec::new();
    while let Some(chunk) = stream.chunks.recv().await {
        body.extend(chunk.unwrap());
    }
    assert_eq!(body, vec![1, 2, 3, 4, 5]);
    drop(stream);
}

#[tokio::test]
async fn streaming_http_route_reports_chunk_and_error() {
    if !python_available() {
        return;
    }
    let handle = spawn_stream_plugin().await;
    let mut stream = handle
        .handle_http_stream(HttpRequest {
            method: "GET".into(),
            path: "/v4/stream/error".into(),
            ..HttpRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(stream.chunks.recv().await.unwrap().unwrap(), vec![1]);
    assert_eq!(stream.chunks.recv().await.unwrap().unwrap_err(), "boom");
    assert!(stream.chunks.recv().await.is_none());
}

#[tokio::test]
async fn streaming_http_route_sends_cancel_when_dropped() {
    if !python_available() {
        return;
    }
    let handle = spawn_stream_plugin().await;
    let mut stream = handle
        .handle_http_stream(HttpRequest {
            method: "GET".into(),
            path: "/v4/stream/cancel".into(),
            ..HttpRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(stream.chunks.recv().await.unwrap().unwrap(), vec![1]);
    drop(stream);
    let state = handle.call_method("cancel_state", json!({})).await.unwrap();
    let cancelled = state["cancelled"].as_array().unwrap();
    assert_eq!(cancelled.len(), 1);
    assert!(
        cancelled[0]
            .as_str()
            .is_some_and(|id| id.starts_with("stream-"))
    );
}
