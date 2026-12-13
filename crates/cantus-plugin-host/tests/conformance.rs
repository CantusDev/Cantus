use cantus_plugin_host::IpcPluginHandle;
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;
use tokio::task::JoinSet;

fn python_available() -> bool {
    std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|output| output.status.success())
}

fn write_script(name: &str, body: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("cantus-conformance-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("plugin.py");
    std::fs::write(&path, body).unwrap();
    path
}

async fn spawn(name: &str, script: &std::path::Path, env: HashMap<String, String>) -> ArcHandle {
    IpcPluginHandle::spawn(
        name,
        &["python3".to_string(), script.to_string_lossy().to_string()],
        script.parent().unwrap_or_else(|| std::path::Path::new(".")),
        &env,
        None,
    )
    .await
    .unwrap()
}

type ArcHandle = std::sync::Arc<IpcPluginHandle>;

const TIMEOUT_PLUGIN: &str = r#"
import json, sys, threading, time

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def slow(rid):
    time.sleep(2)
    send({"id": rid, "result": "late"})

for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    if method == "handshake":
        send({"id": rid, "result": {"name": "timeout", "version": "1.0", "source_names": [], "protocol": 1, "limits": {"max_inflight": 4}}})
    elif method == "slow":
        threading.Thread(target=slow, args=(rid,), daemon=True).start()
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown method"}})
"#;

const ECHO_PLUGIN: &str = r#"
import json, sys, time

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
        send({"id": rid, "result": {"name": "echo", "version": "1.0", "source_names": [], "protocol": 1, "limits": {"max_inflight": 8}}})
    elif method == "echo":
        value = req["params"]["value"]
        time.sleep((value % 3) * 0.05)
        send({"id": rid, "result": value})
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown method"}})
"#;

const LOG_PLUGIN: &str = r#"
import json, sys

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
        send({"id": rid, "result": {"name": "logs", "version": "1.0", "source_names": [], "protocol": 1}})
        sys.stdout.write("not json at all\n")
        sys.stdout.flush()
        send({"method": "log", "params": {"level": "warn", "message": "structured hello"}})
        sys.stderr.buffer.write(b"INFO before \xff\xfe after\n")
        sys.stderr.buffer.write(b"X" * 100000 + b"\n")
        sys.stderr.buffer.flush()
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown method"}})
"#;

const RESTART_PLUGIN: &str = r#"
import json, os, sys

marker = os.environ["MARKER"]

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
        send({"id": rid, "result": {"name": "restart", "version": "1.0", "source_names": [], "protocol": 1}})
    elif method == "boom":
        if not os.path.exists(marker):
            open(marker, "w").write("crashed")
            sys.stdout.flush()
            os._exit(1)
        send({"id": rid, "result": "recovered"})
    elif method == "ping":
        send({"id": rid, "result": "pong"})
    else:
        send({"id": rid, "error": {"code": "unknown_method", "message": "unknown method"}})
"#;

#[tokio::test]
async fn timeout_does_not_kill_or_block_the_plugin() {
    if !python_available() {
        return;
    }
    let script = write_script("timeout", TIMEOUT_PLUGIN);
    let handle = spawn("timeout", &script, HashMap::new()).await;

    let error = handle
        .call_with_timeout("slow", json!({}), Duration::from_millis(200))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("timed out"),
        "unexpected: {error}"
    );

    let pong = handle
        .call_with_timeout("ping", json!({}), Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(pong, json!("pong"));
}

#[tokio::test]
async fn concurrent_responses_are_matched_by_id() {
    if !python_available() {
        return;
    }
    let script = write_script("echo", ECHO_PLUGIN);
    let handle = spawn("echo", &script, HashMap::new()).await;

    let mut tasks = JoinSet::new();
    for value in 0..9_u64 {
        let handle = std::sync::Arc::clone(&handle);
        tasks.spawn(async move {
            let response = handle
                .call_with_timeout("echo", json!({ "value": value }), Duration::from_secs(5))
                .await
                .unwrap();
            (value, response)
        });
    }
    let mut seen = Vec::new();
    while let Some(result) = tasks.join_next().await {
        let (value, response) = result.unwrap();
        assert_eq!(response, json!(value));
        seen.push(value);
    }
    seen.sort_unstable();
    assert_eq!(seen, (0..9).collect::<Vec<_>>());
}

#[tokio::test]
async fn noisy_output_is_captured_without_loss() {
    if !python_available() {
        return;
    }
    let script = write_script("logs", LOG_PLUGIN);
    let handle = spawn("logs", &script, HashMap::new()).await;
    handle
        .call_with_timeout("ping", json!({}), Duration::from_secs(2))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let tail = handle.tail();
    let joined = tail.join("\n");
    assert!(
        joined.contains("not json at all"),
        "missing stdout noise: {joined}"
    );
    assert!(
        joined.contains("structured hello"),
        "missing structured log: {joined}"
    );
    assert!(
        joined.contains("before") && joined.contains("after"),
        "missing lossy stderr: {joined}"
    );
    assert!(
        joined.contains("truncated"),
        "missing truncated line marker"
    );
}

#[tokio::test]
async fn unknown_method_returns_an_error_quickly() {
    if !python_available() {
        return;
    }
    let script = write_script("unknown", ECHO_PLUGIN);
    let handle = spawn("unknown", &script, HashMap::new()).await;
    let error = handle
        .call_with_timeout("does_not_exist", json!({}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("unknown method"),
        "unexpected: {error}"
    );
}

#[tokio::test]
async fn crashed_plugin_is_restarted_and_retried() {
    if !python_available() {
        return;
    }
    let script = write_script("restart", RESTART_PLUGIN);
    let marker = script.parent().unwrap().join("crashed.marker");
    let _ = std::fs::remove_file(&marker);
    let mut env = HashMap::new();
    env.insert("MARKER".to_string(), marker.to_string_lossy().to_string());
    let handle = spawn("restart", &script, env).await;

    let result = handle
        .call_with_timeout("boom", json!({}), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(result, json!("recovered"));
    let status = handle.status();
    assert_eq!(status.state, "running");
    assert!(status.restarts >= 1, "restarts not counted: {status:?}");
    assert!(
        handle
            .call_with_timeout("ping", json!({}), Duration::from_secs(2))
            .await
            .is_ok()
    );
}
