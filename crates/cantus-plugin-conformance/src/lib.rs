use cantus_protocol::LoadResult;
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::oneshot;

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
pub const PROTOCOL: u32 = 1;
const CANCELLED_MEMORY: usize = 64;
const ERROR_CODES: &[&str] = &[
    "invalid_request",
    "unknown_method",
    "unsupported",
    "not_found",
    "cancelled",
    "forbidden",
    "unavailable",
    "internal",
    "source_error",
];
const MAX_CAPTURE: usize = 200;
const CONCURRENT_CALLS: usize = 4;
const MAX_STREAMS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckStatus {
    Pass,
    Warn,
    Fail,
}

impl CheckStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Warn => "warn",
            Self::Fail => "fail",
        }
    }

    #[must_use]
    pub const fn is_fail(self) -> bool {
        matches!(self, Self::Fail)
    }
}

#[derive(Debug, Clone)]
pub struct Check {
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
}

#[derive(Debug, Clone, Default)]
pub struct Report {
    pub checks: Vec<Check>,
    pub stderr: Vec<String>,
    pub stdout_noise: Vec<String>,
}

impl Report {
    #[must_use]
    pub fn failed(&self) -> bool {
        self.checks.iter().any(|check| check.status.is_fail())
    }

    #[must_use]
    pub fn failed_count(&self) -> usize {
        self.checks
            .iter()
            .filter(|check| check.status.is_fail())
            .count()
    }

    #[must_use]
    pub fn warned_count(&self) -> usize {
        self.checks
            .iter()
            .filter(|check| check.status == CheckStatus::Warn)
            .count()
    }

    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "ok": !self.failed(),
            "checks": self.checks.iter().map(|check| json!({
                "name": check.name,
                "status": check.status.as_str(),
                "detail": check.detail,
            })).collect::<Vec<_>>(),
            "stdoutNoise": self.stdout_noise,
            "stderr": self.stderr,
        })
    }

    pub fn print_human(&self) {
        for check in &self.checks {
            println!(
                "{:<4} {}: {}",
                check.status.as_str().to_ascii_uppercase(),
                check.name,
                check.detail
            );
        }
        println!(
            "Result: {} passed, {} warnings, {} failed",
            self.checks.len() - self.failed_count() - self.warned_count(),
            self.warned_count(),
            self.failed_count()
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CallError {
    Response(String),
    Timeout,
    Closed(String),
}

impl std::fmt::Display for CallError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Response(message) => write!(formatter, "plugin error: {message}"),
            Self::Timeout => write!(formatter, "timed out"),
            Self::Closed(reason) => write!(formatter, "connection closed: {reason}"),
        }
    }
}

#[derive(Default)]
struct Pending {
    map: HashMap<u64, oneshot::Sender<Result<Value, CallError>>>,
    cancelled: VecDeque<u64>,
}

impl Pending {
    fn insert(&mut self, id: u64, sender: oneshot::Sender<Result<Value, CallError>>) {
        self.map.insert(id, sender);
    }

    fn take(&mut self, id: u64) -> Option<oneshot::Sender<Result<Value, CallError>>> {
        self.map.remove(&id)
    }

    fn mark_cancelled(&mut self, id: u64) {
        self.cancelled.push_back(id);
        while self.cancelled.len() > CANCELLED_MEMORY {
            self.cancelled.pop_front();
        }
    }

    fn take_cancelled(&mut self, id: u64) -> bool {
        self.cancelled
            .iter()
            .position(|queued| *queued == id)
            .is_some_and(|index| {
                self.cancelled.remove(index);
                true
            })
    }

    fn fail_all(&mut self, reason: &str) {
        for (_, sender) in self.map.drain() {
            let _ = sender.send(Err(CallError::Closed(reason.to_string())));
        }
    }
}

#[derive(Debug, Clone, Default)]
struct StreamCapture {
    chunks: usize,
    bytes: usize,
    ended: bool,
    error: Option<String>,
}

struct Session {
    child: tokio::sync::Mutex<Child>,
    stdin: tokio::sync::Mutex<ChildStdin>,
    pending: Mutex<Pending>,
    streams: Mutex<HashMap<String, StreamCapture>>,
    noise: Mutex<VecDeque<String>>,
    stderr: Mutex<VecDeque<String>>,
    violations: Mutex<Vec<String>>,
    last_error: Mutex<Option<Value>>,
    next_id: AtomicU64,
    logs: AtomicU64,
    closed: AtomicBool,
}

impl Session {
    fn spawn(command: &[String]) -> Result<Arc<Self>, String> {
        let (program, args) = command.split_first().ok_or("empty plugin command")?;
        let mut child = Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| format!("failed to spawn plugin: {error}"))?;
        let stdin = child.stdin.take().ok_or("plugin stdin unavailable")?;
        let stdout = child.stdout.take().ok_or("plugin stdout unavailable")?;
        let stderr = child.stderr.take();
        let session = Arc::new(Self {
            child: tokio::sync::Mutex::new(child),
            stdin: tokio::sync::Mutex::new(stdin),
            pending: Mutex::new(Pending::default()),
            streams: Mutex::new(HashMap::new()),
            noise: Mutex::new(VecDeque::new()),
            stderr: Mutex::new(VecDeque::with_capacity(MAX_CAPTURE)),
            violations: Mutex::new(Vec::new()),
            last_error: Mutex::new(None),
            next_id: AtomicU64::new(0),
            logs: AtomicU64::new(0),
            closed: AtomicBool::new(false),
        });
        tokio::spawn(read_stdout(stdout, Arc::clone(&session)));
        if let Some(stderr) = stderr {
            tokio::spawn(read_stderr(stderr, Arc::clone(&session)));
        }
        Ok(session)
    }

    async fn write_line(&self, line: &str) -> Result<(), String> {
        let mut stdin = self.stdin.lock().await;
        stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|error| error.to_string())?;
        stdin.flush().await.map_err(|error| error.to_string())
    }

    async fn call(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, CallError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(CallError::Closed("plugin closed stdout".into()));
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let (sender, receiver) = oneshot::channel();
        self.pending.lock().insert(id, sender);
        let body = json!({
            "id": id,
            "method": method,
            "params": params,
            "timeoutMs": u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
        });
        if let Err(error) = self.write_line(&format!("{body}\n")).await {
            self.pending.lock().take(id);
            return Err(CallError::Closed(error));
        }
        match tokio::time::timeout(timeout, receiver).await {
            Ok(Ok(Ok(value))) => value
                .get("error")
                .filter(|error| !error.is_null())
                .map_or_else(
                    || Ok(value.get("result").cloned().unwrap_or(Value::Null)),
                    |error| Err(CallError::Response(error_text(error))),
                ),
            Ok(Ok(Err(error))) => Err(error),
            Ok(Err(_)) => Err(CallError::Closed("response channel closed".into())),
            Err(_) => {
                let mut pending = self.pending.lock();
                pending.take(id);
                pending.mark_cancelled(id);
                drop(pending);
                Err(CallError::Timeout)
            }
        }
    }

    fn begin_stream(&self, stream_id: &str) {
        self.streams
            .lock()
            .insert(stream_id.to_string(), StreamCapture::default());
    }

    fn stream_snapshot(&self, stream_id: &str) -> StreamCapture {
        self.streams
            .lock()
            .get(stream_id)
            .cloned()
            .unwrap_or_default()
    }

    fn update_stream(&self, stream_id: &str, update: impl FnOnce(&mut StreamCapture)) {
        let mut streams = self.streams.lock();
        if streams.len() >= MAX_STREAMS && !streams.contains_key(stream_id) {
            return;
        }
        update(streams.entry(stream_id.to_string()).or_default());
    }

    fn handle_stream_notification(&self, method: &str, value: &Value) {
        let params = value.get("params").cloned().unwrap_or(Value::Null);
        let Some(stream_id) = params.get("stream_id").and_then(Value::as_str) else {
            self.violations
                .lock()
                .push(format!("{method} without stream_id"));
            return;
        };
        match method {
            "http_stream_chunk" => {
                let data = params
                    .get("data")
                    .cloned()
                    .map(serde_json::from_value::<Vec<u8>>);
                let Some(Ok(data)) = data else {
                    self.violations
                        .lock()
                        .push(format!("invalid http_stream_chunk data for {stream_id}"));
                    return;
                };
                self.update_stream(stream_id, |capture| {
                    capture.chunks = capture.chunks.saturating_add(1);
                    capture.bytes = capture.bytes.saturating_add(data.len());
                });
            }
            "http_stream_end" => self.update_stream(stream_id, |capture| capture.ended = true),
            "http_stream_error" => {
                let message = params.get("message").and_then(Value::as_str).unwrap_or("");
                if message.is_empty() {
                    self.violations
                        .lock()
                        .push(format!("http_stream_error without message for {stream_id}"));
                    return;
                }
                let message = message.to_string();
                self.update_stream(stream_id, |capture| capture.error = Some(message));
            }
            _ => {}
        }
    }

    fn handle_notification(session: &Arc<Self>, method: &str, value: &Value) {
        match method {
            "log" => {
                session.logs.fetch_add(1, Ordering::Relaxed);
            }
            "host_call" | "call_service" => {
                let Some(id) = value.get("id").cloned() else {
                    session
                        .violations
                        .lock()
                        .push(format!("{method} notification without id"));
                    return;
                };
                let (code, message) = if method == "host_call" {
                    (
                        "unsupported",
                        "conformance harness does not implement host functions",
                    )
                } else {
                    (
                        "service_unknown",
                        "conformance harness does not provide services",
                    )
                };
                let session = Arc::clone(session);
                tokio::spawn(async move {
                    let reply = json!({
                        "id": id,
                        "error": { "code": code, "message": message }
                    });
                    let _ = session.write_line(&format!("{reply}\n")).await;
                });
            }
            "http_stream_chunk" | "http_stream_end" | "http_stream_error" => {
                session.handle_stream_notification(method, value);
            }
            _ => session
                .violations
                .lock()
                .push(format!("unexpected notification: {method}")),
        }
    }

    fn handle_line(session: &Arc<Self>, line: &str) {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            push_bounded(&session.noise, line.to_string());
            return;
        };
        if let Some(method) = value.get("method").and_then(Value::as_str) {
            Self::handle_notification(session, method, &value);
            return;
        }
        if let Some(error) = value.get("error").filter(|error| !error.is_null()) {
            *session.last_error.lock() = Some(error.clone());
        }
        let id = value.get("id").and_then(Value::as_u64);
        if id.is_none() {
            session
                .violations
                .lock()
                .push(format!("response without id: {line}"));
        }
        let cancelled = {
            let mut pending = session.pending.lock();
            id.is_some_and(|id| pending.take_cancelled(id))
        };
        if cancelled {
            return;
        }
        let sender = id.and_then(|id| session.pending.lock().take(id));
        let Some(sender) = sender else {
            session
                .violations
                .lock()
                .push(format!("response with unknown id: {line}"));
            return;
        };
        let _ = sender.send(Ok(value));
    }

    async fn alive(&self) -> bool {
        self.child
            .lock()
            .await
            .try_wait()
            .is_ok_and(|status| status.is_none())
    }

    async fn shutdown(&self) {
        self.closed.store(true, Ordering::SeqCst);
        {
            let mut pending = self.pending.lock();
            pending.fail_all("conformance run finished");
        }
        {
            let mut child = self.child.lock().await;
            let _ = child.start_kill();
            let _ = child.wait().await;
            drop(child);
        }
    }
}

async fn read_stdout(stdout: ChildStdout, session: Arc<Session>) {
    let mut reader = BufReader::new(stdout);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                if buf.last() == Some(&b'\n') {
                    buf.pop();
                }
                if buf.last() == Some(&b'\r') {
                    buf.pop();
                }
                if buf.is_empty() {
                    continue;
                }
                Session::handle_line(&session, &String::from_utf8_lossy(&buf));
            }
        }
    }
    session.closed.store(true, Ordering::SeqCst);
    {
        let mut pending = session.pending.lock();
        pending.fail_all("plugin closed stdout");
    }
}

async fn read_stderr(stderr: ChildStderr, session: Arc<Session>) {
    let mut reader = BufReader::new(stderr);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                if buf.last() == Some(&b'\n') {
                    buf.pop();
                }
                if buf.last() == Some(&b'\r') {
                    buf.pop();
                }
                if buf.is_empty() {
                    continue;
                }
                push_bounded(&session.stderr, String::from_utf8_lossy(&buf).into_owned());
            }
        }
    }
}

fn error_text(error: &Value) -> String {
    if let Some(message) = error.get("message").and_then(Value::as_str) {
        return error
            .get("code")
            .and_then(Value::as_str)
            .map_or_else(|| message.to_string(), |code| format!("{code}: {message}"));
    }
    error
        .as_str()
        .map_or_else(|| error.to_string(), str::to_string)
}

fn push_bounded<T: Clone>(target: &Mutex<VecDeque<T>>, value: T) {
    let mut values = target.lock();
    if values.len() == MAX_CAPTURE {
        values.pop_front();
    }
    values.push_back(value);
}

struct Runner {
    session: Arc<Session>,
    report: Report,
    timeout: Duration,
    ping_ok: bool,
    streaming_route: Option<String>,
}

impl Runner {
    async fn run(mut self) -> Report {
        if !self.check_handshake().await {
            self.check_process().await;
            self.collect_outputs().await;
            self.session.shutdown().await;
            return self.report;
        }
        self.check_ping().await;
        self.check_unknown_method().await;
        self.check_error_shape();
        self.check_load_item().await;
        self.check_open_stream().await;
        self.check_optional("load_lyrics", track_params()).await;
        self.check_optional("on_event", json!({ "payload": "{\"op\":\"conformance\"}" }))
            .await;
        self.check_optional("handle_http", http_params()).await;
        self.check_http_stream().await;
        self.check_concurrency().await;
        self.check_cancel().await;
        self.check_process().await;
        self.collect_outputs().await;
        self.session.shutdown().await;
        self.report
    }

    fn push(&mut self, name: &str, status: CheckStatus, detail: impl Into<String>) {
        self.report.checks.push(Check {
            name: name.to_string(),
            status,
            detail: detail.into(),
        });
    }

    async fn check_handshake(&mut self) -> bool {
        match self
            .session
            .call(
                "handshake",
                json!({ "protocol": PROTOCOL, "config": Value::Null }),
                self.timeout,
            )
            .await
        {
            Ok(result) => {
                self.apply_handshake(&result);
                true
            }
            Err(CallError::Response(error) | CallError::Closed(error)) => {
                self.push("handshake", CheckStatus::Fail, error);
                false
            }
            Err(CallError::Timeout) => {
                self.push(
                    "handshake",
                    CheckStatus::Fail,
                    "no handshake response before the timeout",
                );
                false
            }
        }
    }

    fn apply_handshake(&mut self, result: &Value) {
        let Some(object) = result.as_object() else {
            self.push(
                "handshake",
                CheckStatus::Fail,
                "result is not a JSON object",
            );
            return;
        };
        let name = object.get("name").and_then(Value::as_str).unwrap_or("");
        let version = object.get("version").and_then(Value::as_str).unwrap_or("");
        if name.is_empty() {
            self.push("handshake.name", CheckStatus::Fail, "missing or empty");
        }
        if version.is_empty() {
            self.push("handshake.version", CheckStatus::Fail, "missing or empty");
        }
        let source_names = object
            .get("source_names")
            .and_then(Value::as_array)
            .map(|names| names.iter().all(Value::is_string));
        if source_names != Some(true) {
            self.push(
                "handshake.source_names",
                CheckStatus::Fail,
                "expected an array of strings",
            );
        }
        let declared = object.get("protocol").and_then(Value::as_u64);
        if declared == Some(u64::from(PROTOCOL)) {
            self.push(
                "handshake.protocol",
                CheckStatus::Pass,
                format!("declares protocol {PROTOCOL}"),
            );
        } else {
            self.push(
                "handshake.protocol",
                CheckStatus::Fail,
                format!(
                    "expected protocol {PROTOCOL}, got {}",
                    object
                        .get("protocol")
                        .map_or_else(|| "none".to_string(), Value::to_string)
                ),
            );
        }
        self.check_capabilities(object);
        self.check_limits(object);
        self.check_routes(object);
        self.push("handshake", CheckStatus::Pass, format!("{name} {version}"));
    }

    fn check_routes(&mut self, object: &serde_json::Map<String, Value>) {
        let Some(routes) = object.get("routes") else {
            self.push("handshake.routes", CheckStatus::Pass, "no routes declared");
            return;
        };
        let Some(routes) = routes.as_array() else {
            self.push("handshake.routes", CheckStatus::Fail, "expected an array");
            return;
        };
        let mut errors = Vec::new();
        let mut streaming_count = 0_usize;
        for (index, route) in routes.iter().enumerate() {
            let Some(route) = route.as_object() else {
                errors.push(format!("route[{index}] is not an object"));
                continue;
            };
            let path = route.get("path").and_then(Value::as_str);
            match path {
                Some(path) if path.starts_with('/') => {}
                Some(_) => errors.push(format!("route[{index}].path must start with `/`")),
                None => errors.push(format!("route[{index}].path must be a string")),
            }
            if let Some(methods) = route.get("methods") {
                let valid = methods
                    .as_array()
                    .is_some_and(|methods| methods.iter().all(Value::is_string));
                if !valid {
                    errors.push(format!(
                        "route[{index}].methods must be an array of strings"
                    ));
                }
            }
            if let Some(streaming) = route.get("streaming") {
                match streaming.as_bool() {
                    Some(true) => {
                        streaming_count += 1;
                        if self.streaming_route.is_none()
                            && let Some(path) = path
                        {
                            self.streaming_route = Some(streaming_probe_path(path));
                        }
                    }
                    Some(false) => {}
                    None => errors.push(format!("route[{index}].streaming must be a boolean")),
                }
            }
        }
        if errors.is_empty() {
            let detail = if routes.is_empty() {
                "no routes declared".to_string()
            } else {
                format!("{} route(s), {streaming_count} streaming", routes.len())
            };
            self.push("handshake.routes", CheckStatus::Pass, detail);
        } else {
            self.push("handshake.routes", CheckStatus::Fail, errors.join("; "));
        }
    }

    fn check_capabilities(&mut self, object: &serde_json::Map<String, Value>) {
        match object.get("capabilities") {
            Some(capabilities) if capabilities.is_object() => {
                let invalid: Vec<String> = ["routeplanner", "http_proxy", "mirrors"]
                    .into_iter()
                    .filter(|key| {
                        capabilities
                            .get(key)
                            .is_some_and(|value| !value.is_boolean())
                    })
                    .map(str::to_string)
                    .collect();
                if invalid.is_empty() {
                    self.push("handshake.capabilities", CheckStatus::Pass, "object");
                } else {
                    self.push(
                        "handshake.capabilities",
                        CheckStatus::Fail,
                        format!("non-boolean capability keys: {}", invalid.join(", ")),
                    );
                }
            }
            _ => self.push(
                "handshake.capabilities",
                CheckStatus::Warn,
                "missing capabilities object",
            ),
        }
    }

    fn check_limits(&mut self, object: &serde_json::Map<String, Value>) {
        if let Some(limits) = object.get("limits").filter(|limits| limits.is_object()) {
            self.push("handshake.limits", CheckStatus::Pass, "object");
            match limits.get("max_inflight") {
                Some(max_inflight) if max_inflight.as_u64().is_some_and(|value| value > 0) => {
                    self.push(
                        "handshake.limits.max_inflight",
                        CheckStatus::Pass,
                        max_inflight.to_string(),
                    );
                }
                Some(_) => self.push(
                    "handshake.limits.max_inflight",
                    CheckStatus::Fail,
                    "expected a positive integer",
                ),
                None => self.push(
                    "handshake.limits.max_inflight",
                    CheckStatus::Warn,
                    "missing max_inflight",
                ),
            }
        } else {
            self.push(
                "handshake.limits",
                CheckStatus::Warn,
                "missing limits object",
            );
        }
    }

    async fn check_ping(&mut self) {
        match self.session.call("ping", json!({}), self.timeout).await {
            Ok(_) => {
                self.ping_ok = true;
                self.push("ping", CheckStatus::Pass, "responded");
            }
            Err(CallError::Response(error)) if error.contains("unknown method") => {
                self.push("ping", CheckStatus::Fail, "method is not implemented");
            }
            Err(CallError::Response(error)) => {
                self.push("ping", CheckStatus::Warn, error);
            }
            Err(CallError::Timeout) => {
                self.push("ping", CheckStatus::Fail, "timed out");
            }
            Err(CallError::Closed(error)) => {
                self.push("ping", CheckStatus::Fail, error);
            }
        }
    }

    async fn check_unknown_method(&mut self) {
        match self
            .session
            .call("conformance_unknown_method", json!({}), self.timeout)
            .await
        {
            Ok(_) => self.push(
                "unknown_method",
                CheckStatus::Fail,
                "returned a result instead of an error",
            ),
            Err(CallError::Response(_)) => {
                self.push("unknown_method", CheckStatus::Pass, "returned an error");
            }
            Err(CallError::Timeout) => self.push(
                "unknown_method",
                CheckStatus::Fail,
                "timed out instead of returning an error",
            ),
            Err(CallError::Closed(error)) => {
                self.push("unknown_method", CheckStatus::Fail, error);
            }
        }
    }

    async fn check_load_item(&mut self) {
        match self
            .session
            .call(
                "load_item",
                json!({ "identifier": "conformance:unknown" }),
                self.timeout,
            )
            .await
        {
            Ok(value) if value.is_null() => {
                self.push("load_item", CheckStatus::Pass, "returned null");
            }
            Ok(value) => match serde_json::from_value::<LoadResult>(value) {
                Ok(_) => self.push(
                    "load_item",
                    CheckStatus::Pass,
                    "returned a valid LoadResult",
                ),
                Err(error) => self.push(
                    "load_item",
                    CheckStatus::Fail,
                    format!("invalid LoadResult: {error}"),
                ),
            },
            Err(CallError::Response(error)) => self.push(
                "load_item",
                CheckStatus::Warn,
                format!("application error for a synthetic identifier: {error}"),
            ),
            Err(CallError::Timeout) => self.push("load_item", CheckStatus::Fail, "timed out"),
            Err(CallError::Closed(error)) => self.push("load_item", CheckStatus::Fail, error),
        }
    }

    async fn check_open_stream(&mut self) {
        match self
            .session
            .call("open_stream", track_params(), self.timeout)
            .await
        {
            Ok(value) => self.validate_stream(&value),
            Err(CallError::Response(error)) => self.push(
                "open_stream",
                CheckStatus::Warn,
                format!("application error for a synthetic track: {error}"),
            ),
            Err(CallError::Timeout) => self.push("open_stream", CheckStatus::Fail, "timed out"),
            Err(CallError::Closed(error)) => self.push("open_stream", CheckStatus::Fail, error),
        }
    }

    fn validate_stream(&mut self, value: &Value) {
        if value.is_null() {
            self.push("open_stream", CheckStatus::Warn, "returned null");
            return;
        }
        let url = value.get("url").and_then(Value::as_str);
        let bytes = value.get("bytes_base64").and_then(Value::as_str);
        if url.is_some_and(|url| !url.is_empty()) || bytes.is_some_and(|bytes| !bytes.is_empty()) {
            self.push(
                "open_stream",
                CheckStatus::Pass,
                "returned a playable stream descriptor",
            );
            return;
        }
        let mirrors = value
            .get("mirror")
            .and_then(Value::as_array)
            .is_some_and(|mirrors| !mirrors.is_empty() && mirrors.iter().all(Value::is_string));
        if mirrors {
            self.push(
                "open_stream",
                CheckStatus::Pass,
                "returned a mirror descriptor",
            );
        } else {
            self.push(
                "open_stream",
                CheckStatus::Fail,
                "missing non-empty url, bytes_base64, or mirror list",
            );
        }
    }

    async fn check_optional(&mut self, method: &str, params: Value) {
        match self.session.call(method, params, self.timeout).await {
            Ok(_) => self.push(method, CheckStatus::Pass, "supported"),
            Err(CallError::Response(error)) => {
                self.push(method, CheckStatus::Warn, format!("not supported: {error}"));
            }
            Err(CallError::Timeout) => self.push(method, CheckStatus::Fail, "timed out"),
            Err(CallError::Closed(error)) => self.push(method, CheckStatus::Fail, error),
        }
    }

    async fn check_http_stream(&mut self) {
        let declared = self.streaming_route.clone();
        let path = declared
            .clone()
            .unwrap_or_else(|| "/conformance".to_string());
        let stream_id = "conformance-stream";
        self.session.begin_stream(stream_id);
        let params = json!({
            "method": "GET",
            "path": path,
            "query": "",
            "headers": {},
            "body": [],
            "params": {},
            "stream_id": stream_id,
        });
        match self
            .session
            .call("handle_http_stream", params, self.timeout)
            .await
        {
            Ok(head) => self.validate_stream_head(&head, stream_id).await,
            Err(CallError::Response(error)) => {
                if declared.is_some() && error.contains("unknown_method") {
                    self.push(
                        "handle_http_stream",
                        CheckStatus::Fail,
                        format!("declared streaming route but handler is missing: {error}"),
                    );
                } else {
                    self.push(
                        "handle_http_stream",
                        CheckStatus::Warn,
                        format!("not supported: {error}"),
                    );
                }
            }
            Err(CallError::Timeout) => {
                self.push("handle_http_stream", CheckStatus::Fail, "timed out");
            }
            Err(CallError::Closed(error)) => {
                self.push("handle_http_stream", CheckStatus::Fail, error);
            }
        }
    }

    async fn validate_stream_head(&mut self, head: &Value, stream_id: &str) {
        let Some(head) = head.as_object() else {
            self.push(
                "handle_http_stream",
                CheckStatus::Fail,
                "stream head is not a JSON object",
            );
            return;
        };
        let status_valid = head
            .get("status")
            .and_then(Value::as_u64)
            .is_some_and(|status| (100..=599).contains(&status));
        let headers_valid = match head.get("headers") {
            None | Some(Value::Null) => true,
            Some(Value::Object(headers)) => headers.values().all(Value::is_string),
            Some(_) => false,
        };
        if !status_valid || !headers_valid {
            self.push(
                "handle_http_stream",
                CheckStatus::Fail,
                "expected numeric status and string headers in stream head",
            );
            return;
        }

        let deadline = tokio::time::Instant::now() + self.timeout.min(Duration::from_secs(2));
        loop {
            let capture = self.session.stream_snapshot(stream_id);
            if let Some(error) = capture.error {
                self.push(
                    "handle_http_stream",
                    CheckStatus::Pass,
                    format!("stream head accepted, error reported: {error}"),
                );
                return;
            }
            if capture.ended {
                self.push(
                    "handle_http_stream",
                    CheckStatus::Pass,
                    format!(
                        "stream head accepted, {} chunk(s), {} bytes",
                        capture.chunks, capture.bytes
                    ),
                );
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let cancel = json!({
            "method": "http_cancel",
            "params": { "stream_id": stream_id },
        });
        let _ = self.session.write_line(&format!("{cancel}\n")).await;
        self.push(
            "handle_http_stream",
            CheckStatus::Warn,
            "stream head accepted, but no end or error before timeout",
        );
    }

    async fn check_concurrency(&mut self) {
        if !self.ping_ok {
            self.push(
                "concurrency",
                CheckStatus::Warn,
                "skipped because ping is unavailable",
            );
            return;
        }
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..CONCURRENT_CALLS {
            let session = Arc::clone(&self.session);
            let timeout = self.timeout;
            tasks.spawn(async move { session.call("ping", json!({}), timeout).await });
        }
        let mut failures = Vec::new();
        while let Some(result) = tasks.join_next().await {
            match result {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => failures.push(error.to_string()),
                Err(error) => failures.push(error.to_string()),
            }
        }
        if failures.is_empty() {
            self.push(
                "concurrency",
                CheckStatus::Pass,
                format!("{CONCURRENT_CALLS} concurrent requests completed"),
            );
        } else {
            self.push("concurrency", CheckStatus::Fail, failures.join("; "));
        }
    }

    fn check_error_shape(&mut self) {
        let Some(error) = self.session.last_error.lock().clone() else {
            self.push(
                "error_shape",
                CheckStatus::Warn,
                "plugin did not return an error to inspect",
            );
            return;
        };
        if let Some(message) = error.as_str() {
            self.push(
                "error_shape",
                CheckStatus::Warn,
                format!("string error instead of an object: {message}"),
            );
            return;
        }
        let code = error.get("code").and_then(Value::as_str);
        let message = error.get("message").and_then(Value::as_str);
        match (code, message) {
            (Some(code), Some(_)) if ERROR_CODES.contains(&code) => {
                self.push("error_shape", CheckStatus::Pass, format!("code={code}"));
            }
            (Some(code), Some(_)) => self.push(
                "error_shape",
                CheckStatus::Fail,
                format!("unknown error code: {code}"),
            ),
            _ => self.push("error_shape", CheckStatus::Fail, "expected {code, message}"),
        }
    }

    async fn check_cancel(&mut self) {
        match self
            .session
            .call("conformance_slow", json!({}), Duration::from_millis(150))
            .await
        {
            Err(CallError::Timeout) => {
                tokio::time::sleep(Duration::from_millis(250)).await;
                match self.session.call("ping", json!({}), self.timeout).await {
                    Ok(_) => self.push(
                        "cancel",
                        CheckStatus::Pass,
                        "timed out call cancelled, plugin still responsive",
                    ),
                    Err(error) => self.push(
                        "cancel",
                        CheckStatus::Fail,
                        format!("plugin unresponsive after cancel: {error}"),
                    ),
                }
            }
            Err(CallError::Response(_)) => self.push(
                "cancel",
                CheckStatus::Warn,
                "plugin has no slow method to cancel",
            ),
            Ok(_) => self.push(
                "cancel",
                CheckStatus::Fail,
                "returned instead of timing out",
            ),
            Err(CallError::Closed(error)) => self.push("cancel", CheckStatus::Fail, error),
        }
    }

    async fn check_process(&mut self) {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        let exited = loop {
            if self.session.closed.load(Ordering::SeqCst) || !self.session.alive().await {
                break true;
            }
            if tokio::time::Instant::now() >= deadline {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        if exited {
            self.push("process", CheckStatus::Fail, "exited during the suite");
        } else {
            self.push("process", CheckStatus::Pass, "still running");
        }
    }

    async fn collect_outputs(&mut self) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let noise = self
            .session
            .noise
            .lock()
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        self.report.stdout_noise = noise;
        if self.report.stdout_noise.is_empty() {
            self.push("stdout", CheckStatus::Pass, "protocol only");
        } else {
            self.push(
                "stdout",
                CheckStatus::Fail,
                format!(
                    "{} non-JSON line(s): {}",
                    self.report.stdout_noise.len(),
                    self.report.stdout_noise[0]
                ),
            );
        }
        let logs = self.session.logs.load(Ordering::Relaxed);
        if logs > 0 {
            self.push(
                "log_notifications",
                CheckStatus::Pass,
                format!("{logs} notification(s)"),
            );
        } else {
            self.push(
                "log_notifications",
                CheckStatus::Warn,
                "no log notifications observed",
            );
        }
        let violations = self.session.violations.lock().clone();
        if violations.is_empty() {
            self.push("response_ids", CheckStatus::Pass, "all responses matched");
        } else {
            self.push("response_ids", CheckStatus::Fail, violations.join("; "));
        }
        self.report.stderr = self.session.stderr.lock().iter().cloned().collect();
        self.push(
            "stderr",
            CheckStatus::Pass,
            format!("{} line(s) captured", self.report.stderr.len()),
        );
    }
}

fn track_params() -> Value {
    json!({
        "identifier": "conformance:track",
        "uri": "https://example.invalid/conformance",
        "title": "Conformance Track",
        "author": "Cantus",
        "isrc": null,
        "length": 1000,
        "sourceName": "conformance",
    })
}

fn http_params() -> Value {
    json!({
        "method": "GET",
        "path": "/conformance",
        "query": "",
        "headers": {},
        "body": [],
    })
}

fn streaming_probe_path(pattern: &str) -> String {
    pattern
        .split('/')
        .map(|segment| {
            if segment.starts_with('{') && segment.ends_with('}') {
                "conformance"
            } else {
                segment
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// Runs the plugin conformance suite against a command.
///
/// # Errors
/// The returned report carries failures; this function does not return an error separately.
pub async fn run(command: &[String], timeout: Duration) -> Report {
    let session = match Session::spawn(command) {
        Ok(session) => session,
        Err(error) => {
            return Report {
                checks: vec![Check {
                    name: "spawn".to_string(),
                    status: CheckStatus::Fail,
                    detail: error,
                }],
                ..Report::default()
            };
        }
    };
    let runner = Runner {
        session,
        report: Report::default(),
        timeout,
        ping_ok: false,
        streaming_route: None,
    };
    runner.run().await
}
