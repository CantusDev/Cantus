use crate::host_bridge::{HostBridge, parse_timeout};
use crate::plugin_log::{PluginLevel, PluginLogSink, max_line_bytes, raw_log_path};
use crate::plugin_routes::{normalize_routes, route_summary};
use crate::stream_resolver::{ensure_load_result_encoded, resolve_open_stream};
use async_trait::async_trait;
use cantus_plugin_api::PLUGIN_PROTOCOL_VERSION;
use cantus_plugin_api::proto::{HandshakeResponse, HttpRequest, HttpResponse, HttpStreamHead};
use cantus_protocol::{DecodedTrackData, LoadResult, Message};
use cantus_sources::{
    OpenedAudioStream, RoutePlanner, SourceError, SourceManager, SourceManagerRegistry,
};
use parking_lot::{Mutex, RwLock};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Semaphore, mpsc, oneshot};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(30);
const PING_TIMEOUT: Duration = Duration::from_secs(10);
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(30);
const RESTART_ATTEMPTS: u32 = 5;
const TAIL_LINES: usize = 200;

#[derive(Debug, Error)]
pub enum PluginHostError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("TOML parse error: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Plugin(String),
    #[error("plugin request timed out: {0}")]
    Timeout(String),
    #[error("plugin unavailable: {0}")]
    Unavailable(String),
    #[error("DSP error: {0}")]
    Dsp(String),
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginRuntimeStatus {
    pub name: String,
    pub version: String,
    pub protocol: u32,
    pub pid: u32,
    pub state: String,
    pub log_path: String,
    pub restarts: u64,
    pub rpc_errors: u64,
    pub last_error: Option<String>,
    pub route_planner: bool,
    pub routes: Vec<String>,
}

#[derive(Debug, Clone)]
struct SpawnSpec {
    program: PathBuf,
    args: Vec<String>,
    workdir: PathBuf,
    env: HashMap<String, String>,
}

#[derive(Debug, Default)]
struct PendingState {
    map: HashMap<u64, oneshot::Sender<Result<Value, PluginHostError>>>,
}

impl PendingState {
    fn insert(&mut self, id: u64, sender: oneshot::Sender<Result<Value, PluginHostError>>) {
        self.map.insert(id, sender);
    }

    fn take(&mut self, id: u64) -> Option<oneshot::Sender<Result<Value, PluginHostError>>> {
        self.map.remove(&id)
    }

    fn fail_all(&mut self, reason: &str) {
        for (_, sender) in self.map.drain() {
            let _ = sender.send(Err(PluginHostError::Unavailable(reason.to_string())));
        }
    }
}

type HttpStreamChunk = Result<Vec<u8>, String>;
type HttpStreamSender = mpsc::UnboundedSender<HttpStreamChunk>;
type HttpStreams = HashMap<String, HttpStreamSender>;

struct ConnectionShared {
    pending: Mutex<PendingState>,
    cancelled: Mutex<VecDeque<u64>>,
    closed: AtomicBool,
    close_reason: Mutex<Option<String>>,
    plugin_name: String,
    roles: Vec<String>,
    broker: Option<Arc<Broker>>,
    host: Arc<HostBridge>,
    writer: mpsc::UnboundedSender<String>,
    outbound: Arc<Semaphore>,
    streams: Mutex<HttpStreams>,
    next_stream: AtomicU64,
    max_stream_chunk_bytes: usize,
}

const MAX_HTTP_STREAM_CHUNK_BYTES: usize = 1024 * 1024;

pub struct PluginHttpStream {
    pub status: u32,
    pub headers: HashMap<String, String>,
    pub chunks: mpsc::UnboundedReceiver<HttpStreamChunk>,
    pub cancel: HttpStreamCancel,
}

pub struct HttpStreamCancel {
    shared: Arc<ConnectionShared>,
    writer: mpsc::UnboundedSender<String>,
    stream_id: String,
}

impl Drop for HttpStreamCancel {
    fn drop(&mut self) {
        let removed = self.shared.streams.lock().remove(&self.stream_id);
        if removed.is_some() {
            send_http_cancel(&self.writer, &self.stream_id);
        }
    }
}

fn send_http_cancel(writer: &mpsc::UnboundedSender<String>, stream_id: &str) {
    let line = json!({
        "method": "http_cancel",
        "params": { "stream_id": stream_id }
    });
    let _ = writer.send(format!("{line}\n"));
}

const CANCELLED_MEMORY: usize = 64;
const DEFAULT_MAX_SERVICE_REQUEST_BYTES: usize = 8 * 1024 * 1024;
const MIN_SERVICE_REQUEST_BYTES: usize = 1024;
const MAX_SERVICE_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_PENDING_SERVICE_CALLS: usize = 16;

#[derive(Debug, Clone)]
pub struct ServicePolicy {
    pub allow_callers: Vec<String>,
    pub max_request_bytes: usize,
}

impl Default for ServicePolicy {
    fn default() -> Self {
        Self {
            allow_callers: vec!["*".to_string()],
            max_request_bytes: DEFAULT_MAX_SERVICE_REQUEST_BYTES,
        }
    }
}

impl ServicePolicy {
    #[must_use]
    pub fn from_config(config: Option<&Value>) -> Self {
        let host = config.and_then(|value| value.get("host"));
        let allow_callers = host
            .and_then(|value| value.get("allowCallers"))
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .filter(|items| !items.is_empty())
            .unwrap_or_else(|| vec!["*".to_string()]);
        let max_request_bytes = host
            .and_then(|value| value.get("maxRequestBytes"))
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(DEFAULT_MAX_SERVICE_REQUEST_BYTES)
            .max(MIN_SERVICE_REQUEST_BYTES);
        Self {
            allow_callers,
            max_request_bytes,
        }
    }

    fn allows(&self, caller: &str) -> bool {
        self.allow_callers
            .iter()
            .any(|allowed| allowed == "*" || allowed == caller)
    }
}

/// Host allow/deny policy applied to URLs a plugin asks the host to fetch.
#[derive(Debug, Clone)]
pub struct StreamPolicy {
    allow_hosts: Vec<String>,
    deny_hosts: Vec<String>,
}

impl Default for StreamPolicy {
    fn default() -> Self {
        Self {
            allow_hosts: vec!["*".to_string()],
            deny_hosts: Vec::new(),
        }
    }
}

impl StreamPolicy {
    #[must_use]
    pub fn from_config(config: Option<&Value>) -> Self {
        let host = config.and_then(|value| value.get("host"));
        let read = |key: &str| {
            host.and_then(|value| value.get(key))
                .and_then(Value::as_array)
                .map_or_default(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|item| item.trim().to_ascii_lowercase())
                        .filter(|item| !item.is_empty())
                        .collect::<Vec<_>>()
                })
        };
        let allow_hosts = read("allowStreamHosts");
        Self {
            allow_hosts: if allow_hosts.is_empty() {
                vec!["*".to_string()]
            } else {
                allow_hosts
            },
            deny_hosts: read("denyStreamHosts"),
        }
    }

    /// Returns the rejected host when the URL is not allowed.
    #[must_use]
    pub fn denied_host(&self, url: &str) -> Option<String> {
        let Some(host) = stream_host(url) else {
            return Some("an invalid or non-HTTP URL".to_string());
        };
        if self
            .deny_hosts
            .iter()
            .any(|pattern| matches_host(pattern, &host))
        {
            return Some(host);
        }
        if self
            .allow_hosts
            .iter()
            .any(|pattern| matches_host(pattern, &host))
        {
            return None;
        }
        Some(host)
    }
}

fn stream_host(url: &str) -> Option<String> {
    let parsed = reqwest::Url::parse(url).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    parsed.host_str().map(str::to_ascii_lowercase)
}

fn matches_host(pattern: &str, host: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    pattern
        .strip_prefix("*.")
        .is_some_and(|suffix| host.ends_with(&format!(".{suffix}")))
        || pattern == host
}

#[derive(Default)]
pub struct Broker {
    services: RwLock<HashMap<String, ServiceEntry>>,
}

struct ServiceEntry {
    handle: Weak<IpcPluginHandle>,
    policy: ServicePolicy,
}

fn send_service_line(
    writer: &mpsc::UnboundedSender<String>,
    id: Option<&Value>,
    result: Result<Value, (&'static str, String)>,
) {
    let value = match result {
        Ok(value) => json!({ "id": id, "result": value }),
        Err((code, message)) => json!({ "id": id, "error": { "code": code, "message": message } }),
    };
    let mut line = value.to_string();
    line.push('\n');
    let _ = writer.send(line);
}

fn fail_service(
    writer: &mpsc::UnboundedSender<String>,
    id: Option<&Value>,
    code: &'static str,
    message: impl Into<String>,
) {
    send_service_line(writer, id, Err((code, message.into())));
}

fn classify_service_error(error: &PluginHostError) -> (&'static str, String) {
    match error {
        PluginHostError::Timeout(_) => ("service_timeout", error.to_string()),
        PluginHostError::Unavailable(_) => ("service_unavailable", error.to_string()),
        _ => ("service_error", error.to_string()),
    }
}

struct ServiceCall {
    handle: Weak<IpcPluginHandle>,
    method: String,
    payload: Value,
    timeout: Duration,
}

impl ServicePolicy {
    fn target(&self, caller: &str, service: &str) -> Result<(), (&'static str, String)> {
        if self.allows(caller) {
            Ok(())
        } else {
            Err(("service_denied", format!("{caller} may not call {service}")))
        }
    }

    fn check_size(&self, payload: &Value) -> Result<(), (&'static str, String)> {
        let size = serde_json::to_vec(payload).map_or(0, |bytes| bytes.len());
        if size > self.max_request_bytes {
            return Err((
                "service_request_too_large",
                format!(
                    "request is {size} bytes, limit is {}",
                    self.max_request_bytes
                ),
            ));
        }
        Ok(())
    }
}

impl Broker {
    pub fn register_service(
        &self,
        name: String,
        handle: Weak<IpcPluginHandle>,
        policy: ServicePolicy,
    ) {
        self.services
            .write()
            .insert(name, ServiceEntry { handle, policy });
    }

    pub async fn handle_call(
        &self,
        caller: &str,
        roles: &[String],
        id: Option<Value>,
        params: Value,
        writer: &mpsc::UnboundedSender<String>,
        outbound: &Arc<Semaphore>,
    ) {
        let Ok(_permit) = Arc::clone(outbound).try_acquire_owned() else {
            fail_service(
                writer,
                id.as_ref(),
                "service_busy",
                "too many pending service calls",
            );
            return;
        };
        let call = match self.resolve(caller, roles, &params) {
            Ok(call) => call,
            Err((code, message)) => {
                fail_service(writer, id.as_ref(), code, message);
                return;
            }
        };
        let Some(handle) = call.handle.upgrade() else {
            let message = params
                .get("service")
                .and_then(Value::as_str)
                .unwrap_or("service");
            fail_service(
                writer,
                id.as_ref(),
                "service_unavailable",
                format!("service {message} is not running"),
            );
            return;
        };
        let result = handle
            .call_with_timeout(&call.method, call.payload, call.timeout)
            .await
            .map_err(|error| classify_service_error(&error));
        send_service_line(writer, id.as_ref(), result);
    }

    fn resolve(
        &self,
        caller: &str,
        roles: &[String],
        params: &Value,
    ) -> Result<ServiceCall, (&'static str, String)> {
        if roles.iter().any(|role| role == "service") {
            return Err((
                "service_depth",
                "service plugins cannot call services".into(),
            ));
        }
        let service = params.get("service").and_then(Value::as_str).unwrap_or("");
        let method = params.get("method").and_then(Value::as_str).unwrap_or("");
        if service.is_empty() || method.is_empty() {
            return Err((
                "service_invalid_request",
                "service and method are required".into(),
            ));
        }
        let entry = self
            .services
            .read()
            .get(service)
            .map(|entry| (entry.handle.clone(), entry.policy.clone()));
        let Some((handle, policy)) = entry else {
            return Err(("service_unknown", format!("no service named {service}")));
        };
        policy.target(caller, service)?;
        let payload = params.get("params").cloned().unwrap_or(Value::Null);
        policy.check_size(&payload)?;
        let timeout = params.get("timeoutMs").and_then(Value::as_u64).map_or(
            DEFAULT_CALL_TIMEOUT,
            |millis| {
                Duration::from_millis(millis).clamp(Duration::from_millis(1), MAX_SERVICE_TIMEOUT)
            },
        );
        Ok(ServiceCall {
            handle,
            method: method.to_string(),
            payload,
            timeout,
        })
    }
}

impl ConnectionShared {
    fn close(&self, reason: &str) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        *self.close_reason.lock() = Some(reason.to_string());
        self.pending.lock().fail_all(reason);
        let streams: Vec<_> = self.streams.lock().drain().map(|(_, tx)| tx).collect();
        for tx in streams {
            let _ = tx.send(Err(reason.to_string()));
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn reason(&self) -> Option<String> {
        self.close_reason.lock().clone()
    }
}

struct Connection {
    shared: Arc<ConnectionShared>,
    writer: mpsc::UnboundedSender<String>,
    permits: Arc<Semaphore>,
    protocol: u32,
    pid: u32,
    child: tokio::sync::Mutex<Child>,
    next_id: AtomicU64,
}

impl Connection {
    fn is_closed(&self) -> bool {
        self.shared.is_closed()
    }

    async fn is_alive(&self) -> bool {
        if self.is_closed() {
            return false;
        }
        let mut child = self.child.lock().await;
        matches!(child.try_wait(), Ok(None))
    }

    async fn exit_status(&self) -> Option<std::process::ExitStatus> {
        self.child.lock().await.try_wait().ok().flatten()
    }

    async fn request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, PluginHostError> {
        if self.is_closed() {
            return Err(PluginHostError::Unavailable(
                self.shared
                    .reason()
                    .unwrap_or_else(|| "plugin connection closed".into()),
            ));
        }
        let permit = if method == "ping" {
            None
        } else {
            Some(
                tokio::time::timeout(timeout, self.permits.acquire())
                    .await
                    .map_err(|_| PluginHostError::Timeout(format!("waiting for {method} slot")))?
                    .map_err(|_| PluginHostError::Unavailable("plugin semaphore closed".into()))?,
            )
        };

        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let started = Instant::now();
        let (tx, rx) = oneshot::channel();
        self.shared.pending.lock().insert(id, tx);
        let mut body = json!({ "id": id, "method": method, "params": params });
        body["timeoutMs"] = json!(u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX));
        let line = format!("{body}\n");
        if self.writer.send(line).is_err() {
            self.shared.pending.lock().take(id);
            return Err(PluginHostError::Unavailable("plugin writer closed".into()));
        }

        let result = match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(value))) => Ok(value),
            Ok(Ok(Err(error))) => Err(error),
            Ok(Err(_)) => Err(PluginHostError::Unavailable(
                self.shared
                    .reason()
                    .unwrap_or_else(|| "plugin response channel closed".into()),
            )),
            Err(_) => {
                self.shared.pending.lock().take(id);
                {
                    let mut cancelled = self.shared.cancelled.lock();
                    cancelled.push_back(id);
                    while cancelled.len() > CANCELLED_MEMORY {
                        cancelled.pop_front();
                    }
                    drop(cancelled);
                }
                let _ = self.writer.send(format!(
                    "{}\n",
                    json!({ "method": "cancel", "params": { "id": id } })
                ));
                Err(PluginHostError::Timeout(format!(
                    "{method} after {timeout:?}"
                )))
            }
        };
        drop(permit);
        if method != "ping" {
            let elapsed_ms = started.elapsed().as_millis();
            match &result {
                Ok(_) => tracing::debug!(
                    target: "cantus::plugin",
                    plugin = %self.shared.plugin_name,
                    method,
                    elapsed_ms,
                    "plugin rpc ok"
                ),
                Err(error) => tracing::debug!(
                    target: "cantus::plugin",
                    plugin = %self.shared.plugin_name,
                    method,
                    elapsed_ms,
                    %error,
                    "plugin rpc failed"
                ),
            }
        }
        result
    }

    async fn shutdown(&self) {
        self.shared.close("plugin shutdown requested");
        let mut child = self.child.lock().await;
        let _ = child.start_kill();
        let _ = child.wait().await;
        drop(child);
    }
}

pub struct IpcPluginHandle {
    pub name: String,
    pub handshake: HandshakeResponse,
    spec: SpawnSpec,
    config: Mutex<Option<Value>>,
    connection: RwLock<Option<Arc<Connection>>>,
    tail: Arc<Mutex<VecDeque<String>>>,
    health: Mutex<Health>,
    restart_lock: tokio::sync::Mutex<()>,
    restarts: AtomicU64,
    rpc_errors: AtomicU64,
    warned_unbound: AtomicBool,
    broker: Option<Arc<Broker>>,
    host: Arc<HostBridge>,
}

#[derive(Default)]
struct Health {
    quarantined: bool,
    failures: u32,
    missed_pings: u32,
    last_error: Option<String>,
    state: &'static str,
}

fn resolve_program(spec: &SpawnSpec) -> PathBuf {
    if spec.program.is_relative()
        && (spec.program.to_string_lossy().contains('/')
            || spec.program.to_string_lossy().contains('\\'))
    {
        spec.workdir.join(&spec.program)
    } else {
        spec.program.clone()
    }
}

fn spawn_process(
    spec: &SpawnSpec,
) -> Result<
    (
        Child,
        ChildStdin,
        ChildStdout,
        Option<tokio::process::ChildStderr>,
        u32,
    ),
    PluginHostError,
> {
    let mut cmd = Command::new(resolve_program(spec));
    cmd.args(&spec.args)
        .current_dir(&spec.workdir)
        .envs(&spec.env)
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn()?;
    let pid = child.id().unwrap_or(0);
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| PluginHostError::Plugin("missing child stdin".into()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| PluginHostError::Plugin("missing child stdout".into()))?;
    let stderr = child.stderr.take();
    Ok((child, stdin, stdout, stderr, pid))
}

fn spawn_stderr_reader(
    name: &str,
    pid: u32,
    stderr: Option<tokio::process::ChildStderr>,
    tail: Arc<Mutex<VecDeque<String>>>,
) {
    let Some(stderr) = stderr else {
        return;
    };
    let plugin = name.to_string();
    tokio::spawn(async move {
        let mut sink = PluginLogSink::new(&plugin, pid, tail);
        let mut reader = BufReader::new(stderr);
        let mut buf = Vec::new();
        loop {
            match read_line_capped(&mut reader, &mut buf, max_line_bytes()).await {
                Ok((0, _)) => break,
                Ok((read, truncated)) => {
                    if buf.last() == Some(&b'\r') {
                        buf.pop();
                    }
                    if buf.is_empty() && !truncated {
                        continue;
                    }
                    let text = String::from_utf8_lossy(&buf);
                    let line = if truncated {
                        format!(
                            "{text} [truncated {} bytes]",
                            read.saturating_sub(buf.len())
                        )
                    } else {
                        text.into_owned()
                    };
                    sink.stderr_line(&line);
                }
                Err(error) => {
                    sink.stdout_line(&format!("failed to read stderr: {error}"));
                    break;
                }
            }
        }
    });
}

async fn read_line_capped<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    limit: usize,
) -> std::io::Result<(usize, bool)> {
    buf.clear();
    let mut total = 0usize;
    let mut truncated = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok((total, truncated));
        }
        if let Some(position) = available.iter().position(|&byte| byte == b'\n') {
            let chunk = &available[..position];
            total += chunk.len() + 1;
            let keep = chunk.len().min(limit.saturating_sub(buf.len()));
            buf.extend_from_slice(&chunk[..keep]);
            truncated |= keep < chunk.len();
            reader.consume(position + 1);
            return Ok((total, truncated));
        }
        total += available.len();
        let keep = available.len().min(limit.saturating_sub(buf.len()));
        buf.extend_from_slice(&available[..keep]);
        truncated |= keep < available.len();
        let consumed = available.len();
        reader.consume(consumed);
    }
}

fn truncated_stdout_message(limit: usize, read: usize, buf: &[u8]) -> String {
    let preview = String::from_utf8_lossy(&buf[..buf.len().min(160)]);
    format!(
        "plugin stdout line exceeded {limit} bytes ({read} bytes total, {} kept): {preview}",
        buf.len()
    )
}

fn spawn_stdout_reader(
    mut reader: BufReader<ChildStdout>,
    shared: Arc<ConnectionShared>,
    log: Arc<Mutex<PluginLogSink>>,
    limit: usize,
) {
    tokio::spawn(async move {
        let mut buf = Vec::new();
        loop {
            match read_line_capped(&mut reader, &mut buf, limit).await {
                Ok((0, _)) => break,
                Ok((read, truncated)) => {
                    if buf.last() == Some(&b'\r') {
                        buf.pop();
                    }
                    if truncated {
                        log.lock()
                            .stdout_line(&truncated_stdout_message(limit, read, &buf));
                    } else if !buf.is_empty() {
                        let text = String::from_utf8_lossy(&buf);
                        handle_stdout_line(&text, &shared, &log);
                    }
                }
                Err(error) => {
                    log.lock()
                        .stdout_line(&format!("failed to read stdout: {error}"));
                    break;
                }
            }
        }
        shared.close("plugin closed stdout");
    });
}

fn handle_host_call(shared: &Arc<ConnectionShared>, value: &Value) {
    let id = value.get("id").cloned();
    let params = value.get("params").cloned().unwrap_or(Value::Null);
    let function = params
        .get("function")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if function.is_empty() {
        fail_service(
            &shared.writer,
            id.as_ref(),
            "invalid_request",
            "host function name is required",
        );
        return;
    }
    let call_params = params.get("params").cloned().unwrap_or(Value::Null);
    let timeout = parse_timeout(&params);
    let host = Arc::clone(&shared.host);
    let caller = shared.plugin_name.clone();
    let writer = shared.writer.clone();
    let outbound = Arc::clone(&shared.outbound);
    tokio::spawn(async move {
        let Ok(_permit) = outbound.try_acquire_owned() else {
            fail_service(
                &writer,
                id.as_ref(),
                "service_busy",
                "too many pending plugin calls",
            );
            return;
        };
        let result =
            match tokio::time::timeout(timeout, host.call(&caller, &function, call_params)).await {
                Ok(Ok(result)) => Ok(result),
                Ok(Err(error)) => Err((error.code, error.message)),
                Err(_) => Err(("internal", format!("host function `{function}` timed out"))),
            };
        send_service_line(&writer, id.as_ref(), result);
    });
}

fn handle_http_stream_notification(shared: &Arc<ConnectionShared>, method: &str, value: &Value) {
    let params = value.get("params").cloned().unwrap_or(Value::Null);
    let Some(stream_id) = params.get("stream_id").and_then(Value::as_str) else {
        return;
    };
    match method {
        "http_stream_chunk" => {
            let sender = shared.streams.lock().get(stream_id).cloned();
            let Some(sender) = sender else {
                return;
            };
            let data = match params
                .get("data")
                .cloned()
                .map(serde_json::from_value::<Vec<u8>>)
            {
                Some(Ok(data)) if data.len() <= shared.max_stream_chunk_bytes => data,
                Some(Ok(data)) => {
                    let message = format!(
                        "HTTP stream chunk is {} bytes, limit is {} bytes",
                        data.len(),
                        shared.max_stream_chunk_bytes
                    );
                    shared.streams.lock().remove(stream_id);
                    let _ = sender.send(Err(message));
                    return;
                }
                _ => {
                    shared.streams.lock().remove(stream_id);
                    let _ = sender.send(Err("invalid HTTP stream chunk data".to_string()));
                    return;
                }
            };
            if sender.send(Ok(data)).is_err() && shared.streams.lock().remove(stream_id).is_some() {
                send_http_cancel(&shared.writer, stream_id);
            }
        }
        "http_stream_end" => {
            shared.streams.lock().remove(stream_id);
        }
        "http_stream_error" => {
            let message = params
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("plugin HTTP stream failed")
                .to_string();
            let sender = shared.streams.lock().remove(stream_id);
            if let Some(sender) = sender {
                let _ = sender.send(Err(message));
            }
        }
        _ => {}
    }
}

fn error_message(error: &Value) -> String {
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

fn handle_stdout_line(line: &str, shared: &Arc<ConnectionShared>, log: &Arc<Mutex<PluginLogSink>>) {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        log.lock().stdout_line(line);
        return;
    };
    if let Some(method) = value.get("method").and_then(Value::as_str) {
        if method == "log" {
            let params = value.get("params").cloned().unwrap_or(Value::Null);
            let level = params
                .get("level")
                .and_then(Value::as_str)
                .and_then(parse_level)
                .unwrap_or(PluginLevel::Info);
            let message = params
                .get("message")
                .or_else(|| params.get("msg"))
                .and_then(Value::as_str)
                .unwrap_or("");
            log.lock().structured(level, message);
        } else if method == "call_service" {
            let id = value.get("id").cloned();
            let params = value.get("params").cloned().unwrap_or(Value::Null);
            if let Some(broker) = shared.broker.clone() {
                let caller = shared.plugin_name.clone();
                let roles = shared.roles.clone();
                let writer = shared.writer.clone();
                let outbound = Arc::clone(&shared.outbound);
                tokio::spawn(async move {
                    broker
                        .handle_call(&caller, &roles, id, params, &writer, &outbound)
                        .await;
                });
            } else {
                fail_service(
                    &shared.writer,
                    id.as_ref(),
                    "service_unavailable",
                    "this host does not provide a service broker",
                );
            }
        } else if method == "host_call" {
            handle_host_call(shared, &value);
        } else if matches!(
            method,
            "http_stream_chunk" | "http_stream_end" | "http_stream_error"
        ) {
            handle_http_stream_notification(shared, method, &value);
        } else {
            log.lock()
                .stdout_line(&format!("unexpected notification method: {method}"));
        }
        return;
    }

    let id = value.get("id").and_then(Value::as_u64);
    let cancelled = id.is_some_and(|id| {
        let mut cancelled = shared.cancelled.lock();
        cancelled
            .iter()
            .position(|entry| *entry == id)
            .is_some_and(|index| {
                cancelled.remove(index);
                true
            })
    });
    if cancelled {
        return;
    }
    let sender = id.and_then(|id| shared.pending.lock().take(id));
    let Some(sender) = sender else {
        log.lock()
            .stdout_line(&format!("response without pending request: {line}"));
        return;
    };
    let error = value.get("error").filter(|value| !value.is_null());
    if let Some(error) = error {
        let _ = sender.send(Err(PluginHostError::Plugin(error_message(error))));
    } else {
        let _ = sender.send(Ok(value.get("result").cloned().unwrap_or(Value::Null)));
    }
}

fn parse_level(name: &str) -> Option<PluginLevel> {
    match name.to_ascii_lowercase().as_str() {
        "trace" => Some(PluginLevel::Trace),
        "debug" => Some(PluginLevel::Debug),
        "info" => Some(PluginLevel::Info),
        "warn" | "warning" => Some(PluginLevel::Warn),
        "error" => Some(PluginLevel::Error),
        _ => None,
    }
}

async fn perform_handshake(
    stdin: &mut ChildStdin,
    stdout: &mut BufReader<ChildStdout>,
    log: &Arc<Mutex<PluginLogSink>>,
    config: Option<&Value>,
) -> Result<HandshakeResponse, PluginHostError> {
    let request = json!({
        "id": 0,
        "method": "handshake",
        "params": { "protocol": PLUGIN_PROTOCOL_VERSION, "config": config.cloned().unwrap_or(Value::Null) }
    });
    let line = format!("{request}\n");
    tokio::time::timeout(HANDSHAKE_TIMEOUT, stdin.write_all(line.as_bytes()))
        .await
        .map_err(|_| PluginHostError::Timeout("handshake write".into()))??;
    tokio::time::timeout(HANDSHAKE_TIMEOUT, stdin.flush())
        .await
        .map_err(|_| PluginHostError::Timeout("handshake flush".into()))??;

    let mut buf = Vec::new();
    loop {
        buf.clear();
        let read = tokio::time::timeout(HANDSHAKE_TIMEOUT, stdout.read_until(b'\n', &mut buf))
            .await
            .map_err(|_| PluginHostError::Timeout("handshake response".into()))??;
        if read == 0 {
            return Err(PluginHostError::Plugin(
                "plugin closed stdout during handshake".into(),
            ));
        }
        if buf.last() == Some(&b'\n') {
            buf.pop();
        }
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
        let text = String::from_utf8_lossy(&buf);
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            log.lock().stdout_line(&text);
            continue;
        };
        if value.get("method").and_then(Value::as_str) == Some("log") {
            log.lock().stdout_line(&text);
            continue;
        }
        if let Some(error) = value.get("error").filter(|value| !value.is_null()) {
            return Err(PluginHostError::Plugin(format!(
                "handshake failed: {}",
                error_message(error)
            )));
        }
        let result = value.get("result").cloned().unwrap_or(Value::Null);
        return Ok(serde_json::from_value(result)?);
    }
}

impl IpcPluginHandle {
    /// Spawns an out-of-process IPC plugin and performs the initial handshake.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if spawning the child process or the handshake RPC fails.
    pub async fn spawn(
        name: &str,
        command: &[String],
        working_dir: &Path,
        env: &HashMap<String, String>,
        plugin_config: Option<&Value>,
    ) -> Result<Arc<Self>, PluginHostError> {
        Self::spawn_with_broker(name, command, working_dir, env, plugin_config, None).await
    }

    /// Spawns an out-of-process IPC plugin with a service broker.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if spawning the child process or the handshake RPC fails.
    pub async fn spawn_with_broker(
        name: &str,
        command: &[String],
        working_dir: &Path,
        env: &HashMap<String, String>,
        plugin_config: Option<&Value>,
        broker: Option<Arc<Broker>>,
    ) -> Result<Arc<Self>, PluginHostError> {
        Self::spawn_with_broker_and_host(
            name,
            command,
            working_dir,
            env,
            plugin_config,
            broker,
            Arc::new(HostBridge::default()),
        )
        .await
    }

    /// Spawns an out-of-process IPC plugin with a service broker and host function bridge.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if spawning the child process or the handshake RPC fails.
    pub async fn spawn_with_broker_and_host(
        name: &str,
        command: &[String],
        working_dir: &Path,
        env: &HashMap<String, String>,
        plugin_config: Option<&Value>,
        broker: Option<Arc<Broker>>,
        host: Arc<HostBridge>,
    ) -> Result<Arc<Self>, PluginHostError> {
        let (program, args) = command
            .split_first()
            .ok_or_else(|| PluginHostError::Plugin("empty plugin command".into()))?;
        let abs_workdir =
            std::fs::canonicalize(working_dir).unwrap_or_else(|_| working_dir.to_path_buf());
        let spec = SpawnSpec {
            program: PathBuf::from(program),
            args: args.to_vec(),
            workdir: abs_workdir,
            env: env.clone(),
        };
        let config = plugin_config.cloned();
        let tail = Arc::new(Mutex::new(VecDeque::with_capacity(TAIL_LINES)));
        let (connection, handshake) = connect(
            name,
            &spec,
            config.clone(),
            tail.clone(),
            broker.clone(),
            Arc::clone(&host),
        )
        .await?;
        let handle = Arc::new(Self {
            name: name.to_string(),
            handshake,
            spec,
            config: Mutex::new(config),
            broker,
            host,
            connection: RwLock::new(Some(connection)),
            tail,
            health: Mutex::new(Health {
                state: "running",
                ..Health::default()
            }),
            restart_lock: tokio::sync::Mutex::new(()),
            restarts: AtomicU64::new(0),
            rpc_errors: AtomicU64::new(0),
            warned_unbound: AtomicBool::new(false),
        });
        tokio::spawn(watchdog(Arc::clone(&handle)));
        Ok(handle)
    }

    fn connection(&self) -> Option<Arc<Connection>> {
        self.connection.read().clone()
    }

    #[must_use]
    pub const fn supports_route_planner(&self) -> bool {
        self.handshake.capabilities.routeplanner
    }

    pub fn warn_if_unbound(&self) {
        if !self.supports_route_planner() && !self.warned_unbound.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                target: "cantus::plugin",
                plugin = %self.name,
                "Route planner is enabled, but this plugin does not advertise the routeplanner capability; its requests leave from the default IP"
            );
        }
    }

    fn note_success(&self) {
        let mut health = self.health.lock();
        health.failures = 0;
        health.last_error = None;
        if !health.quarantined {
            health.state = "running";
        }
    }

    fn note_failure(&self, error: &PluginHostError) {
        self.rpc_errors.fetch_add(1, Ordering::Relaxed);
        let transport = matches!(
            error,
            PluginHostError::Unavailable(_) | PluginHostError::Io(_)
        );
        let mut health = self.health.lock();
        health.last_error = Some(error.to_string());
        if health.quarantined {
            return;
        }
        if !transport {
            if matches!(error, PluginHostError::Timeout(_)) {
                health.state = "degraded";
            }
            return;
        }
        health.failures = health.failures.saturating_add(1);
        health.state = if health.failures >= RESTART_ATTEMPTS {
            health.quarantined = true;
            "quarantined"
        } else {
            "degraded"
        };
    }

    async fn restart_once(&self) -> Result<(), PluginHostError> {
        let _guard = self.restart_lock.lock().await;
        if self.health.lock().quarantined {
            return Err(PluginHostError::Unavailable("plugin is quarantined".into()));
        }
        self.host.release_plugin(&self.name);
        self.health.lock().state = "restarting";
        let config = self.config.lock().clone();
        let (connection, handshake) = connect(
            &self.name,
            &self.spec,
            config,
            Arc::clone(&self.tail),
            self.broker.clone(),
            Arc::clone(&self.host),
        )
        .await?;
        let old = self.connection.write().take();
        *self.connection.write() = Some(connection);
        if old.is_some() {
            self.restarts.fetch_add(1, Ordering::Relaxed);
        }
        if handshake.source_names != self.handshake.source_names {
            tracing::warn!(
                target: "cantus::plugin",
                plugin = %self.name,
                before = ?self.handshake.source_names,
                after = ?handshake.source_names,
                "plugin changed its source managers after restart; new sources are not registered until the node restarts"
            );
        }
        if let Some(old) = old {
            old.shutdown().await;
        }
        self.note_success();
        tracing::info!(target: "cantus::plugin", plugin = %self.name, "plugin restarted");
        Ok(())
    }

    async fn restart_with_backoff(&self) -> Result<(), PluginHostError> {
        let mut last_error = PluginHostError::Unavailable("plugin restart failed".into());
        for attempt in 0..RESTART_ATTEMPTS {
            let delay = Duration::from_millis(500 * 2_u64.pow(attempt));
            tokio::time::sleep(delay).await;
            match self.restart_once().await {
                Ok(()) => return Ok(()),
                Err(error) => last_error = error,
            }
        }
        let mut health = self.health.lock();
        health.quarantined = true;
        health.state = "quarantined";
        health.last_error = Some(last_error.to_string());
        drop(health);
        Err(last_error)
    }

    async fn call(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, PluginHostError> {
        if self.health.lock().quarantined {
            return Err(PluginHostError::Unavailable("plugin is quarantined".into()));
        }
        let Some(connection) = self.connection() else {
            return Err(PluginHostError::Unavailable(
                "plugin has no connection".into(),
            ));
        };
        match connection.request(method, params.clone(), timeout).await {
            Ok(value) => {
                self.note_success();
                Ok(value)
            }
            Err(error @ PluginHostError::Unavailable(_)) => {
                self.note_failure(&error);
                self.restart_once().await?;
                let Some(connection) = self.connection() else {
                    return Err(PluginHostError::Unavailable(
                        "plugin has no connection".into(),
                    ));
                };
                let result = connection.request(method, params, timeout).await;
                match result {
                    Ok(value) => {
                        self.note_success();
                        Ok(value)
                    }
                    Err(error) => {
                        self.note_failure(&error);
                        Err(error)
                    }
                }
            }
            Err(error) => {
                self.note_failure(&error);
                Err(error)
            }
        }
    }

    /// Sends an updated `handshake` config payload to a running IPC plugin.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if the RPC call or response deserialization fails.
    pub async fn reconfigure(&self, config: &Value) -> Result<HandshakeResponse, PluginHostError> {
        *self.config.lock() = Some(config.clone());
        let resp = self
            .call(
                "handshake",
                json!({ "protocol": PLUGIN_PROTOCOL_VERSION, "config": config }),
                DEFAULT_CALL_TIMEOUT,
            )
            .await?;
        Ok(serde_json::from_value(resp)?)
    }

    /// Calls a plugin method directly. Useful for diagnostics and tests.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] when the plugin is unavailable or returns an error.
    pub async fn call_method(&self, method: &str, params: Value) -> Result<Value, PluginHostError> {
        self.call(method, params, DEFAULT_CALL_TIMEOUT).await
    }

    /// Calls a plugin method with an explicit timeout.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] when the plugin is unavailable, times out, or returns an error.
    pub async fn call_with_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, PluginHostError> {
        self.call(method, params, timeout).await
    }

    pub async fn on_event(&self, json_payload: String) {
        match self
            .call(
                "on_event",
                json!({ "payload": json_payload }),
                DEFAULT_CALL_TIMEOUT,
            )
            .await
        {
            Ok(_) => {}
            Err(PluginHostError::Plugin(ref error)) if error.contains("unknown method") => {}
            Err(error) => {
                tracing::warn!(target: "cantus::plugin", plugin = %self.name, error = %error, "plugin event dispatch failed");
            }
        }
    }

    /// Dispatches a serialized player or server event to the plugin.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if the RPC call fails.
    pub async fn dispatch_event(&self, message: &Message) -> Result<(), PluginHostError> {
        self.call(
            "on_event",
            json!({ "payload": message }),
            DEFAULT_CALL_TIMEOUT,
        )
        .await
        .map(|_| ())
    }

    /// Forwards an HTTP request to the plugin's `handle_http` handler.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if the RPC call or response deserialization fails.
    pub async fn handle_http(&self, req: HttpRequest) -> Result<HttpResponse, PluginHostError> {
        let resp = self
            .call(
                "handle_http",
                serde_json::to_value(req)?,
                DEFAULT_CALL_TIMEOUT,
            )
            .await?;
        Ok(serde_json::from_value(resp)?)
    }

    /// Forwards an HTTP request to the plugin's streaming `handle_http_stream` handler.
    ///
    /// The plugin first returns an [`HttpStreamHead`](cantus_plugin_api::proto::HttpStreamHead)
    /// through the RPC response, then sends body chunks through `http_stream_chunk`
    /// notifications followed by `http_stream_end` or `http_stream_error`.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if the RPC call or response head fails.
    pub async fn handle_http_stream(
        &self,
        mut req: HttpRequest,
    ) -> Result<PluginHttpStream, PluginHostError> {
        if self.health.lock().quarantined {
            return Err(PluginHostError::Unavailable("plugin is quarantined".into()));
        }
        let mut retried = false;
        loop {
            let Some(connection) = self.connection() else {
                return Err(PluginHostError::Unavailable(
                    "plugin has no connection".into(),
                ));
            };
            let seq = connection
                .shared
                .next_stream
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            let stream_id = format!("stream-{seq}");
            req.stream_id.clone_from(&stream_id);
            let (tx, rx) = mpsc::unbounded_channel();
            connection
                .shared
                .streams
                .lock()
                .insert(stream_id.clone(), tx);
            let cancel = HttpStreamCancel {
                shared: Arc::clone(&connection.shared),
                writer: connection.writer.clone(),
                stream_id,
            };
            let params = serde_json::to_value(&req)?;
            let result = connection
                .request("handle_http_stream", params, DEFAULT_CALL_TIMEOUT)
                .await;
            match result {
                Ok(value) => {
                    let head = match serde_json::from_value::<HttpStreamHead>(value) {
                        Ok(head) => head,
                        Err(error) => {
                            drop(cancel);
                            self.note_failure(&PluginHostError::Plugin(error.to_string()));
                            return Err(error.into());
                        }
                    };
                    self.note_success();
                    return Ok(PluginHttpStream {
                        status: head.status,
                        headers: head.headers,
                        chunks: rx,
                        cancel,
                    });
                }
                Err(error @ PluginHostError::Unavailable(_)) => {
                    drop(cancel);
                    self.note_failure(&error);
                    if retried {
                        return Err(error);
                    }
                    retried = true;
                    self.restart_once().await?;
                }
                Err(error) => {
                    drop(cancel);
                    self.note_failure(&error);
                    return Err(error);
                }
            }
        }
    }

    #[must_use]
    pub fn status(&self) -> PluginRuntimeStatus {
        let health = self.health.lock();
        let connection = self.connection();
        let protocol = connection.as_ref().map_or_else(
            || self.handshake.protocol.unwrap_or(PLUGIN_PROTOCOL_VERSION),
            |conn| conn.protocol,
        );
        let name = if self.handshake.name.is_empty() {
            self.name.clone()
        } else {
            self.handshake.name.clone()
        };
        let state = if health.quarantined {
            "quarantined"
        } else if connection.as_ref().is_some_and(|conn| conn.is_closed()) {
            "unavailable"
        } else {
            health.state
        };
        PluginRuntimeStatus {
            name,
            version: self.handshake.version.clone(),
            protocol,
            pid: connection.as_ref().map_or(0, |conn| conn.pid),
            state: state.to_string(),
            log_path: raw_log_path(&self.name).to_string_lossy().into_owned(),
            restarts: self.restarts.load(Ordering::Relaxed),
            rpc_errors: self.rpc_errors.load(Ordering::Relaxed),
            last_error: health.last_error.clone(),
            route_planner: self.supports_route_planner(),
            routes: route_summary(&self.handshake.routes),
        }
    }

    #[must_use]
    pub fn tail(&self) -> Vec<String> {
        self.tail.lock().iter().cloned().collect()
    }
}

async fn connect(
    name: &str,
    spec: &SpawnSpec,
    config: Option<Value>,
    tail: Arc<Mutex<VecDeque<String>>>,
    broker: Option<Arc<Broker>>,
    host: Arc<HostBridge>,
) -> Result<(Arc<Connection>, HandshakeResponse), PluginHostError> {
    let (child, mut stdin, stdout, stderr, pid) = spawn_process(spec)?;
    spawn_stderr_reader(name, pid, stderr, Arc::clone(&tail));
    let log = Arc::new(Mutex::new(PluginLogSink::new(name, pid, tail)));
    let mut stdout = BufReader::new(stdout);
    let mut handshake = perform_handshake(&mut stdin, &mut stdout, &log, config.as_ref()).await?;
    normalize_routes(name, &mut handshake.routes);
    if handshake.protocol != Some(PLUGIN_PROTOCOL_VERSION) {
        return Err(PluginHostError::Plugin(format!(
            "plugin declares protocol {:?}, expected {PLUGIN_PROTOCOL_VERSION}",
            handshake.protocol
        )));
    }
    if !handshake.capabilities.extra.is_empty() {
        let keys: Vec<&str> = handshake
            .capabilities
            .extra
            .keys()
            .map(String::as_str)
            .collect();
        tracing::warn!(
            target: "cantus::plugin",
            plugin = %name,
            keys = ?keys,
            "plugin declares unknown capabilities, ignoring them"
        );
    }
    let protocol = PLUGIN_PROTOCOL_VERSION;
    let permits = handshake.limits.max_inflight.max(1);
    let response_limit = usize::try_from(handshake.limits.max_response_bytes)
        .unwrap_or(usize::MAX)
        .clamp(max_line_bytes(), 64 * 1024 * 1024);

    let (writer, writer_rx) = mpsc::unbounded_channel::<String>();
    let shared = Arc::new(ConnectionShared {
        pending: Mutex::new(PendingState::default()),
        cancelled: Mutex::new(VecDeque::new()),
        closed: AtomicBool::new(false),
        close_reason: Mutex::new(None),
        plugin_name: name.to_string(),
        roles: handshake.roles.clone(),
        broker,
        host,
        writer: writer.clone(),
        outbound: Arc::new(Semaphore::new(MAX_PENDING_SERVICE_CALLS)),
        streams: Mutex::new(HashMap::new()),
        next_stream: AtomicU64::new(0),
        max_stream_chunk_bytes: (response_limit / 4).clamp(1, MAX_HTTP_STREAM_CHUNK_BYTES),
    });
    spawn_stdout_reader(
        stdout,
        Arc::clone(&shared),
        Arc::clone(&log),
        response_limit,
    );
    tokio::spawn(write_loop(
        stdin,
        writer_rx,
        Arc::clone(&shared),
        Arc::clone(&log),
    ));
    let connection = Arc::new(Connection {
        shared,
        writer,
        permits: Arc::new(Semaphore::new(usize::try_from(permits).unwrap_or(1))),
        protocol,
        pid,
        child: tokio::sync::Mutex::new(child),
        next_id: AtomicU64::new(0),
    });
    tracing::info!(
        target: "cantus::plugin",
        plugin = %name,
        pid,
        protocol,
        max_inflight = permits,
        "plugin connected"
    );
    Ok((connection, handshake))
}

async fn write_loop(
    mut stdin: ChildStdin,
    mut rx: mpsc::UnboundedReceiver<String>,
    shared: Arc<ConnectionShared>,
    log: Arc<Mutex<PluginLogSink>>,
) {
    while let Some(line) = rx.recv().await {
        if let Err(error) = stdin.write_all(line.as_bytes()).await {
            log.lock()
                .stdout_line(&format!("failed to write to plugin: {error}"));
            break;
        }
        if let Err(error) = stdin.flush().await {
            log.lock()
                .stdout_line(&format!("failed to flush plugin: {error}"));
            break;
        }
    }
    shared.close("plugin stdin closed");
}

async fn watchdog(handle: Arc<IpcPluginHandle>) {
    loop {
        tokio::time::sleep(WATCHDOG_INTERVAL).await;
        if handle.health.lock().quarantined {
            break;
        }
        let Some(connection) = handle.connection() else {
            if handle.restart_with_backoff().await.is_err() {
                break;
            }
            continue;
        };
        let healthy = match connection.request("ping", json!({}), PING_TIMEOUT).await {
            Ok(_) => true,
            _ => connection.is_alive().await,
        };
        if healthy {
            handle.health.lock().missed_pings = 0;
            handle.note_success();
            continue;
        }
        let missed = {
            let mut health = handle.health.lock();
            health.missed_pings = health.missed_pings.saturating_add(1);
            health.missed_pings
        };
        if missed < 2 {
            tracing::warn!(
                target: "cantus::plugin",
                plugin = %handle.name,
                "plugin health check failed; it will be restarted if the next check also fails"
            );
            continue;
        }
        let exit = connection.exit_status().await;
        tracing::warn!(
            target: "cantus::plugin",
            plugin = %handle.name,
            exit = ?exit,
            "plugin health check failed twice; restarting"
        );
        if handle.restart_with_backoff().await.is_err() {
            tracing::error!(
                target: "cantus::plugin",
                plugin = %handle.name,
                "plugin exceeded restart attempts and is quarantined"
            );
            break;
        }
    }
}

pub(crate) struct BoundHttp {
    base: reqwest::Client,
    clients: Mutex<HashMap<IpAddr, reqwest::Client>>,
}

impl BoundHttp {
    pub(crate) fn new() -> Self {
        Self {
            base: reqwest::Client::new(),
            clients: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn client_for(&self, address: Option<IpAddr>) -> reqwest::Client {
        let Some(address) = address else {
            return self.base.clone();
        };
        if let Some(client) = self.clients.lock().get(&address) {
            return client.clone();
        }
        let client = reqwest::Client::builder()
            .local_address(address)
            .build()
            .unwrap_or_else(|error| {
                tracing::warn!(target: "cantus::plugin", %address, %error, "failed to bind HTTP client to route planner address");
                self.base.clone()
            });
        self.clients.lock().insert(address, client.clone());
        client
    }
}

pub struct IpcSourceManager {
    name: String,
    handle: Arc<IpcPluginHandle>,
    http: BoundHttp,
    route_planner: Arc<OnceLock<Arc<RoutePlanner>>>,
    strict_route_planner: Arc<AtomicBool>,
    mirror_registry: Arc<OnceLock<Arc<SourceManagerRegistry>>>,
    stream_policy: StreamPolicy,
}

impl IpcSourceManager {
    #[must_use]
    pub fn new(
        name: String,
        handle: Arc<IpcPluginHandle>,
        route_planner: Arc<OnceLock<Arc<RoutePlanner>>>,
        strict_route_planner: Arc<AtomicBool>,
        mirror_registry: Arc<OnceLock<Arc<SourceManagerRegistry>>>,
    ) -> Self {
        let stream_policy = StreamPolicy::from_config(handle.config.lock().as_ref());
        Self {
            name,
            handle,
            http: BoundHttp::new(),
            route_planner,
            strict_route_planner,
            mirror_registry,
            stream_policy,
        }
    }

    fn planner(&self) -> Option<Arc<RoutePlanner>> {
        self.route_planner.get().cloned()
    }

    fn next_address(&self) -> Result<Option<IpAddr>, SourceError> {
        let Some(planner) = self.planner() else {
            return Ok(None);
        };
        if !self.handle.supports_route_planner() {
            self.handle.warn_if_unbound();
            if self.strict_route_planner.load(Ordering::Relaxed) {
                return Err(SourceError::Internal(format!(
                    "plugin {} does not advertise the routeplanner capability",
                    self.name
                )));
            }
            return Ok(None);
        }
        Ok(planner.next_address())
    }

    fn max_attempts(&self) -> usize {
        let limit = self.planner().map_or(-1, |planner| planner.retry_limit());
        match limit {
            -1 => 5,
            0 => 33,
            value => usize::try_from(value).unwrap_or(1).saturating_add(1),
        }
    }

    fn mark_failing(&self, address: Option<IpAddr>) {
        if let (Some(address), Some(planner)) = (address, self.planner()) {
            planner.mark_failing(address);
            tracing::warn!(
                target: "cantus::plugin",
                plugin = %self.name,
                %address,
                "marking route planner address as failing after stream error"
            );
        }
    }
}

fn is_ban_error(message: &str) -> bool {
    message.contains("403")
        || message.contains("429")
        || message.contains("Forbidden")
        || message.contains("Too Many Requests")
}

fn with_address(params: &mut Value, address: Option<IpAddr>) {
    if let Some(address) = address {
        params["routePlannerAddress"] = json!(address.to_string());
    }
}

fn verify_local_address(plugin: &str, response: &Value, injected: Option<IpAddr>) {
    let Some(expected) = injected else {
        return;
    };
    let Some(reported) = response.get("local_address").and_then(Value::as_str) else {
        return;
    };
    if reported.parse::<IpAddr>() != Ok(expected) {
        tracing::warn!(
            target: "cantus::plugin",
            plugin = %plugin,
            expected = %expected,
            reported = %reported,
            "plugin reported a different local_address than the route planner assigned"
        );
    }
}

#[async_trait]
impl SourceManager for IpcSourceManager {
    fn source_name(&self) -> &str {
        &self.name
    }

    fn provider_key(&self) -> Option<&str> {
        Some(&self.handle.name)
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        let attempts = self.max_attempts();
        for attempt in 0..attempts {
            let address = self.next_address()?;
            let mut params = json!({ "identifier": identifier });
            with_address(&mut params, address);
            let resp = match self
                .handle
                .call("load_item", params, DEFAULT_CALL_TIMEOUT)
                .await
            {
                Ok(value) => value,
                Err(error) => {
                    let message = error.to_string();
                    if is_ban_error(&message) {
                        self.mark_failing(address);
                        if attempt + 1 < attempts {
                            continue;
                        }
                    }
                    return Err(SourceError::Internal(message));
                }
            };
            verify_local_address(&self.name, &resp, address);
            let mut result: Option<LoadResult> =
                serde_json::from_value(resp).map_err(|e| SourceError::Internal(e.to_string()))?;
            if let Some(res) = result.as_mut() {
                ensure_load_result_encoded(res)?;
            }
            return Ok(result);
        }
        Err(SourceError::Internal("retry attempts exhausted".into()))
    }

    async fn open_stream(
        &self,
        track: &DecodedTrackData,
    ) -> Result<OpenedAudioStream, SourceError> {
        let attempts = self.max_attempts();
        for attempt in 0..attempts {
            let address = self.next_address()?;
            let mut params = json!({
                "identifier": track.identifier,
                "uri": track.uri,
                "title": track.title,
                "author": track.author,
                "isrc": track.isrc,
                "length": track.length,
                "sourceName": track.source_name
            });
            with_address(&mut params, address);
            let resp = match self
                .handle
                .call("open_stream", params, DEFAULT_CALL_TIMEOUT)
                .await
            {
                Ok(value) => value,
                Err(error) => {
                    let message = error.to_string();
                    if is_ban_error(&message) {
                        self.mark_failing(address);
                        if attempt + 1 < attempts {
                            continue;
                        }
                    }
                    return Err(SourceError::Internal(message));
                }
            };
            verify_local_address(&self.name, &resp, address);
            let client = self.http.client_for(address);
            match resolve_open_stream(
                &client,
                &self.mirror_registry,
                track,
                &resp,
                &self.handle.name,
                &self.stream_policy,
            )
            .await
            {
                Ok(stream) => return Ok(stream),
                Err(error) => {
                    let message = error.to_string();
                    if is_ban_error(&message) {
                        self.mark_failing(address);
                        if attempt + 1 < attempts {
                            continue;
                        }
                    }
                    return Err(error);
                }
            }
        }
        Err(SourceError::Internal("retry attempts exhausted".into()))
    }

    async fn load_lyrics(
        &self,
        track: &DecodedTrackData,
    ) -> Result<Option<cantus_protocol::Lyrics>, SourceError> {
        let attempts = self.max_attempts();
        for attempt in 0..attempts {
            let address = self.next_address()?;
            let mut params = json!({
                "identifier": track.identifier,
                "uri": track.uri,
                "title": track.title,
                "author": track.author,
                "isrc": track.isrc,
                "length": track.length,
                "sourceName": track.source_name
            });
            with_address(&mut params, address);
            let resp = match self
                .handle
                .call("load_lyrics", params, DEFAULT_CALL_TIMEOUT)
                .await
            {
                Ok(val) => val,
                Err(PluginHostError::Plugin(error)) if error.contains("unknown method") => {
                    return Ok(None);
                }
                Err(e) => {
                    let message = e.to_string();
                    if is_ban_error(&message) {
                        self.mark_failing(address);
                        if attempt + 1 < attempts {
                            continue;
                        }
                    }
                    return Err(SourceError::Internal(message));
                }
            };
            return serde_json::from_value(resp).map_err(|e| SourceError::Internal(e.to_string()));
        }
        Err(SourceError::Internal("retry attempts exhausted".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cantus_protocol::Track;
    use cantus_protocol::TrackInfo;

    fn sample_track(encoded: &str) -> Track {
        Track {
            encoded: encoded.to_string(),
            info: TrackInfo {
                identifier: "WSDBj5M1bL4".into(),
                is_seekable: true,
                author: "Asmik Ace".into(),
                length: 198_000,
                is_stream: false,
                position: 0,
                title: "Test Track".into(),
                uri: Some("https://www.youtube.com/watch?v=WSDBj5M1bL4".into()),
                artwork_url: None,
                isrc: None,
                source_name: "youtube".into(),
            },
            plugin_info: serde_json::Map::default(),
            user_data: serde_json::Map::default(),
        }
    }

    #[test]
    fn ensure_load_result_encoded_fills_empty_encoded_tracks() {
        let mut res = LoadResult::Search(vec![sample_track("")]);
        ensure_load_result_encoded(&mut res).unwrap();

        let LoadResult::Search(tracks) = res else {
            panic!("expected search");
        };
        assert_ne!(tracks[0].encoded, "");
        let decoded = DecodedTrackData::decode_base64(&tracks[0].encoded).unwrap();
        assert_eq!(decoded.identifier, "WSDBj5M1bL4");
        assert_eq!(decoded.source_name, "youtube");
        assert_eq!(decoded.length, 198_000);
    }

    #[tokio::test]
    async fn reads_lines_and_caps_oversized_ones() {
        let data = b"INFO hello\n\nWARN world\r\n";
        let mut reader = BufReader::new(&data[..]);
        let mut buf = Vec::new();

        let (read, truncated) = read_line_capped(&mut reader, &mut buf, 64).await.unwrap();
        assert_eq!(read, 11);
        assert!(!truncated);
        assert_eq!(buf, b"INFO hello");

        let (read, truncated) = read_line_capped(&mut reader, &mut buf, 64).await.unwrap();
        assert_eq!(read, 1);
        assert!(!truncated);
        assert_eq!(buf, [] as [u8; 0]);

        let (read, truncated) = read_line_capped(&mut reader, &mut buf, 64).await.unwrap();
        assert_eq!(read, 12);
        assert!(!truncated);
        assert_eq!(buf, b"WARN world\r");

        let (read, truncated) = read_line_capped(&mut reader, &mut buf, 64).await.unwrap();
        assert_eq!(read, 0);
        assert!(!truncated);
    }

    #[test]
    fn stream_policy_defaults_to_allow_http_urls_only() {
        let policy = StreamPolicy::default();
        assert_eq!(policy.denied_host("https://example.com/a"), None);
        assert_eq!(
            policy.denied_host("file:///etc/passwd").as_deref(),
            Some("an invalid or non-HTTP URL")
        );
    }

    #[test]
    fn stream_policy_honours_allow_and_deny_lists() {
        let policy = StreamPolicy::from_config(Some(&json!({
            "host": {
                "allowStreamHosts": ["*.example.com", "CDN.test"],
                "denyStreamHosts": ["evil.example.com"]
            }
        })));
        assert_eq!(policy.denied_host("https://cdn.test/a"), None);
        assert_eq!(policy.denied_host("https://a.example.com/a"), None);
        assert_eq!(
            policy.denied_host("https://example.com/a").as_deref(),
            Some("example.com")
        );
        assert_eq!(
            policy.denied_host("https://evil.example.com/a").as_deref(),
            Some("evil.example.com")
        );
    }

    #[tokio::test]
    async fn oversized_line_keeps_only_the_limit() {
        let data = vec![b'x'; 100_000];
        let mut reader = BufReader::new(&data[..]);
        let mut buf = Vec::new();
        let (read, truncated) = read_line_capped(&mut reader, &mut buf, 1024).await.unwrap();
        assert_eq!(read, 100_000);
        assert!(truncated);
        assert_eq!(buf.len(), 1024);
    }

    #[test]
    fn truncated_stdout_summary_is_bounded() {
        let data = vec![b'x'; 1024];
        let message = truncated_stdout_message(1024, 100_000, &data);
        assert!(message.contains("exceeded 1024 bytes"));
        assert!(message.contains("100000 bytes total"));
        assert!(message.len() < 512);
    }
}
