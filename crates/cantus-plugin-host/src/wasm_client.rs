use crate::host_bridge::{HostBridge, parse_timeout};
use crate::ipc_client::StreamPolicy;
use crate::ipc_client::{BoundHttp, PluginHostError, PluginRuntimeStatus};
use crate::plugin_log::{PluginLevel, PluginLogSink, raw_log_path};
use crate::plugin_routes::{normalize_routes, route_summary};
use crate::stream_resolver::{ensure_load_result_encoded, resolve_open_stream};
use async_trait::async_trait;
use cantus_plugin_api::PLUGIN_PROTOCOL_VERSION;
use cantus_plugin_api::proto::{HandshakeResponse, HttpRequest, HttpResponse};
use cantus_protocol::{DecodedTrackData, LoadResult, Message};
use cantus_sources::{
    OpenedAudioStream, RoutePlanner, SourceError, SourceManager, SourceManagerRegistry,
};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::net::IpAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::sync::Mutex as TokioMutex;
use wasmi::{Caller, Engine, Instance, Linker, Module, Store};

struct WasmState {
    http: reqwest::Client,
    log: Arc<Mutex<PluginLogSink>>,
    host: Arc<HostBridge>,
    plugin_name: String,
}

/// Handle to a sandboxed WebAssembly plugin using the same JSON-RPC methods as IPC plugins.
///
/// Guest ABI:
/// - exports: `memory`, `alloc(len: i32) -> i32`, `call(ptr: i32, len: i32) -> i64`
/// - import: `env::http_request(ptr: i32, len: i32) -> i64`
///   where `i64` packs `((ptr as u64) << 32) | (len as u32 as u64)`.
pub struct WasmPluginHandle {
    pub name: String,
    pub handshake: HandshakeResponse,
    runtime: TokioMutex<(Store<WasmState>, Instance)>,
    tail: Arc<Mutex<std::collections::VecDeque<String>>>,
}

const fn pack_ptr_len(ptr: i32, len: i32) -> i64 {
    ((ptr.cast_unsigned() as u64) << 32 | (len.cast_unsigned() as u64)).cast_signed()
}

const fn unpack_ptr_len(packed: i64) -> (usize, usize) {
    let raw = packed.cast_unsigned();
    let ptr = (raw >> 32) as u32 as usize;
    let len = (raw & 0xFFFF_FFFF) as u32 as usize;
    (ptr, len)
}

fn write_guest_json(caller: &mut Caller<'_, WasmState>, value: &Value) -> i64 {
    let Ok(resp_bytes) = serde_json::to_vec(value) else {
        return 0;
    };
    let Some(mem) = caller
        .get_export("memory")
        .and_then(wasmi::Extern::into_memory)
    else {
        return 0;
    };
    let Some(alloc) = caller
        .get_export("alloc")
        .and_then(wasmi::Extern::into_func)
        .and_then(|f| f.typed::<i32, i32>(&*caller).ok())
    else {
        return 0;
    };
    let Ok(resp_len) = i32::try_from(resp_bytes.len()) else {
        return 0;
    };
    let Ok(resp_ptr) = alloc.call(&mut *caller, resp_len) else {
        return 0;
    };
    let Ok(resp_ptr_usize) = usize::try_from(resp_ptr) else {
        return 0;
    };
    if mem
        .write(&mut *caller, resp_ptr_usize, &resp_bytes)
        .is_err()
    {
        return 0;
    }
    pack_ptr_len(resp_ptr, resp_len)
}

fn perform_host_call(host: &HostBridge, plugin_name: &str, req: &Value) -> Value {
    let function = req.get("function").and_then(Value::as_str).unwrap_or("");
    if function.is_empty() {
        return json!({
            "error": { "code": "invalid_request", "message": "host function name is required" }
        });
    }
    let params = req.get("params").cloned().unwrap_or(Value::Null);
    let timeout = parse_timeout(req);
    let result = tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(async {
            tokio::time::timeout(timeout, host.call(plugin_name, function, params)).await
        })
    });
    match result {
        Ok(Ok(value)) => json!({ "result": value }),
        Ok(Err(error)) => json!({
            "error": { "code": error.code, "message": error.message }
        }),
        Err(_) => json!({
            "error": { "code": "internal", "message": format!("host function `{function}` timed out") }
        }),
    }
}

fn write_guest_bytes(
    store: &mut Store<WasmState>,
    instance: Instance,
    bytes: &[u8],
) -> Result<(i32, i32), PluginHostError> {
    let alloc = instance
        .get_typed_func::<i32, i32>(&*store, "alloc")
        .map_err(|e| PluginHostError::Plugin(format!("wasm missing alloc: {e}")))?;
    let len = i32::try_from(bytes.len())
        .map_err(|_| PluginHostError::Plugin("wasm payload too large".into()))?;
    let ptr = alloc
        .call(&mut *store, len)
        .map_err(|e| PluginHostError::Plugin(format!("wasm alloc failed: {e}")))?;
    let ptr_usize = usize::try_from(ptr)
        .map_err(|_| PluginHostError::Plugin("wasm alloc returned negative pointer".into()))?;
    let memory = instance
        .get_memory(&*store, "memory")
        .ok_or_else(|| PluginHostError::Plugin("wasm missing memory".into()))?;
    memory
        .write(&mut *store, ptr_usize, bytes)
        .map_err(|e| PluginHostError::Plugin(format!("wasm memory write failed: {e}")))?;
    Ok((ptr, len))
}

fn perform_host_http(http: &reqwest::Client, req_json: &Value) -> Value {
    let url = match req_json.get("url").and_then(|v| v.as_str()) {
        Some(u) => u.to_string(),
        None => return json!({ "error": "missing url" }),
    };
    let method_str = req_json
        .get("method")
        .and_then(|v| v.as_str())
        .unwrap_or("GET");
    let method = match reqwest::Method::from_bytes(method_str.as_bytes()) {
        Ok(m) => m,
        Err(e) => return json!({ "error": format!("invalid method: {e}") }),
    };

    let mut builder = http.request(method, &url);
    if let Some(headers) = req_json.get("headers").and_then(|v| v.as_object()) {
        for (k, v) in headers {
            if let Some(val) = v.as_str() {
                builder = builder.header(k.as_str(), val);
            }
        }
    }
    if let Some(body) = req_json.get("body").and_then(|v| v.as_str()) {
        builder = builder.body(body.to_string());
    }

    let res = tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(async {
            let resp = builder.send().await?;
            let status = resp.status().as_u16();
            let body = resp.text().await?;
            Ok::<_, reqwest::Error>((status, body))
        })
    });

    match res {
        Ok((status, body)) => json!({ "status": status, "body": body }),
        Err(e) => json!({ "error": e.to_string() }),
    }
}

fn register_log_import(linker: &mut Linker<WasmState>) -> Result<(), PluginHostError> {
    linker
        .func_wrap(
            "env",
            "log",
            |caller: Caller<'_, WasmState>, level: i32, ptr: i32, len: i32| {
                let Some(mem) = caller
                    .get_export("memory")
                    .and_then(wasmi::Extern::into_memory)
                else {
                    return;
                };
                let (Ok(ptr_usize), Ok(buf_len)) = (usize::try_from(ptr), usize::try_from(len))
                else {
                    return;
                };
                let mut buf = vec![0u8; buf_len];
                if mem.read(&caller, ptr_usize, &mut buf).is_err() {
                    return;
                }
                let message = String::from_utf8_lossy(&buf);
                let level = match level {
                    0 => PluginLevel::Trace,
                    1 => PluginLevel::Debug,
                    2 => PluginLevel::Info,
                    3 => PluginLevel::Warn,
                    _ => PluginLevel::Error,
                };
                caller.data().log.lock().structured(level, &message);
            },
        )
        .map_err(|e| PluginHostError::Plugin(format!("wasm linker error: {e}")))?;
    Ok(())
}

fn build_linker(engine: &Engine) -> Result<Linker<WasmState>, PluginHostError> {
    let mut linker = Linker::<WasmState>::new(engine);
    register_http_import(&mut linker)?;
    register_host_call_import(&mut linker)?;
    register_log_import(&mut linker)?;
    Ok(linker)
}

fn register_http_import(linker: &mut Linker<WasmState>) -> Result<(), PluginHostError> {
    linker
        .func_wrap(
            "env",
            "http_request",
            |mut caller: Caller<'_, WasmState>, ptr: i32, len: i32| -> i64 {
                let Some(mem) = caller
                    .get_export("memory")
                    .and_then(wasmi::Extern::into_memory)
                else {
                    return 0;
                };
                let (Ok(ptr_usize), Ok(buf_len)) = (usize::try_from(ptr), usize::try_from(len))
                else {
                    return 0;
                };
                let mut buf = vec![0u8; buf_len];
                if mem.read(&caller, ptr_usize, &mut buf).is_err() {
                    return 0;
                }
                let resp_val = match serde_json::from_slice::<Value>(&buf) {
                    Ok(req_val) => perform_host_http(&caller.data().http, &req_val),
                    Err(e) => json!({ "error": format!("invalid json: {e}") }),
                };
                write_guest_json(&mut caller, &resp_val)
            },
        )
        .map_err(|e| PluginHostError::Plugin(format!("wasm linker error: {e}")))?;
    Ok(())
}

fn register_host_call_import(linker: &mut Linker<WasmState>) -> Result<(), PluginHostError> {
    linker
        .func_wrap(
            "env",
            "host_call",
            |mut caller: Caller<'_, WasmState>, ptr: i32, len: i32| -> i64 {
                let Some(mem) = caller
                    .get_export("memory")
                    .and_then(wasmi::Extern::into_memory)
                else {
                    return 0;
                };
                let (Ok(ptr_usize), Ok(buf_len)) = (usize::try_from(ptr), usize::try_from(len))
                else {
                    return 0;
                };
                let mut buf = vec![0u8; buf_len];
                if mem.read(&caller, ptr_usize, &mut buf).is_err() {
                    return 0;
                }
                let Ok(req_val) = serde_json::from_slice::<Value>(&buf) else {
                    return write_guest_json(
                        &mut caller,
                        &json!({
                            "error": { "code": "invalid_request", "message": "invalid host_call JSON" }
                        }),
                    );
                };
                let host = Arc::clone(&caller.data().host);
                let plugin_name = caller.data().plugin_name.clone();
                let resp_val = perform_host_call(&host, &plugin_name, &req_val);
                write_guest_json(&mut caller, &resp_val)
            },
        )
        .map_err(|e| PluginHostError::Plugin(format!("wasm linker error: {e}")))?;
    Ok(())
}

impl WasmPluginHandle {
    /// Loads a `.wasm` plugin module and performs the initial `handshake` RPC.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if reading, instantiating, or handshaking fails.
    pub async fn load(
        name: &str,
        wasm_path: &Path,
        plugin_config: Option<&Value>,
        host: Arc<HostBridge>,
    ) -> Result<Arc<Self>, PluginHostError> {
        let bytes = tokio::fs::read(wasm_path).await?;
        let http = reqwest::Client::new();
        let tail = Arc::new(Mutex::new(std::collections::VecDeque::new()));
        let log = Arc::new(Mutex::new(PluginLogSink::new(name, 0, Arc::clone(&tail))));
        let engine = Engine::default();
        let module = Module::new(&engine, &bytes[..])
            .map_err(|e| PluginHostError::Plugin(format!("wasm compile error: {e}")))?;

        let linker = build_linker(&engine)?;

        let mut store = Store::new(
            &engine,
            WasmState {
                http,
                log,
                host,
                plugin_name: name.to_string(),
            },
        );
        let instance = linker
            .instantiate_and_start(&mut store, &module)
            .map_err(|e| PluginHostError::Plugin(format!("wasm instantiate error: {e}")))?;

        let handshake_req = json!({
            "method": "handshake",
            "params": { "protocol": PLUGIN_PROTOCOL_VERSION, "config": plugin_config.cloned().unwrap_or(Value::Null) }
        });
        let resp = Self::rpc_call_inner(&mut store, instance, &handshake_req)?;
        let mut handshake: HandshakeResponse = serde_json::from_value(resp)?;
        normalize_routes(name, &mut handshake.routes);
        if handshake.protocol != Some(PLUGIN_PROTOCOL_VERSION) {
            return Err(PluginHostError::Plugin(format!(
                "wasm plugin declares protocol {:?}, expected {PLUGIN_PROTOCOL_VERSION}",
                handshake.protocol
            )));
        }

        Ok(Arc::new(Self {
            name: name.to_string(),
            handshake,
            runtime: TokioMutex::new((store, instance)),
            tail,
        }))
    }

    fn rpc_call_inner(
        store: &mut Store<WasmState>,
        instance: Instance,
        req: &Value,
    ) -> Result<Value, PluginHostError> {
        let req_bytes = serde_json::to_vec(req)?;
        let (ptr, len) = write_guest_bytes(store, instance, &req_bytes)?;
        let call_fn = instance
            .get_typed_func::<(i32, i32), i64>(&*store, "call")
            .map_err(|e| PluginHostError::Plugin(format!("wasm missing call: {e}")))?;
        let packed = call_fn
            .call(&mut *store, (ptr, len))
            .map_err(|e| PluginHostError::Plugin(format!("wasm call trapped: {e}")))?;
        if packed == 0 {
            return Err(PluginHostError::Plugin("wasm call returned null".into()));
        }
        let (resp_ptr, resp_len) = unpack_ptr_len(packed);
        let memory = instance
            .get_memory(&*store, "memory")
            .ok_or_else(|| PluginHostError::Plugin("wasm missing memory".into()))?;
        let mut resp_buf = vec![0u8; resp_len];
        memory
            .read(&*store, resp_ptr, &mut resp_buf)
            .map_err(|e| PluginHostError::Plugin(format!("wasm memory read failed: {e}")))?;
        let val: Value = serde_json::from_slice(&resp_buf)?;
        if let Some(err) = val.get("error").filter(|e| !e.is_null()) {
            let message = err
                .as_str()
                .map(str::to_string)
                .or_else(|| {
                    err.get("message")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .unwrap_or_else(|| err.to_string());
            return Err(PluginHostError::Plugin(message));
        }
        Ok(val.get("result").cloned().unwrap_or(Value::Null))
    }

    #[must_use]
    pub fn tail(&self) -> Vec<String> {
        self.tail.lock().iter().cloned().collect()
    }

    #[must_use]
    pub fn status(&self) -> PluginRuntimeStatus {
        let name = if self.handshake.name.is_empty() {
            self.name.clone()
        } else {
            self.handshake.name.clone()
        };
        PluginRuntimeStatus {
            name,
            version: self.handshake.version.clone(),
            protocol: self.handshake.protocol.unwrap_or(PLUGIN_PROTOCOL_VERSION),
            pid: 0,
            state: "running".to_string(),
            log_path: raw_log_path(&self.name).to_string_lossy().into_owned(),
            restarts: 0,
            rpc_errors: 0,
            last_error: None,
            route_planner: false,
            routes: route_summary(&self.handshake.routes),
        }
    }

    /// Invokes a JSON-RPC method on the Wasm plugin.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if serialization, Wasm execution, or the plugin response fails.
    pub async fn rpc_call(&self, req: &Value) -> Result<Value, PluginHostError> {
        let started = std::time::Instant::now();
        let method = req.get("method").and_then(Value::as_str).unwrap_or("rpc");
        let mut guard = self.runtime.lock().await;
        let (store, instance) = &mut *guard;
        let res = Self::rpc_call_inner(store, *instance, req);
        drop(guard);
        if method != "ping" {
            let elapsed_ms = started.elapsed().as_millis();
            match &res {
                Ok(_) => tracing::debug!(
                    target: "cantus::plugin",
                    plugin = %self.name,
                    method,
                    elapsed_ms,
                    "plugin rpc ok"
                ),
                Err(error) => tracing::debug!(
                    target: "cantus::plugin",
                    plugin = %self.name,
                    method,
                    elapsed_ms,
                    %error,
                    "plugin rpc failed"
                ),
            }
        }
        res
    }

    pub async fn on_event(&self, json_payload: String) {
        let req = json!({ "method": "on_event", "params": { "payload": json_payload } });
        let _ = self.rpc_call(&req).await;
    }

    /// Dispatches a protocol event to the Wasm plugin.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if the RPC call fails.
    pub async fn dispatch_event(&self, message: &Message) -> Result<(), PluginHostError> {
        let req = json!({ "method": "on_event", "params": { "payload": message } });
        let _ = self.rpc_call(&req).await?;
        Ok(())
    }

    /// Forwards an HTTP request to the Wasm plugin's `handle_http` handler.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if the RPC call or response deserialization fails.
    pub async fn handle_http(&self, req: HttpRequest) -> Result<HttpResponse, PluginHostError> {
        let rpc_req = json!({ "method": "handle_http", "params": req });
        let resp = self.rpc_call(&rpc_req).await?;
        Ok(serde_json::from_value(resp)?)
    }
}

pub struct WasmSourceManager {
    name: String,
    handle: Arc<WasmPluginHandle>,
    http: BoundHttp,
    route_planner: Arc<OnceLock<Arc<RoutePlanner>>>,
    strict_route_planner: Arc<AtomicBool>,
    mirror_registry: Arc<OnceLock<Arc<SourceManagerRegistry>>>,
    warned_unbound: AtomicBool,
}

impl WasmSourceManager {
    #[must_use]
    pub fn new(
        name: String,
        handle: Arc<WasmPluginHandle>,
        route_planner: Arc<OnceLock<Arc<RoutePlanner>>>,
        strict_route_planner: Arc<AtomicBool>,
        mirror_registry: Arc<OnceLock<Arc<SourceManagerRegistry>>>,
    ) -> Self {
        Self {
            name,
            handle,
            http: BoundHttp::new(),
            route_planner,
            strict_route_planner,
            mirror_registry,
            warned_unbound: AtomicBool::new(false),
        }
    }

    fn next_address(&self) -> Result<Option<IpAddr>, SourceError> {
        let Some(_planner) = self.route_planner.get() else {
            return Ok(None);
        };
        if !self.warned_unbound.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                target: "cantus::plugin",
                plugin = %self.name,
                "Route planner is enabled, but Wasm plugins cannot bind their own sockets; requests stay on the default IP"
            );
        }
        if self.strict_route_planner.load(Ordering::Relaxed) {
            return Err(SourceError::Internal(format!(
                "Wasm plugin {} cannot honor the route planner",
                self.name
            )));
        }
        Ok(None)
    }
}

fn with_address(params: &mut Value, address: Option<IpAddr>) {
    if let Some(address) = address {
        params["routePlannerAddress"] = json!(address.to_string());
    }
}

#[async_trait]
impl SourceManager for WasmSourceManager {
    fn source_name(&self) -> &str {
        &self.name
    }

    fn provider_key(&self) -> Option<&str> {
        Some(&self.handle.name)
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        let address = self.next_address()?;
        let mut params = json!({ "identifier": identifier });
        with_address(&mut params, address);
        let req = json!({ "method": "load_item", "params": params });
        let resp = self
            .handle
            .rpc_call(&req)
            .await
            .map_err(|e| SourceError::Internal(e.to_string()))?;
        let mut result: Option<LoadResult> =
            serde_json::from_value(resp).map_err(|e| SourceError::Internal(e.to_string()))?;
        if let Some(res) = result.as_mut() {
            ensure_load_result_encoded(res)?;
        }
        Ok(result)
    }

    async fn open_stream(
        &self,
        track: &DecodedTrackData,
    ) -> Result<OpenedAudioStream, SourceError> {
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
        let req = json!({ "method": "open_stream", "params": params });
        let resp = self
            .handle
            .rpc_call(&req)
            .await
            .map_err(|e| SourceError::Internal(e.to_string()))?;
        let client = self.http.client_for(address);
        resolve_open_stream(
            &client,
            &self.mirror_registry,
            track,
            &resp,
            &self.handle.name,
            &StreamPolicy::default(),
        )
        .await
    }

    async fn load_lyrics(
        &self,
        track: &DecodedTrackData,
    ) -> Result<Option<cantus_protocol::Lyrics>, SourceError> {
        let mut params = json!({
            "identifier": track.identifier,
            "uri": track.uri,
            "title": track.title,
            "author": track.author,
            "isrc": track.isrc,
            "length": track.length,
            "sourceName": track.source_name
        });
        with_address(&mut params, self.next_address()?);
        let req = json!({ "method": "load_lyrics", "params": params });
        let resp = match self.handle.rpc_call(&req).await {
            Ok(val) => val,
            Err(e) if e.to_string().contains("unknown method") => return Ok(None),
            Err(e) => return Err(SourceError::Internal(e.to_string())),
        };
        serde_json::from_value(resp).map_err(|e| SourceError::Internal(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pack_unpack_roundtrip() {
        let packed = pack_ptr_len(1024, 42);
        assert_eq!(unpack_ptr_len(packed), (1024, 42));
    }
}
