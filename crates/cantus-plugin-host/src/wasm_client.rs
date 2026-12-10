use crate::ipc_client::PluginHostError;
use crate::stream_resolver::{ensure_load_result_encoded, resolve_open_stream};
use async_trait::async_trait;
use cantus_plugin_api::proto::{HandshakeResponse, HttpRequest, HttpResponse};
use cantus_protocol::{DecodedTrackData, LoadResult, Message};
use cantus_sources::{OpenedAudioStream, SourceError, SourceManager, SourceManagerRegistry};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::{Arc, OnceLock};
use tokio::sync::Mutex;
use wasmi::{Caller, Engine, Instance, Linker, Module, Store};

struct WasmState {
    http: reqwest::Client,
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
    runtime: Mutex<(Store<WasmState>, Instance)>,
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

impl WasmPluginHandle {
    /// Loads a `.wasm` plugin module and performs the initial `handshake` RPC.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if reading, instantiating, or handshaking fails.
    pub async fn load(
        name: &str,
        wasm_path: &Path,
        plugin_config: Option<&Value>,
    ) -> Result<Arc<Self>, PluginHostError> {
        let bytes = tokio::fs::read(wasm_path).await?;
        let http = reqwest::Client::new();
        let engine = Engine::default();
        let module = Module::new(&engine, &bytes[..])
            .map_err(|e| PluginHostError::Plugin(format!("wasm compile error: {e}")))?;

        let mut linker = Linker::<WasmState>::new(&engine);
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
                    let Ok(buf_len) = usize::try_from(len) else {
                        return 0;
                    };
                    let Ok(ptr_usize) = usize::try_from(ptr) else {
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
                    let Ok(resp_bytes) = serde_json::to_vec(&resp_val) else {
                        return 0;
                    };
                    let Some(alloc) = caller
                        .get_export("alloc")
                        .and_then(wasmi::Extern::into_func)
                        .and_then(|f| f.typed::<i32, i32>(&caller).ok())
                    else {
                        return 0;
                    };
                    let Ok(resp_len) = i32::try_from(resp_bytes.len()) else {
                        return 0;
                    };
                    let Ok(resp_ptr) = alloc.call(&mut caller, resp_len) else {
                        return 0;
                    };
                    let Ok(resp_ptr_usize) = usize::try_from(resp_ptr) else {
                        return 0;
                    };
                    if mem.write(&mut caller, resp_ptr_usize, &resp_bytes).is_err() {
                        return 0;
                    }
                    pack_ptr_len(resp_ptr, resp_len)
                },
            )
            .map_err(|e| PluginHostError::Plugin(format!("wasm linker error: {e}")))?;

        let mut store = Store::new(&engine, WasmState { http });
        let instance = linker
            .instantiate_and_start(&mut store, &module)
            .map_err(|e| PluginHostError::Plugin(format!("wasm instantiate error: {e}")))?;

        let handshake_req = json!({
            "method": "handshake",
            "params": { "config": plugin_config.cloned().unwrap_or(Value::Null) }
        });
        let resp = Self::rpc_call_inner(&mut store, instance, &handshake_req)?;
        let handshake: HandshakeResponse = serde_json::from_value(resp)?;

        Ok(Arc::new(Self {
            name: name.to_string(),
            handshake,
            runtime: Mutex::new((store, instance)),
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
        if let Some(err) = val.get("error").and_then(|e| e.as_str()) {
            return Err(PluginHostError::Plugin(err.to_string()));
        }
        Ok(val.get("result").cloned().unwrap_or(Value::Null))
    }

    /// Invokes a JSON-RPC method on the Wasm plugin.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if serialization, Wasm execution, or the plugin response fails.
    pub async fn rpc_call(&self, req: &Value) -> Result<Value, PluginHostError> {
        let mut guard = self.runtime.lock().await;
        let (store, instance) = &mut *guard;
        let res = Self::rpc_call_inner(store, *instance, req);
        drop(guard);
        res
    }

    pub async fn on_event(&self, json_payload: String) {
        let req = json!({ "method": "on_event", "params": json_payload });
        let _ = self.rpc_call(&req).await;
    }

    /// Dispatches a protocol event to the Wasm plugin.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if the RPC call fails.
    pub async fn dispatch_event(&self, message: &Message) -> Result<(), PluginHostError> {
        let req = json!({ "method": "on_event", "params": message });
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
    http: reqwest::Client,
    mirror_registry: Arc<OnceLock<Arc<SourceManagerRegistry>>>,
}

impl WasmSourceManager {
    #[must_use]
    pub fn new(
        name: String,
        handle: Arc<WasmPluginHandle>,
        mirror_registry: Arc<OnceLock<Arc<SourceManagerRegistry>>>,
    ) -> Self {
        Self {
            name,
            handle,
            http: reqwest::Client::new(),
            mirror_registry,
        }
    }
}

#[async_trait]
impl SourceManager for WasmSourceManager {
    fn source_name(&self) -> &str {
        &self.name
    }

    async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
        let req = json!({ "method": "load_item", "params": { "identifier": identifier } });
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
        let req = json!({
            "method": "open_stream",
            "params": {
                "identifier": track.identifier,
                "uri": track.uri,
                "title": track.title,
                "author": track.author,
                "isrc": track.isrc,
                "length": track.length,
                "sourceName": track.source_name
            }
        });
        let resp = self
            .handle
            .rpc_call(&req)
            .await
            .map_err(|e| SourceError::Internal(e.to_string()))?;
        resolve_open_stream(&self.http, &self.mirror_registry, track, &resp).await
    }

    async fn load_lyrics(
        &self,
        track: &DecodedTrackData,
    ) -> Result<Option<cantus_protocol::Lyrics>, SourceError> {
        let req = json!({
            "method": "load_lyrics",
            "params": {
                "identifier": track.identifier,
                "uri": track.uri,
                "title": track.title,
                "author": track.author,
                "isrc": track.isrc,
                "length": track.length,
                "sourceName": track.source_name
            }
        });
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
