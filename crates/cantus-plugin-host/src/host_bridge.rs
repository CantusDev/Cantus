use async_trait::async_trait;
use cantus_protocol::{DecodedTrackData, LoadResult, SearchType};
use cantus_sources::SourceManagerRegistry;
use parking_lot::RwLock;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use tracing::warn;

const DEFAULT_HOST_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const MAX_HOST_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(Debug, Clone)]
pub struct HostCallError {
    pub code: &'static str,
    pub message: String,
}

impl HostCallError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// Node-side host functions beyond source lookups. Implemented by the binary so
/// this crate stays independent of `AppState`.
#[async_trait]
pub trait CoreHostApi: Send + Sync {
    async fn call(&self, function: &str, params: Value) -> Result<Value, HostCallError>;
}

#[derive(Debug, Clone)]
struct HostFunctionPolicy {
    allow: Vec<String>,
    deny: Vec<String>,
}

impl Default for HostFunctionPolicy {
    fn default() -> Self {
        Self {
            allow: vec!["*".to_string()],
            deny: Vec::new(),
        }
    }
}

impl HostFunctionPolicy {
    fn from_config(config: Option<&Value>) -> Self {
        let host = config.and_then(|value| value.get("host"));
        let read = |key: &str| {
            host.and_then(|value| value.get(key)).map(|value| {
                value.as_array().map_or_default(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::trim)
                        .filter(|item| !item.is_empty())
                        .map(str::to_string)
                        .collect::<Vec<_>>()
                })
            })
        };
        Self {
            allow: read("allowHostFunctions").unwrap_or_else(|| vec!["*".to_string()]),
            deny: read("denyHostFunctions").unwrap_or_default(),
        }
    }

    fn allows(&self, function: &str) -> bool {
        if self
            .deny
            .iter()
            .any(|pattern| matches_function(pattern, function))
        {
            return false;
        }
        self.allow
            .iter()
            .any(|pattern| matches_function(pattern, function))
    }
}

fn matches_function(pattern: &str, function: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    pattern.strip_suffix('*').map_or_else(
        || pattern == function,
        |prefix| function.starts_with(prefix),
    )
}

#[derive(Default)]
pub struct HostBridge {
    sources: OnceLock<Arc<SourceManagerRegistry>>,
    core: OnceLock<Arc<dyn CoreHostApi>>,
    policies: RwLock<HashMap<String, HostFunctionPolicy>>,
}

impl HostBridge {
    pub fn set_sources(&self, sources: Arc<SourceManagerRegistry>) {
        let _ = self.sources.set(sources);
    }

    pub fn set_core_api(&self, core: Arc<dyn CoreHostApi>) {
        let _ = self.core.set(core);
    }

    pub fn configure_plugin(&self, plugin: &str, config: Option<&Value>) {
        self.policies
            .write()
            .insert(plugin.to_string(), HostFunctionPolicy::from_config(config));
    }

    fn allowed(&self, caller: &str, function: &str) -> bool {
        let policies = self.policies.read();
        policies
            .get(caller)
            .is_none_or(|policy| policy.allows(function))
    }

    /// Dispatches a host function call from a plugin. `caller` names the calling plugin so source
    /// lookups skip that plugin's own providers and cannot recurse.
    ///
    /// # Errors
    /// Returns [`HostCallError`] when the function is forbidden, unknown, the host is not
    /// initialized, or the arguments or upstream source call fail.
    pub async fn call(
        &self,
        caller: &str,
        function: &str,
        params: Value,
    ) -> Result<Value, HostCallError> {
        if !self.allowed(caller, function) {
            return Err(HostCallError::new(
                "forbidden",
                format!("host function `{function}` is not allowed for plugin `{caller}`"),
            ));
        }
        match function {
            "sources.load_item"
            | "sources.load_search"
            | "sources.load_lyrics"
            | "sources.open_stream" => self.call_sources(caller, function, params).await,
            other if other.starts_with("sessions.") || other.starts_with("players.") => {
                let Some(core) = self.core.get() else {
                    return Err(HostCallError::new(
                        "unsupported",
                        "core host functions are not initialized",
                    ));
                };
                core.call(other, params).await
            }
            other => Err(HostCallError::new(
                "unknown_method",
                format!("unknown host function `{other}`"),
            )),
        }
    }

    async fn call_sources(
        &self,
        caller: &str,
        function: &str,
        params: Value,
    ) -> Result<Value, HostCallError> {
        let Some(sources) = self.sources.get() else {
            return Err(HostCallError::new(
                "unsupported",
                "host source functions are not initialized",
            ));
        };
        let exclude = (!caller.is_empty()).then_some(caller);
        match function {
            "sources.load_item" => load_item(sources, &params, exclude).await,
            "sources.load_search" => load_search(sources, &params, exclude).await,
            "sources.load_lyrics" => load_lyrics(sources, &params, exclude).await,
            "sources.open_stream" => open_stream(sources, &params, exclude).await,
            other => Err(HostCallError::new(
                "unknown_method",
                format!("unknown host function `{other}`"),
            )),
        }
    }
}

pub(crate) fn parse_timeout(params: &Value) -> std::time::Duration {
    params
        .get("timeoutMs")
        .and_then(Value::as_u64)
        .map_or(DEFAULT_HOST_CALL_TIMEOUT, |millis| {
            std::time::Duration::from_millis(millis)
                .clamp(std::time::Duration::from_millis(1), MAX_HOST_CALL_TIMEOUT)
        })
}

fn required_str<'a>(params: &'a Value, key: &str) -> Result<&'a str, HostCallError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| HostCallError::new("invalid_request", format!("`{key}` is required")))
}

fn encoded_track(params: &Value) -> Result<DecodedTrackData, HostCallError> {
    let encoded = params
        .get("track")
        .or_else(|| params.get("encoded"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| HostCallError::new("invalid_request", "`track` is required"))?;
    DecodedTrackData::decode_base64(encoded)
        .map_err(|error| HostCallError::new("invalid_request", error.to_string()))
}

fn to_json<T: serde::Serialize>(value: &T) -> Result<Value, HostCallError> {
    serde_json::to_value(value)
        .map_err(|error| HostCallError::new("internal", format!("serialize result: {error}")))
}

async fn load_item(
    sources: &SourceManagerRegistry,
    params: &Value,
    exclude: Option<&str>,
) -> Result<Value, HostCallError> {
    let identifier = required_str(params, "identifier")?;
    let result = sources.load_item_excluding(identifier, exclude).await;
    if let LoadResult::Error(exception) = &result {
        warn!(
            target: "cantus::plugin",
            error = ?exception.message,
            "host sources.load_item returned an error result"
        );
    }
    to_json(&result)
}

async fn load_search(
    sources: &SourceManagerRegistry,
    params: &Value,
    exclude: Option<&str>,
) -> Result<Value, HostCallError> {
    let query = required_str(params, "query")?;
    let types: Vec<SearchType> =
        params
            .get("types")
            .and_then(Value::as_array)
            .map_or_else(Vec::new, |items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .filter_map(SearchType::from_name)
                    .collect()
            });
    sources
        .load_search_excluding(query, &types, exclude)
        .await
        .map(|result| json!(result))
        .map_err(|error| HostCallError::new("source_error", error.to_string()))
}

async fn load_lyrics(
    sources: &SourceManagerRegistry,
    params: &Value,
    exclude: Option<&str>,
) -> Result<Value, HostCallError> {
    let track = encoded_track(params)?;
    let skip_track_source = params
        .get("skipTrackSource")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    sources
        .load_lyrics_excluding(&track, skip_track_source, exclude)
        .await
        .map(|lyrics| json!(lyrics))
        .map_err(|error| HostCallError::new("source_error", error.to_string()))
}

async fn open_stream(
    sources: &SourceManagerRegistry,
    params: &Value,
    exclude: Option<&str>,
) -> Result<Value, HostCallError> {
    let track = encoded_track(params)?;
    let stream = sources
        .open_stream_excluding(&track, exclude)
        .await
        .map_err(|error| HostCallError::new("source_error", error.to_string()))?;
    let Some(url) = stream.url else {
        return Err(HostCallError::new(
            "unsupported",
            "opened stream is not URL-backed",
        ));
    };
    let headers: serde_json::Map<String, Value> = stream
        .headers
        .into_iter()
        .map(|(name, value)| (name, Value::String(value)))
        .collect();
    Ok(json!({
        "url": url,
        "headers": headers,
        "hintExt": stream.hint_ext,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use cantus_protocol::LoadResult;
    use cantus_sources::{OpenedAudioStream, SourceError, SourceManager};

    struct FakeSource;

    #[async_trait]
    impl SourceManager for FakeSource {
        fn source_name(&self) -> &'static str {
            "fake"
        }

        async fn load_item(&self, identifier: &str) -> Result<Option<LoadResult>, SourceError> {
            if identifier == "empty" {
                Ok(None)
            } else {
                Err(SourceError::Internal("boom".into()))
            }
        }

        async fn open_stream(
            &self,
            _track: &DecodedTrackData,
        ) -> Result<OpenedAudioStream, SourceError> {
            Err(SourceError::Internal("unused".into()))
        }
    }

    #[tokio::test]
    async fn source_functions_are_exposed_and_unknown_function_errors() {
        let mut registry = SourceManagerRegistry::new();
        registry.register(Arc::new(FakeSource));
        let bridge = HostBridge::default();
        bridge.set_sources(Arc::new(registry));

        let result = bridge
            .call(
                "test-plugin",
                "sources.load_item",
                json!({ "identifier": "empty" }),
            )
            .await
            .unwrap();
        assert_eq!(result["loadType"], "empty");

        let error = bridge
            .call("test-plugin", "sources.nope", json!({}))
            .await
            .unwrap_err();
        assert_eq!(error.code, "unknown_method");
    }

    struct FakeCore;

    #[async_trait]
    impl CoreHostApi for FakeCore {
        async fn call(&self, function: &str, params: Value) -> Result<Value, HostCallError> {
            Ok(json!({ "function": function, "params": params }))
        }
    }

    #[tokio::test]
    async fn core_functions_dispatch_and_policies_gate_plugins() {
        let bridge = HostBridge::default();
        bridge.set_core_api(Arc::new(FakeCore));

        let result = bridge
            .call("test-plugin", "players.get", json!({ "guildId": "1" }))
            .await
            .unwrap();
        assert_eq!(result["function"], "players.get");
        assert_eq!(result["params"]["guildId"], "1");

        bridge.configure_plugin(
            "restricted",
            Some(&json!({
                "host": {
                    "allowHostFunctions": ["players.*"],
                    "denyHostFunctions": ["players.destroy"],
                }
            })),
        );
        let allowed = bridge
            .call("restricted", "players.get", json!({}))
            .await
            .unwrap();
        assert_eq!(allowed["function"], "players.get");

        let denied = bridge
            .call("restricted", "players.destroy", json!({}))
            .await
            .unwrap_err();
        assert_eq!(denied.code, "forbidden");

        let source_denied = bridge
            .call("restricted", "sources.load_item", json!({}))
            .await
            .unwrap_err();
        assert_eq!(source_denied.code, "forbidden");

        bridge.configure_plugin(
            "locked",
            Some(&json!({ "host": { "allowHostFunctions": [] } })),
        );
        let locked = bridge
            .call("locked", "players.get", json!({}))
            .await
            .unwrap_err();
        assert_eq!(locked.code, "forbidden");
    }
}
