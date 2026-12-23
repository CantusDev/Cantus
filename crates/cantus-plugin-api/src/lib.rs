pub mod dsp_abi;
pub mod manifest;

/// The only plugin protocol version Cantus speaks.
pub const PLUGIN_PROTOCOL_VERSION: u32 = 1;

pub mod proto {
    use serde::{Deserialize, Serialize};
    use std::collections::HashMap;

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct HttpRequest {
        pub method: String,
        pub path: String,
        pub query: String,
        pub headers: HashMap<String, String>,
        pub body: Vec<u8>,
        /// Path parameters captured by a declared root route, for example
        /// `/v4/tracks/{id}` fills `id`.
        #[serde(default)]
        pub params: HashMap<String, String>,
        /// Host-assigned stream id for `handle_http_stream` requests. Chunks and the
        /// end marker sent by the plugin must carry this id.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        pub stream_id: String,
    }

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct HttpResponse {
        pub status: u32,
        pub headers: HashMap<String, String>,
        pub body: Vec<u8>,
    }

    /// Response head returned by `handle_http_stream` before body chunks are sent.
    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct HttpStreamHead {
        pub status: u32,
        #[serde(default)]
        pub headers: HashMap<String, String>,
    }

    #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub struct HttpRoute {
        /// Path pattern using `{name}` for one segment and a trailing `{*name}`
        /// for the remaining path. For example `/v4/loadstream` or
        /// `/v4/tracks/{id}`.
        pub path: String,
        /// Allowed HTTP methods. Empty means every method.
        #[serde(default)]
        pub methods: Vec<String>,
        /// Handle the route through `handle_http_stream` instead of buffering the
        /// response through `handle_http`.
        #[serde(default)]
        pub streaming: bool,
    }

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct Capabilities {
        #[serde(default)]
        pub routeplanner: bool,
        #[serde(default)]
        pub http_proxy: bool,
        #[serde(default)]
        pub mirrors: bool,
        #[serde(flatten)]
        pub extra: std::collections::HashMap<String, serde_json::Value>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Limits {
        #[serde(default = "default_max_inflight")]
        pub max_inflight: u32,
        #[serde(default = "default_max_response_bytes")]
        pub max_response_bytes: u64,
    }

    const fn default_max_inflight() -> u32 {
        1
    }

    const fn default_max_response_bytes() -> u64 {
        8 * 1024 * 1024
    }

    impl Default for Limits {
        fn default() -> Self {
            Self {
                max_inflight: default_max_inflight(),
                max_response_bytes: default_max_response_bytes(),
            }
        }
    }

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct HandshakeResponse {
        pub name: String,
        pub version: String,
        pub source_names: Vec<String>,
        #[serde(default)]
        pub roles: Vec<String>,
        #[serde(default)]
        pub protocol: Option<u32>,
        #[serde(default)]
        pub capabilities: Capabilities,
        #[serde(default)]
        pub limits: Limits,
        /// Root HTTP routes handled through the plugin's `handle_http` method.
        #[serde(default)]
        pub routes: Vec<HttpRoute>,
    }
}

pub use dsp_abi::{CANTUS_DSP_ABI_VERSION, CANTUS_DSP_SYMBOL, CantusDspEntryFn, CantusDspVTable};
pub use manifest::{PluginManifest, PluginRuntime};
pub use proto::{Capabilities, HandshakeResponse, HttpRoute, HttpStreamHead, Limits};

#[cfg(test)]
mod tests {
    use super::proto::*;

    #[test]
    fn handshake_without_routes_keeps_legacy_defaults() {
        let handshake: HandshakeResponse = serde_json::from_value(serde_json::json!({
            "name": "legacy",
            "version": "1.0.0",
            "source_names": ["legacy"],
        }))
        .unwrap();
        assert_eq!(handshake.routes, Vec::new());
        let request: HttpRequest = serde_json::from_value(serde_json::json!({
            "method": "GET",
            "path": "/v4/plugins/legacy/health",
            "query": "",
            "headers": {},
            "body": [],
        }))
        .unwrap();
        assert!(request.params.is_empty());
        assert!(request.stream_id.is_empty());
    }

    #[test]
    fn route_declaration_parses_defaults() {
        let route: HttpRoute =
            serde_json::from_value(serde_json::json!({ "path": "/v4/loadstream" })).unwrap();
        assert_eq!(route.path, "/v4/loadstream");
        assert_eq!(route.methods, Vec::<String>::new());
        assert!(!route.streaming);

        let streaming: HttpRoute = serde_json::from_value(serde_json::json!({
            "path": "/v4/loadstream",
            "methods": ["GET"],
            "streaming": true,
        }))
        .unwrap();
        assert!(streaming.streaming);
    }
}
