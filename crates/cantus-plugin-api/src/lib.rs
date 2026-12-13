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
    }

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct HttpResponse {
        pub status: u32,
        pub headers: HashMap<String, String>,
        pub body: Vec<u8>,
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
    }
}

pub use dsp_abi::{CANTUS_DSP_ABI_VERSION, CANTUS_DSP_SYMBOL, CantusDspEntryFn, CantusDspVTable};
pub use manifest::{PluginManifest, PluginRuntime};
pub use proto::{Capabilities, HandshakeResponse, Limits};
