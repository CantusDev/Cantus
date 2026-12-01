pub mod dsp_abi;
pub mod manifest;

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
    pub struct HandshakeResponse {
        pub name: String,
        pub version: String,
        pub source_names: Vec<String>,
    }
}

pub use dsp_abi::{CANTUS_DSP_ABI_VERSION, CANTUS_DSP_SYMBOL, CantusDspEntryFn, CantusDspVTable};
pub use manifest::{PluginManifest, PluginRuntime};
