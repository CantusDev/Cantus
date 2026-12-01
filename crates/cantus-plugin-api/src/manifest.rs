use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginManifest {
    pub name: String,
    pub version: String,
    #[serde(default)]
    pub author: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    pub runtime: PluginRuntime,
    #[serde(default)]
    pub env: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PluginRuntime {
    /// Out-of-process IPC plugin over stdin/stdout (zero TCP ports).
    IpcProcess {
        command: Vec<String>,
        #[serde(default)]
        working_dir: Option<String>,
    },
    /// In-process C ABI dynamic library (`.so`/`.dll`/`.dylib`) for zero-latency DSP filters.
    DspCdylib { library: String },
    /// Sandboxed WebAssembly module (`.wasm`).
    Wasm { module: String },
    /// Embedded script plugin (`.rhai` / `.lua` / `.js`).
    Script { entry: String },
}
