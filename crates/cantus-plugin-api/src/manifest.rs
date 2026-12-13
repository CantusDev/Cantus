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
    #[serde(default = "default_manifest_version")]
    pub manifest_version: u32,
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

const fn default_manifest_version() -> u32 {
    1
}

/// Manifest schema version accepted by this build.
pub const MANIFEST_VERSION: u32 = 1;

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(kind: &str) -> PluginManifest {
        serde_json::from_value(serde_json::json!({
            "name": "p",
            "version": "1",
            "runtime": { "kind": kind, "command": ["run"] },
        }))
        .unwrap()
    }

    #[test]
    fn ipc_process_parses() {
        assert!(matches!(
            parse("ipc_process").runtime,
            PluginRuntime::IpcProcess { .. }
        ));
    }

    #[test]
    fn legacy_stdio_alias_is_rejected() {
        assert!(
            serde_json::from_value::<PluginManifest>(serde_json::json!({
                "name": "p",
                "version": "1",
                "runtime": { "kind": "ipc_stdio", "command": ["run"] },
            }))
            .is_err()
        );
    }

    #[test]
    fn manifest_version_defaults_to_one() {
        assert_eq!(parse("ipc_process").manifest_version, 1);
    }
}
