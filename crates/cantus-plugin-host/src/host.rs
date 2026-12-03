use crate::dsp_loader::CdylibDspFactory;
use crate::ipc_client::{IpcPluginHandle, IpcSourceManager, PluginHostError};
use crate::wasm_client::{WasmPluginHandle, WasmSourceManager};
use cantus_audio::DspPluginFactory;
use cantus_plugin_api::proto::{HttpRequest, HttpResponse};
use cantus_plugin_api::{PluginManifest, PluginRuntime};
use cantus_protocol::{Message, PluginInfo};
use cantus_sources::SourceManagerRegistry;
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use tracing::{error, info};

#[derive(Default)]
pub struct PluginHost {
    ipc_plugins: HashMap<String, Arc<IpcPluginHandle>>,
    wasm_plugins: HashMap<String, Arc<WasmPluginHandle>>,
    mirror_registry: Arc<OnceLock<Arc<SourceManagerRegistry>>>,
    pub dsp_factories: HashMap<String, Arc<dyn DspPluginFactory>>,
    pub plugin_infos: Vec<PluginInfo>,
}

impl PluginHost {
    pub fn set_mirror_registry(&self, registry: Arc<SourceManagerRegistry>) {
        let _ = self.mirror_registry.set(registry);
    }
}

fn script_interpreter(path: &Path) -> Option<&'static str> {
    match path.extension().and_then(|e| e.to_str()) {
        Some("js" | "mjs" | "cjs") => Some("node"),
        Some("ts") => Some("bun"),
        Some("py") => Some("python3"),
        Some("lua") => Some("lua"),
        Some("sh") => Some("sh"),
        _ => None,
    }
}

async fn spawn_ipc_plugin(
    host: &mut PluginHost,
    source_registry: &mut SourceManagerRegistry,
    manifest: &PluginManifest,
    command: &[String],
    workdir: &Path,
    plugin_config: Option<&serde_json::Value>,
) {
    match IpcPluginHandle::spawn(
        &manifest.name,
        command,
        workdir,
        &manifest.env,
        plugin_config,
    )
    .await
    {
        Ok(handle) => {
            for src in &handle.handshake.source_names {
                source_registry.register(Arc::new(IpcSourceManager::new(
                    src.clone(),
                    Arc::clone(&handle),
                    Arc::clone(&host.mirror_registry),
                )));
            }
            host.plugin_infos.push(PluginInfo {
                name: manifest.name.clone(),
                version: manifest.version.clone(),
            });
            host.ipc_plugins.insert(manifest.name.clone(), handle);
        }
        Err(e) => {
            error!(plugin = %manifest.name, error = %e, "failed to start IPC plugin");
        }
    }
}

impl PluginHost {
    /// Loads all plugins from `dir` without custom plugin configuration.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if reading the plugin directory or parsing manifests fails.
    pub async fn load_directory(
        dir: &Path,
        source_registry: &mut SourceManagerRegistry,
    ) -> Result<Self, PluginHostError> {
        let empty = HashMap::new();
        Self::load_directory_with_config(dir, source_registry, &empty).await
    }

    /// Loads all plugins from `dir` using `plugin_configs` keyed by plugin name.
    ///
    /// # Errors
    /// Returns [`PluginHostError`] if reading the plugin directory or parsing manifests fails.
    pub async fn load_directory_with_config(
        dir: &Path,
        source_registry: &mut SourceManagerRegistry,
        plugin_configs: &HashMap<String, serde_json::Value>,
    ) -> Result<Self, PluginHostError> {
        let mut host = Self::default();
        if !dir.exists() {
            return Ok(host);
        }

        let mut entries = tokio::fs::read_dir(dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let manifest_path = path.join("plugin.toml");
            if !manifest_path.exists() {
                continue;
            }

            let raw = tokio::fs::read_to_string(&manifest_path).await?;
            let manifest: PluginManifest = toml::from_str(&raw)?;
            info!(plugin = %manifest.name, version = %manifest.version, "loading Cantus plugin");

            match &manifest.runtime {
                PluginRuntime::IpcProcess {
                    command,
                    working_dir,
                } => {
                    let workdir = working_dir
                        .as_ref()
                        .map_or_else(|| path.clone(), |w| path.join(w));
                    spawn_ipc_plugin(
                        &mut host,
                        source_registry,
                        &manifest,
                        command,
                        &workdir,
                        plugin_configs.get(&manifest.name),
                    )
                    .await;
                }
                PluginRuntime::DspCdylib { library } => {
                    let lib_path = path.join(library);
                    match CdylibDspFactory::load(&lib_path) {
                        Ok(factory) => {
                            let dsp_name = factory.name().to_string();
                            host.dsp_factories.insert(dsp_name, Arc::new(factory));
                            host.plugin_infos.push(PluginInfo {
                                name: manifest.name.clone(),
                                version: manifest.version.clone(),
                            });
                        }
                        Err(e) => {
                            error!(plugin = %manifest.name, error = %e, "failed to load DSP cdylib");
                        }
                    }
                }
                PluginRuntime::Wasm { module } => {
                    let wasm_path = path.join(module);
                    match WasmPluginHandle::load(
                        &manifest.name,
                        &wasm_path,
                        plugin_configs.get(&manifest.name),
                    )
                    .await
                    {
                        Ok(handle) => {
                            for src in &handle.handshake.source_names {
                                source_registry.register(Arc::new(WasmSourceManager::new(
                                    src.clone(),
                                    Arc::clone(&handle),
                                    Arc::clone(&host.mirror_registry),
                                )));
                            }
                            host.plugin_infos.push(PluginInfo {
                                name: manifest.name.clone(),
                                version: manifest.version.clone(),
                            });
                            host.wasm_plugins.insert(manifest.name.clone(), handle);
                        }
                        Err(e) => {
                            error!(plugin = %manifest.name, path = %wasm_path.display(), error = %e, "failed to load Wasm plugin");
                        }
                    }
                }
                PluginRuntime::Script { entry } => {
                    let script_path = path.join(entry);
                    if !script_path.exists() {
                        error!(plugin = %manifest.name, path = %script_path.display(), "Script entry not found");
                        continue;
                    }
                    let Some(interp) = script_interpreter(&script_path) else {
                        error!(plugin = %manifest.name, path = %script_path.display(), "unsupported script extension");
                        continue;
                    };
                    let cmd = vec![interp.to_string(), entry.clone()];
                    spawn_ipc_plugin(
                        &mut host,
                        source_registry,
                        &manifest,
                        &cmd,
                        &path,
                        plugin_configs.get(&manifest.name),
                    )
                    .await;
                }
            }
        }

        Ok(host)
    }

    pub async fn dispatch_event(&self, message: &Message) {
        if self.ipc_plugins.is_empty() && self.wasm_plugins.is_empty() {
            return;
        }
        let Ok(json) = serde_json::to_string(message) else {
            return;
        };
        for plugin in self.ipc_plugins.values() {
            plugin.on_event(json.clone()).await;
        }
        for plugin in self.wasm_plugins.values() {
            plugin.on_event(json.clone()).await;
        }
    }

    pub async fn handle_http(
        &self,
        plugin_name: &str,
        req: HttpRequest,
    ) -> Option<Result<HttpResponse, PluginHostError>> {
        if let Some(plugin) = self.ipc_plugins.get(plugin_name) {
            return Some(plugin.handle_http(req).await);
        }
        if let Some(plugin) = self.wasm_plugins.get(plugin_name) {
            return Some(plugin.handle_http(req).await);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn script_interpreter_mapping() {
        assert_eq!(script_interpreter(Path::new("plugin.js")), Some("node"));
        assert_eq!(script_interpreter(Path::new("plugin.ts")), Some("bun"));
        assert_eq!(script_interpreter(Path::new("plugin.py")), Some("python3"));
        assert_eq!(script_interpreter(Path::new("plugin.lua")), Some("lua"));
        assert_eq!(script_interpreter(Path::new("plugin.txt")), None);
    }
}
