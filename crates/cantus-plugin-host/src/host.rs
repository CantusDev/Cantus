use crate::dsp_loader::CdylibDspFactory;
use crate::ipc_client::{IpcPluginHandle, IpcSourceManager, PluginHostError};
use cantus_audio::DspPluginFactory;
use cantus_plugin_api::proto::{HttpRequest, HttpResponse};
use cantus_plugin_api::{PluginManifest, PluginRuntime};
use cantus_protocol::{Message, PluginInfo};
use cantus_sources::SourceManagerRegistry;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use tracing::{error, info};

#[derive(Default)]
pub struct PluginHost {
    ipc_plugins: HashMap<String, Arc<IpcPluginHandle>>,
    pub dsp_factories: HashMap<String, Arc<dyn DspPluginFactory>>,
    pub plugin_infos: Vec<PluginInfo>,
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
                        .as_ref().map_or_else(|| path.clone(), |w| path.join(w));
                    match IpcPluginHandle::spawn(
                        &manifest.name,
                        command,
                        &workdir,
                        &manifest.env,
                        plugin_configs.get(&manifest.name),
                    )
                    .await
                    {
                        Ok(handle) => {
                            for src in &handle.handshake.source_names {
                                source_registry.register(Arc::new(IpcSourceManager::new(
                                    src.clone(),
                                    Arc::clone(&handle),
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
                    if wasm_path.exists() {
                        info!(plugin = %manifest.name, path = %wasm_path.display(), "registered Wasm plugin");
                        host.plugin_infos.push(PluginInfo {
                            name: manifest.name.clone(),
                            version: manifest.version.clone(),
                        });
                    } else {
                        error!(plugin = %manifest.name, path = %wasm_path.display(), "Wasm module not found");
                    }
                }
                PluginRuntime::Script { entry } => {
                    let script_path = path.join(entry);
                    if script_path.exists() {
                        info!(plugin = %manifest.name, path = %script_path.display(), "registered Script plugin");
                        host.plugin_infos.push(PluginInfo {
                            name: manifest.name.clone(),
                            version: manifest.version.clone(),
                        });
                    } else {
                        error!(plugin = %manifest.name, path = %script_path.display(), "Script entry not found");
                    }
                }
            }
        }

        Ok(host)
    }

    pub async fn dispatch_event(&self, message: &Message) {
        if self.ipc_plugins.is_empty() {
            return;
        }
        let Ok(json) = serde_json::to_string(message) else {
            return;
        };
        for plugin in self.ipc_plugins.values() {
            plugin.on_event(json.clone()).await;
        }
    }

    pub async fn handle_http(
        &self,
        plugin_name: &str,
        req: HttpRequest,
    ) -> Option<Result<HttpResponse, PluginHostError>> {
        let plugin = self.ipc_plugins.get(plugin_name)?;
        Some(plugin.handle_http(req).await)
    }
}
