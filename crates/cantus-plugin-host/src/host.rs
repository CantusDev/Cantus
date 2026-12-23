use crate::dsp_loader::CdylibDspFactory;
use crate::host_bridge::HostBridge;
use crate::ipc_client::{
    Broker, IpcPluginHandle, IpcSourceManager, PluginHostError, PluginHttpStream,
    PluginRuntimeStatus, ServicePolicy,
};
use crate::plugin_routes::{allows_method, match_path};
use crate::wasm_client::{WasmPluginHandle, WasmSourceManager};
use cantus_audio::DspPluginFactory;
use cantus_plugin_api::manifest::MANIFEST_VERSION;
use cantus_plugin_api::proto::{HttpRequest, HttpResponse, HttpRoute};
use cantus_plugin_api::{PluginManifest, PluginRuntime};
use cantus_protocol::{Message, PluginInfo};
use cantus_sources::{RoutePlanner, SourceManagerRegistry};
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use tracing::{error, info};

#[derive(Default)]
pub struct PluginHost {
    ipc_plugins: HashMap<String, Arc<IpcPluginHandle>>,
    wasm_plugins: HashMap<String, Arc<WasmPluginHandle>>,
    mirror_registry: Arc<OnceLock<Arc<SourceManagerRegistry>>>,
    route_planner: Arc<OnceLock<Arc<RoutePlanner>>>,
    strict_route_planner: Arc<AtomicBool>,
    pub dsp_factories: HashMap<String, Arc<dyn DspPluginFactory>>,
    pub plugin_infos: Vec<PluginInfo>,
    pub broker: Arc<Broker>,
    pub host_bridge: Arc<HostBridge>,
}

#[derive(Debug, Clone)]
pub enum PluginRouteResolution {
    Match {
        plugin: String,
        params: HashMap<String, String>,
        streaming: bool,
    },
    MethodNotAllowed {
        allow: Vec<String>,
    },
    NotFound,
}

impl PluginHost {
    pub fn set_mirror_registry(&self, registry: Arc<SourceManagerRegistry>) {
        self.host_bridge.set_sources(Arc::clone(&registry));
        let _ = self.mirror_registry.set(registry);
    }

    #[must_use]
    pub fn has_root_routes(&self) -> bool {
        self.ipc_plugins
            .values()
            .any(|plugin| !plugin.handshake.routes.is_empty())
            || self
                .wasm_plugins
                .values()
                .any(|plugin| !plugin.handshake.routes.is_empty())
    }

    #[must_use]
    pub fn resolve_http_route(&self, method: &str, path: &str) -> PluginRouteResolution {
        let mut entries: Vec<(&String, &Vec<HttpRoute>)> = self
            .ipc_plugins
            .iter()
            .map(|(name, plugin)| (name, &plugin.handshake.routes))
            .chain(
                self.wasm_plugins
                    .iter()
                    .map(|(name, plugin)| (name, &plugin.handshake.routes)),
            )
            .collect();
        entries.sort_by(|left, right| left.0.cmp(right.0));
        let mut path_matched = false;
        let mut allow = BTreeSet::new();
        for (plugin, routes) in entries {
            for route in routes {
                let Some(params) = match_path(&route.path, path) else {
                    continue;
                };
                if allows_method(route, method) {
                    return PluginRouteResolution::Match {
                        plugin: plugin.clone(),
                        params,
                        streaming: route.streaming,
                    };
                }
                path_matched = true;
                allow.extend(route.methods.iter().cloned());
            }
        }
        if path_matched {
            PluginRouteResolution::MethodNotAllowed {
                allow: allow.into_iter().collect(),
            }
        } else {
            PluginRouteResolution::NotFound
        }
    }

    pub fn set_route_planner(&self, planner: Arc<RoutePlanner>, strict: bool) {
        self.strict_route_planner.store(strict, Ordering::Relaxed);
        let _ = self.route_planner.set(planner);
    }

    #[must_use]
    pub fn status(&self) -> Vec<PluginRuntimeStatus> {
        let mut statuses: Vec<PluginRuntimeStatus> = self
            .ipc_plugins
            .values()
            .map(|plugin| plugin.status())
            .collect();
        statuses.extend(self.wasm_plugins.values().map(|plugin| plugin.status()));
        statuses.sort_by(|a, b| a.name.cmp(&b.name));
        statuses
    }

    #[must_use]
    pub fn stderr_tail(&self, name: &str) -> Option<Vec<String>> {
        self.ipc_plugins
            .get(name)
            .map(|plugin| plugin.tail())
            .or_else(|| {
                self.ipc_plugins
                    .values()
                    .find(|plugin| plugin.name == name)
                    .map(|plugin| plugin.tail())
            })
            .or_else(|| self.wasm_plugins.get(name).map(|plugin| plugin.tail()))
    }
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        path.extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("exe"))
    }
}

fn detect_compiled_runtime(path: &Path) -> Option<(String, PluginRuntime)> {
    let file_name = path.file_name()?.to_string_lossy().to_string();
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
    if script_interpreter(path).is_some()
        || matches!(
            ext,
            "toml" | "md" | "txt" | "json" | "yaml" | "yml" | "lock"
        )
    {
        return None;
    }
    if ext.eq_ignore_ascii_case("wasm") {
        let name = path.file_stem()?.to_string_lossy().to_string();
        return Some((name, PluginRuntime::Wasm { module: file_name }));
    }
    if ext.eq_ignore_ascii_case("so")
        || ext.eq_ignore_ascii_case("dll")
        || ext.eq_ignore_ascii_case("dylib")
    {
        let name = path.file_stem()?.to_string_lossy().to_string();
        return Some((name, PluginRuntime::DspCdylib { library: file_name }));
    }
    if is_executable_file(path) {
        let name = path.file_stem()?.to_string_lossy().to_string();
        return Some((
            name,
            PluginRuntime::IpcProcess {
                command: vec![format!("./{file_name}")],
                working_dir: None,
            },
        ));
    }
    None
}

fn manifest_from_runtime(name: String, runtime: PluginRuntime) -> PluginManifest {
    PluginManifest {
        name,
        version: "0.0.0".into(),
        author: String::new(),
        description: String::new(),
        manifest_version: MANIFEST_VERSION,
        env: HashMap::new(),
        runtime,
    }
}

async fn detect_dir_manifest(dir: &Path) -> Option<PluginManifest> {
    let dir_name = dir.file_name()?.to_string_lossy().to_string();
    let mut entries = tokio::fs::read_dir(dir).await.ok()?;
    let mut fallback: Option<(String, PluginRuntime)> = None;
    while let Ok(Some(entry)) = entries.next_entry().await {
        let p = entry.path();
        if let Some((name, runtime)) = detect_compiled_runtime(&p) {
            if name == dir_name {
                return Some(manifest_from_runtime(name, runtime));
            }
            if fallback.is_none() {
                fallback = Some((name, runtime));
            }
        }
    }
    fallback.map(|(name, runtime)| manifest_from_runtime(name, runtime))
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
    plugin_configs: &HashMap<String, serde_json::Value>,
) {
    let initial_config = lookup_plugin_config(plugin_configs, &manifest.name);
    host.host_bridge
        .configure_plugin(&manifest.name, initial_config);
    match IpcPluginHandle::spawn_with_broker_and_host(
        &manifest.name,
        command,
        workdir,
        &manifest.env,
        initial_config,
        Some(Arc::clone(&host.broker)),
        Arc::clone(&host.host_bridge),
    )
    .await
    {
        Ok(mut handle) => {
            if initial_config.is_none()
                && !handle.handshake.name.is_empty()
                && let Some(late_cfg) = lookup_plugin_config(plugin_configs, &handle.handshake.name)
            {
                match handle.reconfigure(late_cfg).await {
                    Ok(updated) => {
                        if let Some(h) = Arc::get_mut(&mut handle) {
                            h.handshake = updated;
                        }
                    }
                    Err(e) => {
                        error!(plugin = %handle.handshake.name, error = %e, "failed to apply config after handshake");
                    }
                }
            }
            for src in &handle.handshake.source_names {
                source_registry.register(Arc::new(IpcSourceManager::new(
                    src.clone(),
                    Arc::clone(&handle),
                    Arc::clone(&host.route_planner),
                    Arc::clone(&host.strict_route_planner),
                    Arc::clone(&host.mirror_registry),
                )));
            }
            let plugin_name = if handle.handshake.name.is_empty() {
                manifest.name.clone()
            } else {
                handle.handshake.name.clone()
            };
            if handle.handshake.roles.iter().any(|role| role == "service") {
                let policy = ServicePolicy::from_config(
                    lookup_plugin_config(plugin_configs, &plugin_name).or(initial_config),
                );
                host.broker
                    .register_service(plugin_name.clone(), Arc::downgrade(&handle), policy);
            }
            host.host_bridge.configure_plugin(
                &plugin_name,
                lookup_plugin_config(plugin_configs, &plugin_name).or(initial_config),
            );
            let plugin_version = if handle.handshake.version.is_empty() {
                manifest.version.clone()
            } else {
                handle.handshake.version.clone()
            };
            host.plugin_infos.push(PluginInfo {
                name: plugin_name.clone(),
                version: plugin_version,
            });
            host.ipc_plugins.insert(plugin_name, handle);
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
        let mut paths = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            paths.push(entry.path());
        }
        paths.sort();
        for path in paths {
            if !path.is_dir() {
                if let Some((name, runtime)) = detect_compiled_runtime(&path) {
                    let manifest = manifest_from_runtime(name, runtime);
                    info!(plugin = %manifest.name, "auto-detected compiled Cantus plugin");
                    load_manifest_plugin(
                        &mut host,
                        source_registry,
                        &manifest,
                        dir,
                        plugin_configs,
                    )
                    .await;
                }
                continue;
            }
            let manifest_path = path.join("plugin.toml");
            let manifest = if manifest_path.exists() {
                let raw = tokio::fs::read_to_string(&manifest_path).await?;
                toml::from_str(&raw)?
            } else if let Some(detected) = detect_dir_manifest(&path).await {
                detected
            } else {
                continue;
            };
            if manifest.manifest_version != MANIFEST_VERSION {
                tracing::error!(
                    plugin = %manifest.name,
                    declared = manifest.manifest_version,
                    expected = MANIFEST_VERSION,
                    "plugin manifest version is not supported"
                );
                continue;
            }
            info!(plugin = %manifest.name, version = %manifest.version, "loading Cantus plugin");
            load_manifest_plugin(&mut host, source_registry, &manifest, &path, plugin_configs)
                .await;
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

    pub async fn dispatch_json(&self, payload: &serde_json::Value) {
        if self.ipc_plugins.is_empty() && self.wasm_plugins.is_empty() {
            return;
        }
        let json = payload.to_string();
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

    pub async fn handle_http_stream(
        &self,
        plugin_name: &str,
        req: HttpRequest,
    ) -> Option<Result<PluginHttpStream, PluginHostError>> {
        if let Some(plugin) = self.ipc_plugins.get(plugin_name) {
            return Some(plugin.handle_http_stream(req).await);
        }
        if self.wasm_plugins.contains_key(plugin_name) {
            return Some(Err(PluginHostError::Plugin(
                "wasm plugins do not support streaming HTTP routes".into(),
            )));
        }
        None
    }
}

fn normalize_plugin_key(s: &str) -> String {
    s.bytes()
        .filter(|b| *b != b'-' && *b != b'_')
        .map(|b| b.to_ascii_lowercase() as char)
        .collect()
}

fn lookup_plugin_config<'a>(
    plugin_configs: &'a HashMap<String, serde_json::Value>,
    name: &str,
) -> Option<&'a serde_json::Value> {
    if let Some(exact) = plugin_configs.get(name) {
        return Some(exact);
    }
    if let Some((_, val)) = plugin_configs
        .iter()
        .filter(|(key, _)| {
            name.len() > key.len()
                && name.starts_with(key.as_str())
                && matches!(name.as_bytes().get(key.len()), Some(b'-' | b'_'))
        })
        .max_by_key(|(key, _)| key.len())
    {
        return Some(val);
    }
    let norm = normalize_plugin_key(name);
    plugin_configs
        .iter()
        .find(|(key, _)| normalize_plugin_key(key) == norm)
        .map(|(_, val)| val)
}

async fn load_manifest_plugin(
    host: &mut PluginHost,
    source_registry: &mut SourceManagerRegistry,
    manifest: &PluginManifest,
    path: &Path,
    plugin_configs: &HashMap<String, serde_json::Value>,
) {
    match &manifest.runtime {
        PluginRuntime::IpcProcess {
            command,
            working_dir,
        } => {
            let workdir = working_dir
                .as_ref()
                .map_or_else(|| path.to_path_buf(), |w| path.join(w));
            spawn_ipc_plugin(
                host,
                source_registry,
                manifest,
                command,
                &workdir,
                plugin_configs,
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
            let plugin_config = lookup_plugin_config(plugin_configs, &manifest.name);
            host.host_bridge
                .configure_plugin(&manifest.name, plugin_config);
            match WasmPluginHandle::load(
                &manifest.name,
                &wasm_path,
                plugin_config,
                Arc::clone(&host.host_bridge),
            )
            .await
            {
                Ok(handle) => {
                    for src in &handle.handshake.source_names {
                        source_registry.register(Arc::new(WasmSourceManager::new(
                            src.clone(),
                            Arc::clone(&handle),
                            Arc::clone(&host.route_planner),
                            Arc::clone(&host.strict_route_planner),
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
                return;
            }
            let Some(interp) = script_interpreter(&script_path) else {
                error!(plugin = %manifest.name, path = %script_path.display(), "unsupported script extension");
                return;
            };
            let cmd = vec![interp.to_string(), entry.clone()];
            spawn_ipc_plugin(host, source_registry, manifest, &cmd, path, plugin_configs).await;
        }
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

    #[test]
    fn detects_compiled_plugins_but_skips_scripts() {
        assert!(matches!(
            detect_compiled_runtime(Path::new("my_plugin.wasm")),
            Some((name, PluginRuntime::Wasm { .. })) if name == "my_plugin"
        ));
        assert!(matches!(
            detect_compiled_runtime(Path::new("libdsp.so")),
            Some((name, PluginRuntime::DspCdylib { .. })) if name == "libdsp"
        ));
        assert!(detect_compiled_runtime(Path::new("index.js")).is_none());
        assert!(detect_compiled_runtime(Path::new("plugin.toml")).is_none());
    }
}
