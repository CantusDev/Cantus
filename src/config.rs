use cantus_sources::{PlannerStrategy, RoutePlannerConfig};
use ipnet::IpNet;
use serde::Deserialize;
use std::collections::HashMap;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
#[derive(Default)]
pub struct AppConfig {
    pub server: ServerConfig,
    #[serde(alias = "cantus")]
    pub lavalink: LavalinkRootConfig,
    pub metrics: MetricsConfig,
    pub logging: LoggingConfig,
    pub timeouts: TimeoutsConfig,
    #[serde(default)]
    pub plugins: HashMap<String, serde_json::Value>,
}

impl AppConfig {
    /// Loads `cantus.toml`, auto-creating it from the bundled example on first run.
    ///
    /// Returns the config plus non-fatal warnings. Fatal problems come back as
    /// [`ConfigError`]: this runs before the tracing subscriber (whose filter is
    /// part of this very config), so the caller prints them to stderr itself.
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read, is not valid TOML, or holds values
    /// that cannot work at runtime.
    ///
    /// # Panics
    ///
    /// Panics only if the bundled `cantus.example.toml` stops parsing; the
    /// `example_config_parses` test keeps that from shipping.
    pub fn load(path: &Path) -> Result<(Self, Vec<String>), ConfigError> {
        let location = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());

        if !path.exists() {
            let template = include_str!("../cantus.example.toml");
            match std::fs::write(path, template) {
                Ok(()) => eprintln!(
                    "cantus: created the default config at {}; edit it to change the listen address",
                    location.display()
                ),
                Err(error) => eprintln!(
                    "cantus: no config at {} and cannot create one ({error}); \
                     using the built-in defaults (server {}:{})",
                    location.display(),
                    ServerConfig::default().address,
                    ServerConfig::default().port
                ),
            }
            let config = toml::from_str(template).expect("bundled config template must parse");
            return Ok((config, Vec::new()));
        }

        let raw = std::fs::read_to_string(path).map_err(|error| ConfigError::Read {
            path: location.clone(),
            error,
        })?;
        // First the syntax (line/column), then the types: `toml::Table` accepts
        // any well-formed TOML, so the second pass is what catches type errors.
        let table: toml::Table = toml::from_str(&raw).map_err(|error| ConfigError::Parse {
            path: location.clone(),
            error,
        })?;
        let config: Self = toml::from_str(&raw).map_err(|error| ConfigError::Parse {
            path: location.clone(),
            error,
        })?;
        let problems = config.validate();
        if !problems.is_empty() {
            return Err(ConfigError::Invalid {
                path: location,
                problems,
            });
        }
        Ok((config, unknown_keys(&table)))
    }

    /// Values that parse but cannot work at runtime. Unknown keys stay warnings
    /// instead of errors so a Lavalink config keeps loading after new keys land.
    fn validate(&self) -> Vec<String> {
        let mut problems = Vec::new();
        let server = &self.lavalink.server;

        if self.server.port == 0 {
            problems.push("server.port must be 1-65535".to_string());
        }
        if self.server.address.parse::<IpAddr>().is_err() {
            problems.push(format!(
                "server.address `{}` is not an IP address (use e.g. 0.0.0.0)",
                self.server.address
            ));
        }
        if server.player_update_interval == 0 {
            problems.push("cantus.server.playerUpdateInterval must be at least 1".to_string());
        }
        if server.opus_encoding_quality > 10 {
            problems.push(format!(
                "cantus.server.opusEncodingQuality must be 0-10, got {}",
                server.opus_encoding_quality
            ));
        }
        if server.memory_budget == Some(0) {
            problems.push("cantus.server.memoryBudget must be greater than zero".to_string());
        }
        if let Some(http) = &server.http_config
            && http.proxy_port == 0
        {
            problems.push("cantus.server.httpConfig.proxyPort must be 1-65535".to_string());
        }
        if let Some(ratelimit) = &server.ratelimit {
            if ratelimit.ip_blocks.is_empty() {
                problems.push("cantus.server.ratelimit.ipBlocks is empty".to_string());
            }
            for cidr in &ratelimit.ip_blocks {
                if cidr.parse::<IpNet>().is_err() {
                    problems.push(format!(
                        "cantus.server.ratelimit.ipBlocks entry `{cidr}` is not CIDR (e.g. 2001:db8::/32)"
                    ));
                }
            }
            for ip in &ratelimit.excluded_ips {
                if ip.parse::<IpAddr>().is_err() {
                    problems.push(format!(
                        "cantus.server.ratelimit.excludedIps entry `{ip}` is not an IP address"
                    ));
                }
            }
        }
        for (name, value) in [
            (
                "timeouts.connectTimeoutMs",
                self.timeouts.connect_timeout_ms,
            ),
            ("timeouts.socketTimeoutMs", self.timeouts.socket_timeout_ms),
        ] {
            if value == Some(0) {
                problems.push(format!("{name} must be greater than zero"));
            }
        }
        for (target, level) in &self.logging.level {
            if !is_log_level(level) {
                problems.push(format!(
                    "logging.level.{target} `{level}` is not one of trace/debug/info/warn/error/off"
                ));
            }
        }
        if let Some(level) = &self.logging.plugin_level
            && !is_log_level(level)
        {
            problems.push(format!(
                "logging.pluginLevel `{level}` is not one of trace/debug/info/warn/error/off"
            ));
        }
        let prometheus = &self.metrics.prometheus;
        if prometheus.enabled && !prometheus.endpoint.starts_with('/') {
            problems.push(format!(
                "metrics.prometheus.endpoint `{}` must start with `/`",
                prometheus.endpoint
            ));
        }
        problems
    }

    #[must_use]
    pub fn log_filter(&self) -> String {
        let mut directives: Vec<(&str, &str)> = self
            .logging
            .level
            .iter()
            .map(|(target, level)| (target.as_str(), level.as_str()))
            .collect();
        directives.sort_unstable_by_key(|(target, _)| *target);

        let mut filter = String::new();
        for (target, level) in directives {
            if !filter.is_empty() {
                filter.push(',');
            }
            let target = if target == "plugin" {
                "cantus::plugin"
            } else {
                target
            };
            if target != "root" {
                filter.push_str(target);
                filter.push('=');
            }
            filter.push_str(&level.to_ascii_lowercase());
        }
        if filter.is_empty() {
            filter.push_str("info");
        }
        if !self
            .logging
            .level
            .keys()
            .any(|target| target == "plugin" || target.starts_with("cantus::plugin"))
        {
            let plugin_level = self.logging.plugin_level.as_deref().unwrap_or("trace");
            filter.push_str(",cantus::plugin=");
            filter.push_str(&plugin_level.to_ascii_lowercase());
        }
        for (target, level) in [
            ("symphonia_format_isomp4", "warn"),
            ("symphonia_format_mkv", "warn"),
            ("symphonia_bundle_mp3", "warn"),
            ("symphonia_core", "warn"),
            ("tower_http", "warn"),
            ("reqwest", "warn"),
            ("hyper_util", "warn"),
            ("h2", "warn"),
            ("rustls_platform_verifier", "warn"),
            ("openmls", "info"),
            ("openmls_memory_storage", "info"),
            ("openmls_traits", "info"),
            ("davey", "info"),
            ("tungstenite", "warn"),
            ("tokio_tungstenite", "warn"),
        ] {
            if !self.target_configured(target) {
                filter.push(',');
                filter.push_str(target);
                filter.push('=');
                filter.push_str(level);
            }
        }
        filter
    }

    fn target_configured(&self, target: &str) -> bool {
        self.logging.level.keys().any(|key| {
            let key = if key == "plugin" {
                "cantus::plugin"
            } else {
                key.as_str()
            };
            key == target
                || key
                    .strip_prefix(target)
                    .is_some_and(|rest| rest.starts_with("::"))
        })
    }

    fn http_client_builder(&self) -> reqwest::ClientBuilder {
        let mut builder = reqwest::Client::builder();
        if let Some(ms) = self.timeouts.connect_timeout_ms {
            builder = builder.connect_timeout(std::time::Duration::from_millis(ms));
        }
        if let Some(ms) = self.timeouts.socket_timeout_ms {
            builder = builder.timeout(std::time::Duration::from_millis(ms));
        }
        builder
    }

    #[must_use]
    pub fn http_client(&self) -> reqwest::Client {
        self.http_client_builder().build().unwrap_or_default()
    }

    #[must_use]
    pub fn http_source_client(&self) -> reqwest::Client {
        let mut builder = self.http_client_builder();
        if let Some(http_config) = self.lavalink.server.http_config.as_ref()
            && !http_config.proxy_host.is_empty()
        {
            let proxy = match reqwest::Proxy::all(http_config.proxy_url()) {
                Ok(proxy) => proxy,
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "invalid httpConfig proxy; the http source will connect directly"
                    );
                    return builder.build().unwrap_or_default();
                }
            };
            let proxy = if http_config.proxy_user.is_empty() {
                proxy
            } else {
                proxy.basic_auth(&http_config.proxy_user, &http_config.proxy_password)
            };
            builder = builder.proxy(proxy);
        }
        builder.build().unwrap_or_default()
    }

    #[must_use]
    pub fn disabled_filters(&self) -> Vec<String> {
        self.lavalink
            .server
            .filters
            .iter()
            .filter(|&(_, enabled)| !enabled)
            .map(|(k, _)| k.clone())
            .collect()
    }

    #[must_use]
    pub fn route_planner_config(&self) -> Option<RoutePlannerConfig> {
        let rl = self.lavalink.server.ratelimit.as_ref()?;
        if rl.ip_blocks.is_empty() {
            return None;
        }
        let cidrs: Vec<IpNet> = rl.ip_blocks.iter().filter_map(|s| s.parse().ok()).collect();
        if cidrs.is_empty() {
            return None;
        }
        let exclude_ips: Vec<IpAddr> = rl
            .excluded_ips
            .iter()
            .filter_map(|s| s.parse().ok())
            .collect();
        let strategy = match rl.strategy.to_ascii_lowercase().as_str() {
            "nano" | "nanoswitch" | "nanoiprouteplanner" => PlannerStrategy::Nano,
            "rotatingnano" | "rotatingnanoswitch" | "rotatingnanoiprouteplanner" => {
                PlannerStrategy::RotatingNano
            }
            "balancing" | "loadbalance" | "balancingiprouteplanner" => PlannerStrategy::Balancing,
            _ => PlannerStrategy::Rotating,
        };
        Some(RoutePlannerConfig {
            cidrs,
            exclude_ips,
            strategy,
            retry_limit: rl.retry_limit,
        })
    }
}

#[derive(Debug)]
pub enum ConfigError {
    Read {
        path: PathBuf,
        error: std::io::Error,
    },
    Parse {
        path: PathBuf,
        error: toml::de::Error,
    },
    Invalid {
        path: PathBuf,
        problems: Vec<String>,
    },
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read { path, error } => {
                write!(f, "cannot read config {}: {error}", path.display())
            }
            Self::Parse { path, error } => {
                write!(f, "cannot parse config {}:\n{error}", path.display())
            }
            Self::Invalid { path, problems } => {
                writeln!(f, "invalid config {}:", path.display())?;
                for problem in problems {
                    writeln!(f, "  - {problem}")?;
                }
                write!(f, "fix the file and start the node again")
            }
        }
    }
}

impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Read { error, .. } => Some(error),
            Self::Parse { error, .. } => Some(error),
            Self::Invalid { .. } => None,
        }
    }
}

fn is_log_level(level: &str) -> bool {
    matches!(
        level.to_ascii_lowercase().as_str(),
        "trace" | "debug" | "info" | "warn" | "error" | "off"
    )
}

struct SchemaEntry {
    table: &'static str,
    /// Empty means any key is accepted: plugin config, log targets, sources.
    keys: &'static [&'static str],
}

const LAVALINK_SERVER_KEYS: &[&str] = &[
    "password",
    "playerUpdateInterval",
    "trackStuckThresholdMs",
    "opusEncodingQuality",
    "memoryBudget",
    "soundcloudSearchEnabled",
    "soundcloudFilterOutPreviewTracks",
    "httpConfig",
    "sources",
    "filters",
    "internalPlugins",
    "ratelimit",
];

const INTERNAL_PLUGIN_KEYS: &[&str] = &["search", "lyrics"];

const RATELIMIT_KEYS: &[&str] = &[
    "ipBlocks",
    "excludedIps",
    "strategy",
    "retryLimit",
    "strictPluginRoutePlanner",
];

const HTTP_CONFIG_KEYS: &[&str] = &["proxyHost", "proxyPort", "proxyUser", "proxyPassword"];

const CONFIG_SCHEMA: &[SchemaEntry] = &[
    SchemaEntry {
        table: "",
        keys: &[
            "server", "cantus", "lavalink", "metrics", "logging", "timeouts", "plugins",
        ],
    },
    SchemaEntry {
        table: "server",
        keys: &["port", "address"],
    },
    SchemaEntry {
        table: "cantus",
        keys: &["server"],
    },
    SchemaEntry {
        table: "lavalink",
        keys: &["server"],
    },
    SchemaEntry {
        table: "cantus.server",
        keys: LAVALINK_SERVER_KEYS,
    },
    SchemaEntry {
        table: "lavalink.server",
        keys: LAVALINK_SERVER_KEYS,
    },
    SchemaEntry {
        table: "cantus.server.httpConfig",
        keys: HTTP_CONFIG_KEYS,
    },
    SchemaEntry {
        table: "lavalink.server.httpConfig",
        keys: HTTP_CONFIG_KEYS,
    },
    SchemaEntry {
        table: "cantus.server.ratelimit",
        keys: RATELIMIT_KEYS,
    },
    SchemaEntry {
        table: "lavalink.server.ratelimit",
        keys: RATELIMIT_KEYS,
    },
    SchemaEntry {
        table: "cantus.server.sources",
        keys: &[],
    },
    SchemaEntry {
        table: "lavalink.server.sources",
        keys: &[],
    },
    SchemaEntry {
        table: "cantus.server.filters",
        keys: &[],
    },
    SchemaEntry {
        table: "lavalink.server.filters",
        keys: &[],
    },
    SchemaEntry {
        table: "cantus.server.internalPlugins",
        keys: INTERNAL_PLUGIN_KEYS,
    },
    SchemaEntry {
        table: "lavalink.server.internalPlugins",
        keys: INTERNAL_PLUGIN_KEYS,
    },
    SchemaEntry {
        table: "logging",
        keys: &["level", "pluginLevel", "retentionDays"],
    },
    SchemaEntry {
        table: "logging.level",
        keys: &[],
    },
    SchemaEntry {
        table: "timeouts",
        keys: &["connectTimeoutMs", "socketTimeoutMs"],
    },
    SchemaEntry {
        table: "metrics",
        keys: &["prometheus"],
    },
    SchemaEntry {
        table: "metrics.prometheus",
        keys: &["enabled", "endpoint"],
    },
    SchemaEntry {
        table: "plugins",
        keys: &[],
    },
];

fn unknown_keys(table: &toml::Table) -> Vec<String> {
    let mut keys = Vec::new();
    collect_unknown(table, "", &mut keys);
    keys.into_iter()
        .map(|key| format!("unknown config key `{key}` (ignored; check the spelling)"))
        .collect()
}

fn collect_unknown(table: &toml::Table, path: &str, unknown: &mut Vec<String>) {
    let Some(schema) = CONFIG_SCHEMA.iter().find(|entry| entry.table == path) else {
        return;
    };
    if schema.keys.is_empty() {
        return;
    }
    for (key, value) in table {
        let key_path = if path.is_empty() {
            key.clone()
        } else {
            format!("{path}.{key}")
        };
        if !schema.keys.contains(&key.as_str()) {
            unknown.push(key_path);
            continue;
        }
        if let toml::Value::Table(child) = value {
            collect_unknown(child, &key_path, unknown);
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub port: u16,
    pub address: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            port: 2333,
            address: "0.0.0.0".into(),
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct LavalinkRootConfig {
    pub server: LavalinkServerConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct LavalinkServerConfig {
    pub password: String,
    pub player_update_interval: u64,
    pub track_stuck_threshold_ms: u64,
    pub opus_encoding_quality: u8,
    /// Memory figure reported in `/v4/stats`, analogous to Lavalink's `-Xmx`.
    #[serde(default, deserialize_with = "deserialize_memory_budget")]
    pub memory_budget: Option<u64>,
    pub soundcloud_search_enabled: bool,
    pub soundcloud_filter_out_preview_tracks: bool,
    pub http_config: Option<HttpConfig>,
    pub sources: HashMap<String, bool>,
    pub filters: HashMap<String, bool>,
    pub internal_plugins: InternalPluginsConfig,
    pub ratelimit: Option<RateLimitConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct InternalPluginsConfig {
    pub search: bool,
    pub lyrics: bool,
}

impl Default for InternalPluginsConfig {
    fn default() -> Self {
        Self {
            search: true,
            lyrics: true,
        }
    }
}

impl Default for LavalinkServerConfig {
    fn default() -> Self {
        let mut sources = HashMap::new();
        sources.insert("http".into(), true);
        sources.insert("local".into(), false);
        sources.insert("soundcloud".into(), true);
        sources.insert("bandcamp".into(), true);
        sources.insert("twitch".into(), true);
        sources.insert("vimeo".into(), true);
        sources.insert("niconico".into(), false);

        Self {
            password: "youshallnotpass".into(),
            player_update_interval: 5,
            track_stuck_threshold_ms: 10_000,
            opus_encoding_quality: 10,
            memory_budget: None,
            soundcloud_search_enabled: true,
            soundcloud_filter_out_preview_tracks: false,
            http_config: None,
            sources,
            filters: HashMap::new(),
            internal_plugins: InternalPluginsConfig::default(),
            ratelimit: None,
        }
    }
}

fn parse_memory_size(raw: &str) -> Option<u64> {
    const UNITS: [(&str, u64); 7] = [
        ("gib", 1 << 30),
        ("gb", 1 << 30),
        ("mib", 1 << 20),
        ("mb", 1 << 20),
        ("kib", 1 << 10),
        ("kb", 1 << 10),
        ("b", 1),
    ];
    let text = raw.trim().to_ascii_lowercase();
    for (suffix, unit) in UNITS {
        if let Some(number) = text.strip_suffix(suffix) {
            return number.trim().parse::<u64>().ok()?.checked_mul(unit);
        }
    }
    text.parse::<u64>().ok()
}

fn deserialize_memory_budget<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Bytes(u64),
        Text(String),
    }

    match Option::<Raw>::deserialize(deserializer)? {
        None => Ok(None),
        Some(Raw::Bytes(bytes)) => Ok(Some(bytes)),
        Some(Raw::Text(text)) => parse_memory_size(&text)
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid memoryBudget `{text}`"))),
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct HttpConfig {
    pub proxy_host: String,
    pub proxy_port: u16,
    pub proxy_user: String,
    pub proxy_password: String,
}

impl HttpConfig {
    fn proxy_url(&self) -> String {
        format!("http://{}:{}", self.proxy_host, self.proxy_port)
    }
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            proxy_host: String::new(),
            proxy_port: 3128,
            proxy_user: String::new(),
            proxy_password: String::new(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct RateLimitConfig {
    pub ip_blocks: Vec<String>,
    pub excluded_ips: Vec<String>,
    pub strategy: String,
    pub retry_limit: i32,
    pub strict_plugin_route_planner: bool,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            ip_blocks: Vec::new(),
            excluded_ips: Vec::new(),
            strategy: "RotateOnBan".into(),
            retry_limit: -1,
            strict_plugin_route_planner: false,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: HashMap<String, String>,
    #[serde(rename = "pluginLevel")]
    pub plugin_level: Option<String>,
    #[serde(rename = "retentionDays")]
    pub retention_days: u32,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: HashMap::new(),
            plugin_level: None,
            retention_days: 30,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct TimeoutsConfig {
    pub connect_timeout_ms: Option<u64>,
    pub socket_timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct MetricsConfig {
    pub prometheus: PrometheusConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct PrometheusConfig {
    pub enabled: bool,
    pub endpoint: String,
}

impl Default for PrometheusConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: "/metrics".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plugin_logs_default_to_trace() {
        let cfg = AppConfig::default();
        assert!(cfg.log_filter().contains("cantus::plugin=trace"));
    }

    #[test]
    fn plugin_level_overrides_default() {
        let mut cfg = AppConfig::default();
        cfg.logging.plugin_level = Some("info".into());
        assert!(cfg.log_filter().contains("cantus::plugin=info"));
        assert!(!cfg.log_filter().contains("cantus::plugin=trace"));
    }

    #[test]
    fn noisy_dependencies_default_to_warn() {
        let filter = AppConfig::default().log_filter();
        for target in [
            "tower_http=warn",
            "reqwest=warn",
            "hyper_util=warn",
            "rustls_platform_verifier=warn",
            "symphonia_core=warn",
            "symphonia_format_mkv=warn",
            "symphonia_bundle_mp3=warn",
            "openmls=info",
            "openmls_memory_storage=info",
            "davey=info",
            "tungstenite=warn",
            "tokio_tungstenite=warn",
        ] {
            assert!(filter.contains(target), "{filter} missing {target}");
        }
    }

    #[test]
    fn explicit_dependency_level_is_kept() {
        let mut cfg = AppConfig::default();
        cfg.logging.level.insert("reqwest".into(), "debug".into());
        cfg.logging
            .level
            .insert("tower_http::trace".into(), "info".into());
        let filter = cfg.log_filter();
        assert!(filter.contains("reqwest=debug"));
        assert!(!filter.contains("reqwest=warn"));
        assert!(filter.contains("tower_http::trace=info"));
        assert!(!filter.contains("tower_http=warn"));
    }

    #[test]
    fn strict_plugin_route_planner_parses() {
        let cfg: AppConfig = toml::from_str(
            "[cantus.server.ratelimit]\nipBlocks = [\"127.0.0.0/8\"]\nstrictPluginRoutePlanner = true\n",
        )
        .unwrap();
        assert!(
            cfg.lavalink
                .server
                .ratelimit
                .unwrap()
                .strict_plugin_route_planner
        );
    }

    #[test]
    fn plugin_level_key_is_an_alias() {
        let mut cfg = AppConfig::default();
        cfg.logging.level.insert("plugin".into(), "warn".into());
        assert!(cfg.log_filter().contains("cantus::plugin=warn"));
    }

    #[test]
    fn soundcloud_flags_default_and_parse() {
        let default = AppConfig::default();
        assert!(default.lavalink.server.soundcloud_search_enabled);
        assert!(!default.lavalink.server.soundcloud_filter_out_preview_tracks);

        let cfg: AppConfig = toml::from_str(
            "[cantus.server]\nsoundcloudSearchEnabled = false\nsoundcloudFilterOutPreviewTracks = true\n",
        )
        .unwrap();
        assert!(!cfg.lavalink.server.soundcloud_search_enabled);
        assert!(cfg.lavalink.server.soundcloud_filter_out_preview_tracks);
    }

    #[test]
    fn http_config_parses_with_proxy_defaults() {
        let cfg: AppConfig = toml::from_str(
            "[cantus.server.httpConfig]\nproxyHost = \"proxy.local\"\nproxyUser = \"user\"\nproxyPassword = \"secret\"\n",
        )
        .unwrap();
        let http = cfg.lavalink.server.http_config.unwrap();
        assert_eq!(http.proxy_host, "proxy.local");
        assert_eq!(http.proxy_port, 3128);
        assert_eq!(http.proxy_url(), "http://proxy.local:3128");
    }

    #[test]
    fn memory_budget_parses_units() {
        let cfg: AppConfig = toml::from_str("[cantus.server]\nmemoryBudget = \"512MB\"\n").unwrap();
        assert_eq!(cfg.lavalink.server.memory_budget, Some(512 << 20));

        let cfg: AppConfig = toml::from_str("[cantus.server]\nmemoryBudget = \"2gib\"\n").unwrap();
        assert_eq!(cfg.lavalink.server.memory_budget, Some(2 << 30));

        let cfg: AppConfig = toml::from_str("[cantus.server]\nmemoryBudget = 1048576\n").unwrap();
        assert_eq!(cfg.lavalink.server.memory_budget, Some(1_048_576));

        assert_eq!(AppConfig::default().lavalink.server.memory_budget, None);
        assert!(
            toml::from_str::<AppConfig>("[cantus.server]\nmemoryBudget = \"banana\"\n").is_err()
        );
    }

    #[test]
    fn niconico_matches_lavalink_default() {
        let cfg = AppConfig::default();
        assert_eq!(cfg.lavalink.server.sources.get("niconico"), Some(&false));
    }

    #[test]
    fn example_config_parses() {
        let cfg: AppConfig = toml::from_str(include_str!("../cantus.example.toml")).unwrap();
        assert_eq!(cfg.server.port, 2333);
        assert!(
            cfg.lavalink
                .server
                .sources
                .get("soundcloud")
                .copied()
                .unwrap()
        );
        assert!(!cfg.lavalink.server.sources.get("local").copied().unwrap());
        assert_eq!(cfg.timeouts.connect_timeout_ms, Some(10_000));
        assert_eq!(cfg.logging.plugin_level.as_deref(), Some("trace"));
        assert_eq!(cfg.logging.retention_days, 30);
        assert!(!cfg.metrics.prometheus.enabled);
    }

    #[test]
    fn log_retention_defaults_and_parses() {
        assert_eq!(AppConfig::default().logging.retention_days, 30);

        let cfg: AppConfig = toml::from_str("[logging]\nretentionDays = 7\n").unwrap();
        assert_eq!(cfg.logging.retention_days, 7);

        let cfg: AppConfig = toml::from_str("[logging]\nretentionDays = 0\n").unwrap();
        assert_eq!(cfg.logging.retention_days, 0);
    }

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("cantus-config-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn load_temp(name: &str, contents: &str) -> Result<(AppConfig, Vec<String>), ConfigError> {
        let dir = temp_dir(name);
        let path = dir.join("cantus.toml");
        std::fs::write(&path, contents).unwrap();
        let loaded = AppConfig::load(&path);
        std::fs::remove_dir_all(&dir).unwrap();
        loaded
    }

    #[test]
    fn top_level_server_table_sets_the_listen_addr() {
        let (cfg, warnings) =
            load_temp("listen", "[server]\nport = 3018\naddress = \"127.0.0.1\"\n").unwrap();
        assert_eq!(cfg.server.port, 3018);
        assert_eq!(cfg.server.address, "127.0.0.1");
        assert_eq!(warnings, Vec::<String>::new());
    }

    #[test]
    fn type_mismatch_is_a_parse_error() {
        let error = load_temp("types", "[server]\nport = \"3018\"\n").unwrap_err();
        assert!(matches!(error, ConfigError::Parse { .. }), "{error}");
        // The message must name the file, or a startup log is useless.
        assert!(error.to_string().contains("cannot parse config"));
    }

    #[test]
    fn yaml_style_array_without_commas_is_rejected() {
        // The exact mistake that silently fell back to defaults in the field.
        let error = load_temp(
            "providers",
            "[plugins.cantus-src]\nproviders = [\n  \"ytmsearch:%QUERY%\"\n  \"ytsearch:%QUERY%\"\n]\n",
        )
        .unwrap_err();
        assert!(matches!(error, ConfigError::Parse { .. }), "{error}");
    }

    #[test]
    fn invalid_values_are_rejected() {
        let error = load_temp(
            "values",
            "[server]\nport = 0\naddress = \"not-an-ip\"\n\n[cantus.server]\nopusEncodingQuality = 11\n",
        )
        .unwrap_err();
        let ConfigError::Invalid { problems, .. } = error else {
            panic!("expected invalid values, got {error}");
        };
        assert!(problems.iter().any(|p| p.contains("server.port")));
        assert!(problems.iter().any(|p| p.contains("server.address")));
        assert!(problems.iter().any(|p| p.contains("opusEncodingQuality")));
    }

    #[test]
    fn unknown_keys_are_warnings() {
        let (cfg, warnings) = load_temp("unknown", "[server]\nport = 3018\nprot = 3000\n").unwrap();
        assert_eq!(cfg.server.port, 3018);
        assert!(
            warnings.iter().any(|w| w.contains("server.prot")),
            "{warnings:?}"
        );
    }

    #[test]
    fn plugin_tables_are_passed_through_untouched() {
        // Core cannot know plugin schemas, so any key under `[plugins.*]` must
        // load without errors or warnings, however deeply nested.
        let (cfg, warnings) = load_temp(
            "plugins",
            r#"
[plugins.some-future-plugin]
anythingGoes = true
nested = { list = [1, 2, 3], table = { deep = "yes" } }
urls = ["https://a", "https://b"]

[plugins.some-future-plugin.sub]
keyWithAnyCase = 1.5

[plugins.cantus-yt]
clients = ["ANDROID_VR"]
"#,
        )
        .unwrap();
        assert_eq!(warnings, Vec::<String>::new());
        assert_eq!(cfg.plugins.len(), 2);
        assert!(cfg.plugins.contains_key("some-future-plugin"));
    }

    #[test]
    fn missing_config_is_created() {
        let dir = temp_dir("missing");
        let path = dir.join("cantus.toml");
        let (cfg, warnings) = AppConfig::load(&path).unwrap();
        assert!(path.exists());
        assert_eq!(cfg.server.port, 2333);
        assert_eq!(warnings, Vec::<String>::new());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn example_config_validates_clean() {
        let raw = include_str!("../cantus.example.toml");
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert_eq!(cfg.validate(), Vec::<String>::new());
        let table: toml::Table = toml::from_str(raw).unwrap();
        assert_eq!(unknown_keys(&table), Vec::<String>::new());
    }

    #[test]
    fn internal_plugins_default_on_and_can_be_disabled() {
        let defaults = AppConfig::default().lavalink.server.internal_plugins;
        assert!(defaults.search);
        assert!(defaults.lyrics);

        let cfg: AppConfig =
            toml::from_str("[cantus.server.internalPlugins]\nsearch = false\nlyrics = false\n")
                .unwrap();
        assert!(!cfg.lavalink.server.internal_plugins.search);
        assert!(!cfg.lavalink.server.internal_plugins.lyrics);

        let cfg: AppConfig =
            toml::from_str("[cantus.server]\ninternalPlugins = { lyrics = false }\n").unwrap();
        assert!(cfg.lavalink.server.internal_plugins.search);
        assert!(!cfg.lavalink.server.internal_plugins.lyrics);
    }

    #[test]
    fn unknown_internal_plugin_key_is_a_warning() {
        let (cfg, warnings) = load_temp(
            "internal-plugins",
            "[cantus.server.internalPlugins]\nsearch = false\nluirics = false\n",
        )
        .unwrap();
        assert!(!cfg.lavalink.server.internal_plugins.search);
        assert_eq!(warnings.len(), 1);
        assert!(
            warnings[0].contains("cantus.server.internalPlugins.luirics"),
            "{warnings:?}"
        );
    }
}
