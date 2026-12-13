use cantus_sources::{PlannerStrategy, RoutePlannerConfig};
use ipnet::IpNet;
use serde::Deserialize;
use std::collections::HashMap;
use std::net::IpAddr;
use std::path::Path;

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
    #[must_use]
    pub fn load_or_default(path: &Path) -> Self {
        if !path.exists() {
            let template = include_str!("../cantus.example.toml");
            if std::fs::write(path, template).is_ok() {
                tracing::info!(path = %path.display(), "created default config file");
            }
            return toml::from_str(template).unwrap_or_default();
        }
        match std::fs::read_to_string(path) {
            Ok(raw) => match toml::from_str(&raw) {
                Ok(cfg) => cfg,
                Err(err) => {
                    tracing::error!(path = %path.display(), error = %err, "failed to parse config file; falling back to defaults");
                    Self::default()
                }
            },
            Err(err) => {
                tracing::error!(path = %path.display(), error = %err, "failed to read config file; falling back to defaults");
                Self::default()
            }
        }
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
    pub ratelimit: Option<RateLimitConfig>,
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

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: HashMap<String, String>,
    #[serde(rename = "pluginLevel")]
    pub plugin_level: Option<String>,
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
        assert!(!cfg.metrics.prometheus.enabled);
    }
}
