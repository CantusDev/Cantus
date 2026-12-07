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
            "nano" | "nanoiprouteplanner" => PlannerStrategy::Nano,
            "rotatingnano" | "rotatingnanoiprouteplanner" => PlannerStrategy::RotatingNano,
            "balancing" | "balancingiprouteplanner" => PlannerStrategy::Balancing,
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

        Self {
            password: "youshallnotpass".into(),
            player_update_interval: 5,
            track_stuck_threshold_ms: 10_000,
            sources,
            filters: HashMap::new(),
            ratelimit: None,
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
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            ip_blocks: Vec::new(),
            excluded_ips: Vec::new(),
            strategy: "RotateOnBan".into(),
            retry_limit: -1,
        }
    }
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
