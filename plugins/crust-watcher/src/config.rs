use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Top-level `crust-watcher` configuration resolved from CrustComP 6-layer TOML.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct WatcherConfig {
    pub http: HttpConfig,
    pub metrics: MetricsConfig,
    pub polling: PollingConfig,
    pub thresholds: ThresholdsConfig,
    pub targets: Vec<TargetConfig>,
}

impl WatcherConfig {
    /// Apply optional environment variable overrides for HTTP bind, auth tokens, CORS, and Prometheus.
    pub fn apply_env_overrides(&mut self) {
        if let Ok(bind) = std::env::var("CRUST_WATCHER_HTTP_BIND")
            && !bind.trim().is_empty()
        {
            self.http.bind = bind.trim().to_string();
        }
        if let Ok(token) = std::env::var("CRUST_WATCHER_BEARER_TOKEN")
            && !token.trim().is_empty()
        {
            self.http.bearer_token = Some(token.trim().to_string());
        }
        if let Ok(key) = std::env::var("CRUST_WATCHER_API_KEY")
            && !key.trim().is_empty()
        {
            self.http.api_key = Some(key.trim().to_string());
        }
        if let Ok(origins) = std::env::var("CRUST_WATCHER_CORS_ALLOWED_ORIGINS")
            && !origins.trim().is_empty()
        {
            self.http.cors_allowed_origins = origins
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect();
        }
        if let Ok(prom) = std::env::var("CRUST_WATCHER_PROMETHEUS_ENABLED") {
            match prom.trim().to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => self.metrics.prometheus_enabled = true,
                "0" | "false" | "no" | "off" => self.metrics.prometheus_enabled = false,
                _ => {}
            }
        }
    }
}

/// HTTP server bind, authentication, and CORS configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HttpConfig {
    pub bind: String,
    pub bearer_token: Option<String>,
    pub api_key: Option<String>,
    pub cors_allowed_origins: Vec<String>,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:18080".to_string(),
            bearer_token: None,
            api_key: None,
            cors_allowed_origins: Vec::new(),
        }
    }
}

impl HttpConfig {
    /// Return normalized non-empty Bearer token if configured.
    pub fn active_bearer_token(&self) -> Option<&str> {
        self.bearer_token.as_deref().filter(|s| !s.is_empty())
    }

    /// Return normalized non-empty API key if configured.
    pub fn active_api_key(&self) -> Option<&str> {
        self.api_key.as_deref().filter(|s| !s.is_empty())
    }
}

/// Opt-in Prometheus exposition configuration (disabled by default).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct MetricsConfig {
    pub prometheus_enabled: bool,
}

/// Upstream polling and atomic state persistence intervals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PollingConfig {
    pub interval_secs: u64,
    pub io_timeout_secs: u64,
    pub fetch_gaps: bool,
    pub persist_interval_secs: u64,
}

impl Default for PollingConfig {
    fn default() -> Self {
        Self {
            interval_secs: 15,
            io_timeout_secs: 15,
            fetch_gaps: true,
            persist_interval_secs: 30,
        }
    }
}

/// Latency severity thresholds in seconds for a channel band.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BandThresholds {
    pub warn_secs: f64,
    pub critical_secs: f64,
    pub offline_secs: f64,
}

impl BandThresholds {
    /// Standard bands deliver a record every few seconds to a minute or so: five minutes of
    /// silence is worth a look, an hour is a fault, and after a day the station is gone.
    pub const fn standard_default() -> Self {
        Self {
            warn_secs: 300.0,
            critical_secs: 3_600.0,
            offline_secs: 86_400.0,
        }
    }

    /// `LH` has 1 sample per second, so one record can take many minutes to fill; its limits are
    /// accordingly longer (1 h, 6 h, 2 days).
    pub const fn lh_default() -> Self {
        Self {
            warn_secs: 3_600.0,
            critical_secs: 21_600.0,
            offline_secs: 172_800.0,
        }
    }
}

/// Per-band and fallback latency severity threshold configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ThresholdsConfig {
    pub default: BandThresholds,
    pub bands: BTreeMap<String, BandThresholds>,
}

impl Default for ThresholdsConfig {
    fn default() -> Self {
        let mut bands = BTreeMap::new();
        bands.insert("LH".to_string(), BandThresholds::lh_default());
        Self {
            default: BandThresholds::standard_default(),
            bands,
        }
    }
}

impl ThresholdsConfig {
    /// Resolve thresholds for a channel band code (`"HH"`, `"BH"`, `"LH"`, etc.).
    pub fn for_band(&self, band: &str) -> BandThresholds {
        self.bands.get(band).copied().unwrap_or(self.default)
    }
}

/// Upstream SeedLink or shared-memory ingestion target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TargetConfig {
    pub name: String,
    /// `"slink://host:port"`, `"slinks://host:port"`, `"shm:///path"`, or `"auto"`.
    pub endpoint: String,
    /// Optional local `shm://` ringbuffer path used when `endpoint = "auto"`.
    pub shm_path: Option<String>,
    /// Optional SeedLink fallback/INFO URL used when `endpoint = "auto"` or `shm://`.
    pub seedlink_url: Option<String>,
    /// Station filter patterns (`NET_STA`, `NET_*`, or `*`). Empty defaults to `["*"]`.
    pub stations: Vec<String>,
    /// Optional SeedLink stream selectors. Empty subscribes to all streams.
    pub selectors: Vec<String>,
    /// Enable continuous live waveform header streaming in addition to periodic INFO polling.
    pub live_stream: bool,
    /// Optional logical target group for `/api/v1/stations?group=...` filtering.
    pub group: Option<String>,
    /// Optional SeedLink v4 USERPASS username.
    pub username: Option<String>,
    /// Optional SeedLink v4 USERPASS password.
    pub password: Option<String>,
    /// Optional SeedLink v4 JWT token.
    pub jwt: Option<String>,
    /// Optional PEM CA certificate path for `slinks://`.
    pub ca_cert: Option<String>,
    /// Optional TLS SNI server name override.
    pub tls_server_name: Option<String>,
}

impl Default for TargetConfig {
    fn default() -> Self {
        Self {
            name: "default".to_string(),
            endpoint: "slink://127.0.0.1:18000".to_string(),
            shm_path: None,
            seedlink_url: None,
            stations: vec!["*".to_string()],
            selectors: Vec::new(),
            live_stream: false,
            group: None,
            username: None,
            password: None,
            jwt: None,
            ca_cert: None,
            tls_server_name: None,
        }
    }
}

impl TargetConfig {
    /// Effective station patterns (defaults to `["*"]` so all upstream stations are fetched).
    pub fn effective_stations(&self) -> &[String] {
        if self.stations.is_empty() {
            std::slice::from_ref(default_wildcard_station())
        } else {
            &self.stations
        }
    }
}

fn default_wildcard_station() -> &'static String {
    static WILD: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    WILD.get_or_init(|| "*".to_string())
}
