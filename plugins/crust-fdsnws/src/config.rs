use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use axum::http::HeaderMap;
use axum::http::header::HOST;
pub use crust_auth::{AuthConfig, DigestAlgorithm, UserPassEntry};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Maximum URI length mandated by FDSN Web Service Specification Commonalities v1.2.
pub const FDSN_MAX_URI_BYTES: usize = 2000;

/// Configuration validation errors for `crust-fdsnws`.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConfigValidationError {
    #[error("at least one of [http].enabled or [tls].enabled must be true")]
    NoListenerEnabled,

    #[error("invalid {field} address '{value}': {reason}")]
    InvalidBindAddress {
        field: &'static str,
        value: String,
        reason: String,
    },

    #[error("[tls].enabled is true but {field} is empty")]
    MissingTlsField { field: &'static str },

    #[error("invalid [http].public_base_url '{value}': {reason}")]
    InvalidPublicBaseUrl { value: String, reason: String },

    #[error("invalid [http].trusted_proxies entry '{value}': {reason}")]
    InvalidTrustedProxy { value: String, reason: String },

    #[error("invalid [[archives]] entry #{index}: {reason}")]
    InvalidArchive { index: usize, reason: String },

    #[error("invalid [limits].{field}: {reason}")]
    InvalidLimit { field: &'static str, reason: String },

    #[error("invalid [index].{field}: {reason}")]
    InvalidIndex { field: &'static str, reason: String },

    #[error("invalid [auth].{field}: {reason}")]
    InvalidAuth { field: &'static str, reason: String },
}

/// Top-level `crust-fdsnws` configuration deserialized from CrustComP 6-layer TOML.
///
/// Unknown top-level tables from `etc/global.toml` (`[node]`, `[cluster]`, etc.) are
/// intentionally ignored so global CrustComP settings never break plugin deserialization.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FdsnwsConfig {
    pub logging: LoggingConfig,
    pub http: HttpConfig,
    pub tls: TlsConfig,
    pub services: ServicesConfig,
    pub archives: Vec<ArchiveConfig>,
    pub index: IndexConfig,
    pub realtime: RealtimeConfig,
    pub inventory: InventoryConfig,
    pub events: EventsConfig,
    pub auth: AuthConfig,
    pub limits: LimitsConfig,
    pub metrics: MetricsConfig,
}

impl Default for FdsnwsConfig {
    fn default() -> Self {
        Self {
            logging: LoggingConfig::default(),
            http: HttpConfig::default(),
            tls: TlsConfig::default(),
            services: ServicesConfig::default(),
            archives: vec![ArchiveConfig::default()],
            index: IndexConfig::default(),
            realtime: RealtimeConfig::default(),
            inventory: InventoryConfig::default(),
            events: EventsConfig::default(),
            auth: AuthConfig::default(),
            limits: LimitsConfig::default(),
            metrics: MetricsConfig::default(),
        }
    }
}

impl FdsnwsConfig {
    /// Validate configuration bounds and cross-field invariants.
    pub fn validate(&self) -> Result<(), ConfigValidationError> {
        if !self.http.enabled && !self.tls.enabled {
            return Err(ConfigValidationError::NoListenerEnabled);
        }

        if self.http.enabled {
            validate_socket_addr("http.bind", &self.http.bind)?;
        }

        if self.tls.enabled {
            validate_socket_addr("tls.bind", &self.tls.bind)?;
            if self.tls.cert_path.trim().is_empty() {
                return Err(ConfigValidationError::MissingTlsField {
                    field: "tls.cert_path",
                });
            }
            if self.tls.key_path.trim().is_empty() {
                return Err(ConfigValidationError::MissingTlsField {
                    field: "tls.key_path",
                });
            }
        }

        if !self.http.public_base_url.trim().is_empty() {
            validate_public_base_url(&self.http.public_base_url)?;
        }

        for entry in &self.http.trusted_proxies {
            IpNet::parse(entry).map_err(|reason| ConfigValidationError::InvalidTrustedProxy {
                value: entry.clone(),
                reason,
            })?;
        }

        for (index, archive) in self.archives.iter().enumerate() {
            let layout = archive.layout.trim().to_ascii_lowercase();
            match layout.as_str() {
                "sds" | "bud" | "dlog" => {}
                "custom" => {
                    if archive.template.trim().is_empty() {
                        return Err(ConfigValidationError::InvalidArchive {
                            index,
                            reason: "custom layout requires non-empty template".to_string(),
                        });
                    }
                }
                other => {
                    return Err(ConfigValidationError::InvalidArchive {
                        index,
                        reason: format!(
                            "unsupported archive layout '{other}' (expected sds, bud, dlog, or custom)"
                        ),
                    });
                }
            }
            if archive.path.trim().is_empty() {
                return Err(ConfigValidationError::InvalidArchive {
                    index,
                    reason: "archive path must not be empty".to_string(),
                });
            }
        }

        if self.limits.max_uri_bytes == 0 || self.limits.max_uri_bytes > FDSN_MAX_URI_BYTES {
            return Err(ConfigValidationError::InvalidLimit {
                field: "max_uri_bytes",
                reason: format!("must be in 1..={FDSN_MAX_URI_BYTES}"),
            });
        }
        if self.limits.max_post_body_bytes == 0 {
            return Err(ConfigValidationError::InvalidLimit {
                field: "max_post_body_bytes",
                reason: "must be >= 1".to_string(),
            });
        }
        if self.limits.dataselect_max_post_lines == 0 {
            return Err(ConfigValidationError::InvalidLimit {
                field: "dataselect_max_post_lines",
                reason: "must be >= 1".to_string(),
            });
        }
        if self.limits.dataselect_max_bytes == 0 {
            return Err(ConfigValidationError::InvalidLimit {
                field: "dataselect_max_bytes",
                reason: "must be >= 1".to_string(),
            });
        }
        if self.limits.dataselect_stream_chunk_bytes < 512 {
            return Err(ConfigValidationError::InvalidLimit {
                field: "dataselect_stream_chunk_bytes",
                reason: "must be >= 512".to_string(),
            });
        }
        if self.limits.max_concurrent_dataselect == 0 {
            return Err(ConfigValidationError::InvalidLimit {
                field: "max_concurrent_dataselect",
                reason: "must be >= 1".to_string(),
            });
        }
        if self.limits.max_concurrent_station == 0 {
            return Err(ConfigValidationError::InvalidLimit {
                field: "max_concurrent_station",
                reason: "must be >= 1".to_string(),
            });
        }

        if self.index.subindex_secs == 0 {
            return Err(ConfigValidationError::InvalidIndex {
                field: "subindex_secs",
                reason: "must be >= 1".to_string(),
            });
        }
        if self.index.read_pool_size == 0 {
            return Err(ConfigValidationError::InvalidIndex {
                field: "read_pool_size",
                reason: "must be >= 1".to_string(),
            });
        }

        for (field, value) in [
            ("watch_debounce_ms", self.index.watch_debounce_ms),
            ("watch_flush_max_ms", self.index.watch_flush_max_ms),
            ("batch_max_files", self.index.batch_max_files as u64),
        ] {
            if value == 0 {
                return Err(ConfigValidationError::InvalidIndex {
                    field,
                    reason: "must be >= 1".to_string(),
                });
            }
        }

        // Half the 60 s query-visible lag budget: a flush dispatched at the cap still has to commit
        // and publish, possibly behind another writer.
        if self.index.watch_flush_max_ms > 30_000 {
            return Err(ConfigValidationError::InvalidIndex {
                field: "watch_flush_max_ms",
                reason: "must be <= 30000".to_string(),
            });
        }

        if self.index.sqlite_wal_autocheckpoint().is_none() {
            return Err(ConfigValidationError::InvalidIndex {
                field: "wal_autocheckpoint_pages",
                reason: "must be in 1..=2147483647".to_string(),
            });
        }
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&self.index.watch_queue_capacity) {
            return Err(ConfigValidationError::InvalidIndex {
                field: "watch_queue_capacity",
                reason: format!("must be in 1..={}", tokio::sync::Semaphore::MAX_PERMITS),
            });
        }

        if self.auth.eida_auth_enabled {
            if self.auth.eida_hmac_secret.trim().is_empty()
                && self.auth.eida_hmac_secret_env.trim().is_empty()
            {
                return Err(ConfigValidationError::InvalidAuth {
                    field: "eida_hmac_secret",
                    reason: "must be non-empty (or set eida_hmac_secret_env) when eida_auth_enabled is true".to_string(),
                });
            }
            if self.auth.eida_token_ttl_secs == 0 {
                return Err(ConfigValidationError::InvalidAuth {
                    field: "eida_token_ttl_secs",
                    reason: "must be >= 1".to_string(),
                });
            }
        }
        if self.auth.jwt_jwks_update_min_secs > self.auth.jwt_jwks_update_max_secs {
            return Err(ConfigValidationError::InvalidAuth {
                field: "jwt_jwks_update_min_secs",
                reason: "must be <= jwt_jwks_update_max_secs".to_string(),
            });
        }

        Ok(())
    }
}

fn validate_socket_addr(field: &'static str, raw: &str) -> Result<(), ConfigValidationError> {
    raw.trim().parse::<SocketAddr>().map(|_| ()).map_err(|e| {
        ConfigValidationError::InvalidBindAddress {
            field,
            value: raw.to_string(),
            reason: e.to_string(),
        }
    })
}

fn validate_public_base_url(raw: &str) -> Result<(), ConfigValidationError> {
    let trimmed = raw.trim();
    let rest = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .ok_or_else(|| ConfigValidationError::InvalidPublicBaseUrl {
            value: raw.to_string(),
            reason: "must start with http:// or https://".to_string(),
        })?;
    if rest.is_empty() || rest.starts_with('/') {
        return Err(ConfigValidationError::InvalidPublicBaseUrl {
            value: raw.to_string(),
            reason: "missing host component".to_string(),
        });
    }
    if trimmed.chars().any(char::is_whitespace) {
        return Err(ConfigValidationError::InvalidPublicBaseUrl {
            value: raw.to_string(),
            reason: "must not contain whitespace".to_string(),
        });
    }
    Ok(())
}

/// `[logging]` section.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: String,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
        }
    }
}

/// `[http]` listener and proxy/CORS configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HttpConfig {
    pub enabled: bool,
    pub bind: String,
    pub public_base_url: String,
    pub trust_proxy_headers: bool,
    pub trusted_proxies: Vec<String>,
    pub cors_allowed_origins: Vec<String>,
    pub compression_enabled: bool,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: "127.0.0.1:8080".to_string(),
            public_base_url: String::new(),
            trust_proxy_headers: false,
            trusted_proxies: vec!["127.0.0.1/32".to_string(), "::1/128".to_string()],
            cors_allowed_origins: Vec::new(),
            compression_enabled: true,
        }
    }
}

impl HttpConfig {
    /// Parse `trusted_proxies` into structured [`IpNet`] matchers.
    pub fn parsed_trusted_proxies(&self) -> Vec<IpNet> {
        self.trusted_proxies
            .iter()
            .filter_map(|entry| IpNet::parse(entry).ok())
            .collect()
    }

    /// Resolve the canonical public base URL for WADL `<resources base>`, OpenAPI server URL,
    /// and FDSN error pages.
    ///
    /// Precedence (ADR-0007):
    /// 1. Non-empty `public_base_url` (with trailing slash stripped).
    /// 2. Trusted `X-Forwarded-Proto` + `X-Forwarded-Host` (ONLY when `trust_proxy_headers = true`
    ///    and `peer_ip` matches `trusted_proxies`).
    /// 3. Listener scheme (`http` or `https`) + `Host` header (or listener socket address fallback).
    pub fn resolve_public_base_url(
        &self,
        listener_scheme: &str,
        listener_addr: SocketAddr,
        peer_ip: Option<IpAddr>,
        headers: &HeaderMap,
    ) -> String {
        let configured = self.public_base_url.trim().trim_end_matches('/');
        if !configured.is_empty() {
            return configured.to_string();
        }

        let trusted_peer = self.trust_proxy_headers
            && peer_ip.is_some_and(|ip| {
                self.parsed_trusted_proxies()
                    .iter()
                    .any(|net| net.contains(ip))
            });

        let scheme = if trusted_peer {
            first_header_token(headers, "x-forwarded-proto")
                .and_then(normalize_scheme)
                .unwrap_or(listener_scheme)
        } else {
            listener_scheme
        };

        let host_from_proxy = if trusted_peer {
            first_header_token(headers, "x-forwarded-host").and_then(sanitize_host)
        } else {
            None
        };

        let host = host_from_proxy
            .or_else(|| {
                headers
                    .get(HOST)
                    .and_then(|v| v.to_str().ok())
                    .and_then(sanitize_host)
            })
            .unwrap_or_else(|| listener_addr.to_string());

        format!("{scheme}://{host}")
    }
}

fn first_header_token<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn normalize_scheme(raw: &str) -> Option<&'static str> {
    if raw.eq_ignore_ascii_case("https") {
        Some("https")
    } else if raw.eq_ignore_ascii_case("http") {
        Some("http")
    } else {
        None
    }
}

fn sanitize_host(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b == b'/' || b == b'\\' || b < 0x20 || b == 0x7f)
    {
        return None;
    }
    Some(trimmed.to_string())
}

/// `[tls]` independent HTTPS listener configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TlsConfig {
    pub enabled: bool,
    pub bind: String,
    pub cert_path: String,
    pub key_path: String,
    pub http2: bool,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: "127.0.0.1:8443".to_string(),
            cert_path: String::new(),
            key_path: String::new(),
            http2: true,
        }
    }
}

/// `[services]` service enablement and protocol feature flags.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ServicesConfig {
    pub dataselect: bool,
    pub station: bool,
    pub event: bool,
    pub availability: bool,
    pub ext_availability_alias: bool,
    pub allow_miniseed3: bool,
    pub event_geojson: bool,
    pub station_includerestricted_default: bool,
    pub availability_includerestricted_default: bool,
    pub agency_id: String,
    pub source: String,
}

impl Default for ServicesConfig {
    fn default() -> Self {
        Self {
            dataselect: true,
            station: true,
            event: true,
            availability: true,
            ext_availability_alias: true,
            allow_miniseed3: false,
            event_geojson: false,
            station_includerestricted_default: false,
            availability_includerestricted_default: false,
            agency_id: "CrustComP".to_string(),
            source: "SeedCrust".to_string(),
        }
    }
}

/// `[[archives]]` entry matching `crustarc`'s `Archive Layout` configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ArchiveConfig {
    pub name: String,
    pub layout: String,
    pub path: String,
    pub template: String,
}

impl Default for ArchiveConfig {
    fn default() -> Self {
        Self {
            name: "default".to_string(),
            layout: "sds".to_string(),
            path: "var/data/archive".to_string(),
            template: String::new(),
        }
    }
}

/// `[index]` pluggable `AvailabilityIndexDriver` SQL database settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct IndexConfig {
    pub database_url: String,
    pub subindex_secs: u64,
    pub sweep_interval_secs: u64,
    pub watch_enabled: bool,
    pub read_pool_size: u32,
    pub span_cache_max_rows: usize,
    pub span_cache_external_backends: bool,
    /// Watcher quiet period before a flush.
    pub watch_debounce_ms: u64,
    /// Dispatch cap for a pending watcher flush.
    pub watch_flush_max_ms: u64,
    /// Maximum paths in the watcher queue and in the pending flush.
    pub watch_queue_capacity: usize,
    /// Files per commit in watcher flushes and scans.
    pub batch_max_files: usize,
    /// Planned `sections` plus `spans` rows per commit; `0` disables the row cap.
    pub batch_max_sections_and_spans: usize,
    /// Pause between commits of the startup and reload scans; `0` disables it.
    pub scan_pause_ms: u64,
    /// SQLite `wal_autocheckpoint`, in pages.
    pub wal_autocheckpoint_pages: u32,
}

impl IndexConfig {
    pub(crate) fn sqlite_wal_autocheckpoint(&self) -> Option<i32> {
        i32::try_from(self.wal_autocheckpoint_pages)
            .ok()
            .filter(|&pages| pages > 0)
    }
}

impl Default for IndexConfig {
    fn default() -> Self {
        Self {
            database_url: "sqlite://var/data/crust-fdsnws/availability.db".to_string(),
            subindex_secs: 3600,
            sweep_interval_secs: 60,
            watch_enabled: true,
            read_pool_size: 8,
            span_cache_max_rows: 250_000,
            span_cache_external_backends: false,
            watch_debounce_ms: 2_000,
            watch_flush_max_ms: 30_000,
            watch_queue_capacity: 8192,
            batch_max_files: 512,
            batch_max_sections_and_spans: 16_384,
            scan_pause_ms: 50,
            wal_autocheckpoint_pages: 10_000,
        }
    }
}

/// `[realtime]` `RecordStream` configuration for `Hot-Cold Stitching`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RealtimeConfig {
    pub enabled: bool,
    pub source: String,
    pub shm_path: String,
    pub seedlink_url: String,
    pub realtime_gap_secs: u64,
    pub hot_cache_secs: u64,
    pub io_timeout_secs: u64,
    pub tls_ca_file: String,
    pub tls_server_name: String,
}

impl Default for RealtimeConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            source: "auto".to_string(),
            shm_path: "var/run/seedcrust-waveforms.shm".to_string(),
            seedlink_url: "slink://127.0.0.1:18000".to_string(),
            realtime_gap_secs: 0,
            hot_cache_secs: 0,
            io_timeout_secs: 15,
            tls_ca_file: String::new(),
            tls_server_name: String::new(),
        }
    }
}

/// `[inventory]` `StationCache` and `$CRUSTCOMP_ROOT/etc/inventory/` settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct InventoryConfig {
    pub inventory_dir: String,
    pub cache_path: String,
    pub coordinate_precision: u8,
    pub watch_enabled: bool,
    pub conditional_requests: bool,
}

impl Default for InventoryConfig {
    fn default() -> Self {
        Self {
            inventory_dir: "etc/inventory".to_string(),
            cache_path: "var/cache/crust-fdsnws/station-cache.rkyv".to_string(),
            coordinate_precision: 0,
            watch_enabled: true,
            conditional_requests: true,
        }
    }
}

/// `[events]` `EventDriver` SQL catalog and QuakeML 1.2 ingestion settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct EventsConfig {
    pub database_url: String,
    pub quakeml_dir: String,
    pub sweep_interval_secs: u64,
    pub watch_enabled: bool,
    pub hide_comments: bool,
    pub hide_station_magnitudes: bool,
    pub default_catalog: String,
    pub default_contributor: String,
}

impl Default for EventsConfig {
    fn default() -> Self {
        Self {
            database_url: "sqlite://var/data/crust-fdsnws/events.db".to_string(),
            quakeml_dir: "var/data/crust-fdsnws/quakeml".to_string(),
            sweep_interval_secs: 60,
            watch_enabled: true,
            hide_comments: false,
            hide_station_magnitudes: true,
            default_catalog: String::new(),
            default_contributor: String::new(),
        }
    }
}

/// `[limits]` HTTP, POST, streaming, and backpressure ceilings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LimitsConfig {
    pub max_uri_bytes: usize,
    pub max_post_body_bytes: usize,
    pub dataselect_max_post_lines: usize,
    pub dataselect_max_bytes: u64,
    pub dataselect_stream_chunk_bytes: usize,
    pub max_concurrent_dataselect: usize,
    pub max_concurrent_station: usize,
    pub retry_after_secs: u64,
    pub station_max_objects: usize,
    pub event_max_results: usize,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_uri_bytes: FDSN_MAX_URI_BYTES,
            max_post_body_bytes: 2 * 1024 * 1024,
            dataselect_max_post_lines: 10_000,
            dataselect_max_bytes: 512 * 1024 * 1024,
            dataselect_stream_chunk_bytes: 65_536,
            max_concurrent_dataselect: 32,
            max_concurrent_station: 8,
            retry_after_secs: 5,
            station_max_objects: 1_000_000,
            event_max_results: 100_000,
        }
    }
}

/// `[metrics]` opt-in Prometheus exposition configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct MetricsConfig {
    pub prometheus_enabled: bool,
}

/// Parsed IPv4 or IPv6 address/CIDR matcher for `[http].trusted_proxies`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpNet {
    V4 { network: u32, mask: u32 },
    V6 { network: u128, mask: u128 },
}

impl IpNet {
    /// Parse a bare IP (`"127.0.0.1"`, `"::1"`) or CIDR (`"10.0.0.0/8"`, `"fd00::/8"`).
    pub fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("empty IP/CIDR entry".to_string());
        }
        let (addr_str, prefix_opt) = match trimmed.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (trimmed, None),
        };
        let ip: IpAddr = addr_str
            .parse()
            .map_err(|e| format!("invalid IP address '{addr_str}': {e}"))?;

        match ip {
            IpAddr::V4(v4) => {
                let prefix = match prefix_opt {
                    Some(p) => p
                        .parse::<u8>()
                        .map_err(|e| format!("invalid IPv4 prefix '{p}': {e}"))?,
                    None => 32,
                };
                if prefix > 32 {
                    return Err(format!("IPv4 prefix /{prefix} exceeds 32"));
                }
                let mask = if prefix == 0 {
                    0u32
                } else {
                    u32::MAX << (32 - prefix)
                };
                Ok(Self::V4 {
                    network: u32::from(v4) & mask,
                    mask,
                })
            }
            IpAddr::V6(v6) => {
                let prefix = match prefix_opt {
                    Some(p) => p
                        .parse::<u8>()
                        .map_err(|e| format!("invalid IPv6 prefix '{p}': {e}"))?,
                    None => 128,
                };
                if prefix > 128 {
                    return Err(format!("IPv6 prefix /{prefix} exceeds 128"));
                }
                let mask = if prefix == 0 {
                    0u128
                } else {
                    u128::MAX << (128 - prefix)
                };
                Ok(Self::V6 {
                    network: u128::from(v6) & mask,
                    mask,
                })
            }
        }
    }

    /// Return `true` when `ip` falls within this IP/CIDR block.
    ///
    /// IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) are also matched against IPv4 CIDRs.
    pub fn contains(&self, ip: IpAddr) -> bool {
        match (*self, ip) {
            (Self::V4 { network, mask }, IpAddr::V4(v4)) => (u32::from(v4) & mask) == network,
            (Self::V4 { network, mask }, IpAddr::V6(v6)) => {
                if let Some(mapped) = ipv4_mapped(v6) {
                    (u32::from(mapped) & mask) == network
                } else {
                    false
                }
            }
            (Self::V6 { network, mask }, IpAddr::V6(v6)) => (u128::from(v6) & mask) == network,
            (Self::V6 { .. }, IpAddr::V4(_)) => false,
        }
    }
}

fn ipv4_mapped(v6: Ipv6Addr) -> Option<Ipv4Addr> {
    v6.to_ipv4_mapped()
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

    use axum::http::HeaderMap;
    use axum::http::header::{HOST, HeaderName, HeaderValue};
    use crust_config::{CrustRoot, ResolveRequest, init_root, resolve_config};
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn defaults_toml_deserializes_and_validates_cleanly() {
        let raw = include_str!("../defaults.toml");
        let cfg: FdsnwsConfig = toml::from_str(raw).expect("defaults.toml parses");
        assert!(cfg.http.enabled);
        assert_eq!(cfg.http.bind, "127.0.0.1:8080");
        assert!(!cfg.tls.enabled);
        assert_eq!(cfg.tls.bind, "127.0.0.1:8443");
        assert!(cfg.tls.http2);
        assert_eq!(cfg.archives.len(), 1);
        assert_eq!(cfg.archives[0].layout, "sds");
        assert_eq!(cfg.archives[0].path, "var/data/archive");
        assert_eq!(
            cfg.index.database_url,
            "sqlite://var/data/crust-fdsnws/availability.db"
        );
        assert_eq!(
            cfg.events.database_url,
            "sqlite://var/data/crust-fdsnws/events.db"
        );
        assert!(!cfg.metrics.prometheus_enabled);
        // The first scan is throttled out of the box, in the shipped file and in code.
        assert_eq!(cfg.index.scan_pause_ms, 50);
        assert_eq!(IndexConfig::default().scan_pause_ms, 50);
        cfg.validate().expect("defaults.toml validates");
    }

    #[test]
    fn watch_flush_max_ms_is_capped_at_the_index_lag_budget() {
        let mut cfg = FdsnwsConfig::default();
        cfg.index.watch_flush_max_ms = 30_000;
        cfg.validate().expect("30 s is allowed");
        cfg.index.watch_flush_max_ms = 30_001;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("watch_flush_max_ms"), "{err}");
    }

    #[test]
    fn six_layer_crust_config_ignores_unknown_global_tables() {
        let dir = TempDir::new().unwrap();
        let root = CrustRoot::from_path(dir.path()).unwrap();
        init_root(&root).unwrap();

        fs::write(
            root.global_config_path(),
            r#"
[node]
id = "node-01"
region = "eu-central"

[custom_global]
answer = 42

[logging]
level = "debug"
"#,
        )
        .unwrap();

        fs::create_dir_all(root.plugins_dir().join("crust-fdsnws")).unwrap();
        fs::write(
            root.plugin_defaults_path("crust-fdsnws"),
            include_str!("../defaults.toml"),
        )
        .unwrap();
        fs::write(
            root.plugin_override_path("crust-fdsnws"),
            r#"
[http]
public_base_url = "https://fdsn.example.org/"

[metrics]
prometheus_enabled = true
"#,
        )
        .unwrap();

        let resolved = resolve_config(&root, &ResolveRequest::new("crust-fdsnws")).unwrap();
        let cfg: FdsnwsConfig = resolved.deserialize().expect("6-layer deserialize");
        cfg.validate().expect("validated config");
        assert_eq!(cfg.logging.level, "debug");
        assert_eq!(cfg.http.public_base_url, "https://fdsn.example.org/");
        assert!(cfg.metrics.prometheus_enabled);
        assert_eq!(cfg.limits.max_concurrent_station, 8);
    }

    #[test]
    fn validation_catches_invalid_bounds_and_tls_requirements() {
        let mut cfg = FdsnwsConfig::default();
        assert_eq!(cfg.limits.max_concurrent_station, 8);
        cfg.limits.max_concurrent_station = 0;
        assert!(matches!(
            cfg.validate(),
            Err(ConfigValidationError::InvalidLimit {
                field: "max_concurrent_station",
                ..
            })
        ));

        let mut cfg = FdsnwsConfig::default();
        cfg.http.enabled = false;
        cfg.tls.enabled = false;
        assert_eq!(
            cfg.validate(),
            Err(ConfigValidationError::NoListenerEnabled)
        );

        let mut cfg = FdsnwsConfig::default();
        cfg.tls.enabled = true;
        assert!(matches!(
            cfg.validate(),
            Err(ConfigValidationError::MissingTlsField {
                field: "tls.cert_path"
            })
        ));

        let mut cfg = FdsnwsConfig::default();
        cfg.limits.max_uri_bytes = 2001;
        assert!(matches!(
            cfg.validate(),
            Err(ConfigValidationError::InvalidLimit {
                field: "max_uri_bytes",
                ..
            })
        ));

        let mut cfg = FdsnwsConfig::default();
        cfg.http.trusted_proxies = vec!["10.0.0.0/33".to_string()];
        assert!(matches!(
            cfg.validate(),
            Err(ConfigValidationError::InvalidTrustedProxy { .. })
        ));

        let mut cfg = FdsnwsConfig::default();
        cfg.auth.eida_auth_enabled = true;
        assert!(matches!(
            cfg.validate(),
            Err(ConfigValidationError::InvalidAuth {
                field: "eida_hmac_secret",
                ..
            })
        ));
    }

    #[test]
    fn ip_net_cidr_matching_covers_v4_v6_and_v4_mapped() {
        let v4 = IpNet::parse("10.20.0.0/16").unwrap();
        assert!(v4.contains(IpAddr::V4(Ipv4Addr::new(10, 20, 5, 1))));
        assert!(!v4.contains(IpAddr::V4(Ipv4Addr::new(10, 21, 0, 1))));
        let mapped: Ipv6Addr = "::ffff:10.20.1.2".parse().unwrap();
        assert!(v4.contains(IpAddr::V6(mapped)));

        let v6 = IpNet::parse("fd00:1234::/32").unwrap();
        assert!(v6.contains("fd00:1234::abcd".parse().unwrap()));
        assert!(!v6.contains("fd00:1235::1".parse().unwrap()));

        let host_only = IpNet::parse("127.0.0.1").unwrap();
        assert!(host_only.contains(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(!host_only.contains(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))));
    }

    #[test]
    fn public_base_url_precedence_honors_config_then_trusted_proxy_then_host() {
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("internal.local:8080"));
        headers.insert(
            HeaderName::from_static("x-forwarded-proto"),
            HeaderValue::from_static("https"),
        );
        headers.insert(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("proxy.example.org"),
        );

        // 1. Explicit public_base_url always wins (trailing slash stripped).
        let cfg = HttpConfig {
            public_base_url: "https://canonical.example.org/".to_string(),
            trust_proxy_headers: true,
            trusted_proxies: vec!["127.0.0.1/32".to_string()],
            ..HttpConfig::default()
        };
        assert_eq!(
            cfg.resolve_public_base_url("http", addr, Some(addr.ip()), &headers),
            "https://canonical.example.org"
        );

        // 2. Trusted proxy headers win when public_base_url is empty, trust_proxy_headers=true,
        //    and peer IP matches trusted_proxies.
        let cfg = HttpConfig {
            public_base_url: String::new(),
            trust_proxy_headers: true,
            trusted_proxies: vec!["10.0.0.0/8".to_string()],
            ..HttpConfig::default()
        };
        assert_eq!(
            cfg.resolve_public_base_url(
                "http",
                addr,
                Some(IpAddr::V4(Ipv4Addr::new(10, 1, 2, 3))),
                &headers
            ),
            "https://proxy.example.org"
        );

        // 3. Untrusted peer IP MUST ignore X-Forwarded-* headers.
        assert_eq!(
            cfg.resolve_public_base_url(
                "http",
                addr,
                Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 5))),
                &headers
            ),
            "http://internal.local:8080"
        );

        // 4. trust_proxy_headers=false MUST ignore X-Forwarded-* even from loopback.
        let cfg_no_trust = HttpConfig {
            trust_proxy_headers: false,
            trusted_proxies: vec!["127.0.0.1/32".to_string()],
            ..HttpConfig::default()
        };
        assert_eq!(
            cfg_no_trust.resolve_public_base_url("https", addr, Some(addr.ip()), &headers),
            "https://internal.local:8080"
        );

        // 5. Missing Host header falls back to listener socket address.
        let empty_headers = HeaderMap::new();
        assert_eq!(
            cfg_no_trust.resolve_public_base_url("http", addr, Some(addr.ip()), &empty_headers),
            "http://127.0.0.1:8080"
        );
    }
}
