use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crust_config::{CrustRoot, ResolvedConfig, StationId};
use crust_ipc::resolve_shm_uri;
use crust_plugin_sdk::PluginContext;
use crust_recordstream::{
    BackoffPolicy, RecordStreamConfig, SeedLinkEndpoint, StateFileFormat, StreamEndpoint,
    TlsClientOptions, parse_stream_uri,
};
use crust_slink_proto::{AuthCredentials, StreamConfig};
use serde::Deserialize;
use tracing::warn;

use crate::archive::{
    ArchiveLayout, ArchiveTarget, DEFAULT_BUFFER_BLOCKS, DEFAULT_IDLE_TIMEOUT_SECS,
    OverlapFilterConfig,
};
use crate::error::CrustArcError;

/// Default network reconnect delay in seconds (`-nd 30`).
pub const DEFAULT_RECONNECT_DELAY_SECS: u64 = 30;
/// Default network I/O timeout in seconds (`-nt 600`).
pub const DEFAULT_NETWORK_TIMEOUT_SECS: u64 = 600;
/// Default periodic State File interval in packets in daemon mode.
pub const DEFAULT_STATE_INTERVAL: u64 = 2000;
/// Reader -> writer queue depth: ~110 s at the observed 1,200 rec/s, <= ~90 MiB when full.
pub const DEFAULT_QUEUE_RECORDS: usize = 131_072;
/// Default wall-clock sync/checkpoint ceiling in seconds while streaming (`0` disables).
pub const DEFAULT_SYNC_INTERVAL_SECS: u64 = 10;
/// Default wall-clock quiet period in seconds before flushing tail buffers and saving state (`0` disables).
pub const DEFAULT_IDLE_FLUSH_SECS: u64 = 2;
/// Default UTC calendar-day archive retention (`0` = unlimited/disabled).
pub const DEFAULT_RETENTION_DAYS: u64 = 0;
/// Default periodic purge sweep cadence in seconds when retention is enabled.
pub const DEFAULT_PURGE_INTERVAL_SECS: u64 = 3600;

/// Archive write-sync durability mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncMode {
    /// Flush RAM buffers to OS page cache on `state_interval`; run 3-phase `fdatasync` + atomic
    /// State File checkpoint on `sync_interval_secs`, `idle_flush_secs`, reload, and shutdown.
    /// Preserves strict power-loss ordering (`state_file` never advances ahead of synced archive FDs)
    /// while eliminating sub-block `fdatasync` write amplification even when `state_interval` is small.
    #[default]
    Periodic,
    /// Run 3-phase `fdatasync` + atomic State File checkpoint on every `state_interval` trigger
    /// as well as wall-clock timers and shutdown.
    Strict,
    /// `slarchive` parity: flush RAM buffers to OS page cache + save State File without per-FD
    /// `fdatasync` during streaming; sync cleanly on reload and shutdown.
    Buffered,
}

impl SyncMode {
    pub fn parse(raw: &str) -> Result<Self, CrustArcError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "periodic" => Ok(Self::Periodic),
            "strict" => Ok(Self::Strict),
            "buffered" => Ok(Self::Buffered),
            other => Err(CrustArcError::Config(format!(
                "unknown sync_mode '{other}' (expected 'periodic', 'strict', or 'buffered')"
            ))),
        }
    }
}

/// Signature verification mode (`-Cs`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SignatureMode {
    #[default]
    Ignore,
}

impl SignatureMode {
    pub fn parse(raw: &str) -> Result<Self, CrustArcError> {
        match raw.to_ascii_lowercase().as_str() {
            "ignore" => Ok(Self::Ignore),
            "warn" | "warning" | "skip" => Err(CrustArcError::UnsupportedSignatureCheck {
                mode: raw.to_string(),
            }),
            _ => Err(CrustArcError::InvalidArgument(format!(
                "unknown -Cs signature mode '{raw}' (expected ignore, warning, or skip)"
            ))),
        }
    }
}

/// TOML archive entry under `[[archives]]` in CrustComP configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct ArchiveEntryToml {
    pub layout: ArchiveLayout,
    pub path: String,
    #[serde(default)]
    pub retention_days: Option<u64>,
}

/// Layered CrustComP TOML configuration model for `crustarc` (`defaults.toml` + overrides).
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct CrustArcTomlConfig {
    pub source: String,
    pub shm_path: String,
    pub seedlink_url: String,
    pub auth: Option<String>,
    pub tls_ca_file: Option<String>,
    pub tls_ca_dir: Option<String>,
    pub tls_server_name: Option<String>,
    pub state_file: Option<String>,
    pub state_format: String,
    pub state_interval: u64,
    pub sync_mode: String,
    pub sync_interval_secs: u64,
    pub idle_flush_secs: u64,
    pub buffer_blocks: usize,
    pub idle_timeout_secs: i64,
    pub max_open_files: Option<usize>,
    pub queue_records: usize,
    pub network_timeout_secs: u64,
    pub reconnect_delay_secs: u64,
    pub keepalive_secs: u64,
    pub dialup: bool,
    pub batch_mode: bool,
    pub initial_overlap_secs: Option<i64>,
    pub continuous_overlap_secs: Option<i64>,
    pub selectors: String,
    pub streams: Vec<String>,
    pub signature_mode: String,
    pub retention_days: u64,
    pub purge_interval_secs: u64,
    pub archives: Vec<ArchiveEntryToml>,
}

impl Default for CrustArcTomlConfig {
    fn default() -> Self {
        Self {
            source: "auto".to_string(),
            shm_path: String::new(),
            seedlink_url: "slink://127.0.0.1:18000".to_string(),
            auth: None,
            tls_ca_file: None,
            tls_ca_dir: None,
            tls_server_name: None,
            state_file: Some("var/data/crustarc/crustarc.state".to_string()),
            state_format: "v2".to_string(),
            state_interval: DEFAULT_STATE_INTERVAL,
            sync_mode: "periodic".to_string(),
            sync_interval_secs: DEFAULT_SYNC_INTERVAL_SECS,
            idle_flush_secs: DEFAULT_IDLE_FLUSH_SECS,
            buffer_blocks: DEFAULT_BUFFER_BLOCKS,
            idle_timeout_secs: DEFAULT_IDLE_TIMEOUT_SECS,
            max_open_files: None,
            queue_records: DEFAULT_QUEUE_RECORDS,
            network_timeout_secs: DEFAULT_NETWORK_TIMEOUT_SECS,
            reconnect_delay_secs: DEFAULT_RECONNECT_DELAY_SECS,
            keepalive_secs: 0,
            dialup: false,
            batch_mode: false,
            initial_overlap_secs: None,
            continuous_overlap_secs: None,
            selectors: String::new(),
            streams: Vec::new(),
            signature_mode: "ignore".to_string(),
            retention_days: DEFAULT_RETENTION_DAYS,
            purge_interval_secs: DEFAULT_PURGE_INTERVAL_SECS,
            archives: vec![ArchiveEntryToml {
                layout: ArchiveLayout::Sds,
                path: "var/data/archive".to_string(),
                retention_days: None,
            }],
        }
    }
}

/// Fully validated runtime configuration consumed by the `crustarc` archiving loop.
#[derive(Debug, Clone)]
pub struct ArchiverRunConfig {
    pub stream_config: RecordStreamConfig,
    pub archives: Vec<ArchiveTarget>,
    pub retention_days: u64,
    pub purge_interval_secs: u64,
    pub buffer_blocks: usize,
    pub idle_timeout_secs: i64,
    pub max_open_files: Option<usize>,
    /// Capacity of the queue between the stream reader task and the archive writer.
    pub queue_records: usize,
    pub overlap: OverlapFilterConfig,
    pub state_file: Option<PathBuf>,
    pub state_format: StateFileFormat,
    pub state_interval: u64,
    pub sync_mode: SyncMode,
    pub sync_interval_secs: u64,
    pub idle_flush_secs: u64,
    pub verbose: u8,
    pub print_packets: u8,
    pub station_tags: BTreeMap<String, Vec<String>>,
    pub default_tags: Vec<String>,
}

impl ArchiverRunConfig {
    /// Resolve layered CrustComP TOML config and inventory tags from a [`PluginContext`].
    pub fn from_plugin_context(ctx: &PluginContext) -> Result<Self, CrustArcError> {
        Self::from_resolved_config(ctx.root(), ctx.config(), ctx)
    }

    /// Resolve runtime configuration from an explicit [`ResolvedConfig`] and [`PluginContext`].
    pub fn from_resolved_config(
        root: &CrustRoot,
        resolved_cfg: &ResolvedConfig,
        ctx: &PluginContext,
    ) -> Result<Self, CrustArcError> {
        let cfg: CrustArcTomlConfig = resolved_cfg
            .deserialize()
            .map_err(|e| CrustArcError::Config(e.to_string()))?;

        if cfg.max_open_files == Some(0) {
            return Err(CrustArcError::Config("max_open_files must be >= 1".into()));
        }
        if cfg.queue_records == 0 {
            return Err(CrustArcError::Config("queue_records must be >= 1".into()));
        }
        let _ = SignatureMode::parse(&cfg.signature_mode)?;
        let too_short = if cfg.retention_days == 1 {
            Some("retention_days")
        } else if cfg.archives.iter().any(|a| a.retention_days == Some(1)) {
            Some("[[archives]] retention_days")
        } else {
            None
        };
        if let Some(key) = too_short {
            return Err(CrustArcError::Config(format!(
                "{key} = 1 is not supported: use 0 (unlimited) or at least 2 days"
            )));
        }

        let tls_options = build_tls_options(
            cfg.tls_ca_file.as_deref().map(|p| resolve_rel(root, p)),
            cfg.tls_ca_dir.as_deref().map(|p| resolve_rel(root, p)),
            cfg.tls_server_name.clone(),
        );
        let auth = cfg.auth.as_deref().map(parse_auth_string).transpose()?;

        let seedlink_endpoint = parse_seedlink_endpoint(&cfg.seedlink_url, auth, tls_options)?;
        let shm_path = resolve_shm_path(root, &cfg.shm_path)?;

        let endpoint = match cfg.source.trim().to_ascii_lowercase().as_str() {
            "auto" => StreamEndpoint::Auto {
                shm_path,
                remote: seedlink_endpoint,
            },
            "shm" => StreamEndpoint::Shm {
                path: shm_path,
                backfill: Some(Box::new(seedlink_endpoint)),
            },
            _ if cfg.source.starts_with("shm://") => StreamEndpoint::Shm {
                path: resolve_shm_source_uri(root, &cfg.source)?,
                backfill: Some(Box::new(seedlink_endpoint)),
            },
            "slink" | "slinks" => StreamEndpoint::SeedLink(seedlink_endpoint),
            _ => {
                let mut ep = parse_stream_uri(&cfg.source)?;
                if let StreamEndpoint::SeedLink(ref mut sl) = ep {
                    sl.auth = seedlink_endpoint.auth;
                    sl.tls_options = seedlink_endpoint.tls_options;
                }
                ep
            }
        };

        let default_selectors = split_selectors(&cfg.selectors);
        let streams = parse_config_streams(&cfg.streams, &default_selectors)?;

        let mut stream_config = RecordStreamConfig::new(endpoint, streams);
        stream_config.user_agent = format!("crustarc/{}", env!("CARGO_PKG_VERSION"));
        stream_config.check_ring_epoch = true;
        stream_config.dialup = cfg.dialup;
        stream_config.batch_mode = cfg.batch_mode;
        stream_config.io_timeout = Duration::from_secs(cfg.network_timeout_secs.max(1));
        stream_config.keepalive_interval =
            (cfg.keepalive_secs > 0).then(|| Duration::from_secs(cfg.keepalive_secs));
        stream_config.backoff = BackoffPolicy {
            initial: Duration::from_secs(cfg.reconnect_delay_secs.max(1)),
            max: Duration::from_secs(cfg.reconnect_delay_secs.max(30)),
            multiplier: 1.5,
        };

        let archives = cfg
            .archives
            .into_iter()
            .map(|entry| ArchiveTarget {
                layout: entry.layout,
                path: resolve_rel(root, &entry.path)
                    .to_string_lossy()
                    .into_owned(),
                retention_days: entry.retention_days,
            })
            .collect();

        let state_file = cfg
            .state_file
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(|p| resolve_rel(root, p));
        let state_format = parse_state_format(&cfg.state_format)?;
        let sync_mode = SyncMode::parse(&cfg.sync_mode)?;

        let mut station_tags = BTreeMap::new();
        if let Some(inv) = ctx.inventory() {
            for (net, sta) in inv.station_codes() {
                let id_dot = format!("{net}.{sta}");
                if let Ok(sid) = StationId::parse(&id_dot) {
                    let tags = ctx.cached_station_tags(sid.network(), sid.station());
                    station_tags.insert(format!("{net}_{sta}"), tags.to_vec());
                }
            }
        }

        let run_cfg = Self {
            stream_config,
            archives,
            retention_days: cfg.retention_days,
            purge_interval_secs: cfg.purge_interval_secs,
            buffer_blocks: cfg.buffer_blocks,
            idle_timeout_secs: cfg.idle_timeout_secs,
            max_open_files: cfg.max_open_files,
            queue_records: cfg.queue_records,
            overlap: OverlapFilterConfig {
                initial_overlap_secs: cfg.initial_overlap_secs,
                continuous_overlap_secs: cfg.continuous_overlap_secs,
            },
            state_file,
            state_format,
            state_interval: cfg.state_interval,
            sync_mode,
            sync_interval_secs: cfg.sync_interval_secs,
            idle_flush_secs: cfg.idle_flush_secs,
            verbose: 0,
            print_packets: 0,
            station_tags,
            default_tags: resolved_cfg.tags().to_vec(),
        };

        if run_cfg.has_retention_enabled() && run_cfg.purge_interval_secs == 0 {
            return Err(CrustArcError::Config(
                "purge_interval_secs must be >= 1 when retention is enabled".into(),
            ));
        }

        Ok(run_cfg)
    }

    /// Returns the effective retention window in UTC days for `target`.
    pub fn effective_retention_days(&self, target: &ArchiveTarget) -> u64 {
        target.retention_days.unwrap_or(self.retention_days)
    }

    /// Returns `true` if at least one configured archive target has retention enabled (`> 0`).
    pub fn has_retention_enabled(&self) -> bool {
        self.archives
            .iter()
            .any(|t| self.effective_retention_days(t) > 0)
    }

    /// Builds [`PurgeTarget`](crate::retention::PurgeTarget) entries for all targets with active retention.
    pub fn purge_targets(&self) -> Vec<crate::retention::PurgeTarget> {
        self.archives
            .iter()
            .filter_map(|target| {
                let effective_days = self.effective_retention_days(target);
                (effective_days > 0).then(|| crate::retention::PurgeTarget {
                    layout: target.layout.clone(),
                    base_dir: target.base_dir(),
                    policy: crate::retention::RetentionPolicy::new(effective_days),
                })
            })
            .collect()
    }
}

pub fn build_tls_options(
    ca_file: Option<PathBuf>,
    ca_dir: Option<PathBuf>,
    server_name_override: Option<String>,
) -> TlsClientOptions {
    TlsClientOptions {
        ca_cert_file: ca_file,
        ca_cert_dir: ca_dir,
        server_name_override,
        ..TlsClientOptions::default()
    }
}

pub fn parse_state_format(raw: &str) -> Result<StateFileFormat, CrustArcError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "v2" | "#v2" => Ok(StateFileFormat::V2),
        "legacy" => Ok(StateFileFormat::Legacy),
        other => Err(CrustArcError::Config(format!(
            "unknown state_format '{other}' (expected 'v2' or 'legacy')"
        ))),
    }
}

pub fn parse_auth_string(raw: &str) -> Result<AuthCredentials, CrustArcError> {
    let trimmed = raw.trim();
    let parts: Vec<&str> = trimmed.split_ascii_whitespace().collect();
    match parts.as_slice() {
        [scheme, user, pass] if scheme.eq_ignore_ascii_case("USERPASS") => {
            Ok(AuthCredentials::UserPass {
                username: (*user).to_string(),
                password: (*pass).to_string(),
            })
        }
        [scheme, token] if scheme.eq_ignore_ascii_case("JWT") => {
            Ok(AuthCredentials::Jwt((*token).to_string()))
        }
        _ => Err(CrustArcError::InvalidArgument(format!(
            "invalid auth specification '{raw}' (expected 'USERPASS <user> <pass>' or 'JWT <token>')"
        ))),
    }
}

/// Parse a SeedLink server URI or `slarchive`-style `[host][:][port]` address.
pub fn parse_seedlink_endpoint(
    raw: &str,
    auth: Option<AuthCredentials>,
    tls_options: TlsClientOptions,
) -> Result<SeedLinkEndpoint, CrustArcError> {
    let mut ep = if raw.contains("://") {
        match parse_stream_uri(raw)? {
            StreamEndpoint::SeedLink(sl) => sl,
            StreamEndpoint::Shm { .. } | StreamEndpoint::Auto { .. } => {
                return Err(CrustArcError::InvalidArgument(format!(
                    "expected SeedLink URI, got '{raw}'"
                )));
            }
        }
    } else {
        let (host, port) = parse_slarchive_host_port(raw)?;
        SeedLinkEndpoint::plaintext(host, port)
    };
    ep.auth = auth;
    ep.tls_options = tls_options;
    Ok(ep)
}

/// Parse `slarchive` `[host][:][port]` syntax (`localhost:18000` default).
pub fn parse_slarchive_host_port(raw: &str) -> Result<(String, u16), CrustArcError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(CrustArcError::InvalidArgument(
            "empty SeedLink address".into(),
        ));
    }
    if let Some(bracketed) = trimmed.strip_prefix('[') {
        let Some((host, tail)) = bracketed.split_once(']') else {
            return Err(CrustArcError::InvalidArgument(format!(
                "invalid IPv6 address '{trimmed}'"
            )));
        };
        if tail.is_empty() {
            return Ok((host.to_string(), 18000));
        }
        let Some(port_s) = tail.strip_prefix(':') else {
            return Err(CrustArcError::InvalidArgument(format!(
                "invalid port suffix in '{trimmed}'"
            )));
        };
        let port = if port_s.is_empty() {
            18000
        } else {
            port_s.parse::<u16>().map_err(|_| {
                CrustArcError::InvalidArgument(format!("invalid port '{port_s}' in '{trimmed}'"))
            })?
        };
        return Ok((host.to_string(), port));
    }
    if let Some((host, port_s)) = trimmed.rsplit_once(':') {
        let host_out = if host.is_empty() { "localhost" } else { host };
        let port = if port_s.is_empty() {
            18000
        } else {
            port_s.parse::<u16>().map_err(|_| {
                CrustArcError::InvalidArgument(format!("invalid port '{port_s}' in '{trimmed}'"))
            })?
        };
        Ok((host_out.to_string(), port))
    } else {
        Ok((trimmed.to_string(), 18000))
    }
}

/// Split space-separated selector strings cleanly.
pub fn split_selectors(raw: &str) -> Vec<String> {
    raw.split_ascii_whitespace()
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

/// Parse `-S "IU_KONO:BHE BHN,GE_WLF,MN_AQU:HH?.D"` stream list (matching `sl_parse_streamlist`).
pub fn parse_stream_list_str(
    spec: &str,
    default_selectors: &[String],
) -> Result<Vec<StreamConfig>, CrustArcError> {
    let mut out = Vec::new();
    for item in spec.split(',') {
        let item = item.trim();
        if item.is_empty() {
            return Err(CrustArcError::InvalidArgument(format!(
                "empty stream item in -S '{spec}'"
            )));
        }
        let (sta_part, sel_part) = match item.split_once(':') {
            Some((left, right)) => {
                if right.trim().is_empty() {
                    return Err(CrustArcError::InvalidArgument(format!(
                        "empty selector after ':' in '{item}'"
                    )));
                }
                (left.trim(), Some(right.trim()))
            }
            None => (item, None),
        };
        let Some((net, sta)) = sta_part.split_once('_') else {
            return Err(CrustArcError::InvalidArgument(format!(
                "stream '{sta_part}' not in NET_STA format"
            )));
        };
        if net.is_empty() || sta.is_empty() || sta.contains('_') {
            return Err(CrustArcError::InvalidArgument(format!(
                "stream '{sta_part}' not in NET_STA format"
            )));
        }
        let selectors = match sel_part {
            Some(s) => split_selectors(s),
            None => default_selectors.to_vec(),
        };
        out.push(StreamConfig {
            station_id: format!("{net}_{sta}"),
            selectors,
            last_seq: None,
            last_timestamp: None,
        });
    }
    Ok(out)
}

/// Parse `-l <listfile>` multi-station stream file (matching `sl_read_streamlist`).
///
/// Format: `<NET> <STA> [selectors...]` per line; `#` or `*` lines are comments.
pub fn parse_stream_list_file(
    path: &Path,
    default_selectors: &[String],
) -> Result<Vec<StreamConfig>, CrustArcError> {
    let content = fs::read_to_string(path).map_err(|e| {
        CrustArcError::InvalidArgument(format!(
            "cannot read stream list file '{}': {e}",
            path.display()
        ))
    })?;

    let mut out = Vec::new();
    for (idx, raw_line) in content.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('*') {
            continue;
        }
        let mut cols = line.split_ascii_whitespace();
        let net = cols.next().unwrap_or_default();
        let Some(sta) = cols.next() else {
            return Err(CrustArcError::InvalidArgument(format!(
                "cannot parse line {} of stream list '{}'",
                idx + 1,
                path.display()
            )));
        };
        let line_selectors: Vec<String> = cols.map(ToString::to_string).collect();
        let selectors = if line_selectors.is_empty() {
            default_selectors.to_vec()
        } else {
            line_selectors
        };
        out.push(StreamConfig {
            station_id: format!("{net}_{sta}"),
            selectors,
            last_seq: None,
            last_timestamp: None,
        });
    }
    Ok(out)
}

fn parse_config_streams(
    entries: &[String],
    default_selectors: &[String],
) -> Result<Vec<StreamConfig>, CrustArcError> {
    if entries.is_empty() {
        return Ok(vec![StreamConfig {
            station_id: "*".to_string(),
            selectors: default_selectors.to_vec(),
            last_seq: None,
            last_timestamp: None,
        }]);
    }

    let mut out = Vec::new();
    for entry in entries {
        let trimmed = entry.trim();
        if trimmed == "*" {
            out.push(StreamConfig {
                station_id: "*".to_string(),
                selectors: default_selectors.to_vec(),
                last_seq: None,
                last_timestamp: None,
            });
        } else {
            out.extend(parse_stream_list_str(trimmed, default_selectors)?);
        }
    }
    Ok(out)
}

fn resolve_rel(root: &CrustRoot, path: &str) -> PathBuf {
    let p = Path::new(path);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        root.path().join(p)
    }
}

fn resolve_shm_source_uri(root: &CrustRoot, uri: &str) -> Result<PathBuf, CrustArcError> {
    let trimmed = uri.trim();
    let shm_dir = root.shm_dir();
    if let Ok(resolved) = resolve_shm_uri(trimmed, &shm_dir) {
        return Ok(resolved);
    }
    let StreamEndpoint::Shm { path, .. } = parse_stream_uri(trimmed)? else {
        return Err(CrustArcError::Config("invalid shm:// source".into()));
    };
    resolve_shm_path(root, &path.to_string_lossy())
}

/// Resolve `shm_path` using `CrustRoot::shm_dir()` for empty/logical names and `resolve_shm_uri`
/// for `shm://` URIs, with deprecation fallback for legacy `var/run/seedcrust-waveforms.shm`.
pub fn resolve_shm_path(root: &CrustRoot, raw: &str) -> Result<PathBuf, CrustArcError> {
    let trimmed = raw.trim();
    let shm_dir = root.shm_dir();
    if trimmed.is_empty() {
        return Ok(shm_dir.join("seedcrust-waveforms.shm"));
    }
    if trimmed.starts_with("shm://") {
        return resolve_shm_uri(trimmed, &shm_dir)
            .map_err(|e| CrustArcError::Config(format!("invalid shm_path '{trimmed}': {e}")));
    }
    if trimmed != "." && trimmed != ".." && !trimmed.contains('/') && !trimmed.contains('\\') {
        return resolve_shm_uri(&format!("shm://{trimmed}"), &shm_dir)
            .map_err(|e| CrustArcError::Config(format!("invalid shm_path '{trimmed}': {e}")));
    }
    if trimmed == "var/run/seedcrust-waveforms.shm" {
        let legacy = resolve_rel(root, trimmed);
        let tmpfs = shm_dir.join("seedcrust-waveforms.shm");
        if !legacy.exists() && tmpfs.exists() {
            warn!(
                legacy = %legacy.display(),
                resolved = %tmpfs.display(),
                "legacy var/run/seedcrust-waveforms.shm not found; using CrustRoot::shm_dir() tmpfs ring (set shm_path = \"\" to silence)"
            );
            return Ok(tmpfs);
        }
        return Ok(legacy);
    }
    Ok(resolve_rel(root, trimmed))
}
