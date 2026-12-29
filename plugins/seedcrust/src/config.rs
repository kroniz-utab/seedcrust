use std::path::{Path, PathBuf};

use crust_config::CrustRoot;
use crust_ipc::resolve_shm_uri;
use serde::{Deserialize, Serialize};

use crate::ringbuffer::{RingBuffer, RingError};

/// Top-level `seedcrust` configuration deserialized from CrustComP's 6-layer TOML config.
///
/// Unknown top-level tables from `etc/global.toml` (`[node]`, `[inventory]`, `[logging]`, etc.)
/// are ignored so global settings never break deserialization.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SeedcrustConfig {
    pub tags: Vec<String>,
    pub server: ServerConfig,
    pub auth: AuthConfig,
    pub ringbuffer: RingbufferConfig,
    pub shm: ShmConfig,
    pub drivers: DriversConfig,
}

impl SeedcrustConfig {
    /// Resolve the Ringbuffer directory (`$CRUSTCOMP_ROOT/var/data/seedcrust/ring/` when unset).
    pub fn ringbuffer_path(&self, root: &CrustRoot) -> PathBuf {
        if self.ringbuffer.path.trim().is_empty() {
            root.var_data_dir().join("seedcrust").join("ring")
        } else {
            PathBuf::from(&self.ringbuffer.path)
        }
    }

    /// Resolve the `shm://` egress path (`$CRUSTCOMP_SHM_DIR` / `[ipc].shm_dir` / hardened
    /// `/dev/shm` tmpfs, or `var/run/` fallback when `shm.path` is empty or a logical filename).
    pub fn shm_path(&self, root: &CrustRoot) -> PathBuf {
        self.resolve_shm_path_in(&root.shm_dir(), root)
            .unwrap_or_else(|_| PathBuf::from(self.shm.path.trim()))
    }

    /// Ensure the target `shm://` directory exists and resolve the egress file path within it.
    pub fn ensure_shm_path(&self, root: &CrustRoot) -> Result<PathBuf, String> {
        let trimmed = self.shm.path.trim();
        let uses_shm_dir = trimmed.is_empty()
            || is_logical_shm_name(trimmed)
            || trimmed
                .strip_prefix("shm://")
                .is_some_and(|rest| !rest.starts_with('/'));
        if uses_shm_dir {
            let shm_dir = root
                .ensure_shm_dir()
                .map_err(|e| format!("failed to prepare shm:// directory: {e}"))?;
            self.resolve_shm_path_in(&shm_dir, root)
        } else {
            self.resolve_shm_path_in(&root.shm_dir(), root)
        }
    }

    fn resolve_shm_path_in(&self, shm_dir: &Path, root: &CrustRoot) -> Result<PathBuf, String> {
        let trimmed = self.shm.path.trim();
        if trimmed.is_empty() {
            return Ok(shm_dir.join("seedcrust-waveforms.shm"));
        }
        if trimmed.starts_with("shm://") {
            return resolve_shm_uri(trimmed, shm_dir)
                .map_err(|e| format!("invalid shm.path URI '{trimmed}': {e}"));
        }
        if is_logical_shm_name(trimmed) {
            return resolve_shm_uri(&format!("shm://{trimmed}"), shm_dir)
                .map_err(|e| format!("invalid shm.path '{trimmed}': {e}"));
        }
        let p = Path::new(trimmed);
        if p.is_absolute() {
            Ok(p.to_path_buf())
        } else {
            Ok(root.path().join(p))
        }
    }
}

fn is_logical_shm_name(raw: &str) -> bool {
    !raw.is_empty() && raw != "." && raw != ".." && !raw.contains('/') && !raw.contains('\\')
}

/// Build the default SeedLink `software` banner derived from the compiled crate version.
pub fn default_software() -> String {
    format!("SeedLink v4.0 (seedcrust/{})", env!("CARGO_PKG_VERSION"))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub bind_addr: String,
    pub port: u16,
    pub tls_enabled: bool,
    pub tls_bind_addr: String,
    pub tls_port: u16,
    pub tls_cert_path: String,
    pub tls_key_path: String,
    pub software: String,
    pub organization: String,
    pub require_auth: bool,
    pub single_station: String,
    pub max_connections: usize,
    /// Max concurrent connections per remote IP across all listeners (`0` = off; loopback exempt).
    pub connections_per_ip: usize,
    pub io_timeout_secs: u64,
    /// Max `STATION` slots per client session (`0` = unlimited).
    pub max_station_slots: usize,
    /// Disconnect after this many consecutive failed `AUTH` attempts (`0` = never).
    pub max_auth_failures: u32,
    /// Delay before each failed `AUTH` reply, in milliseconds (`0` = none).
    pub auth_failure_delay_ms: u64,
    /// Max `AUTH` line length in bytes for v4 sessions (255..=65536).
    pub max_auth_line_bytes: usize,
    /// Accept `AUTH` from remote peers without TLS, sending credentials in clear text.
    pub allow_plaintext_auth: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0".to_string(),
            port: 18000,
            tls_enabled: false,
            tls_bind_addr: "0.0.0.0".to_string(),
            tls_port: 18500,
            tls_cert_path: String::new(),
            tls_key_path: String::new(),
            software: default_software(),
            organization: "SeedCrust".to_string(),
            require_auth: false,
            single_station: String::new(),
            max_connections: 1024,
            connections_per_ip: 20,
            io_timeout_secs: 30,
            max_station_slots: 10_000,
            max_auth_failures: 3,
            auth_failure_delay_ms: 1000,
            max_auth_line_bytes: 8192,
            allow_plaintext_auth: false,
        }
    }
}

pub use crust_auth::{AuthConfig, UserPassEntry};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RingbufferConfig {
    /// Directory holding the segment files.
    pub path: String,
    /// Total budget across segments.
    pub size_bytes: usize,
    /// Segment size; `0` = `size_bytes / 64` within 64..=256 MiB, or `size_bytes / 4` when that is smaller.
    pub segment_bytes: usize,
    pub flush_interval_ms: u64,
}

impl Default for RingbufferConfig {
    fn default() -> Self {
        Self {
            path: String::new(),
            size_bytes: 256 * 1024 * 1024,
            segment_bytes: 0,
            flush_interval_ms: 1000,
        }
    }
}

/// Smallest explicit `segment_bytes`: a segment must hold any record a Driver normally delivers.
pub const MIN_SEGMENT_BYTES: usize = 16 * 1024;

impl RingbufferConfig {
    /// Open the ring at `path` with these sizes.
    pub fn open(&self, path: &Path) -> Result<RingBuffer, RingError> {
        match self.segment_bytes {
            0 => RingBuffer::open_or_create(path, self.size_bytes),
            n if n < MIN_SEGMENT_BYTES => Err(RingError::InvalidConfig(format!(
                "ringbuffer segment_bytes ({n}) must be >= {MIN_SEGMENT_BYTES} (or 0 for automatic)"
            ))),
            n => RingBuffer::open_with_segment_bytes(path, self.size_bytes, n),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ShmConfig {
    pub enabled: bool,
    pub path: String,
    pub slot_count: u32,
    pub slot_data_capacity: u32,
}

impl Default for ShmConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            path: String::new(),
            slot_count: 4096,
            slot_data_capacity: 4352,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DriversConfig {
    pub channel_capacity: usize,
    pub chain: Vec<ChainDriverConfig>,
    pub mseedscan: Vec<MseedScanDriverConfig>,
    pub mseedfifo: Vec<MseedFifoDriverConfig>,
    pub legacy_pipe: Vec<LegacyPipeDriverConfig>,
}

impl Default for DriversConfig {
    fn default() -> Self {
        Self {
            channel_capacity: 4096,
            chain: Vec::new(),
            mseedscan: Vec::new(),
            mseedfifo: Vec::new(),
            legacy_pipe: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ChainDriverConfig {
    pub name: String,
    /// Warn when no record arrived for this many seconds (`0` = off).
    pub quiet_warn_secs: u64,
    pub enabled: bool,
    pub endpoint: String,
    pub stations: Vec<String>,
    pub state_file: String,
    pub state_format: String,
    pub auth_user: String,
    pub auth_password: String,
    pub auth_jwt: String,
    pub ca_cert_file: String,
    pub ca_cert_dir: String,
    pub protocol: String,
    pub io_timeout_secs: u64,
    /// Probe a quiet upstream every this many seconds (`0` = off; capped at `io_timeout_secs`).
    pub keepalive_secs: u64,
    pub backoff_initial_ms: u64,
    pub backoff_max_ms: u64,
}

impl Default for ChainDriverConfig {
    fn default() -> Self {
        Self {
            name: "chain".to_string(),
            quiet_warn_secs: 600,
            enabled: true,
            endpoint: String::new(),
            stations: Vec::new(),
            state_file: String::new(),
            state_format: "v2".to_string(),
            auth_user: String::new(),
            auth_password: String::new(),
            auth_jwt: String::new(),
            ca_cert_file: String::new(),
            ca_cert_dir: String::new(),
            protocol: "auto".to_string(),
            io_timeout_secs: 30,
            keepalive_secs: 0,
            backoff_initial_ms: 500,
            backoff_max_ms: 30_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct MseedScanDriverConfig {
    pub name: String,
    /// Warn when no record arrived for this many seconds (`0` = off).
    pub quiet_warn_secs: u64,
    pub enabled: bool,
    pub dirs: Vec<String>,
    pub max_recursion: usize,
    pub scan_interval_ms: u64,
    pub idle_secs: u64,
    pub idle_delay_scans: u32,
    pub quiet_secs: u64,
    pub next_new: bool,
    pub state_file: String,
    pub state_save_interval_secs: u64,
    pub file_match: String,
    pub file_reject: String,
}

impl Default for MseedScanDriverConfig {
    fn default() -> Self {
        Self {
            name: "mseedscan".to_string(),
            quiet_warn_secs: 0,
            enabled: true,
            dirs: Vec::new(),
            max_recursion: 3,
            scan_interval_ms: 5000,
            idle_secs: 7200,
            idle_delay_scans: 60,
            quiet_secs: 0,
            next_new: false,
            state_file: String::new(),
            state_save_interval_secs: 300,
            file_match: String::new(),
            file_reject: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct MseedFifoDriverConfig {
    pub name: String,
    /// Warn when no record arrived for this many seconds (`0` = off).
    pub quiet_warn_secs: u64,
    pub enabled: bool,
    pub fifo_path: String,
    pub create_fifo: bool,
    pub reopen_on_eof: bool,
}

impl Default for MseedFifoDriverConfig {
    fn default() -> Self {
        Self {
            name: "mseedfifo".to_string(),
            quiet_warn_secs: 0,
            enabled: true,
            fifo_path: String::new(),
            create_fifo: true,
            reopen_on_eof: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LegacyPipeDriverConfig {
    pub name: String,
    /// Warn when no record arrived for this many seconds (`0` = off).
    pub quiet_warn_secs: u64,
    pub enabled: bool,
    pub command: String,
    pub args: Vec<String>,
    pub append_plugin_name: bool,
    pub restart_delay_ms: u64,
    pub shutdown_timeout_ms: u64,
}

impl Default for LegacyPipeDriverConfig {
    fn default() -> Self {
        Self {
            name: "legacy_pipe".to_string(),
            quiet_warn_secs: 0,
            // Opt-in only per ADR-0004
            enabled: false,
            command: String::new(),
            args: Vec::new(),
            append_plugin_name: false,
            restart_delay_ms: 5000,
            shutdown_timeout_ms: 3000,
        }
    }
}
