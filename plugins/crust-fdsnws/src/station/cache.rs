use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::error::current_utc_nstime;
use crate::station::parser::{collect_inventory_files, parse_inventory_file};

/// Binary cache schema version stored in `var/cache/crust-fdsnws/station-cache.rkyv`.
pub const STATION_CACHE_SCHEMA_VERSION: u32 = 1;

static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Errors emitted while parsing Inventory files or reading/writing `StationCache`.
#[derive(Debug, Error)]
pub enum StationError {
    #[error("I/O error on '{path}': {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("unrecognized inventory format for '{path}': {reason}")]
    UnknownFormat { path: PathBuf, reason: String },

    #[error("failed to parse {format} inventory '{path}': {reason}")]
    Parse {
        format: &'static str,
        path: PathBuf,
        reason: String,
    },

    #[error("station cache serialization error: {0}")]
    CacheCodec(String),

    #[error("station cache schema mismatch: found {found}, expected {expected}")]
    SchemaMismatch { found: u32, expected: u32 },
}

/// FDSN `restrictedStatus` state carried by `<Network>`, `<Station>`, and `<Channel>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum RestrictedStatus {
    #[default]
    Open,
    Closed,
    Partial,
}

impl RestrictedStatus {
    /// Parse a StationXML `restrictedStatus` attribute value case-insensitively.
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "closed" => Self::Closed,
            "partial" => Self::Partial,
            _ => Self::Open,
        }
    }

    /// Canonical lowercase StationXML `restrictedStatus` attribute string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Closed => "closed",
            Self::Partial => "partial",
        }
    }

    /// Return `true` when metadata is explicitly marked `closed`.
    pub const fn is_closed(self) -> bool {
        matches!(self, Self::Closed)
    }
}

/// StationXML `<Comment>` metadata stored in Tier 1.
#[derive(Debug, Clone, PartialEq, Eq, Default, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct CommentEntry {
    pub id: Option<u32>,
    pub subject: Option<String>,
    pub value: String,
    pub begin_effective_ns: Option<i64>,
    pub end_effective_ns: Option<i64>,
    pub authors: Vec<String>,
}

/// StationXML `<Equipment>`, `<Sensor>`, `<PreAmplifier>`, or `<DataLogger>` metadata in Tier 1.
#[derive(Debug, Clone, PartialEq, Eq, Default, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct EquipmentEntry {
    pub resource_id: Option<String>,
    pub eq_type: Option<String>,
    pub description: Option<String>,
    pub manufacturer: Option<String>,
    pub vendor: Option<String>,
    pub model: Option<String>,
    pub serial_number: Option<String>,
    pub installation_date_ns: Option<i64>,
    pub removal_date_ns: Option<i64>,
}

impl EquipmentEntry {
    /// Return the best single-line human-readable sensor description for `format=text`.
    pub fn summary_description(&self) -> String {
        if let Some(desc) = &self.description
            && !desc.is_empty()
        {
            return desc.clone();
        }
        let parts: Vec<&str> = [
            self.manufacturer.as_deref(),
            self.model.as_deref(),
            self.eq_type.as_deref(),
        ]
        .into_iter()
        .flatten()
        .filter(|s| !s.is_empty())
        .collect();
        parts.join(" ")
    }
}

/// StationXML `<Operator>` metadata stored in Tier 1.
#[derive(Debug, Clone, PartialEq, Eq, Default, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct OperatorEntry {
    pub agency: String,
    pub contacts: Vec<String>,
    pub website: Option<String>,
}

/// Tier 1 `<Network>` record.
#[derive(Debug, Clone, PartialEq, Default, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct NetworkEntry {
    pub code: String,
    pub description: Option<String>,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub updated_ns: i64,
    pub restricted_status: RestrictedStatus,
    pub source_id: Option<String>,
    pub alternate_code: Option<String>,
    pub historical_code: Option<String>,
    pub identifiers: Vec<String>,
    pub comments: Vec<CommentEntry>,
    pub operators: Vec<OperatorEntry>,
    pub total_number_stations: Option<u32>,
    pub stations: Vec<StationEntry>,
}

/// Tier 1 `<Station>` record.
#[derive(Debug, Clone, PartialEq, Default, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct StationEntry {
    pub network: String,
    pub code: String,
    pub latitude: f64,
    pub longitude: f64,
    pub elevation: f64,
    pub site_name: String,
    pub site_country: Option<String>,
    pub vault: Option<String>,
    pub geology: Option<String>,
    pub water_level: Option<f64>,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub creation_ns: Option<i64>,
    pub termination_ns: Option<i64>,
    pub updated_ns: i64,
    pub restricted_status: RestrictedStatus,
    pub source_id: Option<String>,
    pub alternate_code: Option<String>,
    pub historical_code: Option<String>,
    pub identifiers: Vec<String>,
    pub comments: Vec<CommentEntry>,
    pub operators: Vec<OperatorEntry>,
    pub equipment: Vec<EquipmentEntry>,
    pub channels: Vec<ChannelEntry>,
}

/// Tier 1 `<Channel>` record linking via `response_blob_id` into the Tier 2 `<Response>` pool.
#[derive(Debug, Clone, PartialEq, Default, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ChannelEntry {
    pub network: String,
    pub station: String,
    pub location: String,
    pub code: String,
    pub latitude: f64,
    pub longitude: f64,
    pub elevation: f64,
    pub depth: f64,
    pub azimuth: f64,
    pub dip: f64,
    pub water_level: Option<f64>,
    pub sample_rate: f64,
    pub sample_rate_num: Option<u32>,
    pub sample_rate_den: Option<u32>,
    pub clock_drift: Option<f64>,
    pub calibration_units: Option<(String, Option<String>)>,
    pub scale: Option<f64>,
    pub scale_freq: Option<f64>,
    pub scale_units: Option<String>,
    pub sensor_description: String,
    pub sensor: Option<EquipmentEntry>,
    pub pre_amplifier: Option<EquipmentEntry>,
    pub data_logger: Option<EquipmentEntry>,
    pub equipment: Vec<EquipmentEntry>,
    pub types: Vec<String>,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub updated_ns: i64,
    pub restricted_status: RestrictedStatus,
    pub source_id: String,
    pub alternate_code: Option<String>,
    pub historical_code: Option<String>,
    pub identifiers: Vec<String>,
    pub comments: Vec<CommentEntry>,
    pub response_blob_id: Option<u32>,
}

/// Content-addressed SHA-256 deduplicator for canonical StationXML 1.2 `<Response>` subtrees.
#[derive(Debug, Default)]
pub struct ResponsePoolBuilder {
    blobs: Vec<String>,
    by_hash: HashMap<[u8; 32], u32>,
}

impl ResponsePoolBuilder {
    /// Create an empty Tier 2 response pool builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Intern a canonical `<Response>...</Response>` XML subtree and return its deduplicated ID.
    pub fn intern(&mut self, response_xml: String) -> u32 {
        let mut hasher = Sha256::new();
        hasher.update(response_xml.as_bytes());
        let digest: [u8; 32] = hasher.finalize().into();
        if let Some(&id) = self.by_hash.get(&digest) {
            return id;
        }
        let id = u32::try_from(self.blobs.len()).unwrap_or(u32::MAX);
        self.blobs.push(response_xml);
        self.by_hash.insert(digest, id);
        id
    }

    /// Consume the builder and return the deduplicated `Vec<String>`.
    pub fn into_blobs(self) -> Vec<String> {
        self.blobs
    }

    /// Number of unique response blobs stored so far.
    pub fn len(&self) -> usize {
        self.blobs.len()
    }

    /// Return `true` when no response blobs have been interned.
    pub fn is_empty(&self) -> bool {
        self.blobs.is_empty()
    }
}

/// Complete two-tier `rkyv` payload persisted to `station-cache.rkyv`.
#[derive(Debug, Clone, PartialEq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct StationCacheData {
    pub schema_version: u32,
    pub built_at_ns: i64,
    pub latest_updated_ns: i64,
    pub content_etag: String,
    pub networks: Vec<NetworkEntry>,
    /// Tier 2: SHA-256 content-addressed deduplicated `<Response>...</Response>` XML subtrees.
    pub response_blobs: Vec<String>,
}

impl Default for StationCacheData {
    fn default() -> Self {
        Self::empty()
    }
}

impl StationCacheData {
    /// Construct an empty `StationCacheData` with the current schema version.
    pub fn empty() -> Self {
        Self {
            schema_version: STATION_CACHE_SCHEMA_VERSION,
            built_at_ns: current_utc_nstime().as_nanos(),
            latest_updated_ns: 0,
            content_etag: "0000000000000000".to_string(),
            networks: Vec::new(),
            response_blobs: Vec::new(),
        }
    }

    /// Total number of networks, stations, and channels in Tier 1.
    pub fn counts(&self) -> (usize, usize, usize) {
        let nets = self.networks.len();
        let mut stas = 0usize;
        let mut chans = 0usize;
        for net in &self.networks {
            stas = stas.saturating_add(net.stations.len());
            for sta in &net.stations {
                chans = chans.saturating_add(sta.channels.len());
            }
        }
        (nets, stas, chans)
    }

    /// Merge another parsed inventory's Tier 1 records and Tier 2 response blobs into `self`.
    pub fn merge_from(&mut self, other: StationCacheData, pool: &mut ResponsePoolBuilder) {
        self.latest_updated_ns = self.latest_updated_ns.max(other.latest_updated_ns);
        for mut net in other.networks {
            for sta in &mut net.stations {
                for ch in &mut sta.channels {
                    if let Some(old_id) = ch.response_blob_id
                        && let Some(xml) = other.response_blobs.get(old_id as usize)
                    {
                        ch.response_blob_id = Some(pool.intern(xml.clone()));
                    }
                }
            }
            self.networks.push(net);
        }
    }

    /// Deterministically merge duplicate epochs and sort by `(Network, Station, Location, Channel, StartDate)`.
    pub fn normalize(&mut self) {
        let mut net_map: BTreeMap<(String, Option<i64>), NetworkEntry> = BTreeMap::new();
        let mut max_updated = self.latest_updated_ns;

        for net in self.networks.drain(..) {
            max_updated = max_updated.max(net.updated_ns);
            let key = (net.code.clone(), net.start_ns);
            match net_map.get_mut(&key) {
                Some(existing) => {
                    if existing.description.is_none() {
                        existing.description = net.description;
                    }
                    if existing.end_ns.is_none() {
                        existing.end_ns = net.end_ns;
                    }
                    if existing.source_id.is_none() {
                        existing.source_id = net.source_id;
                    }
                    existing.updated_ns = existing.updated_ns.max(net.updated_ns);
                    merge_station_entries(&mut existing.stations, net.stations);
                }
                None => {
                    net_map.insert(key, net);
                }
            }
        }

        let mut networks: Vec<NetworkEntry> = net_map.into_values().collect();
        for net in &mut networks {
            let mut sta_map: BTreeMap<(String, Option<i64>), StationEntry> = BTreeMap::new();
            for sta in net.stations.drain(..) {
                max_updated = max_updated.max(sta.updated_ns);
                let key = (sta.code.clone(), sta.start_ns);
                match sta_map.get_mut(&key) {
                    Some(existing) => {
                        if existing.site_name.is_empty() && !sta.site_name.is_empty() {
                            existing.site_name = sta.site_name;
                        }
                        if existing.end_ns.is_none() {
                            existing.end_ns = sta.end_ns;
                        }
                        existing.updated_ns = existing.updated_ns.max(sta.updated_ns);
                        merge_channel_entries(&mut existing.channels, sta.channels);
                    }
                    None => {
                        sta_map.insert(key, sta);
                    }
                }
            }
            let mut stations: Vec<StationEntry> = sta_map.into_values().collect();
            for sta in &mut stations {
                sta.channels.sort_by(|a, b| {
                    a.location
                        .cmp(&b.location)
                        .then_with(|| a.code.cmp(&b.code))
                        .then_with(|| a.start_ns.cmp(&b.start_ns))
                });
                for ch in &sta.channels {
                    max_updated = max_updated.max(ch.updated_ns);
                }
            }
            net.stations = stations;
        }

        self.networks = networks;
        self.latest_updated_ns = max_updated;
        self.content_etag = compute_content_etag(&self.networks, &self.response_blobs);
    }
}

fn merge_station_entries(target: &mut Vec<StationEntry>, incoming: Vec<StationEntry>) {
    for sta in incoming {
        if let Some(existing) = target
            .iter_mut()
            .find(|s| s.code == sta.code && s.start_ns == sta.start_ns)
        {
            if existing.site_name.is_empty() && !sta.site_name.is_empty() {
                existing.site_name = sta.site_name;
            }
            if existing.end_ns.is_none() {
                existing.end_ns = sta.end_ns;
            }
            existing.updated_ns = existing.updated_ns.max(sta.updated_ns);
            merge_channel_entries(&mut existing.channels, sta.channels);
        } else {
            target.push(sta);
        }
    }
}

fn merge_channel_entries(target: &mut Vec<ChannelEntry>, incoming: Vec<ChannelEntry>) {
    for ch in incoming {
        if let Some(existing) = target
            .iter_mut()
            .find(|c| c.location == ch.location && c.code == ch.code && c.start_ns == ch.start_ns)
        {
            if existing.response_blob_id.is_none() && ch.response_blob_id.is_some() {
                existing.response_blob_id = ch.response_blob_id;
            }
            existing.updated_ns = existing.updated_ns.max(ch.updated_ns);
        } else {
            target.push(ch);
        }
    }
}

fn compute_content_etag(networks: &[NetworkEntry], response_blobs: &[String]) -> String {
    let mut hasher = Sha256::new();
    hasher.update((networks.len() as u64).to_le_bytes());
    for net in networks {
        hasher.update(net.code.as_bytes());
        hasher.update([0]);
        hasher.update(net.updated_ns.to_le_bytes());
        hasher.update([net.restricted_status as u8]);
        hasher.update((net.stations.len() as u64).to_le_bytes());
        for sta in &net.stations {
            hasher.update(sta.code.as_bytes());
            hasher.update([0]);
            hasher.update(sta.updated_ns.to_le_bytes());
            hasher.update([sta.restricted_status as u8]);
            hasher.update((sta.channels.len() as u64).to_le_bytes());
            for ch in &sta.channels {
                hasher.update(ch.location.as_bytes());
                hasher.update([0]);
                hasher.update(ch.code.as_bytes());
                hasher.update([0]);
                hasher.update(ch.start_ns.unwrap_or(0).to_le_bytes());
                hasher.update(ch.updated_ns.to_le_bytes());
                hasher.update([ch.restricted_status as u8]);
                hasher.update(ch.response_blob_id.unwrap_or(u32::MAX).to_le_bytes());
            }
        }
    }
    hasher.update((response_blobs.len() as u64).to_le_bytes());
    for blob in response_blobs {
        hasher.update((blob.len() as u64).to_le_bytes());
        hasher.update(blob.as_bytes());
    }
    let digest: [u8; 32] = hasher.finalize().into();
    hex::encode(&digest[..8])
}

/// Lock-free `ArcSwap`-backed runtime handle for the two-tier `rkyv` `StationCache`.
#[derive(Debug)]
pub struct StationCache {
    data: ArcSwap<StationCacheData>,
    inventory_dir: Option<PathBuf>,
    cache_path: Option<PathBuf>,
}

impl StationCache {
    /// Construct an empty in-memory [`StationCache`] without backing paths.
    pub fn empty() -> Self {
        Self::from_data(StationCacheData::empty())
    }

    /// Construct an in-memory [`StationCache`] from pre-built [`StationCacheData`].
    pub fn from_data(mut data: StationCacheData) -> Self {
        data.normalize();
        Self {
            data: ArcSwap::from_pointee(data),
            inventory_dir: None,
            cache_path: None,
        }
    }

    /// Construct an empty [`StationCache`] bound to `inventory_dir` and `cache_path`.
    pub fn with_paths(inventory_dir: PathBuf, cache_path: PathBuf) -> Self {
        Self {
            data: ArcSwap::from_pointee(StationCacheData::empty()),
            inventory_dir: Some(inventory_dir),
            cache_path: Some(cache_path),
        }
    }

    /// Load a persisted `rkyv` cache from `cache_path`, or build from `inventory_dir` and save
    /// atomically if missing, stale, or corrupted.
    pub fn load_or_build(inventory_dir: &Path, cache_path: &Path) -> Result<Self, StationError> {
        if cache_path.is_file() {
            match Self::load_from_file(cache_path) {
                Ok(data) => {
                    if !inventory_dir_has_newer_file(inventory_dir, data.built_at_ns) {
                        return Ok(Self {
                            data: ArcSwap::from_pointee(data),
                            inventory_dir: Some(inventory_dir.to_path_buf()),
                            cache_path: Some(cache_path.to_path_buf()),
                        });
                    }
                }
                Err(_) => {
                    // Rebuild below if cache file is unreadable, corrupted, or schema-mismatched.
                }
            }
        }

        let data = Self::build_from_dir(inventory_dir)?;
        if inventory_dir.is_dir() || !data.networks.is_empty() {
            Self::save_atomic(cache_path, &data)?;
        }
        Ok(Self {
            data: ArcSwap::from_pointee(data),
            inventory_dir: Some(inventory_dir.to_path_buf()),
            cache_path: Some(cache_path.to_path_buf()),
        })
    }

    /// Deserialize and validate a `StationCacheData` snapshot from disk via safe `rkyv` 0.8 APIs.
    pub fn load_from_file(cache_path: &Path) -> Result<StationCacheData, StationError> {
        let bytes = fs::read(cache_path).map_err(|source| StationError::Io {
            path: cache_path.to_path_buf(),
            source,
        })?;
        let data = rkyv::from_bytes::<StationCacheData, rkyv::rancor::Error>(&bytes)
            .map_err(|e| StationError::CacheCodec(e.to_string()))?;
        if data.schema_version != STATION_CACHE_SCHEMA_VERSION {
            return Err(StationError::SchemaMismatch {
                found: data.schema_version,
                expected: STATION_CACHE_SCHEMA_VERSION,
            });
        }
        Ok(data)
    }

    /// Serialize `data` via safe `rkyv::to_bytes` and persist atomically (`tmp.<pid>` + `rename`).
    pub fn save_atomic(cache_path: &Path, data: &StationCacheData) -> Result<(), StationError> {
        if let Some(parent) = cache_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|source| StationError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }

        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(data)
            .map_err(|e| StationError::CacheCodec(e.to_string()))?;

        let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let file_name = cache_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("station-cache.rkyv");
        let tmp_name = format!("{file_name}.tmp.{}.{seq}", std::process::id());
        let tmp_path = cache_path.with_file_name(tmp_name);

        let write_res = (|| -> Result<(), std::io::Error> {
            let mut file = fs::File::create(&tmp_path)?;
            file.write_all(&encoded)?;
            file.sync_all()?;
            Ok(())
        })();
        if let Err(source) = write_res {
            let _ = fs::remove_file(&tmp_path);
            return Err(StationError::Io {
                path: tmp_path,
                source,
            });
        }

        fs::rename(&tmp_path, cache_path).map_err(|source| {
            let _ = fs::remove_file(&tmp_path);
            StationError::Io {
                path: cache_path.to_path_buf(),
                source,
            }
        })?;
        Ok(())
    }

    /// Parse all inventory files under `inventory_dir` into a normalized, deduplicated two-tier cache.
    pub fn build_from_dir(inventory_dir: &Path) -> Result<StationCacheData, StationError> {
        let mut combined = StationCacheData::empty();
        if !inventory_dir.is_dir() {
            return Ok(combined);
        }

        let files = collect_inventory_files(inventory_dir)?;
        let mut pool = ResponsePoolBuilder::new();
        for path in files {
            let parsed = parse_inventory_file(&path)?;
            combined.merge_from(parsed, &mut pool);
        }
        combined.response_blobs = pool.into_blobs();
        combined.built_at_ns = current_utc_nstime().as_nanos();
        combined.normalize();
        Ok(combined)
    }

    /// Rebuild from configured `inventory_dir`, persist atomically to `cache_path` if set, and
    /// atomically swap the in-memory `ArcSwap` snapshot without blocking in-flight readers.
    pub fn rebuild(&self) -> Result<bool, StationError> {
        let Some(inv_dir) = self.inventory_dir.as_deref() else {
            return Ok(false);
        };
        let next = Self::build_from_dir(inv_dir)?;
        if let Some(cache_path) = self.cache_path.as_deref()
            && (inv_dir.is_dir() || !next.networks.is_empty())
        {
            Self::save_atomic(cache_path, &next)?;
        }
        let changed = self.snapshot().content_etag != next.content_etag;
        self.data.store(Arc::new(next));
        Ok(changed)
    }

    /// Atomically replace the active [`StationCacheData`] snapshot in memory.
    pub fn swap(&self, mut next: StationCacheData) {
        next.normalize();
        self.data.store(Arc::new(next));
    }

    /// Lock-free load of the active [`StationCacheData`] snapshot.
    pub fn snapshot(&self) -> Arc<StationCacheData> {
        self.data.load_full()
    }

    /// Configured inventory directory, if bound.
    pub fn inventory_dir(&self) -> Option<&Path> {
        self.inventory_dir.as_deref()
    }

    /// Configured `rkyv` disk cache path, if bound.
    pub fn cache_path(&self) -> Option<&Path> {
        self.cache_path.as_deref()
    }
}

fn inventory_dir_has_newer_file(dir: &Path, built_at_ns: i64) -> bool {
    let Ok(files) = collect_inventory_files(dir) else {
        return false;
    };
    for path in files {
        if let Ok(meta) = fs::metadata(&path)
            && let Ok(modified) = meta.modified()
            && system_time_to_ns(modified) > built_at_ns
        {
            return true;
        }
    }
    false
}

/// Convert a [`SystemTime`] into signed nanoseconds since the Unix epoch.
pub fn system_time_to_ns(st: SystemTime) -> i64 {
    match st.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(err) => {
            let d = err.duration();
            i64::try_from(d.as_nanos()).map(|n| -n).unwrap_or(i64::MIN)
        }
    }
}
