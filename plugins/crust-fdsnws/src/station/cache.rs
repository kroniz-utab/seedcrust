use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use crust_plugin_sdk::log_structured;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::error::current_utc_nstime;
use crate::station::parser::{collect_inventory_files, parse_inventory_file};

/// Binary cache schema version stored in `var/cache/crust-fdsnws/station-cache.rkyv`.
pub const STATION_CACHE_SCHEMA_VERSION: u32 = 2;

/// Maximum permitted `station-cache.rkyv` size (512 MiB) to guard against OOM on corrupt files.
pub const MAX_STATION_CACHE_FILE_BYTES: u64 = 512 * 1024 * 1024;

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

    /// Merge two restriction states (`Open` + `Closed` -> `Partial`).
    pub const fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Open, Self::Open) => Self::Open,
            (Self::Closed, Self::Closed) => Self::Closed,
            _ => Self::Partial,
        }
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
    pub has_coordinates: bool,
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
    /// Sorted manifest of `(rel_path, size_bytes, mtime_ns)` for source inventory invalidation.
    pub source_manifest: Vec<(String, u64, i64)>,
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
            source_manifest: Vec::new(),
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

    /// Deterministically merge duplicate epochs in `O(N log N)` and sort by
    /// `(Network, Station, Location, Channel, StartDate)`, propagating `max(updated_ns)` upward.
    pub fn normalize(&mut self) {
        let mut net_map: BTreeMap<(String, Option<i64>), (NetworkEntry, bool)> = BTreeMap::new();
        let mut max_updated = self.latest_updated_ns;

        for net in self.networks.drain(..) {
            max_updated = max_updated.max(net.updated_ns);
            let key = (net.code.clone(), net.start_ns);
            match net_map.get_mut(&key) {
                Some((existing, merged)) => {
                    *merged = true;
                    merge_network_fields(existing, net);
                }
                None => {
                    net_map.insert(key, (net, false));
                }
            }
        }

        let mut networks = Vec::with_capacity(net_map.len());
        for (mut net, net_merged) in net_map.into_values() {
            let mut sta_map: BTreeMap<(String, Option<i64>), StationEntry> = BTreeMap::new();
            for sta in net.stations.drain(..) {
                max_updated = max_updated.max(sta.updated_ns);
                let key = (sta.code.clone(), sta.start_ns);
                match sta_map.get_mut(&key) {
                    Some(existing) => merge_station_fields(existing, sta),
                    None => {
                        sta_map.insert(key, sta);
                    }
                }
            }

            let mut stations = Vec::with_capacity(sta_map.len());
            for mut sta in sta_map.into_values() {
                let mut chan_map: BTreeMap<(String, String, Option<i64>), ChannelEntry> =
                    BTreeMap::new();
                for ch in sta.channels.drain(..) {
                    let key = (ch.location.clone(), ch.code.clone(), ch.start_ns);
                    match chan_map.get_mut(&key) {
                        Some(existing) => merge_channel_fields(existing, ch),
                        None => {
                            chan_map.insert(key, ch);
                        }
                    }
                }
                sta.channels = chan_map.into_values().collect();
                for ch in &sta.channels {
                    sta.updated_ns = sta.updated_ns.max(ch.updated_ns);
                }
                net.updated_ns = net.updated_ns.max(sta.updated_ns);
                max_updated = max_updated.max(sta.updated_ns);
                stations.push(sta);
            }

            net.stations = stations;
            if net_merged {
                net.total_number_stations = if net.stations.is_empty() {
                    None
                } else {
                    u32::try_from(net.stations.len()).ok()
                };
            }
            max_updated = max_updated.max(net.updated_ns);
            networks.push(net);
        }

        self.networks = networks;
        self.latest_updated_ns = max_updated;
        self.content_etag = compute_content_etag(&self.networks, &self.response_blobs);
    }
}

fn extend_unique<T: PartialEq>(dst: &mut Vec<T>, incoming: Vec<T>) {
    for item in incoming {
        if !dst.contains(&item) {
            dst.push(item);
        }
    }
}

fn merge_network_fields(existing: &mut NetworkEntry, incoming: NetworkEntry) {
    if existing.description.is_none() {
        existing.description = incoming.description;
    }
    if existing.end_ns.is_none() {
        existing.end_ns = incoming.end_ns;
    }
    if existing.source_id.is_none() {
        existing.source_id = incoming.source_id;
    }
    if existing.alternate_code.is_none() {
        existing.alternate_code = incoming.alternate_code;
    }
    if existing.historical_code.is_none() {
        existing.historical_code = incoming.historical_code;
    }
    existing.updated_ns = existing.updated_ns.max(incoming.updated_ns);
    existing.restricted_status = existing.restricted_status.merge(incoming.restricted_status);
    extend_unique(&mut existing.identifiers, incoming.identifiers);
    extend_unique(&mut existing.comments, incoming.comments);
    extend_unique(&mut existing.operators, incoming.operators);
    existing.total_number_stations = None;
    existing.stations.extend(incoming.stations);
}

fn merge_station_fields(existing: &mut StationEntry, incoming: StationEntry) {
    if existing.site_name.is_empty() && !incoming.site_name.is_empty() {
        existing.site_name = incoming.site_name;
    }
    if existing.site_country.is_none() {
        existing.site_country = incoming.site_country;
    }
    if existing.vault.is_none() {
        existing.vault = incoming.vault;
    }
    if existing.geology.is_none() {
        existing.geology = incoming.geology;
    }
    if existing.water_level.is_none() {
        existing.water_level = incoming.water_level;
    }
    if !existing.has_coordinates && incoming.has_coordinates {
        existing.latitude = incoming.latitude;
        existing.longitude = incoming.longitude;
        existing.elevation = incoming.elevation;
        existing.has_coordinates = true;
    }
    if existing.end_ns.is_none() {
        existing.end_ns = incoming.end_ns;
    }
    if existing.creation_ns.is_none() {
        existing.creation_ns = incoming.creation_ns;
    }
    if existing.termination_ns.is_none() {
        existing.termination_ns = incoming.termination_ns;
    }
    if existing.source_id.is_none() {
        existing.source_id = incoming.source_id;
    }
    if existing.alternate_code.is_none() {
        existing.alternate_code = incoming.alternate_code;
    }
    if existing.historical_code.is_none() {
        existing.historical_code = incoming.historical_code;
    }
    existing.updated_ns = existing.updated_ns.max(incoming.updated_ns);
    existing.restricted_status = existing.restricted_status.merge(incoming.restricted_status);
    extend_unique(&mut existing.identifiers, incoming.identifiers);
    extend_unique(&mut existing.comments, incoming.comments);
    extend_unique(&mut existing.operators, incoming.operators);
    extend_unique(&mut existing.equipment, incoming.equipment);
    existing.channels.extend(incoming.channels);
}

fn merge_channel_fields(existing: &mut ChannelEntry, incoming: ChannelEntry) {
    if existing.response_blob_id.is_none() && incoming.response_blob_id.is_some() {
        existing.response_blob_id = incoming.response_blob_id;
    }
    if existing.scale.is_none() {
        existing.scale = incoming.scale;
    }
    if existing.scale_freq.is_none() {
        existing.scale_freq = incoming.scale_freq;
    }
    if existing.scale_units.is_none() {
        existing.scale_units = incoming.scale_units;
    }
    if existing.sensor_description.is_empty() && !incoming.sensor_description.is_empty() {
        existing.sensor_description = incoming.sensor_description;
    }
    if existing.sensor.is_none() {
        existing.sensor = incoming.sensor;
    }
    if existing.pre_amplifier.is_none() {
        existing.pre_amplifier = incoming.pre_amplifier;
    }
    if existing.data_logger.is_none() {
        existing.data_logger = incoming.data_logger;
    }
    if existing.end_ns.is_none() {
        existing.end_ns = incoming.end_ns;
    }
    existing.updated_ns = existing.updated_ns.max(incoming.updated_ns);
    existing.restricted_status = existing.restricted_status.merge(incoming.restricted_status);
    extend_unique(&mut existing.identifiers, incoming.identifiers);
    extend_unique(&mut existing.comments, incoming.comments);
    extend_unique(&mut existing.equipment, incoming.equipment);
    extend_unique(&mut existing.types, incoming.types);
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

fn compute_source_manifest(inventory_dir: &Path, files: &[PathBuf]) -> Vec<(String, u64, i64)> {
    let mut manifest = Vec::with_capacity(files.len());
    for path in files {
        let rel = path
            .strip_prefix(inventory_dir)
            .unwrap_or(path)
            .to_string_lossy()
            .into_owned();
        if let Ok(meta) = fs::metadata(path) {
            let size = meta.len();
            let mtime_ns = meta.modified().map(system_time_to_ns).unwrap_or(0);
            manifest.push((rel, size, mtime_ns));
        }
    }
    manifest.sort_by(|a, b| a.0.cmp(&b.0));
    manifest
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

    /// Construct a [`StationCache`] from pre-built [`StationCacheData`] while binding
    /// `inventory_dir` and `cache_path` for future watcher/fallback rebuilds (without writing to disk).
    pub fn from_data_with_paths(
        mut data: StationCacheData,
        inventory_dir: PathBuf,
        cache_path: PathBuf,
    ) -> Self {
        data.normalize();
        Self {
            data: ArcSwap::from_pointee(data),
            inventory_dir: Some(inventory_dir),
            cache_path: Some(cache_path),
        }
    }

    /// Load a persisted `rkyv` cache from `cache_path`, or build from `inventory_dir` and save
    /// atomically if missing, stale (via `source_manifest` comparison), or corrupted.
    pub fn load_or_build(inventory_dir: &Path, cache_path: &Path) -> Result<Self, StationError> {
        if cache_path.is_file() {
            match Self::load_from_file(cache_path) {
                Ok(data) => {
                    let live_files = collect_inventory_files(inventory_dir).unwrap_or_default();
                    let live_manifest = compute_source_manifest(inventory_dir, &live_files);
                    if data.source_manifest == live_manifest {
                        return Ok(Self {
                            data: ArcSwap::from_pointee(data),
                            inventory_dir: Some(inventory_dir.to_path_buf()),
                            cache_path: Some(cache_path.to_path_buf()),
                        });
                    }
                }
                Err(_) => {
                    // Rebuild below if cache file is unreadable, oversized, corrupted, or schema-mismatched.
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
        let meta = fs::metadata(cache_path).map_err(|source| StationError::Io {
            path: cache_path.to_path_buf(),
            source,
        })?;
        if meta.len() > MAX_STATION_CACHE_FILE_BYTES {
            return Err(StationError::CacheCodec(format!(
                "station cache file '{}' size {} bytes exceeds maximum allowed {} bytes",
                cache_path.display(),
                meta.len(),
                MAX_STATION_CACHE_FILE_BYTES
            )));
        }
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

    /// Parse all recognized inventory files under `inventory_dir` into a normalized, deduplicated
    /// two-tier cache, logging a `WARN` and skipping individual corrupt or unrecognized files.
    pub fn build_from_dir(inventory_dir: &Path) -> Result<StationCacheData, StationError> {
        let mut combined = StationCacheData::empty();
        if !inventory_dir.is_dir() {
            return Ok(combined);
        }

        let files = collect_inventory_files(inventory_dir)?;
        let manifest = compute_source_manifest(inventory_dir, &files);
        let mut pool = ResponsePoolBuilder::new();
        for path in &files {
            match parse_inventory_file(path) {
                Ok(parsed) => combined.merge_from(parsed, &mut pool),
                Err(err) => {
                    log_structured(
                        "WARN",
                        "crust-fdsnws",
                        &format!(
                            "skipping unreadable or unrecognized inventory file '{}': {err}",
                            path.display()
                        ),
                    );
                }
            }
        }
        combined.source_manifest = manifest;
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
        self.swap_normalized(next);
        Ok(changed)
    }

    /// Atomically replace the active [`StationCacheData`] snapshot in memory, normalizing first.
    pub fn swap(&self, mut next: StationCacheData) {
        next.normalize();
        self.swap_normalized(next);
    }

    /// Atomically store an already-normalized [`StationCacheData`] snapshot in memory.
    pub(crate) fn swap_normalized(&self, next: StationCacheData) {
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
