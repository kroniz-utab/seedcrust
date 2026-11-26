use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crust_config::{CrustRoot, ResolveRequest, StationId, resolve_config};
use crust_inventory::InventoryReader;
use crust_mseed::{NsTime, RecordHeader};
use crust_plugin_sdk::{PluginContext, ScopeFilter, ScopeRule, ScopedStation};
use crust_slink_proto::glob_match;
use serde::Serialize;

use crate::config::WatcherConfig;
use crate::latency::{
    ChannelBand, StationRollup, StatusSeverity, StreamRollupInput, classify_severity,
    compute_latencies, rollup_station, slmon_status_name, slmon_tier,
};
use crate::persistence::{PersistedState, PersistedStation, PersistedStream, STATE_SCHEMA_VERSION};
use crate::slink_info::ParsedInfo;

/// Return current UTC wall-clock time as signed nanoseconds since Unix epoch.
pub fn current_unix_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Format optional nanosecond timestamp as ISO-8601 UTC (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn format_opt_ns(ns: Option<i64>) -> Option<String> {
    ns.map(|v| NsTime(v).to_string())
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StationKey {
    pub network: String,
    pub station: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamKey {
    pub target: String,
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub data_type: String,
}

#[derive(Debug, Clone)]
pub struct StationRecord {
    pub network: String,
    pub station: String,
    pub description: String,
    pub targets: BTreeSet<String>,
    pub groups: BTreeSet<String>,
}

#[derive(Debug, Clone)]
pub struct StreamRecordState {
    pub key: StreamKey,
    pub group: Option<String>,
    pub begin_time_ns: Option<i64>,
    pub last_data_ns: Option<i64>,
    pub last_feed_ns: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct GapRecord {
    pub target: String,
    pub group: Option<String>,
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub data_type: String,
    pub begin_time_ns: i64,
    pub end_time_ns: i64,
}

#[derive(Debug, Clone, Default)]
pub struct TargetHealthState {
    pub name: String,
    pub group: Option<String>,
    pub healthy: bool,
    pub last_poll_ns: Option<i64>,
    pub last_error: Option<String>,
}

/// Coordinates and tags loaded from CrustComP `MmapInventory` + `Station Binding` config.
#[derive(Debug, Clone)]
pub struct InventoryLookup {
    pub root: Option<CrustRoot>,
    pub plugin_name: String,
    pub default_tags: Vec<String>,
    pub stations: HashMap<StationKey, InventoryStationMeta>,
}

#[derive(Debug, Clone)]
pub struct InventoryStationMeta {
    pub coordinates: StationCoordinates,
    pub site_name: String,
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct StationCoordinates {
    pub lat: f64,
    pub lon: f64,
    pub elev: f64,
}

impl Default for InventoryLookup {
    fn default() -> Self {
        Self {
            root: None,
            plugin_name: "crust-watcher".to_string(),
            default_tags: Vec::new(),
            stations: HashMap::new(),
        }
    }
}

impl InventoryLookup {
    /// Extract station coordinates and cached tags from an active [`PluginContext`].
    pub fn from_context(ctx: &PluginContext) -> Self {
        let mut stations = HashMap::new();
        if let Some(inv) = ctx.inventory() {
            for sta in inv.stations() {
                let key = StationKey {
                    network: sta.network.to_string(),
                    station: sta.code.to_string(),
                };
                let tags = ctx.cached_station_tags(sta.network, sta.code).to_vec();
                stations.insert(
                    key,
                    InventoryStationMeta {
                        coordinates: StationCoordinates {
                            lat: sta.latitude,
                            lon: sta.longitude,
                            elev: sta.elevation,
                        },
                        site_name: sta.site_name.to_string(),
                        tags,
                    },
                );
            }
        }
        Self {
            root: Some(ctx.root().clone()),
            plugin_name: ctx.plugin_name().to_string(),
            default_tags: ctx.config().tags().to_vec(),
            stations,
        }
    }

    /// Resolve tags for a station from `MmapInventory` cache or fallback `Station Binding`.
    pub fn tags_for(
        &self,
        network: &str,
        station: &str,
        extra: &HashMap<StationKey, Vec<String>>,
    ) -> Vec<String> {
        let key = StationKey {
            network: network.to_string(),
            station: station.to_string(),
        };
        if let Some(meta) = self.stations.get(&key) {
            return meta.tags.clone();
        }
        if let Some(cached) = extra.get(&key) {
            return cached.clone();
        }
        self.default_tags.clone()
    }

    pub fn coordinates_for(&self, network: &str, station: &str) -> Option<&StationCoordinates> {
        let key = StationKey {
            network: network.to_string(),
            station: station.to_string(),
        };
        self.stations.get(&key).map(|m| &m.coordinates)
    }

    pub fn site_name_for(&self, network: &str, station: &str) -> Option<&str> {
        let key = StationKey {
            network: network.to_string(),
            station: station.to_string(),
        };
        self.stations
            .get(&key)
            .map(|m| m.site_name.as_str())
            .filter(|s| !s.is_empty())
    }
}

/// Active CrustComP `Scope` and `AssignStations` visibility state.
#[derive(Debug, Clone, Default)]
pub struct VisibilityState {
    pub assigned_stations: Option<BTreeSet<String>>,
    pub fencing_generation: u64,
    pub scope_rules: Vec<String>,
    pub parsed_scope: Vec<ScopeRule>,
}

impl VisibilityState {
    pub fn set_assigned(&mut self, generation: u64, stations: &[String]) {
        if generation <= self.fencing_generation {
            return;
        }
        self.fencing_generation = generation;
        self.assigned_stations = Some(stations.iter().cloned().collect());
    }

    pub fn unassign(&mut self, generation: u64, stations: &[String]) {
        if generation <= self.fencing_generation {
            return;
        }
        self.fencing_generation = generation;
        let set = self.assigned_stations.get_or_insert_with(BTreeSet::new);
        for s in stations {
            set.remove(s);
        }
    }

    pub fn set_scope(&mut self, rules: &[String]) -> Result<(), String> {
        let parsed = ScopeFilter::parse_rules(rules)?;
        self.scope_rules = rules.to_vec();
        self.parsed_scope = parsed;
        Ok(())
    }

    pub fn allows(&self, network: &str, station: &str, tags: &[String]) -> bool {
        if let Some(assigned) = &self.assigned_stations {
            if assigned.is_empty() {
                return false;
            }
            let dot_id = format!("{network}.{station}");
            if !assigned.contains(&dot_id) {
                return false;
            }
        }
        let scoped = ScopedStation {
            network,
            station,
            tags,
        };
        ScopeFilter::matches_parsed(&self.parsed_scope, &scoped)
    }
}

/// Query filters for `/api/v1/*` endpoints.
#[derive(Debug, Clone, Default)]
pub struct ApiFilter {
    pub net: Option<String>,
    pub sta: Option<String>,
    pub tag: Option<String>,
    pub status: Option<String>,
    pub group: Option<String>,
    pub band: Option<String>,
    pub loc: Option<String>,
    pub cha: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub plugin: &'static str,
    pub version: &'static str,
    pub uptime_secs: u64,
    pub targets_total: usize,
    pub targets_healthy: usize,
    pub last_poll_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SummaryResponse {
    pub generated_at: String,
    pub total_stations: usize,
    pub active_stations: usize,
    pub counts: StatusCounts,
    pub total_streams: usize,
    pub total_gaps: usize,
    pub networks: Vec<NetworkSummary>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct StatusCounts {
    pub ok: usize,
    pub warn: usize,
    pub critical: usize,
    pub offline: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct NetworkSummary {
    pub network: String,
    pub total: usize,
    pub active: usize,
    pub ok: usize,
    pub warn: usize,
    pub critical: usize,
    pub offline: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct StationsListResponse {
    pub generated_at: String,
    pub count: usize,
    pub stations: Vec<StationSummaryDto>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StationSummaryDto {
    pub id: String,
    pub network: String,
    pub station: String,
    pub description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub site_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coordinates: Option<StationCoordinates>,
    pub tags: Vec<String>,
    pub targets: Vec<String>,
    pub groups: Vec<String>,
    pub primary_band: String,
    pub status: &'static str,
    pub slmon_tier: u8,
    pub slmon_status: &'static str,
    pub data_latency_secs: Option<f64>,
    pub feed_latency_secs: Option<f64>,
    pub diff_latency_secs: Option<f64>,
    pub last_data: Option<String>,
    pub last_feed: Option<String>,
    pub stream_count: usize,
    pub gap_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct StationDetailDto {
    pub id: String,
    pub network: String,
    pub station: String,
    pub description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub site_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coordinates: Option<StationCoordinates>,
    pub tags: Vec<String>,
    pub targets: Vec<String>,
    pub groups: Vec<String>,
    pub primary_band: String,
    pub status: &'static str,
    pub slmon_tier: u8,
    pub slmon_status: &'static str,
    pub data_latency_secs: Option<f64>,
    pub feed_latency_secs: Option<f64>,
    pub diff_latency_secs: Option<f64>,
    pub last_data: Option<String>,
    pub last_feed: Option<String>,
    pub streams: Vec<StreamDto>,
    pub gaps: Vec<GapDto>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamsListResponse {
    pub generated_at: String,
    pub count: usize,
    pub streams: Vec<StreamDto>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamDto {
    pub target: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub data_type: String,
    pub band: String,
    pub status: &'static str,
    pub slmon_tier: u8,
    pub slmon_status: &'static str,
    pub data_latency_secs: Option<f64>,
    pub feed_latency_secs: Option<f64>,
    pub diff_latency_secs: Option<f64>,
    pub begin_time: Option<String>,
    pub last_data: Option<String>,
    pub last_feed: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GapsListResponse {
    pub generated_at: String,
    pub count: usize,
    pub gaps: Vec<GapDto>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GapDto {
    pub target: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub data_type: String,
    pub begin_time: String,
    pub end_time: String,
    pub duration_secs: f64,
}

/// Central thread-safe watcher state shared between ingestion tasks, control hooks, and `axum` HTTP handlers.
pub struct WatcherStore {
    pub config: WatcherConfig,
    pub inventory: InventoryLookup,
    pub visibility: VisibilityState,
    pub extra_station_tags: HashMap<StationKey, Vec<String>>,
    pub targets: BTreeMap<String, TargetHealthState>,
    pub stations: BTreeMap<StationKey, StationRecord>,
    pub streams: BTreeMap<StreamKey, StreamRecordState>,
    pub gaps: Vec<GapRecord>,
    pub started_at: Instant,
    pub last_poll_ns: Option<i64>,
    pub dirty: bool,
}

impl WatcherStore {
    pub fn new(config: WatcherConfig, inventory: InventoryLookup) -> Self {
        let mut targets = BTreeMap::new();
        for t in &config.targets {
            targets.insert(
                t.name.clone(),
                TargetHealthState {
                    name: t.name.clone(),
                    group: t.group.clone(),
                    healthy: false,
                    last_poll_ns: None,
                    last_error: None,
                },
            );
        }
        Self {
            config,
            inventory,
            visibility: VisibilityState::default(),
            extra_station_tags: HashMap::new(),
            targets,
            stations: BTreeMap::new(),
            streams: BTreeMap::new(),
            gaps: Vec::new(),
            started_at: Instant::now(),
            last_poll_ns: None,
            dirty: false,
        }
    }

    pub fn update_config_and_inventory(
        &mut self,
        config: WatcherConfig,
        inventory: InventoryLookup,
    ) {
        let mut next_targets = BTreeMap::new();
        for t in &config.targets {
            let mut existing = self
                .targets
                .get(&t.name)
                .cloned()
                .unwrap_or(TargetHealthState {
                    name: t.name.clone(),
                    group: t.group.clone(),
                    healthy: false,
                    last_poll_ns: None,
                    last_error: None,
                });
            existing.group = t.group.clone();
            next_targets.insert(t.name.clone(), existing);
        }
        self.targets = next_targets;
        self.config = config;
        self.inventory = inventory;
        self.extra_station_tags.clear();
    }

    pub fn record_target_ok(&mut self, target_name: &str, group: Option<&str>, poll_now_ns: i64) {
        let entry = self
            .targets
            .entry(target_name.to_string())
            .or_insert_with(|| TargetHealthState {
                name: target_name.to_string(),
                group: group.map(ToString::to_string),
                healthy: true,
                last_poll_ns: Some(poll_now_ns),
                last_error: None,
            });
        entry.group = group.map(ToString::to_string);
        entry.healthy = true;
        entry.last_poll_ns = Some(poll_now_ns);
        entry.last_error = None;
        self.last_poll_ns = Some(poll_now_ns);
    }

    pub fn record_target_error(&mut self, target_name: &str, group: Option<&str>, err: String) {
        let entry = self
            .targets
            .entry(target_name.to_string())
            .or_insert_with(|| TargetHealthState {
                name: target_name.to_string(),
                group: group.map(ToString::to_string),
                healthy: false,
                last_poll_ns: None,
                last_error: None,
            });
        entry.group = group.map(ToString::to_string);
        entry.healthy = false;
        entry.last_error = Some(err);
    }

    fn ensure_station_tags_cached(&mut self, network: &str, station: &str) {
        let key = StationKey {
            network: network.to_string(),
            station: station.to_string(),
        };
        if self.inventory.stations.contains_key(&key) || self.extra_station_tags.contains_key(&key)
        {
            return;
        }
        let Some(root) = &self.inventory.root else {
            return;
        };
        let Ok(sta_id) = StationId::parse(&format!("{network}.{station}")) else {
            return;
        };
        if let Ok(resolved) = resolve_config(
            root,
            &ResolveRequest::new(&self.inventory.plugin_name).with_station(Some(sta_id)),
        ) {
            self.extra_station_tags
                .insert(key, resolved.tags().to_vec());
        }
    }

    /// Apply a parsed `INFO STATIONS` / `INFO STREAMS` / `INFO GAPS` payload for a target.
    pub fn apply_info(
        &mut self,
        target_name: &str,
        group: Option<&str>,
        station_filters: &[String],
        info: ParsedInfo,
        poll_now_ns: i64,
        replace_gaps: bool,
    ) {
        if replace_gaps {
            self.gaps.retain(|g| g.target != target_name);
        }

        for sta in info.stations {
            if !station_matches_target_filters(&sta.network, &sta.station, station_filters) {
                continue;
            }
            self.ensure_station_tags_cached(&sta.network, &sta.station);

            let sta_key = StationKey {
                network: sta.network.clone(),
                station: sta.station.clone(),
            };
            let entry = self
                .stations
                .entry(sta_key)
                .or_insert_with(|| StationRecord {
                    network: sta.network.clone(),
                    station: sta.station.clone(),
                    description: sta.description.clone(),
                    targets: BTreeSet::new(),
                    groups: BTreeSet::new(),
                });
            if !sta.description.is_empty() {
                entry.description = sta.description;
            }
            entry.targets.insert(target_name.to_string());
            if let Some(g) = group {
                entry.groups.insert(g.to_string());
            }

            for strm in sta.streams {
                let sk = StreamKey {
                    target: target_name.to_string(),
                    network: sta.network.clone(),
                    station: sta.station.clone(),
                    location: strm.location,
                    channel: strm.channel,
                    data_type: strm.data_type,
                };
                match self.streams.get_mut(&sk) {
                    Some(existing) => {
                        if strm.begin_time_ns.is_some() {
                            existing.begin_time_ns = strm.begin_time_ns;
                        }
                        if let Some(new_end) = strm.end_time_ns {
                            let advanced = existing.last_data_ns.is_none_or(|prev| new_end > prev);
                            if advanced {
                                existing.last_data_ns = Some(new_end);
                                existing.last_feed_ns = Some(poll_now_ns);
                                self.dirty = true;
                            }
                        }
                        existing.group = group.map(ToString::to_string);
                    }
                    None => {
                        // On initial INFO discovery, match slmon2.py: last_feed defaults to last_data.
                        let last_feed_ns = strm.end_time_ns;
                        self.streams.insert(
                            sk.clone(),
                            StreamRecordState {
                                key: sk,
                                group: group.map(ToString::to_string),
                                begin_time_ns: strm.begin_time_ns,
                                last_data_ns: strm.end_time_ns,
                                last_feed_ns,
                            },
                        );
                        self.dirty = true;
                    }
                }
            }

            if replace_gaps {
                for g in sta.gaps {
                    self.gaps.push(GapRecord {
                        target: target_name.to_string(),
                        group: group.map(ToString::to_string),
                        network: sta.network.clone(),
                        station: sta.station.clone(),
                        location: g.location,
                        channel: g.channel,
                        data_type: g.data_type,
                        begin_time_ns: g.begin_time_ns,
                        end_time_ns: g.end_time_ns,
                    });
                }
            }
        }
        self.record_target_ok(target_name, group, poll_now_ns);
    }

    /// Update stream state from a live miniSEED record header (`shm://`, `slink://`, `slinks://`).
    pub fn apply_waveform_header(
        &mut self,
        target_name: &str,
        group: Option<&str>,
        station_filters: &[String],
        hdr: &RecordHeader<'_>,
        recv_now_ns: i64,
    ) {
        let network = hdr.source_id.network().to_string();
        let station = hdr.source_id.station().to_string();
        if !station_matches_target_filters(&network, &station, station_filters) {
            return;
        }
        self.ensure_station_tags_cached(&network, &station);

        let location = hdr.source_id.location().to_string();
        let channel = format!(
            "{}{}{}",
            hdr.source_id.band(),
            hdr.source_id.source(),
            hdr.source_id.subsource()
        );
        let data_type = hdr
            .v2
            .as_ref()
            .map(|v2| v2.data_quality.to_string())
            .unwrap_or_else(|| "D".to_string());

        let sta_key = StationKey {
            network: network.clone(),
            station: station.clone(),
        };
        let sta_entry = self
            .stations
            .entry(sta_key)
            .or_insert_with(|| StationRecord {
                network: network.clone(),
                station: station.clone(),
                description: String::new(),
                targets: BTreeSet::new(),
                groups: BTreeSet::new(),
            });
        sta_entry.targets.insert(target_name.to_string());
        if let Some(g) = group {
            sta_entry.groups.insert(g.to_string());
        }

        let end_ns = hdr.end_time().as_nanos();
        let start_ns = hdr.start_time.as_nanos();
        let sk = StreamKey {
            target: target_name.to_string(),
            network,
            station,
            location,
            channel,
            data_type,
        };
        match self.streams.get_mut(&sk) {
            Some(existing) => {
                if existing.begin_time_ns.is_none() {
                    existing.begin_time_ns = Some(start_ns);
                }
                if existing.last_data_ns.is_none_or(|prev| end_ns >= prev) {
                    existing.last_data_ns = Some(end_ns);
                }
                existing.last_feed_ns = Some(recv_now_ns);
                existing.group = group.map(ToString::to_string);
            }
            None => {
                self.streams.insert(
                    sk.clone(),
                    StreamRecordState {
                        key: sk,
                        group: group.map(ToString::to_string),
                        begin_time_ns: Some(start_ns),
                        last_data_ns: Some(end_ns),
                        last_feed_ns: Some(recv_now_ns),
                    },
                );
            }
        }
        self.record_target_ok(target_name, group, recv_now_ns);
        self.dirty = true;
    }

    pub fn snapshot_for_persistence(&self, now_ns: i64) -> PersistedState {
        let stations = self
            .stations
            .values()
            .flat_map(|sta| {
                let group = sta.groups.iter().next().cloned();
                sta.targets.iter().map(move |target| PersistedStation {
                    target: target.clone(),
                    network: sta.network.clone(),
                    station: sta.station.clone(),
                    description: sta.description.clone(),
                    group: group.clone(),
                })
            })
            .collect();

        let streams = self
            .streams
            .values()
            .map(|st| PersistedStream {
                target: st.key.target.clone(),
                network: st.key.network.clone(),
                station: st.key.station.clone(),
                location: st.key.location.clone(),
                channel: st.key.channel.clone(),
                data_type: st.key.data_type.clone(),
                begin_time_ns: st.begin_time_ns,
                last_data_ns: st.last_data_ns,
                last_feed_ns: st.last_feed_ns,
            })
            .collect();

        PersistedState {
            schema_version: STATE_SCHEMA_VERSION,
            saved_at_ns: now_ns,
            stations,
            streams,
        }
    }

    pub fn restore_from_persistence(&mut self, persisted: PersistedState) {
        for sta in persisted.stations {
            self.ensure_station_tags_cached(&sta.network, &sta.station);
            let key = StationKey {
                network: sta.network.clone(),
                station: sta.station.clone(),
            };
            let entry = self.stations.entry(key).or_insert_with(|| StationRecord {
                network: sta.network,
                station: sta.station,
                description: sta.description.clone(),
                targets: BTreeSet::new(),
                groups: BTreeSet::new(),
            });
            if entry.description.is_empty() && !sta.description.is_empty() {
                entry.description = sta.description;
            }
            entry.targets.insert(sta.target);
            if let Some(g) = sta.group {
                entry.groups.insert(g);
            }
        }

        for st in persisted.streams {
            self.ensure_station_tags_cached(&st.network, &st.station);
            let key = StreamKey {
                target: st.target.clone(),
                network: st.network.clone(),
                station: st.station.clone(),
                location: st.location,
                channel: st.channel,
                data_type: st.data_type,
            };
            let sta_key = StationKey {
                network: st.network,
                station: st.station,
            };
            let sta_entry = self
                .stations
                .entry(sta_key)
                .or_insert_with(|| StationRecord {
                    network: key.network.clone(),
                    station: key.station.clone(),
                    description: String::new(),
                    targets: BTreeSet::new(),
                    groups: BTreeSet::new(),
                });
            sta_entry.targets.insert(st.target);
            let group = sta_entry.groups.iter().next().cloned();
            self.streams.insert(
                key.clone(),
                StreamRecordState {
                    key,
                    group,
                    begin_time_ns: st.begin_time_ns,
                    last_data_ns: st.last_data_ns,
                    last_feed_ns: st.last_feed_ns,
                },
            );
        }
        self.dirty = false;
    }

    pub fn health_view(&self) -> HealthResponse {
        let targets_total = self.targets.len();
        let targets_healthy = self.targets.values().filter(|t| t.healthy).count();
        HealthResponse {
            status: "ok",
            plugin: "crust-watcher",
            version: env!("CARGO_PKG_VERSION"),
            uptime_secs: self.started_at.elapsed().as_secs(),
            targets_total,
            targets_healthy,
            last_poll_at: format_opt_ns(self.last_poll_ns),
        }
    }

    fn station_tags(&self, network: &str, station: &str) -> Vec<String> {
        self.inventory
            .tags_for(network, station, &self.extra_station_tags)
    }

    fn is_station_visible(&self, network: &str, station: &str) -> bool {
        let tags = self.station_tags(network, station);
        self.visibility.allows(network, station, &tags)
    }

    fn rollup_station_streams(
        &self,
        sta_streams: &[&StreamRecordState],
        now_ns: i64,
    ) -> (StationRollup, Option<i64>, Option<i64>) {
        let inputs: Vec<StreamRollupInput> = sta_streams
            .iter()
            .map(|s| StreamRollupInput {
                band: ChannelBand::from_channel(&s.key.channel),
                latencies: compute_latencies(now_ns, s.last_data_ns, s.last_feed_ns),
            })
            .collect();

        let rollup = rollup_station(&inputs, &self.config.thresholds);
        let newest_data = sta_streams.iter().filter_map(|s| s.last_data_ns).max();
        let newest_feed = sta_streams.iter().filter_map(|s| s.last_feed_ns).max();
        (rollup, newest_data, newest_feed)
    }

    fn station_rollup_at(
        &self,
        sta_key: &StationKey,
        now_ns: i64,
    ) -> (
        StationRollup,
        Vec<&StreamRecordState>,
        Option<i64>,
        Option<i64>,
    ) {
        let sta_streams: Vec<&StreamRecordState> = self
            .streams
            .values()
            .filter(|s| s.key.network == sta_key.network && s.key.station == sta_key.station)
            .collect();

        let (rollup, newest_data, newest_feed) = self.rollup_station_streams(&sta_streams, now_ns);
        (rollup, sta_streams, newest_data, newest_feed)
    }

    pub fn summary_view_at(&self, filter: &ApiFilter, now_ns: i64) -> SummaryResponse {
        let stations_resp = self.stations_view_at(filter, now_ns);
        let mut counts = StatusCounts::default();
        let mut by_net: BTreeMap<String, NetworkSummary> = BTreeMap::new();
        let mut total_streams = 0usize;
        let mut total_gaps = 0usize;

        for st in &stations_resp.stations {
            total_streams += st.stream_count;
            total_gaps += st.gap_count;

            let net_entry = by_net
                .entry(st.network.clone())
                .or_insert_with(|| NetworkSummary {
                    network: st.network.clone(),
                    total: 0,
                    active: 0,
                    ok: 0,
                    warn: 0,
                    critical: 0,
                    offline: 0,
                });
            net_entry.total += 1;

            match st.status {
                "ok" => {
                    counts.ok += 1;
                    net_entry.ok += 1;
                    net_entry.active += 1;
                }
                "warn" => {
                    counts.warn += 1;
                    net_entry.warn += 1;
                    net_entry.active += 1;
                }
                "critical" => {
                    counts.critical += 1;
                    net_entry.critical += 1;
                    net_entry.active += 1;
                }
                _ => {
                    counts.offline += 1;
                    net_entry.offline += 1;
                }
            }
        }

        let total_stations = stations_resp.stations.len();
        let active_stations = total_stations.saturating_sub(counts.offline);

        SummaryResponse {
            generated_at: NsTime(now_ns).to_string(),
            total_stations,
            active_stations,
            counts,
            total_streams,
            total_gaps,
            networks: by_net.into_values().collect(),
        }
    }

    pub fn stations_view_at(&self, filter: &ApiFilter, now_ns: i64) -> StationsListResponse {
        let mut streams_by_station: HashMap<(&str, &str), Vec<&StreamRecordState>> = HashMap::new();
        for s in self.streams.values() {
            streams_by_station
                .entry((s.key.network.as_str(), s.key.station.as_str()))
                .or_default()
                .push(s);
        }
        let mut gaps_by_station: HashMap<(&str, &str), usize> = HashMap::new();
        for g in &self.gaps {
            *gaps_by_station
                .entry((g.network.as_str(), g.station.as_str()))
                .or_insert(0) += 1;
        }

        let mut stations = Vec::new();
        for rec in self.stations.values() {
            let tags = self.station_tags(&rec.network, &rec.station);
            if !self.visibility.allows(&rec.network, &rec.station, &tags) {
                continue;
            }
            if !matches_station_filters(rec, &tags, filter) {
                continue;
            }

            let sta_streams = streams_by_station
                .get(&(rec.network.as_str(), rec.station.as_str()))
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let (rollup, newest_data, newest_feed) =
                self.rollup_station_streams(sta_streams, now_ns);

            if let Some(status_q) = &filter.status
                && !matches_status_filter(status_q, rollup.status, rollup.slmon_status)
            {
                continue;
            }

            let gap_count = gaps_by_station
                .get(&(rec.network.as_str(), rec.station.as_str()))
                .copied()
                .unwrap_or(0);

            stations.push(StationSummaryDto {
                id: format!("{}_{}", rec.network, rec.station),
                network: rec.network.clone(),
                station: rec.station.clone(),
                description: rec.description.clone(),
                site_name: self
                    .inventory
                    .site_name_for(&rec.network, &rec.station)
                    .map(ToString::to_string),
                coordinates: self
                    .inventory
                    .coordinates_for(&rec.network, &rec.station)
                    .cloned(),
                tags,
                targets: rec.targets.iter().cloned().collect(),
                groups: rec.groups.iter().cloned().collect(),
                primary_band: rollup
                    .primary_band
                    .map(|b| b.as_str().to_string())
                    .unwrap_or_else(|| "none".to_string()),
                status: rollup.status.as_str(),
                slmon_tier: rollup.slmon_tier,
                slmon_status: rollup.slmon_status,
                data_latency_secs: rollup.latencies.data_latency_secs,
                feed_latency_secs: rollup.latencies.feed_latency_secs,
                diff_latency_secs: rollup.latencies.diff_latency_secs,
                last_data: format_opt_ns(newest_data),
                last_feed: format_opt_ns(newest_feed),
                stream_count: sta_streams.len(),
                gap_count,
            });
        }

        StationsListResponse {
            generated_at: NsTime(now_ns).to_string(),
            count: stations.len(),
            stations,
        }
    }

    pub fn station_detail_at(
        &self,
        network: &str,
        station: &str,
        now_ns: i64,
    ) -> Option<StationDetailDto> {
        let key = StationKey {
            network: network.to_string(),
            station: station.to_string(),
        };
        let rec = self.stations.get(&key)?;
        let tags = self.station_tags(network, station);
        if !self.visibility.allows(network, station, &tags) {
            return None;
        }

        let (rollup, sta_streams, newest_data, newest_feed) = self.station_rollup_at(&key, now_ns);
        let streams = sta_streams
            .into_iter()
            .map(|s| self.build_stream_dto(s, now_ns))
            .collect();
        let gaps = self
            .gaps
            .iter()
            .filter(|g| g.network == network && g.station == station)
            .map(build_gap_dto)
            .collect();

        Some(StationDetailDto {
            id: format!("{}_{}", rec.network, rec.station),
            network: rec.network.clone(),
            station: rec.station.clone(),
            description: rec.description.clone(),
            site_name: self
                .inventory
                .site_name_for(&rec.network, &rec.station)
                .map(ToString::to_string),
            coordinates: self
                .inventory
                .coordinates_for(&rec.network, &rec.station)
                .cloned(),
            tags,
            targets: rec.targets.iter().cloned().collect(),
            groups: rec.groups.iter().cloned().collect(),
            primary_band: rollup
                .primary_band
                .map(|b| b.as_str().to_string())
                .unwrap_or_else(|| "none".to_string()),
            status: rollup.status.as_str(),
            slmon_tier: rollup.slmon_tier,
            slmon_status: rollup.slmon_status,
            data_latency_secs: rollup.latencies.data_latency_secs,
            feed_latency_secs: rollup.latencies.feed_latency_secs,
            diff_latency_secs: rollup.latencies.diff_latency_secs,
            last_data: format_opt_ns(newest_data),
            last_feed: format_opt_ns(newest_feed),
            streams,
            gaps,
        })
    }

    pub fn streams_view_at(&self, filter: &ApiFilter, now_ns: i64) -> StreamsListResponse {
        let mut streams = Vec::new();
        for s in self.streams.values() {
            let tags = self.station_tags(&s.key.network, &s.key.station);
            if !self
                .visibility
                .allows(&s.key.network, &s.key.station, &tags)
            {
                continue;
            }
            if let Some(net) = &filter.net
                && !s.key.network.eq_ignore_ascii_case(net)
            {
                continue;
            }
            if let Some(sta) = &filter.sta
                && !s.key.station.eq_ignore_ascii_case(sta)
            {
                continue;
            }
            if let Some(tag) = &filter.tag
                && !tags.iter().any(|t| t == tag)
            {
                continue;
            }
            if let Some(group) = &filter.group
                && s.group.as_deref() != Some(group.as_str())
            {
                continue;
            }
            if let Some(loc) = &filter.loc
                && s.key.location != *loc
            {
                continue;
            }
            if let Some(cha) = &filter.cha
                && !s.key.channel.eq_ignore_ascii_case(cha)
            {
                continue;
            }

            let dto = self.build_stream_dto(s, now_ns);
            if let Some(band) = &filter.band
                && !dto.band.eq_ignore_ascii_case(band)
            {
                continue;
            }
            if let Some(status_q) = &filter.status {
                let sev = match dto.status {
                    "ok" => StatusSeverity::Ok,
                    "warn" => StatusSeverity::Warn,
                    "critical" => StatusSeverity::Critical,
                    _ => StatusSeverity::Offline,
                };
                if !matches_status_filter(status_q, sev, dto.slmon_status) {
                    continue;
                }
            }
            streams.push(dto);
        }

        StreamsListResponse {
            generated_at: NsTime(now_ns).to_string(),
            count: streams.len(),
            streams,
        }
    }

    pub fn gaps_view_at(&self, filter: &ApiFilter, now_ns: i64) -> GapsListResponse {
        let mut gaps = Vec::new();
        for g in &self.gaps {
            let tags = self.station_tags(&g.network, &g.station);
            if !self.visibility.allows(&g.network, &g.station, &tags) {
                continue;
            }
            if let Some(net) = &filter.net
                && !g.network.eq_ignore_ascii_case(net)
            {
                continue;
            }
            if let Some(sta) = &filter.sta
                && !g.station.eq_ignore_ascii_case(sta)
            {
                continue;
            }
            if let Some(tag) = &filter.tag
                && !tags.iter().any(|t| t == tag)
            {
                continue;
            }
            if let Some(group) = &filter.group
                && g.group.as_deref() != Some(group.as_str())
            {
                continue;
            }
            gaps.push(build_gap_dto(g));
        }

        GapsListResponse {
            generated_at: NsTime(now_ns).to_string(),
            count: gaps.len(),
            gaps,
        }
    }

    pub fn visible_station_keys(&self) -> Vec<StationKey> {
        self.stations
            .keys()
            .filter(|k| self.is_station_visible(&k.network, &k.station))
            .cloned()
            .collect()
    }

    fn build_stream_dto(&self, s: &StreamRecordState, now_ns: i64) -> StreamDto {
        let band = ChannelBand::from_channel(&s.key.channel);
        let latencies = compute_latencies(now_ns, s.last_data_ns, s.last_feed_ns);
        let tier = slmon_tier(latencies.data_latency_secs, band);
        let status = classify_severity(latencies.data_latency_secs, band, &self.config.thresholds);
        StreamDto {
            target: s.key.target.clone(),
            group: s.group.clone(),
            network: s.key.network.clone(),
            station: s.key.station.clone(),
            location: s.key.location.clone(),
            channel: s.key.channel.clone(),
            data_type: s.key.data_type.clone(),
            band: band.as_str().to_string(),
            status: status.as_str(),
            slmon_tier: tier,
            slmon_status: slmon_status_name(tier),
            data_latency_secs: latencies.data_latency_secs,
            feed_latency_secs: latencies.feed_latency_secs,
            diff_latency_secs: latencies.diff_latency_secs,
            begin_time: format_opt_ns(s.begin_time_ns),
            last_data: format_opt_ns(s.last_data_ns),
            last_feed: format_opt_ns(s.last_feed_ns),
        }
    }
}

fn build_gap_dto(g: &GapRecord) -> GapDto {
    let duration_secs = ((g.end_time_ns - g.begin_time_ns) as f64 / 1_000_000_000.0).max(0.0);
    GapDto {
        target: g.target.clone(),
        group: g.group.clone(),
        network: g.network.clone(),
        station: g.station.clone(),
        location: g.location.clone(),
        channel: g.channel.clone(),
        data_type: g.data_type.clone(),
        begin_time: NsTime(g.begin_time_ns).to_string(),
        end_time: NsTime(g.end_time_ns).to_string(),
        duration_secs,
    }
}

fn matches_station_filters(rec: &StationRecord, tags: &[String], filter: &ApiFilter) -> bool {
    if let Some(net) = &filter.net
        && !rec.network.eq_ignore_ascii_case(net)
    {
        return false;
    }
    if let Some(sta) = &filter.sta
        && !rec.station.eq_ignore_ascii_case(sta)
    {
        return false;
    }
    if let Some(tag) = &filter.tag
        && !tags.iter().any(|t| t == tag)
    {
        return false;
    }
    if let Some(group) = &filter.group
        && !rec.groups.contains(group)
    {
        return false;
    }
    true
}

fn matches_status_filter(query: &str, severity: StatusSeverity, slmon_status: &str) -> bool {
    let q = query.trim().to_ascii_lowercase();
    q == severity.as_str() || q == slmon_status
}

/// Match `(network, station)` against a target's configured station filter list.
///
/// Empty filter list or `["*"]` accepts all upstream stations.
pub fn station_matches_target_filters(network: &str, station: &str, filters: &[String]) -> bool {
    if filters.is_empty() {
        return true;
    }
    let canonical = format!("{network}_{station}");
    for raw in filters {
        let pat = raw.trim().replace('.', "_");
        if pat == "*" || glob_match(&canonical, &pat) {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visibility_state_ignores_stale_and_duplicate_fencing_generations() {
        let mut vis = VisibilityState::default();

        // Generation 0 is ignored because fencing_generation starts at 0.
        vis.set_assigned(0, &["XX.STA0".to_string()]);
        assert_eq!(vis.fencing_generation, 0);
        assert!(vis.assigned_stations.is_none());

        vis.unassign(0, &["XX.STA0".to_string()]);
        assert_eq!(vis.fencing_generation, 0);
        assert!(vis.assigned_stations.is_none());

        // Strictly newer generation 2 applies assignment.
        vis.set_assigned(2, &["XX.STA1".to_string(), "XX.STA2".to_string()]);
        assert_eq!(vis.fencing_generation, 2);
        assert!(vis.allows("XX", "STA1", &[]));
        assert!(vis.allows("XX", "STA2", &[]));

        // Duplicate (2) and stale (1) generations are ignored on both set_assigned and unassign.
        vis.set_assigned(2, &["XX.STA3".to_string()]);
        assert_eq!(vis.fencing_generation, 2);
        assert!(vis.allows("XX", "STA1", &[]));
        assert!(!vis.allows("XX", "STA3", &[]));

        vis.set_assigned(1, &["XX.STA3".to_string()]);
        assert_eq!(vis.fencing_generation, 2);
        assert!(vis.allows("XX", "STA1", &[]));
        assert!(!vis.allows("XX", "STA3", &[]));

        vis.unassign(2, &["XX.STA1".to_string()]);
        assert_eq!(vis.fencing_generation, 2);
        assert!(vis.allows("XX", "STA1", &[]));

        vis.unassign(1, &["XX.STA1".to_string()]);
        assert_eq!(vis.fencing_generation, 2);
        assert!(vis.allows("XX", "STA1", &[]));

        // Strictly newer generation 3 unassigns XX.STA1 while keeping XX.STA2.
        vis.unassign(3, &["XX.STA1".to_string()]);
        assert_eq!(vis.fencing_generation, 3);
        assert!(!vis.allows("XX", "STA1", &[]));
        assert!(vis.allows("XX", "STA2", &[]));

        // Strictly newer generation 4 replaces assigned stations.
        vis.set_assigned(4, &["XX.STA3".to_string()]);
        assert_eq!(vis.fencing_generation, 4);
        assert!(!vis.allows("XX", "STA2", &[]));
        assert!(vis.allows("XX", "STA3", &[]));
    }
}
