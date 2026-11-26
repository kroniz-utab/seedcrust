use std::collections::{BTreeSet, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use crust_auth::AuthIdentity;
use crust_mseed::{NsTime, Subseconds, TimeFormat, parse_header};
use crust_plugin_sdk::log_structured;
use crust_recordstream::{
    BackoffPolicy, RecordStream, RecordStreamConfig, SeedLinkEndpoint, StreamEndpoint,
    TlsClientOptions, parse_stream_uri,
};
use crust_slink_proto::StreamConfig;
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::auth::is_station_accessible;
use crate::config::RealtimeConfig;
use crate::dataselect::{DataselectSelection, extract_record_quality, record_time_bounds};
use crate::error::current_utc_nstime;
use crate::request::ChannelFilter;
use crate::runtime::{FdsnwsRuntimeSnapshot, SharedState};

const DEFAULT_HOT_CACHE_MAX_BYTES: usize = 256 * 1024 * 1024;
const CONSUMER_RECONNECT_BACKOFF_SECS: u64 = 2;

/// Single parsed miniSEED record held inside [`HotWaveformCache`] or returned from SeedLink `TIME`.
#[derive(Debug, Clone)]
pub struct HotWaveformRecord {
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub quality: String,
    pub source_id_urn: String,
    pub start_ns: i64,
    pub end_ns: i64,
    pub last_sample_ns: i64,
    pub sample_count: u32,
    pub format_version: u8,
    pub raw_record: Vec<u8>,
    pub received_ns: i64,
}

#[derive(Debug)]
struct HotCacheInner {
    entries: VecDeque<HotWaveformRecord>,
    keys: HashSet<(String, i64, u32)>,
    total_bytes: usize,
    newest_data_ns: Option<i64>,
}

/// Bounded in-memory ringbuffer holding recent live waveform records fed by `crust-recordstream`.
#[derive(Debug)]
pub struct HotWaveformCache {
    retention_ns: i64,
    max_bytes: usize,
    inner: RwLock<HotCacheInner>,
}

impl HotWaveformCache {
    /// Create a [`HotWaveformCache`] retaining records for `retention_secs` seconds.
    pub fn new(retention_secs: u64) -> Self {
        Self::with_max_bytes(retention_secs, DEFAULT_HOT_CACHE_MAX_BYTES)
    }

    /// Create a [`HotWaveformCache`] with explicit retention window and memory ceiling.
    pub fn with_max_bytes(retention_secs: u64, max_bytes: usize) -> Self {
        let retention_ns = i64::try_from(retention_secs)
            .unwrap_or(i64::MAX / 1_000_000_000)
            .saturating_mul(1_000_000_000);
        Self {
            retention_ns,
            max_bytes: max_bytes.max(4096),
            inner: RwLock::new(HotCacheInner {
                entries: VecDeque::new(),
                keys: HashSet::new(),
                total_bytes: 0,
                newest_data_ns: None,
            }),
        }
    }

    /// Number of buffered waveform records currently in the ringbuffer.
    pub fn len(&self) -> usize {
        self.inner.read().map(|g| g.entries.len()).unwrap_or(0)
    }

    /// Whether the ringbuffer is currently empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Parse and insert a raw miniSEED v2/v3 record into the bounded ringbuffer, evicting expired
    /// or over-budget oldest entries.
    pub fn insert_record(&self, raw_record: &[u8]) {
        let Ok(hdr) = parse_header(raw_record) else {
            return;
        };
        let (start_ns, last_sample_ns) = record_time_bounds(&hdr);
        let end_ns = if hdr.sample_count > 0 && hdr.sample_rate_hz() > 0.0 {
            hdr.start_time
                .sample_time(i64::from(hdr.sample_count), hdr.sample_rate)
                .as_nanos()
                .max(last_sample_ns)
        } else {
            last_sample_ns
        };

        let entry = HotWaveformRecord {
            network: hdr.source_id.network().to_string(),
            station: hdr.source_id.station().to_string(),
            location: hdr.source_id.location().to_string(),
            channel: hdr.source_id.channel_code(),
            quality: extract_record_quality(&hdr),
            source_id_urn: hdr.source_id.as_urn(),
            start_ns,
            end_ns,
            last_sample_ns,
            sample_count: hdr.sample_count,
            format_version: hdr.format_version,
            raw_record: raw_record.to_vec(),
            received_ns: current_utc_nstime().as_nanos(),
        };

        let Ok(mut guard) = self.inner.write() else {
            return;
        };
        let key = (
            entry.source_id_urn.clone(),
            entry.start_ns,
            entry.sample_count,
        );
        if !guard.keys.insert(key) {
            return;
        }

        let rec_len = entry.raw_record.len();
        guard.total_bytes = guard.total_bytes.saturating_add(rec_len);
        guard.newest_data_ns = Some(
            guard
                .newest_data_ns
                .map_or(entry.end_ns, |cur| cur.max(entry.end_ns)),
        );
        let now_ns = entry.received_ns;
        let newest_data_ns = guard.newest_data_ns.unwrap_or(entry.end_ns);
        guard.entries.push_back(entry);

        while guard.entries.len() > 1 {
            let evict = match guard.entries.front() {
                Some(front) => {
                    guard.total_bytes > self.max_bytes
                        || now_ns.saturating_sub(front.received_ns) > self.retention_ns
                        || newest_data_ns.saturating_sub(front.end_ns) > self.retention_ns
                }
                None => false,
            };
            if !evict {
                break;
            }
            if let Some(removed) = guard.entries.pop_front() {
                guard.total_bytes = guard.total_bytes.saturating_sub(removed.raw_record.len());
                guard.keys.remove(&(
                    removed.source_id_urn,
                    removed.start_ns,
                    removed.sample_count,
                ));
            }
        }
    }

    /// Query matching hot records from the ringbuffer enforcing `ScopeFilter` and `[auth]`.
    pub fn query(
        &self,
        snap: &FdsnwsRuntimeSnapshot,
        identity: Option<&AuthIdentity>,
        selections: &[DataselectSelection],
        qualities: &[String],
    ) -> HotQueryResult {
        let Ok(guard) = self.inner.read() else {
            return HotQueryResult::default();
        };
        let snapshot_records: Vec<HotWaveformRecord> = guard.entries.iter().cloned().collect();
        drop(guard);
        filter_hot_records(snapshot_records, snap, identity, selections, qualities)
    }
}

/// Filtered hot-tail records along with restricted-channel denial signal.
#[derive(Debug, Default)]
pub struct HotQueryResult {
    pub records: Vec<HotWaveformRecord>,
    pub saw_denied_restricted: bool,
}

fn filter_hot_records(
    candidates: Vec<HotWaveformRecord>,
    snap: &FdsnwsRuntimeSnapshot,
    identity: Option<&AuthIdentity>,
    selections: &[DataselectSelection],
    qualities: &[String],
) -> HotQueryResult {
    let mut out = HotQueryResult::default();
    for rec in candidates {
        let quality_ok = qualities.iter().any(|q| q == "*" || q == &rec.quality);
        if !quality_ok {
            continue;
        }
        let matches_sel = selections.iter().any(|sel| {
            sel.matches_channel(&rec.network, &rec.station, &rec.location, &rec.channel)
                && sel.overlaps_interval(rec.start_ns, rec.last_sample_ns)
        });
        if !matches_sel {
            continue;
        }
        if !snap.visibility.allows(&rec.network, &rec.station, &[]) {
            continue;
        }
        if !is_station_accessible(snap, identity, &rec.network, &rec.station, &[]) {
            out.saw_denied_restricted = true;
            continue;
        }
        out.records.push(rec);
    }

    out.records.sort_by(|a, b| {
        a.network
            .cmp(&b.network)
            .then_with(|| a.station.cmp(&b.station))
            .then_with(|| a.location.cmp(&b.location))
            .then_with(|| a.channel.cmp(&b.channel))
            .then_with(|| a.start_ns.cmp(&b.start_ns))
    });
    out
}

/// Parse a `SeedLinkEndpoint` from `[realtime]` configuration including `tls_ca_file` and
/// `tls_server_name`.
pub fn build_seedlink_endpoint(realtime: &RealtimeConfig) -> Result<SeedLinkEndpoint, String> {
    let parsed = parse_stream_uri(realtime.seedlink_url.trim()).map_err(|e| {
        format!(
            "invalid [realtime].seedlink_url '{}': {e}",
            realtime.seedlink_url
        )
    })?;
    let mut ep = match parsed {
        StreamEndpoint::SeedLink(ep) => ep,
        other => {
            return Err(format!(
                "[realtime].seedlink_url must be slink:// or slinks://, got {other:?}"
            ));
        }
    };
    if ep.tls {
        let mut tls_opts = TlsClientOptions::default();
        if !realtime.tls_ca_file.trim().is_empty() {
            tls_opts.ca_cert_file = Some(PathBuf::from(realtime.tls_ca_file.trim()));
        }
        if !realtime.tls_server_name.trim().is_empty() {
            tls_opts.server_name_override = Some(realtime.tls_server_name.trim().to_string());
        }
        ep.tls_options = tls_opts;
    }
    Ok(ep)
}

fn build_consumer_endpoint(
    realtime: &RealtimeConfig,
    base_dir: Option<&Path>,
) -> Result<StreamEndpoint, String> {
    let remote = build_seedlink_endpoint(realtime)?;
    let shm_raw = Path::new(realtime.shm_path.trim());
    let shm_path = if shm_raw.is_absolute() {
        shm_raw.to_path_buf()
    } else if let Some(base) = base_dir {
        base.join(shm_raw)
    } else {
        shm_raw.to_path_buf()
    };

    match realtime.source.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(StreamEndpoint::Auto { shm_path, remote }),
        "shm" => Ok(StreamEndpoint::Shm {
            path: shm_path,
            backfill: Some(Box::new(remote)),
        }),
        "slink" | "slinks" | "seedlink" => Ok(StreamEndpoint::SeedLink(remote)),
        other => Err(format!("unsupported [realtime].source '{other}'")),
    }
}

/// Spawn the background `crust-recordstream` continuous consumer populating `HotWaveformCache`
/// when `[realtime].hot_cache_secs > 0`.
pub fn spawn_hot_cache_consumer(
    plugin_name: String,
    base_dir: Option<PathBuf>,
    state: SharedState,
    cache: Arc<HotWaveformCache>,
    mut reload_rx: watch::Receiver<u64>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            let realtime = state.snapshot().config.realtime.clone();
            if !realtime.enabled || realtime.hot_cache_secs == 0 {
                tokio::select! {
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    res = reload_rx.changed() => {
                        if res.is_err() {
                            break;
                        }
                    }
                }
                continue;
            }

            let endpoint = match build_consumer_endpoint(&realtime, base_dir.as_deref()) {
                Ok(ep) => ep,
                Err(err) => {
                    log_structured("WARN", &plugin_name, &err);
                    tokio::select! {
                        res = shutdown_rx.changed() => {
                            if res.is_err() || *shutdown_rx.borrow() {
                                break;
                            }
                        }
                        _ = tokio::time::sleep(Duration::from_secs(CONSUMER_RECONNECT_BACKOFF_SECS)) => {}
                    }
                    continue;
                }
            };

            let mut rs_cfg = RecordStreamConfig::new(
                endpoint,
                vec![StreamConfig {
                    station_id: "*".to_string(),
                    selectors: Vec::new(),
                    last_seq: None,
                    last_timestamp: None,
                }],
            );
            rs_cfg.io_timeout = Duration::from_secs(realtime.io_timeout_secs.max(1));
            rs_cfg.backoff = BackoffPolicy {
                initial: Duration::from_millis(250),
                max: Duration::from_secs(10),
                multiplier: 2.0,
            };

            let stream_res = tokio::select! {
                res = RecordStream::connect(rs_cfg) => Some(res),
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                    None
                }
                res = reload_rx.changed() => {
                    if res.is_err() {
                        break;
                    }
                    None
                }
            };

            let Some(Ok(mut stream)) = stream_res else {
                if let Some(Err(err)) = stream_res {
                    log_structured(
                        "WARN",
                        &plugin_name,
                        &format!("hot-cache RecordStream connect failed: {err}"),
                    );
                }
                tokio::select! {
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(CONSUMER_RECONNECT_BACKOFF_SECS)) => {}
                }
                continue;
            };

            loop {
                tokio::select! {
                    biased;
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            return;
                        }
                    }
                    res = reload_rx.changed() => {
                        if res.is_err() {
                            return;
                        }
                        break;
                    }
                    rec_res = stream.next_record() => {
                        match rec_res {
                            Ok(Some(rec)) => cache.insert_record(&rec.envelope.record),
                            Ok(None) => break,
                            Err(err) => {
                                log_structured(
                                    "WARN",
                                    &plugin_name,
                                    &format!("hot-cache RecordStream read failed: {err}"),
                                );
                                break;
                            }
                        }
                    }
                }
            }
        }
    })
}

/// Issue a bounded on-demand SeedLink `TIME` query via `crust_recordstream::RecordStream` when
/// `hot_cache_secs == 0`. On connect failure or timeout, logs `WARN` and returns any collected
/// records cleanly so cold archive serving never fails.
pub async fn fetch_seedlink_time_tail(
    snap: &FdsnwsRuntimeSnapshot,
    identity: Option<&AuthIdentity>,
    selections: &[DataselectSelection],
    qualities: &[String],
    hot_start_ns: i64,
    hot_end_ns: i64,
) -> HotQueryResult {
    if hot_start_ns > hot_end_ns {
        return HotQueryResult::default();
    }

    let endpoint = match build_seedlink_endpoint(&snap.config.realtime) {
        Ok(ep) => ep,
        Err(err) => {
            tracing::warn!(error = %err, "skipping SeedLink hot-tail query due to invalid URI");
            return HotQueryResult::default();
        }
    };

    let io_timeout = Duration::from_secs(snap.config.realtime.io_timeout_secs.max(1));
    let addr = endpoint.socket_addr_str();

    // Fast reachability check so unreachable local SeedLink servers fail immediately rather than
    // looping inside RecordStream's reconnect backoff for the full io_timeout budget.
    match tokio::time::timeout(io_timeout, TcpStream::connect(&addr)).await {
        Ok(Ok(probe_stream)) => drop(probe_stream),
        Ok(Err(err)) => {
            tracing::warn!(
                endpoint = %addr,
                error = %err,
                "SeedLink hot-tail endpoint unreachable; serving available cold archive data"
            );
            return HotQueryResult::default();
        }
        Err(_) => {
            tracing::warn!(
                endpoint = %addr,
                timeout_secs = io_timeout.as_secs(),
                "SeedLink hot-tail TCP probe timed out; serving available cold archive data"
            );
            return HotQueryResult::default();
        }
    }

    let streams = build_seedlink_stream_configs(selections);
    let start_iso = format_seedlink_iso(hot_start_ns, false);
    let end_iso = format_seedlink_iso(hot_end_ns, true);

    let mut rs_cfg = RecordStreamConfig::new(StreamEndpoint::SeedLink(endpoint), streams);
    rs_cfg.dialup = true;
    rs_cfg.batch_mode = true;
    rs_cfg.start_time = Some(start_iso);
    rs_cfg.end_time = Some(end_iso);
    rs_cfg.io_timeout = io_timeout;
    rs_cfg.idle_timeout = Some(io_timeout);
    rs_cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(100),
        max: io_timeout,
        multiplier: 2.0,
    };

    let collected = match tokio::time::timeout(io_timeout, async {
        let mut stream = RecordStream::connect(rs_cfg).await?;
        let mut raw_records = Vec::new();
        while let Some(rec) = stream.next_record().await? {
            if let Ok(hdr) = parse_header(&rec.envelope.record) {
                let (rec_start_ns, last_sample_ns) = record_time_bounds(&hdr);
                let end_ns = if hdr.sample_count > 0 && hdr.sample_rate_hz() > 0.0 {
                    hdr.start_time
                        .sample_time(i64::from(hdr.sample_count), hdr.sample_rate)
                        .as_nanos()
                        .max(last_sample_ns)
                } else {
                    last_sample_ns
                };
                raw_records.push(HotWaveformRecord {
                    network: hdr.source_id.network().to_string(),
                    station: hdr.source_id.station().to_string(),
                    location: hdr.source_id.location().to_string(),
                    channel: hdr.source_id.channel_code(),
                    quality: extract_record_quality(&hdr),
                    source_id_urn: hdr.source_id.as_urn(),
                    start_ns: rec_start_ns,
                    end_ns,
                    last_sample_ns,
                    sample_count: hdr.sample_count,
                    format_version: hdr.format_version,
                    raw_record: rec.envelope.record,
                    received_ns: current_utc_nstime().as_nanos(),
                });
            }
        }
        Ok::<Vec<HotWaveformRecord>, crust_recordstream::RecordStreamError>(raw_records)
    })
    .await
    {
        Ok(Ok(recs)) => recs,
        Ok(Err(err)) => {
            tracing::warn!(
                endpoint = %addr,
                error = %err,
                "SeedLink hot-tail TIME query failed; serving available cold archive data"
            );
            Vec::new()
        }
        Err(_) => {
            tracing::warn!(
                endpoint = %addr,
                timeout_secs = io_timeout.as_secs(),
                "SeedLink hot-tail TIME query timed out; serving available cold archive data"
            );
            Vec::new()
        }
    };

    filter_hot_records(collected, snap, identity, selections, qualities)
}

fn format_seedlink_iso(ns: i64, round_up_sec: bool) -> String {
    let adjusted = if round_up_sec && ns.rem_euclid(1_000_000_000) != 0 {
        ns.div_euclid(1_000_000_000)
            .saturating_add(1)
            .saturating_mul(1_000_000_000)
    } else {
        ns
    };
    NsTime(adjusted)
        .format(TimeFormat::IsoMonthDayZ, Subseconds::None)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

fn build_seedlink_stream_configs(selections: &[DataselectSelection]) -> Vec<StreamConfig> {
    let mut station_selectors: std::collections::BTreeMap<String, BTreeSet<String>> =
        std::collections::BTreeMap::new();

    for sel in selections {
        let Some(cf) = &sel.channel else {
            station_selectors.entry("*".to_string()).or_default();
            continue;
        };
        let station_ids = expand_station_ids(cf);
        let selectors = expand_selectors(cf);
        for st_id in station_ids {
            let entry = station_selectors.entry(st_id).or_default();
            for s in &selectors {
                entry.insert(s.clone());
            }
        }
    }

    if station_selectors.is_empty() || station_selectors.contains_key("*") {
        let all_sels = station_selectors.remove("*").unwrap_or_default();
        return vec![StreamConfig {
            station_id: "*".to_string(),
            selectors: all_sels.into_iter().collect(),
            last_seq: None,
            last_timestamp: None,
        }];
    }

    station_selectors
        .into_iter()
        .map(|(station_id, sels)| StreamConfig {
            station_id,
            selectors: sels.into_iter().collect(),
            last_seq: None,
            last_timestamp: None,
        })
        .collect()
}

fn expand_station_ids(cf: &ChannelFilter) -> Vec<String> {
    let nets = cf.net.as_deref().unwrap_or(&[]);
    let stas = cf.sta.as_deref().unwrap_or(&[]);
    if nets.is_empty() && stas.is_empty() {
        return vec!["*".to_string()];
    }
    let net_list: Vec<&str> = if nets.is_empty() {
        vec!["*"]
    } else {
        nets.iter().map(String::as_str).collect()
    };
    let sta_list: Vec<&str> = if stas.is_empty() {
        vec!["*"]
    } else {
        stas.iter().map(String::as_str).collect()
    };

    let mut out = Vec::new();
    for n in &net_list {
        for s in &sta_list {
            if *n == "*" && *s == "*" {
                out.push("*".to_string());
            } else {
                out.push(format!("{n}_{s}"));
            }
        }
    }
    out
}

fn expand_selectors(cf: &ChannelFilter) -> Vec<String> {
    let locs = cf.loc.as_deref().unwrap_or(&[]);
    let chas = cf.cha.as_deref().unwrap_or(&[]);
    if locs.is_empty() && chas.is_empty() {
        return Vec::new();
    }

    let loc_list: Vec<&str> = if locs.is_empty() {
        vec!["*"]
    } else {
        locs.iter().map(String::as_str).collect()
    };
    let cha_list: Vec<&str> = if chas.is_empty() {
        vec!["*"]
    } else {
        chas.iter().map(String::as_str).collect()
    };

    let mut out = Vec::new();
    for l in &loc_list {
        for c in &cha_list {
            let Some(cha_pat) = normalize_cha_3(c) else {
                // Extended miniSEED v3 channel length: request all streams on station and filter locally.
                return Vec::new();
            };
            if *l == "*" {
                out.push(cha_pat);
            } else if *l == "--" || l.is_empty() {
                out.push(format!("--{cha_pat}"));
            } else if l.len() == 2 {
                out.push(format!("{l}{cha_pat}"));
            } else if l.len() == 1 {
                out.push(format!("{l}*{cha_pat}"));
            } else {
                return Vec::new();
            }
        }
    }
    out
}

fn normalize_cha_3(raw: &str) -> Option<String> {
    if raw == "*" {
        return Some("???".to_string());
    }
    if raw.len() == 3 && !raw.contains('*') {
        return Some(raw.to_string());
    }
    if let Some(prefix) = raw.strip_suffix('*')
        && !prefix.contains('*')
        && prefix.len() < 3
    {
        let pad = "?".repeat(3 - prefix.len());
        return Some(format!("{prefix}{pad}"));
    }
    if raw.len() == 3 && raw.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'?') {
        return Some(raw.to_string());
    }
    None
}
