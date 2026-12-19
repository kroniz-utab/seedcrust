use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use arc_swap::ArcSwap;
use crust_plugin_sdk::log_structured;

use crate::config::IndexConfig;
use crate::index::driver::{
    AvailabilityIndexDriver, IndexError, SpanExtension, SpanQuery, SpanRecord,
};
use crate::runtime::FdsnwsRuntimeSnapshot;

/// Immutable in-memory snapshot of `AvailabilityIndexDriver` `spans` rows.
#[derive(Debug, Clone)]
pub struct SpanSnapshot {
    spans: Vec<CachedSpan>,
}

/// Compact inline representation of a `SpanRecord` row (88 B/row, zero heap strings).
#[derive(Debug, Clone, Copy, PartialEq)]
struct CachedSpan {
    span_id: i64,
    section_id: i64,
    sample_rate: f64,
    start_ns: i64,
    end_ns: i64,
    updated_ns: i64,
    network: InlineCode<8>,
    station: InlineCode<8>,
    location: InlineCode<8>,
    channel: InlineCode<9>,
    quality: InlineCode<2>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InlineCode<const N: usize> {
    len: u8,
    bytes: [u8; N],
}

impl<const N: usize> InlineCode<N> {
    fn from_str(raw: &str) -> Option<Self> {
        let raw_bytes = raw.as_bytes();
        if raw_bytes.len() > N {
            return None;
        }
        let mut bytes = [0u8; N];
        bytes[..raw_bytes.len()].copy_from_slice(raw_bytes);
        Some(Self {
            len: raw_bytes.len() as u8,
            bytes,
        })
    }

    fn as_bytes(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }

    fn as_str(&self) -> &str {
        std::str::from_utf8(self.as_bytes()).unwrap_or("")
    }
}

impl CachedSpan {
    fn from_record(rec: &SpanRecord) -> Option<Self> {
        Some(Self {
            span_id: rec.span_id,
            section_id: rec.section_id,
            sample_rate: rec.sample_rate,
            start_ns: rec.start_ns,
            end_ns: rec.end_ns,
            updated_ns: rec.updated_ns,
            network: InlineCode::from_str(&rec.network)?,
            station: InlineCode::from_str(&rec.station)?,
            location: InlineCode::from_str(&rec.location)?,
            channel: InlineCode::from_str(&rec.channel)?,
            quality: InlineCode::from_str(&rec.quality)?,
        })
    }

    fn to_record(self) -> SpanRecord {
        SpanRecord {
            span_id: self.span_id,
            section_id: self.section_id,
            network: self.network.as_str().to_string(),
            station: self.station.as_str().to_string(),
            location: self.location.as_str().to_string(),
            channel: self.channel.as_str().to_string(),
            quality: self.quality.as_str().to_string(),
            sample_rate: self.sample_rate,
            start_ns: self.start_ns,
            end_ns: self.end_ns,
            updated_ns: self.updated_ns,
        }
    }

    fn cmp_sql_order(&self, other: &Self) -> Ordering {
        self.network
            .as_bytes()
            .cmp(other.network.as_bytes())
            .then_with(|| self.station.as_bytes().cmp(other.station.as_bytes()))
            .then_with(|| self.location.as_bytes().cmp(other.location.as_bytes()))
            .then_with(|| self.channel.as_bytes().cmp(other.channel.as_bytes()))
            .then_with(|| self.start_ns.cmp(&other.start_ns))
            .then_with(|| self.end_ns.cmp(&other.end_ns))
            .then_with(|| self.quality.as_bytes().cmp(other.quality.as_bytes()))
            .then_with(|| self.sample_rate.total_cmp(&other.sample_rate))
    }
}

impl SpanSnapshot {
    /// Build a sorted [`SpanSnapshot`] from SQL rows, returning `None` if any SEED code
    /// exceeds the inline fixed-size field capacity.
    pub fn from_records(records: &[SpanRecord]) -> Option<Self> {
        let mut spans = Vec::with_capacity(records.len());
        for rec in records {
            spans.push(CachedSpan::from_record(rec)?);
        }
        spans.sort_by(CachedSpan::cmp_sql_order);
        Some(Self { spans })
    }

    /// Number of cached span rows in this snapshot.
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    /// Return `true` when the snapshot holds zero rows.
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// Query cached spans using identical filter and ordering semantics to SQL `query_spans`.
    pub fn query(&self, query: &SpanQuery) -> Vec<SpanRecord> {
        let qualities = query
            .qualities
            .as_deref()
            .filter(|qs| !qs.is_empty() && !qs.iter().any(|q| q == "*"));
        let exact_nets = query.exact_networks.as_deref().filter(|ns| !ns.is_empty());
        let exact_stas = query.exact_stations.as_deref().filter(|ss| !ss.is_empty());

        let mut out = Vec::new();
        if let Some(nets) = exact_nets {
            let mut sorted_nets: Vec<&str> = nets.iter().map(String::as_str).collect();
            sorted_nets.sort_unstable();
            sorted_nets.dedup();

            let sorted_stas: Option<Vec<&str>> = exact_stas.map(|stas| {
                let mut v: Vec<&str> = stas.iter().map(String::as_str).collect();
                v.sort_unstable();
                v.dedup();
                v
            });

            let mut net_cursor = 0usize;
            for net in sorted_nets {
                let net_lo = net_cursor
                    + self.spans[net_cursor..].partition_point(|s| s.network.as_str() < net);
                let net_hi =
                    net_lo + self.spans[net_lo..].partition_point(|s| s.network.as_str() == net);
                net_cursor = net_hi;
                if net_lo == net_hi {
                    continue;
                }

                if let Some(ref stas) = sorted_stas {
                    let mut sta_cursor = net_lo;
                    for sta in stas {
                        let sta_lo = sta_cursor
                            + self.spans[sta_cursor..net_hi]
                                .partition_point(|s| s.station.as_str() < *sta);
                        let sta_hi = sta_lo
                            + self.spans[sta_lo..net_hi]
                                .partition_point(|s| s.station.as_str() == *sta);
                        sta_cursor = sta_hi;
                        for span in &self.spans[sta_lo..sta_hi] {
                            if matches_time_and_quality(span, query, qualities) {
                                out.push(span.to_record());
                            }
                        }
                    }
                } else {
                    for span in &self.spans[net_lo..net_hi] {
                        if matches_time_and_quality(span, query, qualities) {
                            out.push(span.to_record());
                        }
                    }
                }
            }
            return out;
        }

        for span in &self.spans {
            if let Some(stas) = exact_stas
                && !stas.iter().any(|s| s.as_str() == span.station.as_str())
            {
                continue;
            }
            if matches_time_and_quality(span, query, qualities) {
                out.push(span.to_record());
            }
        }
        out
    }
}

fn matches_time_and_quality(
    span: &CachedSpan,
    query: &SpanQuery,
    qualities: Option<&[String]>,
) -> bool {
    if let Some(start_ns) = query.start_ns
        && span.end_ns < start_ns
    {
        return false;
    }
    if let Some(end_ns) = query.end_ns
        && span.start_ns > end_ns
    {
        return false;
    }
    if let Some(qs) = qualities
        && !qs.iter().any(|q| q.as_str() == span.quality.as_str())
    {
        return false;
    }
    true
}

/// Lock-free `ArcSwap`-backed runtime handle for the bounded availability **Span Snapshot**.
#[derive(Debug)]
pub struct AvailabilitySpanCache {
    snapshot: ArcSwap<Option<Arc<SpanSnapshot>>>,
    drop_warn_state: std::sync::atomic::AtomicU8,
}

impl Default for AvailabilitySpanCache {
    fn default() -> Self {
        Self::new()
    }
}

impl AvailabilitySpanCache {
    const DROP_WARN_NONE: u8 = 0;
    const DROP_WARN_OVER_CAP: u8 = 1;
    const DROP_WARN_OVERSIZED_CODE: u8 = 2;

    /// Construct an empty [`AvailabilitySpanCache`] (unpopulated until first refresh).
    pub fn new() -> Self {
        Self {
            snapshot: ArcSwap::from_pointee(None),
            drop_warn_state: std::sync::atomic::AtomicU8::new(Self::DROP_WARN_NONE),
        }
    }

    /// Lock-free load of the current [`SpanSnapshot`], or `None` when unpopulated/bypassed.
    pub fn snapshot(&self) -> Option<Arc<SpanSnapshot>> {
        self.snapshot.load().as_ref().clone()
    }

    /// Publish committed changes to existing spans without reloading rows from SQL.
    pub(crate) fn extend_spans(&self, extensions: &HashMap<i64, SpanExtension>) -> bool {
        let current = self.snapshot.load_full();
        let Some(snapshot) = current.as_ref() else {
            return false;
        };
        let mut snapshot = (**snapshot).clone();
        let mut applied = 0;
        for span in &mut snapshot.spans {
            if let Some(extension) = extensions.get(&span.span_id) {
                span.start_ns = extension.start_ns;
                span.end_ns = extension.end_ns;
                span.updated_ns = extension.updated_ns;
                applied += 1;
            }
        }
        if applied != extensions.len() {
            return false;
        }
        snapshot.spans.sort_by(CachedSpan::cmp_sql_order);
        let previous = self
            .snapshot
            .compare_and_swap(&current, Arc::new(Some(Arc::new(snapshot))));
        Arc::ptr_eq(&current, &previous)
    }

    /// Clear the active snapshot immediately (`None`).
    pub fn clear(&self) {
        self.snapshot.store(Arc::new(None));
        self.drop_warn_state
            .store(Self::DROP_WARN_NONE, std::sync::atomic::Ordering::Release);
    }

    /// Drop the active snapshot and return `true` when `state` is a new drop condition.
    fn drop_for_condition(&self, state: u8) -> bool {
        self.snapshot.store(Arc::new(None));
        self.drop_warn_state
            .swap(state, std::sync::atomic::Ordering::AcqRel)
            != state
    }

    /// Refresh the snapshot from `driver` according to `[index]` settings.
    pub async fn refresh(
        &self,
        driver: &dyn AvailabilityIndexDriver,
        cfg: &IndexConfig,
        plugin_name: &str,
    ) -> Result<(), IndexError> {
        if !span_cache_allowed_for_backend(driver.backend_name(), cfg)
            || cfg.span_cache_max_rows == 0
        {
            self.clear();
            return Ok(());
        }

        let count = driver.count_spans().await?;
        let cap = u64::try_from(cfg.span_cache_max_rows).unwrap_or(u64::MAX);
        if count > cap {
            if self.drop_for_condition(Self::DROP_WARN_OVER_CAP) {
                log_structured(
                    "WARN",
                    plugin_name,
                    &format!(
                        "availability spans row count ({count}) exceeds span_cache_max_rows ({}); dropping Span Snapshot and falling back to SQL",
                        cfg.span_cache_max_rows
                    ),
                );
            }
            return Ok(());
        }

        let rows = driver.query_spans(&SpanQuery::default()).await?;
        if rows.len() > cfg.span_cache_max_rows {
            if self.drop_for_condition(Self::DROP_WARN_OVER_CAP) {
                log_structured(
                    "WARN",
                    plugin_name,
                    &format!(
                        "availability spans row count ({}) exceeded span_cache_max_rows ({}) during snapshot load; dropping Span Snapshot and falling back to SQL",
                        rows.len(),
                        cfg.span_cache_max_rows
                    ),
                );
            }
            return Ok(());
        }

        match SpanSnapshot::from_records(&rows) {
            Some(snap) => {
                self.snapshot.store(Arc::new(Some(Arc::new(snap))));
                self.drop_warn_state
                    .store(Self::DROP_WARN_NONE, std::sync::atomic::Ordering::Release);
            }
            None => {
                if self.drop_for_condition(Self::DROP_WARN_OVERSIZED_CODE) {
                    log_structured(
                        "WARN",
                        plugin_name,
                        "availability spans contain SEED code exceeding inline Span Snapshot capacity; dropping Span Snapshot and falling back to SQL",
                    );
                }
            }
        }
        Ok(())
    }
}

/// Return `true` when the backend is eligible for Span Snapshot caching under `cfg`.
pub fn span_cache_allowed_for_backend(backend_name: &str, cfg: &IndexConfig) -> bool {
    backend_name == "sqlite" || cfg.span_cache_external_backends
}

/// Serve `query` from `snap.span_cache` when populated and enabled, falling back to `driver.query_spans`.
pub async fn query_spans_cached(
    snap: &FdsnwsRuntimeSnapshot,
    driver: &dyn AvailabilityIndexDriver,
    query: &SpanQuery,
) -> Result<Vec<SpanRecord>, IndexError> {
    if snap.config.index.span_cache_max_rows > 0
        && span_cache_allowed_for_backend(driver.backend_name(), &snap.config.index)
        && let Some(cache) = snap.span_cache.as_ref()
        && let Some(snapshot) = cache.snapshot()
    {
        return Ok(snapshot.query(query));
    }
    driver.query_spans(query).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::driver::{ExpectedRow, NewArchiveFile, NewSection, NewSpan};
    use crate::index::sql::SqlAvailabilityIndexDriver;

    async fn seed_sqlite_fixture() -> SqlAvailabilityIndexDriver {
        let driver = SqlAvailabilityIndexDriver::connect_in_memory()
            .await
            .unwrap();
        let file = NewArchiveFile {
            root_id: 1,
            rel_path: "2024/IU/ANMO/BHZ.D".to_string(),
            size_bytes: 4096,
            mtime_ns: 1_700_000_000_000_000_000,
            inode: 101,
            scanned_ns: 1_700_000_000_000_000_000,
            replaces: ExpectedRow::Any,
        };
        let sections = vec![
            NewSection {
                network: "IU".to_string(),
                station: "ANMO".to_string(),
                location: "00".to_string(),
                channel: "BHZ".to_string(),
                quality: "D".to_string(),
                sample_rate: 20.0,
                format_version: 2,
                start_ns: 1_000,
                end_ns: 5_000,
                byte_offset: 0,
                byte_len: 1024,
                timeindex_blob: None,
                updated_ns: 100,
                spans: vec![
                    NewSpan {
                        network: "IU".to_string(),
                        station: "ANMO".to_string(),
                        location: "00".to_string(),
                        channel: "BHZ".to_string(),
                        quality: "D".to_string(),
                        sample_rate: 20.0,
                        start_ns: 1_000,
                        end_ns: 2_000,
                        updated_ns: 100,
                    },
                    NewSpan {
                        network: "IU".to_string(),
                        station: "ANMO".to_string(),
                        location: "00".to_string(),
                        channel: "BHZ".to_string(),
                        quality: "D".to_string(),
                        sample_rate: 20.0,
                        start_ns: 3_000,
                        end_ns: 5_000,
                        updated_ns: 101,
                    },
                    // Same NSLC + time, different quality and sample_rate to verify full 8-key sort order.
                    NewSpan {
                        network: "IU".to_string(),
                        station: "ANMO".to_string(),
                        location: "00".to_string(),
                        channel: "BHZ".to_string(),
                        quality: "Q".to_string(),
                        sample_rate: 40.0,
                        start_ns: 1_000,
                        end_ns: 2_000,
                        updated_ns: 102,
                    },
                    NewSpan {
                        network: "IU".to_string(),
                        station: "ANMO".to_string(),
                        location: "00".to_string(),
                        channel: "BHZ".to_string(),
                        quality: "Q".to_string(),
                        sample_rate: 10.0,
                        start_ns: 1_000,
                        end_ns: 2_000,
                        updated_ns: 103,
                    },
                ],
            },
            NewSection {
                network: "IU".to_string(),
                station: "HRV".to_string(),
                location: "".to_string(),
                channel: "LHZ".to_string(),
                quality: "R".to_string(),
                sample_rate: 1.0,
                format_version: 2,
                start_ns: 2_500,
                end_ns: 4_500,
                byte_offset: 1024,
                byte_len: 512,
                timeindex_blob: None,
                updated_ns: 104,
                spans: vec![NewSpan {
                    network: "IU".to_string(),
                    station: "HRV".to_string(),
                    location: "".to_string(),
                    channel: "LHZ".to_string(),
                    quality: "R".to_string(),
                    sample_rate: 1.0,
                    start_ns: 2_500,
                    end_ns: 4_500,
                    updated_ns: 104,
                }],
            },
            NewSection {
                network: "XX".to_string(),
                station: "TEST".to_string(),
                location: "10".to_string(),
                channel: "HHN".to_string(),
                quality: "M".to_string(),
                sample_rate: 100.0,
                format_version: 3,
                start_ns: 500,
                end_ns: 1_500,
                byte_offset: 1536,
                byte_len: 512,
                timeindex_blob: None,
                updated_ns: 105,
                spans: vec![NewSpan {
                    network: "XX".to_string(),
                    station: "TEST".to_string(),
                    location: "10".to_string(),
                    channel: "HHN".to_string(),
                    quality: "M".to_string(),
                    sample_rate: 100.0,
                    start_ns: 500,
                    end_ns: 1_500,
                    updated_ns: 105,
                }],
            },
        ];
        driver.replace_file_index(file, sections).await.unwrap();
        driver
    }

    #[tokio::test]
    async fn sql_vs_snapshot_parity_across_all_span_query_filters_and_sort_order() {
        let driver = seed_sqlite_fixture().await;
        assert_eq!(driver.count_spans().await.unwrap(), 6);

        let cache = AvailabilitySpanCache::new();
        cache
            .refresh(&driver, &IndexConfig::default(), "crust-fdsnws")
            .await
            .unwrap();
        let snap = cache
            .snapshot()
            .expect("SQLite snapshot should be populated");

        let queries = vec![
            SpanQuery::default(),
            SpanQuery {
                start_ns: Some(2_000),
                ..Default::default()
            },
            SpanQuery {
                end_ns: Some(2_500),
                ..Default::default()
            },
            SpanQuery {
                start_ns: Some(1_500),
                end_ns: Some(3_000),
                ..Default::default()
            },
            SpanQuery {
                qualities: Some(vec![]),
                ..Default::default()
            },
            SpanQuery {
                qualities: Some(vec!["*".to_string()]),
                ..Default::default()
            },
            SpanQuery {
                qualities: Some(vec!["D".to_string(), "M".to_string()]),
                ..Default::default()
            },
            SpanQuery {
                exact_networks: Some(vec![]),
                ..Default::default()
            },
            SpanQuery {
                exact_networks: Some(vec!["XX".to_string(), "IU".to_string(), "XX".to_string()]),
                ..Default::default()
            },
            SpanQuery {
                exact_stations: Some(vec!["TEST".to_string(), "ANMO".to_string()]),
                ..Default::default()
            },
            SpanQuery {
                exact_networks: Some(vec!["XX".to_string(), "IU".to_string()]),
                exact_stations: Some(vec!["HRV".to_string(), "ANMO".to_string()]),
                ..Default::default()
            },
            SpanQuery {
                start_ns: Some(1_000),
                end_ns: Some(3_500),
                qualities: Some(vec!["Q".to_string(), "R".to_string()]),
                exact_networks: Some(vec!["IU".to_string()]),
                exact_stations: Some(vec!["HRV".to_string(), "ANMO".to_string()]),
            },
            SpanQuery {
                exact_networks: Some(vec!["NOPE".to_string()]),
                ..Default::default()
            },
        ];

        for query in &queries {
            let sql_rows = driver.query_spans(query).await.unwrap();
            let snap_rows = snap.query(query);
            assert_eq!(snap_rows, sql_rows, "parity mismatch for query {query:?}");
        }
    }

    #[test]
    fn cached_span_is_compact_inline_value() {
        assert!(std::mem::size_of::<CachedSpan>() <= 88);
    }

    #[tokio::test]
    async fn cap_exceeded_zero_disable_and_oversized_seed_code_drop_snapshot_and_fall_back_to_sql()
    {
        use crate::config::FdsnwsConfig;
        use crate::runtime::FdsnwsState;

        let driver = seed_sqlite_fixture().await;
        let driver_arc: Arc<dyn AvailabilityIndexDriver> = Arc::new(driver);
        let state =
            FdsnwsState::with_availability_index(FdsnwsConfig::default(), Arc::clone(&driver_arc))
                .unwrap();
        let cache = Arc::new(AvailabilitySpanCache::new());
        state.set_span_cache(Some(Arc::clone(&cache)));

        // Populate within cap (6 rows <= 250_000).
        cache
            .refresh(driver_arc.as_ref(), &IndexConfig::default(), "crust-fdsnws")
            .await
            .unwrap();
        assert_eq!(cache.snapshot().unwrap().len(), 6);

        // Exceed cap (max_rows = 5 < 6) -> snapshot dropped to None, query_spans_cached falls back to SQL.
        let mut small_cap = FdsnwsConfig::default();
        small_cap.index.span_cache_max_rows = 5;
        cache
            .refresh(driver_arc.as_ref(), &small_cap.index, "crust-fdsnws")
            .await
            .unwrap();
        assert!(cache.snapshot().is_none());
        state.update_config(small_cap).unwrap();
        let snap_state = state.snapshot();
        let fallback_rows =
            query_spans_cached(&snap_state, driver_arc.as_ref(), &SpanQuery::default())
                .await
                .unwrap();
        let sql_rows = driver_arc.query_spans(&SpanQuery::default()).await.unwrap();
        assert_eq!(fallback_rows, sql_rows);

        // Exact cap (max_rows = 6) -> populated again.
        let mut exact_cap = FdsnwsConfig::default();
        exact_cap.index.span_cache_max_rows = 6;
        cache
            .refresh(driver_arc.as_ref(), &exact_cap.index, "crust-fdsnws")
            .await
            .unwrap();
        assert_eq!(cache.snapshot().unwrap().len(), 6);

        // 0 disables -> clears snapshot immediately.
        let mut disabled = FdsnwsConfig::default();
        disabled.index.span_cache_max_rows = 0;
        cache
            .refresh(driver_arc.as_ref(), &disabled.index, "crust-fdsnws")
            .await
            .unwrap();
        assert!(cache.snapshot().is_none());

        // Oversized SEED code (> 8-byte station) -> drops snapshot as if cap exceeded and falls back to SQL.
        driver_arc
            .replace_file_index(
                NewArchiveFile {
                    root_id: 1,
                    rel_path: "2024/IU/TOOLONGSTATION/BHZ.D".to_string(),
                    size_bytes: 512,
                    mtime_ns: 200,
                    inode: 202,
                    scanned_ns: 200,
                    replaces: ExpectedRow::Any,
                },
                vec![NewSection {
                    network: "IU".to_string(),
                    station: "TOOLONGSTATION".to_string(),
                    location: "00".to_string(),
                    channel: "BHZ".to_string(),
                    quality: "D".to_string(),
                    sample_rate: 20.0,
                    format_version: 2,
                    start_ns: 100,
                    end_ns: 200,
                    byte_offset: 0,
                    byte_len: 512,
                    timeindex_blob: None,
                    updated_ns: 200,
                    spans: vec![NewSpan {
                        network: "IU".to_string(),
                        station: "TOOLONGSTATION".to_string(),
                        location: "00".to_string(),
                        channel: "BHZ".to_string(),
                        quality: "D".to_string(),
                        sample_rate: 20.0,
                        start_ns: 100,
                        end_ns: 200,
                        updated_ns: 200,
                    }],
                }],
            )
            .await
            .unwrap();

        cache
            .refresh(driver_arc.as_ref(), &IndexConfig::default(), "crust-fdsnws")
            .await
            .unwrap();
        assert!(
            cache.snapshot().is_none(),
            "oversized SEED code must drop snapshot"
        );
        state.update_config(FdsnwsConfig::default()).unwrap();
        let snap_state = state.snapshot();
        let fallback_rows =
            query_spans_cached(&snap_state, driver_arc.as_ref(), &SpanQuery::default())
                .await
                .unwrap();
        assert!(fallback_rows.iter().any(|s| s.station == "TOOLONGSTATION"));
    }

    #[derive(Debug)]
    struct CountingBackendDriver {
        backend: &'static str,
        inner: SqlAvailabilityIndexDriver,
        query_calls: std::sync::atomic::AtomicUsize,
    }

    impl AvailabilityIndexDriver for CountingBackendDriver {
        fn backend_name(&self) -> &'static str {
            self.backend
        }

        fn ensure_schema(&self) -> crate::index::driver::BoxFuture<'_, Result<(), IndexError>> {
            self.inner.ensure_schema()
        }

        fn list_files_for_root(
            &self,
            root_id: i64,
        ) -> crate::index::driver::BoxFuture<
            '_,
            Result<Vec<crate::index::driver::ArchiveFileRecord>, IndexError>,
        > {
            self.inner.list_files_for_root(root_id)
        }

        fn get_file_state(
            &self,
            root_id: i64,
            rel_path: &str,
        ) -> crate::index::driver::BoxFuture<
            '_,
            Result<Option<crate::index::driver::FileIndexState>, IndexError>,
        > {
            self.inner.get_file_state(root_id, rel_path)
        }

        fn replace_file_index(
            &self,
            file: NewArchiveFile,
            sections: Vec<NewSection>,
        ) -> crate::index::driver::BoxFuture<'_, Result<i64, IndexError>> {
            self.inner.replace_file_index(file, sections)
        }

        fn append_file_index(
            &self,
            update: crate::index::driver::AppendFileUpdate,
        ) -> crate::index::driver::BoxFuture<'_, Result<(), IndexError>> {
            self.inner.append_file_index(update)
        }

        fn delete_file(
            &self,
            file_id: i64,
        ) -> crate::index::driver::BoxFuture<'_, Result<(), IndexError>> {
            self.inner.delete_file(file_id)
        }

        fn delete_files_under(
            &self,
            root_id: i64,
            rel_dir: &str,
        ) -> crate::index::driver::BoxFuture<'_, Result<u64, IndexError>> {
            self.inner.delete_files_under(root_id, rel_dir)
        }

        fn delete_files_not_in(
            &self,
            root_id: i64,
            present_rel_paths: &std::collections::HashSet<String>,
        ) -> crate::index::driver::BoxFuture<'_, Result<u64, IndexError>> {
            self.inner.delete_files_not_in(root_id, present_rel_paths)
        }

        fn delete_roots_not_in(
            &self,
            active_root_ids: &std::collections::HashSet<i64>,
        ) -> crate::index::driver::BoxFuture<'_, Result<u64, IndexError>> {
            self.inner.delete_roots_not_in(active_root_ids)
        }

        fn count_spans(&self) -> crate::index::driver::BoxFuture<'_, Result<u64, IndexError>> {
            self.inner.count_spans()
        }

        fn query_spans(
            &self,
            query: &SpanQuery,
        ) -> crate::index::driver::BoxFuture<'_, Result<Vec<SpanRecord>, IndexError>> {
            self.query_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.query_spans(query)
        }

        fn query_sections(
            &self,
            query: &SpanQuery,
        ) -> crate::index::driver::BoxFuture<
            '_,
            Result<Vec<crate::index::driver::SectionWithFile>, IndexError>,
        > {
            self.inner.query_sections(query)
        }

        fn checkpoint(&self) -> crate::index::driver::BoxFuture<'_, Result<(), IndexError>> {
            self.inner.checkpoint()
        }
    }

    #[tokio::test]
    async fn external_backends_bypass_by_default_and_serve_from_snapshot_when_opted_in() {
        use crate::config::FdsnwsConfig;
        use crate::runtime::FdsnwsState;
        use std::sync::atomic::Ordering;

        for backend in ["postgres", "mysql"] {
            let inner = seed_sqlite_fixture().await;
            let driver = Arc::new(CountingBackendDriver {
                backend,
                inner,
                query_calls: std::sync::atomic::AtomicUsize::new(0),
            });
            let driver_dyn: Arc<dyn AvailabilityIndexDriver> = driver.clone();
            let state =
                FdsnwsState::with_availability_index(FdsnwsConfig::default(), driver_dyn.clone())
                    .unwrap();
            let cache = Arc::new(AvailabilitySpanCache::new());
            state.set_span_cache(Some(Arc::clone(&cache)));

            // Default: span_cache_external_backends = false -> refresh stores None, reads hit SQL.
            cache
                .refresh(driver_dyn.as_ref(), &IndexConfig::default(), "crust-fdsnws")
                .await
                .unwrap();
            assert!(cache.snapshot().is_none());
            assert_eq!(driver.query_calls.load(Ordering::SeqCst), 0);

            let snap1 = state.snapshot();
            let rows1 = query_spans_cached(&snap1, driver_dyn.as_ref(), &SpanQuery::default())
                .await
                .unwrap();
            assert_eq!(rows1.len(), 6);
            assert_eq!(driver.query_calls.load(Ordering::SeqCst), 1);

            // Opt-in: span_cache_external_backends = true -> refresh populates snapshot (1 full load),
            // subsequent reads serve from snapshot with 0 SQL calls.
            let mut opt_in = FdsnwsConfig::default();
            opt_in.index.span_cache_external_backends = true;
            state.update_config(opt_in.clone()).unwrap();
            cache
                .refresh(driver_dyn.as_ref(), &opt_in.index, "crust-fdsnws")
                .await
                .unwrap();
            assert_eq!(cache.snapshot().unwrap().len(), 6);
            assert_eq!(driver.query_calls.load(Ordering::SeqCst), 2);

            let snap2 = state.snapshot();
            let rows2 = query_spans_cached(&snap2, driver_dyn.as_ref(), &SpanQuery::default())
                .await
                .unwrap();
            assert_eq!(rows2, rows1);
            assert_eq!(
                driver.query_calls.load(Ordering::SeqCst),
                2,
                "opted-in {backend} read must be served from Span Snapshot without SQL"
            );

            // Opt-out: clearing config drops snapshot and resumes SQL reads.
            cache
                .refresh(driver_dyn.as_ref(), &IndexConfig::default(), "crust-fdsnws")
                .await
                .unwrap();
            assert!(cache.snapshot().is_none());
            state.update_config(FdsnwsConfig::default()).unwrap();
            let snap3 = state.snapshot();
            let _ = query_spans_cached(&snap3, driver_dyn.as_ref(), &SpanQuery::default())
                .await
                .unwrap();
            assert_eq!(driver.query_calls.load(Ordering::SeqCst), 3);
        }
    }

    async fn run_warn_once_refresh_sequence() {
        let driver = seed_sqlite_fixture().await;
        let cache = AvailabilitySpanCache::new();

        let over_cap = IndexConfig {
            span_cache_max_rows: 5,
            ..Default::default()
        };

        let exact_cap = IndexConfig {
            span_cache_max_rows: 6,
            ..Default::default()
        };

        let disabled = IndexConfig {
            span_cache_max_rows: 0,
            ..Default::default()
        };

        // Phase 1: 5 refreshes while over cap -> 1 WARN.
        for _ in 0..5 {
            cache
                .refresh(&driver, &over_cap, "crust-fdsnws")
                .await
                .unwrap();
            assert!(cache.snapshot().is_none());
        }
        println!("__PHASE_1_END__");

        // Phase 2: raise cap -> refresh succeeds -> 0 WARNs.
        cache
            .refresh(&driver, &exact_cap, "crust-fdsnws")
            .await
            .unwrap();
        assert_eq!(cache.snapshot().unwrap().len(), 6);
        println!("__PHASE_2_END__");

        // Phase 3: lower cap again -> 2 refreshes -> 1 WARN (2 total).
        for _ in 0..2 {
            cache
                .refresh(&driver, &over_cap, "crust-fdsnws")
                .await
                .unwrap();
            assert!(cache.snapshot().is_none());
        }
        println!("__PHASE_3_END__");

        // Phase 4: disable cache (clears condition), then re-enable while still over cap -> 1 WARN.
        cache
            .refresh(&driver, &disabled, "crust-fdsnws")
            .await
            .unwrap();
        assert!(cache.snapshot().is_none());
        for _ in 0..2 {
            cache
                .refresh(&driver, &over_cap, "crust-fdsnws")
                .await
                .unwrap();
            assert!(cache.snapshot().is_none());
        }
        println!("__PHASE_4_END__");

        // Phase 5: raise cap, seed oversized SEED code -> 3 refreshes -> 1 oversized WARN.
        let oversized_station = "S".repeat(64);
        let oversized_file = NewArchiveFile {
            root_id: 1,
            rel_path: "2024/IU/OVERSIZED/BHZ.D".to_string(),
            size_bytes: 512,
            mtime_ns: 200,
            inode: 202,
            scanned_ns: 200,
            replaces: ExpectedRow::Any,
        };
        driver
            .replace_file_index(
                oversized_file.clone(),
                vec![NewSection {
                    network: "IU".to_string(),
                    station: oversized_station.clone(),
                    location: "00".to_string(),
                    channel: "BHZ".to_string(),
                    quality: "D".to_string(),
                    sample_rate: 20.0,
                    format_version: 2,
                    start_ns: 100,
                    end_ns: 200,
                    byte_offset: 0,
                    byte_len: 512,
                    timeindex_blob: None,
                    updated_ns: 200,
                    spans: vec![NewSpan {
                        network: "IU".to_string(),
                        station: oversized_station,
                        location: "00".to_string(),
                        channel: "BHZ".to_string(),
                        quality: "D".to_string(),
                        sample_rate: 20.0,
                        start_ns: 100,
                        end_ns: 200,
                        updated_ns: 200,
                    }],
                }],
            )
            .await
            .unwrap();

        for _ in 0..3 {
            cache
                .refresh(&driver, &IndexConfig::default(), "crust-fdsnws")
                .await
                .unwrap();
            assert!(cache.snapshot().is_none());
        }
        println!("__PHASE_5_END__");
    }

    fn collect_warn_messages(segment: &str) -> Vec<String> {
        segment
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|val| val.get("level").and_then(|v| v.as_str()) == Some("WARN"))
            .filter_map(|val| {
                val.get("msg")
                    .and_then(|v| v.as_str())
                    .map(ToOwned::to_owned)
            })
            .collect()
    }

    #[test]
    fn refresh_warns_once_per_drop_condition_until_cleared() {
        const CHILD_ENV: &str = "CRUST_FDSNWS_SPAN_CACHE_WARN_CHILD";
        if std::env::var_os(CHILD_ENV).is_some() {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(run_warn_once_refresh_sequence());
            return;
        }

        let exe = std::env::current_exe().unwrap();
        let output = std::process::Command::new(exe)
            .env(CHILD_ENV, "1")
            .args([
                "index::span_cache::tests::refresh_warns_once_per_drop_condition_until_cleared",
                "--exact",
                "--nocapture",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child test failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("1 passed"),
            "expected child test to execute: {stdout}"
        );

        let (p1, rest) = stdout
            .split_once("__PHASE_1_END__")
            .expect("phase 1 marker missing");
        let (p2, rest) = rest
            .split_once("__PHASE_2_END__")
            .expect("phase 2 marker missing");
        let (p3, rest) = rest
            .split_once("__PHASE_3_END__")
            .expect("phase 3 marker missing");
        let (p4, rest) = rest
            .split_once("__PHASE_4_END__")
            .expect("phase 4 marker missing");
        let (p5, _) = rest
            .split_once("__PHASE_5_END__")
            .expect("phase 5 marker missing");

        let w1 = collect_warn_messages(p1);
        let w2 = collect_warn_messages(p2);
        let w3 = collect_warn_messages(p3);
        let w4 = collect_warn_messages(p4);
        let w5 = collect_warn_messages(p5);

        assert_eq!(
            w1.iter()
                .filter(|m| m.contains("exceeds span_cache_max_rows"))
                .count(),
            1,
            "expected 1 over-cap WARN across 5 refreshes in phase 1, got: {w1:?}"
        );
        assert!(w2.is_empty(), "expected 0 WARNs in phase 2, got: {w2:?}");
        assert_eq!(
            w3.iter()
                .filter(|m| m.contains("exceeds span_cache_max_rows"))
                .count(),
            1,
            "expected 1 over-cap WARN after recovery and re-exceeding in phase 3, got: {w3:?}"
        );
        let total_cap_warns_p1_to_p3 = w1
            .iter()
            .chain(w3.iter())
            .filter(|m| m.contains("exceeds span_cache_max_rows"))
            .count();
        assert_eq!(total_cap_warns_p1_to_p3, 2);

        assert_eq!(
            w4.iter()
                .filter(|m| m.contains("exceeds span_cache_max_rows"))
                .count(),
            1,
            "expected 1 over-cap WARN after disabling and re-enabling in phase 4, got: {w4:?}"
        );
        assert_eq!(
            w5.iter()
                .filter(|m| m.contains("exceeding inline Span Snapshot capacity"))
                .count(),
            1,
            "expected 1 oversized SEED code WARN across 3 refreshes in phase 5, got: {w5:?}"
        );
    }
}
