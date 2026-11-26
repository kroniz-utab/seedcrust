use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::SeekFrom;
use std::path::{Path, PathBuf};

use crust_auth::AuthIdentity;
use crust_mseed::header::{MS2_FSDH_LEN, MS3_FSDH_LEN};
use crust_mseed::{detect_record_len, parse_header};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::auth::is_station_accessible;
use crate::dataselect::{
    DataselectFormat, DataselectSelection, RecordDeduplicator, append_formatted_record,
    extract_record_quality, record_time_bounds,
};
use crate::index::{
    AvailabilityIndexDriver, IndexError, ResolvedArchiveRoot, SectionWithFile, SpanQuery,
    SpanRecord, jitter_ns_for_sample_rate, lookup_timeindex_offset, sample_rates_equal,
};
use crate::request::ChannelFilter;
use crate::runtime::FdsnwsRuntimeSnapshot;

const ARCHIVE_READ_CHUNK_BYTES: usize = 64 * 1024;

/// Planned cold-archive read work after SQL `spans` pruning and `sections` lookup.
#[derive(Debug, Default)]
pub struct ArchiveReadPlan {
    pub tasks: Vec<SectionReadTask>,
    pub estimated_bytes: u64,
    pub saw_denied_restricted: bool,
    pub latest_archived_end_ns: Option<i64>,
    pub earliest_hot_start_ns: Option<i64>,
}

type TimeWindow = (Option<i64>, Option<i64>);

/// Byte-range read task for a single indexed `sections` row.
#[derive(Debug, Clone)]
pub struct SectionReadTask {
    pub abs_path: PathBuf,
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub seek_start: u64,
    pub section_end: u64,
    pub monotonic: bool,
    pub windows: Vec<TimeWindow>,
    pub max_window_end_ns: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct ChannelKey {
    network: String,
    station: String,
    location: String,
    channel: String,
}

#[derive(Debug, Clone)]
struct MergedSpanSegment {
    sample_rate: f64,
    start_ns: i64,
    end_ns: i64,
    section_ids: Vec<i64>,
}

#[derive(Debug, Clone)]
struct SurvivingSegment {
    channel: ChannelKey,
    eff_start_ns: i64,
    eff_end_ns: i64,
    section_ids: Vec<i64>,
}

/// Plan cold archive reads by querying `spans`, enforcing `is_station_accessible`, merging
/// contiguous spans (`jitter_ns_for_sample_rate`), applying `minimumlength` and `longestonly`,
/// and resolving `sections` byte-range seek offsets via `timeindex_blob`.
pub async fn plan_archive_reads(
    snap: &FdsnwsRuntimeSnapshot,
    driver: &dyn AvailabilityIndexDriver,
    identity: Option<&AuthIdentity>,
    selections: &[DataselectSelection],
    qualities: &[String],
    minimum_length: Option<f64>,
    longest_only: bool,
) -> Result<ArchiveReadPlan, IndexError> {
    let span_query = build_dataselect_span_query(selections, qualities);
    let spans = driver.query_spans(&span_query).await?;

    let mut plan = ArchiveReadPlan::default();
    if spans.is_empty() {
        return Ok(plan);
    }

    let mut all_surviving: Vec<SurvivingSegment> = Vec::new();
    let mut accessible_spans: Vec<&SpanRecord> = Vec::new();
    let mut channel_latest_end: HashMap<ChannelKey, i64> = HashMap::new();
    let mut has_unarchived_selection = false;

    for sel in selections {
        let mut by_channel: BTreeMap<ChannelKey, Vec<&SpanRecord>> = BTreeMap::new();
        let mut matched_accessible_for_sel = false;

        for span in &spans {
            if !sel.matches_channel(&span.network, &span.station, &span.location, &span.channel) {
                continue;
            }
            if !sel.overlaps_interval(span.start_ns, span.end_ns) {
                continue;
            }
            if !snap.visibility.allows(&span.network, &span.station, &[]) {
                continue;
            }
            if !is_station_accessible(snap, identity, &span.network, &span.station, &[]) {
                plan.saw_denied_restricted = true;
                continue;
            }
            matched_accessible_for_sel = true;
            accessible_spans.push(span);
            plan.latest_archived_end_ns = Some(
                plan.latest_archived_end_ns
                    .map_or(span.end_ns, |cur| cur.max(span.end_ns)),
            );
            let key = ChannelKey {
                network: span.network.clone(),
                station: span.station.clone(),
                location: span.location.clone(),
                channel: span.channel.clone(),
            };
            channel_latest_end
                .entry(key.clone())
                .and_modify(|e| *e = (*e).max(span.end_ns))
                .or_insert(span.end_ns);
            by_channel.entry(key).or_default().push(span);
        }

        if !matched_accessible_for_sel {
            has_unarchived_selection = true;
        }

        for (key, mut ch_spans) in by_channel {
            let merged = merge_contiguous_spans(&mut ch_spans);
            for seg in merged {
                let Some((eff_start, eff_end)) = clamp_segment_to_selection(&seg, sel) else {
                    continue;
                };
                if let Some(min_secs) = minimum_length {
                    let dur_secs = (eff_end.saturating_sub(eff_start)) as f64 / 1_000_000_000.0;
                    if dur_secs < min_secs {
                        continue;
                    }
                }
                all_surviving.push(SurvivingSegment {
                    channel: key.clone(),
                    eff_start_ns: eff_start,
                    eff_end_ns: eff_end,
                    section_ids: seg.section_ids,
                });
            }
        }
    }

    if !has_unarchived_selection && !channel_latest_end.is_empty() {
        plan.earliest_hot_start_ns = channel_latest_end.values().copied().min();
    } else if !accessible_spans.is_empty() {
        plan.earliest_hot_start_ns = accessible_spans.iter().map(|s| s.start_ns).min();
    }

    if longest_only {
        all_surviving = keep_longest_per_channel(all_surviving);
    }

    if all_surviving.is_empty() {
        return Ok(plan);
    }

    let mut surviving_section_ids = HashSet::new();
    let mut windows_by_channel: HashMap<ChannelKey, Vec<TimeWindow>> = HashMap::new();
    for seg in all_surviving {
        for sec_id in seg.section_ids {
            surviving_section_ids.insert(sec_id);
        }
        windows_by_channel
            .entry(seg.channel)
            .or_default()
            .push((Some(seg.eff_start_ns), Some(seg.eff_end_ns)));
    }

    // Re-apply explicit realtime_gap_cap if present on any selection
    for windows in windows_by_channel.values_mut() {
        windows.sort_by_key(|(s, e)| (*s, *e));
    }

    let sections = driver.query_sections(&span_query).await?;
    let roots = ResolvedArchiveRoot::from_configs(&snap.config.archives, snap.base_dir.as_deref());
    let root_map: HashMap<i64, PathBuf> = roots
        .into_iter()
        .map(|r| (r.root_id, r.root_path))
        .collect();

    for sec_row in sections {
        let sec = &sec_row.section;
        if !surviving_section_ids.contains(&sec.section_id) {
            continue;
        }
        let key = ChannelKey {
            network: sec.network.clone(),
            station: sec.station.clone(),
            location: sec.location.clone(),
            channel: sec.channel.clone(),
        };
        let Some(ch_windows) = windows_by_channel.get(&key) else {
            continue;
        };

        let matching_windows: Vec<(Option<i64>, Option<i64>)> = ch_windows
            .iter()
            .copied()
            .filter(|(ws, we)| {
                ws.is_none_or(|s| sec.end_ns >= s) && we.is_none_or(|e| sec.start_ns <= e)
            })
            .collect();
        if matching_windows.is_empty() {
            continue;
        }

        let Some(root_path) = root_map.get(&sec_row.root_id) else {
            tracing::warn!(
                root_id = sec_row.root_id,
                rel_path = %sec_row.rel_path,
                "archive section references unknown root_id; skipping"
            );
            continue;
        };

        let Some(task) = build_section_read_task(root_path, &sec_row, matching_windows) else {
            continue;
        };
        plan.estimated_bytes = plan
            .estimated_bytes
            .saturating_add(estimate_task_bytes(&sec_row, &task));
        plan.tasks.push(task);
    }

    Ok(plan)
}

fn build_section_read_task(
    root_path: &Path,
    sec_row: &SectionWithFile,
    windows: Vec<TimeWindow>,
) -> Option<SectionReadTask> {
    let sec = &sec_row.section;
    if sec.byte_offset < 0 || sec.byte_len <= 0 {
        return None;
    }
    let sec_start = sec.byte_offset as u64;
    let sec_end = sec_start.saturating_add(sec.byte_len as u64);

    let min_win_start = windows.iter().filter_map(|(s, _)| *s).min();
    let max_win_end = if windows.iter().all(|(_, e)| e.is_some()) {
        windows.iter().filter_map(|(_, e)| *e).max()
    } else {
        None
    };

    let seek_start = if let (Some(blob), Some(target_ns)) =
        (sec.timeindex_blob.as_deref(), min_win_start)
        && let Some(indexed_off) = lookup_timeindex_offset(blob, target_ns)
        && indexed_off >= sec.byte_offset
        && (indexed_off as u64) < sec_end
    {
        indexed_off as u64
    } else {
        sec_start
    };

    Some(SectionReadTask {
        abs_path: root_path.join(&sec_row.rel_path),
        network: sec.network.clone(),
        station: sec.station.clone(),
        location: sec.location.clone(),
        channel: sec.channel.clone(),
        seek_start,
        section_end: sec_end,
        monotonic: sec.timeindex_blob.is_some(),
        windows,
        max_window_end_ns: max_win_end,
    })
}

fn estimate_task_bytes(sec_row: &SectionWithFile, task: &SectionReadTask) -> u64 {
    let sec = &sec_row.section;
    let range_bytes = task.section_end.saturating_sub(task.seek_start);
    let total_sec_ns = sec.end_ns.saturating_sub(sec.start_ns);
    if total_sec_ns <= 0 {
        return range_bytes;
    }
    let mut covered_ns: i64 = 0;
    for &(ws, we) in &task.windows {
        let s = ws.map_or(sec.start_ns, |v| v.max(sec.start_ns));
        let e = we.map_or(sec.end_ns, |v| v.min(sec.end_ns));
        if e > s {
            covered_ns = covered_ns.saturating_add(e.saturating_sub(s));
        }
    }
    let ratio = (covered_ns as f64 / total_sec_ns as f64).clamp(0.0, 1.0);
    let est = ((sec.byte_len as f64) * ratio).ceil() as u64;
    est.clamp(1, range_bytes.max(1))
}

fn build_dataselect_span_query(
    selections: &[DataselectSelection],
    qualities: &[String],
) -> SpanQuery {
    let start_ns = if selections.iter().all(|s| s.start_ns.is_some()) {
        selections.iter().filter_map(|s| s.start_ns).min()
    } else {
        None
    };
    let end_ns = if selections.iter().all(|s| s.eff_end_ns.is_some()) {
        selections.iter().filter_map(|s| s.eff_end_ns).max()
    } else {
        None
    };

    let exact_networks = extract_exact_literals(selections, |cf| cf.net.as_deref());
    let exact_stations = extract_exact_literals(selections, |cf| cf.sta.as_deref());

    SpanQuery {
        start_ns,
        end_ns,
        qualities: Some(qualities.to_vec()),
        exact_networks,
        exact_stations,
    }
}

fn extract_exact_literals(
    selections: &[DataselectSelection],
    getter: impl Fn(&ChannelFilter) -> Option<&[String]>,
) -> Option<Vec<String>> {
    let mut out = Vec::new();
    for sel in selections {
        let cf = sel.channel.as_ref()?;
        let items = getter(cf)?;
        if items.is_empty() {
            return None;
        }
        for item in items {
            if item.contains('*') || item.contains('?') {
                return None;
            }
            if !out.contains(item) {
                out.push(item.clone());
            }
        }
    }
    if out.is_empty() { None } else { Some(out) }
}

fn merge_contiguous_spans(spans: &mut [&SpanRecord]) -> Vec<MergedSpanSegment> {
    spans.sort_by(|a, b| {
        a.start_ns
            .cmp(&b.start_ns)
            .then_with(|| a.end_ns.cmp(&b.end_ns))
    });

    let mut merged: Vec<MergedSpanSegment> = Vec::new();
    for span in spans.iter().copied() {
        if let Some(last) = merged.last_mut()
            && sample_rates_equal(last.sample_rate, span.sample_rate)
        {
            let jitter_ns = jitter_ns_for_sample_rate(last.sample_rate);
            if span.start_ns <= last.end_ns.saturating_add(jitter_ns) {
                last.end_ns = last.end_ns.max(span.end_ns);
                if !last.section_ids.contains(&span.section_id) {
                    last.section_ids.push(span.section_id);
                }
                continue;
            }
        }
        merged.push(MergedSpanSegment {
            sample_rate: span.sample_rate,
            start_ns: span.start_ns,
            end_ns: span.end_ns,
            section_ids: vec![span.section_id],
        });
    }
    merged
}

fn clamp_segment_to_selection(
    seg: &MergedSpanSegment,
    sel: &DataselectSelection,
) -> Option<(i64, i64)> {
    let eff_start = sel.start_ns.map_or(seg.start_ns, |s| seg.start_ns.max(s));
    let eff_end = sel.eff_end_ns.map_or(seg.end_ns, |e| seg.end_ns.min(e));
    let query_nonzero = sel.start_ns != sel.eff_end_ns;
    let original_nonzero = seg.end_ns > seg.start_ns;
    if eff_start > eff_end || (query_nonzero && original_nonzero && eff_start == eff_end) {
        return None;
    }
    Some((eff_start, eff_end))
}

fn keep_longest_per_channel(segments: Vec<SurvivingSegment>) -> Vec<SurvivingSegment> {
    let mut best: BTreeMap<ChannelKey, SurvivingSegment> = BTreeMap::new();
    for seg in segments {
        let seg_len = seg.eff_end_ns.saturating_sub(seg.eff_start_ns);
        match best.get(&seg.channel) {
            Some(existing) => {
                let cur_len = existing.eff_end_ns.saturating_sub(existing.eff_start_ns);
                let replace = seg_len > cur_len
                    || (seg_len == cur_len && seg.eff_start_ns < existing.eff_start_ns);
                if replace {
                    best.insert(seg.channel.clone(), seg);
                }
            }
            None => {
                best.insert(seg.channel.clone(), seg);
            }
        }
    }
    best.into_values().collect()
}

/// Incremental async byte-range reader over a single [`SectionReadTask`].
pub struct SectionStreamReader {
    task: SectionReadTask,
    file: File,
    pos: u64,
    buf: Vec<u8>,
    read_buf: Vec<u8>,
    eof: bool,
}

impl SectionStreamReader {
    /// Open `task.abs_path` and seek directly to `task.seek_start`.
    pub async fn open(task: SectionReadTask) -> Result<Self, std::io::Error> {
        let mut file = File::open(&task.abs_path).await?;
        file.seek(SeekFrom::Start(task.seek_start)).await?;
        let pos = task.seek_start;
        Ok(Self {
            task,
            file,
            pos,
            buf: Vec::with_capacity(ARCHIVE_READ_CHUNK_BYTES),
            read_buf: vec![0u8; ARCHIVE_READ_CHUNK_BYTES],
            eof: false,
        })
    }

    /// Read and format matching records until at least `target_bytes` are appended to `out`
    /// or this section reaches EOF / past `max_window_end_ns`. Returns `Ok(true)` if more
    /// records may remain, `Ok(false)` when this section is exhausted.
    pub async fn read_until_chunk(
        &mut self,
        target_format: DataselectFormat,
        qualities: &[String],
        dedup: &mut RecordDeduplicator,
        out: &mut Vec<u8>,
        target_bytes: usize,
    ) -> Result<bool, std::io::Error> {
        while out.len() < target_bytes {
            while !self.eof
                && self.pos < self.task.section_end
                && self.buf.len() < MS2_FSDH_LEN.max(ARCHIVE_READ_CHUNK_BYTES)
            {
                let remaining = (self.task.section_end - self.pos) as usize;
                let max_read = remaining.min(self.read_buf.len());
                if max_read == 0 {
                    self.eof = true;
                    break;
                }
                let n = self.file.read(&mut self.read_buf[..max_read]).await?;
                if n == 0 {
                    self.eof = true;
                    break;
                }
                self.pos = self.pos.saturating_add(n as u64);
                self.buf.extend_from_slice(&self.read_buf[..n]);
            }

            if self.buf.len() < MS3_FSDH_LEN {
                return Ok(false);
            }

            let Ok((_ver, reclen)) = detect_record_len(&self.buf) else {
                return Ok(false);
            };

            while !self.eof && self.pos < self.task.section_end && self.buf.len() < reclen {
                let remaining = (self.task.section_end - self.pos) as usize;
                let max_read = remaining.min(self.read_buf.len());
                if max_read == 0 {
                    self.eof = true;
                    break;
                }
                let n = self.file.read(&mut self.read_buf[..max_read]).await?;
                if n == 0 {
                    self.eof = true;
                    break;
                }
                self.pos = self.pos.saturating_add(n as u64);
                self.buf.extend_from_slice(&self.read_buf[..n]);
            }

            if self.buf.len() < reclen {
                return Ok(false);
            }

            let rec_slice = &self.buf[..reclen];
            let Ok(hdr) = parse_header(rec_slice) else {
                return Ok(false);
            };

            let (rec_start_ns, rec_end_ns) = record_time_bounds(&hdr);
            if self.task.monotonic
                && self
                    .task
                    .max_window_end_ns
                    .is_some_and(|max_end| rec_start_ns > max_end)
            {
                return Ok(false);
            }

            let net = hdr.source_id.network();
            let sta = hdr.source_id.station();
            let loc = hdr.source_id.location();
            let cha = hdr.source_id.channel_code();
            let q = extract_record_quality(&hdr);

            let channel_ok = net == self.task.network
                && sta == self.task.station
                && loc == self.task.location
                && cha == self.task.channel;
            let quality_ok = qualities
                .iter()
                .any(|allowed| allowed == "*" || allowed == &q);
            let time_ok = self.task.windows.iter().any(|&(ws, we)| {
                ws.is_none_or(|s| rec_end_ns >= s) && we.is_none_or(|e| rec_start_ns <= e)
            });

            if channel_ok
                && quality_ok
                && time_ok
                && dedup.insert_if_unique(
                    hdr.source_id.as_urn(),
                    rec_start_ns,
                    hdr.sample_count,
                    hdr.format_version,
                )
                && let Err(err) = append_formatted_record(rec_slice, &hdr, target_format, out)
            {
                tracing::warn!(
                    path = %self.task.abs_path.display(),
                    error = %err,
                    "failed to format miniSEED archive record; skipping"
                );
            }

            self.buf.drain(..reclen);
        }

        Ok(true)
    }
}
