use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::SeekFrom;
use std::path::{Path, PathBuf};

use crust_auth::AuthIdentity;
use crust_mseed::header::{MS2_FSDH_LEN, MS3_FSDH_LEN};
use crust_mseed::{ParseOptions, detect_record_len, parse_header_with_options};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::auth::is_station_accessible;
use crate::config::FdsnwsConfig;
use crate::dataselect::hot::{DeniedHotSpan, HotWaveformRecord};
use crate::dataselect::{
    DataselectFormat, DataselectSelection, REPACK_V2_TARGET_RECLEN, RecordDeduplicator,
    append_formatted_record, extract_record_quality, quality_rank, record_time_bounds,
};
use crate::index::{
    AvailabilityIndexDriver, IndexError, ResolvedArchiveRoot, SectionWithFile, SpanQuery,
    SpanRecord, jitter_ns_for_sample_rate, lookup_timeindex_offset, sample_rates_equal,
};
use crate::request::extract_exact_channel_literals;
use crate::runtime::FdsnwsRuntimeSnapshot;

const ARCHIVE_READ_CHUNK_BYTES: usize = 64 * 1024;
const HOT_OVERLAP_BACKOFF_NS: i64 = 60 * 1_000_000_000;
const DEFAULT_HOT_LOOKBACK_NS: i64 = 3600 * 1_000_000_000;

/// Hot-tail query window and the subset of selections that require hot data.
#[derive(Debug, Clone)]
pub struct HotWindowPlan {
    pub window: (i64, i64),
    pub selections: Vec<DataselectSelection>,
}

/// Planned cold-archive read work after SQL `spans` pruning, unified cold+hot timeline merging,
/// and `sections` lookup.
#[derive(Debug, Default)]
pub struct ArchiveReadPlan {
    pub tasks: Vec<SectionReadTask>,
    pub estimated_bytes: u64,
    pub saw_denied_restricted: bool,
    pub surviving_hot_indices: Vec<usize>,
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
struct TimelineSpan {
    sample_rate: f64,
    start_ns: i64,
    end_ns: i64,
    section_id: Option<i64>,
}

#[derive(Debug, Clone)]
struct MergedTimelineSegment {
    sample_rate: f64,
    start_ns: i64,
    end_ns: i64,
    section_ids: Vec<i64>,
}

#[derive(Debug, Clone)]
struct SurvivingSegment {
    channel: ChannelKey,
    sample_rate: f64,
    eff_start_ns: i64,
    eff_end_ns: i64,
    end_clamped_by_sel: bool,
    section_ids: Vec<i64>,
}

/// Query indexed cold `spans` matching `selections` and `qualities`.
pub async fn query_archive_spans(
    driver: &dyn AvailabilityIndexDriver,
    selections: &[DataselectSelection],
    qualities: &[String],
) -> Result<Vec<SpanRecord>, IndexError> {
    let span_query = build_dataselect_span_query(selections, qualities);
    driver.query_spans(&span_query).await
}

/// Determine whether hot fetching is needed and compute the bounded hot window from only those
/// selections that are non-exact or lag behind their requested `eff_end_ns`.
pub fn compute_hot_window(
    cfg: &FdsnwsConfig,
    selections: &[DataselectSelection],
    cold_spans: &[SpanRecord],
    now_ns: i64,
    realtime_gap_cap_ns: Option<i64>,
) -> Option<HotWindowPlan> {
    if !cfg.realtime.enabled {
        return None;
    }

    let cap_end = realtime_gap_cap_ns.unwrap_or(now_ns);
    let default_lookback = now_ns.saturating_sub(DEFAULT_HOT_LOOKBACK_NS);
    let mut hot_selections = Vec::new();
    let mut min_hot_start: Option<i64> = None;
    let mut max_hot_end: Option<i64> = None;

    for sel in selections {
        let sel_end = sel.eff_end_ns.unwrap_or(cap_end);
        if sel.start_ns.is_some_and(|s| s > sel_end) {
            continue;
        }

        let sel_hot_start = if let Some(exact_tuples) = sel.exact_nslc_tuples() {
            let mut all_covered = true;
            let mut min_archived_end: Option<i64> = None;
            let mut all_have_archive = true;

            for (n, s, l, c) in &exact_tuples {
                let archived_end = cold_spans
                    .iter()
                    .filter(|sp| {
                        &sp.network == n
                            && &sp.station == s
                            && &sp.location == l
                            && &sp.channel == c
                            && sel.overlaps_half_open_span(sp.start_ns, sp.end_ns)
                    })
                    .map(|sp| sp.end_ns)
                    .max();
                match archived_end {
                    Some(end) => {
                        if end < sel_end {
                            all_covered = false;
                        }
                        min_archived_end = Some(min_archived_end.map_or(end, |cur| cur.min(end)));
                    }
                    None => {
                        all_covered = false;
                        all_have_archive = false;
                    }
                }
            }

            if all_covered {
                continue;
            }

            match (
                sel.start_ns,
                all_have_archive.then_some(min_archived_end).flatten(),
            ) {
                (Some(s), Some(arch_end)) => s.max(arch_end.saturating_sub(HOT_OVERLAP_BACKOFF_NS)),
                (Some(s), None) => s,
                (None, Some(arch_end)) => arch_end.saturating_sub(HOT_OVERLAP_BACKOFF_NS),
                (None, None) => default_lookback,
            }
        } else {
            // Bound wildcard selections like exact ones: older data comes from the cold archive.
            sel.start_ns
                .map_or(default_lookback, |s| s.max(default_lookback))
        };

        if sel_hot_start > sel_end {
            continue;
        }

        min_hot_start = Some(min_hot_start.map_or(sel_hot_start, |cur| cur.min(sel_hot_start)));
        max_hot_end = Some(max_hot_end.map_or(sel_end, |cur| cur.max(sel_end)));
        hot_selections.push(sel.clone());
    }

    let (Some(hot_start), Some(hot_end)) = (min_hot_start, max_hot_end) else {
        return None;
    };
    if hot_start > hot_end || hot_selections.is_empty() {
        return None;
    }

    Some(HotWindowPlan {
        window: (hot_start, hot_end),
        selections: hot_selections,
    })
}

/// Inputs for [`build_archive_read_plan`].
pub struct ArchivePlanInputs<'a> {
    pub snap: &'a FdsnwsRuntimeSnapshot,
    pub driver: Option<&'a dyn AvailabilityIndexDriver>,
    pub identity: Option<&'a AuthIdentity>,
    pub selections: &'a [DataselectSelection],
    pub qualities: &'a [String],
    pub cold_spans: &'a [SpanRecord],
    pub hot_records: &'a [HotWaveformRecord],
    pub denied_hot_spans: &'a [DeniedHotSpan],
    pub output_format: DataselectFormat,
    pub minimum_length: Option<f64>,
    pub longest_only: bool,
}

/// Plan cold archive reads and filter unified cold+hot segments by `minimumlength`,
/// `longestonly`, `ScopeFilter`, and `is_station_accessible`.
pub async fn build_archive_read_plan(
    input: &ArchivePlanInputs<'_>,
) -> Result<ArchiveReadPlan, IndexError> {
    let mut plan = ArchiveReadPlan::default();
    if input.cold_spans.is_empty()
        && input.hot_records.is_empty()
        && input.denied_hot_spans.is_empty()
    {
        return Ok(plan);
    }

    let (all_surviving, saw_denied) = collect_surviving_segments(input);
    plan.saw_denied_restricted = saw_denied;

    if !input.hot_records.is_empty() {
        plan.surviving_hot_indices =
            filter_surviving_hot_indices(input.hot_records, &all_surviving);
    }

    if all_surviving.is_empty() {
        return Ok(plan);
    }

    let Some(driver) = input.driver else {
        return Ok(plan);
    };

    let (surviving_section_ids, windows_by_channel) = collect_section_windows(&all_surviving);
    if surviving_section_ids.is_empty() {
        return Ok(plan);
    }

    let span_query = build_dataselect_span_query(input.selections, input.qualities);
    let sections = driver.query_sections(&span_query).await?;
    let sort_by_quality = input.qualities.len() > 1;
    let (tasks, estimated_bytes) = build_sorted_section_tasks(
        input.snap,
        sections,
        &surviving_section_ids,
        &windows_by_channel,
        input.output_format,
        sort_by_quality,
    );
    plan.tasks = tasks;
    plan.estimated_bytes = estimated_bytes;
    Ok(plan)
}

/// Convenience wrapper for callers without pre-loaded hot records.
pub async fn plan_archive_reads(
    snap: &FdsnwsRuntimeSnapshot,
    driver: &dyn AvailabilityIndexDriver,
    identity: Option<&AuthIdentity>,
    selections: &[DataselectSelection],
    qualities: &[String],
    minimum_length: Option<f64>,
    longest_only: bool,
) -> Result<ArchiveReadPlan, IndexError> {
    let cold_spans = query_archive_spans(driver, selections, qualities).await?;
    build_archive_read_plan(&ArchivePlanInputs {
        snap,
        driver: Some(driver),
        identity,
        selections,
        qualities,
        cold_spans: &cold_spans,
        hot_records: &[],
        denied_hot_spans: &[],
        output_format: DataselectFormat::Mseed2,
        minimum_length,
        longest_only,
    })
    .await
}

fn collect_surviving_segments(input: &ArchivePlanInputs<'_>) -> (Vec<SurvivingSegment>, bool) {
    let mut all_surviving: Vec<SurvivingSegment> = Vec::new();
    let mut saw_denied_restricted = false;

    for sel in input.selections {
        let mut accessible_by_channel: BTreeMap<ChannelKey, Vec<TimelineSpan>> = BTreeMap::new();
        let mut denied_by_channel: BTreeMap<ChannelKey, Vec<TimelineSpan>> = BTreeMap::new();

        for span in input.cold_spans {
            if !sel.matches_channel(&span.network, &span.station, &span.location, &span.channel) {
                continue;
            }
            if !sel.overlaps_half_open_span(span.start_ns, span.end_ns) {
                continue;
            }
            if !input
                .snap
                .visibility
                .allows(&span.network, &span.station, &[])
            {
                continue;
            }
            let key = ChannelKey {
                network: span.network.clone(),
                station: span.station.clone(),
                location: span.location.clone(),
                channel: span.channel.clone(),
            };
            let item = TimelineSpan {
                sample_rate: span.sample_rate,
                start_ns: span.start_ns,
                end_ns: span.end_ns,
                section_id: Some(span.section_id),
            };
            if is_station_accessible(
                input.snap,
                input.identity,
                &span.network,
                &span.station,
                &[],
            ) {
                accessible_by_channel.entry(key).or_default().push(item);
            } else {
                denied_by_channel.entry(key).or_default().push(item);
            }
        }

        for rec in input.hot_records {
            if !sel.matches_channel(&rec.network, &rec.station, &rec.location, &rec.channel)
                || !sel.overlaps_interval(rec.start_ns, rec.last_sample_ns)
                || !input
                    .snap
                    .visibility
                    .allows(&rec.network, &rec.station, &[])
            {
                continue;
            }
            let key = ChannelKey {
                network: rec.network.clone(),
                station: rec.station.clone(),
                location: rec.location.clone(),
                channel: rec.channel.clone(),
            };
            accessible_by_channel
                .entry(key)
                .or_default()
                .push(TimelineSpan {
                    sample_rate: rec.sample_rate,
                    start_ns: rec.start_ns,
                    end_ns: rec.end_ns,
                    section_id: None,
                });
        }

        for ds in input.denied_hot_spans {
            if !sel.matches_channel(&ds.network, &ds.station, &ds.location, &ds.channel)
                || !sel.overlaps_interval(ds.start_ns, ds.last_sample_ns)
                || !input.snap.visibility.allows(&ds.network, &ds.station, &[])
            {
                continue;
            }
            let key = ChannelKey {
                network: ds.network.clone(),
                station: ds.station.clone(),
                location: ds.location.clone(),
                channel: ds.channel.clone(),
            };
            denied_by_channel
                .entry(key)
                .or_default()
                .push(TimelineSpan {
                    sample_rate: ds.sample_rate,
                    start_ns: ds.start_ns,
                    end_ns: ds.end_ns,
                    section_id: None,
                });
        }

        if !denied_by_channel.is_empty()
            && has_any_surviving_segment(&mut denied_by_channel, sel, input.minimum_length)
        {
            saw_denied_restricted = true;
        }

        for (key, mut ch_spans) in accessible_by_channel {
            let merged = merge_contiguous_timeline(&mut ch_spans);
            for seg in merged {
                let Some((eff_start, eff_end, end_clamped_by_sel)) =
                    clamp_segment_to_selection(&seg, sel)
                else {
                    continue;
                };
                if !meets_minimum_length(eff_start, eff_end, input.minimum_length) {
                    continue;
                }
                all_surviving.push(SurvivingSegment {
                    channel: key.clone(),
                    sample_rate: seg.sample_rate,
                    eff_start_ns: eff_start,
                    eff_end_ns: eff_end,
                    end_clamped_by_sel,
                    section_ids: seg.section_ids,
                });
            }
        }
    }

    if input.longest_only {
        all_surviving = keep_longest_per_channel(all_surviving);
    }

    (all_surviving, saw_denied_restricted)
}

fn has_any_surviving_segment(
    by_channel: &mut BTreeMap<ChannelKey, Vec<TimelineSpan>>,
    sel: &DataselectSelection,
    minimum_length: Option<f64>,
) -> bool {
    for ch_spans in by_channel.values_mut() {
        for seg in merge_contiguous_timeline(ch_spans) {
            if let Some((eff_start, eff_end, _)) = clamp_segment_to_selection(&seg, sel)
                && meets_minimum_length(eff_start, eff_end, minimum_length)
            {
                return true;
            }
        }
    }
    false
}

fn meets_minimum_length(eff_start: i64, eff_end: i64, minimum_length: Option<f64>) -> bool {
    let Some(min_secs) = minimum_length else {
        return true;
    };
    let dur_secs = (eff_end.saturating_sub(eff_start)) as f64 / 1_000_000_000.0;
    dur_secs >= min_secs
}

fn filter_surviving_hot_indices(
    hot_records: &[HotWaveformRecord],
    surviving: &[SurvivingSegment],
) -> Vec<usize> {
    let mut indices = Vec::new();
    for (idx, rec) in hot_records.iter().enumerate() {
        let matches = surviving.iter().any(|seg| {
            rec.network == seg.channel.network
                && rec.station == seg.channel.station
                && rec.location == seg.channel.location
                && rec.channel == seg.channel.channel
                && sample_rates_equal(rec.sample_rate, seg.sample_rate)
                && rec.last_sample_ns >= seg.eff_start_ns
                && if seg.end_clamped_by_sel || seg.eff_end_ns == seg.eff_start_ns {
                    rec.start_ns <= seg.eff_end_ns
                } else {
                    rec.start_ns < seg.eff_end_ns
                }
        });
        if matches {
            indices.push(idx);
        }
    }
    indices
}

fn collect_section_windows(
    all_surviving: &[SurvivingSegment],
) -> (HashSet<i64>, HashMap<ChannelKey, Vec<TimeWindow>>) {
    let mut surviving_section_ids = HashSet::new();
    let mut windows_by_channel: HashMap<ChannelKey, Vec<TimeWindow>> = HashMap::new();
    for seg in all_surviving {
        for &sec_id in &seg.section_ids {
            surviving_section_ids.insert(sec_id);
        }
        windows_by_channel
            .entry(seg.channel.clone())
            .or_default()
            .push((Some(seg.eff_start_ns), Some(seg.eff_end_ns)));
    }
    // Sort per-channel windows chronologically for predictable byte-range scans.
    for windows in windows_by_channel.values_mut() {
        windows.sort_by_key(|(s, e)| (*s, *e));
    }
    (surviving_section_ids, windows_by_channel)
}

fn build_sorted_section_tasks(
    snap: &FdsnwsRuntimeSnapshot,
    sections: Vec<SectionWithFile>,
    surviving_section_ids: &HashSet<i64>,
    windows_by_channel: &HashMap<ChannelKey, Vec<TimeWindow>>,
    output_format: DataselectFormat,
    sort_by_quality: bool,
) -> (Vec<SectionReadTask>, u64) {
    let roots = ResolvedArchiveRoot::from_configs(&snap.config.archives, snap.base_dir.as_deref());
    let root_map: HashMap<i64, PathBuf> = roots
        .into_iter()
        .map(|r| (r.root_id, r.root_path))
        .collect();

    struct RankedTask {
        q_rank: u8,
        sec_start_ns: i64,
        task: SectionReadTask,
    }

    let mut ranked = Vec::new();
    let mut estimated_bytes = 0u64;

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

        let matching_windows: Vec<TimeWindow> = ch_windows
            .iter()
            .copied()
            .filter(|&(ws, we)| section_overlaps_window(sec.start_ns, sec.end_ns, ws, we))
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
        estimated_bytes =
            estimated_bytes.saturating_add(estimate_task_bytes(&sec_row, &task, output_format));
        ranked.push(RankedTask {
            q_rank: quality_rank(&sec.quality),
            sec_start_ns: sec.start_ns,
            task,
        });
    }

    if sort_by_quality {
        ranked.sort_by(|a, b| {
            a.task
                .network
                .cmp(&b.task.network)
                .then_with(|| a.task.station.cmp(&b.task.station))
                .then_with(|| a.task.location.cmp(&b.task.location))
                .then_with(|| a.task.channel.cmp(&b.task.channel))
                .then_with(|| a.q_rank.cmp(&b.q_rank))
                .then_with(|| a.sec_start_ns.cmp(&b.sec_start_ns))
                .then_with(|| a.task.seek_start.cmp(&b.task.seek_start))
        });
    }

    (
        ranked.into_iter().map(|r| r.task).collect(),
        estimated_bytes,
    )
}

fn section_overlaps_window(
    sec_start_ns: i64,
    sec_end_ns: i64,
    ws: Option<i64>,
    we: Option<i64>,
) -> bool {
    let ok_start = if sec_end_ns > sec_start_ns {
        ws.is_none_or(|s| sec_end_ns > s)
    } else {
        ws.is_none_or(|s| sec_end_ns >= s)
    };
    let ok_end = we.is_none_or(|e| sec_start_ns <= e);
    ok_start && ok_end
}

fn build_section_read_task(
    root_path: &Path,
    sec_row: &SectionWithFile,
    windows: Vec<TimeWindow>,
) -> Option<SectionReadTask> {
    let sec = &sec_row.section;
    let sec_start = u64::try_from(sec.byte_offset).ok()?;
    let byte_len = u64::try_from(sec.byte_len).ok().filter(|&len| len > 0)?;
    let sec_end = sec_start.saturating_add(byte_len);

    let min_win_start = windows.iter().filter_map(|(s, _)| *s).min();
    let max_win_end = if windows.iter().all(|(_, e)| e.is_some()) {
        windows.iter().filter_map(|(_, e)| *e).max()
    } else {
        None
    };

    let seek_start = if let (Some(blob), Some(target_ns)) =
        (sec.timeindex_blob.as_deref(), min_win_start)
        && let Some(indexed_off) = lookup_timeindex_offset(blob, target_ns)
        && let Ok(indexed_u64) = u64::try_from(indexed_off)
        && indexed_u64 >= sec_start
        && indexed_u64 < sec_end
    {
        indexed_u64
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

fn estimate_task_bytes(
    sec_row: &SectionWithFile,
    task: &SectionReadTask,
    target_format: DataselectFormat,
) -> u64 {
    let sec = &sec_row.section;
    let range_bytes = task.section_end.saturating_sub(task.seek_start);
    let total_sec_ns = sec.end_ns.saturating_sub(sec.start_ns);
    let mut covered_ns: i64 = 0;
    let raw_est = if total_sec_ns <= 0 {
        range_bytes
    } else {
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
    };

    if target_format == DataselectFormat::Mseed2 && sec.format_version == 3 {
        let min_v2 = REPACK_V2_TARGET_RECLEN as u64;
        let sample_est = if covered_ns > 0 && sec.sample_rate.is_finite() && sec.sample_rate > 0.0 {
            let est_samples = (covered_ns as f64 / 1_000_000_000.0) * sec.sample_rate;
            let approx_sample_bytes = (est_samples * 4.0).ceil() as u64;
            approx_sample_bytes.div_ceil(min_v2).saturating_mul(min_v2)
        } else {
            0
        };
        raw_est.max(min_v2).max(sample_est)
    } else {
        raw_est
    }
}

/// Estimate output byte size of a single [`HotWaveformRecord`] after format conversion.
pub fn estimate_hot_record_bytes(rec: &HotWaveformRecord, target_format: DataselectFormat) -> u64 {
    let raw_len = rec.raw_record.len() as u64;
    if target_format == DataselectFormat::Mseed2 && rec.format_version == 3 {
        let min_v2 = REPACK_V2_TARGET_RECLEN as u64;
        let sample_est = (u64::from(rec.sample_count).saturating_mul(4))
            .div_ceil(min_v2)
            .saturating_mul(min_v2);
        raw_len.max(min_v2).max(sample_est)
    } else {
        raw_len
    }
}

/// Per-record output byte estimate for `hot_records`: `0` for records wholly covered by an
/// accessible cold span (they are deduplicated, so cold+hot overlap is not counted twice).
pub fn estimate_non_overlapping_hot_record_bytes(
    hot_records: &[HotWaveformRecord],
    cold_spans: &[SpanRecord],
    snap: &FdsnwsRuntimeSnapshot,
    identity: Option<&AuthIdentity>,
    target_format: DataselectFormat,
) -> Vec<u64> {
    hot_records
        .iter()
        .map(|rec| {
            let covered = cold_spans.iter().any(|sp| {
                sp.network == rec.network
                    && sp.station == rec.station
                    && sp.location == rec.location
                    && sp.channel == rec.channel
                    && sp.start_ns <= rec.start_ns
                    && rec.end_ns <= sp.end_ns
                    && snap.visibility.allows(&sp.network, &sp.station, &[])
                    && is_station_accessible(snap, identity, &sp.network, &sp.station, &[])
            });
            if covered {
                0
            } else {
                estimate_hot_record_bytes(rec, target_format)
            }
        })
        .collect()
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

    let exact_networks =
        extract_exact_channel_literals(selections.iter().map(|s| s.channel.as_ref()), |cf| {
            cf.net.as_deref()
        });
    let exact_stations =
        extract_exact_channel_literals(selections.iter().map(|s| s.channel.as_ref()), |cf| {
            cf.sta.as_deref()
        });

    SpanQuery {
        start_ns,
        end_ns,
        qualities: Some(qualities.to_vec()),
        exact_networks,
        exact_stations,
    }
}

fn merge_contiguous_timeline(spans: &mut [TimelineSpan]) -> Vec<MergedTimelineSegment> {
    spans.sort_by(|a, b| {
        a.start_ns
            .cmp(&b.start_ns)
            .then_with(|| a.end_ns.cmp(&b.end_ns))
    });

    let mut merged: Vec<MergedTimelineSegment> = Vec::new();
    for span in spans.iter() {
        if let Some(last) = merged.last_mut()
            && sample_rates_equal(last.sample_rate, span.sample_rate)
        {
            let jitter_ns = jitter_ns_for_sample_rate(last.sample_rate);
            if span.start_ns <= last.end_ns.saturating_add(jitter_ns) {
                last.end_ns = last.end_ns.max(span.end_ns);
                if let Some(sec_id) = span.section_id
                    && !last.section_ids.contains(&sec_id)
                {
                    last.section_ids.push(sec_id);
                }
                continue;
            }
        }
        merged.push(MergedTimelineSegment {
            sample_rate: span.sample_rate,
            start_ns: span.start_ns,
            end_ns: span.end_ns,
            section_ids: span.section_id.into_iter().collect(),
        });
    }
    merged
}

fn clamp_segment_to_selection(
    seg: &MergedTimelineSegment,
    sel: &DataselectSelection,
) -> Option<(i64, i64, bool)> {
    let eff_start = sel.start_ns.map_or(seg.start_ns, |s| seg.start_ns.max(s));
    let (eff_end, end_clamped_by_sel) = match sel.eff_end_ns {
        Some(e) if e <= seg.end_ns => (e, true),
        _ => (seg.end_ns, false),
    };
    if eff_start > eff_end {
        return None;
    }
    if seg.end_ns > seg.start_ns && sel.start_ns.is_some_and(|s| s >= seg.end_ns) {
        return None;
    }
    Some((eff_start, eff_end, end_clamped_by_sel))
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
    cursor: usize,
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
            cursor: 0,
            read_buf: vec![0u8; ARCHIVE_READ_CHUNK_BYTES],
            eof: false,
        })
    }

    async fn fill_at_least(&mut self, needed: usize) -> Result<(), std::io::Error> {
        let available = self.buf.len().saturating_sub(self.cursor);
        if available >= needed || self.eof || self.pos >= self.task.section_end {
            return Ok(());
        }
        if self.cursor > 0 {
            self.buf.copy_within(self.cursor.., 0);
            self.buf.truncate(available);
            self.cursor = 0;
        }
        while !self.eof && self.pos < self.task.section_end && self.buf.len() < needed {
            let remaining = usize::try_from(self.task.section_end - self.pos).unwrap_or(usize::MAX);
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
        Ok(())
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
        let parse_opts = ParseOptions {
            validate_crc: false,
            validate_extra_json: false,
        };

        while out.len() < target_bytes {
            if self.buf.len().saturating_sub(self.cursor) < MS2_FSDH_LEN {
                self.fill_at_least(MS2_FSDH_LEN.max(ARCHIVE_READ_CHUNK_BYTES))
                    .await?;
            }

            let unread = &self.buf[self.cursor..];
            if unread.len() < MS3_FSDH_LEN {
                return Ok(false);
            }

            let Ok((_ver, reclen)) = detect_record_len(unread) else {
                return Ok(false);
            };

            if self.buf.len().saturating_sub(self.cursor) < reclen {
                self.fill_at_least(reclen).await?;
            }

            if self.buf.len().saturating_sub(self.cursor) < reclen {
                return Ok(false);
            }

            let rec_slice = &self.buf[self.cursor..self.cursor + reclen];
            let hdr = match parse_header_with_options(rec_slice, parse_opts) {
                Ok(h) => h,
                Err(err) => {
                    tracing::warn!(
                        path = %self.task.abs_path.display(),
                        error = %err,
                        "skipping corrupt miniSEED record in archive section"
                    );
                    self.cursor = self.cursor.saturating_add(reclen);
                    continue;
                }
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
                && dedup.insert_if_unique(hdr.source_id.as_urn(), rec_start_ns, hdr.sample_count)
                && let Err(err) = append_formatted_record(rec_slice, &hdr, target_format, out)
            {
                tracing::warn!(
                    path = %self.task.abs_path.display(),
                    error = %err,
                    "failed to format miniSEED archive record; skipping"
                );
            }

            self.cursor = self.cursor.saturating_add(reclen);
        }

        Ok(true)
    }
}
