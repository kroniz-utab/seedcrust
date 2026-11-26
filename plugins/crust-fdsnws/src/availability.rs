use std::cmp::Ordering;
use std::collections::BTreeMap;

use axum::http::StatusCode;
use axum::http::header::{CONTENT_DISPOSITION, CONTENT_TYPE, HeaderValue};
use axum::response::{IntoResponse, Response};
use crust_auth::AuthIdentity;
use crust_mseed::{NsTime, Subseconds, TimeFormat};
use serde_json::{Map, Value, json};

use crate::auth::is_station_accessible;
use crate::error::{ErrorContext, current_utc_nstime, fdsn_error_response, fdsn_nodata_response};
use crate::index::{
    AvailabilityIndexDriver, SpanQuery, SpanRecord, jitter_ns_for_sample_rate, sample_rates_equal,
};
use crate::request::{ChannelFilter, RequestOptions, ServiceKind};
use crate::runtime::FdsnwsRuntimeSnapshot;

/// Validate availability selection semantics (`starttime <= endtime`) independently of index state.
pub fn validate_availability_options(ro: &RequestOptions) -> Result<(), String> {
    build_selections(ro).map(|_| ())
}

/// Execute a validated `fdsnws-availability` `/query`, `/queryauth`, `/extent`, or `/extentauth`
/// request against `driver` and serialize into `text`, `geocsv`, `json`, or `request`.
pub async fn execute_availability_request(
    snap: &FdsnwsRuntimeSnapshot,
    driver: &dyn AvailabilityIndexDriver,
    identity: Option<&AuthIdentity>,
    ro: &RequestOptions,
    ctx: &ErrorContext,
) -> Response {
    let selections = match build_selections(ro) {
        Ok(s) => s,
        Err(msg) => return fdsn_error_response(StatusCode::BAD_REQUEST, &msg, ctx),
    };

    let sql_query = build_span_query(ro, &selections);
    let raw_spans = match driver.query_spans(&sql_query).await {
        Ok(rows) => rows,
        Err(err) => {
            return fdsn_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("availability index query failed: {err}"),
                ctx,
            );
        }
    };

    let include_restricted = ro
        .include_restricted
        .unwrap_or(snap.config.services.availability_includerestricted_default);

    // Filter spans by CrustComP ScopeFilter, [auth] restricted rules, and includerestricted.
    let mut visible_spans: Vec<(SpanRecord, bool)> = Vec::with_capacity(raw_spans.len());
    for span in raw_spans {
        let restricted = is_channel_restricted(snap, &span.network, &span.station);
        if restricted && !include_restricted {
            continue;
        }
        if !is_station_accessible(snap, identity, &span.network, &span.station, &[]) {
            continue;
        }
        visible_spans.push((span, restricted));
    }

    let merge_quality = ro.merge.iter().any(|m| m == "quality");
    let merge_samplerate = ro.merge.iter().any(|m| m == "samplerate");
    let merge_overlap = ro.merge.iter().any(|m| m == "overlap");
    let is_extent = ro.service == ServiceKind::AvailabilityExtent;

    let mut rows = if is_extent {
        let extent_rows =
            compute_extent_rows(&visible_spans, &selections, merge_quality, merge_samplerate);
        if ro.format == "request" {
            truncate_extent_rows_for_request(extent_rows, &selections)
        } else {
            extent_rows
        }
    } else {
        compute_query_rows(
            &visible_spans,
            &selections,
            merge_quality,
            merge_samplerate,
            merge_overlap,
            ro.merge_gaps,
        )
    };

    if rows.is_empty() {
        return fdsn_nodata_response(ro.nodata, "no matching availability information found", ctx);
    }

    let order_by = ro
        .order_by
        .as_deref()
        .unwrap_or("nslc_time_quality_samplerate");
    sort_rows(&mut rows, order_by);

    if let Some(limit) = ro.limit {
        let cap = usize::try_from(limit).unwrap_or(usize::MAX);
        rows.truncate(cap);
    }

    let show_latest_update = is_extent || ro.show.as_deref() == Some("latestupdate");
    let created = current_utc_nstime();
    let opts = FormatOptions {
        is_extent,
        merge_quality,
        merge_samplerate,
        show_latest_update,
        created,
    };

    render_availability_response(&rows, &ro.format, &opts, ctx)
}

#[derive(Debug, Clone)]
struct Selection {
    channel: Option<ChannelFilter>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
}

fn build_selections(ro: &RequestOptions) -> Result<Vec<Selection>, String> {
    if !ro.streams.is_empty() {
        let mut out = Vec::with_capacity(ro.streams.len());
        for s in &ro.streams {
            let start_ns = s.start.as_nanos();
            let end_ns = s.end.map(|e| e.as_nanos());
            if let Some(end) = end_ns
                && start_ns > end
            {
                return Err("starttime must be <= endtime".to_string());
            }
            out.push(Selection {
                channel: Some(s.channel.clone()),
                start_ns: Some(start_ns),
                end_ns,
            });
        }
        return Ok(out);
    }

    let start_ns = ro.time.as_ref().and_then(|t| t.start).map(|t| t.as_nanos());
    let end_ns = ro.time.as_ref().and_then(|t| t.end).map(|t| t.as_nanos());
    if let (Some(s), Some(e)) = (start_ns, end_ns)
        && s > e
    {
        return Err("starttime must be <= endtime".to_string());
    }
    Ok(vec![Selection {
        channel: ro.channel.clone(),
        start_ns,
        end_ns,
    }])
}

fn build_span_query(ro: &RequestOptions, selections: &[Selection]) -> SpanQuery {
    // Only push global time bounds into SQL on `/query*`. On `/extent*`, full per-channel
    // extents are computed across all spans and then filtered by overlap so `timespancount`
    // and untruncated `[earliest, latest]` stay exact.
    let (start_ns, end_ns) = if ro.service == ServiceKind::AvailabilityQuery {
        let min_start = if selections.iter().all(|s| s.start_ns.is_some()) {
            selections.iter().filter_map(|s| s.start_ns).min()
        } else {
            None
        };
        let max_end = if selections.iter().all(|s| s.end_ns.is_some()) {
            selections.iter().filter_map(|s| s.end_ns).max()
        } else {
            None
        };
        (min_start, max_end)
    } else {
        (None, None)
    };

    let exact_networks = extract_exact_literals(selections, |cf| cf.net.as_deref());
    let exact_stations = extract_exact_literals(selections, |cf| cf.sta.as_deref());

    SpanQuery {
        start_ns,
        end_ns,
        qualities: ro.quality.clone(),
        exact_networks,
        exact_stations,
    }
}

fn extract_exact_literals(
    selections: &[Selection],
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

fn is_channel_restricted(snap: &FdsnwsRuntimeSnapshot, network: &str, station: &str) -> bool {
    let dot_id = format!("{network}.{station}");
    let under_id = format!("{network}_{station}");
    snap.authenticator.is_station_restricted(&dot_id)
        || snap.authenticator.is_station_restricted(&under_id)
}

/// Normalized output row used by both `/query*` (one span per row) and `/extent*` (one extent per row).
#[derive(Debug, Clone)]
pub struct AvailabilityRow {
    pub network: String,
    pub station: String,
    pub location: String,
    pub channel: String,
    pub quality: String,
    pub sample_rate: f64,
    pub earliest_ns: i64,
    pub latest_ns: i64,
    pub updated_ns: i64,
    pub timespan_count: u64,
    pub restricted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MergeGroupKey {
    network: String,
    station: String,
    location: String,
    channel: String,
    quality: Option<String>,
    sample_rate_bits: Option<u64>,
}

fn canonical_sr_bits(sr: f64) -> u64 {
    // Round to 6 decimal places to avoid floating-point drift splitting identical nominal rates.
    let quantized = (sr * 1_000_000.0).round() / 1_000_000.0;
    if quantized == 0.0 {
        0.0f64.to_bits()
    } else {
        quantized.to_bits()
    }
}

fn channel_matches_selection(sel: &Selection, span: &SpanRecord) -> bool {
    match &sel.channel {
        Some(cf) => cf.match_nslc(&span.network, &span.station, &span.location, &span.channel),
        None => true,
    }
}

fn interval_overlaps(
    start_ns: i64,
    end_ns: i64,
    sel_start: Option<i64>,
    sel_end: Option<i64>,
) -> bool {
    let ok_start = sel_start.is_none_or(|s| end_ns >= s);
    let ok_end = sel_end.is_none_or(|e| start_ns <= e);
    ok_start && ok_end
}

fn compute_query_rows(
    visible_spans: &[(SpanRecord, bool)],
    selections: &[Selection],
    merge_quality: bool,
    merge_samplerate: bool,
    merge_overlap: bool,
    merge_gaps_secs: Option<f64>,
) -> Vec<AvailabilityRow> {
    let mut rows = Vec::new();
    let merge_gaps_ns = merge_gaps_secs.map(|secs| {
        let ns = (secs * 1_000_000_000.0).round();
        if ns >= i64::MAX as f64 {
            i64::MAX
        } else {
            ns.max(0.0) as i64
        }
    });

    for sel in selections {
        let mut groups: BTreeMap<MergeGroupKey, Vec<(&SpanRecord, bool)>> = BTreeMap::new();
        for (span, restricted) in visible_spans {
            if !channel_matches_selection(sel, span) {
                continue;
            }
            if !interval_overlaps(span.start_ns, span.end_ns, sel.start_ns, sel.end_ns) {
                continue;
            }
            let key = MergeGroupKey {
                network: span.network.clone(),
                station: span.station.clone(),
                location: span.location.clone(),
                channel: span.channel.clone(),
                quality: (!merge_quality).then(|| span.quality.clone()),
                sample_rate_bits: (!merge_samplerate).then(|| canonical_sr_bits(span.sample_rate)),
            };
            groups.entry(key).or_default().push((span, *restricted));
        }

        for (_key, mut items) in groups {
            items.sort_by(|(a, _), (b, _)| {
                a.start_ns
                    .cmp(&b.start_ns)
                    .then_with(|| a.end_ns.cmp(&b.end_ns))
                    .then_with(|| a.quality.cmp(&b.quality))
                    .then_with(|| a.sample_rate.total_cmp(&b.sample_rate))
            });

            let mut merged: Vec<AvailabilityRow> = Vec::new();
            for (span, restricted) in items {
                let mut merged_into_existing = false;
                for cur in merged.iter_mut().rev() {
                    let jitter_ns = jitter_ns_for_sample_rate(cur.sample_rate);
                    let diff_ns = span.start_ns.saturating_sub(cur.latest_ns);
                    let quality_ok = merge_quality || span.quality == cur.quality;
                    let rate_ok =
                        merge_samplerate || sample_rates_equal(span.sample_rate, cur.sample_rate);
                    let gap_threshold = merge_gaps_ns.map_or(jitter_ns, |mg| mg.max(jitter_ns));
                    let gap_ok = diff_ns <= gap_threshold;
                    let overlap_ok = diff_ns.saturating_neg() <= jitter_ns || merge_overlap;

                    if quality_ok && rate_ok && gap_ok && overlap_ok {
                        if span.end_ns > cur.latest_ns {
                            cur.latest_ns = span.end_ns;
                            cur.sample_rate = span.sample_rate;
                        }
                        cur.updated_ns = cur.updated_ns.max(span.updated_ns);
                        cur.restricted |= restricted;
                        merged_into_existing = true;
                        break;
                    }
                }
                if merged_into_existing {
                    continue;
                }

                merged.push(AvailabilityRow {
                    network: span.network.clone(),
                    station: span.station.clone(),
                    location: span.location.clone(),
                    channel: span.channel.clone(),
                    quality: span.quality.clone(),
                    sample_rate: span.sample_rate,
                    earliest_ns: span.start_ns,
                    latest_ns: span.end_ns,
                    updated_ns: span.updated_ns,
                    timespan_count: 1,
                    restricted,
                });
            }

            // Truncate each returned interval to requested [starttime, endtime] on /query*.
            for row in merged {
                if let Some(clamped) = clamp_row_to_selection(&row, sel) {
                    rows.push(clamped);
                }
            }
        }
    }

    // Compute per-datasource timespan_count in case orderby=timespancount* is requested on /query*.
    let mut counts: BTreeMap<MergeGroupKey, u64> = BTreeMap::new();
    for row in &rows {
        let key = MergeGroupKey {
            network: row.network.clone(),
            station: row.station.clone(),
            location: row.location.clone(),
            channel: row.channel.clone(),
            quality: (!merge_quality).then(|| row.quality.clone()),
            sample_rate_bits: (!merge_samplerate).then(|| canonical_sr_bits(row.sample_rate)),
        };
        *counts.entry(key).or_insert(0) += 1;
    }
    for row in &mut rows {
        let key = MergeGroupKey {
            network: row.network.clone(),
            station: row.station.clone(),
            location: row.location.clone(),
            channel: row.channel.clone(),
            quality: (!merge_quality).then(|| row.quality.clone()),
            sample_rate_bits: (!merge_samplerate).then(|| canonical_sr_bits(row.sample_rate)),
        };
        row.timespan_count = counts.get(&key).copied().unwrap_or(1);
    }

    rows
}

fn compute_extent_rows(
    visible_spans: &[(SpanRecord, bool)],
    selections: &[Selection],
    merge_quality: bool,
    merge_samplerate: bool,
) -> Vec<AvailabilityRow> {
    // Step 1: Build exact base attribute extents per (N, S, L, C, Q, SampleRate), merging
    // contiguous spans across daily files within jitter so timespancount reflects true
    // contiguous data segments.
    let mut base_groups: BTreeMap<MergeGroupKey, Vec<(&SpanRecord, bool)>> = BTreeMap::new();
    for (span, restricted) in visible_spans {
        let key = MergeGroupKey {
            network: span.network.clone(),
            station: span.station.clone(),
            location: span.location.clone(),
            channel: span.channel.clone(),
            quality: Some(span.quality.clone()),
            sample_rate_bits: Some(canonical_sr_bits(span.sample_rate)),
        };
        base_groups
            .entry(key)
            .or_default()
            .push((span, *restricted));
    }

    let mut attr_extents: Vec<AvailabilityRow> = Vec::with_capacity(base_groups.len());
    for (_key, mut items) in base_groups {
        items.sort_by(|(a, _), (b, _)| {
            a.start_ns
                .cmp(&b.start_ns)
                .then_with(|| a.end_ns.cmp(&b.end_ns))
        });

        let mut earliest_ns = i64::MAX;
        let mut latest_ns = i64::MIN;
        let mut updated_ns = i64::MIN;
        let mut restricted_any = false;
        let mut active_end_ns: Vec<i64> = Vec::new();

        let first = items[0].0;
        let jitter_ns = jitter_ns_for_sample_rate(first.sample_rate);

        for (span, restricted) in &items {
            earliest_ns = earliest_ns.min(span.start_ns);
            latest_ns = latest_ns.max(span.end_ns);
            updated_ns = updated_ns.max(span.updated_ns);
            restricted_any |= *restricted;

            let mut merged_seg = false;
            for seg_end in active_end_ns.iter_mut().rev() {
                let diff = span.start_ns.saturating_sub(*seg_end);
                if diff <= jitter_ns && diff.saturating_neg() <= jitter_ns {
                    *seg_end = (*seg_end).max(span.end_ns);
                    merged_seg = true;
                    break;
                }
            }
            if !merged_seg {
                active_end_ns.push(span.end_ns);
            }
        }
        let span_count = active_end_ns.len() as u64;

        attr_extents.push(AvailabilityRow {
            network: first.network.clone(),
            station: first.station.clone(),
            location: first.location.clone(),
            channel: first.channel.clone(),
            quality: first.quality.clone(),
            sample_rate: first.sample_rate,
            earliest_ns,
            latest_ns,
            updated_ns,
            timespan_count: span_count,
            restricted: restricted_any,
        });
    }

    // Step 2: Filter attribute extents against selections (matching SeisComP extentIter +
    // attributeExtentIter: untruncated extents whose full [earliest, latest] overlaps any selection).
    let mut matched: Vec<AvailabilityRow> = Vec::new();
    for ext in attr_extents {
        let matches_any = selections.iter().any(|sel| {
            let ch_ok = match &sel.channel {
                Some(cf) => cf.match_nslc(&ext.network, &ext.station, &ext.location, &ext.channel),
                None => true,
            };
            ch_ok && interval_overlaps(ext.earliest_ns, ext.latest_ns, sel.start_ns, sel.end_ns)
        });
        if matches_any {
            matched.push(ext);
        }
    }

    if !merge_quality && !merge_samplerate {
        return matched;
    }

    // Step 3: Merge attribute extents across quality and/or sample rate summing timespancount.
    let mut merged: BTreeMap<MergeGroupKey, AvailabilityRow> = BTreeMap::new();
    for ext in matched {
        let key = MergeGroupKey {
            network: ext.network.clone(),
            station: ext.station.clone(),
            location: ext.location.clone(),
            channel: ext.channel.clone(),
            quality: (!merge_quality).then(|| ext.quality.clone()),
            sample_rate_bits: (!merge_samplerate).then(|| canonical_sr_bits(ext.sample_rate)),
        };
        merged
            .entry(key)
            .and_modify(|acc| {
                acc.earliest_ns = acc.earliest_ns.min(ext.earliest_ns);
                acc.latest_ns = acc.latest_ns.max(ext.latest_ns);
                acc.updated_ns = acc.updated_ns.max(ext.updated_ns);
                acc.timespan_count = acc.timespan_count.saturating_add(ext.timespan_count);
                acc.restricted |= ext.restricted;
            })
            .or_insert(ext);
    }

    merged.into_values().collect()
}

fn cmp_nslc_tiebreak(a: &AvailabilityRow, b: &AvailabilityRow) -> Ordering {
    a.network
        .cmp(&b.network)
        .then_with(|| a.station.cmp(&b.station))
        .then_with(|| a.location.cmp(&b.location))
        .then_with(|| a.channel.cmp(&b.channel))
        .then_with(|| a.earliest_ns.cmp(&b.earliest_ns))
        .then_with(|| a.latest_ns.cmp(&b.latest_ns))
        .then_with(|| a.quality.cmp(&b.quality))
        .then_with(|| a.sample_rate.total_cmp(&b.sample_rate))
}

fn sort_rows(rows: &mut [AvailabilityRow], order_by: &str) {
    match order_by {
        "timespancount" => {
            rows.sort_by(|a, b| {
                a.timespan_count
                    .cmp(&b.timespan_count)
                    .then_with(|| cmp_nslc_tiebreak(a, b))
            });
        }
        "timespancount_desc" => {
            rows.sort_by(|a, b| {
                b.timespan_count
                    .cmp(&a.timespan_count)
                    .then_with(|| cmp_nslc_tiebreak(a, b))
            });
        }
        "latestupdate" => {
            rows.sort_by(|a, b| {
                a.updated_ns
                    .div_euclid(1_000_000_000)
                    .cmp(&b.updated_ns.div_euclid(1_000_000_000))
                    .then_with(|| cmp_nslc_tiebreak(a, b))
            });
        }
        "latestupdate_desc" => {
            rows.sort_by(|a, b| {
                b.updated_ns
                    .div_euclid(1_000_000_000)
                    .cmp(&a.updated_ns.div_euclid(1_000_000_000))
                    .then_with(|| cmp_nslc_tiebreak(a, b))
            });
        }
        _ => {
            rows.sort_by(cmp_nslc_tiebreak);
        }
    }
}

fn clamp_row_to_selection(row: &AvailabilityRow, sel: &Selection) -> Option<AvailabilityRow> {
    let mut out = row.clone();
    let original_nonzero = out.latest_ns > out.earliest_ns;
    if let Some(req_start) = sel.start_ns
        && req_start > out.earliest_ns
    {
        out.earliest_ns = req_start;
    }
    if let Some(req_end) = sel.end_ns
        && req_end < out.latest_ns
    {
        out.latest_ns = req_end;
    }
    let query_nonzero = sel.start_ns != sel.end_ns;
    if out.earliest_ns > out.latest_ns
        || (query_nonzero && original_nonzero && out.earliest_ns == out.latest_ns)
    {
        return None;
    }
    Some(out)
}

fn truncate_extent_rows_for_request(
    rows: Vec<AvailabilityRow>,
    selections: &[Selection],
) -> Vec<AvailabilityRow> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if selections.len() == 1 {
            if let Some(clamped) = clamp_row_to_selection(&row, &selections[0]) {
                out.push(clamped);
            }
            continue;
        }
        for sel in selections {
            let ch_ok = match &sel.channel {
                Some(cf) => cf.match_nslc(&row.network, &row.station, &row.location, &row.channel),
                None => true,
            };
            if !ch_ok
                || !interval_overlaps(row.earliest_ns, row.latest_ns, sel.start_ns, sel.end_ns)
            {
                continue;
            }
            if let Some(clamped) = clamp_row_to_selection(&row, sel) {
                out.push(clamped);
            }
        }
    }
    out
}

struct FormatOptions {
    is_extent: bool,
    merge_quality: bool,
    merge_samplerate: bool,
    show_latest_update: bool,
    created: NsTime,
}

fn format_iso_micro_z(ns: i64) -> String {
    NsTime(ns)
        .format(TimeFormat::IsoMonthDayZ, Subseconds::Micro)
        .unwrap_or_else(|_| "1970-01-01T00:00:00.000000Z".to_string())
}

fn format_iso_sec_z(ns: i64) -> String {
    NsTime(ns)
        .format(TimeFormat::IsoMonthDayZ, Subseconds::None)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

fn render_availability_response(
    rows: &[AvailabilityRow],
    format: &str,
    opts: &FormatOptions,
    ctx: &ErrorContext,
) -> Response {
    let (content_type, extension, body) = match format {
        "text" => ("text/plain; charset=utf-8", "txt", format_text(rows, opts)),
        "geocsv" => ("text/csv; charset=utf-8", "csv", format_geocsv(rows, opts)),
        "json" => (
            "application/json; charset=utf-8",
            "json",
            format_json(rows, opts),
        ),
        "request" => ("text/plain; charset=utf-8", "txt", format_request(rows)),
        other => {
            return fdsn_error_response(
                StatusCode::BAD_REQUEST,
                &format!("unsupported availability format: {other}"),
                ctx,
            );
        }
    };

    let created_str = format_iso_sec_z(opts.created.as_nanos());
    let disposition = format!("inline; filename=fdsnws-availability_{created_str}.{extension}");

    let mut resp = (StatusCode::OK, body).into_response();
    if let Ok(ct) = HeaderValue::from_str(content_type) {
        resp.headers_mut().insert(CONTENT_TYPE, ct);
    }
    if let Ok(cd) = HeaderValue::from_str(&disposition) {
        resp.headers_mut().insert(CONTENT_DISPOSITION, cd);
    }
    resp
}

fn format_sample_rate(sr: f64) -> String {
    if !sr.is_finite() {
        return "0.0".to_string();
    }
    if (sr * 10.0 - (sr * 10.0).round()).abs() < 1e-6 {
        return format!("{sr:.1}");
    }
    let s = format!("{sr:.6}");
    let trimmed = s.trim_end_matches('0');
    if trimmed.ends_with('.') {
        format!("{trimmed}0")
    } else {
        trimmed.to_string()
    }
}

fn format_text(rows: &[AvailabilityRow], opts: &FormatOptions) -> String {
    use std::fmt::Write;

    let mut out = String::with_capacity(rows.len().saturating_mul(96) + 128);
    let _ = write!(out, "{:<2}  {:<5}  {:<2}  {:<3}", "#N", "S", "L", "C");
    if !opts.merge_quality {
        let _ = write!(out, "  {:<1}", "Q");
    }
    if !opts.merge_samplerate {
        let _ = write!(out, "  {:>11}", "SampleRate");
    }
    let _ = write!(out, "  {:<27}  {:<27}", "Earliest", "Latest");
    if opts.show_latest_update {
        let _ = write!(out, "  {:<20}", "Updated");
    }
    if opts.is_extent {
        let _ = write!(out, "  {:>10}  {:<11}", "TimeSpans", "Restriction");
    }
    out.push('\n');

    for row in rows {
        let loc = if row.location.is_empty() {
            "--"
        } else {
            row.location.as_str()
        };
        let _ = write!(
            out,
            "{:<2}  {:<5}  {:<2}  {:<3}",
            row.network, row.station, loc, row.channel
        );
        if !opts.merge_quality {
            let _ = write!(out, "  {:<1}", row.quality);
        }
        if !opts.merge_samplerate {
            let _ = write!(out, "  {:>11}", format_sample_rate(row.sample_rate));
        }
        let _ = write!(
            out,
            "  {:<27}  {:<27}",
            format_iso_micro_z(row.earliest_ns),
            format_iso_micro_z(row.latest_ns)
        );
        if opts.show_latest_update {
            let _ = write!(out, "  {:<20}", format_iso_sec_z(row.updated_ns));
        }
        if opts.is_extent {
            let restr = if row.restricted { "RESTRICTED" } else { "OPEN" };
            let _ = write!(out, "  {:>10}  {:<11}", row.timespan_count, restr);
        }
        out.push('\n');
    }

    out
}

fn format_geocsv(rows: &[AvailabilityRow], opts: &FormatOptions) -> String {
    use std::fmt::Write;

    let mut units = vec!["unitless", "unitless", "unitless", "unitless"];
    let mut types = vec!["string", "string", "string", "string"];
    let mut names = vec!["Network", "Station", "Location", "Channel"];

    if !opts.merge_quality {
        units.push("unitless");
        types.push("string");
        names.push("Quality");
    }
    if !opts.merge_samplerate {
        units.push("hertz");
        types.push("float");
        names.push("SampleRate");
    }

    units.push("ISO_8601");
    units.push("ISO_8601");
    types.push("datetime");
    types.push("datetime");
    names.push("Earliest");
    names.push("Latest");

    if opts.show_latest_update {
        units.push("ISO_8601");
        types.push("datetime");
        names.push("Updated");
    }
    if opts.is_extent {
        units.push("unitless");
        units.push("unitless");
        types.push("integer");
        types.push("string");
        names.push("TimeSpans");
        names.push("Restriction");
    }

    let mut out = String::with_capacity(rows.len().saturating_mul(96) + 256);
    out.push_str("#dataset: GeoCSV 2.0\n");
    out.push_str("#delimiter: |\n");
    let _ = writeln!(out, "#field_unit: {}", units.join("|"));
    let _ = writeln!(out, "#field_type: {}", types.join("|"));
    let _ = writeln!(out, "{}", names.join("|"));

    for row in rows {
        let _ = write!(
            out,
            "{}|{}|{}|{}",
            row.network, row.station, row.location, row.channel
        );
        if !opts.merge_quality {
            let _ = write!(out, "|{}", row.quality);
        }
        if !opts.merge_samplerate {
            let _ = write!(out, "|{}", format_sample_rate(row.sample_rate));
        }
        let _ = write!(
            out,
            "|{}|{}",
            format_iso_micro_z(row.earliest_ns),
            format_iso_micro_z(row.latest_ns)
        );
        if opts.show_latest_update {
            let _ = write!(out, "|{}", format_iso_sec_z(row.updated_ns));
        }
        if opts.is_extent {
            let restr = if row.restricted { "RESTRICTED" } else { "OPEN" };
            let _ = write!(out, "|{}|{restr}", row.timespan_count);
        }
        out.push('\n');
    }

    out
}

fn format_request(rows: &[AvailabilityRow]) -> String {
    use std::fmt::Write;

    let mut out = String::with_capacity(rows.len().saturating_mul(72));
    for row in rows {
        let loc = if row.location.is_empty() {
            "--"
        } else {
            row.location.as_str()
        };
        let _ = writeln!(
            out,
            "{} {} {} {} {} {}",
            row.network,
            row.station,
            loc,
            row.channel,
            format_iso_micro_z(row.earliest_ns),
            format_iso_micro_z(row.latest_ns),
        );
    }
    out
}

fn format_json(rows: &[AvailabilityRow], opts: &FormatOptions) -> String {
    let created = format_iso_sec_z(opts.created.as_nanos());
    let datasources = if opts.is_extent {
        rows.iter()
            .map(|row| {
                let mut obj = Map::new();
                obj.insert("network".to_string(), Value::String(row.network.clone()));
                obj.insert("station".to_string(), Value::String(row.station.clone()));
                obj.insert("location".to_string(), Value::String(row.location.clone()));
                obj.insert("channel".to_string(), Value::String(row.channel.clone()));
                if !opts.merge_quality {
                    obj.insert("quality".to_string(), Value::String(row.quality.clone()));
                }
                if !opts.merge_samplerate {
                    obj.insert("samplerate".to_string(), json!(row.sample_rate));
                }
                obj.insert(
                    "earliest".to_string(),
                    Value::String(format_iso_micro_z(row.earliest_ns)),
                );
                obj.insert(
                    "latest".to_string(),
                    Value::String(format_iso_micro_z(row.latest_ns)),
                );
                obj.insert("timespanCount".to_string(), json!(row.timespan_count));
                obj.insert(
                    "updated".to_string(),
                    Value::String(format_iso_sec_z(row.updated_ns)),
                );
                obj.insert(
                    "restriction".to_string(),
                    Value::String(if row.restricted { "RESTRICTED" } else { "OPEN" }.to_string()),
                );
                Value::Object(obj)
            })
            .collect::<Vec<_>>()
    } else {
        // Group consecutive or matching datasource keys preserving row order.
        let mut group_order: Vec<MergeGroupKey> = Vec::new();
        let mut group_map: BTreeMap<MergeGroupKey, (&AvailabilityRow, i64, Vec<Value>)> =
            BTreeMap::new();

        for row in rows {
            let key = MergeGroupKey {
                network: row.network.clone(),
                station: row.station.clone(),
                location: row.location.clone(),
                channel: row.channel.clone(),
                quality: (!opts.merge_quality).then(|| row.quality.clone()),
                sample_rate_bits: (!opts.merge_samplerate)
                    .then(|| canonical_sr_bits(row.sample_rate)),
            };
            let span_pair = json!([
                format_iso_micro_z(row.earliest_ns),
                format_iso_micro_z(row.latest_ns)
            ]);
            if let Some((_, max_upd, spans)) = group_map.get_mut(&key) {
                *max_upd = (*max_upd).max(row.updated_ns);
                spans.push(span_pair);
            } else {
                group_order.push(key.clone());
                group_map.insert(key, (row, row.updated_ns, vec![span_pair]));
            }
        }

        let mut out = Vec::with_capacity(group_order.len());
        for key in group_order {
            if let Some((row, max_upd, spans)) = group_map.remove(&key) {
                let mut obj = Map::new();
                obj.insert("network".to_string(), Value::String(row.network.clone()));
                obj.insert("station".to_string(), Value::String(row.station.clone()));
                obj.insert("location".to_string(), Value::String(row.location.clone()));
                obj.insert("channel".to_string(), Value::String(row.channel.clone()));
                if !opts.merge_quality {
                    obj.insert("quality".to_string(), Value::String(row.quality.clone()));
                }
                if !opts.merge_samplerate {
                    obj.insert("samplerate".to_string(), json!(row.sample_rate));
                }
                if opts.show_latest_update {
                    obj.insert(
                        "updated".to_string(),
                        Value::String(format_iso_sec_z(max_upd)),
                    );
                }
                obj.insert("timespans".to_string(), Value::Array(spans));
                out.push(Value::Object(obj));
            }
        }
        out
    };

    let doc = json!({
        "created": created,
        "version": 1.0_f64,
        "datasources": datasources,
    });
    serde_json::to_string(&doc)
        .unwrap_or_else(|_| "{\"version\":1.0,\"datasources\":[]}".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_row(sta: &str, updated_ns: i64) -> AvailabilityRow {
        AvailabilityRow {
            network: "IU".to_string(),
            station: sta.to_string(),
            location: "00".to_string(),
            channel: "BHZ".to_string(),
            quality: "D".to_string(),
            sample_rate: 20.0,
            earliest_ns: 1_700_000_000_000_000_000,
            latest_ns: 1_700_000_100_000_000_000,
            updated_ns,
            timespan_count: 1,
            restricted: false,
        }
    }

    #[test]
    fn sort_rows_latestupdate_uses_epoch_seconds_for_nslc_tiebreak() {
        // Both rows fall within epoch second 1_700_000_000, differing only in sub-second nanoseconds.
        let mut rows = vec![
            sample_row("ZZZ", 1_700_000_000_100_000_000),
            sample_row("AAA", 1_700_000_000_900_000_000),
        ];

        sort_rows(&mut rows, "latestupdate");
        assert_eq!(rows[0].station, "AAA");
        assert_eq!(rows[1].station, "ZZZ");

        sort_rows(&mut rows, "latestupdate_desc");
        assert_eq!(rows[0].station, "AAA");
        assert_eq!(rows[1].station, "ZZZ");
    }
}
