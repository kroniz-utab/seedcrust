use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use axum::http::StatusCode;
use axum::http::header::{CONTENT_DISPOSITION, CONTENT_TYPE, HeaderValue};
use axum::response::{IntoResponse, Response};
use crust_auth::AuthIdentity;
use crust_mseed::{NsTime, Subseconds, TimeFormat};
use serde_json::{Map, Value, json};

use crate::auth::is_station_accessible;
use crate::error::{ErrorContext, current_utc_nstime, fdsn_error_response, fdsn_nodata_response};
use crate::index::{
    AvailabilityIndexDriver, SpanQuery, SpanRecord, jitter_ns_for_sample_rate, query_spans_cached,
    sample_rates_equal,
};
use crate::request::{ChannelFilter, RequestOptions, ServiceKind, extract_exact_channel_literals};
use crate::runtime::FdsnwsRuntimeSnapshot;

/// Validate availability selection semantics (`starttime <= endtime`) independently of index state.
pub fn validate_availability_options(ro: &RequestOptions) -> Result<(), String> {
    for selection in selections(ro) {
        if let (Some(start), Some(end)) = (selection.start, selection.end)
            && start > end
        {
            return Err("starttime must not be after endtime".to_string());
        }
    }
    Ok(())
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
    if let Err(msg) = validate_availability_options(ro) {
        return fdsn_error_response(StatusCode::BAD_REQUEST, &msg, ctx);
    }
    let selections = selections(ro);
    let extent = ro.service == ServiceKind::AvailabilityExtent;

    let channels = || selections.iter().map(|s| s.channel);
    // Extents and counts are over all data, so only `query` narrows by time.
    let sql_query = SpanQuery {
        start_ns: (!extent)
            .then(|| {
                selections
                    .iter()
                    .map(|s| s.start)
                    .collect::<Option<Vec<_>>>()
            })
            .flatten()
            .and_then(|v| v.into_iter().min()),
        end_ns: (!extent)
            .then(|| selections.iter().map(|s| s.end).collect::<Option<Vec<_>>>())
            .flatten()
            .and_then(|v| v.into_iter().max()),
        qualities: ro.quality.clone(),
        exact_networks: extract_exact_channel_literals(channels(), |c| c.net.as_deref()),
        exact_stations: extract_exact_channel_literals(channels(), |c| c.sta.as_deref()),
    };
    let raw_spans = match query_spans_cached(snap, driver, &sql_query).await {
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

    let mut rows = build_rows(ro, &selections, visible_spans);
    sort_and_limit(ro, &mut rows);
    if rows.is_empty() {
        return fdsn_nodata_response(ro.nodata, "no matching availability information found", ctx);
    }
    render(ro, &rows)
}

fn is_channel_restricted(snap: &FdsnwsRuntimeSnapshot, network: &str, station: &str) -> bool {
    [
        format!("{network}.{station}"),
        format!("{network}_{station}"),
    ]
    .iter()
    .any(|id| snap.authenticator.is_station_restricted(id))
}

/// One GET parameter set or one POST line.
struct Selection<'a> {
    channel: Option<&'a ChannelFilter>,
    start: Option<i64>,
    end: Option<i64>,
}

impl Selection<'_> {
    fn matches(&self, key: &Key) -> bool {
        self.channel
            .is_none_or(|c| c.match_nslc(&key.net, &key.sta, &key.loc, &key.cha))
    }

    /// The part of `[start, end]` inside the selected times. A part that is only an instant counts
    /// when the data or the request is an instant.
    fn cut(&self, start: i64, end: i64) -> Option<(i64, i64)> {
        let from = self.start.map_or(start, |s| s.max(start));
        let to = self.end.map_or(end, |e| e.min(end));
        let instant_asked = self.start.is_some() && self.start == self.end;
        (from < to || (from == to && (start == end || instant_asked))).then_some((from, to))
    }
}

fn selections(ro: &RequestOptions) -> Vec<Selection<'_>> {
    if ro.streams.is_empty() {
        let time = ro.time.as_ref();
        return vec![Selection {
            channel: ro.channel.as_ref(),
            start: time.and_then(|t| t.start).map(|t| t.as_nanos()),
            end: time.and_then(|t| t.end).map(|t| t.as_nanos()),
        }];
    }
    ro.streams
        .iter()
        .map(|s| Selection {
            channel: Some(&s.channel),
            start: Some(s.start.as_nanos()),
            end: s.end.map(|t| t.as_nanos()),
        })
        .collect()
}

/// Identity of a time series; a merged quality is empty and a merged rate is zero.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Key {
    net: String,
    sta: String,
    loc: String,
    cha: String,
    quality: String,
    /// `f64` bits: rates are not negative, so bit order is numeric order.
    rate: u64,
}

#[derive(Clone, Copy)]
struct Piece {
    start: i64,
    end: i64,
    updated: i64,
    /// Half a sample period.
    jitter: i64,
}

/// Join index spans into continuous time spans.
fn continuous(mut pieces: Vec<Piece>, gap: i64, merge_overlap: bool) -> Vec<Piece> {
    pieces.sort_by_key(|p| (p.start, p.end));
    let reach = pieces.iter().map(|p| p.jitter).max().unwrap_or(0).max(gap);
    let mut spans: Vec<Piece> = Vec::new();
    // Spans that a later piece can still join.
    let mut open: Vec<usize> = Vec::new();
    for piece in pieces {
        open.retain(|&i| piece.start.saturating_sub(spans[i].end) <= reach);
        let found = open.iter().rev().copied().find(|&i| {
            let jitter = spans[i].jitter.max(piece.jitter);
            let lag = piece.start.saturating_sub(spans[i].end);
            lag <= jitter.max(gap) && (merge_overlap || lag >= -jitter)
        });
        if let Some(i) = found {
            let span = &mut spans[i];
            span.updated = span.updated.max(piece.updated);
            if piece.end > span.end {
                span.end = piece.end;
                span.jitter = piece.jitter;
            }
        } else {
            open.push(spans.len());
            spans.push(piece);
        }
    }
    spans
}

struct Row {
    key: Key,
    start: i64,
    end: i64,
    updated: i64,
    /// Extent: continuous spans. Query: rows of the same identity.
    count: usize,
    restricted: bool,
}

fn build_rows(
    ro: &RequestOptions,
    selections: &[Selection<'_>],
    spans: Vec<(SpanRecord, bool)>,
) -> Vec<Row> {
    let merges = |what: &str| ro.merge.iter().any(|m| m == what);
    let extent = ro.service == ServiceKind::AvailabilityExtent;

    let mut rates: Vec<f64> = Vec::new();
    let mut series: BTreeMap<Key, (bool, Vec<Piece>)> = BTreeMap::new();
    for (span, restricted) in spans {
        // One representative for rates that differ only by rounding.
        let rate = match rates
            .iter()
            .find(|r| sample_rates_equal(**r, span.sample_rate))
        {
            Some(rate) => *rate,
            None => {
                rates.push(span.sample_rate);
                span.sample_rate
            }
        };
        let key = Key {
            net: span.network,
            sta: span.station,
            loc: span.location,
            cha: span.channel,
            quality: span.quality,
            rate: rate.max(0.0).to_bits(),
        };
        let entry = series.entry(key).or_default();
        entry.0 |= restricted;
        entry.1.push(Piece {
            start: span.start_ns,
            end: span.end_ns,
            updated: span.updated_ns,
            jitter: jitter_ns_for_sample_rate(rate),
        });
    }

    let merged_key = |mut key: Key| {
        if merges("quality") {
            key.quality.clear();
        }
        if merges("samplerate") {
            key.rate = 0;
        }
        key
    };
    // Float to integer casts saturate.
    let gap = (ro.merge_gaps.unwrap_or(0.0) * 1e9) as i64;
    let mut merged: BTreeMap<Key, (bool, Vec<Piece>)> = BTreeMap::new();
    let mut counts: HashMap<Key, usize> = HashMap::new();
    for (key, (restricted, mut pieces)) in series {
        let key = merged_key(key);
        // Extent counts are per full identity and then add up.
        if extent {
            pieces = continuous(pieces, 0, false);
            *counts.entry(key.clone()).or_default() += pieces.len();
        }
        let entry = merged.entry(key).or_default();
        entry.0 |= restricted;
        entry.1.append(&mut pieces);
    }

    let row = |key: &Key, (start, end): (i64, i64), updated, restricted| Row {
        key: key.clone(),
        start,
        end,
        updated,
        count: counts.get(key).copied().unwrap_or(0),
        restricted,
    };
    let mut rows = Vec::new();
    for (key, (restricted, pieces)) in merged {
        let matching = selections.iter().filter(|s| s.matches(&key));
        if extent {
            let Some(whole) = pieces.into_iter().reduce(|a, b| Piece {
                start: a.start.min(b.start),
                end: a.end.max(b.end),
                updated: a.updated.max(b.updated),
                jitter: a.jitter,
            }) else {
                continue;
            };
            let mut cuts = matching.filter_map(|s| s.cut(whole.start, whole.end));
            if ro.format == "request" {
                rows.extend(cuts.map(|c| row(&key, c, whole.updated, restricted)));
            } else if cuts.next().is_some() {
                rows.push(row(
                    &key,
                    (whole.start, whole.end),
                    whole.updated,
                    restricted,
                ));
            }
        } else {
            let spans = continuous(pieces, gap, merges("overlap"));
            let first = rows.len();
            for selection in matching {
                rows.extend(spans.iter().filter_map(|p| {
                    let cut = selection.cut(p.start, p.end)?;
                    Some(row(&key, cut, p.updated, restricted))
                }));
            }
            let count = rows.len() - first;
            rows[first..].iter_mut().for_each(|r| r.count = count);
        }
    }
    rows
}

fn sort_and_limit(ro: &RequestOptions, rows: &mut Vec<Row>) {
    // `latestupdate` compares the whole seconds that the output shows.
    let second = |r: &Row| r.updated.div_euclid(1_000_000_000);
    let order = ro.order_by.as_deref().unwrap_or_default();
    rows.sort_by(|a, b| {
        let first = match order {
            "latestupdate" => second(a).cmp(&second(b)),
            "latestupdate_desc" => second(b).cmp(&second(a)),
            "timespancount" => a.count.cmp(&b.count),
            "timespancount_desc" => b.count.cmp(&a.count),
            _ => Ordering::Equal,
        };
        let (x, y) = (&a.key, &b.key);
        first
            .then_with(|| (&x.net, &x.sta, &x.loc, &x.cha).cmp(&(&y.net, &y.sta, &y.loc, &y.cha)))
            .then_with(|| (a.start, a.end).cmp(&(b.start, b.end)))
            .then_with(|| (&a.key.quality, a.key.rate).cmp(&(&b.key.quality, b.key.rate)))
    });
    if let Some(limit) = ro.limit {
        rows.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    }
}

fn time_text(ns: i64, subseconds: Subseconds) -> String {
    NsTime(ns)
        .format(TimeFormat::IsoMonthDayZ, subseconds)
        .unwrap_or_default()
}

/// At most 6 decimals, always with a decimal point.
fn rate_value(rate: f64) -> f64 {
    format!("{rate:.6}").parse().unwrap_or(rate)
}

fn rate_text(rate: f64) -> String {
    let text = format!("{rate:.6}");
    let text = text.trim_end_matches('0');
    let zero = if text.ends_with('.') { "0" } else { "" };
    format!("{text}{zero}")
}

fn location_or_dashes(location: &str) -> &str {
    if location.is_empty() { "--" } else { location }
}

struct Column {
    name: &'static str,
    unit: &'static str,
    kind: &'static str,
    value: fn(&Row) -> String,
}

const fn column(
    name: &'static str,
    unit: &'static str,
    kind: &'static str,
    value: fn(&Row) -> String,
) -> Column {
    Column {
        name,
        unit,
        kind,
        value,
    }
}

/// The columns of the `text` and `geocsv` formats, in the specification's order.
fn columns(ro: &RequestOptions) -> Vec<Column> {
    let merges = |what: &str| ro.merge.iter().any(|m| m == what);
    let extent = ro.service == ServiceKind::AvailabilityExtent;
    let mut out = vec![
        column("Network", "unitless", "string", |r| r.key.net.clone()),
        column("Station", "unitless", "string", |r| r.key.sta.clone()),
        column("Location", "unitless", "string", |r| r.key.loc.clone()),
        column("Channel", "unitless", "string", |r| r.key.cha.clone()),
    ];
    if !merges("quality") {
        out.push(column("Quality", "unitless", "string", |r| {
            r.key.quality.clone()
        }));
    }
    if !merges("samplerate") {
        out.push(column("SampleRate", "hertz", "float", |r| {
            rate_text(f64::from_bits(r.key.rate))
        }));
    }
    out.push(column("Earliest", "ISO_8601", "datetime", |r| {
        time_text(r.start, Subseconds::Micro)
    }));
    out.push(column("Latest", "ISO_8601", "datetime", |r| {
        time_text(r.end, Subseconds::Micro)
    }));
    if extent || ro.show.is_some() {
        out.push(column("Updated", "ISO_8601", "datetime", |r| {
            time_text(r.updated, Subseconds::None)
        }));
    }
    if extent {
        out.push(column("TimeSpans", "unitless", "integer", |r| {
            r.count.to_string()
        }));
        out.push(column("Restriction", "unitless", "string", restriction));
    }
    out
}

fn restriction(row: &Row) -> String {
    if row.restricted { "RESTRICTED" } else { "OPEN" }.to_string()
}

fn render_text(ro: &RequestOptions, rows: &[Row]) -> String {
    let columns = columns(ro);
    let mut table = vec![
        columns
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{}{}", if i == 0 { "#" } else { "" }, c.name))
            .collect::<Vec<_>>(),
    ];
    table.extend(rows.iter().map(|row| {
        columns
            .iter()
            .map(|c| match (c.name, (c.value)(row)) {
                ("Location", v) => location_or_dashes(&v).to_string(),
                (_, v) => v,
            })
            .collect()
    }));
    let widths: Vec<usize> = (0..columns.len())
        .map(|i| table.iter().map(|line| line[i].len()).max().unwrap_or(0))
        .collect();
    let mut out = String::new();
    for line in table {
        let padded: Vec<String> = line
            .iter()
            .zip(&widths)
            .map(|(cell, &width)| format!("{cell:<width$}"))
            .collect();
        out.push_str(padded.join(" ").trim_end());
        out.push('\n');
    }
    out
}

fn render_geocsv(ro: &RequestOptions, rows: &[Row]) -> String {
    let columns = columns(ro);
    let join = |f: &dyn Fn(&Column) -> String| columns.iter().map(f).collect::<Vec<_>>().join("|");
    let mut out = format!(
        "#dataset: GeoCSV 2.0\n#delimiter: |\n#field_unit: {}\n#field_type: {}\n{}\n",
        join(&|c| c.unit.to_string()),
        join(&|c| c.kind.to_string()),
        join(&|c| c.name.to_string()),
    );
    for row in rows {
        out.push_str(&join(&|c| (c.value)(row).replace('|', "")));
        out.push('\n');
    }
    out
}

fn render_request(rows: &[Row]) -> String {
    rows.iter()
        .map(|r| {
            format!(
                "{} {} {} {} {} {}\n",
                r.key.net,
                r.key.sta,
                location_or_dashes(&r.key.loc),
                r.key.cha,
                time_text(r.start, Subseconds::Micro),
                time_text(r.end, Subseconds::Micro),
            )
        })
        .collect()
}

fn render_json(ro: &RequestOptions, rows: &[Row], created: &str) -> String {
    let extent = ro.service == ServiceKind::AvailabilityExtent;
    let updated = |ns| json!(time_text(ns, Subseconds::None));
    let mut sources: Vec<(Map<String, Value>, Vec<Value>, i64)> = Vec::new();
    let mut at: HashMap<&Key, usize> = HashMap::new();
    for row in rows {
        let i = *at.entry(&row.key).or_insert_with(|| {
            let mut source = Map::new();
            source.insert("network".into(), json!(row.key.net));
            source.insert("station".into(), json!(row.key.sta));
            source.insert("location".into(), json!(row.key.loc));
            source.insert("channel".into(), json!(row.key.cha));
            if !row.key.quality.is_empty() {
                source.insert("quality".into(), json!(row.key.quality));
            }
            if !ro.merge.iter().any(|m| m == "samplerate") {
                let rate = rate_value(f64::from_bits(row.key.rate));
                source.insert("samplerate".into(), json!(rate));
            }
            if extent {
                source.insert(
                    "earliest".into(),
                    json!(time_text(row.start, Subseconds::Micro)),
                );
                source.insert(
                    "latest".into(),
                    json!(time_text(row.end, Subseconds::Micro)),
                );
                source.insert("timespanCount".into(), json!(row.count));
                source.insert("restriction".into(), json!(restriction(row)));
            }
            sources.push((source, Vec::new(), row.updated));
            sources.len() - 1
        });
        sources[i].1.push(json!([
            time_text(row.start, Subseconds::Micro),
            time_text(row.end, Subseconds::Micro)
        ]));
        sources[i].2 = sources[i].2.max(row.updated);
    }
    let datasources: Vec<Value> = sources
        .into_iter()
        .map(|(mut source, spans, newest)| {
            if extent || ro.show.is_some() {
                source.insert("updated".into(), updated(newest));
            }
            if !extent {
                source.insert("timespans".into(), Value::Array(spans));
            }
            Value::Object(source)
        })
        .collect();
    json!({ "created": created, "version": 1.0, "datasources": datasources }).to_string()
}

fn render(ro: &RequestOptions, rows: &[Row]) -> Response {
    let created = time_text(current_utc_nstime().as_nanos(), Subseconds::None);
    let (body, content_type, extension) = match ro.format.as_str() {
        "geocsv" => (render_geocsv(ro, rows), "text/csv; charset=utf-8", "csv"),
        "json" => (
            render_json(ro, rows, &created),
            "application/json; charset=utf-8",
            "json",
        ),
        "request" => (render_request(rows), "text/plain; charset=utf-8", "txt"),
        _ => (render_text(ro, rows), "text/plain; charset=utf-8", "txt"),
    };
    let mut response = body.into_response();
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    let disposition = format!("inline; filename=fdsnws-availability_{created}.{extension}");
    if let Ok(value) = HeaderValue::from_str(&disposition) {
        headers.insert(CONTENT_DISPOSITION, value);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn piece(start: i64, end: i64) -> Piece {
        Piece {
            start,
            end,
            updated: 0,
            jitter: 5,
        }
    }

    fn times(spans: Vec<Piece>) -> Vec<(i64, i64)> {
        spans.iter().map(|p| (p.start, p.end)).collect()
    }

    #[test]
    fn continuous_spans_respect_tolerance_gaps_and_overlap() {
        let data = vec![
            piece(100, 200),
            piece(0, 100),
            piece(205, 300),
            piece(306, 400),
        ];
        assert_eq!(
            times(continuous(data.clone(), 0, false)),
            [(0, 300), (306, 400)]
        );
        assert_eq!(times(continuous(data, 6, false)), [(0, 400)]);

        // Overlapping data stays apart, and the next piece still finds the span it continues.
        let data = vec![piece(0, 100), piece(50, 150), piece(100, 200)];
        assert_eq!(
            times(continuous(data.clone(), 0, false)),
            [(0, 200), (50, 150)]
        );
        assert_eq!(times(continuous(data, 0, true)), [(0, 200)]);
    }

    #[test]
    fn cut_drops_empty_and_instant_results_unless_asked() {
        let at = |start, end| Selection {
            channel: None,
            start,
            end,
        };
        assert_eq!(at(Some(5), Some(20)).cut(0, 10), Some((5, 10)));
        assert_eq!(at(Some(10), Some(20)).cut(0, 10), None);
        assert_eq!(at(Some(11), None).cut(0, 10), None);
        assert_eq!(at(Some(5), Some(5)).cut(0, 10), Some((5, 5)));
        assert_eq!(at(None, None).cut(7, 7), Some((7, 7)));
    }

    #[test]
    fn sample_rates_keep_a_decimal_point() {
        for (rate, text) in [
            (20.0, "20.0"),
            (0.1, "0.1"),
            (31.25, "31.25"),
            (1.0 / 3.0, "0.333333"),
        ] {
            assert_eq!(rate_text(rate), text);
        }
    }
}
