use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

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

    let Some(mut rows) = build_rows(ro, &selections, visible_spans, MAX_ROWS) else {
        return fdsn_error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!("more than {MAX_ROWS} rows: ask for fewer channels or a shorter time"),
            ctx,
        );
    };
    sort_and_limit(ro, &mut rows);
    if rows.is_empty() {
        return fdsn_nodata_response(ro.nodata, "no matching availability information found", ctx);
    }
    render(ro, &rows)
}

/// Rows are held in memory to be sorted, so a request may not build more than this.
const MAX_ROWS: usize = 1_000_000;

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

    /// The items, sorted by start, that can touch the selected times. `reach[i]` is the latest end
    /// among `items[..=i]`.
    fn window<'a>(&self, items: &'a [Item], reach: &[i64]) -> &'a [Item] {
        let to = self.end.map_or(items.len(), |e| {
            items.partition_point(|i| i.piece.start <= e)
        });
        let from = self
            .start
            .map_or(0, |s| reach.partition_point(|&end| end < s));
        &items[from.min(to)..to]
    }

    /// Whether `[start, end]` and the selected times share at least an instant.
    fn touches(&self, start: i64, end: i64) -> bool {
        self.start.is_none_or(|s| end >= s) && self.end.is_none_or(|e| start <= e)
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
    // A repeated line must not repeat its rows.
    let mut seen = HashSet::new();
    ro.streams
        .iter()
        .filter(|s| {
            let c = &s.channel;
            seen.insert((
                &c.net,
                &c.sta,
                &c.loc,
                &c.cha,
                s.start.as_nanos(),
                s.end.map(|t| t.as_nanos()),
            ))
        })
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
    // Sorted by every field, so that the input order cannot change the result.
    pieces.sort_by_key(|p| (p.start, p.end, p.updated, p.jitter));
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

/// The index spans of one network, station, location, channel and (unless merged) quality.
/// The key's rate is unused here.
type Groups = BTreeMap<Key, (bool, Vec<Item>)>;

struct Item {
    rate: f64,
    /// The quality in the index, also when the output merges qualities.
    quality: String,
    piece: Piece,
}

/// Split one group, sorted by rate, into runs of rates that differ only by rounding.
fn same_rates<'a>(items: &[&'a Item], merge_rates: bool) -> Vec<Vec<&'a Item>> {
    let mut runs: Vec<Vec<&Item>> = Vec::new();
    for &item in items {
        match runs.last_mut() {
            Some(run) if merge_rates || sample_rates_equal(run[0].rate, item.rate) => {
                run.push(item)
            }
            _ => runs.push(vec![item]),
        }
    }
    runs
}

/// `None` when more than `max_rows` rows would be built.
fn build_rows(
    ro: &RequestOptions,
    selections: &[Selection<'_>],
    spans: Vec<(SpanRecord, bool)>,
    max_rows: usize,
) -> Option<Vec<Row>> {
    let merges = |what: &str| ro.merge.iter().any(|m| m == what);
    let merge_rates = merges("samplerate");
    let extent = ro.service == ServiceKind::AvailabilityExtent;
    // Float to integer casts saturate.
    let gap = (ro.merge_gaps.unwrap_or(0.0) * 1e9).round() as i64;

    let mut groups = Groups::new();
    for (span, restricted) in spans {
        let key = Key {
            net: span.network,
            sta: span.station,
            loc: span.location,
            cha: span.channel,
            quality: if merges("quality") {
                String::new()
            } else {
                span.quality.clone()
            },
            rate: 0,
        };
        let group = groups.entry(key).or_default();
        group.0 |= restricted;
        group.1.push(Item {
            rate: span.sample_rate.max(0.0),
            quality: span.quality,
            piece: Piece {
                start: span.start_ns,
                end: span.end_ns,
                updated: span.updated_ns,
                jitter: jitter_ns_for_sample_rate(span.sample_rate),
            },
        });
    }

    let mut rows = Vec::new();
    let push = |rows: &mut Vec<Row>, row: Row| (rows.len() < max_rows).then(|| rows.push(row));
    for (mut key, (restricted, mut items)) in groups {
        let matching: Vec<&Selection<'_>> = selections.iter().filter(|s| s.matches(&key)).collect();
        let mut row = |rate: f64, (start, end): (i64, i64), updated, count| {
            key.rate = if merge_rates { 0 } else { rate.to_bits() };
            Row {
                key: key.clone(),
                start,
                end,
                updated,
                count,
                restricted,
            }
        };
        if extent {
            // Over all data, whatever the selections.
            items.sort_by(|a, b| a.rate.total_cmp(&b.rate));
            let all: Vec<&Item> = items.iter().collect();
            for run in same_rates(&all, merge_rates) {
                // Counts are per full identity and then add up.
                let mut full: BTreeMap<(&str, u64), Vec<Piece>> = BTreeMap::new();
                for rated in same_rates(&run, false) {
                    for item in &rated {
                        let identity = (item.quality.as_str(), rated[0].rate.to_bits());
                        full.entry(identity).or_default().push(item.piece);
                    }
                }
                let count = full
                    .into_values()
                    .map(|p| continuous(p, 0, false).len())
                    .sum();
                let Some(whole) = run.iter().map(|i| i.piece).reduce(|a, b| Piece {
                    start: a.start.min(b.start),
                    end: a.end.max(b.end),
                    updated: a.updated.max(b.updated),
                    jitter: a.jitter,
                }) else {
                    continue;
                };
                let (from, to) = (whole.start, whole.end);
                if ro.format == "request" {
                    for cut in matching.iter().filter_map(|s| s.cut(from, to)) {
                        push(&mut rows, row(run[0].rate, cut, whole.updated, count))?;
                    }
                } else if matching.iter().any(|s| s.touches(from, to)) {
                    push(
                        &mut rows,
                        row(run[0].rate, (from, to), whole.updated, count),
                    )?;
                }
            }
        } else {
            let first = rows.len();
            items.sort_by_key(|i| i.piece.start);
            let reach: Vec<i64> = items
                .iter()
                .scan(i64::MIN, |latest, i| {
                    *latest = i.piece.end.max(*latest);
                    Some(*latest)
                })
                .collect();
            // Each selection joins only the spans that it touches itself.
            for selection in matching {
                let mut touched: Vec<&Item> = selection
                    .window(&items, &reach)
                    .iter()
                    .filter(|i| selection.touches(i.piece.start, i.piece.end))
                    .collect();
                touched.sort_by(|a, b| a.rate.total_cmp(&b.rate));
                for run in same_rates(&touched, merge_rates) {
                    let pieces = run.iter().map(|i| i.piece).collect();
                    for span in continuous(pieces, gap, merges("overlap")) {
                        if let Some(cut) = selection.cut(span.start, span.end) {
                            push(&mut rows, row(run[0].rate, cut, span.updated, 0))?;
                        }
                    }
                }
            }
            // Selections that saw different spans may have picked rates that differ by rounding.
            rows[first..].sort_by_key(|r| r.key.rate);
            let mut lead: Option<u64> = None;
            for r in &mut rows[first..] {
                match lead {
                    Some(l)
                        if sample_rates_equal(f64::from_bits(l), f64::from_bits(r.key.rate)) =>
                    {
                        r.key.rate = l;
                    }
                    _ => lead = Some(r.key.rate),
                }
            }
            let mut counts: HashMap<u64, usize> = HashMap::new();
            for r in &rows[first..] {
                *counts.entry(r.key.rate).or_default() += 1;
            }
            for r in &mut rows[first..] {
                r.count = counts[&r.key.rate];
            }
        }
    }
    Some(rows)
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

    const SECOND: i64 = 1_000_000_000;

    fn span(sta: &str, quality: &str, rate: f64, start: i64, end: i64) -> (SpanRecord, bool) {
        let record = SpanRecord {
            span_id: 0,
            section_id: 0,
            network: "AA".into(),
            station: sta.into(),
            location: String::new(),
            channel: "HHZ".into(),
            quality: quality.into(),
            sample_rate: rate,
            start_ns: start * SECOND,
            end_ns: end * SECOND,
            updated_ns: 0,
        };
        (record, false)
    }

    fn rows(
        service: ServiceKind,
        query: &str,
        lines: &str,
        spans: &[(SpanRecord, bool)],
        max_rows: usize,
    ) -> Option<Vec<Row>> {
        let mut ro = RequestOptions::parse_get(service, query, &["text", "request"]).unwrap();
        if !lines.is_empty() {
            let limits = crate::config::LimitsConfig::default();
            let posted =
                RequestOptions::parse_post(service, lines.as_bytes(), &limits, &["text"]).unwrap();
            ro.streams = posted.streams;
        }
        build_rows(&ro, &selections(&ro), spans.to_vec(), max_rows)
    }

    fn line(sta: &str, from: u8, to: u8) -> String {
        format!("AA {sta} -- HHZ 1970-01-01T00:00:{from:02} 1970-01-01T00:00:{to:02}\n")
    }

    const QUERY: ServiceKind = ServiceKind::AvailabilityQuery;
    const EXTENT: ServiceKind = ServiceKind::AvailabilityExtent;

    #[test]
    fn a_selection_never_changes_the_result_of_another() {
        let spans = [
            span("A", "D", 1.0, 0, 1),
            span("A", "D", 1.0, 9, 10),
            span("B", "D", 1.0, 0, 15),
        ];
        let lines = line("A", 3, 5) + &line("B", 0, 15);
        let got = rows(QUERY, "mergegaps=10", &lines, &spans, 10).unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].key.sta, "B");
    }

    #[test]
    fn extent_keeps_rows_that_only_touch_the_selection() {
        let spans = [span("A", "D", 1.0, 0, 10)];
        let window = "start=1970-01-01T00:00:10&end=1970-01-01T00:00:20";
        let got = rows(EXTENT, window, "", &spans, 10).unwrap();
        assert_eq!((got.len(), got[0].start, got[0].end), (1, 0, 10 * SECOND));
        // query and `format=request` cut, and drop what is left of one instant
        assert!(rows(QUERY, window, "", &spans, 10).unwrap().is_empty());
        let request = format!("{window}&format=request");
        assert!(rows(EXTENT, &request, "", &spans, 10).unwrap().is_empty());
    }

    #[test]
    fn rates_are_equalised_only_within_one_channel_and_quality() {
        let near = 100.0 + 1e-10;
        let spans = [
            span("A", "D", 100.0, 0, 1),
            span("B", "D", near, 0, 1),
            span("B", "M", 100.0, 0, 1),
            span("B", "D", 100.0, 5, 6),
        ];
        for service in [QUERY, EXTENT] {
            let got = rows(service, "sta=B", "", &spans[1..3], 10).unwrap();
            assert_eq!(got[0].key.rate, near.to_bits());
            let got = rows(service, "", "", &spans[..3], 10).unwrap();
            let rates: Vec<u64> = got.iter().map(|r| r.key.rate).collect();
            assert_eq!(rates, [100f64, near, 100.0].map(f64::to_bits));
        }
        // the same channel and quality: one identity
        let got = rows(EXTENT, "", "", &spans[1..], 10).unwrap();
        assert_eq!(got.iter().map(|r| r.count).collect::<Vec<_>>(), [2, 1]);
        let got = rows(EXTENT, "merge=quality", "", &spans[1..], 10).unwrap();
        assert_eq!((got.len(), got[0].count), (1, 3));

        // many different rates stay cheap
        let many: Vec<_> = (0..100_000u32)
            .map(|i| span("A", "D", f64::from(i + 1), 0, 1))
            .collect();
        assert_eq!(rows(QUERY, "", "", &many, 100_000).unwrap().len(), 100_000);
    }

    #[test]
    fn rates_of_different_selections_make_one_series() {
        let spans = [
            span("A", "D", 10.0, 0, 1),
            span("A", "D", 10.000_005, 20, 21),
        ];
        let lines = line("A", 0, 5) + &line("A", 15, 25);
        let got = rows(QUERY, "", &lines, &spans, 10).unwrap();
        assert_eq!(got.len(), 2);
        for r in &got {
            assert_eq!((r.key.rate, r.count), (10f64.to_bits(), 2));
        }
    }

    #[test]
    fn updated_ignores_the_order_of_equal_spans() {
        let mut first = piece(0, 100);
        first.updated = 1;
        let mut second = first;
        second.updated = 2;
        let next = piece(100, 200);
        let updated = |data: Vec<Piece>| -> Vec<(i64, i64)> {
            let spans = continuous(data, 0, false);
            spans.iter().map(|p| (p.end, p.updated)).collect()
        };
        assert_eq!(
            updated(vec![first, second, next]),
            updated(vec![second, first, next])
        );
    }

    #[test]
    fn a_selection_looks_only_at_the_spans_around_its_times() {
        let items: Vec<Item> = (0..1000)
            .map(|i| Item {
                rate: 1.0,
                quality: String::new(),
                piece: piece(i * 10, i * 10 + 5),
            })
            .collect();
        let reach: Vec<i64> = items.iter().map(|i| i.piece.end).collect();
        let at = |start, end| Selection {
            channel: None,
            start,
            end,
        };
        let window = |s: Selection<'_>| s.window(&items, &reach).len();
        assert_eq!(window(at(Some(5000), Some(5010))), 2);
        assert_eq!(window(at(None, None)), 1000);
        assert_eq!(window(at(Some(20_000), None)), 0);
        assert_eq!(window(at(Some(8), Some(7))), 0);
    }

    #[test]
    fn mergegaps_rounds_to_the_nearest_nanosecond() {
        let mut spans = [span("A", "D", 0.0, 0, 1), span("A", "D", 0.0, 1, 2)];
        spans[1].0.start_ns += 249;
        // 249 ns as seconds is 248.99999999999997 ns in floating point
        let got = rows(QUERY, "mergegaps=0.000000249", "", &spans, 10).unwrap();
        assert_eq!(got.len(), 1);
    }

    #[test]
    fn rows_are_bounded_and_repeated_lines_count_once() {
        let spans = [span("A", "D", 1.0, 0, 1), span("A", "D", 1.0, 5, 6)];
        let repeated = line("A", 0, 9).repeat(100);
        assert_eq!(rows(QUERY, "", &repeated, &spans, 2).unwrap().len(), 2);
        assert!(rows(QUERY, "", &repeated, &spans, 1).is_none());
        let two = line("A", 0, 9) + &line("A", 0, 8);
        assert!(rows(QUERY, "", &two, &spans, 3).is_none());
        assert!(rows(EXTENT, "", "", &spans, 0).is_none());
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
