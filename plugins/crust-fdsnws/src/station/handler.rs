use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{
    CONTENT_DISPOSITION, CONTENT_TYPE, ETAG, HeaderMap, HeaderValue, IF_MODIFIED_SINCE,
    IF_NONE_MATCH, LAST_MODIFIED,
};
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;
use crust_auth::AuthIdentity;
use crust_mseed::{NsTime, Subseconds, TimeFormat};
use sha2::{Digest, Sha256};

use crate::auth::{authenticate_optional, is_station_accessible};
use crate::error::{
    ErrorContext, current_utc_nstime, fdsn_error_response, fdsn_nodata_response,
    fdsn_service_unavailable_response, sanitize_empty_status_headers,
};
use crate::index::{
    AvailabilityIndexDriver, SpanQuery, SpanRecord, jitter_ns_for_sample_rate, query_spans_cached,
};
use crate::request::{ChannelFilter, RequestOptions, ServiceKind, TimeFilter};
use crate::runtime::{FdsnwsRuntimeSnapshot, SharedState};
use crate::server::{
    STATION_VERSION, disabled_service_response, resolve_request_context, streaming_body,
};
use crate::station::cache::{ChannelEntry, NetworkEntry, StationCacheData, StationEntry};
use crate::station::format::{
    AvailabilitySpanItem, ChannelAvailability, MatchedChannel, MatchedNetwork, MatchedStation,
    StationLevel, StationRenderOptions, StationRenderOutput, render_or_stream_station,
};

const STATION_FORMATS: &[&str] = &["xml", "text"];

/// `GET /fdsnws/station/1/query` handler implementing FDSN `fdsnws-station` v1.1.
pub async fn handle_station_query_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let (public_base, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        STATION_VERSION,
    );
    if !snap.config.services.station {
        return disabled_service_response(&ctx, "station");
    }

    let uri_str = req.uri().to_string();
    let method_str = req.method().as_str();
    let allow_conditional = matches!(*req.method(), Method::GET | Method::HEAD);
    let identity = match authenticate_optional(
        &snap.authenticator,
        method_str,
        &uri_str,
        req.headers(),
        &ctx,
    ) {
        Ok(id) => id,
        Err(resp) => return *resp,
    };

    let raw_query = req.uri().query().unwrap_or("");
    let ro = match RequestOptions::parse_get(ServiceKind::Station, raw_query, STATION_FORMATS) {
        Ok(ro) => ro,
        Err(err) => return fdsn_error_response(err.status_code(), &err.to_string(), &ctx),
    };

    execute_station_query(
        &snap,
        identity.as_ref(),
        &ro,
        req.headers(),
        allow_conditional,
        &public_base,
        &ctx,
    )
    .await
}

/// `POST /fdsnws/station/1/query` handler implementing FDSN `fdsnws-station` v1.1.
pub async fn handle_station_query_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let (parts, body_stream) = req.into_parts();
    let snap = state.snapshot();
    let (public_base, ctx) = resolve_request_context(
        &snap.config,
        &parts.headers,
        &parts.extensions,
        &parts.uri,
        STATION_VERSION,
    );
    if !snap.config.services.station {
        return disabled_service_response(&ctx, "station");
    }

    let uri_str = parts.uri.to_string();
    let method_str = parts.method.as_str();
    let identity = match authenticate_optional(
        &snap.authenticator,
        method_str,
        &uri_str,
        &parts.headers,
        &ctx,
    ) {
        Ok(id) => id,
        Err(resp) => return *resp,
    };

    let max_read = snap.config.limits.max_post_body_bytes.saturating_add(1);
    let body = match axum::body::to_bytes(body_stream, max_read).await {
        Ok(b) => b,
        Err(_) => {
            return fdsn_error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!(
                    "POST request body exceeds maximum allowed size of {} bytes",
                    snap.config.limits.max_post_body_bytes
                ),
                &ctx,
            );
        }
    };

    let ro = match RequestOptions::parse_post(
        ServiceKind::Station,
        &body,
        &snap.config.limits,
        STATION_FORMATS,
    ) {
        Ok(ro) => ro,
        Err(err) => return fdsn_error_response(err.status_code(), &err.to_string(), &ctx),
    };

    execute_station_query(
        &snap,
        identity.as_ref(),
        &ro,
        &parts.headers,
        false,
        &public_base,
        &ctx,
    )
    .await
}

#[derive(Debug, Clone)]
struct StationSelection<'a> {
    channel: Option<&'a ChannelFilter>,
    time: Option<TimeFilter>,
}

type SpansByChannel = BTreeMap<(String, String, String, String), Vec<SpanRecord>>;

async fn execute_station_query(
    snap: &FdsnwsRuntimeSnapshot,
    identity: Option<&AuthIdentity>,
    ro: &RequestOptions,
    headers: &HeaderMap,
    allow_conditional: bool,
    public_base: &str,
    ctx: &ErrorContext,
) -> Response {
    let level = StationLevel::parse(ro.level.as_deref());
    if level == StationLevel::Response && ro.format == "text" {
        return fdsn_error_response(
            StatusCode::BAD_REQUEST,
            "level=response is not supported with format=text",
            ctx,
        );
    }

    if !snap.config.services.availability
        && (ro.include_availability == Some(true) || ro.match_timeseries == Some(true))
    {
        return fdsn_error_response(
            StatusCode::BAD_REQUEST,
            "includeavailability and matchtimeseries require services.availability to be enabled",
            ctx,
        );
    }

    let Some(cache_handle) = snap.station_cache.as_ref() else {
        return fdsn_nodata_response(ro.nodata, "no matching stations found", ctx);
    };
    let cache = cache_handle.snapshot();
    if cache.networks.is_empty() {
        return fdsn_nodata_response(ro.nodata, "no matching stations found", ctx);
    }

    let selections = build_selections(ro);
    let include_availability = ro.include_availability.unwrap_or(false);
    let match_timeseries = ro.match_timeseries.unwrap_or(false);

    // Pre-stream SQL availability join when includeavailability=true or matchtimeseries=true.
    let spans_map: Option<SpansByChannel> = if include_availability || match_timeseries {
        match snap.availability_index.as_ref() {
            Some(driver) => {
                match fetch_availability_spans(snap, driver.as_ref(), &selections).await {
                    Ok(map) => Some(map),
                    Err(err) => {
                        return fdsn_error_response(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            &format!("availability index query failed: {err}"),
                            ctx,
                        );
                    }
                }
            }
            None => Some(BTreeMap::new()),
        }
    } else {
        None
    };

    let filter_ctx =
        StationFilterContext::new(snap, identity, ro, &selections, level, spans_map.as_ref());
    let (matched, stats) = filter_ctx.filter(&cache);

    if matched.is_empty() {
        return fdsn_nodata_response(ro.nodata, "no matching stations found", ctx);
    }

    let max_objects = snap.config.limits.station_max_objects;
    if max_objects > 0 && stats.object_count > max_objects {
        return fdsn_error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!(
                "matching station objects ({}) exceed maximum allowed station_max_objects ({max_objects})",
                stats.object_count
            ),
            ctx,
        );
    }

    let last_modified_ns = stats.max_updated_ns.max(cache.built_at_ns);
    let last_modified_secs = last_modified_ns.div_euclid(1_000_000_000);
    let formatted = ro.formatted.unwrap_or(false);
    let etag_val = compute_response_etag(
        &cache.content_etag,
        level,
        &ro.format,
        formatted,
        snap.config.inventory.coordinate_precision,
        include_availability,
        &matched,
    );

    // Conditional requests: GET/HEAD only, and nodata=204|404 already took precedence above.
    if allow_conditional
        && snap.config.inventory.conditional_requests
        && is_not_modified(headers, &etag_val, last_modified_secs)
    {
        let mut resp = Response::new(Body::empty());
        *resp.status_mut() = StatusCode::NOT_MODIFIED;
        if let Ok(lm) = HeaderValue::from_str(&format_http_date(last_modified_secs)) {
            resp.headers_mut().insert(LAST_MODIFIED, lm);
        }
        if let Ok(et) = HeaderValue::from_str(&etag_val) {
            resp.headers_mut().insert(ETAG, et);
        }
        sanitize_empty_status_headers(&mut resp);
        return resp;
    }

    let created_ns = current_utc_nstime().as_nanos();
    let opts = StationRenderOptions::from_services(
        &snap.config.services,
        &snap.config.inventory,
        level,
        ro,
        include_availability,
        public_base,
        created_ns,
    );

    let (content_type, ext) = if ro.format == "text" {
        ("text/plain; charset=utf-8", "txt")
    } else {
        ("application/xml; charset=utf-8", "xml")
    };

    let created_str = NsTime(created_ns)
        .format(TimeFormat::IsoMonthDayZ, Subseconds::None)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string());
    let disposition = format!("inline; filename=fdsnws-station_{created_str}.{ext}");

    let body = match render_or_stream_station(
        Arc::clone(&cache),
        matched,
        opts,
        &snap.station_semaphore,
    ) {
        Ok(StationRenderOutput::Buffered(bytes)) => Body::from(bytes),
        Ok(StationRenderOutput::Streaming(rx)) => streaming_body(rx),
        Ok(StationRenderOutput::Saturated) => {
            let retry_after = snap.config.limits.retry_after_secs.max(1);
            return fdsn_service_unavailable_response(
                retry_after,
                &format!(
                    "maximum concurrent station streams ({}) reached; retry after {retry_after}s",
                    snap.config.limits.max_concurrent_station
                ),
                ctx,
            );
        }
        Err(err) => {
            return fdsn_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("failed to serialize station output: {err}"),
                ctx,
            );
        }
    };
    let mut resp = Response::new(body);
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    if let Ok(cd) = HeaderValue::from_str(&disposition) {
        resp.headers_mut().insert(CONTENT_DISPOSITION, cd);
    }
    if let Ok(lm) = HeaderValue::from_str(&format_http_date(last_modified_secs)) {
        resp.headers_mut().insert(LAST_MODIFIED, lm);
    }
    if let Ok(et) = HeaderValue::from_str(&etag_val) {
        resp.headers_mut().insert(ETAG, et);
    }
    resp
}

fn build_selections(ro: &RequestOptions) -> Vec<StationSelection<'_>> {
    if !ro.streams.is_empty() {
        return ro
            .streams
            .iter()
            .map(|s| StationSelection {
                channel: Some(&s.channel),
                time: Some(TimeFilter {
                    start: Some(s.start),
                    end: s.end,
                    ..TimeFilter::default()
                }),
            })
            .collect();
    }
    vec![StationSelection {
        channel: ro.channel.as_ref(),
        time: ro.time.clone(),
    }]
}

async fn fetch_availability_spans(
    snap: &FdsnwsRuntimeSnapshot,
    driver: &dyn AvailabilityIndexDriver,
    selections: &[StationSelection<'_>],
) -> Result<SpansByChannel, crate::index::IndexError> {
    let start_ns = if selections
        .iter()
        .all(|s| s.time.as_ref().and_then(|t| t.start).is_some())
    {
        selections
            .iter()
            .filter_map(|s| s.time.as_ref().and_then(|t| t.start).map(NsTime::as_nanos))
            .min()
    } else {
        None
    };
    let end_ns = if selections
        .iter()
        .all(|s| s.time.as_ref().and_then(|t| t.end).is_some())
    {
        selections
            .iter()
            .filter_map(|s| s.time.as_ref().and_then(|t| t.end).map(NsTime::as_nanos))
            .max()
    } else {
        None
    };

    let exact_networks = extract_exact_literals(selections, |cf| cf.net.as_deref());
    let exact_stations = extract_exact_literals(selections, |cf| cf.sta.as_deref());

    let query = SpanQuery {
        start_ns,
        end_ns,
        qualities: None,
        exact_networks,
        exact_stations,
    };
    let rows = query_spans_cached(snap, driver, &query).await?;
    let mut map: SpansByChannel = BTreeMap::new();
    for row in rows {
        let loc = if row.location == "--" {
            String::new()
        } else {
            row.location.clone()
        };
        map.entry((
            row.network.clone(),
            row.station.clone(),
            loc,
            row.channel.clone(),
        ))
        .or_default()
        .push(row);
    }
    Ok(map)
}

fn extract_exact_literals(
    selections: &[StationSelection<'_>],
    getter: impl Fn(&ChannelFilter) -> Option<&[String]>,
) -> Option<Vec<String>> {
    let mut out = Vec::new();
    for sel in selections {
        let cf = sel.channel?;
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

struct FilterStats {
    object_count: usize,
    max_updated_ns: i64,
}

struct StationFilterContext<'a> {
    snap: &'a FdsnwsRuntimeSnapshot,
    identity: Option<&'a AuthIdentity>,
    ro: &'a RequestOptions,
    selections: &'a [StationSelection<'a>],
    level: StationLevel,
    include_restricted: bool,
    include_availability: bool,
    match_timeseries: bool,
    spans_map: Option<&'a SpansByChannel>,
    updated_after_ns: Option<i64>,
    has_station_filters: bool,
    has_channel_filters: bool,
}

impl<'a> StationFilterContext<'a> {
    fn new(
        snap: &'a FdsnwsRuntimeSnapshot,
        identity: Option<&'a AuthIdentity>,
        ro: &'a RequestOptions,
        selections: &'a [StationSelection<'a>],
        level: StationLevel,
        spans_map: Option<&'a SpansByChannel>,
    ) -> Self {
        let include_restricted = ro
            .include_restricted
            .unwrap_or(snap.config.services.station_includerestricted_default);
        let include_availability = ro.include_availability.unwrap_or(false);
        let match_timeseries = ro.match_timeseries.unwrap_or(false);
        let has_station_filters = ro.geo.is_some()
            || selections
                .iter()
                .any(|s| s.channel.is_some_and(|c| c.sta.is_some()));
        let has_channel_filters = match_timeseries
            || selections.iter().any(|s| {
                s.channel
                    .is_some_and(|c| c.loc.is_some() || c.cha.is_some())
            });
        Self {
            snap,
            identity,
            ro,
            selections,
            level,
            include_restricted,
            include_availability,
            match_timeseries,
            spans_map,
            updated_after_ns: ro.updated_after.map(NsTime::as_nanos),
            has_station_filters,
            has_channel_filters,
        }
    }

    fn filter(&self, cache: &StationCacheData) -> (Vec<MatchedNetwork>, FilterStats) {
        let mut matched_nets = Vec::new();
        let mut object_count = 0usize;
        let mut max_updated_ns = 0i64;

        for (net_idx, net) in cache.networks.iter().enumerate() {
            if let Some(mnet) =
                self.filter_network(net_idx, net, &mut max_updated_ns, &mut object_count)
            {
                matched_nets.push(mnet);
            }
        }

        (
            matched_nets,
            FilterStats {
                object_count,
                max_updated_ns,
            },
        )
    }

    fn filter_network(
        &self,
        net_idx: usize,
        net: &NetworkEntry,
        max_updated_ns: &mut i64,
        object_count: &mut usize,
    ) -> Option<MatchedNetwork> {
        if !self.include_restricted && net.restricted_status.is_closed() {
            return None;
        }

        let matching_net_sels: Vec<&StationSelection<'_>> = self
            .selections
            .iter()
            .filter(|sel| {
                let net_ok = sel.channel.is_none_or(|c| c.match_net(&net.code));
                let time_ok = self.level != StationLevel::Network
                    || sel
                        .time
                        .as_ref()
                        .is_none_or(|tf| match_optional_epoch(tf, net.start_ns, net.end_ns));
                net_ok && time_ok
            })
            .collect();
        if matching_net_sels.is_empty() {
            return None;
        }

        // Evaluate `updatedafter` at the target level (`Network`).
        if self.level == StationLevel::Network
            && let Some(ua) = self.updated_after_ns
            && net.updated_ns <= ua
        {
            return None;
        }

        let visible_total_stations = self.visible_total_stations(net);

        if self.level == StationLevel::Network
            && !self.has_station_filters
            && !self.has_channel_filters
        {
            if net.stations.is_empty() {
                if !self.snap.visibility.allows(&net.code, "", &[]) {
                    return None;
                }
                if !self.include_restricted && is_auth_restricted(self.snap, &net.code, "") {
                    return None;
                }
                if self.include_restricted
                    && is_auth_restricted(self.snap, &net.code, "")
                    && !is_station_accessible(self.snap, self.identity, &net.code, "", &[])
                {
                    return None;
                }
                *object_count += 1;
                *max_updated_ns = (*max_updated_ns).max(net.updated_ns);
                return Some(MatchedNetwork {
                    net_idx,
                    visible_total_stations,
                    availability_extent: None,
                    stations: Vec::new(),
                });
            }

            let mut any_visible_station = false;
            let mut net_extent: Option<(i64, i64)> = None;

            for sta in &net.stations {
                if !self.station_accessible(net, sta) {
                    continue;
                }
                any_visible_station = true;
                *max_updated_ns = (*max_updated_ns).max(sta.updated_ns);
                if self.include_availability
                    && let Some(map) = self.spans_map
                {
                    for ch in &sta.channels {
                        if !self.include_restricted && ch.restricted_status.is_closed() {
                            continue;
                        }
                        if let Some((avail, avail_upd)) =
                            compute_channel_availability(map, ch, &matching_net_sels)
                        {
                            net_extent =
                                merge_extent(net_extent, (avail.earliest_ns, avail.latest_ns));
                            *max_updated_ns = (*max_updated_ns).max(avail_upd);
                        }
                    }
                }
            }
            if !any_visible_station {
                return None;
            }
            *object_count += 1;
            *max_updated_ns = (*max_updated_ns).max(net.updated_ns);
            return Some(MatchedNetwork {
                net_idx,
                visible_total_stations,
                availability_extent: net_extent,
                stations: Vec::new(),
            });
        }

        let mut matched_stas = Vec::new();
        let mut net_extent: Option<(i64, i64)> = None;

        for (sta_idx, sta) in net.stations.iter().enumerate() {
            if let Some((msta, sta_ext)) = self.filter_station(
                net,
                sta_idx,
                sta,
                &matching_net_sels,
                max_updated_ns,
                object_count,
            ) {
                if let Some(ext) = sta_ext {
                    net_extent = merge_extent(net_extent, ext);
                }
                matched_stas.push(msta);
            }
        }

        if matched_stas.is_empty() {
            return None;
        }
        if self.level == StationLevel::Network {
            *object_count += 1;
        }
        *max_updated_ns = (*max_updated_ns).max(net.updated_ns);
        Some(MatchedNetwork {
            net_idx,
            visible_total_stations,
            availability_extent: if self.include_availability {
                net_extent
            } else {
                None
            },
            stations: if self.level == StationLevel::Network {
                Vec::new()
            } else {
                matched_stas
            },
        })
    }

    fn filter_station(
        &self,
        net: &NetworkEntry,
        sta_idx: usize,
        sta: &StationEntry,
        net_sels: &[&StationSelection<'_>],
        max_updated_ns: &mut i64,
        object_count: &mut usize,
    ) -> Option<(MatchedStation, Option<(i64, i64)>)> {
        if !self.station_accessible(net, sta) {
            return None;
        }
        if let Some(geo) = &self.ro.geo
            && (!sta.has_coordinates || !geo.contains(sta.latitude, sta.longitude))
        {
            return None;
        }

        // Build matching_sta_sels from matching_net_sels so rejected POST lines cannot resurrect.
        let matching_sta_sels: Vec<&StationSelection<'_>> = net_sels
            .iter()
            .copied()
            .filter(|sel| {
                let sta_ok = sel.channel.is_none_or(|c| c.match_sta(&sta.code));
                let time_ok = self.level != StationLevel::Station
                    || sel
                        .time
                        .as_ref()
                        .is_none_or(|tf| match_optional_epoch(tf, sta.start_ns, sta.end_ns));
                sta_ok && time_ok
            })
            .collect();
        if matching_sta_sels.is_empty() {
            return None;
        }

        // Evaluate `updatedafter` at the target level (`Station`).
        if self.level == StationLevel::Station
            && let Some(ua) = self.updated_after_ns
            && sta.updated_ns <= ua
        {
            return None;
        }

        let visible_total_channels = self.visible_total_channels(sta);
        let need_channels = matches!(self.level, StationLevel::Channel | StationLevel::Response)
            || self.has_channel_filters
            || self.include_availability;

        if !need_channels {
            if self.level == StationLevel::Station {
                *object_count += 1;
            }
            *max_updated_ns = (*max_updated_ns).max(sta.updated_ns);
            return Some((
                MatchedStation {
                    sta_idx,
                    visible_total_channels,
                    availability_extent: None,
                    channels: Vec::new(),
                },
                None,
            ));
        }

        let mut matched_chans = Vec::new();
        let mut sta_extent: Option<(i64, i64)> = None;

        for (chan_idx, ch) in sta.channels.iter().enumerate() {
            if let Some((mch, ch_ext)) = self.filter_channel(
                chan_idx,
                ch,
                &matching_sta_sels,
                max_updated_ns,
                object_count,
            ) {
                if let Some(ext) = ch_ext {
                    sta_extent = merge_extent(sta_extent, ext);
                }
                matched_chans.push(mch);
            }
        }

        if (matches!(self.level, StationLevel::Channel | StationLevel::Response)
            || self.has_channel_filters)
            && matched_chans.is_empty()
        {
            return None;
        }

        if self.level == StationLevel::Station {
            *object_count += 1;
        }
        *max_updated_ns = (*max_updated_ns).max(sta.updated_ns);
        Some((
            MatchedStation {
                sta_idx,
                visible_total_channels,
                availability_extent: if self.include_availability {
                    sta_extent
                } else {
                    None
                },
                channels: if matches!(self.level, StationLevel::Channel | StationLevel::Response) {
                    matched_chans
                } else {
                    Vec::new()
                },
            },
            sta_extent,
        ))
    }

    fn filter_channel(
        &self,
        chan_idx: usize,
        ch: &ChannelEntry,
        sta_sels: &[&StationSelection<'_>],
        max_updated_ns: &mut i64,
        object_count: &mut usize,
    ) -> Option<(MatchedChannel, Option<(i64, i64)>)> {
        if !self.include_restricted && ch.restricted_status.is_closed() {
            return None;
        }
        // Evaluate `updatedafter` at the target level (`Channel` / `Response`) so parent-level
        // availability extent aggregation does not drop channels.
        if matches!(self.level, StationLevel::Channel | StationLevel::Response)
            && let Some(ua) = self.updated_after_ns
            && ch.updated_ns <= ua
        {
            return None;
        }

        // Build matching_chan_sels from matching_sta_sels so rejected POST lines cannot resurrect.
        let matching_chan_sels: Vec<&StationSelection<'_>> = sta_sels
            .iter()
            .copied()
            .filter(|sel| {
                let lc_ok = sel
                    .channel
                    .is_none_or(|c| c.match_loc(&ch.location) && c.match_cha(&ch.code));
                let time_ok = !matches!(self.level, StationLevel::Channel | StationLevel::Response)
                    || sel
                        .time
                        .as_ref()
                        .is_none_or(|tf| match_optional_epoch(tf, ch.start_ns, ch.end_ns));
                lc_ok && time_ok
            })
            .collect();
        if matching_chan_sels.is_empty() {
            return None;
        }

        let (avail, avail_upd_ns) = if let Some(map) = self.spans_map {
            match compute_channel_availability(map, ch, &matching_chan_sels) {
                Some((a, u)) => (Some(a), u),
                None => (None, 0),
            }
        } else {
            (None, 0)
        };
        if self.match_timeseries && avail.is_none() {
            return None;
        }
        if self.include_availability && avail.is_some() {
            *max_updated_ns = (*max_updated_ns).max(avail_upd_ns);
        }

        let ext = avail.as_ref().map(|a| (a.earliest_ns, a.latest_ns));
        if matches!(self.level, StationLevel::Channel | StationLevel::Response) {
            *object_count += 1;
            *max_updated_ns = (*max_updated_ns).max(ch.updated_ns);
        }
        Some((
            MatchedChannel {
                chan_idx,
                availability: if self.include_availability {
                    avail
                } else {
                    None
                },
            },
            ext,
        ))
    }

    fn station_accessible(&self, net: &NetworkEntry, sta: &StationEntry) -> bool {
        if !self.snap.visibility.allows(&net.code, &sta.code, &[]) {
            return false;
        }
        let meta_restricted =
            net.restricted_status.is_closed() || sta.restricted_status.is_closed();
        let auth_restricted = is_auth_restricted(self.snap, &net.code, &sta.code);
        if !self.include_restricted && (meta_restricted || auth_restricted) {
            return false;
        }
        if auth_restricted
            && !is_station_accessible(self.snap, self.identity, &net.code, &sta.code, &[])
        {
            return false;
        }
        true
    }

    fn visible_total_stations(&self, net: &NetworkEntry) -> u32 {
        if net.stations.is_empty() {
            if self.snap.visibility.allows(&net.code, "", &[]) {
                return net.total_number_stations.unwrap_or(0);
            }
            return 0;
        }
        let count = net
            .stations
            .iter()
            .filter(|sta| self.station_accessible(net, sta))
            .count();
        u32::try_from(count).unwrap_or(u32::MAX)
    }

    fn visible_total_channels(&self, sta: &StationEntry) -> u32 {
        let count = sta
            .channels
            .iter()
            .filter(|ch| self.include_restricted || !ch.restricted_status.is_closed())
            .count();
        u32::try_from(count).unwrap_or(u32::MAX)
    }
}

fn is_auth_restricted(snap: &FdsnwsRuntimeSnapshot, network: &str, station: &str) -> bool {
    let dot_id = format!("{network}.{station}");
    let under_id = format!("{network}_{station}");
    snap.authenticator.is_station_restricted(&dot_id)
        || snap.authenticator.is_station_restricted(&under_id)
}

fn match_optional_epoch(tf: &TimeFilter, start_ns: Option<i64>, end_ns: Option<i64>) -> bool {
    let epoch_end = end_ns.map(NsTime);
    if let Some(s_ns) = start_ns {
        return tf.match_epoch(NsTime(s_ns), epoch_end);
    }
    // Unbounded start in the past: passes start_before, fails start_after, overlaps any end.
    if let Some(s) = tf.start
        && let Some(end) = epoch_end
        && end < s
    {
        return false;
    }
    if tf.start_after.is_some() {
        return false;
    }
    if let Some(eb) = tf.end_before {
        let Some(end) = epoch_end else {
            return false;
        };
        if end >= eb {
            return false;
        }
    }
    if let Some(ea) = tf.end_after
        && let Some(end) = epoch_end
        && end <= ea
    {
        return false;
    }
    true
}

fn merge_extent(acc: Option<(i64, i64)>, next: (i64, i64)) -> Option<(i64, i64)> {
    match acc {
        Some((s, e)) => Some((s.min(next.0), e.max(next.1))),
        None => Some(next),
    }
}

fn span_overlaps_selection(span: &SpanRecord, sel: &StationSelection<'_>) -> bool {
    let Some(tf) = &sel.time else {
        return true;
    };
    let ok_start = tf.start.is_none_or(|s| span.end_ns >= s.as_nanos());
    let ok_end = tf.end.is_none_or(|e| span.start_ns <= e.as_nanos());
    ok_start && ok_end
}

fn compute_channel_availability(
    map: &SpansByChannel,
    ch: &ChannelEntry,
    sels: &[&StationSelection<'_>],
) -> Option<(ChannelAvailability, i64)> {
    let loc = if ch.location == "--" {
        String::new()
    } else {
        ch.location.clone()
    };
    let key = (ch.network.clone(), ch.station.clone(), loc, ch.code.clone());
    let raw_spans = map.get(&key)?;
    let mut overlapping: Vec<&SpanRecord> = raw_spans
        .iter()
        .filter(|sp| sels.iter().any(|sel| span_overlaps_selection(sp, sel)))
        .collect();
    if overlapping.is_empty() {
        return None;
    }

    overlapping.sort_by(|a, b| {
        a.start_ns
            .cmp(&b.start_ns)
            .then_with(|| a.end_ns.cmp(&b.end_ns))
    });

    let jitter_ns = jitter_ns_for_sample_rate(ch.sample_rate);
    let mut earliest_ns = i64::MAX;
    let mut latest_ns = i64::MIN;
    let mut max_span_ts_ns = i64::MIN;
    let mut merged: Vec<AvailabilitySpanItem> = Vec::new();

    for sp in overlapping {
        earliest_ns = earliest_ns.min(sp.start_ns);
        latest_ns = latest_ns.max(sp.end_ns);
        max_span_ts_ns = max_span_ts_ns.max(sp.updated_ns).max(sp.end_ns);
        if let Some(last) = merged.last_mut() {
            let diff = sp.start_ns.saturating_sub(last.end_ns);
            if diff <= jitter_ns {
                last.end_ns = last.end_ns.max(sp.end_ns);
                last.number_segments = last.number_segments.saturating_add(1);
                continue;
            }
        }
        merged.push(AvailabilitySpanItem {
            start_ns: sp.start_ns,
            end_ns: sp.end_ns,
            number_segments: 1,
        });
    }

    Some((
        ChannelAvailability {
            earliest_ns,
            latest_ns,
            spans: merged,
        },
        max_span_ts_ns,
    ))
}

fn hash_optional_extent(hasher: &mut Sha256, ext: Option<(i64, i64)>) {
    match ext {
        Some((s, e)) => {
            hasher.update([1]);
            hasher.update(s.to_le_bytes());
            hasher.update(e.to_le_bytes());
        }
        None => hasher.update([0]),
    }
}

fn compute_response_etag(
    content_etag: &str,
    level: StationLevel,
    format: &str,
    formatted: bool,
    coordinate_precision: u8,
    include_availability: bool,
    matched: &[MatchedNetwork],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(content_etag.as_bytes());
    hasher.update([0, level as u8]);
    hasher.update(format.as_bytes());
    hasher.update([
        0,
        u8::from(formatted),
        coordinate_precision,
        u8::from(include_availability),
    ]);
    hasher.update((matched.len() as u64).to_le_bytes());
    for mnet in matched {
        hasher.update((mnet.net_idx as u64).to_le_bytes());
        hasher.update(mnet.visible_total_stations.to_le_bytes());
        hash_optional_extent(&mut hasher, mnet.availability_extent);
        hasher.update((mnet.stations.len() as u64).to_le_bytes());
        for msta in &mnet.stations {
            hasher.update((msta.sta_idx as u64).to_le_bytes());
            hasher.update(msta.visible_total_channels.to_le_bytes());
            hash_optional_extent(&mut hasher, msta.availability_extent);
            hasher.update((msta.channels.len() as u64).to_le_bytes());
            for mch in &msta.channels {
                hasher.update((mch.chan_idx as u64).to_le_bytes());
                match &mch.availability {
                    Some(av) => {
                        hasher.update([1]);
                        hasher.update(av.earliest_ns.to_le_bytes());
                        hasher.update(av.latest_ns.to_le_bytes());
                        hasher.update((av.spans.len() as u64).to_le_bytes());
                        for sp in &av.spans {
                            hasher.update(sp.start_ns.to_le_bytes());
                            hasher.update(sp.end_ns.to_le_bytes());
                            hasher.update(sp.number_segments.to_le_bytes());
                        }
                    }
                    None => hasher.update([0]),
                }
            }
        }
    }
    let digest: [u8; 32] = hasher.finalize().into();
    format!("\"{}\"", hex::encode(&digest[..16]))
}

fn strip_weak_prefix(etag: &str) -> &str {
    let trimmed = etag.trim();
    trimmed.strip_prefix("W/").unwrap_or(trimmed)
}

fn is_not_modified(headers: &HeaderMap, etag_val: &str, last_modified_secs: i64) -> bool {
    if let Some(inm) = headers.get(IF_NONE_MATCH).and_then(|v| v.to_str().ok()) {
        let target = strip_weak_prefix(etag_val);
        for candidate in inm.split(',') {
            let trimmed = candidate.trim();
            if trimmed == "*" || strip_weak_prefix(trimmed) == target {
                return true;
            }
        }
        return false;
    }
    if let Some(ims_raw) = headers.get(IF_MODIFIED_SINCE).and_then(|v| v.to_str().ok())
        && let Some(ims_secs) = parse_http_date(ims_raw)
    {
        return last_modified_secs <= ims_secs;
    }
    false
}

/// Format Unix seconds as an RFC 9110 IMF-fixdate (`Thu, 01 Jan 1970 00:00:00 GMT`).
pub fn format_http_date(unix_secs: i64) -> String {
    let clamped = unix_secs.max(0);
    let days = clamped.div_euclid(86_400);
    let secs_of_day = clamped.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let min = (secs_of_day % 3600) / 60;
    let sec = secs_of_day % 60;

    // 1970-01-01 was a Thursday (index 4 where Sun=0).
    let wday_idx = (days + 4).rem_euclid(7) as usize;
    let wdays = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    let months = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let (year, month, day) = civil_from_days(days);
    let month_name = months
        .get(usize::from(month.saturating_sub(1)))
        .copied()
        .unwrap_or("Jan");
    let wday = wdays.get(wday_idx).copied().unwrap_or("Thu");
    format!("{wday}, {day:02} {month_name} {year:04} {hour:02}:{min:02}:{sec:02} GMT")
}

/// Parse RFC 9110 HTTP-date (IMF-fixdate, RFC 850, or ANSI C asctime) into Unix seconds.
pub fn parse_http_date(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if let Some((_, rest)) = trimmed.split_once(',') {
        let tokens: Vec<&str> = rest.split_whitespace().collect();
        // IMF-fixdate: "06 Nov 1994 08:49:37 GMT"
        if tokens.len() >= 4 && !tokens[0].contains('-') {
            let day: u8 = tokens[0].parse().ok()?;
            let month = parse_month_abbr(tokens[1])?;
            let year: i32 = tokens[2].parse().ok()?;
            let (h, m, s) = parse_hms_colon(tokens[3])?;
            return NsTime::from_ymd_hms_ns(year, month, day, h, m, s, 0)
                .ok()
                .map(|t| t.as_nanos().div_euclid(1_000_000_000));
        }
        // RFC 850: "06-Nov-94 08:49:37 GMT"
        if tokens.len() >= 2 && tokens[0].contains('-') {
            let parts: Vec<&str> = tokens[0].split('-').collect();
            if parts.len() == 3 {
                let day: u8 = parts[0].parse().ok()?;
                let month = parse_month_abbr(parts[1])?;
                let yy: i32 = parts[2].parse().ok()?;
                let year = if yy >= 70 { 1900 + yy } else { 2000 + yy };
                let (h, m, s) = parse_hms_colon(tokens[1])?;
                return NsTime::from_ymd_hms_ns(year, month, day, h, m, s, 0)
                    .ok()
                    .map(|t| t.as_nanos().div_euclid(1_000_000_000));
            }
        }
        return None;
    }

    // asctime: "Sun Nov  6 08:49:37 1994"
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() == 5 {
        let month = parse_month_abbr(tokens[1])?;
        let day: u8 = tokens[2].parse().ok()?;
        let (h, m, s) = parse_hms_colon(tokens[3])?;
        let year: i32 = tokens[4].parse().ok()?;
        return NsTime::from_ymd_hms_ns(year, month, day, h, m, s, 0)
            .ok()
            .map(|t| t.as_nanos().div_euclid(1_000_000_000));
    }
    None
}

fn parse_month_abbr(raw: &str) -> Option<u8> {
    match raw {
        "Jan" => Some(1),
        "Feb" => Some(2),
        "Mar" => Some(3),
        "Apr" => Some(4),
        "May" => Some(5),
        "Jun" => Some(6),
        "Jul" => Some(7),
        "Aug" => Some(8),
        "Sep" => Some(9),
        "Oct" => Some(10),
        "Nov" => Some(11),
        "Dec" => Some(12),
        _ => None,
    }
}

fn parse_hms_colon(raw: &str) -> Option<(u8, u8, u8)> {
    let mut parts = raw.split(':');
    let h: u8 = parts.next()?.parse().ok()?;
    let m: u8 = parts.next()?.parse().ok()?;
    let s: u8 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || h > 23 || m > 59 || s > 60 {
        return None;
    }
    Some((h, m, s))
}

fn civil_from_days(z: i64) -> (i64, u8, u8) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + i64::from(m <= 2);
    (year, m as u8, d as u8)
}
