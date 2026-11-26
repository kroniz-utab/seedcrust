use std::collections::BTreeMap;

use axum::http::StatusCode;
use crust_mseed::NsTime;
use crust_slink_proto::glob_match;
use thiserror::Error;

use crate::config::LimitsConfig;
use crate::error::NoDataCode;

/// FDSN service endpoint family used to select allowed query and POST parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceKind {
    Dataselect,
    Station,
    Event,
    AvailabilityQuery,
    AvailabilityExtent,
}

impl ServiceKind {
    /// Canonical lowercase service name for URLs and logs.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dataselect => "dataselect",
            Self::Station => "station",
            Self::Event => "event",
            Self::AvailabilityQuery | Self::AvailabilityExtent => "availability",
        }
    }
}

/// Errors returned while parsing FDSN GET query strings or POST `text/plain` bodies.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RequestError {
    #[error("{0}")]
    BadRequest(String),

    #[error("{0}")]
    PayloadTooLarge(String),
}

impl RequestError {
    pub const fn status_code(&self) -> StatusCode {
        match self {
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
        }
    }
}

/// Wildcard stream selector supporting `*`, `?`, comma-lists, and `--` empty location matching.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChannelFilter {
    pub net: Option<Vec<String>>,
    pub sta: Option<Vec<String>>,
    pub loc: Option<Vec<String>>,
    pub cha: Option<Vec<String>>,
}

impl ChannelFilter {
    pub fn is_empty(&self) -> bool {
        self.net.is_none() && self.sta.is_none() && self.loc.is_none() && self.cha.is_none()
    }

    pub fn match_net(&self, value: &str) -> bool {
        match_glob_list(value, self.net.as_deref(), false)
    }

    pub fn match_sta(&self, value: &str) -> bool {
        match_glob_list(value, self.sta.as_deref(), false)
    }

    pub fn match_loc(&self, value: &str) -> bool {
        match_glob_list(value, self.loc.as_deref(), true)
    }

    pub fn match_cha(&self, value: &str) -> bool {
        match_glob_list(value, self.cha.as_deref(), false)
    }

    pub fn match_nslc(&self, net: &str, sta: &str, loc: &str, cha: &str) -> bool {
        self.match_net(net) && self.match_sta(sta) && self.match_loc(loc) && self.match_cha(cha)
    }
}

/// Extract deduplicated exact (non-wildcard) channel field literals across all selections.
///
/// Returns `None` if any selection omits the channel filter, omits the target field, or uses
/// wildcard characters (`*` or `?`).
pub fn extract_exact_channel_literals<'a>(
    channels: impl IntoIterator<Item = Option<&'a ChannelFilter>>,
    getter: impl Fn(&ChannelFilter) -> Option<&[String]>,
) -> Option<Vec<String>> {
    let mut out = Vec::new();
    for cf_opt in channels {
        let cf = cf_opt?;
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

/// Match `value` against a list of validated FDSN wildcard patterns (`*`, `?`, and `--` for empty
/// location codes when `test_empty` is `true`).
pub fn match_glob_list(value: &str, patterns: Option<&[String]>, test_empty: bool) -> bool {
    let Some(list) = patterns else {
        return true;
    };
    if list.is_empty() {
        return true;
    }
    let normalized_empty = value.is_empty() || value == "--";
    for pat in list {
        if test_empty && normalized_empty && pat == "--" {
            return true;
        }
        let target = if test_empty && value == "--" {
            ""
        } else {
            value
        };
        if glob_match(target, pat) {
            return true;
        }
    }
    false
}

/// Temporal overlap and optional GET-only epoch boundary filter (`startbefore`/`startafter`/`endbefore`/`endafter`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TimeFilter {
    pub start: Option<NsTime>,
    pub end: Option<NsTime>,
    pub start_before: Option<NsTime>,
    pub start_after: Option<NsTime>,
    pub end_before: Option<NsTime>,
    pub end_after: Option<NsTime>,
}

impl TimeFilter {
    pub fn is_empty(&self) -> bool {
        self.start.is_none()
            && self.end.is_none()
            && self.start_before.is_none()
            && self.start_after.is_none()
            && self.end_before.is_none()
            && self.end_after.is_none()
    }

    pub fn has_window_bounds(&self) -> bool {
        self.start_before.is_some()
            || self.start_after.is_some()
            || self.end_before.is_some()
            || self.end_after.is_some()
    }

    /// Evaluate whether an epoch `[epoch_start, epoch_end]` satisfies both overlap (`start`/`end`)
    /// and strict window boundaries (`startbefore`/`startafter`/`endbefore`/`endafter`).
    ///
    /// Matches SeisComP `RequestOptions.Time.match`: open-ended epochs (`epoch_end == None`)
    /// always satisfy `starttime` and `endafter`, and are excluded by `endbefore`.
    pub fn match_epoch(&self, epoch_start: NsTime, epoch_end: Option<NsTime>) -> bool {
        let overlap_start = self
            .start
            .is_none_or(|s| epoch_end.is_none_or(|end| end >= s));
        let overlap_end = self.end.is_none_or(|e| epoch_start <= e);
        if !(overlap_start && overlap_end) {
            return false;
        }

        if self.has_window_bounds() {
            if let Some(sb) = self.start_before
                && epoch_start >= sb
            {
                return false;
            }
            if let Some(sa) = self.start_after
                && epoch_start <= sa
            {
                return false;
            }
            if let Some(eb) = self.end_before {
                let Some(end) = epoch_end else {
                    return false;
                };
                if end >= eb {
                    return false;
                }
            }
            if let Some(ea) = self.end_after
                && let Some(end) = epoch_end
                && end <= ea
            {
                return false;
            }
        }

        true
    }
}

/// Rectangular geographic filter supporting antimeridian wrap (`min_lon > max_lon`).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct GeoBBox {
    pub min_lat: Option<f64>,
    pub max_lat: Option<f64>,
    pub min_lon: Option<f64>,
    pub max_lon: Option<f64>,
}

impl GeoBBox {
    /// Returns `true` when `min_lon > max_lon` (selection crosses the +-180 degree antimeridian).
    pub fn crosses_antimeridian(&self) -> bool {
        matches!((self.min_lon, self.max_lon), (Some(min), Some(max)) if min > max)
    }

    /// Return `true` if `(lat, lon)` falls inside this bounding box.
    pub fn contains(&self, lat: f64, lon: f64) -> bool {
        if let Some(min_lat) = self.min_lat
            && lat < min_lat
        {
            return false;
        }
        if let Some(max_lat) = self.max_lat
            && lat > max_lat
        {
            return false;
        }
        if self.crosses_antimeridian()
            && let (Some(min_lon), Some(max_lon)) = (self.min_lon, self.max_lon)
        {
            return lon >= min_lon || lon <= max_lon;
        }
        if let Some(min_lon) = self.min_lon
            && lon < min_lon
        {
            return false;
        }
        if let Some(max_lon) = self.max_lon
            && lon > max_lon
        {
            return false;
        }
        true
    }
}

/// Radial geographic filter evaluated using spherical Haversine great-circle distance in degrees.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GeoBCircle {
    pub lat: f64,
    pub lon: f64,
    pub min_radius: Option<f64>,
    pub max_radius: Option<f64>,
}

impl GeoBCircle {
    /// Return `true` if `(lat, lon)` falls within `[min_radius, max_radius]` degrees of the center.
    pub fn contains(&self, lat: f64, lon: f64) -> bool {
        let dist = haversine_distance_deg(self.lat, self.lon, lat, lon);
        if let Some(min_r) = self.min_radius
            && dist < min_r
        {
            return false;
        }
        if let Some(max_r) = self.max_radius
            && dist > max_r
        {
            return false;
        }
        true
    }

    /// Compute a conservative outer [`GeoBBox`] enclosing this circle for SQL spatial pre-filtering.
    ///
    /// Properly clamps both poles independently (avoiding SeisComP's `lat == 0 && maxRad > 90` bug).
    pub fn outer_bbox(&self) -> GeoBBox {
        let Some(max_rad) = self.max_radius else {
            return GeoBBox::default();
        };
        if max_rad >= 180.0 {
            return GeoBBox::default();
        }

        let raw_min_lat = self.lat - max_rad;
        let raw_max_lat = self.lat + max_rad;
        if raw_min_lat > -90.0 && raw_max_lat < 90.0 {
            let ratio = (max_rad.to_radians().sin() / self.lat.to_radians().cos()).clamp(-1.0, 1.0);
            let d_lon = ratio.asin().to_degrees();
            let mut min_lon = self.lon - d_lon;
            if min_lon < -180.0 {
                min_lon += 360.0;
            }
            let mut max_lon = self.lon + d_lon;
            if max_lon > 180.0 {
                max_lon -= 360.0;
            }
            GeoBBox {
                min_lat: Some(raw_min_lat),
                max_lat: Some(raw_max_lat),
                min_lon: Some(min_lon),
                max_lon: Some(max_lon),
            }
        } else {
            GeoBBox {
                min_lat: (raw_min_lat > -90.0).then_some(raw_min_lat),
                max_lat: (raw_max_lat < 90.0).then_some(raw_max_lat),
                min_lon: None,
                max_lon: None,
            }
        }
    }
}

/// Spherical great-circle angular distance in degrees (`[0.0, 180.0]`), numerically accurate
/// from coincident points (`0.0`) through exact antipodes (`180.0`).
pub fn haversine_distance_deg(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let phi1 = lat1.to_radians();
    let phi2 = lat2.to_radians();
    let dlam = (lon2 - lon1).to_radians();

    let (sin_p1, cos_p1) = phi1.sin_cos();
    let (sin_p2, cos_p2) = phi2.sin_cos();
    let (sin_dl, cos_dl) = dlam.sin_cos();

    let x = cos_p2 * sin_dl;
    let y = cos_p1 * sin_p2 - sin_p1 * cos_p2 * cos_dl;
    let num = x.hypot(y);
    let den = sin_p1 * sin_p2 + cos_p1 * cos_p2 * cos_dl;
    num.atan2(den).to_degrees()
}

/// Geographic selection (either rectangular [`GeoBBox`] or radial [`GeoBCircle`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum GeoFilter {
    BBox(GeoBBox),
    BCircle(GeoBCircle),
}

impl GeoFilter {
    pub fn contains(&self, lat: f64, lon: f64) -> bool {
        match self {
            Self::BBox(b) => b.contains(lat, lon),
            Self::BCircle(c) => c.contains(lat, lon),
        }
    }
}

/// Single 5- or 6-token stream line parsed from an FDSN POST `text/plain` request body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostStreamSelection {
    pub channel: ChannelFilter,
    pub start: NsTime,
    pub end: Option<NsTime>,
}

/// Parsed FDSN query or POST request options across `dataselect`, `station`, `event`, and `availability`.
#[derive(Debug, Clone, PartialEq)]
pub struct RequestOptions {
    pub service: ServiceKind,
    pub channel: Option<ChannelFilter>,
    pub time: Option<TimeFilter>,
    pub geo: Option<GeoFilter>,
    pub streams: Vec<PostStreamSelection>,
    pub nodata: NoDataCode,
    pub format: String,
    pub format_explicit: bool,

    // Dataselect & Availability
    pub quality: Option<Vec<String>>,
    pub minimum_length: Option<f64>,
    pub longest_only: Option<bool>,
    pub merge: Vec<String>,
    pub merge_gaps: Option<f64>,
    pub show: Option<String>,
    pub exclude_too_large: Option<bool>,

    // Station
    pub level: Option<String>,
    pub include_restricted: Option<bool>,
    pub include_availability: Option<bool>,
    pub match_timeseries: Option<bool>,
    pub formatted: Option<bool>,
    pub updated_after: Option<NsTime>,

    // Event
    pub min_depth: Option<f64>,
    pub max_depth: Option<f64>,
    pub min_magnitude: Option<f64>,
    pub max_magnitude: Option<f64>,
    pub magnitude_type: Option<String>,
    pub event_types: Vec<String>,
    pub event_ids: Vec<String>,
    pub include_all_origins: Option<bool>,
    pub include_all_magnitudes: Option<bool>,
    pub include_arrivals: Option<bool>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
    pub order_by: Option<String>,
    pub contributors: Vec<String>,
    pub catalogs: Vec<String>,
}

const P_START: &[&str] = &["starttime", "start"];
const P_END: &[&str] = &["endtime", "end"];
const P_START_BEFORE: &[&str] = &["startbefore"];
const P_START_AFTER: &[&str] = &["startafter"];
const P_END_BEFORE: &[&str] = &["endbefore"];
const P_END_AFTER: &[&str] = &["endafter"];
const P_NET: &[&str] = &["network", "net"];
const P_STA: &[&str] = &["station", "sta"];
const P_LOC: &[&str] = &["location", "loc"];
const P_CHA: &[&str] = &["channel", "cha"];
const P_MIN_LAT: &[&str] = &["minlatitude", "minlat"];
const P_MAX_LAT: &[&str] = &["maxlatitude", "maxlat"];
const P_MIN_LON: &[&str] = &["minlongitude", "minlon"];
const P_MAX_LON: &[&str] = &["maxlongitude", "maxlon"];
const P_LAT: &[&str] = &["latitude", "lat"];
const P_LON: &[&str] = &["longitude", "lon"];
const P_MIN_RAD: &[&str] = &["minradius"];
const P_MAX_RAD: &[&str] = &["maxradius"];
const P_MIN_MAG: &[&str] = &["minmagnitude", "minmag"];
const P_MAX_MAG: &[&str] = &["maxmagnitude", "maxmag"];
const P_MAG_TYPE: &[&str] = &["magnitudetype", "magtype"];
const P_MIN_DEPTH: &[&str] = &["mindepth"];
const P_MAX_DEPTH: &[&str] = &["maxdepth"];
const P_ALL_ORIGINS: &[&str] = &["includeallorigins", "allorigins"];
const P_ALL_MAGS: &[&str] = &["includeallmagnitudes", "allmagnitudes", "allmags"];
const P_ARRIVALS: &[&str] = &["includearrivals", "allarrivals"];

const ALL_TIME_PARAMS: &[&str] = &[
    "starttime",
    "start",
    "endtime",
    "end",
    "startbefore",
    "startafter",
    "endbefore",
    "endafter",
];
const ALL_STREAM_PARAMS: &[&str] = &[
    "network", "net", "station", "sta", "location", "loc", "channel", "cha",
];

impl RequestOptions {
    /// Parse an HTTP GET query string (without leading `?`) for `service`.
    pub fn parse_get(
        service: ServiceKind,
        raw_query: &str,
        allowed_formats: &[&str],
    ) -> Result<Self, RequestError> {
        let mut args: BTreeMap<String, Vec<String>> = BTreeMap::new();
        if !raw_query.is_empty() {
            for pair in raw_query.split('&') {
                if pair.is_empty() {
                    continue;
                }
                let (raw_k, raw_v) = match pair.split_once('=') {
                    Some((k, v)) => (k, v),
                    None => (pair, ""),
                };
                let key = percent_decode(raw_k)?.to_ascii_lowercase();
                let val = percent_decode(raw_v)?;
                if !is_allowed_get_param(service, &key) {
                    return Err(RequestError::BadRequest(format!("invalid param: {key}")));
                }
                args.entry(key).or_default().push(val);
            }
        }
        Self::from_args(service, &args, Vec::new(), allowed_formats, false)
    }

    /// Parse an HTTP POST `text/plain` body for `service` enforcing `limits`.
    pub fn parse_post(
        service: ServiceKind,
        body: &[u8],
        limits: &LimitsConfig,
        allowed_formats: &[&str],
    ) -> Result<Self, RequestError> {
        if service == ServiceKind::Event {
            return Err(RequestError::BadRequest(
                "POST is not supported by fdsnws-event".to_string(),
            ));
        }
        if body.len() > limits.max_post_body_bytes {
            return Err(RequestError::PayloadTooLarge(format!(
                "POST request body exceeds maximum allowed size of {} bytes",
                limits.max_post_body_bytes
            )));
        }

        let text = std::str::from_utf8(body)
            .map_err(|_| RequestError::BadRequest("POST body is not valid UTF-8".to_string()))?;

        let mut args: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut streams: Vec<PostStreamSelection> = Vec::new();

        for (idx, raw_line) in text.lines().enumerate() {
            let line_no = idx + 1;
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }

            if let Some((raw_key, raw_val)) = line.split_once('=') {
                let key = raw_key.trim().to_ascii_lowercase();
                let val = raw_val.trim().to_string();

                if ALL_TIME_PARAMS.contains(&key.as_str()) {
                    return Err(RequestError::BadRequest(format!(
                        "time parameter '{key}' in line {line_no} is not allowed in POST request"
                    )));
                }
                if ALL_STREAM_PARAMS.contains(&key.as_str()) {
                    return Err(RequestError::BadRequest(format!(
                        "stream parameter '{key}' in line {line_no} is not allowed in POST request"
                    )));
                }
                if !is_allowed_post_param(service, &key) {
                    return Err(RequestError::BadRequest(format!(
                        "invalid parameter '{key}' in line {line_no}"
                    )));
                }
                args.entry(key).or_default().push(val);
                continue;
            }

            if streams.len() >= limits.dataselect_max_post_lines {
                return Err(RequestError::PayloadTooLarge(format!(
                    "POST stream selection exceeds maximum of {} lines",
                    limits.dataselect_max_post_lines
                )));
            }

            let toks: Vec<&str> = line.split_whitespace().collect();
            if toks.len() != 5 && toks.len() != 6 {
                return Err(RequestError::BadRequest(format!(
                    "invalid number of stream components in line {line_no}: expected 5 or 6 tokens, got {}",
                    toks.len()
                )));
            }

            let net = parse_channel_items(&[toks[0].to_string()], "network", false, true).map_err(
                |_| RequestError::BadRequest(format!("invalid network value in line {line_no}")),
            )?;
            let sta = parse_channel_items(&[toks[1].to_string()], "station", false, false)
                .map_err(|_| {
                    RequestError::BadRequest(format!("invalid station value in line {line_no}"))
                })?;
            let loc = parse_channel_items(&[toks[2].to_string()], "location", true, false)
                .map_err(|_| {
                    RequestError::BadRequest(format!("invalid location value in line {line_no}"))
                })?;
            let cha = parse_channel_items(&[toks[3].to_string()], "channel", false, false)
                .map_err(|_| {
                    RequestError::BadRequest(format!("invalid channel value in line {line_no}"))
                })?;

            let start = parse_fdsn_datetime(toks[4]).map_err(|_| {
                RequestError::BadRequest(format!("invalid start time in line {line_no}"))
            })?;
            let end = if toks.len() == 6 {
                Some(parse_fdsn_datetime(toks[5]).map_err(|_| {
                    RequestError::BadRequest(format!("invalid end time in line {line_no}"))
                })?)
            } else {
                None
            };

            streams.push(PostStreamSelection {
                channel: ChannelFilter {
                    net: Some(net),
                    sta: Some(sta),
                    loc: Some(loc),
                    cha: Some(cha),
                },
                start,
                end,
            });
        }

        if streams.is_empty() {
            return Err(RequestError::BadRequest(
                "at least one stream line is required".to_string(),
            ));
        }

        Self::from_args(service, &args, streams, allowed_formats, true)
    }

    fn from_args(
        service: ServiceKind,
        args: &BTreeMap<String, Vec<String>>,
        streams: Vec<PostStreamSelection>,
        allowed_formats: &[&str],
        is_post: bool,
    ) -> Result<Self, RequestError> {
        let nodata = match parse_int_param(args, &["nodata"], None, None)? {
            None | Some(204) => NoDataCode::NoContent,
            Some(404) => NoDataCode::NotFound,
            Some(_) => {
                return Err(RequestError::BadRequest(
                    "invalid value in parameter: nodata".to_string(),
                ));
            }
        };

        let format_opt = get_first_value(args, &["format"]);
        let format_explicit = format_opt.is_some();
        let format = match format_opt {
            None => allowed_formats.first().copied().unwrap_or("").to_string(),
            Some((key, val)) => {
                let lower = val.to_ascii_lowercase();
                if allowed_formats.iter().any(|f| *f == lower) {
                    lower
                } else {
                    return Err(RequestError::BadRequest(format!(
                        "invalid value in parameter: {key}"
                    )));
                }
            }
        };

        let channel = if !is_post && service != ServiceKind::Event {
            parse_channel_filter(args)?
        } else {
            None
        };

        let time = if !is_post {
            parse_time_filter(args, service == ServiceKind::Station)?
        } else {
            None
        };

        let geo = if matches!(service, ServiceKind::Station | ServiceKind::Event) {
            parse_geo_filter(args)?
        } else {
            None
        };

        let quality = parse_quality_param(service, args)?;
        let minimum_length = parse_float_param(args, &["minimumlength"], Some(0.0), None)?;
        let longest_only = parse_bool_param(args, &["longestonly"])?;

        let level = match get_first_value(args, &["level"]) {
            None => None,
            Some((key, val)) => {
                let lower = val.to_ascii_lowercase();
                let normalized = match lower.as_str() {
                    "network" | "net" => "network",
                    "station" | "sta" => "station",
                    "channel" | "cha" | "chan" => "channel",
                    "response" | "res" | "resp" => "response",
                    _ => {
                        return Err(RequestError::BadRequest(format!(
                            "invalid value in parameter: {key}"
                        )));
                    }
                };
                Some(normalized.to_string())
            }
        };

        let include_restricted = parse_bool_param(args, &["includerestricted"])?;
        let include_availability = parse_bool_param(args, &["includeavailability"])?;
        let match_timeseries = parse_bool_param(args, &["matchtimeseries"])?;
        let formatted = parse_bool_param(args, &["formatted"])?;
        let updated_after = parse_time_param(args, &["updatedafter"])?;

        let min_depth = parse_float_param(args, P_MIN_DEPTH, None, None)?;
        let max_depth = parse_float_param(args, P_MAX_DEPTH, None, None)?;
        if let (Some(min_d), Some(max_d)) = (min_depth, max_depth)
            && min_d > max_d
        {
            return Err(RequestError::BadRequest(
                "mindepth exceeds maxdepth".to_string(),
            ));
        }

        let min_magnitude = parse_float_param(args, P_MIN_MAG, None, None)?;
        let max_magnitude = parse_float_param(args, P_MAX_MAG, None, None)?;
        if let (Some(min_m), Some(max_m)) = (min_magnitude, max_magnitude)
            && min_m > max_m
        {
            return Err(RequestError::BadRequest(
                "minmagnitude exceeds maxmagnitude".to_string(),
            ));
        }
        let magnitude_type = get_first_value(args, P_MAG_TYPE).map(|(_, v)| v.to_string());
        let event_types = get_csv_values(args, &["eventtype"], true);
        let event_ids = get_raw_values(args, &["eventid"]);
        let include_all_origins = parse_bool_param(args, P_ALL_ORIGINS)?;
        let include_all_magnitudes = parse_bool_param(args, P_ALL_MAGS)?;
        let include_arrivals = parse_bool_param(args, P_ARRIVALS)?;
        let limit = parse_u64_param(args, &["limit"], 1)?;
        let offset = parse_u64_param(args, &["offset"], 1)?;
        let order_by = parse_order_by(service, args)?;
        let contributors = get_raw_values(args, &["contributor"]);
        let catalogs = get_raw_values(args, &["catalog"]);

        let merge = parse_merge_param(service, args)?;
        let merge_gaps = parse_float_param(args, &["mergegaps"], Some(0.0), None)?;
        let show = match get_first_value(args, &["show"]) {
            None => None,
            Some((key, val)) => {
                let lower = val.to_ascii_lowercase();
                if lower == "latestupdate" {
                    Some(lower)
                } else {
                    return Err(RequestError::BadRequest(format!(
                        "invalid value in parameter: {key}"
                    )));
                }
            }
        };
        let exclude_too_large = parse_bool_param(args, &["excludetoolarge"])?;

        // Cross-field validation for fdsnws-station and fdsnws-event
        if service == ServiceKind::Station
            && level.as_deref() == Some("response")
            && format == "text"
        {
            return Err(RequestError::BadRequest(
                "level=response is not supported with format=text".to_string(),
            ));
        }

        if service == ServiceKind::Event && !event_ids.is_empty() {
            let has_filter = time.is_some()
                || geo.is_some()
                || min_depth.is_some()
                || max_depth.is_some()
                || min_magnitude.is_some()
                || max_magnitude.is_some()
                || magnitude_type.is_some()
                || !event_types.is_empty()
                || limit.is_some()
                || offset.is_some()
                || order_by.is_some()
                || !contributors.is_empty()
                || !catalogs.is_empty()
                || updated_after.is_some();
            if has_filter {
                return Err(RequestError::BadRequest(
                    "eventid may not be combined with other query filter parameters".to_string(),
                ));
            }
        }

        Ok(Self {
            service,
            channel,
            time,
            geo,
            streams,
            nodata,
            format,
            format_explicit,
            quality,
            minimum_length,
            longest_only,
            merge,
            merge_gaps,
            show,
            exclude_too_large,
            level,
            include_restricted,
            include_availability,
            match_timeseries,
            formatted,
            updated_after,
            min_depth,
            max_depth,
            min_magnitude,
            max_magnitude,
            magnitude_type,
            event_types,
            event_ids,
            include_all_origins,
            include_all_magnitudes,
            include_arrivals,
            limit,
            offset,
            order_by,
            contributors,
            catalogs,
        })
    }
}

fn is_allowed_get_param(service: ServiceKind, key: &str) -> bool {
    match service {
        ServiceKind::Dataselect => matches!(
            key,
            "starttime"
                | "start"
                | "endtime"
                | "end"
                | "network"
                | "net"
                | "station"
                | "sta"
                | "location"
                | "loc"
                | "channel"
                | "cha"
                | "quality"
                | "minimumlength"
                | "longestonly"
                | "format"
                | "nodata"
        ),
        ServiceKind::Station => matches!(
            key,
            "starttime"
                | "start"
                | "endtime"
                | "end"
                | "startbefore"
                | "startafter"
                | "endbefore"
                | "endafter"
                | "network"
                | "net"
                | "station"
                | "sta"
                | "location"
                | "loc"
                | "channel"
                | "cha"
                | "minlatitude"
                | "minlat"
                | "maxlatitude"
                | "maxlat"
                | "minlongitude"
                | "minlon"
                | "maxlongitude"
                | "maxlon"
                | "latitude"
                | "lat"
                | "longitude"
                | "lon"
                | "minradius"
                | "maxradius"
                | "level"
                | "includerestricted"
                | "includeavailability"
                | "matchtimeseries"
                | "updatedafter"
                | "format"
                | "formatted"
                | "nodata"
        ),
        ServiceKind::Event => matches!(
            key,
            "starttime"
                | "start"
                | "endtime"
                | "end"
                | "minlatitude"
                | "minlat"
                | "maxlatitude"
                | "maxlat"
                | "minlongitude"
                | "minlon"
                | "maxlongitude"
                | "maxlon"
                | "latitude"
                | "lat"
                | "longitude"
                | "lon"
                | "minradius"
                | "maxradius"
                | "mindepth"
                | "maxdepth"
                | "minmagnitude"
                | "minmag"
                | "maxmagnitude"
                | "maxmag"
                | "magnitudetype"
                | "magtype"
                | "eventtype"
                | "includeallorigins"
                | "allorigins"
                | "includeallmagnitudes"
                | "allmagnitudes"
                | "allmags"
                | "includearrivals"
                | "allarrivals"
                | "eventid"
                | "limit"
                | "offset"
                | "orderby"
                | "contributor"
                | "catalog"
                | "updatedafter"
                | "format"
                | "formatted"
                | "nodata"
        ),
        ServiceKind::AvailabilityQuery => matches!(
            key,
            "starttime"
                | "start"
                | "endtime"
                | "end"
                | "network"
                | "net"
                | "station"
                | "sta"
                | "location"
                | "loc"
                | "channel"
                | "cha"
                | "quality"
                | "merge"
                | "orderby"
                | "limit"
                | "includerestricted"
                | "format"
                | "nodata"
                | "show"
                | "mergegaps"
                | "excludetoolarge"
        ),
        ServiceKind::AvailabilityExtent => matches!(
            key,
            "starttime"
                | "start"
                | "endtime"
                | "end"
                | "network"
                | "net"
                | "station"
                | "sta"
                | "location"
                | "loc"
                | "channel"
                | "cha"
                | "quality"
                | "merge"
                | "orderby"
                | "limit"
                | "includerestricted"
                | "format"
                | "nodata"
        ),
    }
}

fn is_allowed_post_param(service: ServiceKind, key: &str) -> bool {
    if ALL_TIME_PARAMS.contains(&key) || ALL_STREAM_PARAMS.contains(&key) {
        return false;
    }
    match service {
        ServiceKind::Dataselect => matches!(
            key,
            "quality" | "minimumlength" | "longestonly" | "format" | "nodata"
        ),
        ServiceKind::Station => matches!(
            key,
            "minlatitude"
                | "minlat"
                | "maxlatitude"
                | "maxlat"
                | "minlongitude"
                | "minlon"
                | "maxlongitude"
                | "maxlon"
                | "latitude"
                | "lat"
                | "longitude"
                | "lon"
                | "minradius"
                | "maxradius"
                | "level"
                | "includerestricted"
                | "includeavailability"
                | "matchtimeseries"
                | "updatedafter"
                | "format"
                | "formatted"
                | "nodata"
        ),
        ServiceKind::AvailabilityQuery => matches!(
            key,
            "quality"
                | "merge"
                | "orderby"
                | "limit"
                | "includerestricted"
                | "format"
                | "nodata"
                | "show"
                | "mergegaps"
                | "excludetoolarge"
        ),
        ServiceKind::AvailabilityExtent => matches!(
            key,
            "quality" | "merge" | "orderby" | "limit" | "includerestricted" | "format" | "nodata"
        ),
        ServiceKind::Event => false,
    }
}

fn parse_channel_filter(
    args: &BTreeMap<String, Vec<String>>,
) -> Result<Option<ChannelFilter>, RequestError> {
    let net_vals = get_raw_values(args, P_NET);
    let sta_vals = get_raw_values(args, P_STA);
    let loc_vals = get_raw_values(args, P_LOC);
    let cha_vals = get_raw_values(args, P_CHA);

    let net = if net_vals.is_empty() {
        None
    } else {
        Some(parse_channel_items(&net_vals, "network", false, true)?)
    };
    let sta = if sta_vals.is_empty() {
        None
    } else {
        Some(parse_channel_items(&sta_vals, "station", false, false)?)
    };
    let loc = if loc_vals.is_empty() {
        None
    } else {
        Some(parse_channel_items(&loc_vals, "location", true, false)?)
    };
    let cha = if cha_vals.is_empty() {
        None
    } else {
        Some(parse_channel_items(&cha_vals, "channel", false, false)?)
    };

    let filter = ChannelFilter { net, sta, loc, cha };
    Ok((!filter.is_empty()).then_some(filter))
}

/// Validate and split comma-separated FDSN stream wildcard selectors.
///
/// Disallows whitespace and unexpected characters; normalizes empty or `--` location codes
/// to `"--"` when `allow_empty` is `true`.
pub fn parse_channel_items(
    raw_lists: &[String],
    param_name: &str,
    allow_empty: bool,
    use_ext_chars: bool,
) -> Result<Vec<String>, RequestError> {
    let mut out = Vec::new();
    for raw_list in raw_lists {
        for item in raw_list.split(',') {
            if allow_empty && (item == "--" || item.is_empty() || item == "  ") {
                out.push("--".to_string());
                continue;
            }
            if item.is_empty() {
                return Err(RequestError::BadRequest(format!(
                    "empty value in parameter: {param_name}"
                )));
            }
            let valid = if use_ext_chars {
                item.bytes().all(is_channel_ext_char)
            } else {
                item.bytes().all(is_channel_char)
            };
            if !valid {
                return Err(RequestError::BadRequest(format!(
                    "invalid characters in parameter: {param_name}"
                )));
            }
            out.push(item.to_string());
        }
    }
    Ok(out)
}

const fn is_channel_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'*' || b == b'?'
}

const fn is_channel_ext_char(b: u8) -> bool {
    is_channel_char(b) || b == b'+' || b == b'-' || b == b'_'
}

fn parse_time_filter(
    args: &BTreeMap<String, Vec<String>>,
    parse_window: bool,
) -> Result<Option<TimeFilter>, RequestError> {
    let mut tf = TimeFilter {
        start: parse_time_param(args, P_START)?,
        end: parse_time_param(args, P_END)?,
        ..TimeFilter::default()
    };
    if parse_window {
        tf.start_before = parse_time_param(args, P_START_BEFORE)?;
        tf.start_after = parse_time_param(args, P_START_AFTER)?;
        tf.end_before = parse_time_param(args, P_END_BEFORE)?;
        tf.end_after = parse_time_param(args, P_END_AFTER)?;
    }
    Ok((!tf.is_empty()).then_some(tf))
}

fn parse_geo_filter(
    args: &BTreeMap<String, Vec<String>>,
) -> Result<Option<GeoFilter>, RequestError> {
    let min_lat = parse_float_param(args, P_MIN_LAT, Some(-90.0), Some(90.0))?;
    let max_lat = parse_float_param(args, P_MAX_LAT, Some(-90.0), Some(90.0))?;
    if let (Some(min_l), Some(max_l)) = (min_lat, max_lat)
        && min_l > max_l
    {
        return Err(RequestError::BadRequest(
            "minlatitude exceeds maxlatitude".to_string(),
        ));
    }
    let min_lon = parse_float_param(args, P_MIN_LON, Some(-180.0), Some(180.0))?;
    let max_lon = parse_float_param(args, P_MAX_LON, Some(-180.0), Some(180.0))?;
    let has_bbox = min_lat.is_some() || max_lat.is_some() || min_lon.is_some() || max_lon.is_some();

    let lat = parse_float_param(args, P_LAT, Some(-90.0), Some(90.0))?;
    let lon = parse_float_param(args, P_LON, Some(-180.0), Some(180.0))?;
    let min_radius = parse_float_param(args, P_MIN_RAD, Some(0.0), Some(180.0))?;
    let max_radius = parse_float_param(args, P_MAX_RAD, Some(0.0), Some(180.0))?;
    if let (Some(min_r), Some(max_r)) = (min_radius, max_radius)
        && min_r > max_r
    {
        return Err(RequestError::BadRequest(
            "minradius exceeds maxradius".to_string(),
        ));
    }

    let has_radius = min_radius.is_some() || max_radius.is_some();
    let has_circle = lat.is_some() || lon.is_some() || has_radius;

    if has_bbox && has_circle {
        return Err(RequestError::BadRequest(
            "bounding box and bounding circle parameters may not be combined".to_string(),
        ));
    }
    if has_circle && !has_radius {
        return Err(RequestError::BadRequest(
            "radial search requires minradius or maxradius".to_string(),
        ));
    }

    if has_bbox {
        Ok(Some(GeoFilter::BBox(GeoBBox {
            min_lat,
            max_lat,
            min_lon,
            max_lon,
        })))
    } else if has_circle {
        Ok(Some(GeoFilter::BCircle(GeoBCircle {
            lat: lat.unwrap_or(0.0),
            lon: lon.unwrap_or(0.0),
            min_radius,
            max_radius,
        })))
    } else {
        Ok(None)
    }
}

fn parse_quality_param(
    service: ServiceKind,
    args: &BTreeMap<String, Vec<String>>,
) -> Result<Option<Vec<String>>, RequestError> {
    let raw = get_raw_values(args, &["quality"]);
    if raw.is_empty() {
        return Ok(None);
    }
    match service {
        ServiceKind::Dataselect => {
            let val = raw[0].trim().to_ascii_uppercase();
            match val.as_str() {
                "D" | "R" | "Q" | "M" | "B" => Ok(Some(vec![val])),
                _ => Err(RequestError::BadRequest(
                    "invalid value in parameter: quality".to_string(),
                )),
            }
        }
        ServiceKind::AvailabilityQuery | ServiceKind::AvailabilityExtent => {
            let mut out = Vec::new();
            for list in &raw {
                for item in list.split(',') {
                    let v = item.trim();
                    if matches!(v, "D" | "R" | "Q" | "M" | "*") {
                        if !out.iter().any(|existing| existing == v) {
                            out.push(v.to_string());
                        }
                    } else {
                        return Err(RequestError::BadRequest(
                            "invalid value in parameter: quality".to_string(),
                        ));
                    }
                }
            }
            Ok(Some(out))
        }
        _ => Ok(None),
    }
}

fn parse_merge_param(
    service: ServiceKind,
    args: &BTreeMap<String, Vec<String>>,
) -> Result<Vec<String>, RequestError> {
    let items = get_csv_values(args, &["merge"], true);
    for item in &items {
        let valid = match service {
            ServiceKind::AvailabilityQuery => {
                matches!(item.as_str(), "samplerate" | "quality" | "overlap")
            }
            ServiceKind::AvailabilityExtent => matches!(item.as_str(), "samplerate" | "quality"),
            _ => false,
        };
        if !valid {
            return Err(RequestError::BadRequest(format!(
                "invalid value '{item}' in parameter: merge"
            )));
        }
    }
    Ok(items)
}

fn parse_order_by(
    service: ServiceKind,
    args: &BTreeMap<String, Vec<String>>,
) -> Result<Option<String>, RequestError> {
    let Some((key, val)) = get_first_value(args, &["orderby"]) else {
        return Ok(None);
    };
    let lower = val.to_ascii_lowercase();
    let valid = match service {
        ServiceKind::Event => matches!(
            lower.as_str(),
            "time" | "time-asc" | "magnitude" | "magnitude-asc"
        ),
        ServiceKind::AvailabilityQuery | ServiceKind::AvailabilityExtent => matches!(
            lower.as_str(),
            "nslc_time_quality_samplerate"
                | "latestupdate"
                | "latestupdate_desc"
                | "timespancount"
                | "timespancount_desc"
        ),
        _ => false,
    };
    if !valid {
        return Err(RequestError::BadRequest(format!(
            "invalid value in parameter: {key}"
        )));
    }
    Ok(Some(lower))
}

/// Parse an FDSN float string rejecting scientific notation (`e`/`E`), leading `+`, and whitespace
/// per FDSN Commonalities v1.2 and SeisComP `RequestOptions.FloatChars`.
pub fn parse_fdsn_float(
    param_name: &str,
    raw: &str,
    min_value: Option<f64>,
    max_value: Option<f64>,
) -> Result<f64, RequestError> {
    if raw.is_empty()
        || !raw
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b'-' || b == b'.')
    {
        return Err(RequestError::BadRequest(format!(
            "invalid characters in float parameter: {param_name} (scientific notation forbidden by spec)"
        )));
    }
    let val: f64 = raw.parse().map_err(|_| {
        RequestError::BadRequest(format!("invalid float value in parameter: {param_name}"))
    })?;
    if !val.is_finite() {
        return Err(RequestError::BadRequest(format!(
            "invalid float value in parameter: {param_name}"
        )));
    }
    if min_value.is_some_and(|min| val < min) || max_value.is_some_and(|max| val > max) {
        let min_s = min_value.map_or_else(|| "-inf".to_string(), |v| v.to_string());
        let max_s = max_value.map_or_else(|| "inf".to_string(), |v| v.to_string());
        return Err(RequestError::BadRequest(format!(
            "parameter not in domain [{min_s},{max_s}]: {param_name}"
        )));
    }
    Ok(val)
}

/// Parse an FDSN ISO 8601 UTC timestamp (`YYYY-MM-DD[THH:MM:SS[.fffffffff][Z]]`) into [`NsTime`].
pub fn parse_fdsn_datetime(raw: &str) -> Result<NsTime, RequestError> {
    if raw.is_empty() || raw.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err(RequestError::BadRequest(format!(
            "invalid date format: '{raw}'"
        )));
    }
    let no_z = raw.strip_suffix(['Z', 'z']).unwrap_or(raw);
    let (date_part, time_opt) = match no_z.split_once(['T', 't']) {
        Some((d, t)) => (d, Some(t)),
        None => (no_z, None),
    };

    // Require strict YYYY-MM-DD calendar date format (rejecting Unix epochs, slashes, ordinal commas).
    let d_bytes = date_part.as_bytes();
    if d_bytes.len() != 10
        || d_bytes[4] != b'-'
        || d_bytes[7] != b'-'
        || !d_bytes[0..4].iter().all(u8::is_ascii_digit)
        || !d_bytes[5..7].iter().all(u8::is_ascii_digit)
        || !d_bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return Err(RequestError::BadRequest(format!(
            "invalid ISO 8601 date format: '{raw}'"
        )));
    }

    if let Some(time_part) = time_opt {
        let (hms, frac_opt) = match time_part.split_once('.') {
            Some((h, f)) => (h, Some(f)),
            None => (time_part, None),
        };
        let h_bytes = hms.as_bytes();
        let valid_hms = match h_bytes.len() {
            8 => {
                h_bytes[2] == b':'
                    && h_bytes[5] == b':'
                    && h_bytes[0..2].iter().all(u8::is_ascii_digit)
                    && h_bytes[3..5].iter().all(u8::is_ascii_digit)
                    && h_bytes[6..8].iter().all(u8::is_ascii_digit)
            }
            5 => {
                h_bytes[2] == b':'
                    && h_bytes[0..2].iter().all(u8::is_ascii_digit)
                    && h_bytes[3..5].iter().all(u8::is_ascii_digit)
            }
            _ => false,
        };
        if !valid_hms {
            return Err(RequestError::BadRequest(format!(
                "invalid ISO 8601 time format: '{raw}'"
            )));
        }
        if let Some(frac) = frac_opt
            && (frac.is_empty() || frac.len() > 9 || !frac.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(RequestError::BadRequest(format!(
                "invalid ISO 8601 fractional seconds: '{raw}'"
            )));
        }
    }

    NsTime::parse_str(raw)
        .map_err(|_| RequestError::BadRequest(format!("invalid date value: '{raw}'")))
}

/// Parse an FDSN boolean value (`true`/`false`/`1`/`0`/`t`/`f`/`yes`/`no`/`y`/`n`).
pub fn parse_fdsn_bool(param_name: &str, raw: &str) -> Result<bool, RequestError> {
    match raw.to_ascii_lowercase().as_str() {
        "1" | "true" | "t" | "yes" | "y" => Ok(true),
        "0" | "false" | "f" | "no" | "n" => Ok(false),
        _ => Err(RequestError::BadRequest(format!(
            "invalid boolean value in parameter: {param_name}"
        ))),
    }
}

fn get_first_value<'a>(
    args: &'a BTreeMap<String, Vec<String>>,
    keys: &'a [&'a str],
) -> Option<(&'a str, &'a str)> {
    for key in keys {
        if let Some(values) = args.get(*key)
            && let Some(first) = values.first()
        {
            return Some((*key, first.as_str()));
        }
    }
    None
}

fn get_raw_values(args: &BTreeMap<String, Vec<String>>, keys: &[&str]) -> Vec<String> {
    let mut out = Vec::new();
    for key in keys {
        if let Some(values) = args.get(*key) {
            out.extend(values.iter().cloned());
        }
    }
    out
}

fn get_csv_values(args: &BTreeMap<String, Vec<String>>, keys: &[&str], lower: bool) -> Vec<String> {
    let mut out = Vec::new();
    for raw in get_raw_values(args, keys) {
        for item in raw.split(',') {
            let trimmed = item.trim();
            if trimmed.is_empty() {
                continue;
            }
            let val = if lower {
                trimmed.to_ascii_lowercase()
            } else {
                trimmed.to_string()
            };
            if !out.contains(&val) {
                out.push(val);
            }
        }
    }
    out
}

fn parse_int_param(
    args: &BTreeMap<String, Vec<String>>,
    keys: &[&str],
    min_value: Option<i64>,
    max_value: Option<i64>,
) -> Result<Option<i64>, RequestError> {
    let Some((key, raw)) = get_first_value(args, keys) else {
        return Ok(None);
    };
    let val: i64 = raw.parse().map_err(|_| {
        RequestError::BadRequest(format!("invalid integer value in parameter: {key}"))
    })?;
    if min_value.is_some_and(|min| val < min) || max_value.is_some_and(|max| val > max) {
        return Err(RequestError::BadRequest(format!(
            "parameter out of range: {key}"
        )));
    }
    Ok(Some(val))
}

fn parse_u64_param(
    args: &BTreeMap<String, Vec<String>>,
    keys: &[&str],
    min_value: u64,
) -> Result<Option<u64>, RequestError> {
    let Some((key, raw)) = get_first_value(args, keys) else {
        return Ok(None);
    };
    let val: u64 = raw.parse().map_err(|_| {
        RequestError::BadRequest(format!("invalid integer value in parameter: {key}"))
    })?;
    if val < min_value {
        return Err(RequestError::BadRequest(format!(
            "parameter not in domain [{min_value},inf]: {key}"
        )));
    }
    Ok(Some(val))
}

fn parse_float_param(
    args: &BTreeMap<String, Vec<String>>,
    keys: &[&str],
    min_value: Option<f64>,
    max_value: Option<f64>,
) -> Result<Option<f64>, RequestError> {
    let Some((key, raw)) = get_first_value(args, keys) else {
        return Ok(None);
    };
    parse_fdsn_float(key, raw, min_value, max_value).map(Some)
}

fn parse_bool_param(
    args: &BTreeMap<String, Vec<String>>,
    keys: &[&str],
) -> Result<Option<bool>, RequestError> {
    let Some((key, raw)) = get_first_value(args, keys) else {
        return Ok(None);
    };
    parse_fdsn_bool(key, raw).map(Some)
}

fn parse_time_param(
    args: &BTreeMap<String, Vec<String>>,
    keys: &[&str],
) -> Result<Option<NsTime>, RequestError> {
    let Some((key, raw)) = get_first_value(args, keys) else {
        return Ok(None);
    };
    parse_fdsn_datetime(raw)
        .map(Some)
        .map_err(|_| RequestError::BadRequest(format!("invalid date format in parameter: {key}")))
}

fn percent_decode(input: &str) -> Result<String, RequestError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(RequestError::BadRequest(
                        "invalid percent-encoding in query string".to_string(),
                    ));
                }
                let hi = hex_nibble(bytes[i + 1]).ok_or_else(|| {
                    RequestError::BadRequest("invalid percent-encoding in query string".to_string())
                })?;
                let lo = hex_nibble(bytes[i + 2]).ok_or_else(|| {
                    RequestError::BadRequest("invalid percent-encoding in query string".to_string())
                })?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out)
        .map_err(|_| RequestError::BadRequest("query string is not valid UTF-8".to_string()))
}

const fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATION_FORMATS: &[&str] = &["xml", "text"];
    const DATASELECT_FORMATS: &[&str] = &["miniseed", "miniseed3"];
    const EVENT_FORMATS: &[&str] = &["xml", "text", "geojson"];

    #[test]
    fn get_aliases_and_case_folding_work_across_services() {
        let ro = RequestOptions::parse_get(
            ServiceKind::Station,
            "NET=IU,GE&Sta=ANMO,B*&loc=00,--&cha=BH?&Start=2024-01-01T00:00:00Z&END=2024-01-02T00:00:00Z&minlat=-10&maxlat=20&minlon=170&maxlon=-170&nodata=404&format=text",
            STATION_FORMATS,
        )
        .expect("valid station GET");

        let ch = ro.channel.as_ref().unwrap();
        assert!(ch.match_nslc("IU", "ANMO", "00", "BHZ"));
        assert!(ch.match_nslc("GE", "BER", "", "BHN"));
        assert!(ch.match_nslc("GE", "BER", "--", "BHE"));
        assert!(!ch.match_nslc("GE", "BER", "10", "BHZ"));
        assert!(!ch.match_nslc("IU", "ANMO", "00", "LHZ"));

        let geo = ro.geo.unwrap();
        assert!(geo.contains(0.0, 175.0));
        assert!(geo.contains(0.0, -175.0));
        assert!(!geo.contains(0.0, 0.0));
        assert_eq!(ro.nodata, NoDataCode::NotFound);
        assert_eq!(ro.format, "text");

        let ev = RequestOptions::parse_get(
            ServiceKind::Event,
            "start=2024-05-01&end=2024-05-02&minmag=4.5&maxmag=8.0&magtype=Mw&lat=35.0&lon=139.0&maxradius=10.0",
            EVENT_FORMATS,
        )
        .expect("valid event GET");
        assert_eq!(ev.min_magnitude, Some(4.5));
        assert_eq!(ev.max_magnitude, Some(8.0));
        assert_eq!(ev.magnitude_type.as_deref(), Some("Mw"));
        assert!(ev.geo.unwrap().contains(35.0, 140.0));
        assert!(!ev.geo.unwrap().contains(0.0, 0.0));
    }

    #[test]
    fn float_chars_rejects_scientific_notation_and_leading_plus() {
        for bad in ["1e5", "1E-3", "+10.0", "NaN", "inf", " 10.0", "10.0 "] {
            assert!(
                parse_fdsn_float("minlat", bad, Some(-90.0), Some(90.0)).is_err(),
                "expected rejection for '{bad}'"
            );
        }
        assert_eq!(
            parse_fdsn_float("minlat", "-45.25", Some(-90.0), Some(90.0)).unwrap(),
            -45.25
        );
        assert!(parse_fdsn_float("minlat", "-91.0", Some(-90.0), Some(90.0)).is_err());
    }

    #[test]
    fn wildcard_validation_rejects_whitespace_and_unexpected_chars() {
        assert!(
            RequestOptions::parse_get(ServiceKind::Station, "net=I%20U", STATION_FORMATS).is_err()
        );
        assert!(
            RequestOptions::parse_get(ServiceKind::Station, "sta=ANMO;DROP", STATION_FORMATS)
                .is_err()
        );
        assert!(
            RequestOptions::parse_get(ServiceKind::Station, "cha=BH[ZN]", STATION_FORMATS).is_err()
        );
        // Empty location via empty value, `--`, or two spaces normalizes to `--`
        let ro_empty =
            RequestOptions::parse_get(ServiceKind::Station, "loc=", STATION_FORMATS).unwrap();
        assert_eq!(ro_empty.channel.unwrap().loc, Some(vec!["--".to_string()]));
        let ro_spaces =
            RequestOptions::parse_get(ServiceKind::Station, "loc=%20%20", STATION_FORMATS).unwrap();
        assert_eq!(ro_spaces.channel.unwrap().loc, Some(vec!["--".to_string()]));
    }

    #[test]
    fn geo_rejects_mixed_bbox_circle_and_partial_radial_without_radius() {
        // Mixed box + radial -> 400
        assert!(
            RequestOptions::parse_get(
                ServiceKind::Station,
                "minlat=0&lat=10&maxradius=5",
                STATION_FORMATS
            )
            .is_err()
        );
        // Partial radial without minradius/maxradius -> 400
        assert!(
            RequestOptions::parse_get(ServiceKind::Station, "lat=10&lon=20", STATION_FORMATS)
                .is_err()
        );
        // minlat > maxlat -> 400
        assert!(
            RequestOptions::parse_get(ServiceKind::Station, "minlat=30&maxlat=10", STATION_FORMATS)
                .is_err()
        );
        // minradius > maxradius -> 400
        assert!(
            RequestOptions::parse_get(
                ServiceKind::Station,
                "lat=0&lon=0&minradius=15&maxradius=10",
                STATION_FORMATS
            )
            .is_err()
        );
    }

    #[test]
    fn haversine_distance_and_outer_bbox_accuracy() {
        // Equator 0,0 -> 0,90 is exactly 90 degrees
        let d = haversine_distance_deg(0.0, 0.0, 0.0, 90.0);
        assert!((d - 90.0).abs() < 1e-9);
        // Antipodal points are 180 degrees
        let anti = haversine_distance_deg(10.0, 20.0, -10.0, -160.0);
        assert!((anti - 180.0).abs() < 1e-9);

        // Equator with max_radius=100 touches both poles (fixes SeisComP bug)
        let circle = GeoBCircle {
            lat: 0.0,
            lon: 0.0,
            min_radius: None,
            max_radius: Some(100.0),
        };
        let bbox = circle.outer_bbox();
        assert_eq!(bbox.min_lat, None);
        assert_eq!(bbox.max_lat, None);
        assert_eq!(bbox.min_lon, None);
        assert_eq!(bbox.max_lon, None);
    }

    #[test]
    fn post_parser_handles_5_and_6_tokens_comments_globals_and_limits() {
        let body = b"\
# Leading comment
format=miniseed3
nodata=404
quality=D

IU ANMO 00 BHZ 2024-01-01T00:00:00Z 2024-01-01T01:00:00Z
GE * -- BH? 2024-01-02T00:00:00Z
";
        let limits = LimitsConfig::default();
        let ro =
            RequestOptions::parse_post(ServiceKind::Dataselect, body, &limits, DATASELECT_FORMATS)
                .expect("valid POST");
        assert_eq!(ro.format, "miniseed3");
        assert_eq!(ro.nodata, NoDataCode::NotFound);
        assert_eq!(ro.quality, Some(vec!["D".to_string()]));
        assert_eq!(ro.streams.len(), 2);
        assert!(ro.streams[0].end.is_some());
        assert!(ro.streams[1].end.is_none());
        assert!(ro.streams[1].channel.match_loc(""));

        // GET-only window params rejected in POST
        for forbidden in ["startbefore", "startafter", "endbefore", "endafter"] {
            let bad =
                format!("{forbidden}=2024-01-01T00:00:00Z\nIU ANMO 00 BHZ 2024-01-01T00:00:00Z\n");
            let err = RequestOptions::parse_post(
                ServiceKind::Station,
                bad.as_bytes(),
                &limits,
                STATION_FORMATS,
            )
            .unwrap_err();
            assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);
        }

        // Invalid date in stream line returns 400 (never 500/panic)
        let bad_date = b"IU ANMO 00 BHZ not-a-date 2024-01-01T01:00:00Z\n";
        let err = RequestOptions::parse_post(
            ServiceKind::Dataselect,
            bad_date,
            &limits,
            DATASELECT_FORMATS,
        )
        .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);

        // Enforce max_post_body_bytes -> 413
        let tiny_body_limits = LimitsConfig {
            max_post_body_bytes: 16,
            ..LimitsConfig::default()
        };
        let err = RequestOptions::parse_post(
            ServiceKind::Dataselect,
            body,
            &tiny_body_limits,
            DATASELECT_FORMATS,
        )
        .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::PAYLOAD_TOO_LARGE);

        // Enforce dataselect_max_post_lines -> 413
        let tiny_line_limits = LimitsConfig {
            dataselect_max_post_lines: 1,
            ..LimitsConfig::default()
        };
        let err = RequestOptions::parse_post(
            ServiceKind::Dataselect,
            body,
            &tiny_line_limits,
            DATASELECT_FORMATS,
        )
        .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[test]
    fn time_filter_matches_overlap_and_strict_window_bounds() {
        let t1 = parse_fdsn_datetime("2024-01-01T00:00:00Z").unwrap();
        let t2 = parse_fdsn_datetime("2024-06-01T00:00:00Z").unwrap();
        let t3 = parse_fdsn_datetime("2024-12-01T00:00:00Z").unwrap();

        let tf = TimeFilter {
            start: Some(t2),
            end: Some(t3),
            start_before: Some(t2),
            start_after: None,
            end_before: Some(t3),
            end_after: None,
        };
        // Closed epoch [t1, t2] overlaps [t2, t3], starts < t2, ends < t3 -> true
        assert!(tf.match_epoch(t1, Some(t2)));
        // Open epoch [t1, None] fails end_before -> false
        assert!(!tf.match_epoch(t1, None));
        // Epoch starting at t2 fails strict start_before -> false
        assert!(!tf.match_epoch(t2, Some(t2)));
    }
}
