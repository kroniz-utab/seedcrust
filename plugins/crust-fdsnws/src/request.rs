use std::collections::{BTreeMap, HashSet};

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
    let mut out: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    for channel in channels {
        let codes = getter(channel?).filter(|codes| !codes.is_empty())?;
        for code in codes {
            if code.contains(['*', '?']) {
                return None;
            }
            if seen.insert(code.clone()) {
                out.push(code.clone());
            }
        }
    }
    Some(out)
}

/// Match `value` against a list of validated FDSN wildcard patterns (`*`, `?`, and `--` for empty
/// location codes when `test_empty` is `true`).
pub fn match_glob_list(value: &str, patterns: Option<&[String]>, test_empty: bool) -> bool {
    let Some(patterns) = patterns.filter(|p| !p.is_empty()) else {
        return true;
    };
    let blank = test_empty && (value.is_empty() || value == "--");
    let value = if blank { "" } else { value };
    patterns
        .iter()
        .any(|p| (blank && p == "--") || glob_match(value, p))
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
    /// Open-ended epochs (`epoch_end == None`)
    /// always satisfy `starttime` and `endafter`, and are excluded by `endbefore`.
    pub fn match_epoch(&self, epoch_start: NsTime, epoch_end: Option<NsTime>) -> bool {
        // A missing epoch end means "lasts forever".
        let ends = |test: &dyn Fn(NsTime) -> bool| epoch_end.is_none_or(test);
        self.start.is_none_or(|t| ends(&|end| end >= t))
            && self.end.is_none_or(|t| epoch_start <= t)
            && self.start_before.is_none_or(|t| epoch_start < t)
            && self.start_after.is_none_or(|t| epoch_start > t)
            && self
                .end_before
                .is_none_or(|t| epoch_end.is_some_and(|end| end < t))
            && self.end_after.is_none_or(|t| ends(&|end| end > t))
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
        let above = |min: Option<f64>, v: f64| min.is_none_or(|m| v >= m);
        let below = |max: Option<f64>, v: f64| max.is_none_or(|m| v <= m);
        let lon_ok = if self.crosses_antimeridian() {
            above(self.min_lon, lon) || below(self.max_lon, lon)
        } else {
            above(self.min_lon, lon) && below(self.max_lon, lon)
        };
        above(self.min_lat, lat) && below(self.max_lat, lat) && lon_ok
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
        let d = haversine_distance_deg(self.lat, self.lon, lat, lon);
        self.min_radius.is_none_or(|r| d >= r) && self.max_radius.is_none_or(|r| d <= r)
    }

    /// Compute a conservative outer [`GeoBBox`] enclosing this circle for SQL spatial pre-filtering.
    pub fn outer_bbox(&self) -> GeoBBox {
        // Slack so that rounding never drops a point on the rim.
        const SLACK: f64 = 1e-9;
        let Some(radius) = self.max_radius.filter(|r| *r < 180.0) else {
            return GeoBBox::default();
        };
        let radius = radius + SLACK;
        let min_lat = Some(self.lat - radius).filter(|v| *v > -90.0);
        let max_lat = Some(self.lat + radius).filter(|v| *v < 90.0);
        let mut bbox = GeoBBox {
            min_lat,
            max_lat,
            ..GeoBBox::default()
        };
        if min_lat.is_some() && max_lat.is_some() {
            // The meridian tangent to the circle meets the radius at a right angle, so
            // sin(half width) = sin(radius) / cos(center latitude).
            let ratio = radius.to_radians().sin() / self.lat.to_radians().cos();
            let half = ratio.min(1.0).asin().to_degrees() + SLACK;
            // +180 and -180 are one meridian: wrapping on equality keeps both inside.
            let wrap = |lon: f64| match lon {
                l if l >= 180.0 => l - 360.0,
                l if l <= -180.0 => l + 360.0,
                l => l,
            };
            bbox.min_lon = Some(wrap(self.lon - half));
            bbox.max_lon = Some(wrap(self.lon + half));
        }
        bbox
    }
}

/// Spherical great-circle angular distance in degrees (`[0.0, 180.0]`), numerically accurate
/// from coincident points (`0.0`) through exact antipodes (`180.0`).
pub fn haversine_distance_deg(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    // The atan2 form stays accurate for coincident and antipodal points.
    let (sin1, cos1) = lat1.to_radians().sin_cos();
    let (sin2, cos2) = lat2.to_radians().sin_cos();
    let (sin_dlon, cos_dlon) = (lon2 - lon1).to_radians().sin_cos();
    let y = (cos2 * sin_dlon).hypot(cos1 * sin2 - sin1 * cos2 * cos_dlon);
    let x = sin1 * sin2 + cos1 * cos2 * cos_dlon;
    y.atan2(x).to_degrees()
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

impl RequestOptions {
    /// Parse an HTTP GET query string (without leading `?`) for `service`.
    pub fn parse_get(
        service: ServiceKind,
        raw_query: &str,
        allowed_formats: &[&str],
    ) -> Result<Self, RequestError> {
        let mut params = Params::default();
        for pair in raw_query.split('&').filter(|p| !p.is_empty()) {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let name = percent_decode(name)?;
            let (param, long) = Param::find(service, &name)
                .ok_or_else(|| bad(format!("unknown parameter '{name}'")))?;
            params.add(
                service,
                allowed_formats,
                param,
                long,
                percent_decode(value)?,
            )?;
        }
        params.build(service, allowed_formats)
    }

    /// Parse an HTTP POST `text/plain` body for `service` enforcing `limits`.
    pub fn parse_post(
        service: ServiceKind,
        body: &[u8],
        limits: &LimitsConfig,
        allowed_formats: &[&str],
    ) -> Result<Self, RequestError> {
        if service == ServiceKind::Event {
            return Err(bad("POST is not supported by the event service"));
        }
        if body.len() > limits.max_post_body_bytes {
            return Err(RequestError::PayloadTooLarge(format!(
                "POST body exceeds {} bytes",
                limits.max_post_body_bytes
            )));
        }
        let text = std::str::from_utf8(body).map_err(|_| bad("POST body is not valid UTF-8"))?;
        let mut params = Params::default();
        let mut streams = Vec::new();
        for (index, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let at = |msg: String| bad(format!("line {}: {msg}", index + 1));
            if let Some((name, value)) = line.split_once('=') {
                let name = name.trim();
                let (param, long) = Param::find(service, name)
                    .filter(|(p, _)| p.allowed_in_post())
                    .ok_or_else(|| at(format!("parameter '{name}' is not allowed")))?;
                params
                    .add(
                        service,
                        allowed_formats,
                        param,
                        long,
                        value.trim().to_string(),
                    )
                    .map_err(|e| at(e.to_string()))?;
            } else {
                if streams.len() >= limits.dataselect_max_post_lines {
                    return Err(RequestError::PayloadTooLarge(format!(
                        "line {}: more than {} selection lines",
                        index + 1,
                        limits.dataselect_max_post_lines
                    )));
                }
                streams.push(parse_stream_line(line).map_err(|e| at(e.to_string()))?);
            }
        }
        if streams.is_empty() {
            return Err(bad("POST body has no selection line"));
        }
        let mut options = params.build(service, allowed_formats)?;
        options.streams = streams;
        Ok(options)
    }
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
    for item in raw_lists.iter().flat_map(|list| list.split(',')) {
        if allow_empty && matches!(item, "" | "--" | "  ") {
            out.push("--".to_string());
            continue;
        }
        let valid = |c: char| {
            c.is_ascii_alphanumeric()
                || matches!(c, '*' | '?')
                || (use_ext_chars && matches!(c, '-' | '_' | '+'))
        };
        if item.is_empty() || !item.chars().all(valid) {
            return Err(bad(format!("invalid {param_name} value '{item}'")));
        }
        out.push(item.to_string());
    }
    Ok(out)
}

/// Parse an FDSN float string rejecting scientific notation (`e`/`E`), leading `+`, and whitespace
/// per FDSN Commonalities v1.2.
pub fn parse_fdsn_float(
    param_name: &str,
    raw: &str,
    min_value: Option<f64>,
    max_value: Option<f64>,
) -> Result<f64, RequestError> {
    let digits = raw.strip_prefix('-').unwrap_or(raw);
    let plain = digits.chars().all(|c| c.is_ascii_digit() || c == '.');
    let value = raw
        .parse::<f64>()
        .ok()
        .filter(|v| plain && v.is_finite())
        .ok_or_else(|| bad(format!("{param_name}: '{raw}' is not a decimal number")))?;
    if min_value.is_some_and(|min| value < min) || max_value.is_some_and(|max| value > max) {
        return Err(bad(format!("{param_name}: {raw} is out of range")));
    }
    Ok(value)
}

/// Parse an FDSN ISO 8601 UTC timestamp (`YYYY-MM-DD[THH:MM:SS[.fffffffff][Z]]`) into [`NsTime`].
pub fn parse_fdsn_datetime(raw: &str) -> Result<NsTime, RequestError> {
    let invalid = || bad(format!("invalid time '{raw}'"));
    let text = raw.strip_suffix(['Z', 'z']).unwrap_or(raw);
    let (whole, fraction) = match text.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (text, None),
    };
    // `d` stands for a digit; every other character is literal.
    let shaped = ["dddd-dd-dd", "dddd-dd-ddTdd:dd", "dddd-dd-ddTdd:dd:dd"]
        .iter()
        .any(|shape| {
            shape.len() == whole.len()
                && shape.bytes().zip(whole.bytes()).all(|(s, c)| {
                    if s == b'd' {
                        c.is_ascii_digit()
                    } else {
                        c.eq_ignore_ascii_case(&s)
                    }
                })
        });
    let fraction_ok = fraction.is_none_or(|f| {
        whole.len() == 19 && (1..=9).contains(&f.len()) && f.bytes().all(|c| c.is_ascii_digit())
    });
    if !shaped || !fraction_ok {
        return Err(invalid());
    }
    let mut fields = whole
        .split(['-', 'T', 't', ':'])
        .map(|f| f.parse::<u16>().unwrap_or(0));
    let year = i32::from(fields.next().unwrap_or(0));
    let [month, day, hour, minute, second] =
        [(); 5].map(|()| u8::try_from(fields.next().unwrap_or(0)).unwrap_or(u8::MAX));
    let nanos = format!("{:0<9}", fraction.unwrap_or(""))
        .parse()
        .map_err(|_| invalid())?;
    // `from_ymd_hms_ns` covers less than `NsTime` holds. The calendar repeats every 400 years,
    // so convert in a year that fits and shift. A date beyond what `NsTime` holds (2500 is usual
    // for "no end") becomes the nearest time that it can.
    let shadow = 1700 + (year - 1700).rem_euclid(400);
    let time = NsTime::from_ymd_hms_ns(shadow, month, day, hour, minute, second, nanos)
        .map_err(|_| invalid())?;
    const NANOS_PER_400_YEARS: i128 = 146_097 * 86_400 * 1_000_000_000;
    let shifted =
        i128::from(time.as_nanos()) + i128::from((year - shadow) / 400) * NANOS_PER_400_YEARS;
    let held = shifted.clamp(i64::MIN.into(), i64::MAX.into());
    Ok(NsTime(i64::try_from(held).map_err(|_| invalid())?))
}

/// Parse an FDSN boolean value (`true`/`false`/`1`/`0`/`t`/`f`/`yes`/`no`/`y`/`n`).
pub fn parse_fdsn_bool(param_name: &str, raw: &str) -> Result<bool, RequestError> {
    match raw.to_ascii_lowercase().as_str() {
        "true" | "1" | "t" | "yes" | "y" => Ok(true),
        "false" | "0" | "f" | "no" | "n" => Ok(false),
        _ => Err(bad(format!("{param_name}: '{raw}' is not a boolean"))),
    }
}

fn bad(message: impl Into<String>) -> RequestError {
    RequestError::BadRequest(message.into())
}

const DS: u8 = 1;
const ST: u8 = 2;
const EV: u8 = 4;
const AQ: u8 = 8;
const AE: u8 = 16;
const ALL: u8 = DS | ST | EV | AQ | AE;
const STREAMS: u8 = DS | ST | AQ | AE;
const GEO: u8 = ST | EV;
const AVAIL: u8 = AQ | AE;

/// One accepted parameter: canonical name first, then aliases.
#[derive(Debug)]
struct Param {
    names: &'static [&'static str],
    services: u8,
}

macro_rules! params {
    ($($services:expr => [$($name:literal),+];)+) => {
        const PARAMS: &[Param] = &[$(Param { names: &[$($name),+], services: $services }),+];
    };
}

params! {
    ALL => ["starttime", "start"];
    ALL => ["endtime", "end"];
    ST => ["startbefore"];
    ST => ["startafter"];
    ST => ["endbefore"];
    ST => ["endafter"];
    STREAMS => ["network", "net"];
    STREAMS => ["station", "sta"];
    STREAMS => ["location", "loc"];
    STREAMS => ["channel", "cha"];
    ALL => ["nodata"];
    ALL => ["format"];
    DS | AVAIL => ["quality"];
    DS => ["minimumlength"];
    DS => ["longestonly"];
    AVAIL => ["merge"];
    AVAIL => ["orderby"];
    AVAIL => ["limit"];
    AVAIL | ST => ["includerestricted"];
    AQ => ["show"];
    AQ => ["mergegaps"];
    AQ => ["excludetoolarge"];
    GEO => ["minlatitude", "minlat"];
    GEO => ["maxlatitude", "maxlat"];
    GEO => ["minlongitude", "minlon"];
    GEO => ["maxlongitude", "maxlon"];
    GEO => ["latitude", "lat"];
    GEO => ["longitude", "lon"];
    GEO => ["minradius"];
    GEO => ["maxradius"];
    GEO => ["updatedafter"];
    GEO => ["formatted"];
    ST => ["level"];
    ST => ["includeavailability"];
    ST => ["matchtimeseries"];
    EV => ["mindepth"];
    EV => ["maxdepth"];
    EV => ["minmagnitude", "minmag"];
    EV => ["maxmagnitude", "maxmag"];
    EV => ["magnitudetype", "magtype"];
    EV => ["eventtype"];
    EV => ["includeallorigins", "allorigins"];
    EV => ["includeallmagnitudes", "allmagnitudes", "allmags"];
    EV => ["includearrivals", "allarrivals"];
    EV => ["eventid"];
    EV => ["limit"];
    EV => ["offset"];
    EV => ["orderby"];
    EV => ["contributor"];
    EV => ["catalog"];
}

impl Param {
    /// The parameter `name` of `service`, and whether `name` is the long form.
    fn find(service: ServiceKind, name: &str) -> Option<(&'static Param, bool)> {
        let bit = match service {
            ServiceKind::Dataselect => DS,
            ServiceKind::Station => ST,
            ServiceKind::Event => EV,
            ServiceKind::AvailabilityQuery => AQ,
            ServiceKind::AvailabilityExtent => AE,
        };
        let name = name.to_ascii_lowercase();
        PARAMS
            .iter()
            .filter(|p| p.services & bit != 0)
            .find_map(|p| {
                let at = p.names.iter().position(|n| *n == name)?;
                Some((p, at == 0))
            })
    }

    fn allowed_in_post(&self) -> bool {
        !matches!(
            self.names[0],
            "starttime"
                | "endtime"
                | "startbefore"
                | "startafter"
                | "endbefore"
                | "endafter"
                | "network"
                | "station"
                | "location"
                | "channel"
        )
    }
}

/// Raw values by canonical name, long-name and alias spellings apart.
#[derive(Default)]
struct Params {
    long: BTreeMap<&'static str, Vec<String>>,
    alias: BTreeMap<&'static str, Vec<String>>,
}

impl Params {
    /// Validate `value` on its own, then collect it. Rules over several parameters wait for `build`.
    fn add(
        &mut self,
        service: ServiceKind,
        formats: &[&str],
        param: &Param,
        long: bool,
        value: String,
    ) -> Result<(), RequestError> {
        let name = param.names[0];
        let mut alone = Params::default();
        alone.long.insert(name, vec![value]);
        // A circle is only complete with its radius, which may come later.
        if matches!(name, "latitude" | "longitude") {
            alone.long.insert("maxradius", vec!["180".to_string()]);
        }
        let checked = alone.build(service, formats)?;
        let map = if long {
            &mut self.long
        } else {
            &mut self.alias
        };
        let stored = map.entry(name).or_default();
        // These two have a handful of valid values: keep each once, however often it is sent.
        let items = match name {
            "merge" => Some(checked.merge),
            "quality" if checked.service != ServiceKind::Dataselect => checked.quality,
            _ => None,
        };
        match items {
            Some(items) => {
                for item in items {
                    if !stored.contains(&item) {
                        stored.push(item);
                    }
                }
            }
            None => stored.extend(alone.long.remove(name).unwrap_or_default()),
        }
        Ok(())
    }

    /// Values of a scalar parameter: the long name wins over an alias.
    fn all(&self, name: &str) -> &[String] {
        self.long
            .get(name)
            .or_else(|| self.alias.get(name))
            .map_or(&[], Vec::as_slice)
    }

    /// Values of a repeatable parameter: all spellings count.
    fn combined(&self, name: &str) -> impl Iterator<Item = &String> {
        [&self.long, &self.alias]
            .into_iter()
            .filter_map(move |map| map.get(name))
            .flatten()
    }

    fn first(&self, name: &str) -> Option<&str> {
        self.all(name).first().map(String::as_str)
    }

    fn flag(&self, name: &str) -> Result<Option<bool>, RequestError> {
        self.first(name)
            .map(|v| parse_fdsn_bool(name, v))
            .transpose()
    }

    fn float(&self, name: &str, min: f64, max: f64) -> Result<Option<f64>, RequestError> {
        self.first(name)
            .map(|v| parse_fdsn_float(name, v, Some(min), Some(max)))
            .transpose()
    }

    fn time(&self, name: &str) -> Result<Option<NsTime>, RequestError> {
        self.first(name)
            .map(|v| parse_fdsn_datetime(v).map_err(|e| bad(format!("{name}: {e}"))))
            .transpose()
    }

    fn positive(&self, name: &str) -> Result<Option<u64>, RequestError> {
        self.first(name)
            .map(|v| {
                // A literal `+` in a query string arrives decoded as a space.
                let digits = v.strip_prefix(['+', ' ']).unwrap_or(v);
                digits
                    .parse()
                    .ok()
                    .filter(|n| *n >= 1 && digits.bytes().all(|c| c.is_ascii_digit()))
                    .ok_or_else(|| bad(format!("{name}: '{v}' is not a positive integer")))
            })
            .transpose()
    }

    fn choice(&self, name: &str, allowed: &[&str]) -> Result<Option<String>, RequestError> {
        self.first(name)
            .map(|v| one_of(name, v, allowed))
            .transpose()
    }

    /// Items of the comma lists of all occurrences, without surrounding space.
    fn items(&self, name: &str) -> impl Iterator<Item = &str> {
        self.combined(name)
            .flat_map(|v| v.split(','))
            .map(str::trim)
    }

    fn channel(&self) -> Result<Option<ChannelFilter>, RequestError> {
        let field = |name: &str| {
            let raw: Vec<String> = self.combined(name).cloned().collect();
            if raw.is_empty() {
                return Ok(None);
            }
            parse_channel_items(&raw, name, name == "location", name == "network").map(Some)
        };
        let filter = ChannelFilter {
            net: field("network")?,
            sta: field("station")?,
            loc: field("location")?,
            cha: field("channel")?,
        };
        Ok(Some(filter).filter(|f| !f.is_empty()))
    }

    fn geo(&self) -> Result<Option<GeoFilter>, RequestError> {
        let min_lat = self.float("minlatitude", -90.0, 90.0)?;
        let max_lat = self.float("maxlatitude", -90.0, 90.0)?;
        let min_lon = self.float("minlongitude", -180.0, 180.0)?;
        let max_lon = self.float("maxlongitude", -180.0, 180.0)?;
        let lat = self.float("latitude", -90.0, 90.0)?;
        let lon = self.float("longitude", -180.0, 180.0)?;
        let min_radius = self.float("minradius", 0.0, 180.0)?;
        let max_radius = self.float("maxradius", 0.0, 180.0)?;

        let boxed = [min_lat, max_lat, min_lon, max_lon]
            .iter()
            .any(Option::is_some);
        let circle = [lat, lon, min_radius, max_radius]
            .iter()
            .any(Option::is_some);
        if boxed && circle {
            return Err(bad("box and circle parameters cannot be combined"));
        }
        if boxed {
            ordered("minlatitude", min_lat, "maxlatitude", max_lat)?;
            return Ok(Some(GeoFilter::BBox(GeoBBox {
                min_lat,
                max_lat,
                min_lon,
                max_lon,
            })));
        }
        if !circle {
            return Ok(None);
        }
        if min_radius.is_none() && max_radius.is_none() {
            return Err(bad("latitude/longitude need minradius or maxradius"));
        }
        ordered("minradius", min_radius, "maxradius", max_radius)?;
        Ok(Some(GeoFilter::BCircle(GeoBCircle {
            lat: lat.unwrap_or(0.0),
            lon: lon.unwrap_or(0.0),
            min_radius,
            max_radius,
        })))
    }

    fn build(
        &self,
        service: ServiceKind,
        allowed_formats: &[&str],
    ) -> Result<RequestOptions, RequestError> {
        let availability = matches!(
            service,
            ServiceKind::AvailabilityQuery | ServiceKind::AvailabilityExtent
        );
        let time = TimeFilter {
            start: self.time("starttime")?,
            end: self.time("endtime")?,
            start_before: self.time("startbefore")?,
            start_after: self.time("startafter")?,
            end_before: self.time("endbefore")?,
            end_after: self.time("endafter")?,
        };
        let nodata = match self.first("nodata") {
            None | Some("204") => NoDataCode::NoContent,
            Some("404") => NoDataCode::NotFound,
            Some(v) => return Err(bad(format!("nodata: '{v}' is not 204 or 404"))),
        };
        let format = self.choice("format", allowed_formats)?;

        let quality = if self.all("quality").is_empty() {
            None
        } else if availability {
            let allowed = ["D", "R", "Q", "M", "*"];
            Some(distinct("quality", self.items("quality"), &allowed)?)
        } else {
            let first = self.first("quality").into_iter();
            Some(distinct("quality", first, &["D", "R", "Q", "M", "B"])?)
        };

        let merge_values: &[&str] = if service == ServiceKind::AvailabilityQuery {
            &["samplerate", "quality", "overlap"]
        } else {
            &["samplerate", "quality"]
        };
        let merge_items = self.items("merge").filter(|v| !v.is_empty());
        let merge = distinct("merge", merge_items, merge_values)?;

        let order_values: &[&str] = if availability {
            &[
                "nslc_time_quality_samplerate",
                "latestupdate",
                "latestupdate_desc",
                "timespancount",
                "timespancount_desc",
            ]
        } else {
            &["time", "time-asc", "magnitude", "magnitude-asc"]
        };

        let level = match self.first("level") {
            None => None,
            Some(v) => Some(
                match v.to_ascii_lowercase().as_str() {
                    "network" | "net" => "network",
                    "station" | "sta" => "station",
                    "channel" | "cha" | "chan" => "channel",
                    "response" | "res" | "resp" => "response",
                    _ => return Err(bad(format!("invalid level '{v}'"))),
                }
                .to_string(),
            ),
        };
        if level.as_deref() == Some("response") && format.as_deref() == Some("text") {
            return Err(bad("level=response is not available with format=text"));
        }

        let min_depth = self.float("mindepth", f64::MIN, f64::MAX)?;
        let max_depth = self.float("maxdepth", f64::MIN, f64::MAX)?;
        ordered("mindepth", min_depth, "maxdepth", max_depth)?;
        let min_magnitude = self.float("minmagnitude", f64::MIN, f64::MAX)?;
        let max_magnitude = self.float("maxmagnitude", f64::MIN, f64::MAX)?;
        ordered("minmagnitude", min_magnitude, "maxmagnitude", max_magnitude)?;

        let mut seen = HashSet::new();
        let event_types = self
            .items("eventtype")
            .map(str::to_ascii_lowercase)
            .filter(|t| !t.is_empty() && seen.insert(t.clone()))
            .collect();
        // Identifiers may contain commas, so only repeated parameters combine them. An empty
        // value is a filter for the empty value.
        let values = |name: &str| self.combined(name).cloned().collect::<Vec<_>>();

        let options = RequestOptions {
            service,
            channel: self.channel()?,
            time: Some(time).filter(|t| !t.is_empty()),
            geo: self.geo()?,
            streams: Vec::new(),
            nodata,
            format_explicit: format.is_some(),
            format: format.unwrap_or_else(|| {
                allowed_formats
                    .first()
                    .copied()
                    .unwrap_or_default()
                    .to_string()
            }),
            quality,
            minimum_length: self.float("minimumlength", 0.0, f64::MAX)?,
            longest_only: self.flag("longestonly")?,
            merge,
            merge_gaps: self.float("mergegaps", 0.0, f64::MAX)?,
            show: self.choice("show", &["latestupdate"])?,
            exclude_too_large: self.flag("excludetoolarge")?,
            level,
            include_restricted: self.flag("includerestricted")?,
            include_availability: self.flag("includeavailability")?,
            match_timeseries: self.flag("matchtimeseries")?,
            formatted: self.flag("formatted")?,
            updated_after: self.time("updatedafter")?,
            min_depth,
            max_depth,
            min_magnitude,
            max_magnitude,
            magnitude_type: self.first("magnitudetype").map(str::to_string),
            event_types,
            event_ids: values("eventid"),
            include_all_origins: self.flag("includeallorigins")?,
            include_all_magnitudes: self.flag("includeallmagnitudes")?,
            include_arrivals: self.flag("includearrivals")?,
            limit: self.positive("limit")?,
            offset: self.positive("offset")?,
            order_by: self.choice("orderby", order_values)?,
            contributors: values("contributor"),
            catalogs: values("catalog"),
        };

        if !self.all("eventid").is_empty() {
            let exclusive = [
                "starttime",
                "endtime",
                "minlatitude",
                "maxlatitude",
                "minlongitude",
                "maxlongitude",
                "latitude",
                "longitude",
                "minradius",
                "maxradius",
                "mindepth",
                "maxdepth",
                "minmagnitude",
                "maxmagnitude",
                "magnitudetype",
                "eventtype",
                "limit",
                "offset",
                "orderby",
                "contributor",
                "catalog",
                "updatedafter",
            ];
            if let Some(other) = exclusive.iter().find(|n| !self.all(n).is_empty()) {
                return Err(bad(format!("eventid cannot be combined with {other}")));
            }
        }
        Ok(options)
    }
}

/// The `allowed` entries named by `items`, each once. Stops at the first invalid item.
fn distinct<'a>(
    name: &str,
    items: impl Iterator<Item = &'a str>,
    allowed: &[&str],
) -> Result<Vec<String>, RequestError> {
    let mut out = Vec::new();
    for item in items {
        let item = one_of(name, item, allowed)?;
        if !out.contains(&item) {
            out.push(item);
        }
    }
    Ok(out)
}

/// The entry of `allowed` equal to `value` in any case.
fn one_of(name: &str, value: &str, allowed: &[&str]) -> Result<String, RequestError> {
    allowed
        .iter()
        .find(|a| a.eq_ignore_ascii_case(value))
        .map(|a| (*a).to_string())
        .ok_or_else(|| bad(format!("invalid {name} value '{value}'")))
}

fn ordered(
    min_name: &str,
    min: Option<f64>,
    max_name: &str,
    max: Option<f64>,
) -> Result<(), RequestError> {
    match (min, max) {
        (Some(min), Some(max)) if min > max => {
            Err(bad(format!("{min_name} must not exceed {max_name}")))
        }
        _ => Ok(()),
    }
}

/// `%XX` and `+` decoding of one query component.
fn percent_decode(raw: &str) -> Result<String, RequestError> {
    let invalid = || bad(format!("invalid URL encoding in '{raw}'"));
    let mut bytes = raw.bytes();
    let mut out = Vec::with_capacity(raw.len());
    while let Some(byte) = bytes.next() {
        out.push(match byte {
            b'+' => b' ',
            b'%' => {
                let mut hex = || {
                    bytes
                        .next()
                        .and_then(|c| char::from(c).to_digit(16))
                        .and_then(|d| u8::try_from(d).ok())
                        .ok_or_else(invalid)
                };
                hex()? * 16 + hex()?
            }
            other => other,
        });
    }
    String::from_utf8(out).map_err(|_| invalid())
}

fn parse_stream_line(line: &str) -> Result<PostStreamSelection, RequestError> {
    let fields: Vec<&str> = line.split_whitespace().collect();
    let (net, sta, loc, cha, start, end) = match fields[..] {
        [net, sta, loc, cha, start] => (net, sta, loc, cha, start, None),
        [net, sta, loc, cha, start, end] => (net, sta, loc, cha, start, Some(end)),
        _ => return Err(bad("expected NET STA LOC CHA START [END]")),
    };
    let items = |value: &str, name: &str| {
        parse_channel_items(
            &[value.to_string()],
            name,
            name == "location",
            name == "network",
        )
        .map(Some)
    };
    Ok(PostStreamSelection {
        channel: ChannelFilter {
            net: items(net, "network")?,
            sta: items(sta, "station")?,
            loc: items(loc, "location")?,
            cha: items(cha, "channel")?,
        },
        start: parse_fdsn_datetime(start)?,
        end: end.map(parse_fdsn_datetime).transpose()?,
    })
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

        // Equator with max_radius=100 touches both poles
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

    fn station(query: &str) -> Result<RequestOptions, RequestError> {
        RequestOptions::parse_get(ServiceKind::Station, query, STATION_FORMATS)
    }

    fn event(query: &str) -> Result<RequestOptions, RequestError> {
        RequestOptions::parse_get(ServiceKind::Event, query, EVENT_FORMATS)
    }

    #[test]
    fn get_decoding_names_repeats_and_choices() {
        let ro = station("N%65T=AA&net=BB&network=CC&network=DD&&Level=chan&nodata=404&nodata=204")
            .unwrap();
        // repeated and aliased list values combine
        assert_eq!(ro.channel.unwrap().net.unwrap(), ["CC", "DD", "AA", "BB"]);
        assert_eq!(ro.level.as_deref(), Some("channel"));
        assert_eq!(ro.nodata, NoDataCode::NotFound);
        assert_eq!((ro.format.as_str(), ro.format_explicit), ("xml", false));
        assert!(station("format=TEXT").unwrap().format_explicit);
        assert!(station("net=X-1_+%2B").is_err());
        assert_eq!(
            station("net=X-1_%2B")
                .unwrap()
                .channel
                .unwrap()
                .net
                .unwrap(),
            ["X-1_+"]
        );
        for bad in [
            "net=%",
            "net=%4",
            "net=%zz",
            "net=%FF",
            "nope=1",
            "net",
            "net=AA,",
            "sta=A-B",
            "nodata=500",
            "format=csv",
            "level=all",
            "level=response&format=text",
            "quality=D",
            "start=",
            "formatted=maybe",
            "maxradius=181",
        ] {
            assert!(station(bad).is_err(), "{bad}");
        }
        for (raw, value) in [
            ("TRUE", true),
            ("t", true),
            ("Y", true),
            ("0", false),
            ("No", false),
        ] {
            assert_eq!(parse_fdsn_bool("x", raw), Ok(value), "{raw}");
        }
        assert!(station("").unwrap().time.is_none());
    }

    #[test]
    fn times_accept_only_the_fdsn_forms() {
        let base = NsTime::from_ymd_hms_ns(2024, 2, 29, 12, 30, 0, 0).unwrap();
        for ok in [
            "2024-02-29T12:30",
            "2024-02-29T12:30:00Z",
            "2024-02-29T12:30:00.000000000",
        ] {
            assert_eq!(parse_fdsn_datetime(ok), Ok(base), "{ok}");
        }
        assert!(parse_fdsn_datetime("2024-02-29").is_ok());
        // Everything `NsTime` holds is exact; beyond that the nearest time, still checked.
        let time = |raw| parse_fdsn_datetime(raw).unwrap().as_nanos();
        assert_eq!(time("2262-04-11T23:47:16.854775807"), i64::MAX);
        assert_eq!(time("2262-04-11T23:47:16.854775806"), i64::MAX - 1);
        assert_eq!(time("1677-09-21T00:12:43.145224192"), i64::MIN);
        assert_eq!(time("1677-09-21T00:12:43.145224193"), i64::MIN + 1);
        assert_eq!(time("2262-01-01") - time("2261-12-31"), 86_400_000_000_000);
        assert_eq!(time("1678-01-01") - time("1677-12-31"), 86_400_000_000_000);
        for far in ["2262-04-12", "2500-12-31T23:59:59", "9999-12-31"] {
            assert_eq!(time(far), i64::MAX, "{far}");
        }
        assert_eq!(time("0000-01-01"), i64::MIN);
        assert!(parse_fdsn_datetime("2500-02-29").is_err());
        assert!(parse_fdsn_datetime("1600-13-01").is_err());
        assert_eq!(parse_fdsn_datetime("2024-02-29t12:30z"), Ok(base));
        for bad in [
            "2023-02-29",
            "2024-13-01",
            "2024-01-01T24:00",
            "2024-01-01T10:60",
            "2024-01-01T10",
            "2024-001",
            "2024/01/01",
            "1700000000",
            " 2024-01-01",
            "2024-01-01 ",
            "2024-01-01T00:00.5",
            "2024-01-01T00:00:00.",
            "2024-01-01T00:00:00.0000000001",
            "2024-01-01x00:00",
            "2024-1-01",
            "",
        ] {
            assert!(parse_fdsn_datetime(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn service_rules() {
        let avail = |q| RequestOptions::parse_get(ServiceKind::AvailabilityQuery, q, &["text"]);
        let ro = avail("quality=d,*&quality=M&merge=Quality,overlap&show=LatestUpdate").unwrap();
        assert_eq!(ro.quality.unwrap(), ["D", "*", "M"]);
        assert_eq!(ro.merge, ["quality", "overlap"]);
        assert_eq!(ro.show.as_deref(), Some("latestupdate"));
        for bad in [
            "quality=B",
            "merge=gap",
            "mergegaps=-1",
            "show=x",
            "orderby=time",
            "limit=0",
        ] {
            assert!(avail(bad).is_err(), "{bad}");
        }
        for bad in [
            "merge=overlap",
            "mergegaps=1",
            "show=latestupdate",
            "excludetoolarge=true",
        ] {
            let got = RequestOptions::parse_get(ServiceKind::AvailabilityExtent, bad, &["text"]);
            assert!(got.is_err(), "{bad}");
        }

        let ro =
            event("eventtype=Earthquake,unknown&eventtype=earthquake&allmags=1&orderby=TIME-ASC")
                .unwrap();
        assert_eq!(ro.event_types, ["earthquake", "unknown"]);
        assert_eq!(ro.include_all_magnitudes, Some(true));
        assert_eq!(ro.order_by.as_deref(), Some("time-asc"));
        for bad in [
            "net=AA",
            "mindepth=2&maxdepth=1",
            "minmag=2&maxmag=1",
            "limit=0",
            "offset=0",
            "limit=1.5",
            "limit=%2B%2B1",
            "limit=%2B",
            "offset=%2B0",
            "eventid=a&start=2024-01-01",
            "eventid=a&minlat=0",
            "eventid=a&offset=1",
            "eventid=a&catalog=x",
        ] {
            assert!(event(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn post_errors_name_the_line() {
        let limits = LimitsConfig::default();
        let post = |service, body: &str| {
            RequestOptions::parse_post(service, body.as_bytes(), &limits, STATION_FORMATS)
        };
        let line = "AA S1 -- HHZ 2024-01-01\n";
        for bad in [
            "net=AA",
            "minimumlength=1",
            "nodata=500",
            "AA S1 -- HHZ",
            "AA S1 . HHZ 2024-01-01",
        ] {
            let err = post(ServiceKind::Station, &format!("{line}{bad}\n")).unwrap_err();
            assert!(err.to_string().starts_with("line 2:"), "{bad}: {err}");
        }
        assert!(post(ServiceKind::Station, "level=sta\n").is_err());
        assert!(post(ServiceKind::Event, line).is_err());
        let ro = post(ServiceKind::Station, &format!("lat=1\n{line}maxradius=2\n")).unwrap();
        assert!(matches!(ro.geo, Some(GeoFilter::BCircle(c)) if c.lat == 1.0 && c.lon == 0.0));
        assert!(ro.channel.is_none() && ro.time.is_none());
    }

    #[test]
    fn aliases_combine_for_lists_and_lose_for_scalars() {
        let ro = station("net=BB&network=AA&level=net&nodata=404").unwrap();
        assert_eq!(ro.channel.unwrap().net.unwrap(), ["AA", "BB"]);
        let ro = station("start=2020-01-01&starttime=2021-01-01").unwrap();
        assert_eq!(
            ro.time.unwrap().start,
            parse_fdsn_datetime("2021-01-01").ok()
        );
        // the losing value must still be valid
        assert!(station("starttime=2021-01-01&start=nope").is_err());
        assert!(station("minlat=999&minlatitude=1").is_err());

        let avail = |q| RequestOptions::parse_get(ServiceKind::AvailabilityQuery, q, &["text"]);
        let ro = avail("quality=%20d%20,+m&quality=D&merge=quality&merge=Quality").unwrap();
        assert_eq!(ro.quality.unwrap(), ["D", "M"]);
        assert_eq!(ro.merge, ["quality"]);
    }

    #[test]
    fn long_lists_are_linear_and_keep_only_distinct_values() {
        let query = ServiceKind::AvailabilityQuery;
        let (quality, _) = Param::find(query, "quality").unwrap();
        let mut params = Params::default();
        for _ in 0..1000 {
            params
                .add(query, &["text"], quality, true, "D".to_string())
                .unwrap();
        }
        assert_eq!(params.all("quality"), ["D"]);

        let limits = LimitsConfig::default();
        let post = |line: String| {
            let body = line + "\nAA S1 -- HHZ 2024-01-01\n";
            RequestOptions::parse_post(query, body.as_bytes(), &limits, &["text"])
        };
        let started = std::time::Instant::now();
        let ro = post(format!("merge={}quality", "quality,".repeat(200_000))).unwrap();
        assert_eq!(ro.merge, ["quality"]);
        let ro = post(format!("quality={}m", "d,".repeat(500_000))).unwrap();
        assert_eq!(ro.quality.unwrap(), ["D", "M"]);
        let junk: Vec<String> = (0..200_000).map(|i| format!("x{i}")).collect();
        assert!(post(format!("merge={}", junk.join(","))).is_err());
        let ro = event(&format!("eventtype={}", junk.join(","))).unwrap();
        assert_eq!(ro.event_types.len(), junk.len());
        assert!(started.elapsed().as_secs() < 30, "{:?}", started.elapsed());
    }

    #[test]
    fn empty_filters_and_signed_counts() {
        let ro = event("catalog=&contributor=&limit=%2B5&offset=+2").unwrap();
        assert_eq!(ro.catalogs, [""]);
        assert_eq!(ro.contributors, [""]);
        assert_eq!((ro.limit, ro.offset), (Some(5), Some(2)));
        assert!(event("").unwrap().catalogs.is_empty());
    }

    #[test]
    fn a_large_post_body_parses_quickly() {
        let limits = LimitsConfig::default();
        let line = "quality=D\n";
        let selection = "AA S1 -- HHZ 2024-01-01\n";
        let count = (limits.max_post_body_bytes - selection.len()) / line.len();
        let body = line.repeat(count) + selection;
        let started = std::time::Instant::now();
        let ro = RequestOptions::parse_post(
            ServiceKind::AvailabilityQuery,
            body.as_bytes(),
            &limits,
            &["text"],
        )
        .unwrap();
        // Quadratic parsing takes minutes; this leaves room for a loaded debug build.
        assert!(started.elapsed().as_secs() < 20, "{:?}", started.elapsed());
        assert_eq!(ro.quality.unwrap(), ["D"]);
    }

    #[test]
    fn exact_literals_and_blank_location() {
        let filter = |sta: &str| ChannelFilter {
            sta: Some(sta.split(',').map(str::to_string).collect()),
            ..ChannelFilter::default()
        };
        let (a, b, wild) = (filter("S2,S1"), filter("S1,S3"), filter("S*"));
        let sta = |f: &ChannelFilter| f.sta.clone();
        let literals = |list: &[Option<&ChannelFilter>]| {
            extract_exact_channel_literals(list.iter().copied(), |f| f.sta.as_deref())
        };
        assert_eq!(sta(&a).unwrap().len(), 2);
        assert_eq!(literals(&[Some(&a), Some(&b)]).unwrap(), ["S2", "S1", "S3"]);
        assert_eq!(literals(&[Some(&a), Some(&wild)]), None);
        assert_eq!(literals(&[Some(&a), None]), None);
        assert_eq!(literals(&[Some(&ChannelFilter::default())]), None);

        let blank = ["--".to_string()];
        assert!(match_glob_list("", Some(&blank), true));
        assert!(match_glob_list("--", Some(&blank), true));
        assert!(!match_glob_list("00", Some(&blank), true));
        assert!(match_glob_list("--", Some(&["*".to_string()]), true));
        assert!(!match_glob_list("--", Some(&["??".to_string()]), true));
        assert!(match_glob_list("x", Some(&[]), false));
    }

    #[test]
    fn outer_bbox_contains_every_point_of_the_circle() {
        let mut seed = 0x2545_f491_4f6c_dd1d_u64;
        let mut random = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed >> 11) as f64 / (1u64 << 53) as f64
        };
        for case in 0..3000 {
            let lat = match case % 3 {
                0 => 90.0 - 5.0 * random(),
                1 => -90.0 + 5.0 * random(),
                _ => 180.0 * random() - 90.0,
            };
            let lon = if case % 2 == 0 {
                (180.0 - 3.0 * random()) * if case % 4 == 0 { 1.0 } else { -1.0 }
            } else {
                360.0 * random() - 180.0
            };
            let radius = if case % 5 == 0 {
                180.0 * random()
            } else {
                10.0 * random()
            };
            let circle = GeoBCircle {
                lat,
                lon,
                min_radius: None,
                max_radius: Some(radius),
            };
            let bbox = circle.outer_bbox();
            for _ in 0..50 {
                // destination point at `d` degrees along bearing `b`
                let (d, b) = (
                    (radius * random().sqrt()).to_radians(),
                    360f64.to_radians() * random(),
                );
                let phi = lat.to_radians();
                let phi2 = (phi.sin() * d.cos() + phi.cos() * d.sin() * b.cos())
                    .clamp(-1.0, 1.0)
                    .asin();
                let dlon = (b.sin() * d.sin() * phi.cos()).atan2(d.cos() - phi.sin() * phi2.sin());
                let lon2 = (lon + dlon.to_degrees() + 540.0).rem_euclid(360.0) - 180.0;
                assert!(
                    bbox.contains(phi2.to_degrees(), lon2),
                    "{circle:?} {bbox:?} {} {lon2}",
                    phi2.to_degrees()
                );
            }
        }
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
