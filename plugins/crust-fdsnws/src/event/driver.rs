use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;

use thiserror::Error;

use crate::request::GeoFilter;

/// Boxed `Send` future used by [`EventDriver`] trait objects without requiring `async-trait`.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Domain errors returned by [`EventDriver`] implementations and QuakeML 1.2 ingestion.
#[derive(Debug, Error)]
pub enum EventError {
    #[error("event database error: {0}")]
    Database(String),

    #[error("QuakeML 1.2 parse error: {0}")]
    Parse(String),

    #[error("invalid event database URL: {0}")]
    InvalidUrl(String),

    #[error("event I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Secondary/preferred magnitude record indexed alongside an [`EventRecord`] so `magnitudetype`
/// queries match both preferred magnitudes and non-preferred/derived magnitudes (e.g., `Mw`).
#[derive(Debug, Clone, PartialEq)]
pub struct EventMagnitudeRecord {
    pub public_id: String,
    pub origin_id: Option<String>,
    pub mag_type: String,
    pub value: f64,
    pub author: String,
    pub is_preferred: bool,
}

/// Canonical indexed seismic event summary + preserved QuakeML 1.2 `<event>` XML subtree.
#[derive(Debug, Clone, PartialEq)]
pub struct EventRecord {
    pub public_id: String,
    pub preferred_origin_id: Option<String>,
    pub preferred_magnitude_id: Option<String>,
    pub preferred_focal_mechanism_id: Option<String>,
    pub catalog: String,
    pub contributor: String,
    pub event_type: Option<String>,
    /// Preferred origin UTC time in nanoseconds since the Unix epoch (`NsTime::as_nanos()`).
    pub origin_time_ns: i64,
    pub latitude: f64,
    pub longitude: f64,
    /// Preferred origin depth in kilometers (converted from QuakeML meters on ingest).
    pub depth_km: Option<f64>,
    pub magnitude: Option<f64>,
    pub mag_type: Option<String>,
    pub mag_author: String,
    pub author: String,
    pub region_name: String,
    /// Latest creation/modification instant in nanoseconds since Unix epoch for `updatedafter`.
    pub updated_ns: i64,
    pub origin_count: i32,
    pub magnitude_count: i32,
    pub arrival_count: i32,
    /// Canonical QuakeML 1.2 `<event ...>...</event>` XML subtree.
    pub quakeml_event_xml: String,
    /// All magnitudes associated with this event (preferred and secondary/derived).
    pub magnitudes: Vec<EventMagnitudeRecord>,
}

/// Deterministic `fdsnws-event` v1.2 `orderby` ordering options.
///
/// For `MagnitudeDesc` and `MagnitudeAsc`, events lacking a preferred magnitude (`NULL`) are
/// placed deterministically last across all SQL backends, with nanosecond `origin_time_ns`
/// descending and `public_id` ascending as tie-breakers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EventOrderBy {
    #[default]
    TimeDesc,
    TimeAsc,
    MagnitudeDesc,
    MagnitudeAsc,
}

impl EventOrderBy {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.to_ascii_lowercase().as_str() {
            "time" => Some(Self::TimeDesc),
            "time-asc" => Some(Self::TimeAsc),
            "magnitude" => Some(Self::MagnitudeDesc),
            "magnitude-asc" => Some(Self::MagnitudeAsc),
            _ => None,
        }
    }
}

/// Structured query parameters passed to [`EventDriver::query_events`].
#[derive(Debug, Clone, PartialEq)]
pub struct EventQuery {
    pub event_ids: Vec<String>,
    pub start_time_ns: Option<i64>,
    pub end_time_ns: Option<i64>,
    pub geo: Option<GeoFilter>,
    pub min_depth_km: Option<f64>,
    pub max_depth_km: Option<f64>,
    pub min_magnitude: Option<f64>,
    pub max_magnitude: Option<f64>,
    pub magnitude_type: Option<String>,
    pub event_types: Vec<String>,
    pub catalogs: Vec<String>,
    pub contributors: Vec<String>,
    pub updated_after_ns: Option<i64>,
    pub order_by: EventOrderBy,
    pub limit: Option<u64>,
    /// 0-based SQL/internal offset (HTTP handlers convert FDSN 1-based `offset` via `offset - 1`).
    pub offset: u64,
    /// Upper bound enforced by `[limits].event_max_results` (`0` disables cap).
    pub max_results: usize,
    /// Whether to select and populate `EventRecord::quakeml_event_xml`.
    /// Defaults to `true` so direct `EventDriver` callers and QuakeML XML queries receive full XML;
    /// `fdsnws-event` sets this to `false` for `format=text` and `format=geojson`.
    pub include_xml: bool,
}

impl Default for EventQuery {
    fn default() -> Self {
        Self {
            event_ids: Vec::new(),
            start_time_ns: None,
            end_time_ns: None,
            geo: None,
            min_depth_km: None,
            max_depth_km: None,
            min_magnitude: None,
            max_magnitude: None,
            magnitude_type: None,
            event_types: Vec::new(),
            catalogs: Vec::new(),
            contributors: Vec::new(),
            updated_after_ns: None,
            order_by: EventOrderBy::default(),
            limit: None,
            offset: 0,
            max_results: 0,
            include_xml: true,
        }
    }
}

/// Internal async seismic event catalog trait (`EventDriver`, ADR-0010).
///
/// Backed by [`crate::event::SqlEventDriver`] in `v0.1.0` and structured so a future `crust-bus`
/// IPC/broker implementation can swap in without changing HTTP handlers or configuration.
pub trait EventDriver: Send + Sync + fmt::Debug {
    /// Query seismic events matching `query` with nanosecond ordering and pagination.
    fn query_events<'a>(
        &'a self,
        query: &'a EventQuery,
    ) -> BoxFuture<'a, Result<Vec<EventRecord>, EventError>>;

    /// Return distinct non-empty catalog names sorted lexicographically.
    fn list_catalogs<'a>(&'a self) -> BoxFuture<'a, Result<Vec<String>, EventError>>;

    /// Return distinct non-empty contributor names sorted lexicographically.
    fn list_contributors<'a>(&'a self) -> BoxFuture<'a, Result<Vec<String>, EventError>>;

    /// Idempotently upsert `events` keyed by `event/@publicID`, returning the count upserted.
    fn upsert_events<'a>(
        &'a self,
        events: &'a [EventRecord],
    ) -> BoxFuture<'a, Result<usize, EventError>>;
}

/// Canonical QuakeML 1.2 `EventType` names plus `"unknown"` (unset/null event type).
pub const QUAKEML_EVENT_TYPES: &[&str] = &[
    "not existing",
    "not reported",
    "earthquake",
    "anthropogenic event",
    "collapse",
    "cavity collapse",
    "mine collapse",
    "building collapse",
    "explosion",
    "accidental explosion",
    "chemical explosion",
    "controlled explosion",
    "experimental explosion",
    "industrial explosion",
    "mining explosion",
    "quarry blast",
    "road cut",
    "blasting levee",
    "nuclear explosion",
    "induced or triggered event",
    "rock burst",
    "reservoir loading",
    "fluid injection",
    "fluid extraction",
    "crash",
    "plane crash",
    "train crash",
    "boat crash",
    "other event",
    "atmospheric event",
    "sonic boom",
    "sonic blast",
    "acoustic noise",
    "thunder",
    "avalanche",
    "snow avalanche",
    "debris avalanche",
    "hydroacoustic event",
    "ice quake",
    "slide",
    "landslide",
    "rockslide",
    "meteorite",
    "volcanic eruption",
    "unknown",
];

/// Return `true` when `raw` (case-insensitive) is a valid QuakeML 1.2 event type or `"unknown"`.
pub fn is_valid_quakeml_event_type(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    QUAKEML_EVENT_TYPES.contains(&lower.as_str())
}

/// Normalize requested event types: `unknown` selects events without a type (`include_null`);
/// every other name is returned trimmed, lower case and once.
pub fn expand_event_types(requested: &[String]) -> (bool, Vec<String>) {
    let mut include_null = false;
    let mut names: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    for name in requested.iter().map(|r| r.trim().to_ascii_lowercase()) {
        if name == "unknown" {
            include_null = true;
        } else if !name.is_empty() && seen.insert(name.clone()) {
            names.push(name);
        }
    }
    (include_null, names)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_query_default_sets_include_xml_true() {
        let query = EventQuery::default();
        assert!(query.include_xml);
        assert!(query.event_ids.is_empty());
        assert_eq!(query.order_by, EventOrderBy::TimeDesc);
        assert_eq!(query.offset, 0);
        assert_eq!(query.max_results, 0);
    }

    #[test]
    fn expand_event_types_normalizes_names_and_adds_no_synonyms() {
        let raw = [
            " Quarry Blast ",
            "",
            "quarry blast",
            "UNKNOWN",
            "earthquake",
        ];
        assert_eq!(
            expand_event_types(&raw.map(str::to_string)),
            (true, vec!["quarry blast".into(), "earthquake".into()])
        );
        assert_eq!(expand_event_types(&[]), (false, Vec::new()));
    }
}
