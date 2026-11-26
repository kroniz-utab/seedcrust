pub mod archive;
pub mod handler;
pub mod hot;

use std::collections::HashSet;

use crust_mseed::{MseedError, RecordHeader, repack_to_v2_records, repack_to_v3};

use crate::request::{ChannelFilter, RequestOptions};

pub use hot::{HotWaveformCache, spawn_hot_cache_consumer};

const REPACK_V2_TARGET_RECLEN: usize = 4096;

/// Output miniSEED wire format negotiated for a `fdsnws-dataselect` response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataselectFormat {
    Mseed2,
    Mseed3,
}

impl DataselectFormat {
    /// FDSN media type returned in `Content-Type`.
    pub const fn content_type(self) -> &'static str {
        match self {
            Self::Mseed2 => "application/vnd.fdsn.mseed",
            Self::Mseed3 => "application/vnd.fdsn.mseed3",
        }
    }

    /// File extension used in `Content-Disposition`.
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Mseed2 => "mseed",
            Self::Mseed3 => "mseed3",
        }
    }
}

/// Normalized single stream/time selection derived from GET query parameters or a POST line.
#[derive(Debug, Clone)]
pub struct DataselectSelection {
    pub channel: Option<ChannelFilter>,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    /// Effective upper time bound after applying `[realtime].realtime_gap_secs`, if enabled.
    pub eff_end_ns: Option<i64>,
}

impl DataselectSelection {
    /// Return `true` when `(network, station, location, channel)` matches this selection.
    pub fn matches_channel(
        &self,
        network: &str,
        station: &str,
        location: &str,
        channel: &str,
    ) -> bool {
        match &self.channel {
            Some(cf) => cf.match_nslc(network, station, location, channel),
            None => true,
        }
    }

    /// Return `true` when closed/inclusive interval `[rec_start_ns, rec_end_ns]` overlaps
    /// `[start_ns, eff_end_ns]`.
    pub fn overlaps_interval(&self, rec_start_ns: i64, rec_end_ns: i64) -> bool {
        if let (Some(s), Some(e)) = (self.start_ns, self.eff_end_ns)
            && s > e
        {
            return false;
        }
        let ok_start = self.start_ns.is_none_or(|s| rec_end_ns >= s);
        let ok_end = self.eff_end_ns.is_none_or(|e| rec_start_ns <= e);
        ok_start && ok_end
    }

    /// Return `true` when indexed span `[span_start_ns, span_end_ns)` (half-open when
    /// `span_end_ns > span_start_ns`, inclusive point when equal) overlaps `[start_ns, eff_end_ns]`.
    pub fn overlaps_half_open_span(&self, span_start_ns: i64, span_end_ns: i64) -> bool {
        if let (Some(s), Some(e)) = (self.start_ns, self.eff_end_ns)
            && s > e
        {
            return false;
        }
        let ok_start = if span_end_ns > span_start_ns {
            self.start_ns.is_none_or(|s| span_end_ns > s)
        } else {
            self.start_ns.is_none_or(|s| span_end_ns >= s)
        };
        let ok_end = self.eff_end_ns.is_none_or(|e| span_start_ns <= e);
        ok_start && ok_end
    }

    /// Return all exact `(network, station, location, channel)` tuples if every component of this
    /// selection is explicitly specified without wildcards (`*` or `?`), normalizing `"--"`
    /// locations to `""`.
    pub fn exact_nslc_tuples(&self) -> Option<Vec<(String, String, String, String)>> {
        let cf = self.channel.as_ref()?;
        let nets = cf.net.as_deref().filter(|v| !v.is_empty())?;
        let stas = cf.sta.as_deref().filter(|v| !v.is_empty())?;
        let locs = cf.loc.as_deref().filter(|v| !v.is_empty())?;
        let chas = cf.cha.as_deref().filter(|v| !v.is_empty())?;

        let is_exact_list = |items: &[String]| {
            items
                .iter()
                .all(|item| !item.contains('*') && !item.contains('?'))
        };
        if !is_exact_list(nets)
            || !is_exact_list(stas)
            || !is_exact_list(locs)
            || !is_exact_list(chas)
        {
            return None;
        }

        let total = nets
            .len()
            .saturating_mul(stas.len())
            .saturating_mul(locs.len())
            .saturating_mul(chas.len());
        if total > 1024 {
            return None;
        }

        let mut out = Vec::with_capacity(total);
        for n in nets {
            for s in stas {
                for l in locs {
                    let norm_l = if l == "--" { String::new() } else { l.clone() };
                    for c in chas {
                        out.push((n.clone(), s.clone(), norm_l.clone(), c.clone()));
                    }
                }
            }
        }
        Some(out)
    }
}

/// Build validated selections from [`RequestOptions`], rejecting `starttime > endtime`.
pub fn build_dataselect_selections(
    ro: &RequestOptions,
    realtime_gap_cap_ns: Option<i64>,
) -> Result<Vec<DataselectSelection>, String> {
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
            let eff_end_ns = cap_end_ns(end_ns, realtime_gap_cap_ns);
            out.push(DataselectSelection {
                channel: Some(s.channel.clone()),
                start_ns: Some(start_ns),
                end_ns,
                eff_end_ns,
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
    let eff_end_ns = cap_end_ns(end_ns, realtime_gap_cap_ns);
    Ok(vec![DataselectSelection {
        channel: ro.channel.clone(),
        start_ns,
        end_ns,
        eff_end_ns,
    }])
}

fn cap_end_ns(end_ns: Option<i64>, gap_cap_ns: Option<i64>) -> Option<i64> {
    match (end_ns, gap_cap_ns) {
        (Some(e), Some(cap)) => Some(e.min(cap)),
        (Some(e), None) => Some(e),
        (None, Some(cap)) => Some(cap),
        (None, None) => None,
    }
}

/// Resolve FDSN `quality` for `dataselect`: `'B'` (or omitted) expands to `D|R|Q|M`, never `'B'`.
pub fn resolve_dataselect_qualities(ro: &RequestOptions) -> Vec<String> {
    match ro.quality.as_deref() {
        Some([q]) if q != "B" => vec![q.clone()],
        _ => vec![
            "D".to_string(),
            "R".to_string(),
            "Q".to_string(),
            "M".to_string(),
        ],
    }
}

/// Priority rank for FDSN `quality=B` best-quality selection (`M > Q > D > R`).
pub fn quality_rank(q: &str) -> u8 {
    match q {
        "M" => 0,
        "Q" => 1,
        "D" => 2,
        "R" => 3,
        _ => 4,
    }
}

/// Extract SEED data quality (`D`, `R`, `Q`, `M`) from a parsed miniSEED v2 or v3 header.
///
/// Checks miniSEED v2 `data_quality`, then miniSEED v3 `FDSN.DataQuality`, and falls back to
/// `pub_version` (`1 => R`, `3 => Q`, `4 => M`, `_ => D`) matching `crust_mseed` encoding.
pub fn extract_record_quality(header: &RecordHeader<'_>) -> String {
    if let Some(v2) = &header.v2 {
        let q = v2.data_quality.to_ascii_uppercase();
        if matches!(q, 'D' | 'R' | 'Q' | 'M') {
            return q.to_string();
        }
    }
    if header.format_version == 3
        && let Ok(Some(extra)) = header.extra_headers()
        && let Some(q) = extra
            .get("FDSN")
            .and_then(|f| f.get("DataQuality"))
            .and_then(|v| v.as_str())
    {
        let upper = q.trim().to_ascii_uppercase();
        if matches!(upper.as_str(), "D" | "R" | "Q" | "M") {
            return upper;
        }
    }
    match header.pub_version {
        1 => "R".to_string(),
        3 => "Q".to_string(),
        4 => "M".to_string(),
        _ => "D".to_string(),
    }
}

/// Compute inclusive `[start_ns, last_sample_ns]` timestamps of a parsed miniSEED record.
pub fn record_time_bounds(header: &RecordHeader<'_>) -> (i64, i64) {
    let start_ns = header.start_time.as_nanos();
    let end_ns = if header.sample_count > 0 && header.sample_rate_hz() > 0.0 {
        header.end_time().as_nanos().max(start_ns)
    } else {
        start_ns
    };
    (start_ns, end_ns)
}

/// Deduplication key `(source_id_urn, start_time_ns, sample_count)` shared across cold and hot
/// records regardless of v2/v3 source encoding.
#[derive(Debug, Default)]
pub struct RecordDeduplicator {
    seen: HashSet<(String, i64, u32)>,
}

impl RecordDeduplicator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record `(source_id_urn, start_time_ns, sample_count)` and return `true` if not yet seen.
    ///
    /// Archival cold records are inserted before hot records, guaranteeing archival records win
    /// even when cold and hot packets differ in miniSEED format version (`v2` vs `v3`).
    pub fn insert_if_unique(
        &mut self,
        source_id_urn: String,
        start_ns: i64,
        sample_count: u32,
    ) -> bool {
        self.seen.insert((source_id_urn, start_ns, sample_count))
    }
}

/// Emit `raw` (already parsed as `header`) into `out` in `target_format`, repacking across
/// miniSEED v2 <-> v3 only when the source format differs from `target_format`.
pub fn append_formatted_record(
    raw: &[u8],
    header: &RecordHeader<'_>,
    target_format: DataselectFormat,
    out: &mut Vec<u8>,
) -> Result<(), MseedError> {
    match (target_format, header.format_version) {
        (DataselectFormat::Mseed2, 2) | (DataselectFormat::Mseed3, 3) => {
            out.extend_from_slice(raw);
            Ok(())
        }
        (DataselectFormat::Mseed2, 3) => match repack_to_v2_records(raw, REPACK_V2_TARGET_RECLEN) {
            Ok(recs) => {
                for rec in recs {
                    out.extend_from_slice(&rec);
                }
                Ok(())
            }
            Err(MseedError::SourceIdExceedsV2 { .. }) => {
                tracing::warn!(
                    source_id = %header.source_id,
                    "skipping miniSEED v3 record whose SourceId cannot be represented in v2"
                );
                Ok(())
            }
            Err(err) => Err(err),
        },
        (DataselectFormat::Mseed3, 2) => {
            let v3 = repack_to_v3(raw)?;
            out.extend_from_slice(&v3);
            Ok(())
        }
        (_, other) => Err(MseedError::InvalidHeader(format!(
            "unsupported miniSEED format version {other}"
        ))),
    }
}
