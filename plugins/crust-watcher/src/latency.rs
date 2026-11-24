use serde::{Deserialize, Serialize};

use crate::config::ThresholdsConfig;

/// Large finite sentinel matching `slmon2.py` (`10**9`) when `last_data` is absent.
pub const MISSING_LATENCY_SECS: f64 = 1_000_000_000.0;

/// Channel-band priority group matching `slmon2.py` (`HH > BH > SH > EH > LH > other`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ChannelBand {
    Hh = 0,
    Bh = 1,
    Sh = 2,
    Eh = 3,
    Lh = 4,
    Other = 5,
}

impl ChannelBand {
    /// Classify a SEED channel code (e.g. `"HHZ"`, `"BH1"`, `"LHZ"`) by its 2-char prefix.
    pub fn from_channel(channel: &str) -> Self {
        let bytes = channel.as_bytes();
        if bytes.len() < 2 {
            return Self::Other;
        }
        let prefix = [bytes[0].to_ascii_uppercase(), bytes[1].to_ascii_uppercase()];
        match &prefix {
            b"HH" => Self::Hh,
            b"BH" => Self::Bh,
            b"SH" => Self::Sh,
            b"EH" => Self::Eh,
            b"LH" => Self::Lh,
            _ => Self::Other,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hh => "HH",
            Self::Bh => "BH",
            Self::Sh => "SH",
            Self::Eh => "EH",
            Self::Lh => "LH",
            Self::Other => "other",
        }
    }
}

/// Canonical 4-level severity rollup (`ok` / `warn` / `critical` / `offline`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StatusSeverity {
    Ok = 0,
    Warn = 1,
    Critical = 2,
    Offline = 3,
}

impl StatusSeverity {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warn => "warn",
            Self::Critical => "critical",
            Self::Offline => "offline",
        }
    }

    pub const fn metric_value(self) -> u8 {
        self as u8
    }
}

/// The 12 ordered `slmon2.py` `STATUS_STYLES` names (`0..=11`).
pub const SLMON_STATUS_NAMES: [&str; 12] = [
    "good",
    "delayed",
    "long-delayed",
    "very-delayed",
    "hour-delayed",
    "warning",
    "critical",
    "day-delayed",
    "multi-day",
    "three-day",
    "four-day",
    "unavailable",
];

const STANDARD_CUTOFFS: [f64; 11] = [
    60.0,      // > 1 min -> delayed (1)
    600.0,     // > 10 min -> long-delayed (2)
    1_800.0,   // > 30 min -> very-delayed (3)
    3_600.0,   // > 1 hour -> hour-delayed (4)
    7_200.0,   // > 2 hours -> warning (5)
    21_600.0,  // > 6 hours -> critical (6)
    86_400.0,  // > 1 day -> day-delayed (7)
    172_800.0, // > 2 days -> multi-day (8)
    259_200.0, // > 3 days -> three-day (9)
    345_600.0, // > 4 days -> four-day (10)
    432_000.0, // > 5 days -> unavailable (11)
];

const LH_CUTOFFS: [f64; 11] = [
    1_800.0,   // > 30 min -> delayed (1)
    3_600.0,   // > 1 hour -> long-delayed (2)
    10_800.0,  // > 3 hours -> very-delayed (3)
    21_600.0,  // > 6 hours -> hour-delayed (4)
    43_200.0,  // > 12 hours -> warning (5)
    86_400.0,  // > 1 day -> critical (6)
    259_200.0, // > 3 days -> day-delayed (7)
    345_600.0, // > 4 days -> multi-day (8)
    432_000.0, // > 5 days -> three-day (9)
    518_400.0, // > 6 days -> four-day (10)
    604_800.0, // > 7 days -> unavailable (11)
];

/// Map latency in seconds and channel band to the `slmon2.py` tier (`0..=11`).
pub fn slmon_tier(data_latency_secs: Option<f64>, band: ChannelBand) -> u8 {
    let seconds = data_latency_secs.unwrap_or(MISSING_LATENCY_SECS);
    let cutoffs = if band == ChannelBand::Lh {
        &LH_CUTOFFS
    } else {
        &STANDARD_CUTOFFS
    };
    for (idx, &cutoff) in cutoffs.iter().enumerate().rev() {
        if seconds > cutoff {
            return (idx + 1) as u8;
        }
    }
    0
}

/// Return the canonical `slmon2.py` status string for tier `0..=11`.
pub fn slmon_status_name(tier: u8) -> &'static str {
    SLMON_STATUS_NAMES
        .get(usize::from(tier))
        .copied()
        .unwrap_or("unavailable")
}

/// Classify latency into `ok` / `warn` / `critical` / `offline` using per-band config thresholds.
pub fn classify_severity(
    data_latency_secs: Option<f64>,
    band: ChannelBand,
    thresholds: &ThresholdsConfig,
) -> StatusSeverity {
    let Some(seconds) = data_latency_secs else {
        return StatusSeverity::Offline;
    };
    let limits = thresholds.for_band(band.as_str());
    if seconds > limits.offline_secs {
        StatusSeverity::Offline
    } else if seconds > limits.critical_secs {
        StatusSeverity::Critical
    } else if seconds > limits.warn_secs {
        StatusSeverity::Warn
    } else {
        StatusSeverity::Ok
    }
}

/// Computed 3-latency triple in seconds:
/// - `data_latency_secs = now - last_data`
/// - `feed_latency_secs = now - last_feed`
/// - `diff_latency_secs = last_feed - last_data`
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct LatencyTriple {
    pub data_latency_secs: Option<f64>,
    pub feed_latency_secs: Option<f64>,
    pub diff_latency_secs: Option<f64>,
}

/// Compute `data_latency_secs`, `feed_latency_secs`, and `diff_latency_secs` from nanosecond timestamps.
pub fn compute_latencies(
    now_ns: i64,
    last_data_ns: Option<i64>,
    last_feed_ns: Option<i64>,
) -> LatencyTriple {
    let data_latency_secs = last_data_ns.map(|d| (now_ns - d) as f64 / 1_000_000_000.0);
    let feed_latency_secs = last_feed_ns.map(|f| (now_ns - f) as f64 / 1_000_000_000.0);
    let diff_latency_secs = match (last_data_ns, last_feed_ns) {
        (Some(d), Some(f)) => Some((f - d) as f64 / 1_000_000_000.0),
        _ => None,
    };
    LatencyTriple {
        data_latency_secs,
        feed_latency_secs,
        diff_latency_secs,
    }
}

/// Input sample for `Station Rollup` evaluation.
#[derive(Debug, Clone, Copy)]
pub struct StreamRollupInput {
    pub band: ChannelBand,
    pub latencies: LatencyTriple,
}

/// Result of `Station Rollup` using channel-band priority (`HH > BH > SH > EH > LH > other`)
/// and worst-channel selection within the highest-priority non-empty band.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StationRollup {
    pub primary_band: Option<ChannelBand>,
    pub latencies: LatencyTriple,
    pub status: StatusSeverity,
    pub slmon_tier: u8,
    pub slmon_status: &'static str,
}

/// Compute `Station Rollup` from a station's streams.
///
/// Selects the highest-priority non-empty [`ChannelBand`] (`HH > BH > SH > EH > LH > other`),
/// then picks the worst stream (maximum `data_latency_secs`, with missing `last_data` treated as
/// `MISSING_LATENCY_SECS`) in that band, matching `slmon2.py` `StatusDict.to_json`.
pub fn rollup_station(
    streams: &[StreamRollupInput],
    thresholds: &ThresholdsConfig,
) -> StationRollup {
    let primary_band = streams.iter().map(|s| s.band).min();
    let Some(band) = primary_band else {
        return StationRollup {
            primary_band: None,
            latencies: LatencyTriple::default(),
            status: StatusSeverity::Offline,
            slmon_tier: 11,
            slmon_status: slmon_status_name(11),
        };
    };

    let worst = streams.iter().filter(|s| s.band == band).max_by(|a, b| {
        let la = a
            .latencies
            .data_latency_secs
            .unwrap_or(MISSING_LATENCY_SECS);
        let lb = b
            .latencies
            .data_latency_secs
            .unwrap_or(MISSING_LATENCY_SECS);
        la.total_cmp(&lb)
    });

    let latencies = worst.map(|w| w.latencies).unwrap_or_default();
    let tier = slmon_tier(latencies.data_latency_secs, band);
    let status = classify_severity(latencies.data_latency_secs, band, thresholds);

    StationRollup {
        primary_band: Some(band),
        latencies,
        status,
        slmon_tier: tier,
        slmon_status: slmon_status_name(tier),
    }
}
