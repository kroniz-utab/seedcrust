use serde::{Deserialize, Serialize};

use crate::config::ThresholdsConfig;

/// Latency used to rank a stream without `last_data`: worse than any real one.
pub const MISSING_LATENCY_SECS: f64 = f64::INFINITY;

/// Channel-band priority group (`HH > BH > SH > EH > LH > other`).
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
}

/// Compute `Station Rollup` from a station's streams.
///
/// Selects the highest-priority non-empty [`ChannelBand`] (`HH > BH > SH > EH > LH > other`),
/// then picks the worst stream (maximum `data_latency_secs`, with missing `last_data` treated as
/// `MISSING_LATENCY_SECS`) in that band.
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
    let status = classify_severity(latencies.data_latency_secs, band, thresholds);

    StationRollup {
        primary_band: Some(band),
        latencies,
        status,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_limits_and_never_delivered_stream() {
        let limits = ThresholdsConfig::default();
        let at = |secs, band| classify_severity(Some(secs), band, &limits).as_str();
        for (band, warn, critical, offline) in [
            (ChannelBand::Bh, 300.0, 3_600.0, 86_400.0),
            (ChannelBand::Lh, 3_600.0, 21_600.0, 172_800.0),
        ] {
            assert_eq!(at(warn, band), "ok");
            assert_eq!(at(warn + 1.0, band), "warn");
            assert_eq!(at(critical + 1.0, band), "critical");
            assert_eq!(at(offline + 1.0, band), "offline");
        }

        let stream = |data_latency_secs| StreamRollupInput {
            band: ChannelBand::Bh,
            latencies: LatencyTriple {
                data_latency_secs,
                ..LatencyTriple::default()
            },
        };
        // Older than any finite sentinel such as 1e9 s.
        let rollup = rollup_station(&[stream(None), stream(Some(2e9))], &limits);
        assert_eq!(rollup.latencies.data_latency_secs, None);
        assert_eq!(rollup.status, StatusSeverity::Offline);
    }
}
