use std::fmt::Write as _;

use crate::latency::StatusSeverity;
use crate::state::{ApiFilter, WatcherStore};

/// Render Prometheus / OpenMetrics text exposition for all visible stations and streams.
pub fn render_prometheus_metrics(store: &WatcherStore, now_ns: i64) -> String {
    let mut out = String::with_capacity(4096);
    let stations = store.stations_view_at(&ApiFilter::default(), now_ns);
    let streams = store.streams_view_at(&ApiFilter::default(), now_ns);

    let mut ok_count = 0usize;
    let mut warn_count = 0usize;
    let mut critical_count = 0usize;
    let mut offline_count = 0usize;
    for st in &stations.stations {
        match st.status {
            "ok" => ok_count += 1,
            "warn" => warn_count += 1,
            "critical" => critical_count += 1,
            _ => offline_count += 1,
        }
    }

    let _ = writeln!(
        out,
        "# HELP crust_watcher_stations_by_status Number of visible stations by severity status"
    );
    let _ = writeln!(out, "# TYPE crust_watcher_stations_by_status gauge");
    let _ = writeln!(
        out,
        "crust_watcher_stations_by_status{{status=\"ok\"}} {ok_count}"
    );
    let _ = writeln!(
        out,
        "crust_watcher_stations_by_status{{status=\"warn\"}} {warn_count}"
    );
    let _ = writeln!(
        out,
        "crust_watcher_stations_by_status{{status=\"critical\"}} {critical_count}"
    );
    let _ = writeln!(
        out,
        "crust_watcher_stations_by_status{{status=\"offline\"}} {offline_count}"
    );

    let _ = writeln!(
        out,
        "# HELP crust_watcher_targets_up Target polling health (1 = healthy, 0 = unhealthy)"
    );
    let _ = writeln!(out, "# TYPE crust_watcher_targets_up gauge");
    for target in store.targets.values() {
        let val = if target.healthy { 1 } else { 0 };
        let _ = writeln!(
            out,
            "crust_watcher_targets_up{{target=\"{}\"}} {val}",
            escape_label(&target.name)
        );
    }

    let _ = writeln!(
        out,
        "# HELP crust_watcher_station_status Station rollup severity (0=ok, 1=warn, 2=critical, 3=offline)"
    );
    let _ = writeln!(out, "# TYPE crust_watcher_station_status gauge");
    let _ = writeln!(
        out,
        "# HELP crust_watcher_station_slmon_tier Station rollup slmon2 tier (0..=11)"
    );
    let _ = writeln!(out, "# TYPE crust_watcher_station_slmon_tier gauge");
    let _ = writeln!(
        out,
        "# HELP crust_watcher_station_data_latency_seconds Station rollup data latency in seconds"
    );
    let _ = writeln!(
        out,
        "# TYPE crust_watcher_station_data_latency_seconds gauge"
    );
    let _ = writeln!(
        out,
        "# HELP crust_watcher_station_feed_latency_seconds Station rollup feed latency in seconds"
    );
    let _ = writeln!(
        out,
        "# TYPE crust_watcher_station_feed_latency_seconds gauge"
    );
    let _ = writeln!(
        out,
        "# HELP crust_watcher_station_diff_latency_seconds Station rollup diff latency in seconds"
    );
    let _ = writeln!(
        out,
        "# TYPE crust_watcher_station_diff_latency_seconds gauge"
    );
    let _ = writeln!(
        out,
        "# HELP crust_watcher_station_gaps_total Number of active gaps reported for a station"
    );
    let _ = writeln!(out, "# TYPE crust_watcher_station_gaps_total gauge");

    for st in &stations.stations {
        let net = escape_label(&st.network);
        let sta = escape_label(&st.station);
        let band = escape_label(&st.primary_band);
        let sev = match st.status {
            "ok" => StatusSeverity::Ok.metric_value(),
            "warn" => StatusSeverity::Warn.metric_value(),
            "critical" => StatusSeverity::Critical.metric_value(),
            _ => StatusSeverity::Offline.metric_value(),
        };
        let _ = writeln!(
            out,
            "crust_watcher_station_status{{network=\"{net}\",station=\"{sta}\",primary_band=\"{band}\"}} {sev}"
        );
        let _ = writeln!(
            out,
            "crust_watcher_station_slmon_tier{{network=\"{net}\",station=\"{sta}\"}} {}",
            st.slmon_tier
        );
        if let Some(v) = st.data_latency_secs {
            let _ = writeln!(
                out,
                "crust_watcher_station_data_latency_seconds{{network=\"{net}\",station=\"{sta}\"}} {v:.6}"
            );
        }
        if let Some(v) = st.feed_latency_secs {
            let _ = writeln!(
                out,
                "crust_watcher_station_feed_latency_seconds{{network=\"{net}\",station=\"{sta}\"}} {v:.6}"
            );
        }
        if let Some(v) = st.diff_latency_secs {
            let _ = writeln!(
                out,
                "crust_watcher_station_diff_latency_seconds{{network=\"{net}\",station=\"{sta}\"}} {v:.6}"
            );
        }
        let _ = writeln!(
            out,
            "crust_watcher_station_gaps_total{{network=\"{net}\",station=\"{sta}\"}} {}",
            st.gap_count
        );
    }

    let _ = writeln!(
        out,
        "# HELP crust_watcher_stream_data_latency_seconds Per-stream data latency in seconds"
    );
    let _ = writeln!(
        out,
        "# TYPE crust_watcher_stream_data_latency_seconds gauge"
    );
    for s in &streams.streams {
        if let Some(v) = s.data_latency_secs {
            let _ = writeln!(
                out,
                "crust_watcher_stream_data_latency_seconds{{target=\"{}\",network=\"{}\",station=\"{}\",location=\"{}\",channel=\"{}\",band=\"{}\"}} {v:.6}",
                escape_label(&s.target),
                escape_label(&s.network),
                escape_label(&s.station),
                escape_label(&s.location),
                escape_label(&s.channel),
                escape_label(&s.band),
            );
        }
    }

    out
}

fn escape_label(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
    out
}
