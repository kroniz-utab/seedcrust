use std::process::Command;

use crust_watcher::config::{BandThresholds, ThresholdsConfig};
use crust_watcher::latency::{
    ChannelBand, LatencyTriple, StreamRollupInput, classify_severity, compute_latencies,
    rollup_station, slmon_status_name, slmon_tier,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct PyOracleOutput {
    tier_checks: Vec<PyTierCheck>,
    rollup_stations: Vec<PyRollupStation>,
}

#[derive(Debug, Deserialize)]
struct PyTierCheck {
    seconds: Option<f64>,
    band: String,
    status: String,
    tier: u8,
    severity: String,
}

#[derive(Debug, Deserialize)]
struct PyRollupStation {
    id: String,
    primary_channel_type: String,
    status: String,
    latency: f64,
}

type OracleStreamRow<'a> = (
    &'a str,
    &'a str,
    &'a str,
    &'a str,
    &'a str,
    Option<&'a str>,
    Option<&'a str>,
);

fn resolve_slmon_oracle_dir() -> Option<std::path::PathBuf> {
    let dir = match std::env::var_os("SLMON_ORACLE_DIR") {
        Some(val) if !val.is_empty() => std::path::PathBuf::from(val),
        _ => std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../reference/extras/slmon/apps/slmon"),
    };
    if dir.join("slmon2.py").is_file() {
        Some(dir)
    } else {
        eprintln!(
            "skipping slmon2 differential oracle: {} not found (set SLMON_ORACLE_DIR to run)",
            dir.display()
        );
        None
    }
}

fn run_python_slmon2_oracle(
    slmon_dir: &std::path::Path,
    cases: &[(Option<f64>, &str)],
    now_iso: &str,
    streams: &[OracleStreamRow<'_>],
) -> PyOracleOutput {
    let script = r#"
import json, os, sys, tempfile, types
from datetime import datetime

slmon_dir = os.environ["SLMON_ORACLE_DIR"]
sys.path.insert(0, slmon_dir)

tmp_root = tempfile.TemporaryDirectory(prefix="slmon2_oracle_")
os.environ["SEISCOMP_ROOT"] = tmp_root.name

# Stub SeisComP modules not needed for status/latency calculation while using real slclient.py
import importlib.util
slclient_spec = importlib.util.spec_from_file_location("seiscomp.slclient", os.path.join(slmon_dir, "slclient.py"))
mseedlite_stub = types.ModuleType("seiscomp.mseedlite")
mseedlite_stub.Input = object
myconfig_spec = importlib.util.spec_from_file_location("seiscomp.myconfig", os.path.join(slmon_dir, "myconfig.py"))
myconfig_mod = importlib.util.module_from_spec(myconfig_spec)
myconfig_spec.loader.exec_module(myconfig_mod)

slclient_mod = importlib.util.module_from_spec(slclient_spec)
kernel_mod = types.ModuleType("seiscomp.kernel")
kernel_mod.Module = object
config_mod = types.ModuleType("seiscomp.config")

seiscomp_pkg = types.ModuleType("seiscomp")
seiscomp_pkg.mseedlite = mseedlite_stub
seiscomp_pkg.myconfig = myconfig_mod
seiscomp_pkg.slclient = slclient_mod
seiscomp_pkg.kernel = kernel_mod
seiscomp_pkg.config = config_mod

sys.modules["seiscomp"] = seiscomp_pkg
sys.modules["seiscomp.mseedlite"] = mseedlite_stub
sys.modules["seiscomp.myconfig"] = myconfig_mod
sys.modules["seiscomp.slclient"] = slclient_mod
sys.modules["seiscomp.kernel"] = kernel_mod
sys.modules["seiscomp.config"] = config_mod

slclient_spec.loader.exec_module(slclient_mod)

slmon2_spec = importlib.util.spec_from_file_location("slmon2", os.path.join(slmon_dir, "slmon2.py"))
slmon2 = importlib.util.module_from_spec(slmon2_spec)
slmon2_spec.loader.exec_module(slmon2)

payload = json.loads(sys.stdin.read())
status_names = [s["name"] for s in slmon2.STATUS_STYLES]

def to_severity(name):
    if name == "good":
        return "ok"
    if name in ("delayed", "long-delayed", "very-delayed", "hour-delayed", "warning"):
        return "warn"
    if name in ("critical", "day-delayed", "multi-day", "three-day", "four-day"):
        return "critical"
    return "offline"

tier_checks = []
for c in payload["cases"]:
    secs = c["seconds"]
    band = c["band"]
    arg_secs = 10**9 if secs is None else secs
    st = slmon2.get_status_from_seconds(arg_secs, band)
    tier_checks.append({
        "seconds": secs,
        "band": band,
        "status": st,
        "tier": status_names.index(st),
        "severity": to_severity(st),
    })

fixed_now = datetime.fromisoformat(payload["now_iso"].replace("Z", ""))
class FixedDatetime(datetime):
    @classmethod
    def utcnow(cls):
        return fixed_now
slmon2.datetime = FixedDatetime

sd = slmon2.StatusDict()
for idx, item in enumerate(payload["streams"]):
    d = slmon2.Status()
    d.net = item["net"]
    d.sta = item["sta"]
    d.loc = item["loc"]
    d.cha = item["cha"]
    d.typ = item["typ"]
    d.last_data = datetime.fromisoformat(item["last_data"].replace("Z", "")) if item["last_data"] else None
    d.last_feed = datetime.fromisoformat(item["last_feed"].replace("Z", "")) if item["last_feed"] else None
    sd[f"{d.net}.{d.sta}.{d.loc}.{d.cha}.{d.typ}.{idx}"] = d

raw_json = json.loads(sd.to_json())
rollup_stations = [
    {
        "id": st["id"],
        "primary_channel_type": st["primaryChannelType"],
        "status": st["status"],
        "latency": st["latency"],
    }
    for st in sorted(raw_json, key=lambda x: x["id"])
]

print(json.dumps({
    "tier_checks": tier_checks,
    "rollup_stations": rollup_stations,
}))
"#;

    let input_json = serde_json::json!({
        "cases": cases.iter().map(|(secs, band)| serde_json::json!({
            "seconds": secs,
            "band": band,
        })).collect::<Vec<_>>(),
        "now_iso": now_iso,
        "streams": streams.iter().map(|(net, sta, loc, cha, typ, ld, lf)| serde_json::json!({
            "net": net,
            "sta": sta,
            "loc": loc,
            "cha": cha,
            "typ": typ,
            "last_data": ld,
            "last_feed": lf,
        })).collect::<Vec<_>>(),
    });

    let mut child = Command::new("python3")
        .arg("-c")
        .arg(script)
        .env("SLMON_ORACLE_DIR", slmon_dir)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn python3");

    {
        use std::io::Write;
        let stdin = child.stdin.as_mut().expect("stdin");
        stdin
            .write_all(input_json.to_string().as_bytes())
            .expect("write stdin");
    }

    let output = child.wait_with_output().expect("wait python3");
    assert!(
        output.status.success(),
        "python3 oracle failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("parse oracle JSON")
}

#[test]
fn differential_slmon2_tiers_and_station_rollup_match_python_oracle() {
    let Some(slmon_dir) = resolve_slmon_oracle_dir() else {
        return;
    };

    let cases: Vec<(Option<f64>, &str)> = vec![
        (Some(-5.0), "HH"),
        (Some(0.0), "HH"),
        (Some(60.0), "HH"),
        (Some(60.5), "HH"),
        (Some(600.0), "BH"),
        (Some(600.5), "BH"),
        (Some(1800.0), "SH"),
        (Some(1800.5), "SH"),
        (Some(3600.5), "EH"),
        (Some(7200.5), "HH"),
        (Some(21600.0), "HH"),
        (Some(21600.5), "HH"),
        (Some(86400.5), "HH"),
        (Some(172800.5), "BH"),
        (Some(259200.5), "SH"),
        (Some(345600.5), "EH"),
        (Some(432000.0), "HH"),
        (Some(432000.5), "HH"),
        (None, "HH"),
        // LH lenient thresholds
        (Some(1800.0), "LH"),
        (Some(1800.5), "LH"),
        (Some(3600.5), "LH"),
        (Some(10800.5), "LH"),
        (Some(21600.5), "LH"),
        (Some(43200.5), "LH"),
        (Some(86400.0), "LH"),
        (Some(86400.5), "LH"),
        (Some(259200.5), "LH"),
        (Some(345600.5), "LH"),
        (Some(432000.5), "LH"),
        (Some(518400.5), "LH"),
        (Some(604800.0), "LH"),
        (Some(604800.5), "LH"),
        (None, "LH"),
    ];

    let now_iso = "2026-11-24T06:00:00Z";
    let streams = vec![
        // GE_APE: has HH (10s & 120s -> worst HH = 120s delayed/warn) and BH (90000s) -> HH wins priority
        (
            "GE",
            "APE",
            "00",
            "HHZ",
            "D",
            Some("2026-11-24T05:59:50Z"),
            Some("2026-11-24T05:59:52Z"),
        ),
        (
            "GE",
            "APE",
            "00",
            "HHN",
            "D",
            Some("2026-11-24T05:58:00Z"),
            Some("2026-11-24T05:58:05Z"),
        ),
        (
            "GE",
            "APE",
            "00",
            "BHZ",
            "D",
            Some("2026-11-23T05:00:00Z"),
            Some("2026-11-23T05:00:00Z"),
        ),
        // IU_ANMO: only LHZ (1200s -> good under LH threshold!) and VMZ (other) -> LH wins over other
        (
            "IU",
            "ANMO",
            "00",
            "LHZ",
            "D",
            Some("2026-11-24T05:40:00Z"),
            Some("2026-11-24T05:40:03Z"),
        ),
        (
            "IU",
            "ANMO",
            "00",
            "VMZ",
            "D",
            Some("2026-11-24T00:00:00Z"),
            Some("2026-11-24T00:00:00Z"),
        ),
        // XX_DEAD: BHZ missing last_data -> unavailable (offline)
        ("XX", "DEAD", "00", "BHZ", "D", None, None),
    ];

    let oracle = run_python_slmon2_oracle(&slmon_dir, &cases, now_iso, &streams);
    let thresholds = ThresholdsConfig::default();

    for check in &oracle.tier_checks {
        let band = ChannelBand::from_channel(&format!("{}Z", check.band));
        let rust_tier = slmon_tier(check.seconds, band);
        let rust_status = slmon_status_name(rust_tier);
        let rust_sev = classify_severity(check.seconds, band, &thresholds);
        assert_eq!(
            rust_tier, check.tier,
            "tier mismatch for ({:?}, {})",
            check.seconds, check.band
        );
        assert_eq!(
            rust_status, check.status,
            "status mismatch for ({:?}, {})",
            check.seconds, check.band
        );
        assert_eq!(
            rust_sev.as_str(),
            check.severity,
            "severity mismatch for ({:?}, {})",
            check.seconds,
            check.band
        );
    }

    let now_ns = crust_mseed::NsTime::parse_str(now_iso)
        .expect("parse now")
        .as_nanos();
    for py_sta in &oracle.rollup_stations {
        let (net, sta) = py_sta.id.split_once('_').expect("net_sta");
        let inputs: Vec<StreamRollupInput> = streams
            .iter()
            .filter(|s| s.0 == net && s.1 == sta)
            .map(|s| {
                let ld =
                    s.5.map(|t| crust_mseed::NsTime::parse_str(t).unwrap().as_nanos());
                let lf =
                    s.6.map(|t| crust_mseed::NsTime::parse_str(t).unwrap().as_nanos());
                StreamRollupInput {
                    band: ChannelBand::from_channel(s.3),
                    latencies: compute_latencies(now_ns, ld, lf),
                }
            })
            .collect();
        let rollup = rollup_station(&inputs, &thresholds);
        assert_eq!(
            rollup.primary_band.map(|b| b.as_str()).unwrap_or("none"),
            py_sta.primary_channel_type,
            "primary band mismatch for {}",
            py_sta.id
        );
        assert_eq!(
            rollup.slmon_status, py_sta.status,
            "slmon status mismatch for {}",
            py_sta.id
        );
        let rust_lat = rollup
            .latencies
            .data_latency_secs
            .unwrap_or(crust_watcher::latency::MISSING_LATENCY_SECS);
        assert!(
            (rust_lat - py_sta.latency).abs() < 1e-6,
            "latency mismatch for {}: rust={} py={}",
            py_sta.id,
            rust_lat,
            py_sta.latency
        );
    }
}

#[test]
fn three_latency_calculation_and_custom_band_thresholds() {
    let now_ns = crust_mseed::NsTime::parse_str("2026-11-24T06:00:00Z")
        .unwrap()
        .as_nanos();
    let last_data_ns = crust_mseed::NsTime::parse_str("2026-11-24T05:59:45Z")
        .unwrap()
        .as_nanos();
    let last_feed_ns = crust_mseed::NsTime::parse_str("2026-11-24T05:59:55Z")
        .unwrap()
        .as_nanos();

    let triple: LatencyTriple = compute_latencies(now_ns, Some(last_data_ns), Some(last_feed_ns));
    assert_eq!(triple.data_latency_secs, Some(15.0));
    assert_eq!(triple.feed_latency_secs, Some(5.0));
    assert_eq!(triple.diff_latency_secs, Some(10.0));

    let mut cfg = ThresholdsConfig::default();
    cfg.bands.insert(
        "HH".to_string(),
        BandThresholds {
            warn_secs: 10.0,
            critical_secs: 30.0,
            offline_secs: 60.0,
        },
    );
    let rollup = rollup_station(
        &[StreamRollupInput {
            band: ChannelBand::Hh,
            latencies: triple,
        }],
        &cfg,
    );
    assert_eq!(rollup.status.as_str(), "warn");
}
