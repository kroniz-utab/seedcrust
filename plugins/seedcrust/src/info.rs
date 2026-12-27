use std::collections::BTreeMap;

use crust_mseed::{NsTime, SourceId, Subseconds, TimeFormat};
use crust_slink_proto::{InfoLevel, glob_match, v3_wire_seq};
use serde_json::json;

use crate::auth::{AuthIdentity, Authenticator};
use crate::drivers::health::DriverStatus;
use crate::ringbuffer::{RingBuffer, StationRingStats};
use crate::scope::{ScopeState, VisibleStationMeta, split_net_sta};

#[derive(Debug, Clone)]
pub struct ServerMetadata {
    pub software: String,
    pub organization: String,
    pub started_iso: String,
    pub capabilities: Vec<String>,
    /// Driver health for `INFO CONNECTIONS` / `INFO ALL`: set for loopback callers only.
    pub drivers: Option<Vec<DriverStatus>>,
}

/// Active client connection metadata reported in `INFO CONNECTIONS` / `INFO ALL`.
#[derive(Debug, Clone)]
pub struct ConnectionInfo {
    pub host: String,
    pub port: u16,
    pub ctime: String,
    pub protocol: String,
    pub user_agent: Option<String>,
    pub phase: String,
    pub stations: Vec<String>,
}

/// Build the SeedLink v3 `CAT` plaintext listing strictly filtered by `ScopeState` and `Authenticator`.
pub fn build_cat_response(
    ring: &RingBuffer,
    scope: &ScopeState,
    auth: &Authenticator,
    identity: Option<&AuthIdentity>,
) -> Vec<u8> {
    let stations = collect_visible_stations(ring, scope, auth, identity);
    let mut out = String::new();
    for (meta, _) in stations {
        let net = if meta.network.is_empty() {
            "XX"
        } else {
            meta.network.as_str()
        };
        out.push_str(&format!(
            "{net:>2} {:<5} {}\r\n",
            meta.station, meta.description
        ));
    }
    out.push_str("END");
    out.into_bytes()
}

/// Build a SeedLink v3 XML `INFO` payload for `level` strictly filtered by `ScopeState` and `Authenticator`.
pub fn build_v3_info_xml(
    meta: &ServerMetadata,
    ring: &RingBuffer,
    scope: &ScopeState,
    auth: &Authenticator,
    identity: Option<&AuthIdentity>,
    connections: &[ConnectionInfo],
    level: InfoLevel,
) -> String {
    let mut xml = String::with_capacity(1024);
    xml.push_str("<?xml version=\"1.0\"?>\n");
    xml.push_str(&format!(
        "<seedlink software=\"{}\" organization=\"{}\" started=\"{}\"",
        escape_xml(&meta.software),
        escape_xml(&meta.organization),
        escape_xml(&meta.started_iso),
    ));

    let include_caps = matches!(level, InfoLevel::Capabilities | InfoLevel::All);
    let include_stations = matches!(
        level,
        InfoLevel::Stations
            | InfoLevel::Streams
            | InfoLevel::Gaps
            | InfoLevel::Connections
            | InfoLevel::All
    );
    let include_streams = matches!(level, InfoLevel::Streams | InfoLevel::Gaps | InfoLevel::All);
    let include_connections = matches!(level, InfoLevel::Connections | InfoLevel::All);

    if !include_caps && !include_stations && !include_connections {
        xml.push_str("/>");
        return xml;
    }
    xml.push('>');

    if include_caps {
        for cap in &meta.capabilities {
            xml.push_str(&format!("<capability name=\"{}\"/>", escape_xml(cap)));
        }
    }

    if include_stations {
        let stations = collect_visible_stations(ring, scope, auth, identity);
        for (st_meta, ring_stats) in stations {
            let begin_seq = ring_stats
                .map(|s| format!("{:06X}", v3_wire_seq(s.begin_seq)))
                .unwrap_or_else(|| "000000".to_string());
            let end_seq = ring_stats
                .map(|s| format!("{:06X}", v3_wire_seq(s.end_seq)))
                .unwrap_or_else(|| "000000".to_string());

            xml.push_str(&format!(
                "<station name=\"{}\" network=\"{}\" description=\"{}\" begin_seq=\"{}\" end_seq=\"{}\" stream_check=\"enabled\"",
                escape_xml(&st_meta.station),
                escape_xml(&st_meta.network),
                escape_xml(&st_meta.description),
                begin_seq,
                end_seq,
            ));

            if include_streams && let Some(stats) = ring_stats {
                xml.push('>');
                for stream in stats.streams.values() {
                    let begin_t = format_iso_z(stream.begin_time);
                    let end_t = format_iso_z(stream.end_time);
                    xml.push_str(&format!(
                        "<stream location=\"{}\" seedname=\"{}\" type=\"{}\" begin_time=\"{}\" end_time=\"{}\" begin_recno=\"{:06}\" end_recno=\"{:06}\" gap_check=\"disabled\" gap_treshold=\"0\"/>",
                        escape_xml(&stream.location),
                        escape_xml(&stream.channel),
                        escape_xml(&stream.data_type.to_string()),
                        escape_xml(&begin_t),
                        escape_xml(&end_t),
                        stream.begin_seq,
                        stream.end_seq,
                    ));
                }
                xml.push_str("</station>");
            } else {
                xml.push_str("/>");
            }
        }
    }

    if include_connections {
        let visible_conns = filter_visible_connections(connections, scope, auth, identity);
        for conn in visible_conns {
            let ua = conn.user_agent.as_deref().unwrap_or("");
            let stations = conn.stations.join(",");
            xml.push_str(&format!(
                "<connection host=\"{}\" port=\"{}\" ctime=\"{}\" protocol=\"{}\" user_agent=\"{}\" phase=\"{}\" stations=\"{}\"/>",
                escape_xml(&conn.host),
                conn.port,
                escape_xml(&conn.ctime),
                escape_xml(&conn.protocol),
                escape_xml(ua),
                escape_xml(&conn.phase),
                escape_xml(&stations),
            ));
        }
    }

    xml.push_str("</seedlink>");
    xml
}

/// Build an FDSN SeedLink v4 JSON `INFO` payload for `level` and optional `filter`, strictly
/// filtered by `ScopeState` and `Authenticator`.
#[allow(clippy::too_many_arguments)]
pub fn build_v4_info_json(
    meta: &ServerMetadata,
    ring: &RingBuffer,
    scope: &ScopeState,
    auth: &Authenticator,
    identity: Option<&AuthIdentity>,
    connections: &[ConnectionInfo],
    level: InfoLevel,
    filter: Option<&str>,
) -> Vec<u8> {
    let mut obj = serde_json::Map::new();
    obj.insert("software".to_string(), json!(meta.software));
    obj.insert("organization".to_string(), json!(meta.organization));
    obj.insert("started".to_string(), json!(meta.started_iso));
    // Additive: lets clients detect a recreated ring (sequence space restart); old clients ignore it.
    obj.insert(
        "ring_epoch".to_string(),
        json!(format!("{:016x}", ring.epoch())),
    );

    if matches!(level, InfoLevel::Capabilities | InfoLevel::All) {
        obj.insert("capabilities".to_string(), json!(meta.capabilities));
    }

    if matches!(level, InfoLevel::Formats | InfoLevel::All) {
        obj.insert(
            "formats".to_string(),
            json!([
                {"format": "2", "subformat": "D"},
                {"format": "3", "subformat": "D"},
                {"format": "J", "subformat": "I"},
                {"format": "J", "subformat": "E"},
            ]),
        );
    }

    if matches!(
        level,
        InfoLevel::Stations
            | InfoLevel::Streams
            | InfoLevel::Gaps
            | InfoLevel::Connections
            | InfoLevel::All
    ) {
        let include_streams =
            matches!(level, InfoLevel::Streams | InfoLevel::Gaps | InfoLevel::All);
        let stations = collect_visible_stations(ring, scope, auth, identity);
        let mut st_json = Vec::new();
        for (st_meta, ring_stats) in stations {
            if let Some(pat) = filter
                && !glob_match(&st_meta.station_id, pat)
            {
                continue;
            }
            let mut st_entry = serde_json::Map::new();
            st_entry.insert("id".to_string(), json!(st_meta.station_id));
            st_entry.insert("network".to_string(), json!(st_meta.network));
            st_entry.insert("station".to_string(), json!(st_meta.station));
            st_entry.insert("description".to_string(), json!(st_meta.description));
            if let Some(stats) = ring_stats {
                st_entry.insert("start_seq".to_string(), json!(stats.begin_seq));
                st_entry.insert("end_seq".to_string(), json!(stats.end_seq));
                if include_streams {
                    let streams: Vec<serde_json::Value> = stats
                        .streams
                        .values()
                        .map(|s| {
                            let sid = format_v4_stream_id(
                                &st_meta.network,
                                &st_meta.station,
                                &s.location,
                                &s.channel,
                            );
                            json!({
                                "id": sid,
                                "format": format!("{}{}", s.mseed_version, s.data_type),
                                "start_time": format_iso_z(s.begin_time),
                                "end_time": format_iso_z(s.end_time),
                                "start_seq": s.begin_seq,
                                "end_seq": s.end_seq,
                            })
                        })
                        .collect();
                    st_entry.insert("stream".to_string(), json!(streams));
                }
            } else if include_streams {
                st_entry.insert("stream".to_string(), json!([]));
            }
            st_json.push(serde_json::Value::Object(st_entry));
        }
        obj.insert("station".to_string(), serde_json::Value::Array(st_json));
    }

    if matches!(level, InfoLevel::Connections | InfoLevel::All) {
        let visible_conns = filter_visible_connections(connections, scope, auth, identity);
        let conns_json: Vec<serde_json::Value> = visible_conns
            .into_iter()
            .map(|c| {
                json!({
                    "host": c.host,
                    "port": c.port,
                    "ctime": c.ctime,
                    "protocol": c.protocol,
                    "user_agent": c.user_agent,
                    "phase": c.phase,
                    "stations": c.stations,
                })
            })
            .collect();
        obj.insert(
            "connections".to_string(),
            serde_json::Value::Array(conns_json),
        );
        if let Some(drivers) = &meta.drivers {
            obj.insert("drivers".to_string(), drivers_json(drivers));
        }
    }

    serde_json::to_vec(&serde_json::Value::Object(obj)).unwrap_or_else(|_| b"{}".to_vec())
}

fn system_time_iso(t: std::time::SystemTime) -> Option<String> {
    let since = t.duration_since(std::time::UNIX_EPOCH).ok()?;
    let ns = NsTime::from_unix_secs(i64::try_from(since.as_secs()).ok()?, since.subsec_nanos());
    ns.ok().map(format_iso_z)
}

fn drivers_json(drivers: &[DriverStatus]) -> serde_json::Value {
    let rows = drivers.iter().map(|d| {
        json!({
            "name": d.name,
            "running": d.running,
            "last_record": d.last_record.and_then(system_time_iso),
            "reconnects": d.reconnects,
            "last_error": d.last_error,
            "problem": d.problem,
        })
    });
    serde_json::Value::Array(rows.collect())
}

fn format_v4_stream_id(network: &str, station: &str, location: &str, channel: &str) -> String {
    if let Ok(sid) = SourceId::from_nslc(network, station, location, channel) {
        return format!(
            "{}_{}_{}_{}",
            sid.location(),
            sid.band(),
            sid.source(),
            sid.subsource()
        );
    }
    if channel.contains('_') {
        format!("{location}_{channel}")
    } else if channel.chars().count() == 3 {
        let mut ch = channel.chars();
        let b = ch.next().unwrap_or_default();
        let s = ch.next().unwrap_or_default();
        let ss = ch.next().unwrap_or_default();
        format!("{location}_{b}_{s}_{ss}")
    } else {
        format!("{location}_{channel}")
    }
}

fn filter_visible_connections(
    connections: &[ConnectionInfo],
    scope: &ScopeState,
    auth: &Authenticator,
    identity: Option<&AuthIdentity>,
) -> Vec<ConnectionInfo> {
    if auth.require_auth() && identity.is_none() {
        return Vec::new();
    }
    connections
        .iter()
        .map(|conn| {
            let mut filtered = conn.clone();
            filtered.stations.retain(|s| {
                s == "*" || (scope.is_station_visible(s) && auth.allows_station(identity, s))
            });
            filtered
        })
        .collect()
}

fn collect_visible_stations<'a>(
    ring: &'a RingBuffer,
    scope: &ScopeState,
    auth: &Authenticator,
    identity: Option<&AuthIdentity>,
) -> Vec<(VisibleStationMeta, Option<&'a StationRingStats>)> {
    let ring_stations = ring.station_stats();
    let (inv_mapped, inv_visible) = scope.inventory_visible_stations();

    let mut combined: BTreeMap<String, (VisibleStationMeta, Option<&'a StationRingStats>)> =
        BTreeMap::new();

    if inv_mapped {
        for meta in inv_visible {
            if !auth.allows_station(identity, &meta.station_id) {
                continue;
            }
            let stats = ring_stations.get(&meta.station_id);
            combined.insert(meta.station_id.clone(), (meta, stats));
        }
    } else {
        for (sid, stats) in ring_stations {
            if !scope.is_station_visible(sid) || !auth.allows_station(identity, sid) {
                continue;
            }
            let (net, sta) = split_net_sta(sid);
            let meta = VisibleStationMeta {
                station_id: sid.clone(),
                network: net.to_string(),
                station: sta.to_string(),
                description: format!("{net}.{sta}"),
            };
            combined.insert(sid.clone(), (meta, Some(stats)));
        }
    }

    combined.into_values().collect()
}

fn format_iso_z(t: NsTime) -> String {
    t.format(TimeFormat::IsoMonthDayZ, Subseconds::NanoMicroNone)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

fn escape_xml(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}
