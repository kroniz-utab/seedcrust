use crust_mseed::NsTime;
use quick_xml::events::Event;
use quick_xml::{Reader, XmlVersion};
use serde::Deserialize;
use thiserror::Error;

/// Errors returned while parsing SeedLink v3 XML or v4 JSON `INFO` payloads.
#[derive(Debug, Error)]
pub enum InfoParseError {
    #[error("XML parse error: {0}")]
    Xml(#[from] quick_xml::Error),

    #[error("XML attribute error: {0}")]
    XmlAttr(#[from] quick_xml::events::attributes::AttrError),

    #[error("XML decode error: {0}")]
    XmlEscape(#[from] quick_xml::escape::EscapeError),

    #[error("JSON parse error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("invalid SeedLink INFO payload: {0}")]
    InvalidFormat(String),
}

/// Normalized SeedLink `INFO` response across XML v3 and JSON v4.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ParsedInfo {
    pub software: Option<String>,
    pub organization: Option<String>,
    pub started_ns: Option<i64>,
    pub stations: Vec<InfoStation>,
}

/// Station metadata extracted from `INFO STATIONS` / `INFO STREAMS` / `INFO GAPS`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct InfoStation {
    pub network: String,
    pub station: String,
    pub description: String,
    pub stream_check: bool,
    pub streams: Vec<InfoStream>,
    pub gaps: Vec<InfoGap>,
}

/// Stream window extracted from `INFO STREAMS` / `INFO GAPS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InfoStream {
    pub location: String,
    pub channel: String,
    pub data_type: String,
    pub begin_time_ns: Option<i64>,
    pub end_time_ns: Option<i64>,
}

/// Gap interval extracted from `INFO GAPS` (XML v3 or optional JSON).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InfoGap {
    pub location: String,
    pub channel: String,
    pub data_type: String,
    pub begin_time_ns: i64,
    pub end_time_ns: i64,
}

/// Parse a SeedLink v3 XML or v4 JSON `INFO` payload (`STATIONS`, `STREAMS`, `GAPS`).
pub fn parse_info_payload(bytes: &[u8]) -> Result<ParsedInfo, InfoParseError> {
    let trimmed = trim_ascii_start(bytes);
    if trimmed.is_empty() {
        return Ok(ParsedInfo::default());
    }
    if trimmed.starts_with(b"{") {
        parse_v4_json_info(trimmed)
    } else if trimmed.starts_with(b"<") {
        parse_v3_xml_info(trimmed)
    } else {
        Err(InfoParseError::InvalidFormat(
            "expected XML ('<') or JSON ('{') INFO root".into(),
        ))
    }
}

fn trim_ascii_start(mut bytes: &[u8]) -> &[u8] {
    while let Some((&b, rest)) = bytes.split_first() {
        if b.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

fn parse_timestamp_ns(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("unset") {
        return None;
    }
    NsTime::parse_str(trimmed).ok().map(NsTime::as_nanos)
}

fn parse_v3_xml_info(bytes: &[u8]) -> Result<ParsedInfo, InfoParseError> {
    let mut reader = Reader::from_reader(bytes);
    reader.config_mut().trim_text(true);

    let mut out = ParsedInfo::default();
    let mut current_station: Option<InfoStation> = None;
    let mut current_stream: Option<InfoStream> = None;

    loop {
        match reader.read_event()? {
            Event::Start(ref e) => {
                handle_xml_start(
                    e,
                    &mut out,
                    &mut current_station,
                    &mut current_stream,
                    false,
                )?;
            }
            Event::Empty(ref e) => {
                handle_xml_start(e, &mut out, &mut current_station, &mut current_stream, true)?;
            }
            Event::End(ref e) => {
                let name = e.name();
                if name.as_ref() == "stream" {
                    if let (Some(sta), Some(strm)) = (&mut current_station, current_stream.take()) {
                        sta.streams.push(strm);
                    }
                } else if name.as_ref() == "station"
                    && let Some(mut sta) = current_station.take()
                {
                    if let Some(strm) = current_stream.take() {
                        sta.streams.push(strm);
                    }
                    out.stations.push(sta);
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }

    if let Some(mut sta) = current_station.take() {
        if let Some(strm) = current_stream.take() {
            sta.streams.push(strm);
        }
        out.stations.push(sta);
    }

    Ok(out)
}

fn handle_xml_start(
    e: &quick_xml::events::BytesStart<'_>,
    out: &mut ParsedInfo,
    current_station: &mut Option<InfoStation>,
    current_stream: &mut Option<InfoStream>,
    is_empty: bool,
) -> Result<(), InfoParseError> {
    let tag = e.name();
    match tag.as_ref() {
        "seedlink" => {
            for attr in e.attributes() {
                let attr = attr?;
                let val = attr.normalized_value(XmlVersion::Implicit1_0)?;
                match attr.key.as_ref() {
                    "software" => out.software = Some(val.into_owned()),
                    "organization" => out.organization = Some(val.into_owned()),
                    "started" => out.started_ns = parse_timestamp_ns(&val),
                    _ => {}
                }
            }
        }
        "station" => {
            let mut sta = InfoStation::default();
            for attr in e.attributes() {
                let attr = attr?;
                let val = attr.normalized_value(XmlVersion::Implicit1_0)?;
                match attr.key.as_ref() {
                    "name" => sta.station = val.trim().to_string(),
                    "network" => sta.network = val.trim().to_string(),
                    "description" => sta.description = val.into_owned(),
                    "stream_check" => sta.stream_check = val.trim() == "enabled",
                    _ => {}
                }
            }
            if is_empty {
                if !sta.station.is_empty() {
                    out.stations.push(sta);
                }
            } else {
                *current_station = Some(sta);
            }
        }
        "stream" => {
            let mut location = String::new();
            let mut channel = String::new();
            let mut data_type = "D".to_string();
            let mut begin_time_ns = None;
            let mut end_time_ns = None;

            for attr in e.attributes() {
                let attr = attr?;
                let val = attr.normalized_value(XmlVersion::Implicit1_0)?;
                match attr.key.as_ref() {
                    "location" => location = val.trim().to_string(),
                    "seedname" | "channel" => channel = val.trim().to_string(),
                    "type" => data_type = val.trim().to_string(),
                    "begin_time" => begin_time_ns = parse_timestamp_ns(&val),
                    "end_time" => end_time_ns = parse_timestamp_ns(&val),
                    _ => {}
                }
            }

            let strm = InfoStream {
                location,
                channel,
                data_type,
                begin_time_ns,
                end_time_ns,
            };
            if is_empty {
                if let Some(sta) = current_station.as_mut() {
                    sta.streams.push(strm);
                }
            } else {
                *current_stream = Some(strm);
            }
        }
        "gap" => {
            let mut begin_time_ns = None;
            let mut end_time_ns = None;
            for attr in e.attributes() {
                let attr = attr?;
                let val = attr.normalized_value(XmlVersion::Implicit1_0)?;
                match attr.key.as_ref() {
                    "begin_time" => begin_time_ns = parse_timestamp_ns(&val),
                    "end_time" => end_time_ns = parse_timestamp_ns(&val),
                    _ => {}
                }
            }
            if let (Some(sta), Some(strm), Some(begin), Some(end)) = (
                current_station.as_mut(),
                current_stream.as_ref(),
                begin_time_ns,
                end_time_ns,
            ) {
                sta.gaps.push(InfoGap {
                    location: strm.location.clone(),
                    channel: strm.channel.clone(),
                    data_type: strm.data_type.clone(),
                    begin_time_ns: begin,
                    end_time_ns: end,
                });
            }
        }
        _ => {}
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct V4JsonInfo {
    #[serde(default)]
    software: Option<String>,
    #[serde(default)]
    organization: Option<String>,
    #[serde(default)]
    station: Vec<V4JsonStation>,
}

#[derive(Debug, Deserialize)]
struct V4JsonStation {
    id: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    stream: Vec<V4JsonStream>,
}

#[derive(Debug, Deserialize)]
struct V4JsonStream {
    id: String,
    #[serde(default)]
    format: Option<String>,
    #[serde(default)]
    subformat: Option<String>,
    #[serde(default)]
    start_time: Option<String>,
    #[serde(default)]
    begin_time: Option<String>,
    #[serde(default)]
    end_time: Option<String>,
    #[serde(default)]
    gap: Vec<V4JsonGap>,
}

#[derive(Debug, Deserialize)]
struct V4JsonGap {
    #[serde(default)]
    begin_time: Option<String>,
    #[serde(default)]
    start_time: Option<String>,
    #[serde(default)]
    end_time: Option<String>,
}

fn parse_v4_json_info(bytes: &[u8]) -> Result<ParsedInfo, InfoParseError> {
    let raw: V4JsonInfo = serde_json::from_slice(bytes)?;
    let mut stations = Vec::with_capacity(raw.station.len());

    for st in raw.station {
        let (network, station) = split_v4_station_id(&st.id);
        if station.is_empty() {
            continue;
        }
        let mut streams = Vec::with_capacity(st.stream.len());
        let mut gaps = Vec::new();

        for s in st.stream {
            let (location, channel) = split_v4_stream_id(&s.id);
            if channel.is_empty() {
                continue;
            }
            let data_type = extract_v4_data_type(s.format.as_deref(), s.subformat.as_deref());
            let begin_time_ns = s
                .start_time
                .as_deref()
                .or(s.begin_time.as_deref())
                .and_then(parse_timestamp_ns);
            let end_time_ns = s.end_time.as_deref().and_then(parse_timestamp_ns);

            for g in s.gap {
                let g_begin = g
                    .begin_time
                    .as_deref()
                    .or(g.start_time.as_deref())
                    .and_then(parse_timestamp_ns);
                let g_end = g.end_time.as_deref().and_then(parse_timestamp_ns);
                if let (Some(b), Some(e)) = (g_begin, g_end) {
                    gaps.push(InfoGap {
                        location: location.clone(),
                        channel: channel.clone(),
                        data_type: data_type.clone(),
                        begin_time_ns: b,
                        end_time_ns: e,
                    });
                }
            }

            streams.push(InfoStream {
                location,
                channel,
                data_type,
                begin_time_ns,
                end_time_ns,
            });
        }

        stations.push(InfoStation {
            network,
            station,
            description: st.description,
            stream_check: !streams.is_empty(),
            streams,
            gaps,
        });
    }

    Ok(ParsedInfo {
        software: raw.software,
        organization: raw.organization,
        started_ns: None,
        stations,
    })
}

fn split_v4_station_id(id: &str) -> (String, String) {
    let trimmed = id.trim();
    if let Some((net, sta)) = trimmed.split_once('_') {
        (net.trim().to_string(), sta.trim().to_string())
    } else {
        (String::new(), trimmed.to_string())
    }
}

fn split_v4_stream_id(id: &str) -> (String, String) {
    let trimmed = id.trim();
    let parts: Vec<&str> = trimmed.split('_').collect();
    match parts.as_slice() {
        [loc, b, s, ss] => (loc.trim().to_string(), format!("{b}{s}{ss}")),
        [b, s, ss] => (String::new(), format!("{b}{s}{ss}")),
        _ => (String::new(), trimmed.to_string()),
    }
}

fn extract_v4_data_type(format: Option<&str>, subformat: Option<&str>) -> String {
    if let Some(sub) = subformat.map(str::trim).filter(|s| !s.is_empty()) {
        return sub.to_string();
    }
    if let Some(fmt) = format.map(str::trim) {
        let chars: Vec<char> = fmt.chars().collect();
        if chars.len() >= 2 {
            return chars[1].to_string();
        }
    }
    "D".to_string()
}
