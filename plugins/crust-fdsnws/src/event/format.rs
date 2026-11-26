use std::io::Cursor;

use crust_mseed::{NsTime, Subseconds, TimeFormat};
use quick_xml::Writer;
use quick_xml::events::{BytesDecl, BytesEnd, BytesStart, BytesText, Event};
use serde_json::{Value, json};

use crate::config::{EventsConfig, ServicesConfig};
use crate::error::current_utc_nstime;
use crate::event::driver::{EventError, EventRecord};
use crate::event::quakeml::filter_quakeml_event_xml;
use crate::server::EVENT_VERSION;

/// Canonical 14-column FDSN `fdsnws-event` v1.2 `format=text` header line.
pub const EVENT_TEXT_HEADER: &str = "#EventID|Time|Latitude|Longitude|Depth/km|Author|Catalog|Contributor|ContributorID|MagType|Magnitude|MagAuthor|EventLocationName|EventType\n";

/// Options controlling QuakeML 1.2 XML filtering and indentation.
#[derive(Debug, Clone, Copy, Default)]
pub struct QuakeMlRenderOptions {
    pub include_all_origins: bool,
    pub include_all_magnitudes: bool,
    pub include_arrivals: bool,
    pub hide_comments: bool,
    pub hide_station_magnitudes: bool,
    pub formatted: bool,
}

impl QuakeMlRenderOptions {
    pub fn from_config(
        events_cfg: &EventsConfig,
        include_all_origins: bool,
        include_all_magnitudes: bool,
        include_arrivals: bool,
        formatted: bool,
    ) -> Self {
        Self {
            include_all_origins,
            include_all_magnitudes,
            include_arrivals,
            hide_comments: events_cfg.hide_comments,
            hide_station_magnitudes: events_cfg.hide_station_magnitudes,
            formatted,
        }
    }
}

/// Format an `NsTime` nanosecond instant as an ISO-8601 UTC string for `format=text`
/// (trimmed fractional seconds, no trailing `Z`, matching FDSN / SeisComP `event-1.txt`).
pub fn format_event_text_time(ns: i64) -> String {
    let raw = NsTime(ns)
        .format(TimeFormat::IsoMonthDay, Subseconds::NanoNone)
        .unwrap_or_else(|_| "1970-01-01T00:00:00".to_string());
    if let Some((head, frac)) = raw.split_once('.') {
        let trimmed = frac.trim_end_matches('0');
        if trimmed.is_empty() {
            head.to_string()
        } else {
            format!("{head}.{trimmed}")
        }
    } else {
        raw
    }
}

/// Format an `NsTime` nanosecond instant as an ISO-8601 UTC string with trailing `Z`.
pub fn format_iso_utc_z(ns: i64) -> String {
    format!("{}Z", format_event_text_time(ns))
}

fn sanitize_text_cell(raw: &str) -> String {
    raw.replace(['|', '\r', '\n'], " ")
}

/// Render matching events in the 14-column FDSN `fdsnws-event` v1.2 `format=text` format.
pub fn render_events_text(events: &[EventRecord]) -> String {
    let mut out = String::with_capacity(EVENT_TEXT_HEADER.len() + events.len() * 140);
    out.push_str(EVENT_TEXT_HEADER);
    for ev in events {
        let time = format_event_text_time(ev.origin_time_ns);
        let depth = ev.depth_km.map(|d| format!("{d}")).unwrap_or_default();
        let mag_type = ev.mag_type.as_deref().unwrap_or("");
        let mag_val = ev.magnitude.map(|m| format!("{m}")).unwrap_or_default();
        let ev_type = ev.event_type.as_deref().unwrap_or("");

        out.push_str(&sanitize_text_cell(&ev.public_id));
        out.push('|');
        out.push_str(&time);
        out.push('|');
        out.push_str(&ev.latitude.to_string());
        out.push('|');
        out.push_str(&ev.longitude.to_string());
        out.push('|');
        out.push_str(&depth);
        out.push('|');
        out.push_str(&sanitize_text_cell(&ev.author));
        out.push('|');
        out.push_str(&sanitize_text_cell(&ev.catalog));
        out.push('|');
        out.push_str(&sanitize_text_cell(&ev.contributor));
        out.push('|');
        out.push_str(&sanitize_text_cell(&ev.public_id));
        out.push('|');
        out.push_str(&sanitize_text_cell(mag_type));
        out.push('|');
        out.push_str(&mag_val);
        out.push('|');
        out.push_str(&sanitize_text_cell(&ev.mag_author));
        out.push('|');
        out.push_str(&sanitize_text_cell(&ev.region_name));
        out.push('|');
        out.push_str(&sanitize_text_cell(ev_type));
        out.push('\n');
    }
    out
}

/// Render matching events as a QuakeML 1.2 XML document (`http://quakeml.org/xmlns/bed/1.2`).
pub fn render_events_quakeml(
    events: &[EventRecord],
    services_cfg: &ServicesConfig,
    opts: QuakeMlRenderOptions,
) -> Result<String, EventError> {
    let authority = sanitize_smi_authority(&services_cfg.agency_id, &services_cfg.source);
    let ep_public_id = format!("smi:{authority}/EventParameters");
    let nl = if opts.formatted { "\n" } else { "" };
    let ind1 = if opts.formatted { "  " } else { "" };
    let ind2 = if opts.formatted { "    " } else { "" };

    let mut out = String::with_capacity(512 + events.len() * 1024);
    out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
    out.push_str(nl);
    out.push_str(
        "<q:quakeml xmlns=\"http://quakeml.org/xmlns/bed/1.2\" xmlns:q=\"http://quakeml.org/xmlns/quakeml/1.2\">",
    );
    out.push_str(nl);
    out.push_str(ind1);
    out.push_str("<eventParameters publicID=\"");
    out.push_str(&escape_xml_attr(&ep_public_id));
    out.push_str("\">");
    out.push_str(nl);

    for ev in events {
        let filtered = filter_quakeml_event_xml(
            &ev.quakeml_event_xml,
            ev.preferred_origin_id.as_deref(),
            ev.preferred_magnitude_id.as_deref(),
            opts,
        )?;
        if opts.formatted {
            for line in filtered.lines() {
                out.push_str(ind2);
                out.push_str(line);
                out.push('\n');
            }
        } else {
            out.push_str(&filtered);
        }
    }

    let created = format_iso_utc_z(current_utc_nstime().as_nanos());
    let agency = services_cfg.agency_id.trim();
    let source = services_cfg.source.trim();
    if !agency.is_empty() || !source.is_empty() {
        out.push_str(ind2);
        out.push_str("<creationInfo>");
        if !agency.is_empty() {
            out.push_str("<agencyID>");
            out.push_str(&escape_xml_text(agency));
            out.push_str("</agencyID>");
        }
        if !source.is_empty() {
            out.push_str("<author>");
            out.push_str(&escape_xml_text(source));
            out.push_str("</author>");
        }
        out.push_str("<creationTime>");
        out.push_str(&created);
        out.push_str("</creationTime></creationInfo>");
        out.push_str(nl);
    }

    out.push_str(ind1);
    out.push_str("</eventParameters>");
    out.push_str(nl);
    out.push_str("</q:quakeml>");
    out.push_str(nl);
    Ok(out)
}

/// Render matching events as an RFC 7946 GeoJSON `FeatureCollection` (gated by `[services].event_geojson`).
pub fn render_events_geojson(events: &[EventRecord], services_cfg: &ServicesConfig) -> Value {
    let generated = format_iso_utc_z(current_utc_nstime().as_nanos());
    let title = format!("{} fdsnws-event", services_cfg.source.trim());

    let features: Vec<Value> = events
        .iter()
        .map(|ev| {
            let coords = match ev.depth_km {
                Some(depth) => json!([ev.longitude, ev.latitude, depth]),
                None => json!([ev.longitude, ev.latitude]),
            };
            json!({
                "type": "Feature",
                "id": ev.public_id,
                "geometry": {
                    "type": "Point",
                    "coordinates": coords,
                },
                "properties": {
                    "publicId": ev.public_id,
                    "time": format_iso_utc_z(ev.origin_time_ns),
                    "updated": format_iso_utc_z(ev.updated_ns),
                    "mag": ev.magnitude,
                    "magType": ev.mag_type,
                    "magAuthor": non_empty_opt(&ev.mag_author),
                    "place": non_empty_opt(&ev.region_name),
                    "type": ev.event_type,
                    "author": non_empty_opt(&ev.author),
                    "catalog": non_empty_opt(&ev.catalog),
                    "contributor": non_empty_opt(&ev.contributor),
                    "contributorId": ev.public_id,
                }
            })
        })
        .collect();

    json!({
        "type": "FeatureCollection",
        "metadata": {
            "generated": generated,
            "title": title,
            "api": EVENT_VERSION,
            "count": features.len(),
        },
        "features": features,
    })
}

/// Render `GET /fdsnws/event/1/catalogs` XML document (`<Catalogs>`).
pub fn render_catalogs_xml(catalogs: &[String]) -> String {
    render_simple_list_xml("Catalogs", "Catalog", catalogs)
}

/// Render `GET /fdsnws/event/1/contributors` XML document (`<Contributors>`).
pub fn render_contributors_xml(contributors: &[String]) -> String {
    render_simple_list_xml("Contributors", "Contributor", contributors)
}

fn render_simple_list_xml(root: &str, item_tag: &str, items: &[String]) -> String {
    let mut writer = Writer::new_with_indent(Cursor::new(Vec::new()), b' ', 2);
    let _ = writer.write_event(Event::Decl(BytesDecl::new("1.0", Some("UTF-8"), None)));
    let _ = writer.write_event(Event::Start(BytesStart::new(root)));
    for item in items {
        let _ = writer.write_event(Event::Start(BytesStart::new(item_tag)));
        let _ = writer.write_event(Event::Text(BytesText::new(item)));
        let _ = writer.write_event(Event::End(BytesEnd::new(item_tag)));
    }
    let _ = writer.write_event(Event::End(BytesEnd::new(root)));
    let bytes = writer.into_inner().into_inner();
    String::from_utf8(bytes).unwrap_or_else(|_| format!("<{root}/>"))
}

fn non_empty_opt(s: &str) -> Option<&str> {
    if s.is_empty() { None } else { Some(s) }
}

fn sanitize_smi_authority(agency_id: &str, source: &str) -> String {
    let candidate = if !agency_id.trim().is_empty() {
        agency_id.trim()
    } else if !source.trim().is_empty() {
        source.trim()
    } else {
        "local"
    };
    let clean: String = candidate
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '-'
            }
        })
        .collect();
    if clean.is_empty() {
        "local".to_string()
    } else {
        clean
    }
}

fn escape_xml_text(raw: &str) -> String {
    raw.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn escape_xml_attr(raw: &str) -> String {
    escape_xml_text(raw)
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}
