use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crust_mseed::NsTime;
use crust_plugin_sdk::log_structured;
use notify::{Event as NotifyEvent, RecursiveMode, Watcher};
use quick_xml::events::{BytesEnd, BytesRef, BytesStart, BytesText, Event};
use quick_xml::{Reader, Writer};
use tokio::sync::{mpsc, watch};

use crate::config::EventsConfig;
use crate::event::driver::{EventDriver, EventError, EventMagnitudeRecord, EventRecord};
use crate::event::format::QuakeMlRenderOptions;
use crate::runtime::SharedState;

type ActiveEventParse = (EventAccumulator, Writer<Cursor<Vec<u8>>>, usize);

/// Summary returned by QuakeML 1.2 file/directory import helpers and CLI `event import`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImportStats {
    pub files_scanned: usize,
    pub files_imported: usize,
    pub events_upserted: usize,
    pub files_failed: usize,
}

#[derive(Debug, Default)]
struct ParsedCreationInfo {
    agency_id: String,
    author: String,
    creation_time_ns: Option<i64>,
    modification_time_ns: Option<i64>,
}

impl ParsedCreationInfo {
    fn latest_ns(&self) -> Option<i64> {
        match (self.creation_time_ns, self.modification_time_ns) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }
}

#[derive(Debug, Default)]
struct ParsedOrigin {
    public_id: String,
    time_ns: Option<i64>,
    latitude: Option<f64>,
    longitude: Option<f64>,
    depth_meters: Option<f64>,
    creation_info: ParsedCreationInfo,
    arrival_count: i32,
}

#[derive(Debug, Default)]
struct ParsedMagnitude {
    public_id: String,
    origin_id: Option<String>,
    mag_type: String,
    value: Option<f64>,
    creation_info: ParsedCreationInfo,
}

#[derive(Debug, Default)]
struct ParsedFocalMechanism {
    public_id: String,
    creation_info: ParsedCreationInfo,
}

#[derive(Debug, Default)]
struct ParsedDescription {
    text: String,
    desc_type: String,
}

#[derive(Debug, Default)]
struct EventAccumulator {
    public_id: String,
    explicit_catalog: String,
    preferred_origin_id: Option<String>,
    preferred_magnitude_id: Option<String>,
    preferred_focal_mechanism_id: Option<String>,
    event_type: Option<String>,
    creation_info: ParsedCreationInfo,
    descriptions: Vec<ParsedDescription>,
    origins: Vec<ParsedOrigin>,
    magnitudes: Vec<ParsedMagnitude>,
    focal_mechanisms: Vec<ParsedFocalMechanism>,
    current_description: Option<ParsedDescription>,
    current_origin: Option<ParsedOrigin>,
    current_magnitude: Option<ParsedMagnitude>,
    current_fm: Option<ParsedFocalMechanism>,
    current_creation_info: Option<(CreationInfoTarget, ParsedCreationInfo)>,
    current_text: String,
    path: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CreationInfoTarget {
    Event,
    Origin,
    Magnitude,
    FocalMechanism,
    Other,
}

fn local_name(raw: &str) -> &str {
    raw.rsplit_once(':').map_or(raw, |(_, local)| local)
}

fn attr_value_ci(e: &BytesStart<'_>, target_local: &str) -> Option<String> {
    for attr in e.attributes().filter_map(Result::ok) {
        let key = local_name(attr.key.as_ref());
        if key == target_local {
            return Some(unescape_xml_entities(&attr.value));
        }
    }
    None
}

fn unescape_xml_entities(raw: &str) -> String {
    if !raw.contains('&') {
        return raw.to_string();
    }
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(amp_idx) = rest.find('&') {
        out.push_str(&rest[..amp_idx]);
        let after_amp = &rest[amp_idx + 1..];
        if let Some(semi_idx) = after_amp.find(';') {
            let entity = &after_amp[..semi_idx];
            match entity {
                "amp" => out.push('&'),
                "lt" => out.push('<'),
                "gt" => out.push('>'),
                "quot" => out.push('"'),
                "apos" => out.push('\''),
                _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                    if let Ok(code) = u32::from_str_radix(&entity[2..], 16)
                        && let Some(ch) = char::from_u32(code)
                    {
                        out.push(ch);
                    } else {
                        out.push('&');
                        out.push_str(entity);
                        out.push(';');
                    }
                }
                _ if entity.starts_with('#') => {
                    if let Ok(code) = entity[1..].parse::<u32>()
                        && let Some(ch) = char::from_u32(code)
                    {
                        out.push(ch);
                    } else {
                        out.push('&');
                        out.push_str(entity);
                        out.push(';');
                    }
                }
                _ => {
                    out.push('&');
                    out.push_str(entity);
                    out.push(';');
                }
            }
            rest = &after_amp[semi_idx + 1..];
        } else {
            out.push('&');
            rest = after_amp;
        }
    }
    out.push_str(rest);
    out
}

fn append_resolved_general_ref(ref_ev: &BytesRef<'_>, out: &mut String) {
    match ref_ev.as_ref() {
        "amp" => out.push('&'),
        "lt" => out.push('<'),
        "gt" => out.push('>'),
        "quot" => out.push('"'),
        "apos" => out.push('\''),
        _ => match ref_ev.resolve_char_ref() {
            Ok(Some(ch)) => out.push(ch),
            _ => {
                out.push('&');
                out.push_str(ref_ev.as_ref());
                out.push(';');
            }
        },
    }
}

fn collect_xmlns_bindings(e: &BytesStart<'_>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for attr in e.attributes().filter_map(Result::ok) {
        let key: &str = attr.key.as_ref();
        if key == "xmlns" || key.starts_with("xmlns:") {
            out.push((key.to_string(), unescape_xml_entities(&attr.value)));
        }
    }
    out
}

fn active_ancestor_xmlns(stack: &[Vec<(String, String)>]) -> Vec<(String, String)> {
    let mut merged: Vec<(String, String)> = Vec::new();
    for frame in stack {
        for (k, v) in frame {
            if let Some(existing) = merged.iter_mut().find(|(ek, _)| ek == k) {
                existing.1 = v.clone();
            } else {
                merged.push((k.clone(), v.clone()));
            }
        }
    }
    merged
        .into_iter()
        .filter(|(k, v)| {
            !((k == "xmlns" && v == "http://quakeml.org/xmlns/bed/1.2")
                || (k == "xmlns:q" && v == "http://quakeml.org/xmlns/quakeml/1.2"))
        })
        .collect()
}

fn parse_quakeml_time_ns(raw: &str) -> Option<i64> {
    NsTime::parse_str(raw.trim()).ok().map(NsTime::as_nanos)
}

/// Parse a QuakeML 1.2 XML string into one or more canonical [`EventRecord`] values.
///
/// Extracts nanosecond-precision origin time, coordinates, depth (converted from meters to km),
/// preferred and secondary magnitudes, catalog/contributor, event type, region description,
/// updated timestamp, counts, and preserves the verbatim canonical `<event>` XML subtree.
pub fn parse_quakeml_str(xml: &str, cfg: &EventsConfig) -> Result<Vec<EventRecord>, EventError> {
    let mut reader = Reader::from_str(xml);
    let mut events = Vec::new();
    let mut ns_stack: Vec<Vec<(String, String)>> = Vec::new();

    let mut active: Option<ActiveEventParse> = None;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let lname = local_name(e.name().as_ref()).to_string();
                if active.is_none() && lname == "event" {
                    let public_id = attr_value_ci(&e, "publicID").unwrap_or_default();
                    let explicit_catalog = attr_value_ci(&e, "catalog").unwrap_or_default();
                    if public_id.trim().is_empty() {
                        return Err(EventError::Parse(
                            "QuakeML <event> element is missing required publicID attribute"
                                .to_string(),
                        ));
                    }
                    let mut writer = Writer::new(Cursor::new(Vec::new()));
                    let extra_xmlns = active_ancestor_xmlns(&ns_stack);
                    write_cloned_start_with_attrs(&mut writer, &e, &extra_xmlns)?;
                    let acc = EventAccumulator {
                        public_id: public_id.trim().to_string(),
                        explicit_catalog: explicit_catalog.trim().to_string(),
                        path: vec!["event".to_string()],
                        ..EventAccumulator::default()
                    };
                    active = Some((acc, writer, 1));
                } else if let Some((acc, writer, depth)) = active.as_mut() {
                    *depth += 1;
                    write_cloned_start(writer, &e)?;
                    acc.on_start(&lname, &e);
                } else {
                    ns_stack.push(collect_xmlns_bindings(&e));
                }
            }
            Ok(Event::Empty(e)) => {
                if let Some((acc, writer, _)) = active.as_mut() {
                    let lname = local_name(e.name().as_ref()).to_string();
                    write_cloned_empty(writer, &e)?;
                    acc.on_empty(&lname, &e);
                }
            }
            Ok(Event::Text(t)) => {
                if let Some((acc, writer, _)) = active.as_mut() {
                    let unescaped = unescape_xml_entities(t.as_ref());
                    acc.current_text.push_str(&unescaped);
                    writer
                        .write_event(Event::Text(BytesText::new(&unescaped)))
                        .map_err(|err| EventError::Parse(err.to_string()))?;
                }
            }
            Ok(Event::GeneralRef(ref_ev)) => {
                if let Some((acc, writer, _)) = active.as_mut() {
                    append_resolved_general_ref(&ref_ev, &mut acc.current_text);
                    writer
                        .write_event(Event::GeneralRef(ref_ev.into_owned()))
                        .map_err(|err| EventError::Parse(err.to_string()))?;
                }
            }
            Ok(Event::CData(c)) => {
                if let Some((acc, writer, _)) = active.as_mut() {
                    let text = c.as_ref();
                    acc.current_text.push_str(text);
                    writer
                        .write_event(Event::Text(BytesText::new(text)))
                        .map_err(|err| EventError::Parse(err.to_string()))?;
                }
            }
            Ok(Event::End(e)) => {
                let lname = local_name(e.name().as_ref()).to_string();
                let mut finished = None;
                if let Some((acc, writer, depth)) = active.as_mut() {
                    writer
                        .write_event(Event::End(BytesEnd::new(e.name().as_ref())))
                        .map_err(|err| EventError::Parse(err.to_string()))?;
                    *depth = depth.saturating_sub(1);
                    if *depth == 0 {
                        finished = active.take();
                    } else {
                        acc.on_end(&lname);
                    }
                } else {
                    let _ = ns_stack.pop();
                }
                if let Some((acc, writer, _)) = finished {
                    let raw_bytes = writer.into_inner().into_inner();
                    let event_xml = String::from_utf8(raw_bytes).map_err(|err| {
                        EventError::Parse(format!("non-UTF-8 QuakeML event XML: {err}"))
                    })?;
                    events.push(acc.finalize(event_xml, cfg)?);
                }
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(err) => {
                return Err(EventError::Parse(format!(
                    "malformed XML at byte {}: {err}",
                    reader.error_position()
                )));
            }
        }
    }

    Ok(events)
}

fn write_cloned_start<W: Write>(
    writer: &mut Writer<W>,
    e: &BytesStart<'_>,
) -> Result<(), EventError> {
    write_cloned_start_with_attrs(writer, e, &[])
}

fn write_cloned_start_with_attrs<W: Write>(
    writer: &mut Writer<W>,
    e: &BytesStart<'_>,
    extra_attrs: &[(String, String)],
) -> Result<(), EventError> {
    let tag_name = e.name();
    let mut start = BytesStart::new(tag_name.as_ref());
    let attrs: Vec<(String, String)> = e
        .attributes()
        .filter_map(Result::ok)
        .map(|attr| {
            (
                attr.key.as_ref().to_string(),
                unescape_xml_entities(&attr.value),
            )
        })
        .collect();
    for (k, v) in &attrs {
        start.push_attribute((k.as_str(), v.as_str()));
    }
    for (k, v) in extra_attrs {
        if !attrs.iter().any(|(ak, _)| ak == k) {
            start.push_attribute((k.as_str(), v.as_str()));
        }
    }
    writer
        .write_event(Event::Start(start))
        .map_err(|err| EventError::Parse(err.to_string()))
}

fn write_cloned_empty<W: Write>(
    writer: &mut Writer<W>,
    e: &BytesStart<'_>,
) -> Result<(), EventError> {
    let tag_name = e.name();
    let mut empty = BytesStart::new(tag_name.as_ref());
    let attrs: Vec<(String, String)> = e
        .attributes()
        .filter_map(Result::ok)
        .map(|attr| {
            (
                attr.key.as_ref().to_string(),
                unescape_xml_entities(&attr.value),
            )
        })
        .collect();
    for (k, v) in &attrs {
        empty.push_attribute((k.as_str(), v.as_str()));
    }
    writer
        .write_event(Event::Empty(empty))
        .map_err(|err| EventError::Parse(err.to_string()))
}

impl EventAccumulator {
    fn on_start(&mut self, lname: &str, e: &BytesStart<'_>) {
        self.current_text.clear();
        let parent = self.path.last().map(String::as_str).unwrap_or("");
        match (parent, lname) {
            ("event", "description") => {
                self.current_description = Some(ParsedDescription::default());
            }
            ("event", "origin") => {
                self.current_origin = Some(ParsedOrigin {
                    public_id: attr_value_ci(e, "publicID")
                        .map(|s| s.trim().to_string())
                        .unwrap_or_default(),
                    ..ParsedOrigin::default()
                });
            }
            ("event", "magnitude") => {
                self.current_magnitude = Some(ParsedMagnitude {
                    public_id: attr_value_ci(e, "publicID")
                        .map(|s| s.trim().to_string())
                        .unwrap_or_default(),
                    ..ParsedMagnitude::default()
                });
            }
            ("event", "focalMechanism") => {
                self.current_fm = Some(ParsedFocalMechanism {
                    public_id: attr_value_ci(e, "publicID")
                        .map(|s| s.trim().to_string())
                        .unwrap_or_default(),
                    ..ParsedFocalMechanism::default()
                });
            }
            ("origin", "arrival") => {
                if let Some(ref mut origin) = self.current_origin {
                    origin.arrival_count = origin.arrival_count.saturating_add(1);
                }
            }
            (_, "creationInfo") => {
                let target = match parent {
                    "event" => CreationInfoTarget::Event,
                    "origin" => CreationInfoTarget::Origin,
                    "magnitude" => CreationInfoTarget::Magnitude,
                    "focalMechanism" => CreationInfoTarget::FocalMechanism,
                    _ => CreationInfoTarget::Other,
                };
                self.current_creation_info = Some((target, ParsedCreationInfo::default()));
            }
            _ => {}
        }
        self.path.push(lname.to_string());
    }

    fn on_empty(&mut self, lname: &str, _e: &BytesStart<'_>) {
        let parent = self.path.last().map(String::as_str).unwrap_or("");
        if parent == "origin"
            && lname == "arrival"
            && let Some(ref mut origin) = self.current_origin
        {
            origin.arrival_count = origin.arrival_count.saturating_add(1);
        }
    }

    fn on_end(&mut self, lname: &str) {
        let text = self.current_text.trim().to_string();
        self.current_text.clear();

        let _ = self.path.pop();
        let parent = self.path.last().map(String::as_str).unwrap_or("");
        let grandparent = self
            .path
            .len()
            .checked_sub(2)
            .and_then(|i| self.path.get(i))
            .map(String::as_str)
            .unwrap_or("");

        if parent == "creationInfo" {
            if let Some((_, ref mut ci)) = self.current_creation_info {
                match lname {
                    "agencyID" => ci.agency_id = text,
                    "author" => ci.author = text,
                    "creationTime" => ci.creation_time_ns = parse_quakeml_time_ns(&text),
                    "modificationTime" => ci.modification_time_ns = parse_quakeml_time_ns(&text),
                    _ => {}
                }
            }
            return;
        }

        if lname == "creationInfo" {
            if let Some((target, ci)) = self.current_creation_info.take() {
                match target {
                    CreationInfoTarget::Event => self.creation_info = ci,
                    CreationInfoTarget::Origin => {
                        if let Some(ref mut origin) = self.current_origin {
                            origin.creation_info = ci;
                        }
                    }
                    CreationInfoTarget::Magnitude => {
                        if let Some(ref mut mag) = self.current_magnitude {
                            mag.creation_info = ci;
                        }
                    }
                    CreationInfoTarget::FocalMechanism => {
                        if let Some(ref mut fm) = self.current_fm {
                            fm.creation_info = ci;
                        }
                    }
                    CreationInfoTarget::Other => {}
                }
            }
            return;
        }

        match (grandparent, parent, lname) {
            ("", "event", "preferredOriginID") => {
                if !text.is_empty() {
                    self.preferred_origin_id = Some(text);
                }
            }
            ("", "event", "preferredMagnitudeID") => {
                if !text.is_empty() {
                    self.preferred_magnitude_id = Some(text);
                }
            }
            ("", "event", "preferredFocalMechanismID") => {
                if !text.is_empty() {
                    self.preferred_focal_mechanism_id = Some(text);
                }
            }
            ("", "event", "type") => {
                if !text.is_empty() {
                    self.event_type = Some(text.to_ascii_lowercase());
                }
            }
            ("", "event", "description") => {
                if let Some(desc) = self.current_description.take() {
                    self.descriptions.push(desc);
                }
            }
            ("event", "description", "text") => {
                if let Some(ref mut desc) = self.current_description {
                    desc.text = text;
                }
            }
            ("event", "description", "type") => {
                if let Some(ref mut desc) = self.current_description {
                    desc.desc_type = text.to_ascii_lowercase();
                }
            }
            ("", "event", "origin") => {
                if let Some(origin) = self.current_origin.take() {
                    self.origins.push(origin);
                }
            }
            ("origin", "time", "value") => {
                if let Some(ref mut origin) = self.current_origin {
                    origin.time_ns = parse_quakeml_time_ns(&text);
                }
            }
            ("origin", "latitude", "value") => {
                if let Some(ref mut origin) = self.current_origin {
                    origin.latitude = text.parse::<f64>().ok().filter(|v| v.is_finite());
                }
            }
            ("origin", "longitude", "value") => {
                if let Some(ref mut origin) = self.current_origin {
                    origin.longitude = text.parse::<f64>().ok().filter(|v| v.is_finite());
                }
            }
            ("origin", "depth", "value") => {
                if let Some(ref mut origin) = self.current_origin {
                    origin.depth_meters = text.parse::<f64>().ok().filter(|v| v.is_finite());
                }
            }
            ("", "event", "magnitude") => {
                if let Some(mag) = self.current_magnitude.take() {
                    self.magnitudes.push(mag);
                }
            }
            ("magnitude", "mag", "value") => {
                if let Some(ref mut mag) = self.current_magnitude {
                    mag.value = text.parse::<f64>().ok().filter(|v| v.is_finite());
                }
            }
            ("event", "magnitude", "type") => {
                if let Some(ref mut mag) = self.current_magnitude {
                    mag.mag_type = text;
                }
            }
            ("event", "magnitude", "originID") => {
                if let Some(ref mut mag) = self.current_magnitude
                    && !text.is_empty()
                {
                    mag.origin_id = Some(text);
                }
            }
            ("", "event", "focalMechanism") => {
                if let Some(fm) = self.current_fm.take() {
                    self.focal_mechanisms.push(fm);
                }
            }
            _ => {}
        }
    }

    fn finalize(
        self,
        quakeml_event_xml: String,
        cfg: &EventsConfig,
    ) -> Result<EventRecord, EventError> {
        let pref_origin = self
            .preferred_origin_id
            .as_deref()
            .and_then(|id| self.origins.iter().find(|o| o.public_id == id))
            .or_else(|| self.origins.first())
            .ok_or_else(|| {
                EventError::Parse(format!(
                    "QuakeML event '{}' contains no <origin> element",
                    self.public_id
                ))
            })?;

        let origin_time_ns = pref_origin.time_ns.ok_or_else(|| {
            EventError::Parse(format!(
                "QuakeML event '{}' preferred origin is missing <time><value>",
                self.public_id
            ))
        })?;
        let latitude = pref_origin.latitude.ok_or_else(|| {
            EventError::Parse(format!(
                "QuakeML event '{}' preferred origin is missing <latitude><value>",
                self.public_id
            ))
        })?;
        let longitude = pref_origin.longitude.ok_or_else(|| {
            EventError::Parse(format!(
                "QuakeML event '{}' preferred origin is missing <longitude><value>",
                self.public_id
            ))
        })?;
        let depth_km = pref_origin.depth_meters.map(|m| m / 1000.0);

        let pref_mag = self
            .preferred_magnitude_id
            .as_deref()
            .and_then(|id| self.magnitudes.iter().find(|m| m.public_id == id))
            .or_else(|| self.magnitudes.first());

        let pref_fm = self
            .preferred_focal_mechanism_id
            .as_deref()
            .and_then(|id| self.focal_mechanisms.iter().find(|f| f.public_id == id));

        let agency_id = if !self.creation_info.agency_id.is_empty() {
            self.creation_info.agency_id.clone()
        } else if !pref_origin.creation_info.agency_id.is_empty() {
            pref_origin.creation_info.agency_id.clone()
        } else {
            String::new()
        };

        let catalog = if !self.explicit_catalog.is_empty() {
            self.explicit_catalog
        } else if !agency_id.is_empty() {
            agency_id.clone()
        } else {
            cfg.default_catalog.trim().to_string()
        };

        let contributor = if !agency_id.is_empty() {
            agency_id
        } else {
            cfg.default_contributor.trim().to_string()
        };

        let region_name = self
            .descriptions
            .iter()
            .find(|d| d.desc_type == "region name" && !d.text.is_empty())
            .or_else(|| {
                self.descriptions
                    .iter()
                    .find(|d| d.desc_type.is_empty() && !d.text.is_empty())
            })
            .map(|d| d.text.clone())
            .unwrap_or_default();

        let mut updated_candidates: Vec<i64> = Vec::new();
        if let Some(t) = self.creation_info.latest_ns() {
            updated_candidates.push(t);
        }
        if let Some(t) = pref_origin.creation_info.latest_ns() {
            updated_candidates.push(t);
        }
        if let Some(m) = pref_mag
            && let Some(t) = m.creation_info.latest_ns()
        {
            updated_candidates.push(t);
        }
        if let Some(fm) = pref_fm
            && let Some(t) = fm.creation_info.latest_ns()
        {
            updated_candidates.push(t);
        }
        let updated_ns = updated_candidates
            .into_iter()
            .max()
            .unwrap_or(origin_time_ns);

        let arrival_count: i32 = self
            .origins
            .iter()
            .map(|o| o.arrival_count)
            .fold(0i32, i32::saturating_add);

        let preferred_origin_id =
            (!pref_origin.public_id.is_empty()).then(|| pref_origin.public_id.clone());
        let preferred_magnitude_id =
            pref_mag.and_then(|m| (!m.public_id.is_empty()).then(|| m.public_id.clone()));

        let magnitudes: Vec<EventMagnitudeRecord> = self
            .magnitudes
            .iter()
            .enumerate()
            .filter_map(|(idx, m)| {
                let value = m.value?;
                let mag_pid = if m.public_id.is_empty() {
                    format!("{}/mag/{idx}", self.public_id)
                } else {
                    m.public_id.clone()
                };
                let is_preferred = preferred_magnitude_id.as_deref() == Some(mag_pid.as_str())
                    || pref_mag
                        .is_some_and(|pm| !pm.public_id.is_empty() && pm.public_id == m.public_id);
                Some(EventMagnitudeRecord {
                    public_id: mag_pid,
                    origin_id: m.origin_id.clone(),
                    mag_type: m.mag_type.clone(),
                    value,
                    author: m.creation_info.author.clone(),
                    is_preferred,
                })
            })
            .collect();

        Ok(EventRecord {
            public_id: self.public_id,
            preferred_origin_id,
            preferred_magnitude_id,
            preferred_focal_mechanism_id: self.preferred_focal_mechanism_id,
            catalog,
            contributor,
            event_type: self.event_type,
            origin_time_ns,
            latitude,
            longitude,
            depth_km,
            magnitude: pref_mag.and_then(|m| m.value),
            mag_type: pref_mag.and_then(|m| (!m.mag_type.is_empty()).then(|| m.mag_type.clone())),
            mag_author: pref_mag
                .map(|m| m.creation_info.author.clone())
                .unwrap_or_default(),
            author: if pref_origin.creation_info.author.is_empty() {
                self.creation_info.author.clone()
            } else {
                pref_origin.creation_info.author.clone()
            },
            region_name,
            updated_ns,
            origin_count: i32::try_from(self.origins.len()).unwrap_or(i32::MAX),
            magnitude_count: i32::try_from(self.magnitudes.len()).unwrap_or(i32::MAX),
            arrival_count,
            quakeml_event_xml,
            magnitudes,
        })
    }
}

/// Filter a canonical stored `<event ...>...</event>` QuakeML 1.2 XML subtree according to
/// per-request detail flags (`includeallorigins`, `includeallmagnitudes`, `includearrivals`)
/// and live server configuration (`hide_comments`, `hide_station_magnitudes`).
pub fn filter_quakeml_event_xml(
    raw_event_xml: &str,
    preferred_origin_id: Option<&str>,
    preferred_magnitude_id: Option<&str>,
    opts: QuakeMlRenderOptions,
) -> Result<String, EventError> {
    let mut writer = if opts.formatted {
        Writer::new_with_indent(Cursor::new(Vec::new()), b' ', 2)
    } else {
        Writer::new(Cursor::new(Vec::new()))
    };
    filter_quakeml_event_xml_into(
        raw_event_xml,
        preferred_origin_id,
        preferred_magnitude_id,
        opts,
        &mut writer,
    )?;
    let bytes = writer.into_inner().into_inner();
    String::from_utf8(bytes).map_err(|err| EventError::Parse(err.to_string()))
}

pub(crate) fn filter_quakeml_event_xml_into<W: Write>(
    raw_event_xml: &str,
    preferred_origin_id: Option<&str>,
    preferred_magnitude_id: Option<&str>,
    opts: QuakeMlRenderOptions,
    writer: &mut Writer<W>,
) -> Result<(), EventError> {
    let derived_origin_id = if opts.include_all_origins {
        None
    } else {
        find_preferred_magnitude_origin_id(raw_event_xml, preferred_magnitude_id)?
    };

    let mut reader = Reader::from_str(raw_event_xml);
    // Keep trim_text(false) so whitespace adjacent to split Event::GeneralRef tokens is preserved.

    let mut depth: usize = 0;
    let mut skip_depth: Option<usize> = None;
    let mut seen_origin = false;
    let mut seen_magnitude = false;
    let mut has_inline_content = false;
    let mut pending_ws: Option<String> = None;

    let flush_pending_ws =
        |writer: &mut Writer<W>, pending: &mut Option<String>| -> Result<(), EventError> {
            if let Some(ws) = pending.take() {
                writer
                    .write_event(Event::Text(BytesText::new(&ws)))
                    .map_err(|err| EventError::Parse(err.to_string()))?;
            }
            Ok(())
        };

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                if has_inline_content {
                    flush_pending_ws(writer, &mut pending_ws)?;
                } else {
                    pending_ws = None;
                }
                has_inline_content = false;
                depth += 1;
                if skip_depth.is_some() {
                    continue;
                }
                let qname = e.name();
                let lname = local_name(qname.as_ref());
                let should_skip = should_skip_element(
                    depth,
                    lname,
                    &e,
                    preferred_origin_id,
                    derived_origin_id.as_deref(),
                    preferred_magnitude_id,
                    opts,
                    &mut seen_origin,
                    &mut seen_magnitude,
                );
                if should_skip {
                    skip_depth = Some(depth);
                } else {
                    write_cloned_start(writer, &e)?;
                }
            }
            Ok(Event::Empty(e)) => {
                if has_inline_content {
                    flush_pending_ws(writer, &mut pending_ws)?;
                } else {
                    pending_ws = None;
                }
                has_inline_content = false;
                if skip_depth.is_some() {
                    continue;
                }
                let next_depth = depth + 1;
                let qname = e.name();
                let lname = local_name(qname.as_ref());
                let should_skip = should_skip_element(
                    next_depth,
                    lname,
                    &e,
                    preferred_origin_id,
                    derived_origin_id.as_deref(),
                    preferred_magnitude_id,
                    opts,
                    &mut seen_origin,
                    &mut seen_magnitude,
                );
                if !should_skip {
                    write_cloned_empty(writer, &e)?;
                }
            }
            Ok(Event::Text(t)) => {
                if skip_depth.is_none() {
                    let unescaped = unescape_xml_entities(t.as_ref());
                    if opts.formatted && unescaped.chars().all(char::is_whitespace) {
                        if !unescaped.is_empty() {
                            pending_ws
                                .get_or_insert_with(String::new)
                                .push_str(&unescaped);
                        }
                    } else {
                        flush_pending_ws(writer, &mut pending_ws)?;
                        has_inline_content = true;
                        writer
                            .write_event(Event::Text(BytesText::new(&unescaped)))
                            .map_err(|err| EventError::Parse(err.to_string()))?;
                    }
                }
            }
            Ok(Event::GeneralRef(ref_ev)) => {
                if skip_depth.is_none() {
                    flush_pending_ws(writer, &mut pending_ws)?;
                    has_inline_content = true;
                    if opts.formatted {
                        // Emit as pre-escaped inline text so Writer::new_with_indent does not
                        // treat GeneralRef as a block element and inject line-break indentation.
                        let raw_ref = format!("&{};", ref_ev.as_ref());
                        writer
                            .write_event(Event::Text(BytesText::from_escaped(raw_ref)))
                            .map_err(|err| EventError::Parse(err.to_string()))?;
                    } else {
                        writer
                            .write_event(Event::GeneralRef(ref_ev.into_owned()))
                            .map_err(|err| EventError::Parse(err.to_string()))?;
                    }
                }
            }
            Ok(Event::CData(c)) => {
                if skip_depth.is_none() {
                    flush_pending_ws(writer, &mut pending_ws)?;
                    has_inline_content = true;
                    writer
                        .write_event(Event::Text(BytesText::new(c.as_ref())))
                        .map_err(|err| EventError::Parse(err.to_string()))?;
                }
            }
            Ok(Event::End(e)) => {
                if has_inline_content {
                    flush_pending_ws(writer, &mut pending_ws)?;
                } else {
                    pending_ws = None;
                }
                has_inline_content = false;
                if let Some(sd) = skip_depth {
                    if depth == sd {
                        skip_depth = None;
                    }
                } else {
                    writer
                        .write_event(Event::End(BytesEnd::new(e.name().as_ref())))
                        .map_err(|err| EventError::Parse(err.to_string()))?;
                }
                depth = depth.saturating_sub(1);
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(err) => {
                return Err(EventError::Parse(format!(
                    "failed to filter stored QuakeML event XML: {err}"
                )));
            }
        }
    }

    Ok(())
}

fn find_preferred_magnitude_origin_id(
    raw_event_xml: &str,
    preferred_magnitude_id: Option<&str>,
) -> Result<Option<String>, EventError> {
    let mut reader = Reader::from_str(raw_event_xml);
    let mut depth: usize = 0;
    let mut in_target_mag = false;
    let mut in_origin_id = false;
    let mut seen_first_mag = false;
    let mut origin_id_text = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                depth += 1;
                let qname = e.name();
                let lname = local_name(qname.as_ref());
                if depth == 2 && lname == "magnitude" {
                    let is_match = match preferred_magnitude_id {
                        Some(pref) => {
                            attr_value_ci(&e, "publicID").as_deref().map(str::trim)
                                == Some(pref.trim())
                        }
                        None => !seen_first_mag,
                    };
                    seen_first_mag = true;
                    if is_match {
                        in_target_mag = true;
                    }
                } else if in_target_mag && depth == 3 && lname == "originID" {
                    in_origin_id = true;
                    origin_id_text.clear();
                }
            }
            Ok(Event::Text(t)) if in_origin_id => {
                origin_id_text.push_str(&unescape_xml_entities(t.as_ref()));
            }
            Ok(Event::GeneralRef(ref_ev)) if in_origin_id => {
                append_resolved_general_ref(&ref_ev, &mut origin_id_text);
            }
            Ok(Event::CData(c)) if in_origin_id => {
                origin_id_text.push_str(c.as_ref());
            }
            Ok(Event::End(_)) => {
                if in_origin_id && depth == 3 {
                    let trimmed = origin_id_text.trim();
                    if !trimmed.is_empty() {
                        return Ok(Some(trimmed.to_string()));
                    }
                    in_origin_id = false;
                } else if in_target_mag && depth == 2 {
                    return Ok(None);
                }
                depth = depth.saturating_sub(1);
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(err) => {
                return Err(EventError::Parse(format!(
                    "failed to scan stored QuakeML event XML: {err}"
                )));
            }
        }
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
fn should_skip_element(
    depth: usize,
    lname: &str,
    e: &BytesStart<'_>,
    preferred_origin_id: Option<&str>,
    derived_origin_id: Option<&str>,
    preferred_magnitude_id: Option<&str>,
    opts: QuakeMlRenderOptions,
    seen_origin: &mut bool,
    seen_magnitude: &mut bool,
) -> bool {
    if opts.hide_comments && lname == "comment" {
        return true;
    }
    if opts.hide_station_magnitudes
        && matches!(
            lname,
            "stationMagnitude" | "stationMagnitudeContribution" | "amplitude"
        )
    {
        return true;
    }
    if !opts.include_arrivals && matches!(lname, "arrival" | "pick") {
        return true;
    }
    if depth == 2 && lname == "origin" && !opts.include_all_origins {
        let pid = attr_value_ci(e, "publicID");
        let pid_trimmed = pid.as_deref().map(str::trim);
        let is_pref = match preferred_origin_id {
            Some(pref) => pid_trimmed == Some(pref.trim()),
            None => !*seen_origin,
        };
        let is_derived =
            derived_origin_id.is_some_and(|derived| pid_trimmed == Some(derived.trim()));
        *seen_origin = true;
        return !(is_pref || is_derived);
    }
    if depth == 2 && lname == "magnitude" && !opts.include_all_magnitudes {
        let pid = attr_value_ci(e, "publicID");
        let pid_trimmed = pid.as_deref().map(str::trim);
        let keep = match preferred_magnitude_id {
            Some(pref) => pid_trimmed == Some(pref.trim()),
            None => !*seen_magnitude,
        };
        *seen_magnitude = true;
        return !keep;
    }
    false
}

/// Import a single QuakeML 1.2 XML file into `driver` (idempotent upsert by `event/@publicID`).
pub async fn import_quakeml_file(
    driver: &dyn EventDriver,
    file_path: &Path,
    cfg: &EventsConfig,
) -> Result<ImportStats, EventError> {
    let path_owned = file_path.to_path_buf();
    let cfg_clone = cfg.clone();
    let events = tokio::task::spawn_blocking(move || -> Result<Vec<EventRecord>, EventError> {
        let xml = fs::read_to_string(&path_owned)?;
        parse_quakeml_str(&xml, &cfg_clone)
    })
    .await
    .map_err(|err| EventError::Io(std::io::Error::other(format!("import join error: {err}"))))??;

    let upserted = driver.upsert_events(&events).await?;
    Ok(ImportStats {
        files_scanned: 1,
        files_imported: 1,
        events_upserted: upserted,
        files_failed: 0,
    })
}

/// Import all `.xml` files under `dir_path` into `driver`.
///
/// When `strict` is `true` (CLI `event import`), any parse or I/O error aborts immediately.
/// When `strict` is `false` (background watcher sweep), malformed files are counted in
/// `files_failed` and logged without interrupting valid files.
pub async fn import_quakeml_dir(
    driver: &dyn EventDriver,
    dir_path: &Path,
    cfg: &EventsConfig,
    strict: bool,
) -> Result<ImportStats, EventError> {
    let dir_owned = dir_path.to_path_buf();
    let xml_files = tokio::task::spawn_blocking(move || collect_xml_files(&dir_owned))
        .await
        .map_err(|err| {
            EventError::Io(std::io::Error::other(format!("scan join error: {err}")))
        })??;

    let mut stats = ImportStats::default();
    for file in xml_files {
        stats.files_scanned += 1;
        match import_quakeml_file(driver, &file, cfg).await {
            Ok(file_stats) => {
                stats.files_imported += file_stats.files_imported;
                stats.events_upserted += file_stats.events_upserted;
            }
            Err(err) => {
                if strict {
                    return Err(err);
                }
                stats.files_failed += 1;
                tracing::warn!(path = %file.display(), error = %err, "skipping unreadable QuakeML file");
            }
        }
    }
    Ok(stats)
}

/// Import either a single QuakeML 1.2 file or a directory of `.xml` files (strict mode for CLI).
pub async fn import_quakeml_path(
    driver: &dyn EventDriver,
    path: &Path,
    cfg: &EventsConfig,
) -> Result<ImportStats, EventError> {
    let meta = tokio::fs::metadata(path).await?;
    if meta.is_dir() {
        import_quakeml_dir(driver, path, cfg, true).await
    } else {
        import_quakeml_file(driver, path, cfg).await
    }
}

fn collect_xml_files(dir: &Path) -> Result<Vec<PathBuf>, EventError> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    let mut visited_dirs = HashSet::new();
    collect_xml_files_recursive(dir, &mut visited_dirs, &mut files)?;
    files.sort();
    Ok(files)
}

fn collect_xml_files_recursive(
    dir: &Path,
    visited_dirs: &mut HashSet<PathBuf>,
    out: &mut Vec<PathBuf>,
) -> Result<(), EventError> {
    let canonical = fs::canonicalize(dir)?;
    if !visited_dirs.insert(canonical) {
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if file_name.starts_with('.') {
            continue;
        }
        let Ok(meta) = fs::metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            collect_xml_files_recursive(&path, visited_dirs, out)?;
        } else if meta.is_file()
            && path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("xml"))
        {
            out.push(path);
        }
    }
    Ok(())
}

/// Spawn the background QuakeML 1.2 directory watcher (`notify`) and periodic sweep task.
///
/// Follows `CODING_STANDARDS.md`:
/// - Watches the directory (surviving atomic temp-file + `rename()` replacements).
/// - Bridges sync `notify` callbacks via a bounded channel using non-blocking `try_send`.
/// - Runs filesystem scanning/parsing on `spawn_blocking` and debounces bursts before upserting.
/// - Reads live `state.snapshot().config.events` across hot reloads.
pub fn spawn_quakeml_ingest_task(
    plugin_name: String,
    state: SharedState,
    driver: Arc<dyn EventDriver>,
    quakeml_dir: PathBuf,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (notify_tx, mut notify_rx) = mpsc::channel::<()>(16);
        let mut _watcher_guard = None;

        if state.snapshot().config.events.watch_enabled {
            if let Err(err) = fs::create_dir_all(&quakeml_dir) {
                log_structured(
                    "WARN",
                    &plugin_name,
                    &format!(
                        "failed to create quakeml_dir '{}': {err}",
                        quakeml_dir.display()
                    ),
                );
            } else {
                let tx_cb = notify_tx.clone();
                match notify::recommended_watcher(move |res: Result<NotifyEvent, notify::Error>| {
                    if res.is_ok() {
                        let _ = tx_cb.try_send(());
                    }
                }) {
                    Ok(mut watcher) => {
                        if let Err(err) = watcher.watch(&quakeml_dir, RecursiveMode::Recursive) {
                            log_structured(
                                "WARN",
                                &plugin_name,
                                &format!(
                                    "failed to watch quakeml_dir '{}': {err}",
                                    quakeml_dir.display()
                                ),
                            );
                        } else {
                            _watcher_guard = Some(watcher);
                        }
                    }
                    Err(err) => {
                        log_structured(
                            "WARN",
                            &plugin_name,
                            &format!("failed to initialize notify watcher: {err}"),
                        );
                    }
                }
            }
        }

        let mut seen: HashMap<PathBuf, (Option<SystemTime>, u64)> = HashMap::new();

        // Initial startup sweep
        sweep_changed_quakeml_files(
            &plugin_name,
            &state,
            &*driver,
            &quakeml_dir,
            &shutdown_rx,
            &mut seen,
        )
        .await;

        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let sweep_secs = state.snapshot().config.events.sweep_interval_secs;
            let sleep_dur = if sweep_secs == 0 {
                Duration::from_secs(3600)
            } else {
                Duration::from_secs(sweep_secs)
            };
            tokio::select! {
                biased;
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                msg = notify_rx.recv() => {
                    if msg.is_none() {
                        break;
                    }
                    // Debounce burst events (e.g., atomic write + rename)
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    while notify_rx.try_recv().is_ok() {}
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    sweep_changed_quakeml_files(&plugin_name, &state, &*driver, &quakeml_dir, &shutdown_rx, &mut seen).await;
                }
                _ = tokio::time::sleep(sleep_dur), if sweep_secs > 0 => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    sweep_changed_quakeml_files(&plugin_name, &state, &*driver, &quakeml_dir, &shutdown_rx, &mut seen).await;
                }
            }
        }
    })
}

async fn sweep_changed_quakeml_files(
    plugin_name: &str,
    state: &SharedState,
    driver: &dyn EventDriver,
    quakeml_dir: &Path,
    shutdown_rx: &watch::Receiver<bool>,
    seen: &mut HashMap<PathBuf, (Option<SystemTime>, u64)>,
) {
    let dir_owned = quakeml_dir.to_path_buf();
    let discovered = match tokio::task::spawn_blocking(
        move || -> Result<Vec<(PathBuf, Option<SystemTime>, u64)>, EventError> {
            let files = collect_xml_files(&dir_owned)?;
            let mut out = Vec::with_capacity(files.len());
            for p in files {
                if let Ok(meta) = fs::metadata(&p) {
                    out.push((p, meta.modified().ok(), meta.len()));
                }
            }
            Ok(out)
        },
    )
    .await
    {
        Ok(Ok(list)) => list,
        Ok(Err(err)) => {
            log_structured(
                "WARN",
                plugin_name,
                &format!("QuakeML directory sweep failed: {err}"),
            );
            return;
        }
        Err(err) => {
            log_structured(
                "WARN",
                plugin_name,
                &format!("QuakeML sweep task join failed: {err}"),
            );
            return;
        }
    };

    let live_cfg = state.snapshot().config.events.clone();
    for (path, mtime, len) in discovered {
        if *shutdown_rx.borrow() {
            break;
        }
        if seen.get(&path) == Some(&(mtime, len)) {
            continue;
        }
        match import_quakeml_file(driver, &path, &live_cfg).await {
            Ok(stats) => {
                seen.insert(path.clone(), (mtime, len));
                if stats.events_upserted > 0 {
                    log_structured(
                        "INFO",
                        plugin_name,
                        &format!(
                            "ingested {} QuakeML event(s) from {}",
                            stats.events_upserted,
                            path.display()
                        ),
                    );
                }
            }
            Err(err) => {
                log_structured(
                    "WARN",
                    plugin_name,
                    &format!("failed to ingest QuakeML file {}: {err}", path.display()),
                );
            }
        }
    }
}
