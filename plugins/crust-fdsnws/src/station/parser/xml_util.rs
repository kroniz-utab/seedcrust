use std::path::Path;

use crust_mseed::{NsTime, SourceId, Subseconds, TimeFormat};
use quick_xml::XmlVersion;
use quick_xml::escape::resolve_predefined_entity;
use quick_xml::events::{BytesRef, BytesStart};

use crate::station::cache::{RestrictedStatus, StationError};

pub(crate) const FORMAT_STATIONXML: &str = "StationXML";
pub(crate) const FORMAT_SC3ML: &str = "SC3ML";
pub(crate) const FORMAT_SEED: &str = "Dataless SEED";

/// Common StationXML `<Network>`, `<Station>`, and `<Channel>` base attributes.
#[derive(Debug, Clone, Default)]
pub(crate) struct BaseNodeAttrs {
    pub code: String,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub restricted_status: RestrictedStatus,
    pub source_id: Option<String>,
    pub alternate_code: Option<String>,
    pub historical_code: Option<String>,
}

impl BaseNodeAttrs {
    /// Parse common StationXML `BaseNodeType` attributes from a start or empty tag.
    pub fn parse_xml(
        tag: &BytesStart<'_>,
        element_name: &str,
        format: &'static str,
        path: &Path,
    ) -> Result<Self, StationError> {
        let code = required_attr(tag, "code", element_name, format, path)?;
        let start_ns =
            parse_optional_time_ns(attr_value(tag, "startDate", format, path)?.as_deref());
        let end_ns = parse_optional_time_ns(attr_value(tag, "endDate", format, path)?.as_deref());
        let restricted_status = attr_value(tag, "restrictedStatus", format, path)?
            .map(|s| RestrictedStatus::parse(&s))
            .unwrap_or_default();
        let source_id = attr_value(tag, "sourceID", format, path)?;
        let alternate_code = attr_value(tag, "alternateCode", format, path)?;
        let historical_code = attr_value(tag, "historicalCode", format, path)?;
        Ok(Self {
            code,
            start_ns,
            end_ns,
            restricted_status,
            source_id,
            alternate_code,
            historical_code,
        })
    }
}

/// Borrowed StationXML `BaseNodeType` attributes for streaming serialization.
pub(crate) struct BaseNodeAttrsRef<'a> {
    pub code: &'a str,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub restricted_status: RestrictedStatus,
    pub source_id: &'a str,
    pub alternate_code: Option<&'a str>,
    pub historical_code: Option<&'a str>,
}

/// Write common StationXML `BaseNodeType` attributes onto `el`.
pub(crate) fn push_base_node_attrs(el: &mut BytesStart<'_>, attrs: &BaseNodeAttrsRef<'_>) {
    el.push_attribute(("code", attrs.code));
    let start_s = attrs.start_ns.map(format_stationxml_time);
    let end_s = attrs.end_ns.map(format_stationxml_time);
    if let Some(s) = &start_s {
        el.push_attribute(("startDate", s.as_str()));
    }
    if let Some(e) = &end_s {
        el.push_attribute(("endDate", e.as_str()));
    }
    el.push_attribute(("restrictedStatus", attrs.restricted_status.as_str()));
    el.push_attribute(("sourceID", attrs.source_id));
    if let Some(alt) = attrs.alternate_code {
        el.push_attribute(("alternateCode", alt));
    }
    if let Some(hist) = attrs.historical_code {
        el.push_attribute(("historicalCode", hist));
    }
}

/// Derive canonical FDSN URN `SourceId` (`FDSN:NN_SSSSS_LL_B_S_SS`) for a channel.
pub(crate) fn derive_channel_source_id(net: &str, sta: &str, loc: &str, cha: &str) -> String {
    match SourceId::from_nslc(net, sta, loc, cha) {
        Ok(sid) => sid.as_urn(),
        Err(_) => {
            let c = cha.trim();
            if c.chars().count() == 3 {
                let mut it = c.chars();
                let b = it.next().unwrap_or_default();
                let s = it.next().unwrap_or_default();
                let p = it.next().unwrap_or_default();
                format!("FDSN:{net}_{sta}_{loc}_{b}_{s}_{p}")
            } else {
                format!("FDSN:{net}_{sta}_{loc}_{c}")
            }
        }
    }
}

/// Parse an optional timestamp string, treating sentinel years `>= 2500` as open-ended (`None`).
pub(crate) fn parse_optional_time_ns(raw: Option<&str>) -> Option<i64> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let dt = NsTime::parse_str(s).ok()?;
    if let Ok((year, _, _, _, _, _, _)) = dt.to_ymd_hms_ns()
        && year >= 2500
    {
        return None;
    }
    Some(dt.as_nanos())
}

/// Parse a SEED end-time string, treating `>= 2500` and `2038-01-19T03:14:07` sentinels as `None`.
pub(crate) fn parse_seed_end_time_ns(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let dt = NsTime::parse_str(trimmed).ok()?;
    if let Ok((year, month, day, hour, min, sec, _)) = dt.to_ymd_hms_ns()
        && (year >= 2500
            || (year == 2038 && month == 1 && day == 19 && hour == 3 && min == 14 && sec == 7))
    {
        return None;
    }
    Some(dt.as_nanos())
}

/// Format an `NsTime` nanosecond instant as ISO-8601 without trailing fractional zeros or `Z`.
pub fn format_iso_trimmed(ns: i64) -> String {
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

/// Format an `NsTime` nanosecond instant as StationXML `xs:dateTime` UTC with `Z`.
pub fn format_stationxml_time(ns: i64) -> String {
    format!("{}Z", format_iso_trimmed(ns))
}

pub(crate) fn attr_value(
    tag: &BytesStart<'_>,
    attr_name: &str,
    format: &'static str,
    path: &Path,
) -> Result<Option<String>, StationError> {
    for attr in tag.attributes() {
        let attr = attr.map_err(|err| StationError::Parse {
            format,
            path: path.to_path_buf(),
            reason: format!("malformed XML attribute: {err}"),
        })?;
        if attr.key.local_name().as_ref() == attr_name {
            let decoded = attr
                .normalized_value(XmlVersion::Implicit1_0)
                .map_err(|err| StationError::Parse {
                    format,
                    path: path.to_path_buf(),
                    reason: format!("invalid XML attribute value for '{attr_name}': {err}"),
                })?;
            return Ok(Some(decoded.into_owned()));
        }
    }
    Ok(None)
}

pub(crate) fn required_attr(
    tag: &BytesStart<'_>,
    attr_name: &str,
    element_name: &str,
    format: &'static str,
    path: &Path,
) -> Result<String, StationError> {
    attr_value(tag, attr_name, format, path)?.ok_or_else(|| StationError::Parse {
        format,
        path: path.to_path_buf(),
        reason: format!("<{element_name}> missing required '{attr_name}' attribute"),
    })
}

pub(crate) fn parse_f64(
    text: &str,
    field: &str,
    format: &'static str,
    path: &Path,
) -> Result<f64, StationError> {
    text.trim()
        .parse::<f64>()
        .map_err(|err| StationError::Parse {
            format,
            path: path.to_path_buf(),
            reason: format!("invalid float in <{field}> ('{text}'): {err}"),
        })
}

pub(crate) fn decode_general_ref(
    entity: &BytesRef<'_>,
    format: &'static str,
    path: &Path,
    out: &mut String,
) -> Result<(), StationError> {
    if let Some(ch) = entity
        .resolve_char_ref()
        .map_err(|err| StationError::Parse {
            format,
            path: path.to_path_buf(),
            reason: format!(
                "invalid XML character reference '&{};': {err}",
                entity.as_ref()
            ),
        })?
    {
        out.push(ch);
        return Ok(());
    }

    let name = entity.xml10_content();
    if let Some(resolved) = resolve_predefined_entity(&name) {
        out.push_str(resolved);
        return Ok(());
    }

    Err(StationError::Parse {
        format,
        path: path.to_path_buf(),
        reason: format!("unrecognized XML entity '&{name};'"),
    })
}

pub(crate) fn copy_attributes_to_tag(
    src: &BytesStart<'_>,
    dst: &mut BytesStart<'_>,
    format: &'static str,
    path: &Path,
) -> Result<(), StationError> {
    for attr in src.attributes() {
        let attr = attr.map_err(|err| StationError::Parse {
            format,
            path: path.to_path_buf(),
            reason: format!("malformed XML attribute in <Response>: {err}"),
        })?;
        let key_local = attr.key.local_name();
        let key_str = key_local.as_ref();
        // Drop namespace declarations copied from root wrappers so canonical <Response> stays clean.
        if key_str == "xmlns" || attr.key.as_ref().starts_with("xmlns:") {
            continue;
        }
        let val = attr
            .normalized_value(XmlVersion::Implicit1_0)
            .map_err(|err| StationError::Parse {
                format,
                path: path.to_path_buf(),
                reason: format!("invalid XML attribute value in <Response>: {err}"),
            })?;
        dst.push_attribute((key_str, val.as_ref()));
    }
    Ok(())
}
