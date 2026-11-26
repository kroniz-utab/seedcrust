use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::Cursor;
use std::path::{Path, PathBuf};

use crust_mseed::{NsTime, SourceId, Subseconds, TimeFormat};
use quick_xml::escape::resolve_predefined_entity;
use quick_xml::events::{BytesEnd, BytesRef, BytesStart, BytesText, Event};
use quick_xml::{Reader, Writer, XmlVersion};

use crate::error::current_utc_nstime;
use crate::station::cache::{
    ChannelEntry, CommentEntry, EquipmentEntry, NetworkEntry, OperatorEntry, ResponsePoolBuilder,
    RestrictedStatus, StationCacheData, StationEntry, StationError, system_time_to_ns,
};

const FORMAT_STATIONXML: &str = "StationXML";
const FORMAT_SC3ML: &str = "SC3ML";
const FORMAT_SEED: &str = "Dataless SEED";

/// Supported native seismic Inventory file formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InventoryFormat {
    StationXml,
    Sc3ml,
    DatalessSeed,
}

impl InventoryFormat {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StationXml => FORMAT_STATIONXML,
            Self::Sc3ml => FORMAT_SC3ML,
            Self::DatalessSeed => FORMAT_SEED,
        }
    }
}

/// Recursively collect inventory files under `dir`, skipping dotfiles, in deterministic path order.
pub fn collect_inventory_files(dir: &Path) -> Result<Vec<PathBuf>, StationError> {
    let mut files = Vec::new();
    if !dir.is_dir() {
        return Ok(files);
    }
    collect_recursive(dir, &mut files)?;
    files.sort();
    Ok(files)
}

fn collect_recursive(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), StationError> {
    let entries = fs::read_dir(dir).map_err(|source| StationError::Io {
        path: dir.to_path_buf(),
        source,
    })?;
    for entry in entries {
        let entry = entry.map_err(|source| StationError::Io {
            path: dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        let meta = entry.metadata().map_err(|source| StationError::Io {
            path: path.clone(),
            source,
        })?;
        if meta.is_dir() {
            collect_recursive(&path, out)?;
        } else if meta.is_file() {
            out.push(path);
        }
    }
    Ok(())
}

/// Auto-detect Inventory format from file contents and optional extension hint.
pub fn detect_format(path: Option<&Path>, bytes: &[u8]) -> Result<InventoryFormat, StationError> {
    let display_path = path.unwrap_or_else(|| Path::new("<memory>"));

    if let Ok(text) = std::str::from_utf8(bytes) {
        let trimmed = text.trim_start_matches('\u{feff}').trim_start();
        if trimmed.starts_with('<') {
            if contains_tag(trimmed, "FDSNStationXML") {
                return Ok(InventoryFormat::StationXml);
            }
            if contains_tag(trimmed, "seiscomp") || contains_tag(trimmed, "Inventory") {
                return Ok(InventoryFormat::Sc3ml);
            }
        }
    }

    if looks_like_seed_volume(bytes) {
        return Ok(InventoryFormat::DatalessSeed);
    }

    if let Some(ext) = path.and_then(|p| p.extension()).and_then(|e| e.to_str()) {
        match ext.to_ascii_lowercase().as_str() {
            "sc3ml" => return Ok(InventoryFormat::Sc3ml),
            "dataless" | "seed" | "dlsv" => return Ok(InventoryFormat::DatalessSeed),
            _ => {}
        }
    }

    Err(StationError::UnknownFormat {
        path: display_path.to_path_buf(),
        reason: "expected FDSN StationXML (<FDSNStationXML>), SeisComP SC3ML (<seiscomp>), or Dataless SEED volume".to_string(),
    })
}

fn contains_tag(xml: &str, tag: &str) -> bool {
    let mut end = xml.len().min(4096);
    while end > 0 && !xml.is_char_boundary(end) {
        end -= 1;
    }
    let prefix = &xml[..end];
    prefix.contains(&format!("<{tag}")) || prefix.contains(&format!(":{tag}"))
}

/// Parse an Inventory payload from raw bytes using `file_mtime_ns` (or current UTC time) as fallback
/// update timestamp.
pub fn parse_inventory_bytes(
    path: Option<&Path>,
    bytes: &[u8],
) -> Result<StationCacheData, StationError> {
    let now_ns = current_utc_nstime().as_nanos();
    parse_inventory_bytes_with_mtime(path, bytes, now_ns)
}

/// Read and parse an Inventory file from disk into [`StationCacheData`].
pub fn parse_inventory_file(path: &Path) -> Result<StationCacheData, StationError> {
    let meta = fs::metadata(path).map_err(|source| StationError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let mtime_ns = meta
        .modified()
        .map(system_time_to_ns)
        .unwrap_or_else(|_| current_utc_nstime().as_nanos());
    let bytes = fs::read(path).map_err(|source| StationError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    parse_inventory_bytes_with_mtime(Some(path), &bytes, mtime_ns)
}

fn parse_inventory_bytes_with_mtime(
    path: Option<&Path>,
    bytes: &[u8],
    file_mtime_ns: i64,
) -> Result<StationCacheData, StationError> {
    let display_path = path.unwrap_or_else(|| Path::new("<memory>"));
    let format = detect_format(path, bytes)?;
    match format {
        InventoryFormat::StationXml => {
            let text = std::str::from_utf8(bytes).map_err(|err| StationError::Parse {
                format: format.as_str(),
                path: display_path.to_path_buf(),
                reason: format!("invalid UTF-8: {err}"),
            })?;
            parse_stationxml(text, display_path, file_mtime_ns)
        }
        InventoryFormat::Sc3ml => {
            let text = std::str::from_utf8(bytes).map_err(|err| StationError::Parse {
                format: format.as_str(),
                path: display_path.to_path_buf(),
                reason: format!("invalid UTF-8: {err}"),
            })?;
            parse_sc3ml(text, display_path, file_mtime_ns)
        }
        InventoryFormat::DatalessSeed => parse_dataless_seed(bytes, display_path, file_mtime_ns),
    }
}

fn derive_channel_source_id(net: &str, sta: &str, loc: &str, cha: &str) -> String {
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

fn parse_optional_time_ns(raw: Option<&str>) -> Option<i64> {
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

fn parse_seed_end_time_ns(raw: &str) -> Option<i64> {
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

// ============================================================================
// XML Utilities
// ============================================================================

fn attr_value(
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

fn required_attr(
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

fn parse_f64(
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

fn decode_general_ref(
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

fn copy_attributes_to_tag(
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

// ============================================================================
// StationXML 1.0 / 1.1 / 1.2 Parser
// ============================================================================

struct ResponseCapture {
    writer: Writer<Cursor<Vec<u8>>>,
    depth: usize,
    stack: Vec<String>,
    text_buf: String,
    cur_stage_num: Option<u32>,
    sensitivity_value: Option<f64>,
    sensitivity_freq: Option<f64>,
    sensitivity_units: Option<String>,
    stage1_gain: Option<f64>,
    stage1_freq: Option<f64>,
    stage1_units: Option<String>,
}

impl ResponseCapture {
    fn start(tag: &BytesStart<'_>, path: &Path) -> Result<Self, StationError> {
        let mut writer = Writer::new(Cursor::new(Vec::new()));
        let mut start = BytesStart::new("Response");
        copy_attributes_to_tag(tag, &mut start, FORMAT_STATIONXML, path)?;
        writer
            .write_event(Event::Start(start))
            .map_err(|e| StationError::Parse {
                format: FORMAT_STATIONXML,
                path: path.to_path_buf(),
                reason: e.to_string(),
            })?;
        Ok(Self {
            writer,
            depth: 1,
            stack: vec!["Response".to_string()],
            text_buf: String::new(),
            cur_stage_num: None,
            sensitivity_value: None,
            sensitivity_freq: None,
            sensitivity_units: None,
            stage1_gain: None,
            stage1_freq: None,
            stage1_units: None,
        })
    }

    fn flush_text(&mut self, path: &Path) -> Result<(), StationError> {
        let trimmed = self.text_buf.trim();
        if !trimmed.is_empty() {
            self.writer
                .write_event(Event::Text(BytesText::new(trimmed)))
                .map_err(|e| StationError::Parse {
                    format: FORMAT_STATIONXML,
                    path: path.to_path_buf(),
                    reason: e.to_string(),
                })?;
        }
        self.text_buf.clear();
        Ok(())
    }

    fn on_start(&mut self, tag: &BytesStart<'_>, path: &Path) -> Result<(), StationError> {
        self.flush_text(path)?;
        let local = tag.local_name();
        let name = local.as_ref().to_string();
        if name == "Stage" {
            self.cur_stage_num = attr_value(tag, "number", FORMAT_STATIONXML, path)?
                .and_then(|v| v.trim().parse::<u32>().ok());
        }
        let mut start = BytesStart::new(name.as_str());
        copy_attributes_to_tag(tag, &mut start, FORMAT_STATIONXML, path)?;
        self.writer
            .write_event(Event::Start(start))
            .map_err(|e| StationError::Parse {
                format: FORMAT_STATIONXML,
                path: path.to_path_buf(),
                reason: e.to_string(),
            })?;
        self.depth += 1;
        self.stack.push(name);
        Ok(())
    }

    fn on_empty(&mut self, tag: &BytesStart<'_>, path: &Path) -> Result<(), StationError> {
        self.flush_text(path)?;
        let local = tag.local_name();
        let name = local.as_ref();
        let mut empty = BytesStart::new(name);
        copy_attributes_to_tag(tag, &mut empty, FORMAT_STATIONXML, path)?;
        self.writer
            .write_event(Event::Empty(empty))
            .map_err(|e| StationError::Parse {
                format: FORMAT_STATIONXML,
                path: path.to_path_buf(),
                reason: e.to_string(),
            })?;
        Ok(())
    }

    fn on_end(&mut self, end_name: &str, path: &Path) -> Result<bool, StationError> {
        let trimmed = self.text_buf.trim().to_string();
        self.flush_text(path)?;

        let popped = self.stack.pop();
        if popped.as_deref() != Some(end_name) {
            return Err(StationError::Parse {
                format: FORMAT_STATIONXML,
                path: path.to_path_buf(),
                reason: format!("mismatched closing tag </{end_name}> inside <Response>"),
            });
        }

        let parent = self.stack.last().map(String::as_str);
        let grandparent = self
            .stack
            .len()
            .checked_sub(2)
            .and_then(|i| self.stack.get(i))
            .map(String::as_str);

        if !trimmed.is_empty() {
            match (grandparent, parent, end_name) {
                (Some("Response"), Some("InstrumentSensitivity"), "Value") => {
                    self.sensitivity_value =
                        Some(parse_f64(&trimmed, "Value", FORMAT_STATIONXML, path)?);
                }
                (Some("Response"), Some("InstrumentSensitivity"), "Frequency") => {
                    self.sensitivity_freq =
                        Some(parse_f64(&trimmed, "Frequency", FORMAT_STATIONXML, path)?);
                }
                (Some("InstrumentSensitivity"), Some("InputUnits"), "Name") => {
                    self.sensitivity_units = Some(trimmed);
                }
                (Some("Response"), Some("InstrumentPolynomial"), "FrequencyLowerBound")
                    if self.sensitivity_freq.is_none() =>
                {
                    self.sensitivity_freq =
                        parse_f64(&trimmed, "FrequencyLowerBound", FORMAT_STATIONXML, path).ok();
                }
                (Some("InstrumentPolynomial"), Some("InputUnits"), "Name")
                    if self.sensitivity_units.is_none() =>
                {
                    self.sensitivity_units = Some(trimmed);
                }
                (Some("Stage"), Some("StageGain"), "Value")
                    if self.stage1_gain.is_none() || self.cur_stage_num == Some(1) =>
                {
                    self.stage1_gain =
                        Some(parse_f64(&trimmed, "StageGain", FORMAT_STATIONXML, path)?);
                }
                (Some("Stage"), Some("StageGain"), "Frequency")
                    if self.stage1_freq.is_none() || self.cur_stage_num == Some(1) =>
                {
                    self.stage1_freq =
                        Some(parse_f64(&trimmed, "Frequency", FORMAT_STATIONXML, path)?);
                }
                (Some(_), Some("InputUnits"), "Name")
                    if self.stage1_units.is_none() && self.cur_stage_num == Some(1) =>
                {
                    self.stage1_units = Some(trimmed);
                }
                _ => {}
            }
        }

        if end_name == "Stage" {
            self.cur_stage_num = None;
        }

        self.writer
            .write_event(Event::End(BytesEnd::new(end_name)))
            .map_err(|e| StationError::Parse {
                format: FORMAT_STATIONXML,
                path: path.to_path_buf(),
                reason: e.to_string(),
            })?;
        self.depth = self.depth.saturating_sub(1);
        Ok(self.depth == 0)
    }

    fn finish(self, path: &Path) -> Result<FinalizedResponse, StationError> {
        let bytes = self.writer.into_inner().into_inner();
        let xml = String::from_utf8(bytes).map_err(|e| StationError::Parse {
            format: FORMAT_STATIONXML,
            path: path.to_path_buf(),
            reason: format!("non-UTF-8 <Response> XML: {e}"),
        })?;
        Ok(FinalizedResponse {
            xml,
            scale: self.sensitivity_value.or(self.stage1_gain),
            scale_freq: self.sensitivity_freq.or(self.stage1_freq),
            scale_units: self.sensitivity_units.or(self.stage1_units),
        })
    }
}

struct FinalizedResponse {
    xml: String,
    scale: Option<f64>,
    scale_freq: Option<f64>,
    scale_units: Option<String>,
}

#[derive(Default)]
struct StationXmlChanBuilder {
    network: String,
    station: String,
    location: String,
    code: String,
    latitude: Option<f64>,
    longitude: Option<f64>,
    elevation: Option<f64>,
    depth: f64,
    azimuth: f64,
    dip: f64,
    water_level: Option<f64>,
    sample_rate: Option<f64>,
    sample_rate_num: Option<u32>,
    sample_rate_den: Option<u32>,
    clock_drift: Option<f64>,
    calibration_units: Option<(String, Option<String>)>,
    scale: Option<f64>,
    scale_freq: Option<f64>,
    scale_units: Option<String>,
    sensor_description: String,
    sensor: Option<EquipmentEntry>,
    pre_amplifier: Option<EquipmentEntry>,
    data_logger: Option<EquipmentEntry>,
    equipment: Vec<EquipmentEntry>,
    types: Vec<String>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    restricted_status: RestrictedStatus,
    source_id: Option<String>,
    alternate_code: Option<String>,
    historical_code: Option<String>,
    identifiers: Vec<String>,
    comments: Vec<CommentEntry>,
    response_blob_id: Option<u32>,
}

impl StationXmlChanBuilder {
    fn build(self, sta_lat: f64, sta_lon: f64, sta_elev: f64, sta_updated_ns: i64) -> ChannelEntry {
        let sample_rate = match self.sample_rate {
            Some(rate) => rate,
            None => match (self.sample_rate_num, self.sample_rate_den) {
                (Some(num), Some(den)) if den > 0 => f64::from(num) / f64::from(den),
                _ => 0.0,
            },
        };
        let sensor_description = if !self.sensor_description.is_empty() {
            self.sensor_description
        } else if let Some(s) = &self.sensor {
            s.summary_description()
        } else {
            String::new()
        };
        let source_id = self.source_id.filter(|s| !s.is_empty()).unwrap_or_else(|| {
            derive_channel_source_id(&self.network, &self.station, &self.location, &self.code)
        });

        ChannelEntry {
            network: self.network,
            station: self.station,
            location: self.location,
            code: self.code,
            latitude: self.latitude.unwrap_or(sta_lat),
            longitude: self.longitude.unwrap_or(sta_lon),
            elevation: self.elevation.unwrap_or(sta_elev),
            depth: self.depth,
            azimuth: self.azimuth,
            dip: self.dip,
            water_level: self.water_level,
            sample_rate,
            sample_rate_num: self.sample_rate_num,
            sample_rate_den: self.sample_rate_den,
            clock_drift: self.clock_drift,
            calibration_units: self.calibration_units,
            scale: self.scale,
            scale_freq: self.scale_freq,
            scale_units: self.scale_units,
            sensor_description,
            sensor: self.sensor,
            pre_amplifier: self.pre_amplifier,
            data_logger: self.data_logger,
            equipment: self.equipment,
            types: self.types,
            start_ns: self.start_ns,
            end_ns: self.end_ns,
            updated_ns: sta_updated_ns,
            restricted_status: self.restricted_status,
            source_id,
            alternate_code: self.alternate_code,
            historical_code: self.historical_code,
            identifiers: self.identifiers,
            comments: self.comments,
            response_blob_id: self.response_blob_id,
        }
    }
}

#[derive(Default)]
struct StationXmlStationBuilder {
    network: String,
    code: String,
    latitude: f64,
    longitude: f64,
    elevation: f64,
    site_name: String,
    site_country: Option<String>,
    vault: Option<String>,
    geology: Option<String>,
    water_level: Option<f64>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    creation_ns: Option<i64>,
    termination_ns: Option<i64>,
    restricted_status: RestrictedStatus,
    source_id: Option<String>,
    alternate_code: Option<String>,
    historical_code: Option<String>,
    identifiers: Vec<String>,
    comments: Vec<CommentEntry>,
    operators: Vec<OperatorEntry>,
    equipment: Vec<EquipmentEntry>,
    channels: Vec<ChannelEntry>,
}

#[derive(Default)]
struct StationXmlNetBuilder {
    code: String,
    description: Option<String>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    restricted_status: RestrictedStatus,
    source_id: Option<String>,
    alternate_code: Option<String>,
    historical_code: Option<String>,
    identifiers: Vec<String>,
    comments: Vec<CommentEntry>,
    operators: Vec<OperatorEntry>,
    total_number_stations: Option<u32>,
    stations: Vec<StationEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EquipKind {
    Sensor,
    PreAmplifier,
    DataLogger,
    Equipment,
}

fn parse_stationxml(
    xml: &str,
    path: &Path,
    file_mtime_ns: i64,
) -> Result<StationCacheData, StationError> {
    let mut reader = Reader::from_str(xml);
    let mut stack: Vec<String> = Vec::new();
    let mut text_buf = String::new();
    let mut saw_root = false;
    let mut doc_created_ns: Option<i64> = None;

    let mut pool = ResponsePoolBuilder::new();
    let mut networks: Vec<StationXmlNetBuilder> = Vec::new();
    let mut cur_net: Option<StationXmlNetBuilder> = None;
    let mut cur_sta: Option<StationXmlStationBuilder> = None;
    let mut cur_chan: Option<StationXmlChanBuilder> = None;
    let mut cur_resp: Option<ResponseCapture> = None;
    let mut cur_comment: Option<CommentEntry> = None;
    let mut cur_operator: Option<OperatorEntry> = None;
    let mut cur_equip: Option<(EquipKind, EquipmentEntry)> = None;
    let mut cur_cal_units: Option<(String, Option<String>)> = None;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                if let Some(resp) = cur_resp.as_mut() {
                    resp.on_start(&e, path)?;
                    continue;
                }

                let name = e.local_name().as_ref().to_string();
                text_buf.clear();
                if !saw_root && name == "FDSNStationXML" {
                    saw_root = true;
                }

                match name.as_str() {
                    "Network" => {
                        let code = required_attr(&e, "code", "Network", FORMAT_STATIONXML, path)?;
                        let start_ns = parse_optional_time_ns(
                            attr_value(&e, "startDate", FORMAT_STATIONXML, path)?.as_deref(),
                        );
                        let end_ns = parse_optional_time_ns(
                            attr_value(&e, "endDate", FORMAT_STATIONXML, path)?.as_deref(),
                        );
                        let restricted_status =
                            attr_value(&e, "restrictedStatus", FORMAT_STATIONXML, path)?
                                .map(|s| RestrictedStatus::parse(&s))
                                .unwrap_or_default();
                        let source_id = attr_value(&e, "sourceID", FORMAT_STATIONXML, path)?;
                        let alternate_code =
                            attr_value(&e, "alternateCode", FORMAT_STATIONXML, path)?;
                        let historical_code =
                            attr_value(&e, "historicalCode", FORMAT_STATIONXML, path)?;
                        cur_net = Some(StationXmlNetBuilder {
                            code,
                            start_ns,
                            end_ns,
                            restricted_status,
                            source_id,
                            alternate_code,
                            historical_code,
                            ..StationXmlNetBuilder::default()
                        });
                    }
                    "Station" => {
                        let net_code =
                            cur_net.as_ref().map(|n| n.code.clone()).ok_or_else(|| {
                                StationError::Parse {
                                    format: FORMAT_STATIONXML,
                                    path: path.to_path_buf(),
                                    reason: "<Station> encountered outside <Network>".to_string(),
                                }
                            })?;
                        let code = required_attr(&e, "code", "Station", FORMAT_STATIONXML, path)?;
                        let start_ns = parse_optional_time_ns(
                            attr_value(&e, "startDate", FORMAT_STATIONXML, path)?.as_deref(),
                        );
                        let end_ns = parse_optional_time_ns(
                            attr_value(&e, "endDate", FORMAT_STATIONXML, path)?.as_deref(),
                        );
                        let restricted_status =
                            attr_value(&e, "restrictedStatus", FORMAT_STATIONXML, path)?
                                .map(|s| RestrictedStatus::parse(&s))
                                .unwrap_or_default();
                        let source_id = attr_value(&e, "sourceID", FORMAT_STATIONXML, path)?;
                        let alternate_code =
                            attr_value(&e, "alternateCode", FORMAT_STATIONXML, path)?;
                        let historical_code =
                            attr_value(&e, "historicalCode", FORMAT_STATIONXML, path)?;
                        cur_sta = Some(StationXmlStationBuilder {
                            network: net_code,
                            code,
                            start_ns,
                            end_ns,
                            restricted_status,
                            source_id,
                            alternate_code,
                            historical_code,
                            ..StationXmlStationBuilder::default()
                        });
                    }
                    "Channel" => {
                        let sta = cur_sta.as_ref().ok_or_else(|| StationError::Parse {
                            format: FORMAT_STATIONXML,
                            path: path.to_path_buf(),
                            reason: "<Channel> encountered outside <Station>".to_string(),
                        })?;
                        let code = required_attr(&e, "code", "Channel", FORMAT_STATIONXML, path)?;
                        let location = attr_value(&e, "locationCode", FORMAT_STATIONXML, path)?
                            .unwrap_or_default()
                            .trim()
                            .to_string();
                        let start_ns = parse_optional_time_ns(
                            attr_value(&e, "startDate", FORMAT_STATIONXML, path)?.as_deref(),
                        );
                        let end_ns = parse_optional_time_ns(
                            attr_value(&e, "endDate", FORMAT_STATIONXML, path)?.as_deref(),
                        );
                        let restricted_status =
                            attr_value(&e, "restrictedStatus", FORMAT_STATIONXML, path)?
                                .map(|s| RestrictedStatus::parse(&s))
                                .unwrap_or_default();
                        let source_id = attr_value(&e, "sourceID", FORMAT_STATIONXML, path)?;
                        let alternate_code =
                            attr_value(&e, "alternateCode", FORMAT_STATIONXML, path)?;
                        let historical_code =
                            attr_value(&e, "historicalCode", FORMAT_STATIONXML, path)?;
                        cur_chan = Some(StationXmlChanBuilder {
                            network: sta.network.clone(),
                            station: sta.code.clone(),
                            location,
                            code,
                            start_ns,
                            end_ns,
                            restricted_status,
                            source_id,
                            alternate_code,
                            historical_code,
                            ..StationXmlChanBuilder::default()
                        });
                    }
                    "Response" if cur_chan.is_some() => {
                        cur_resp = Some(ResponseCapture::start(&e, path)?);
                        continue;
                    }
                    "Comment" => {
                        let id = attr_value(&e, "id", FORMAT_STATIONXML, path)?
                            .and_then(|v| v.trim().parse::<u32>().ok());
                        let subject = attr_value(&e, "subject", FORMAT_STATIONXML, path)?;
                        cur_comment = Some(CommentEntry {
                            id,
                            subject,
                            ..CommentEntry::default()
                        });
                    }
                    "Operator" => {
                        cur_operator = Some(OperatorEntry::default());
                    }
                    "Sensor" if cur_chan.is_some() => {
                        let rid = attr_value(&e, "resourceId", FORMAT_STATIONXML, path)?;
                        cur_equip = Some((
                            EquipKind::Sensor,
                            EquipmentEntry {
                                resource_id: rid,
                                ..EquipmentEntry::default()
                            },
                        ));
                    }
                    "PreAmplifier" if cur_chan.is_some() => {
                        let rid = attr_value(&e, "resourceId", FORMAT_STATIONXML, path)?;
                        cur_equip = Some((
                            EquipKind::PreAmplifier,
                            EquipmentEntry {
                                resource_id: rid,
                                ..EquipmentEntry::default()
                            },
                        ));
                    }
                    "DataLogger" if cur_chan.is_some() => {
                        let rid = attr_value(&e, "resourceId", FORMAT_STATIONXML, path)?;
                        cur_equip = Some((
                            EquipKind::DataLogger,
                            EquipmentEntry {
                                resource_id: rid,
                                ..EquipmentEntry::default()
                            },
                        ));
                    }
                    "Equipment" if cur_chan.is_some() || cur_sta.is_some() => {
                        let rid = attr_value(&e, "resourceId", FORMAT_STATIONXML, path)?;
                        cur_equip = Some((
                            EquipKind::Equipment,
                            EquipmentEntry {
                                resource_id: rid,
                                ..EquipmentEntry::default()
                            },
                        ));
                    }
                    "CalibrationUnits" if cur_chan.is_some() => {
                        cur_cal_units = Some((String::new(), None));
                    }
                    _ => {}
                }

                stack.push(name);
            }
            Ok(Event::Empty(e)) => {
                if let Some(resp) = cur_resp.as_mut() {
                    resp.on_empty(&e, path)?;
                    continue;
                }
                let local = e.local_name();
                let name = local.as_ref();
                if !saw_root && name == "FDSNStationXML" {
                    saw_root = true;
                }
            }
            Ok(Event::Text(e)) => {
                if let Some(resp) = cur_resp.as_mut() {
                    resp.text_buf.push_str(&e.xml10_content());
                } else {
                    text_buf.push_str(&e.xml10_content());
                }
            }
            Ok(Event::CData(e)) => {
                if let Some(resp) = cur_resp.as_mut() {
                    resp.text_buf.push_str(&e.xml10_content());
                } else {
                    text_buf.push_str(&e.xml10_content());
                }
            }
            Ok(Event::GeneralRef(e)) => {
                if let Some(resp) = cur_resp.as_mut() {
                    decode_general_ref(&e, FORMAT_STATIONXML, path, &mut resp.text_buf)?;
                } else {
                    decode_general_ref(&e, FORMAT_STATIONXML, path, &mut text_buf)?;
                }
            }
            Ok(Event::End(e)) => {
                let local = e.local_name();
                let end_name = local.as_ref();

                if let Some(mut resp) = cur_resp.take() {
                    let done = resp.on_end(end_name, path)?;
                    if done {
                        let fin = resp.finish(path)?;
                        let blob_id = pool.intern(fin.xml);
                        if let Some(chan) = cur_chan.as_mut() {
                            chan.response_blob_id = Some(blob_id);
                            if chan.scale.is_none() {
                                chan.scale = fin.scale;
                            }
                            if chan.scale_freq.is_none() {
                                chan.scale_freq = fin.scale_freq;
                            }
                            if chan.scale_units.is_none() {
                                chan.scale_units = fin.scale_units;
                            }
                        }
                    } else {
                        cur_resp = Some(resp);
                    }
                    continue;
                }

                let expected = stack.pop();
                if expected.as_deref() != Some(end_name) {
                    return Err(StationError::Parse {
                        format: FORMAT_STATIONXML,
                        path: path.to_path_buf(),
                        reason: format!("mismatched closing tag </{end_name}>"),
                    });
                }

                let parent = stack.last().map(String::as_str);
                let trimmed = text_buf.trim();

                if parent == Some("FDSNStationXML") && end_name == "Created" && !trimmed.is_empty()
                {
                    doc_created_ns = parse_optional_time_ns(Some(trimmed));
                }

                if let Some(comment) = cur_comment.as_mut() {
                    if !trimmed.is_empty() {
                        match (parent, end_name) {
                            (Some("Comment"), "Value") => comment.value = trimmed.to_string(),
                            (Some("Comment"), "BeginEffectiveTime") => {
                                comment.begin_effective_ns = parse_optional_time_ns(Some(trimmed));
                            }
                            (Some("Comment"), "EndEffectiveTime") => {
                                comment.end_effective_ns = parse_optional_time_ns(Some(trimmed));
                            }
                            (Some("Author"), "Name") => comment.authors.push(trimmed.to_string()),
                            _ => {}
                        }
                    }
                } else if let Some(op) = cur_operator.as_mut() {
                    if !trimmed.is_empty() {
                        match (parent, end_name) {
                            (Some("Operator"), "Agency") => op.agency = trimmed.to_string(),
                            (Some("Operator"), "WebSite") => op.website = Some(trimmed.to_string()),
                            (Some("Contact"), "Name") => op.contacts.push(trimmed.to_string()),
                            _ => {}
                        }
                    }
                } else if let Some((_, eq)) = cur_equip.as_mut() {
                    if !trimmed.is_empty() {
                        match end_name {
                            "Type" => eq.eq_type = Some(trimmed.to_string()),
                            "Description" => eq.description = Some(trimmed.to_string()),
                            "Manufacturer" => eq.manufacturer = Some(trimmed.to_string()),
                            "Vendor" => eq.vendor = Some(trimmed.to_string()),
                            "Model" => eq.model = Some(trimmed.to_string()),
                            "SerialNumber" => eq.serial_number = Some(trimmed.to_string()),
                            "InstallationDate" => {
                                eq.installation_date_ns = parse_optional_time_ns(Some(trimmed));
                            }
                            "RemovalDate" => {
                                eq.removal_date_ns = parse_optional_time_ns(Some(trimmed));
                            }
                            _ => {}
                        }
                    }
                } else if let Some((ref mut cu_name, ref mut cu_desc)) = cur_cal_units {
                    if !trimmed.is_empty() {
                        match end_name {
                            "Name" => *cu_name = trimmed.to_string(),
                            "Description" => *cu_desc = Some(trimmed.to_string()),
                            _ => {}
                        }
                    }
                } else if let Some(chan) = cur_chan.as_mut() {
                    if !trimmed.is_empty() {
                        match (parent, end_name) {
                            (Some("Channel"), "Latitude") => {
                                chan.latitude =
                                    Some(parse_f64(trimmed, "Latitude", FORMAT_STATIONXML, path)?);
                            }
                            (Some("Channel"), "Longitude") => {
                                chan.longitude =
                                    Some(parse_f64(trimmed, "Longitude", FORMAT_STATIONXML, path)?);
                            }
                            (Some("Channel"), "Elevation") => {
                                chan.elevation =
                                    Some(parse_f64(trimmed, "Elevation", FORMAT_STATIONXML, path)?);
                            }
                            (Some("Channel"), "Depth") => {
                                chan.depth = parse_f64(trimmed, "Depth", FORMAT_STATIONXML, path)?;
                            }
                            (Some("Channel"), "Azimuth") => {
                                chan.azimuth =
                                    parse_f64(trimmed, "Azimuth", FORMAT_STATIONXML, path)?;
                            }
                            (Some("Channel"), "Dip") => {
                                chan.dip = parse_f64(trimmed, "Dip", FORMAT_STATIONXML, path)?;
                            }
                            (Some("Channel"), "WaterLevel") => {
                                chan.water_level = Some(parse_f64(
                                    trimmed,
                                    "WaterLevel",
                                    FORMAT_STATIONXML,
                                    path,
                                )?);
                            }
                            (Some("Channel"), "Type") => chan.types.push(trimmed.to_string()),
                            (Some("Channel"), "SampleRate") => {
                                chan.sample_rate = Some(parse_f64(
                                    trimmed,
                                    "SampleRate",
                                    FORMAT_STATIONXML,
                                    path,
                                )?);
                            }
                            (Some("SampleRateRatio"), "NumberSamples") => {
                                chan.sample_rate_num = trimmed.parse::<u32>().ok();
                            }
                            (Some("SampleRateRatio"), "NumberSeconds") => {
                                chan.sample_rate_den = trimmed.parse::<u32>().ok();
                            }
                            (Some("Channel"), "ClockDrift") => {
                                chan.clock_drift = Some(parse_f64(
                                    trimmed,
                                    "ClockDrift",
                                    FORMAT_STATIONXML,
                                    path,
                                )?);
                            }
                            (Some("Channel"), "Identifier") => {
                                chan.identifiers.push(trimmed.to_string());
                            }
                            _ => {}
                        }
                    }
                } else if let Some(sta) = cur_sta.as_mut() {
                    if !trimmed.is_empty() {
                        match (parent, end_name) {
                            (Some("Station"), "Latitude") => {
                                sta.latitude =
                                    parse_f64(trimmed, "Latitude", FORMAT_STATIONXML, path)?;
                            }
                            (Some("Station"), "Longitude") => {
                                sta.longitude =
                                    parse_f64(trimmed, "Longitude", FORMAT_STATIONXML, path)?;
                            }
                            (Some("Station"), "Elevation") => {
                                sta.elevation =
                                    parse_f64(trimmed, "Elevation", FORMAT_STATIONXML, path)?;
                            }
                            (Some("Site"), "Name") => sta.site_name = trimmed.to_string(),
                            (Some("Site"), "Country") => {
                                sta.site_country = Some(trimmed.to_string())
                            }
                            (Some("Station"), "WaterLevel") => {
                                sta.water_level = Some(parse_f64(
                                    trimmed,
                                    "WaterLevel",
                                    FORMAT_STATIONXML,
                                    path,
                                )?);
                            }
                            (Some("Station"), "Vault") => sta.vault = Some(trimmed.to_string()),
                            (Some("Station"), "Geology") => sta.geology = Some(trimmed.to_string()),
                            (Some("Station"), "CreationDate") => {
                                sta.creation_ns = parse_optional_time_ns(Some(trimmed));
                            }
                            (Some("Station"), "TerminationDate") => {
                                sta.termination_ns = parse_optional_time_ns(Some(trimmed));
                            }
                            (Some("Station"), "Identifier") => {
                                sta.identifiers.push(trimmed.to_string());
                            }
                            _ => {}
                        }
                    }
                } else if let Some(net) = cur_net.as_mut()
                    && !trimmed.is_empty()
                {
                    match (parent, end_name) {
                        (Some("Network"), "Description") => {
                            net.description = Some(trimmed.to_string());
                        }
                        (Some("Network"), "Identifier") => {
                            net.identifiers.push(trimmed.to_string());
                        }
                        (Some("Network"), "TotalNumberStations") => {
                            net.total_number_stations = trimmed.parse::<u32>().ok();
                        }
                        _ => {}
                    }
                }

                match end_name {
                    "Comment" => {
                        if let Some(c) = cur_comment.take() {
                            if let Some(chan) = cur_chan.as_mut() {
                                chan.comments.push(c);
                            } else if let Some(sta) = cur_sta.as_mut() {
                                sta.comments.push(c);
                            } else if let Some(net) = cur_net.as_mut() {
                                net.comments.push(c);
                            }
                        }
                    }
                    "Operator" => {
                        if let Some(op) = cur_operator.take() {
                            if let Some(sta) = cur_sta.as_mut() {
                                sta.operators.push(op);
                            } else if let Some(net) = cur_net.as_mut() {
                                net.operators.push(op);
                            }
                        }
                    }
                    "Sensor" | "PreAmplifier" | "DataLogger" | "Equipment"
                        if cur_equip.is_some() =>
                    {
                        let matches_kind = matches!(
                            (&cur_equip, end_name),
                            (Some((EquipKind::Sensor, _)), "Sensor")
                                | (Some((EquipKind::PreAmplifier, _)), "PreAmplifier")
                                | (Some((EquipKind::DataLogger, _)), "DataLogger")
                                | (Some((EquipKind::Equipment, _)), "Equipment")
                        );
                        if matches_kind && let Some((kind, eq)) = cur_equip.take() {
                            if let Some(chan) = cur_chan.as_mut() {
                                match kind {
                                    EquipKind::Sensor => {
                                        let desc = eq.summary_description();
                                        if !desc.is_empty() {
                                            chan.sensor_description = desc;
                                        }
                                        chan.sensor = Some(eq);
                                    }
                                    EquipKind::PreAmplifier => chan.pre_amplifier = Some(eq),
                                    EquipKind::DataLogger => chan.data_logger = Some(eq),
                                    EquipKind::Equipment => chan.equipment.push(eq),
                                }
                            } else if let Some(sta) = cur_sta.as_mut() {
                                sta.equipment.push(eq);
                            }
                        }
                    }
                    "CalibrationUnits" => {
                        if let (Some(chan), Some(cu)) = (cur_chan.as_mut(), cur_cal_units.take())
                            && !cu.0.is_empty()
                        {
                            chan.calibration_units = Some(cu);
                        }
                    }
                    "Channel" => {
                        if let (Some(sta), Some(chan)) = (cur_sta.as_mut(), cur_chan.take()) {
                            let sta_upd =
                                sta.creation_ns.or(doc_created_ns).unwrap_or(file_mtime_ns);
                            sta.channels.push(chan.build(
                                sta.latitude,
                                sta.longitude,
                                sta.elevation,
                                sta_upd,
                            ));
                        }
                    }
                    "Station" => {
                        if let (Some(net), Some(sta)) = (cur_net.as_mut(), cur_sta.take()) {
                            let updated_ns =
                                sta.creation_ns.or(doc_created_ns).unwrap_or(file_mtime_ns);
                            net.stations.push(StationEntry {
                                network: sta.network,
                                code: sta.code,
                                latitude: sta.latitude,
                                longitude: sta.longitude,
                                elevation: sta.elevation,
                                site_name: sta.site_name,
                                site_country: sta.site_country,
                                vault: sta.vault,
                                geology: sta.geology,
                                water_level: sta.water_level,
                                start_ns: sta.start_ns,
                                end_ns: sta.end_ns,
                                creation_ns: sta.creation_ns,
                                termination_ns: sta.termination_ns,
                                updated_ns,
                                restricted_status: sta.restricted_status,
                                source_id: sta.source_id,
                                alternate_code: sta.alternate_code,
                                historical_code: sta.historical_code,
                                identifiers: sta.identifiers,
                                comments: sta.comments,
                                operators: sta.operators,
                                equipment: sta.equipment,
                                channels: sta.channels,
                            });
                        }
                    }
                    "Network" => {
                        if let Some(net) = cur_net.take() {
                            networks.push(net);
                        }
                    }
                    _ => {}
                }

                text_buf.clear();
            }
            Ok(Event::Eof) => break,
            Err(err) => {
                return Err(StationError::Parse {
                    format: FORMAT_STATIONXML,
                    path: path.to_path_buf(),
                    reason: format!("XML parse error: {err}"),
                });
            }
            _ => {}
        }
    }

    if !stack.is_empty() || cur_resp.is_some() {
        return Err(StationError::Parse {
            format: FORMAT_STATIONXML,
            path: path.to_path_buf(),
            reason: format!("unclosed XML element(s): {}", stack.join(", ")),
        });
    }
    if !saw_root {
        return Err(StationError::Parse {
            format: FORMAT_STATIONXML,
            path: path.to_path_buf(),
            reason: "missing <FDSNStationXML> root element".to_string(),
        });
    }

    let mut data = StationCacheData::empty();
    let default_net_updated = doc_created_ns.unwrap_or(file_mtime_ns);
    for net in networks {
        let mut net_updated = default_net_updated;
        for sta in &net.stations {
            net_updated = net_updated.max(sta.updated_ns);
        }
        data.networks.push(NetworkEntry {
            code: net.code,
            description: net.description,
            start_ns: net.start_ns,
            end_ns: net.end_ns,
            updated_ns: net_updated,
            restricted_status: net.restricted_status,
            source_id: net.source_id,
            alternate_code: net.alternate_code,
            historical_code: net.historical_code,
            identifiers: net.identifiers,
            comments: net.comments,
            operators: net.operators,
            total_number_stations: net.total_number_stations,
            stations: net.stations,
        });
    }
    data.response_blobs = pool.into_blobs();
    data.normalize();
    Ok(data)
}

// ============================================================================
// SeisComP SC3ML Parser + StationXML 1.2 <Response> Compiler
// ============================================================================

#[derive(Default, Clone)]
struct Sc3Sensor {
    name: String,
    description: String,
    model: String,
    manufacturer: String,
    sensor_type: String,
    unit: String,
    response_ref: Option<String>,
}

impl Sc3Sensor {
    fn to_equipment(&self) -> EquipmentEntry {
        EquipmentEntry {
            resource_id: None,
            eq_type: (!self.sensor_type.is_empty()).then(|| self.sensor_type.clone()),
            description: (!self.description.is_empty())
                .then(|| self.description.clone())
                .or_else(|| (!self.name.is_empty()).then(|| self.name.clone())),
            manufacturer: (!self.manufacturer.is_empty()).then(|| self.manufacturer.clone()),
            vendor: None,
            model: (!self.model.is_empty()).then(|| self.model.clone()),
            serial_number: None,
            installation_date_ns: None,
            removal_date_ns: None,
        }
    }
}

#[derive(Default, Clone)]
struct Sc3Decimation {
    num: u32,
    den: u32,
    analogue_chain: Vec<String>,
    digital_chain: Vec<String>,
}

#[derive(Default, Clone)]
struct Sc3Datalogger {
    name: String,
    description: String,
    model: String,
    manufacturer: String,
    gain: Option<f64>,
    max_clock_drift: Option<f64>,
    decimations: Vec<Sc3Decimation>,
}

impl Sc3Datalogger {
    fn to_equipment(&self) -> EquipmentEntry {
        EquipmentEntry {
            resource_id: None,
            eq_type: None,
            description: (!self.description.is_empty())
                .then(|| self.description.clone())
                .or_else(|| (!self.name.is_empty()).then(|| self.name.clone())),
            manufacturer: (!self.manufacturer.is_empty()).then(|| self.manufacturer.clone()),
            vendor: None,
            model: (!self.model.is_empty()).then(|| self.model.clone()),
            serial_number: None,
            installation_date_ns: None,
            removal_date_ns: None,
        }
    }
}

#[derive(Clone)]
enum Sc3Response {
    Paz(Sc3Paz),
    Fir(Sc3Fir),
    Iir(Sc3Iir),
    Polynomial(Sc3Poly),
    Fap(Sc3Fap),
}

#[derive(Default, Clone)]
struct Sc3Paz {
    pz_type: String,
    gain: Option<f64>,
    gain_freq: Option<f64>,
    norm_factor: Option<f64>,
    norm_freq: Option<f64>,
    zeros: Vec<(f64, f64)>,
    poles: Vec<(f64, f64)>,
}

#[derive(Default, Clone)]
struct Sc3Fir {
    gain: Option<f64>,
    gain_freq: Option<f64>,
    decimation_factor: Option<u32>,
    delay: Option<f64>,
    correction: Option<f64>,
    symmetry: String,
    coeffs: Vec<f64>,
}

#[derive(Default, Clone)]
struct Sc3Iir {
    cf_type: String,
    gain: Option<f64>,
    gain_freq: Option<f64>,
    decimation_factor: Option<u32>,
    delay: Option<f64>,
    correction: Option<f64>,
    numerators: Vec<f64>,
    denominators: Vec<f64>,
}

#[derive(Default, Clone)]
struct Sc3Poly {
    gain: Option<f64>,
    gain_freq: Option<f64>,
    approx_type: String,
    freq_low: Option<f64>,
    freq_high: Option<f64>,
    approx_low: Option<f64>,
    approx_high: Option<f64>,
    max_error: Option<f64>,
    coeffs: Vec<f64>,
}

#[derive(Default, Clone)]
struct Sc3Fap {
    gain: Option<f64>,
    gain_freq: Option<f64>,
    tuples: Vec<(f64, f64, f64)>,
}

#[derive(Default)]
struct Sc3Stream {
    location: String,
    code: String,
    latitude: f64,
    longitude: f64,
    elevation: f64,
    depth: f64,
    azimuth: f64,
    dip: f64,
    sample_rate: Option<f64>,
    sample_rate_num: Option<u32>,
    sample_rate_den: Option<u32>,
    gain: Option<f64>,
    gain_freq: Option<f64>,
    gain_unit: String,
    sensor_ref: Option<String>,
    datalogger_ref: Option<String>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    restricted: bool,
}

struct Sc3Loc {
    code: String,
    latitude: Option<f64>,
    longitude: Option<f64>,
    elevation: Option<f64>,
}

#[derive(Default)]
struct Sc3Station {
    network: String,
    code: String,
    latitude: f64,
    longitude: f64,
    elevation: f64,
    site_name: String,
    country: Option<String>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    restricted: bool,
    streams: Vec<Sc3Stream>,
}

#[derive(Default)]
struct Sc3Network {
    code: String,
    description: Option<String>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    restricted: bool,
    stations: Vec<Sc3Station>,
}

fn parse_sc3ml(
    xml: &str,
    path: &Path,
    file_mtime_ns: i64,
) -> Result<StationCacheData, StationError> {
    let mut reader = Reader::from_str(xml);
    let mut stack: Vec<String> = Vec::new();
    let mut text_buf = String::new();
    let mut saw_root = false;

    let mut sensors: HashMap<String, Sc3Sensor> = HashMap::new();
    let mut dataloggers: HashMap<String, Sc3Datalogger> = HashMap::new();
    let mut responses: HashMap<String, Sc3Response> = HashMap::new();
    let mut networks: Vec<Sc3Network> = Vec::new();

    let mut cur_sensor: Option<(String, Sc3Sensor)> = None;
    let mut cur_dl: Option<(String, Sc3Datalogger)> = None;
    let mut cur_decim: Option<Sc3Decimation> = None;
    let mut cur_paz: Option<(String, Sc3Paz)> = None;
    let mut cur_fir: Option<(String, Sc3Fir)> = None;
    let mut cur_iir: Option<(String, Sc3Iir)> = None;
    let mut cur_poly: Option<(String, Sc3Poly)> = None;
    let mut cur_fap: Option<(String, Sc3Fap)> = None;

    let mut cur_net: Option<Sc3Network> = None;
    let mut cur_sta: Option<Sc3Station> = None;
    let mut cur_loc: Option<Sc3Loc> = None;
    let mut cur_stream: Option<Sc3Stream> = None;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = e.local_name().as_ref().to_string();
                text_buf.clear();
                if !saw_root && (name == "seiscomp" || name == "Inventory") {
                    saw_root = true;
                }

                match name.as_str() {
                    "sensor" if cur_stream.is_none() => {
                        if let Some(id) = attr_value(&e, "publicID", FORMAT_SC3ML, path)? {
                            cur_sensor = Some((id, Sc3Sensor::default()));
                        }
                    }
                    "datalogger" if cur_stream.is_none() => {
                        if let Some(id) = attr_value(&e, "publicID", FORMAT_SC3ML, path)? {
                            cur_dl = Some((id, Sc3Datalogger::default()));
                        }
                    }
                    "decimation" if cur_dl.is_some() => {
                        let num = attr_value(&e, "sampleRateNumerator", FORMAT_SC3ML, path)?
                            .and_then(|v| v.trim().parse::<u32>().ok())
                            .unwrap_or(0);
                        let den = attr_value(&e, "sampleRateDenominator", FORMAT_SC3ML, path)?
                            .and_then(|v| v.trim().parse::<u32>().ok())
                            .unwrap_or(1);
                        cur_decim = Some(Sc3Decimation {
                            num,
                            den,
                            analogue_chain: Vec::new(),
                            digital_chain: Vec::new(),
                        });
                    }
                    "responsePAZ" => {
                        if let Some(id) = attr_value(&e, "publicID", FORMAT_SC3ML, path)? {
                            cur_paz = Some((id, Sc3Paz::default()));
                        }
                    }
                    "responseFIR" => {
                        if let Some(id) = attr_value(&e, "publicID", FORMAT_SC3ML, path)? {
                            cur_fir = Some((id, Sc3Fir::default()));
                        }
                    }
                    "responseIIR" => {
                        if let Some(id) = attr_value(&e, "publicID", FORMAT_SC3ML, path)? {
                            cur_iir = Some((id, Sc3Iir::default()));
                        }
                    }
                    "responsePolynomial" => {
                        if let Some(id) = attr_value(&e, "publicID", FORMAT_SC3ML, path)? {
                            cur_poly = Some((id, Sc3Poly::default()));
                        }
                    }
                    "responseFAP" => {
                        if let Some(id) = attr_value(&e, "publicID", FORMAT_SC3ML, path)? {
                            cur_fap = Some((id, Sc3Fap::default()));
                        }
                    }
                    "network" => {
                        let code = required_attr(&e, "code", "network", FORMAT_SC3ML, path)?;
                        let restricted = attr_value(&e, "restricted", FORMAT_SC3ML, path)?
                            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                        cur_net = Some(Sc3Network {
                            code,
                            restricted,
                            ..Sc3Network::default()
                        });
                    }
                    "station" => {
                        let net_code =
                            cur_net.as_ref().map(|n| n.code.clone()).ok_or_else(|| {
                                StationError::Parse {
                                    format: FORMAT_SC3ML,
                                    path: path.to_path_buf(),
                                    reason: "<station> encountered outside <network>".to_string(),
                                }
                            })?;
                        let code = required_attr(&e, "code", "station", FORMAT_SC3ML, path)?;
                        let restricted = attr_value(&e, "restricted", FORMAT_SC3ML, path)?
                            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                        cur_sta = Some(Sc3Station {
                            network: net_code,
                            code,
                            restricted,
                            ..Sc3Station::default()
                        });
                    }
                    "sensorLocation" => {
                        let code = attr_value(&e, "code", FORMAT_SC3ML, path)?
                            .unwrap_or_default()
                            .trim()
                            .to_string();
                        cur_loc = Some(Sc3Loc {
                            code,
                            latitude: None,
                            longitude: None,
                            elevation: None,
                        });
                    }
                    "stream" => {
                        let sta = cur_sta.as_ref().ok_or_else(|| StationError::Parse {
                            format: FORMAT_SC3ML,
                            path: path.to_path_buf(),
                            reason: "<stream> encountered outside <station>".to_string(),
                        })?;
                        let code = required_attr(&e, "code", "stream", FORMAT_SC3ML, path)?;
                        let sensor_ref = attr_value(&e, "sensor", FORMAT_SC3ML, path)?;
                        let datalogger_ref = attr_value(&e, "datalogger", FORMAT_SC3ML, path)?;
                        let restricted = attr_value(&e, "restricted", FORMAT_SC3ML, path)?
                            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                        let (loc_code, loc_lat, loc_lon, loc_elev) = match cur_loc.as_ref() {
                            Some(loc) => (
                                loc.code.clone(),
                                loc.latitude.unwrap_or(sta.latitude),
                                loc.longitude.unwrap_or(sta.longitude),
                                loc.elevation.unwrap_or(sta.elevation),
                            ),
                            None => (String::new(), sta.latitude, sta.longitude, sta.elevation),
                        };
                        cur_stream = Some(Sc3Stream {
                            location: loc_code,
                            code,
                            latitude: loc_lat,
                            longitude: loc_lon,
                            elevation: loc_elev,
                            sensor_ref,
                            datalogger_ref,
                            restricted,
                            ..Sc3Stream::default()
                        });
                    }
                    _ => {}
                }
                stack.push(name);
            }
            Ok(Event::Empty(e)) => {
                let local = e.local_name();
                let name = local.as_ref();
                if !saw_root && (name == "seiscomp" || name == "Inventory") {
                    saw_root = true;
                }
            }
            Ok(Event::Text(e)) => {
                text_buf.push_str(&e.xml10_content());
            }
            Ok(Event::CData(e)) => {
                text_buf.push_str(&e.xml10_content());
            }
            Ok(Event::GeneralRef(e)) => {
                decode_general_ref(&e, FORMAT_SC3ML, path, &mut text_buf)?;
            }
            Ok(Event::End(e)) => {
                let local = e.local_name();
                let end_name = local.as_ref();
                let expected = stack.pop();
                if expected.as_deref() != Some(end_name) {
                    return Err(StationError::Parse {
                        format: FORMAT_SC3ML,
                        path: path.to_path_buf(),
                        reason: format!("mismatched closing tag </{end_name}>"),
                    });
                }

                let parent = stack.last().map(String::as_str);
                let trimmed = text_buf.trim();

                if let Some((_, sensor)) = cur_sensor.as_mut() {
                    if parent == Some("sensor") && !trimmed.is_empty() {
                        match end_name {
                            "name" => sensor.name = trimmed.to_string(),
                            "description" => sensor.description = trimmed.to_string(),
                            "model" => sensor.model = trimmed.to_string(),
                            "manufacturer" => sensor.manufacturer = trimmed.to_string(),
                            "type" => sensor.sensor_type = trimmed.to_string(),
                            "unit" => sensor.unit = trimmed.to_string(),
                            "response" => sensor.response_ref = Some(trimmed.to_string()),
                            _ => {}
                        }
                    }
                } else if let Some(decim) = cur_decim.as_mut() {
                    if parent == Some("decimation") && !trimmed.is_empty() {
                        match end_name {
                            "analogueFilterChain" => {
                                decim.analogue_chain =
                                    trimmed.split_whitespace().map(str::to_string).collect();
                            }
                            "digitalFilterChain" => {
                                decim.digital_chain =
                                    trimmed.split_whitespace().map(str::to_string).collect();
                            }
                            _ => {}
                        }
                    }
                } else if let Some((_, dl)) = cur_dl.as_mut() {
                    if parent == Some("datalogger") && !trimmed.is_empty() {
                        match end_name {
                            "name" => dl.name = trimmed.to_string(),
                            "description" => dl.description = trimmed.to_string(),
                            "digitizerModel" | "recorderModel" if dl.model.is_empty() => {
                                dl.model = trimmed.to_string();
                            }
                            "digitizerManufacturer" | "recorderManufacturer"
                                if dl.manufacturer.is_empty() =>
                            {
                                dl.manufacturer = trimmed.to_string();
                            }
                            "gain" => {
                                dl.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, path)?)
                            }
                            "maxClockDrift" => {
                                dl.max_clock_drift =
                                    Some(parse_f64(trimmed, "maxClockDrift", FORMAT_SC3ML, path)?);
                            }
                            _ => {}
                        }
                    }
                } else if let Some((_, paz)) = cur_paz.as_mut() {
                    if parent == Some("responsePAZ") && !trimmed.is_empty() {
                        match end_name {
                            "type" => paz.pz_type = trimmed.to_string(),
                            "gain" => {
                                paz.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, path)?)
                            }
                            "gainFrequency" => {
                                paz.gain_freq =
                                    Some(parse_f64(trimmed, "gainFrequency", FORMAT_SC3ML, path)?);
                            }
                            "normalizationFactor" => {
                                paz.norm_factor = Some(parse_f64(
                                    trimmed,
                                    "normalizationFactor",
                                    FORMAT_SC3ML,
                                    path,
                                )?);
                            }
                            "normalizationFrequency" => {
                                paz.norm_freq = Some(parse_f64(
                                    trimmed,
                                    "normalizationFrequency",
                                    FORMAT_SC3ML,
                                    path,
                                )?);
                            }
                            "zeros" => paz.zeros = parse_sc3ml_complex_list(trimmed),
                            "poles" => paz.poles = parse_sc3ml_complex_list(trimmed),
                            _ => {}
                        }
                    }
                } else if let Some((_, fir)) = cur_fir.as_mut() {
                    if parent == Some("responseFIR") && !trimmed.is_empty() {
                        match end_name {
                            "gain" => {
                                fir.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, path)?)
                            }
                            "gainFrequency" => {
                                fir.gain_freq =
                                    Some(parse_f64(trimmed, "gainFrequency", FORMAT_SC3ML, path)?);
                            }
                            "decimationFactor" => {
                                fir.decimation_factor = trimmed.parse::<u32>().ok();
                            }
                            "delay" => {
                                fir.delay = Some(parse_f64(trimmed, "delay", FORMAT_SC3ML, path)?)
                            }
                            "correction" => {
                                fir.correction =
                                    Some(parse_f64(trimmed, "correction", FORMAT_SC3ML, path)?);
                            }
                            "symmetry" => fir.symmetry = trimmed.to_string(),
                            "coefficients" => fir.coeffs = parse_float_list(trimmed),
                            _ => {}
                        }
                    }
                } else if let Some((_, iir)) = cur_iir.as_mut() {
                    if parent == Some("responseIIR") && !trimmed.is_empty() {
                        match end_name {
                            "type" => iir.cf_type = trimmed.to_string(),
                            "gain" => {
                                iir.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, path)?)
                            }
                            "gainFrequency" => {
                                iir.gain_freq =
                                    Some(parse_f64(trimmed, "gainFrequency", FORMAT_SC3ML, path)?);
                            }
                            "decimationFactor" => {
                                iir.decimation_factor = trimmed.parse::<u32>().ok();
                            }
                            "delay" => {
                                iir.delay = Some(parse_f64(trimmed, "delay", FORMAT_SC3ML, path)?)
                            }
                            "correction" => {
                                iir.correction =
                                    Some(parse_f64(trimmed, "correction", FORMAT_SC3ML, path)?);
                            }
                            "numerators" => iir.numerators = parse_float_list(trimmed),
                            "denominators" => iir.denominators = parse_float_list(trimmed),
                            _ => {}
                        }
                    }
                } else if let Some((_, poly)) = cur_poly.as_mut() {
                    if parent == Some("responsePolynomial") && !trimmed.is_empty() {
                        match end_name {
                            "gain" => {
                                poly.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, path)?)
                            }
                            "gainFrequency" => {
                                poly.gain_freq =
                                    Some(parse_f64(trimmed, "gainFrequency", FORMAT_SC3ML, path)?);
                            }
                            "approximationType" => poly.approx_type = trimmed.to_string(),
                            "frequencyLowerBound" => {
                                poly.freq_low = Some(parse_f64(
                                    trimmed,
                                    "frequencyLowerBound",
                                    FORMAT_SC3ML,
                                    path,
                                )?);
                            }
                            "frequencyUpperBound" => {
                                poly.freq_high = Some(parse_f64(
                                    trimmed,
                                    "frequencyUpperBound",
                                    FORMAT_SC3ML,
                                    path,
                                )?);
                            }
                            "approximationLowerBound" => {
                                poly.approx_low = Some(parse_f64(
                                    trimmed,
                                    "approximationLowerBound",
                                    FORMAT_SC3ML,
                                    path,
                                )?);
                            }
                            "approximationUpperBound" => {
                                poly.approx_high = Some(parse_f64(
                                    trimmed,
                                    "approximationUpperBound",
                                    FORMAT_SC3ML,
                                    path,
                                )?);
                            }
                            "approximationError" => {
                                poly.max_error = Some(parse_f64(
                                    trimmed,
                                    "approximationError",
                                    FORMAT_SC3ML,
                                    path,
                                )?);
                            }
                            "coefficients" => poly.coeffs = parse_float_list(trimmed),
                            _ => {}
                        }
                    }
                } else if let Some((_, fap)) = cur_fap.as_mut() {
                    if parent == Some("responseFAP") && !trimmed.is_empty() {
                        match end_name {
                            "gain" => {
                                fap.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, path)?)
                            }
                            "gainFrequency" => {
                                fap.gain_freq =
                                    Some(parse_f64(trimmed, "gainFrequency", FORMAT_SC3ML, path)?);
                            }
                            "tuples" => fap.tuples = parse_sc3ml_fap_tuples(trimmed),
                            _ => {}
                        }
                    }
                } else if let Some(stream) = cur_stream.as_mut() {
                    if parent == Some("stream") && !trimmed.is_empty() {
                        match end_name {
                            "start" => stream.start_ns = parse_optional_time_ns(Some(trimmed)),
                            "end" => stream.end_ns = parse_optional_time_ns(Some(trimmed)),
                            "depth" => {
                                stream.depth = parse_f64(trimmed, "depth", FORMAT_SC3ML, path)?
                            }
                            "azimuth" => {
                                stream.azimuth = parse_f64(trimmed, "azimuth", FORMAT_SC3ML, path)?;
                            }
                            "dip" => stream.dip = parse_f64(trimmed, "dip", FORMAT_SC3ML, path)?,
                            "sampleRate" => {
                                stream.sample_rate =
                                    Some(parse_f64(trimmed, "sampleRate", FORMAT_SC3ML, path)?);
                            }
                            "sampleRateNumerator" => {
                                stream.sample_rate_num = trimmed.parse::<u32>().ok();
                            }
                            "sampleRateDenominator" => {
                                stream.sample_rate_den = trimmed.parse::<u32>().ok();
                            }
                            "gain" => {
                                stream.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, path)?);
                            }
                            "gainFrequency" => {
                                stream.gain_freq =
                                    Some(parse_f64(trimmed, "gainFrequency", FORMAT_SC3ML, path)?);
                            }
                            "gainUnit" => stream.gain_unit = trimmed.to_string(),
                            "sensor" => stream.sensor_ref = Some(trimmed.to_string()),
                            "datalogger" => stream.datalogger_ref = Some(trimmed.to_string()),
                            "restricted" => {
                                stream.restricted = trimmed.eq_ignore_ascii_case("true")
                            }
                            _ => {}
                        }
                    }
                } else if let Some(loc) = cur_loc.as_mut() {
                    if parent == Some("sensorLocation") && !trimmed.is_empty() {
                        match end_name {
                            "latitude" => {
                                loc.latitude =
                                    Some(parse_f64(trimmed, "latitude", FORMAT_SC3ML, path)?);
                            }
                            "longitude" => {
                                loc.longitude =
                                    Some(parse_f64(trimmed, "longitude", FORMAT_SC3ML, path)?);
                            }
                            "elevation" => {
                                loc.elevation =
                                    Some(parse_f64(trimmed, "elevation", FORMAT_SC3ML, path)?);
                            }
                            _ => {}
                        }
                    }
                } else if let Some(sta) = cur_sta.as_mut() {
                    if parent == Some("station") && !trimmed.is_empty() {
                        match end_name {
                            "start" => sta.start_ns = parse_optional_time_ns(Some(trimmed)),
                            "end" => sta.end_ns = parse_optional_time_ns(Some(trimmed)),
                            "description" => sta.site_name = trimmed.to_string(),
                            "place" if sta.site_name.is_empty() => {
                                sta.site_name = trimmed.to_string();
                            }
                            "country" => sta.country = Some(trimmed.to_string()),
                            "latitude" => {
                                sta.latitude = parse_f64(trimmed, "latitude", FORMAT_SC3ML, path)?;
                            }
                            "longitude" => {
                                sta.longitude =
                                    parse_f64(trimmed, "longitude", FORMAT_SC3ML, path)?;
                            }
                            "elevation" => {
                                sta.elevation =
                                    parse_f64(trimmed, "elevation", FORMAT_SC3ML, path)?;
                            }
                            "restricted" => sta.restricted = trimmed.eq_ignore_ascii_case("true"),
                            _ => {}
                        }
                    }
                } else if let Some(net) = cur_net.as_mut()
                    && parent == Some("network")
                    && !trimmed.is_empty()
                {
                    match end_name {
                        "start" => net.start_ns = parse_optional_time_ns(Some(trimmed)),
                        "end" => net.end_ns = parse_optional_time_ns(Some(trimmed)),
                        "description" => net.description = Some(trimmed.to_string()),
                        "restricted" => net.restricted = trimmed.eq_ignore_ascii_case("true"),
                        _ => {}
                    }
                }

                match end_name {
                    "sensor" if cur_stream.is_none() => {
                        if let Some((id, s)) = cur_sensor.take() {
                            sensors.insert(id, s);
                        }
                    }
                    "decimation" if cur_dl.is_some() => {
                        if let (Some((_, dl)), Some(decim)) = (cur_dl.as_mut(), cur_decim.take()) {
                            dl.decimations.push(decim);
                        }
                    }
                    "datalogger" if cur_stream.is_none() => {
                        if let Some((id, dl)) = cur_dl.take() {
                            dataloggers.insert(id, dl);
                        }
                    }
                    "responsePAZ" => {
                        if let Some((id, p)) = cur_paz.take() {
                            responses.insert(id, Sc3Response::Paz(p));
                        }
                    }
                    "responseFIR" => {
                        if let Some((id, f)) = cur_fir.take() {
                            responses.insert(id, Sc3Response::Fir(f));
                        }
                    }
                    "responseIIR" => {
                        if let Some((id, i)) = cur_iir.take() {
                            responses.insert(id, Sc3Response::Iir(i));
                        }
                    }
                    "responsePolynomial" => {
                        if let Some((id, p)) = cur_poly.take() {
                            responses.insert(id, Sc3Response::Polynomial(p));
                        }
                    }
                    "responseFAP" => {
                        if let Some((id, f)) = cur_fap.take() {
                            responses.insert(id, Sc3Response::Fap(f));
                        }
                    }
                    "stream" => {
                        if let (Some(sta), Some(s)) = (cur_sta.as_mut(), cur_stream.take()) {
                            sta.streams.push(s);
                        }
                    }
                    "sensorLocation" => cur_loc = None,
                    "station" => {
                        if let (Some(net), Some(sta)) = (cur_net.as_mut(), cur_sta.take()) {
                            net.stations.push(sta);
                        }
                    }
                    "network" => {
                        if let Some(net) = cur_net.take() {
                            networks.push(net);
                        }
                    }
                    _ => {}
                }
                text_buf.clear();
            }
            Ok(Event::Eof) => break,
            Err(err) => {
                return Err(StationError::Parse {
                    format: FORMAT_SC3ML,
                    path: path.to_path_buf(),
                    reason: format!("XML parse error: {err}"),
                });
            }
            _ => {}
        }
    }

    if !stack.is_empty() {
        return Err(StationError::Parse {
            format: FORMAT_SC3ML,
            path: path.to_path_buf(),
            reason: format!("unclosed XML element(s): {}", stack.join(", ")),
        });
    }
    if !saw_root {
        return Err(StationError::Parse {
            format: FORMAT_SC3ML,
            path: path.to_path_buf(),
            reason: "missing <seiscomp> or <Inventory> root element".to_string(),
        });
    }

    let mut pool = ResponsePoolBuilder::new();
    let mut data = StationCacheData::empty();

    for net in networks {
        let mut stations = Vec::with_capacity(net.stations.len());
        for sta in net.stations {
            let mut channels = Vec::with_capacity(sta.streams.len());
            for stream in sta.streams {
                let sensor = stream.sensor_ref.as_deref().and_then(|id| sensors.get(id));
                let dl = stream
                    .datalogger_ref
                    .as_deref()
                    .and_then(|id| dataloggers.get(id));

                let sample_rate = match stream.sample_rate {
                    Some(r) => r,
                    None => match (stream.sample_rate_num, stream.sample_rate_den) {
                        (Some(n), Some(d)) if d > 0 => f64::from(n) / f64::from(d),
                        _ => 0.0,
                    },
                };

                let sensor_eq = sensor.map(Sc3Sensor::to_equipment);
                let dl_eq = dl.map(Sc3Datalogger::to_equipment);
                let sensor_description = sensor_eq
                    .as_ref()
                    .map(EquipmentEntry::summary_description)
                    .unwrap_or_default();

                let input_unit = if !stream.gain_unit.is_empty() {
                    stream.gain_unit.clone()
                } else {
                    sensor
                        .map(|s| s.unit.clone())
                        .filter(|u| !u.is_empty())
                        .unwrap_or_else(|| "M/S".to_string())
                };

                let compiled = compile_sc3ml_response(
                    &stream,
                    sample_rate,
                    &input_unit,
                    sensor,
                    dl,
                    &responses,
                );
                let (scale, scale_freq, scale_units, response_blob_id) = match compiled {
                    Some(cr) => (
                        cr.scale,
                        cr.scale_freq,
                        cr.scale_units,
                        Some(pool.intern(cr.xml)),
                    ),
                    None => (
                        stream.gain.or_else(|| dl.and_then(|d| d.gain)),
                        stream.gain_freq,
                        (!input_unit.is_empty()).then_some(input_unit),
                        None,
                    ),
                };

                let source_id = derive_channel_source_id(
                    &sta.network,
                    &sta.code,
                    &stream.location,
                    &stream.code,
                );

                channels.push(ChannelEntry {
                    network: sta.network.clone(),
                    station: sta.code.clone(),
                    location: stream.location,
                    code: stream.code,
                    latitude: stream.latitude,
                    longitude: stream.longitude,
                    elevation: stream.elevation,
                    depth: stream.depth,
                    azimuth: stream.azimuth,
                    dip: stream.dip,
                    water_level: None,
                    sample_rate,
                    sample_rate_num: stream.sample_rate_num,
                    sample_rate_den: stream.sample_rate_den,
                    clock_drift: dl.and_then(|d| d.max_clock_drift),
                    calibration_units: None,
                    scale,
                    scale_freq,
                    scale_units,
                    sensor_description,
                    sensor: sensor_eq,
                    pre_amplifier: None,
                    data_logger: dl_eq,
                    equipment: Vec::new(),
                    types: Vec::new(),
                    start_ns: stream.start_ns,
                    end_ns: stream.end_ns,
                    updated_ns: file_mtime_ns,
                    restricted_status: if stream.restricted {
                        RestrictedStatus::Closed
                    } else {
                        RestrictedStatus::Open
                    },
                    source_id,
                    alternate_code: None,
                    historical_code: None,
                    identifiers: Vec::new(),
                    comments: Vec::new(),
                    response_blob_id,
                });
            }

            stations.push(StationEntry {
                network: sta.network,
                code: sta.code,
                latitude: sta.latitude,
                longitude: sta.longitude,
                elevation: sta.elevation,
                site_name: sta.site_name,
                site_country: sta.country,
                updated_ns: file_mtime_ns,
                start_ns: sta.start_ns,
                end_ns: sta.end_ns,
                restricted_status: if sta.restricted {
                    RestrictedStatus::Closed
                } else {
                    RestrictedStatus::Open
                },
                channels,
                ..StationEntry::default()
            });
        }

        data.networks.push(NetworkEntry {
            code: net.code,
            description: net.description,
            start_ns: net.start_ns,
            end_ns: net.end_ns,
            updated_ns: file_mtime_ns,
            restricted_status: if net.restricted {
                RestrictedStatus::Closed
            } else {
                RestrictedStatus::Open
            },
            stations,
            ..NetworkEntry::default()
        });
    }

    data.response_blobs = pool.into_blobs();
    data.normalize();
    Ok(data)
}

fn parse_float_list(raw: &str) -> Vec<f64> {
    raw.split_whitespace()
        .filter_map(|t| t.parse::<f64>().ok())
        .collect()
}

fn parse_sc3ml_complex_list(raw: &str) -> Vec<(f64, f64)> {
    let mut out = Vec::new();
    let mut rest = raw.trim();
    while let Some(open) = rest.find('(') {
        let after_open = &rest[open + 1..];
        let Some(close) = after_open.find(')') else {
            break;
        };
        let inner = &after_open[..close];
        if let Some((re_s, im_s)) = inner.split_once(',')
            && let (Ok(re), Ok(im)) = (re_s.trim().parse::<f64>(), im_s.trim().parse::<f64>())
        {
            out.push((re, im));
        }
        rest = &after_open[close + 1..];
    }
    out
}

fn parse_sc3ml_fap_tuples(raw: &str) -> Vec<(f64, f64, f64)> {
    if raw.contains('(') {
        let mut out = Vec::new();
        let mut rest = raw;
        while let Some(open) = rest.find('(') {
            let after_open = &rest[open + 1..];
            let Some(close) = after_open.find(')') else {
                break;
            };
            let parts: Vec<f64> = after_open[..close]
                .split(',')
                .filter_map(|s| s.trim().parse::<f64>().ok())
                .collect();
            if parts.len() >= 3 {
                out.push((parts[0], parts[1], parts[2]));
            }
            rest = &after_open[close + 1..];
        }
        return out;
    }
    let floats = parse_float_list(raw);
    floats
        .as_chunks::<3>()
        .0
        .iter()
        .map(|c| (c[0], c[1], c[2]))
        .collect()
}

fn sc3ml_pz_type(code: &str) -> &'static str {
    match code.trim() {
        "B" => "LAPLACE (HERTZ)",
        "D" => "DIGITAL (Z-TRANSFORM)",
        _ => "LAPLACE (RADIANS/SECOND)",
    }
}

fn sc3ml_cf_type(code: &str) -> &'static str {
    match code.trim() {
        "A" => "ANALOG (RADIANS/SECOND)",
        "B" => "ANALOG (HERTZ)",
        _ => "DIGITAL",
    }
}

fn sc3ml_symmetry(code: &str) -> &'static str {
    match code.trim() {
        "B" => "ODD",
        "C" => "EVEN",
        _ => "NONE",
    }
}

struct CompiledResponse {
    xml: String,
    scale: Option<f64>,
    scale_freq: Option<f64>,
    scale_units: Option<String>,
}

fn compile_sc3ml_response(
    stream: &Sc3Stream,
    sample_rate: f64,
    input_unit: &str,
    sensor: Option<&Sc3Sensor>,
    dl: Option<&Sc3Datalogger>,
    responses: &HashMap<String, Sc3Response>,
) -> Option<CompiledResponse> {
    let sensor_resp = sensor
        .and_then(|s| s.response_ref.as_deref())
        .and_then(|id| responses.get(id));

    let matched_decim = dl.and_then(|d| {
        d.decimations.iter().find(|dec| {
            let num_ok = stream.sample_rate_num.is_some_and(|n| n == dec.num);
            let den_ok = stream.sample_rate_den.is_some_and(|dn| dn == dec.den);
            num_ok && den_ok
        })
    });

    let has_any_response = sensor_resp.is_some()
        || matched_decim.is_some()
        || stream.gain.is_some()
        || dl.and_then(|d| d.gain).is_some();
    if !has_any_response {
        return None;
    }

    let mut stages: Vec<CompiledStage> = Vec::new();
    let mut is_polynomial = false;
    let mut poly_info: Option<Sc3Poly> = None;

    if let Some(resp) = sensor_resp {
        match resp {
            Sc3Response::Paz(paz) => {
                stages.push(CompiledStage {
                    number: 1,
                    filter: Some(CompiledFilter::PolesZeros {
                        input_units: input_unit.to_string(),
                        output_units: "V".to_string(),
                        pz_type: sc3ml_pz_type(&paz.pz_type).to_string(),
                        norm_factor: paz.norm_factor.unwrap_or(1.0),
                        norm_freq: paz.norm_freq.unwrap_or(1.0),
                        zeros: paz.zeros.clone(),
                        poles: paz.poles.clone(),
                    }),
                    decimation: None,
                    gain: paz.gain.unwrap_or(1.0),
                    gain_freq: paz.gain_freq.unwrap_or(1.0),
                });
            }
            Sc3Response::Fap(fap) => {
                stages.push(CompiledStage {
                    number: 1,
                    filter: Some(CompiledFilter::ResponseList {
                        input_units: input_unit.to_string(),
                        output_units: "V".to_string(),
                        elements: fap.tuples.clone(),
                    }),
                    decimation: None,
                    gain: fap.gain.unwrap_or(1.0),
                    gain_freq: fap.gain_freq.unwrap_or(1.0),
                });
            }
            Sc3Response::Polynomial(poly) => {
                is_polynomial = true;
                poly_info = Some(poly.clone());
                stages.push(CompiledStage {
                    number: 1,
                    filter: Some(CompiledFilter::Polynomial {
                        input_units: input_unit.to_string(),
                        output_units: "COUNTS".to_string(),
                        approx_type: "MACLAURIN".to_string(),
                        freq_low: poly.freq_low.unwrap_or(0.0),
                        freq_high: poly.freq_high.unwrap_or(1.0),
                        approx_low: poly.approx_low.unwrap_or(0.0),
                        approx_high: poly.approx_high.unwrap_or(1.0),
                        max_error: poly.max_error.unwrap_or(0.0),
                        coeffs: poly.coeffs.clone(),
                    }),
                    decimation: None,
                    gain: poly.gain.unwrap_or(1.0),
                    gain_freq: poly.gain_freq.unwrap_or(0.0),
                });
            }
            Sc3Response::Fir(_) | Sc3Response::Iir(_) => {}
        }
    }

    if let Some(d) = dl
        && let Some(dl_gain) = d.gain
        && !is_polynomial
    {
        let stage_no = u32::try_from(stages.len() + 1).unwrap_or(2);
        stages.push(CompiledStage {
            number: stage_no,
            filter: None,
            decimation: None,
            gain: dl_gain,
            gain_freq: 0.0,
        });
    }

    if let Some(decim) = matched_decim {
        let mut chain_ids = decim.analogue_chain.clone();
        chain_ids.extend(decim.digital_chain.iter().cloned());
        let mut current_sr = sample_rate;
        for id in chain_ids {
            let Some(resp) = responses.get(&id) else {
                continue;
            };
            let stage_no = u32::try_from(stages.len() + 1).unwrap_or(u32::MAX);
            match resp {
                Sc3Response::Fir(fir) => {
                    let factor = fir.decimation_factor.unwrap_or(1).max(1);
                    let in_sr = if current_sr > 0.0 {
                        current_sr * f64::from(factor)
                    } else {
                        1.0
                    };
                    stages.push(CompiledStage {
                        number: stage_no,
                        filter: Some(CompiledFilter::Fir {
                            input_units: "COUNTS".to_string(),
                            output_units: "COUNTS".to_string(),
                            symmetry: sc3ml_symmetry(&fir.symmetry).to_string(),
                            coeffs: fir.coeffs.clone(),
                        }),
                        decimation: Some(CompiledDecimation {
                            input_sample_rate: in_sr,
                            factor,
                            offset: 0,
                            delay: fir.delay.unwrap_or(0.0),
                            correction: fir.correction.unwrap_or(0.0),
                        }),
                        gain: fir.gain.unwrap_or(1.0),
                        gain_freq: fir.gain_freq.unwrap_or(0.0),
                    });
                    if current_sr > 0.0 {
                        current_sr /= f64::from(factor);
                    }
                }
                Sc3Response::Iir(iir) => {
                    let factor = iir.decimation_factor.unwrap_or(1).max(1);
                    let in_sr = if current_sr > 0.0 {
                        current_sr * f64::from(factor)
                    } else {
                        1.0
                    };
                    stages.push(CompiledStage {
                        number: stage_no,
                        filter: Some(CompiledFilter::Coefficients {
                            input_units: "COUNTS".to_string(),
                            output_units: "COUNTS".to_string(),
                            cf_type: sc3ml_cf_type(&iir.cf_type).to_string(),
                            numerators: iir.numerators.clone(),
                            denominators: iir.denominators.clone(),
                        }),
                        decimation: iir.decimation_factor.map(|f| CompiledDecimation {
                            input_sample_rate: in_sr,
                            factor: f.max(1),
                            offset: 0,
                            delay: iir.delay.unwrap_or(0.0),
                            correction: iir.correction.unwrap_or(0.0),
                        }),
                        gain: iir.gain.unwrap_or(1.0),
                        gain_freq: iir.gain_freq.unwrap_or(0.0),
                    });
                    if iir.decimation_factor.is_some() && current_sr > 0.0 {
                        current_sr /= f64::from(factor);
                    }
                }
                Sc3Response::Paz(paz) => {
                    stages.push(CompiledStage {
                        number: stage_no,
                        filter: Some(CompiledFilter::PolesZeros {
                            input_units: "V".to_string(),
                            output_units: "V".to_string(),
                            pz_type: sc3ml_pz_type(&paz.pz_type).to_string(),
                            norm_factor: paz.norm_factor.unwrap_or(1.0),
                            norm_freq: paz.norm_freq.unwrap_or(1.0),
                            zeros: paz.zeros.clone(),
                            poles: paz.poles.clone(),
                        }),
                        decimation: None,
                        gain: paz.gain.unwrap_or(1.0),
                        gain_freq: paz.gain_freq.unwrap_or(1.0),
                    });
                }
                _ => {}
            }
        }
    }

    let computed_gain: f64 = stages.iter().map(|s| s.gain).product();
    let overall_gain = stream
        .gain
        .or_else(|| (computed_gain != 0.0 && !stages.is_empty()).then_some(computed_gain))
        .or_else(|| dl.and_then(|d| d.gain));
    let overall_freq = stream
        .gain_freq
        .or_else(|| stages.first().map(|s| s.gain_freq))
        .unwrap_or(1.0);

    let xml = if is_polynomial {
        let p = poly_info.as_ref()?;
        render_polynomial_response_xml(input_unit, "COUNTS", p, &stages)
    } else {
        render_sensitivity_response_xml(
            overall_gain.unwrap_or(1.0),
            overall_freq,
            input_unit,
            "COUNTS",
            &stages,
        )
    };

    Some(CompiledResponse {
        xml,
        scale: overall_gain,
        scale_freq: Some(overall_freq),
        scale_units: Some(input_unit.to_string()),
    })
}

// ============================================================================
// Dataless SEED Parser + StationXML 1.2 <Response> Compiler
// ============================================================================

/// Quickly sniff whether a buffer begins with a SEED Volume Index Control Record (`000001V ` + `010`).
fn looks_like_seed_volume(bytes: &[u8]) -> bool {
    if bytes.len() < 15 {
        return false;
    }
    let header = &bytes[..8];
    header[..6].iter().all(u8::is_ascii_digit)
        && matches!(header[6], b'V' | b'A' | b'S' | b'T')
        && matches!(header[7], b' ' | b'*')
        && &bytes[8..11] == b"010"
}

struct SeedControlRecord<'a> {
    rec_type: u8,
    cont: bool,
    payload: &'a [u8],
}

#[derive(Clone)]
enum SeedDictEntry {
    Fir(SeedFir),
    Paz(SeedPaz),
    Coeff(SeedCoeff),
    List(SeedRespList),
    Decim(SeedDecim),
    Gain(SeedGain),
}

#[derive(Clone, Default)]
struct SeedPaz {
    stage: u32,
    tf_type: u8,
    in_unit: u32,
    out_unit: u32,
    a0: f64,
    norm_freq: f64,
    zeros: Vec<(f64, f64)>,
    poles: Vec<(f64, f64)>,
}

#[derive(Clone, Default)]
struct SeedCoeff {
    stage: u32,
    resp_type: u8,
    in_unit: u32,
    out_unit: u32,
    numerators: Vec<f64>,
    denominators: Vec<f64>,
}

#[derive(Clone, Default)]
struct SeedRespList {
    stage: u32,
    in_unit: u32,
    out_unit: u32,
    elements: Vec<(f64, f64, f64)>,
}

#[derive(Clone, Default)]
struct SeedDecim {
    stage: u32,
    input_sample_rate: f64,
    factor: u32,
    offset: i32,
    delay: f64,
    correction: f64,
}

#[derive(Clone, Default)]
struct SeedGain {
    stage: u32,
    gain: f64,
    freq: f64,
}

#[derive(Clone, Default)]
struct SeedFir {
    stage: u32,
    symmetry: u8,
    in_unit: u32,
    out_unit: u32,
    coeffs: Vec<f64>,
}

#[derive(Clone, Default)]
struct SeedPoly {
    stage: u32,
    in_unit: u32,
    out_unit: u32,
    freq_low: f64,
    freq_high: f64,
    approx_low: f64,
    approx_high: f64,
    max_error: f64,
    coeffs: Vec<f64>,
}

#[derive(Default)]
struct SeedStageData {
    paz: Option<SeedPaz>,
    coeff: Option<SeedCoeff>,
    list: Option<SeedRespList>,
    fir: Option<SeedFir>,
    poly: Option<SeedPoly>,
    decim: Option<SeedDecim>,
    gain: Option<SeedGain>,
}

#[derive(Default)]
struct SeedChannelAccum {
    entry: ChannelEntry,
    signal_unit_code: u32,
    stage0: Option<SeedGain>,
    stages: BTreeMap<u32, SeedStageData>,
}

fn parse_dataless_seed(
    bytes: &[u8],
    path: &Path,
    file_mtime_ns: i64,
) -> Result<StationCacheData, StationError> {
    if bytes.len() < 20 || !looks_like_seed_volume(bytes) {
        return Err(StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: "missing SEED Volume Identifier record (000001V / Blockette 010)".to_string(),
        });
    }

    let record_len = parse_seed_record_len(bytes, path)?;
    let records = split_seed_records(bytes, record_len, path)?;
    let blockettes = extract_seed_blockettes(&records, path)?;

    let mut abbrs: HashMap<u32, String> = HashMap::new();
    let mut units: HashMap<u32, String> = HashMap::new();
    let mut dict: HashMap<u32, SeedDictEntry> = HashMap::new();

    struct SeedStaAccum {
        station: StationEntry,
        channels: Vec<SeedChannelAccum>,
    }

    let mut stations: Vec<SeedStaAccum> = Vec::new();
    let mut cur_sta: Option<SeedStaAccum> = None;

    for (kind, payload) in blockettes {
        match kind.as_str() {
            "033" => {
                if let Some((code, desc)) = parse_b033_b034(&payload) {
                    abbrs.insert(code, desc);
                }
            }
            "034" => {
                if let Some((code, unit_name)) = parse_b033_b034(&payload) {
                    units.insert(code, unit_name);
                }
            }
            "041" => {
                if let Some((key, entry)) = parse_b041(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Fir(entry));
                }
            }
            "043" => {
                if let Some((key, entry)) = parse_b043(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Paz(entry));
                }
            }
            "044" => {
                if let Some((key, entry)) = parse_b044(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Coeff(entry));
                }
            }
            "045" => {
                if let Some((key, entry)) = parse_b045(&payload, path)? {
                    dict.insert(key, SeedDictEntry::List(entry));
                }
            }
            "047" => {
                if let Some((key, entry)) = parse_b047(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Decim(entry));
                }
            }
            "048" => {
                if let Some((key, entry)) = parse_b048(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Gain(entry));
                }
            }
            "050" => {
                if let Some(sta) = cur_sta.take() {
                    stations.push(sta);
                }
                let sta = parse_b050(&payload, path, file_mtime_ns)?;
                cur_sta = Some(SeedStaAccum {
                    station: sta,
                    channels: Vec::new(),
                });
            }
            "051" => {
                if let Some(sta) = cur_sta.as_mut()
                    && let Some(comment) = parse_b051_b059(&payload, &abbrs, path)
                {
                    sta.station.comments.push(comment);
                }
            }
            "052" => {
                let sta = cur_sta.as_mut().ok_or_else(|| StationError::Parse {
                    format: FORMAT_SEED,
                    path: path.to_path_buf(),
                    reason: "Blockette 052 (Channel) encountered before Blockette 050 (Station)"
                        .to_string(),
                })?;
                let ch = parse_b052(
                    &payload,
                    &sta.station.network,
                    &sta.station.code,
                    &abbrs,
                    path,
                    file_mtime_ns,
                )?;
                sta.channels.push(ch);
            }
            "059" => {
                if let Some(sta) = cur_sta.as_mut()
                    && let Some(ch) = sta.channels.last_mut()
                    && let Some(comment) = parse_b051_b059(&payload, &abbrs, path)
                {
                    ch.entry.comments.push(comment);
                }
            }
            "053" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let paz = parse_b053(&payload, path)?;
                    let stage = paz.stage;
                    ch.stages.entry(stage).or_default().paz = Some(paz);
                }
            }
            "054" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let coeff = parse_b054(&payload, path)?;
                    let stage = coeff.stage;
                    ch.stages.entry(stage).or_default().coeff = Some(coeff);
                }
            }
            "055" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let list = parse_b055(&payload, path)?;
                    let stage = list.stage;
                    ch.stages.entry(stage).or_default().list = Some(list);
                }
            }
            "057" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let decim = parse_b057(&payload, path)?;
                    let stage = decim.stage;
                    ch.stages.entry(stage).or_default().decim = Some(decim);
                }
            }
            "058" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let g = parse_b058(&payload, path)?;
                    if g.stage == 0 {
                        ch.stage0 = Some(g);
                    } else {
                        let stage = g.stage;
                        ch.stages.entry(stage).or_default().gain = Some(g);
                    }
                }
            }
            "060" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    apply_b060(&payload, &dict, ch, path)?;
                }
            }
            "061" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let fir = parse_b061(&payload, path)?;
                    let stage = fir.stage;
                    ch.stages.entry(stage).or_default().fir = Some(fir);
                }
            }
            "062" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let poly = parse_b062(&payload, path)?;
                    let stage = poly.stage;
                    ch.stages.entry(stage).or_default().poly = Some(poly);
                }
            }
            _ => {}
        }
    }

    if let Some(sta) = cur_sta.take() {
        stations.push(sta);
    }

    let mut pool = ResponsePoolBuilder::new();
    let mut data = StationCacheData::empty();

    for mut sta_acc in stations {
        let mut built_channels = Vec::with_capacity(sta_acc.channels.len());
        for mut ch_acc in sta_acc.channels {
            if let Some(cr) = compile_seed_response(&ch_acc, &units) {
                ch_acc.entry.scale = cr.scale;
                ch_acc.entry.scale_freq = cr.scale_freq;
                ch_acc.entry.scale_units = cr.scale_units;
                ch_acc.entry.response_blob_id = Some(pool.intern(cr.xml));
            } else if let Some(s0) = ch_acc.stage0 {
                ch_acc.entry.scale = Some(s0.gain);
                ch_acc.entry.scale_freq = Some(s0.freq);
                ch_acc.entry.scale_units = units.get(&ch_acc.signal_unit_code).cloned();
            }
            built_channels.push(ch_acc.entry);
        }
        sta_acc.station.channels = built_channels;

        if let Some(net) = data
            .networks
            .iter_mut()
            .find(|n| n.code == sta_acc.station.network)
        {
            net.stations.push(sta_acc.station);
        } else {
            data.networks.push(NetworkEntry {
                code: sta_acc.station.network.clone(),
                updated_ns: file_mtime_ns,
                stations: vec![sta_acc.station],
                ..NetworkEntry::default()
            });
        }
    }

    data.response_blobs = pool.into_blobs();
    data.normalize();
    Ok(data)
}

fn compile_seed_response(
    ch: &SeedChannelAccum,
    units: &HashMap<u32, String>,
) -> Option<CompiledResponse> {
    if ch.stage0.is_none() && ch.stages.is_empty() {
        return None;
    }

    let unit_name = |code: u32, fallback: &str| -> String {
        units
            .get(&code)
            .filter(|u| !u.is_empty())
            .cloned()
            .unwrap_or_else(|| fallback.to_string())
    };

    let ch_input_unit = unit_name(ch.signal_unit_code, "M/S");
    let mut compiled_stages: Vec<CompiledStage> = Vec::new();
    let mut poly_stage: Option<(SeedPoly, String, String)> = None;

    for (&stage_no, st) in &ch.stages {
        let filter = if let Some(paz) = &st.paz {
            Some(CompiledFilter::PolesZeros {
                input_units: unit_name(paz.in_unit, &ch_input_unit),
                output_units: unit_name(paz.out_unit, "V"),
                pz_type: seed_pz_type(paz.tf_type).to_string(),
                norm_factor: paz.a0,
                norm_freq: paz.norm_freq,
                zeros: paz.zeros.clone(),
                poles: paz.poles.clone(),
            })
        } else if let Some(coeff) = &st.coeff {
            Some(CompiledFilter::Coefficients {
                input_units: unit_name(coeff.in_unit, "V"),
                output_units: unit_name(coeff.out_unit, "COUNTS"),
                cf_type: seed_cf_type(coeff.resp_type).to_string(),
                numerators: coeff.numerators.clone(),
                denominators: coeff.denominators.clone(),
            })
        } else if let Some(fir) = &st.fir {
            Some(CompiledFilter::Fir {
                input_units: unit_name(fir.in_unit, "COUNTS"),
                output_units: unit_name(fir.out_unit, "COUNTS"),
                symmetry: seed_symmetry(fir.symmetry).to_string(),
                coeffs: fir.coeffs.clone(),
            })
        } else if let Some(list) = &st.list {
            Some(CompiledFilter::ResponseList {
                input_units: unit_name(list.in_unit, &ch_input_unit),
                output_units: unit_name(list.out_unit, "V"),
                elements: list.elements.clone(),
            })
        } else if let Some(poly) = &st.poly {
            let in_u = unit_name(poly.in_unit, &ch_input_unit);
            let out_u = unit_name(poly.out_unit, "COUNTS");
            poly_stage = Some((poly.clone(), in_u.clone(), out_u.clone()));
            Some(CompiledFilter::Polynomial {
                input_units: in_u,
                output_units: out_u,
                approx_type: "MACLAURIN".to_string(),
                freq_low: poly.freq_low,
                freq_high: poly.freq_high,
                approx_low: poly.approx_low,
                approx_high: poly.approx_high,
                max_error: poly.max_error,
                coeffs: poly.coeffs.clone(),
            })
        } else {
            None
        };

        let decimation = st.decim.as_ref().map(|d| CompiledDecimation {
            input_sample_rate: d.input_sample_rate,
            factor: d.factor.max(1),
            offset: d.offset,
            delay: d.delay,
            correction: d.correction,
        });

        let (gain, gain_freq) = st.gain.as_ref().map_or((1.0, 0.0), |g| (g.gain, g.freq));
        compiled_stages.push(CompiledStage {
            number: stage_no,
            filter,
            decimation,
            gain,
            gain_freq,
        });
    }

    if let Some((poly, in_u, out_u)) = poly_stage {
        let sc3_poly = Sc3Poly {
            gain: Some(1.0),
            gain_freq: Some(0.0),
            approx_type: "M".to_string(),
            freq_low: Some(poly.freq_low),
            freq_high: Some(poly.freq_high),
            approx_low: Some(poly.approx_low),
            approx_high: Some(poly.approx_high),
            max_error: Some(poly.max_error),
            coeffs: poly.coeffs,
        };
        let xml = render_polynomial_response_xml(&in_u, &out_u, &sc3_poly, &compiled_stages);
        return Some(CompiledResponse {
            xml,
            scale: None,
            scale_freq: None,
            scale_units: Some(in_u),
        });
    }

    let (overall_gain, overall_freq) = if let Some(s0) = &ch.stage0 {
        (s0.gain, s0.freq)
    } else {
        let prod: f64 = compiled_stages.iter().map(|s| s.gain).product();
        let f = compiled_stages.first().map_or(1.0, |s| s.gain_freq);
        (prod, f)
    };

    let first_in = compiled_stages
        .first()
        .and_then(|s| s.filter.as_ref().map(|f| f.input_units().to_string()))
        .unwrap_or_else(|| ch_input_unit.clone());
    let last_out = compiled_stages
        .last()
        .and_then(|s| s.filter.as_ref().map(|f| f.output_units().to_string()))
        .unwrap_or_else(|| "COUNTS".to_string());

    let xml = render_sensitivity_response_xml(
        overall_gain,
        overall_freq,
        &first_in,
        &last_out,
        &compiled_stages,
    );
    Some(CompiledResponse {
        xml,
        scale: Some(overall_gain),
        scale_freq: Some(overall_freq),
        scale_units: Some(first_in),
    })
}

fn seed_pz_type(code: u8) -> &'static str {
    match code {
        b'B' => "LAPLACE (HERTZ)",
        b'D' => "DIGITAL (Z-TRANSFORM)",
        _ => "LAPLACE (RADIANS/SECOND)",
    }
}

fn seed_cf_type(code: u8) -> &'static str {
    match code {
        b'A' => "ANALOG (RADIANS/SECOND)",
        b'B' => "ANALOG (HERTZ)",
        _ => "DIGITAL",
    }
}

fn seed_symmetry(code: u8) -> &'static str {
    match code {
        b'B' => "ODD",
        b'C' => "EVEN",
        _ => "NONE",
    }
}

fn parse_seed_record_len(bytes: &[u8], path: &Path) -> Result<usize, StationError> {
    let exp_str = std::str::from_utf8(bytes.get(19..21).unwrap_or(b"")).map_err(|err| {
        StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("invalid Blockette 010 record length exponent: {err}"),
        }
    })?;
    let exp: u32 = exp_str.trim().parse().map_err(|err| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: format!("invalid Blockette 010 record length exponent '{exp_str}': {err}"),
    })?;
    if !(8..=16).contains(&exp) {
        return Err(StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("unsupported SEED logical record length exponent {exp}"),
        });
    }
    Ok(1usize << exp)
}

fn split_seed_records<'a>(
    bytes: &'a [u8],
    record_len: usize,
    path: &Path,
) -> Result<Vec<SeedControlRecord<'a>>, StationError> {
    if !bytes.len().is_multiple_of(record_len) {
        return Err(StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!(
                "SEED volume length {} is not a multiple of logical record size {record_len}",
                bytes.len()
            ),
        });
    }
    let mut records = Vec::with_capacity(bytes.len() / record_len);
    for (idx, chunk) in bytes.chunks_exact(record_len).enumerate() {
        let seq_ok = chunk[..6].iter().all(u8::is_ascii_digit);
        let rec_type = chunk[6];
        let cont_byte = chunk[7];
        if !seq_ok
            || !matches!(rec_type, b'V' | b'A' | b'S' | b'T')
            || !matches!(cont_byte, b' ' | b'*')
        {
            return Err(StationError::Parse {
                format: FORMAT_SEED,
                path: path.to_path_buf(),
                reason: format!("invalid SEED control record header at record {}", idx + 1),
            });
        }
        records.push(SeedControlRecord {
            rec_type,
            cont: cont_byte == b'*',
            payload: &chunk[8..],
        });
    }
    Ok(records)
}

fn extract_seed_blockettes(
    records: &[SeedControlRecord<'_>],
    path: &Path,
) -> Result<Vec<(String, Vec<u8>)>, StationError> {
    let mut streams: Vec<Vec<u8>> = Vec::new();
    let mut prev_type: Option<u8> = None;

    for rec in records {
        if rec.cont {
            match streams.last_mut() {
                Some(last) if prev_type == Some(rec.rec_type) => {
                    last.extend_from_slice(rec.payload);
                    continue;
                }
                _ => {
                    return Err(StationError::Parse {
                        format: FORMAT_SEED,
                        path: path.to_path_buf(),
                        reason: "orphaned SEED continuation record ('*')".to_string(),
                    });
                }
            }
        }
        streams.push(rec.payload.to_vec());
        prev_type = Some(rec.rec_type);
    }

    let mut blockettes = Vec::new();
    for stream in streams {
        let mut cursor = 0usize;
        while cursor < stream.len() {
            if stream[cursor..].iter().all(|b| *b == b' ' || *b == b'\0') {
                break;
            }
            if stream[cursor] == b' ' {
                cursor += 1;
                continue;
            }
            if cursor + 7 > stream.len() {
                return Err(StationError::Parse {
                    format: FORMAT_SEED,
                    path: path.to_path_buf(),
                    reason: "truncated SEED blockette header".to_string(),
                });
            }
            let kind = std::str::from_utf8(&stream[cursor..cursor + 3])
                .map_err(|err| StationError::Parse {
                    format: FORMAT_SEED,
                    path: path.to_path_buf(),
                    reason: format!("non-ASCII blockette type: {err}"),
                })?
                .to_string();
            let len_str = std::str::from_utf8(&stream[cursor + 3..cursor + 7]).map_err(|err| {
                StationError::Parse {
                    format: FORMAT_SEED,
                    path: path.to_path_buf(),
                    reason: format!("non-ASCII blockette length: {err}"),
                }
            })?;
            let total_len: usize = len_str.trim().parse().map_err(|err| StationError::Parse {
                format: FORMAT_SEED,
                path: path.to_path_buf(),
                reason: format!("invalid blockette {kind} length '{len_str}': {err}"),
            })?;
            if total_len < 7 || cursor + total_len > stream.len() {
                return Err(StationError::Parse {
                    format: FORMAT_SEED,
                    path: path.to_path_buf(),
                    reason: format!("blockette {kind} length {total_len} out of bounds"),
                });
            }
            blockettes.push((kind, stream[cursor..cursor + total_len].to_vec()));
            cursor += total_len;
        }
    }
    Ok(blockettes)
}

fn slice_str<'a>(
    buf: &'a [u8],
    range: std::ops::Range<usize>,
    label: &str,
    path: &Path,
) -> Result<&'a str, StationError> {
    let bytes = buf.get(range).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: format!("truncated field '{label}' in SEED blockette"),
    })?;
    std::str::from_utf8(bytes).map_err(|err| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: format!("invalid UTF-8/ASCII in SEED field '{label}': {err}"),
    })
}

fn parse_seed_f64(
    buf: &[u8],
    range: std::ops::Range<usize>,
    label: &str,
    path: &Path,
) -> Result<f64, StationError> {
    let raw = slice_str(buf, range, label, path)?;
    raw.trim()
        .parse::<f64>()
        .map_err(|err| StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("invalid float in SEED field '{label}' ('{raw}'): {err}"),
        })
}

fn parse_seed_u32(
    buf: &[u8],
    range: std::ops::Range<usize>,
    label: &str,
    path: &Path,
) -> Result<u32, StationError> {
    let raw = slice_str(buf, range, label, path)?;
    raw.trim()
        .parse::<u32>()
        .map_err(|err| StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("invalid integer in SEED field '{label}' ('{raw}'): {err}"),
        })
}

fn parse_seed_i32(
    buf: &[u8],
    range: std::ops::Range<usize>,
    label: &str,
    path: &Path,
) -> Result<i32, StationError> {
    let raw = slice_str(buf, range, label, path)?;
    raw.trim()
        .parse::<i32>()
        .map_err(|err| StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("invalid signed integer in SEED field '{label}' ('{raw}'): {err}"),
        })
}

fn read_tilde_field<'a>(
    buf: &'a [u8],
    cursor: &mut usize,
    label: &str,
    path: &Path,
) -> Result<&'a str, StationError> {
    let rest = buf.get(*cursor..).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: format!("unexpected end of SEED blockette reading '{label}'"),
    })?;
    let rel_end = rest
        .iter()
        .position(|b| *b == b'~')
        .ok_or_else(|| StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("missing '~' terminator for SEED field '{label}'"),
        })?;
    let field = std::str::from_utf8(&rest[..rel_end]).map_err(|err| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: format!("invalid text in SEED field '{label}': {err}"),
    })?;
    *cursor += rel_end + 1;
    Ok(field)
}

fn parse_b033_b034(payload: &[u8]) -> Option<(u32, String)> {
    let code = std::str::from_utf8(payload.get(7..10)?)
        .ok()?
        .trim()
        .parse::<u32>()
        .ok()?;
    let rest = payload.get(10..)?;
    let end = rest.iter().position(|b| *b == b'~')?;
    let val = std::str::from_utf8(&rest[..end]).ok()?.trim().to_string();
    Some((code, val))
}

fn parse_b050(
    payload: &[u8],
    path: &Path,
    file_mtime_ns: i64,
) -> Result<StationEntry, StationError> {
    let code = slice_str(payload, 7..12, "050.station", path)?
        .trim()
        .to_string();
    let latitude = parse_seed_f64(payload, 12..22, "050.latitude", path)?;
    let longitude = parse_seed_f64(payload, 22..33, "050.longitude", path)?;
    let elevation = parse_seed_f64(payload, 33..40, "050.elevation", path)?;
    let mut cursor = 47usize;
    let site_name = read_tilde_field(payload, &mut cursor, "050.site_name", path)?
        .trim()
        .to_string();
    cursor += 9;
    let start_ns = parse_optional_time_ns(Some(read_tilde_field(
        payload,
        &mut cursor,
        "050.start",
        path,
    )?));
    let end_ns = parse_seed_end_time_ns(read_tilde_field(payload, &mut cursor, "050.end", path)?);
    cursor += 1;
    let network = if payload.len() >= cursor + 2 {
        slice_str(payload, cursor..cursor + 2, "050.network", path)?
            .trim()
            .to_string()
    } else {
        "XX".to_string()
    };

    Ok(StationEntry {
        network,
        code,
        latitude,
        longitude,
        elevation,
        site_name,
        start_ns,
        end_ns,
        updated_ns: file_mtime_ns,
        ..StationEntry::default()
    })
}

fn parse_b051_b059(
    payload: &[u8],
    abbrs: &HashMap<u32, String>,
    path: &Path,
) -> Option<CommentEntry> {
    let mut cursor = 7usize;
    let begin = read_tilde_field(payload, &mut cursor, "comment.begin", path).ok()?;
    let end = read_tilde_field(payload, &mut cursor, "comment.end", path).ok()?;
    let code = parse_seed_u32(payload, cursor..cursor + 4, "comment.code", path).ok()?;
    let value = abbrs.get(&code)?.clone();
    Some(CommentEntry {
        id: Some(code),
        subject: None,
        value,
        begin_effective_ns: parse_optional_time_ns(Some(begin)),
        end_effective_ns: parse_seed_end_time_ns(end),
        authors: Vec::new(),
    })
}

fn parse_b052(
    payload: &[u8],
    network: &str,
    station: &str,
    abbrs: &HashMap<u32, String>,
    path: &Path,
    file_mtime_ns: i64,
) -> Result<SeedChannelAccum, StationError> {
    let location = slice_str(payload, 7..9, "052.location", path)?
        .trim()
        .to_string();
    let code = slice_str(payload, 9..12, "052.channel", path)?
        .trim()
        .to_string();
    let inst_code = slice_str(payload, 16..19, "052.instrument", path)?
        .trim()
        .parse::<u32>()
        .unwrap_or(0);
    let mut cursor = 19usize;
    let _comment = read_tilde_field(payload, &mut cursor, "052.comment", path)?;

    let signal_unit_code = slice_str(payload, cursor..cursor + 3, "052.signal_unit", path)?
        .trim()
        .parse::<u32>()
        .unwrap_or(0);
    cursor += 6; // signal unit (3) + calibration unit (3)

    let latitude = parse_seed_f64(payload, cursor..cursor + 10, "052.latitude", path)?;
    cursor += 10;
    let longitude = parse_seed_f64(payload, cursor..cursor + 11, "052.longitude", path)?;
    cursor += 11;
    let elevation = parse_seed_f64(payload, cursor..cursor + 7, "052.elevation", path)?;
    cursor += 7;
    let depth = parse_seed_f64(payload, cursor..cursor + 5, "052.depth", path)?;
    cursor += 5;
    let azimuth = parse_seed_f64(payload, cursor..cursor + 5, "052.azimuth", path)?;
    cursor += 5;
    let dip = parse_seed_f64(payload, cursor..cursor + 5, "052.dip", path)?;
    cursor += 5;
    cursor += 6; // data format (4) + record len (2)
    let sample_rate = parse_seed_f64(payload, cursor..cursor + 10, "052.sample_rate", path)?;
    cursor += 10;
    let clock_drift = parse_seed_f64(payload, cursor..cursor + 10, "052.clock_drift", path).ok();
    cursor += 14; // clock drift (10) + num comments (4)
    let _flags = read_tilde_field(payload, &mut cursor, "052.flags", path)?;
    let start_ns = parse_optional_time_ns(Some(read_tilde_field(
        payload,
        &mut cursor,
        "052.start",
        path,
    )?));
    let end_ns = parse_seed_end_time_ns(read_tilde_field(payload, &mut cursor, "052.end", path)?);

    let sensor_description = abbrs.get(&inst_code).cloned().unwrap_or_default();
    let source_id = derive_channel_source_id(network, station, &location, &code);

    Ok(SeedChannelAccum {
        entry: ChannelEntry {
            network: network.to_string(),
            station: station.to_string(),
            location,
            code,
            latitude,
            longitude,
            elevation,
            depth,
            azimuth,
            dip,
            sample_rate,
            clock_drift,
            sensor_description,
            start_ns,
            end_ns,
            updated_ns: file_mtime_ns,
            restricted_status: RestrictedStatus::Open,
            source_id,
            ..ChannelEntry::default()
        },
        signal_unit_code,
        stage0: None,
        stages: BTreeMap::new(),
    })
}

fn parse_b053_body(
    payload: &[u8],
    start: usize,
    stage: u32,
    path: &Path,
) -> Result<SeedPaz, StationError> {
    let tf_type = *payload.get(start).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: "truncated B053/043 transfer function".to_string(),
    })?;
    let mut c = start + 1;
    let stage = if stage == u32::MAX {
        let s = parse_seed_u32(payload, c..c + 2, "053.stage", path)?;
        c += 2;
        s
    } else {
        stage
    };
    let in_unit = parse_seed_u32(payload, c..c + 3, "053.in_unit", path)?;
    c += 3;
    let out_unit = parse_seed_u32(payload, c..c + 3, "053.out_unit", path)?;
    c += 3;
    let a0 = parse_seed_f64(payload, c..c + 12, "053.a0", path)?;
    c += 12;
    let norm_freq = parse_seed_f64(payload, c..c + 12, "053.norm_freq", path)?;
    c += 12;
    let num_zeros = parse_seed_u32(payload, c..c + 3, "053.num_zeros", path)? as usize;
    c += 3;
    let mut zeros = Vec::with_capacity(num_zeros);
    for _ in 0..num_zeros {
        let re = parse_seed_f64(payload, c..c + 12, "053.zero_re", path)?;
        let im = parse_seed_f64(payload, c + 12..c + 24, "053.zero_im", path)?;
        c += 48;
        zeros.push((re, im));
    }
    let num_poles = parse_seed_u32(payload, c..c + 3, "053.num_poles", path)? as usize;
    c += 3;
    let mut poles = Vec::with_capacity(num_poles);
    for _ in 0..num_poles {
        let re = parse_seed_f64(payload, c..c + 12, "053.pole_re", path)?;
        let im = parse_seed_f64(payload, c + 12..c + 24, "053.pole_im", path)?;
        c += 48;
        poles.push((re, im));
    }
    Ok(SeedPaz {
        stage,
        tf_type,
        in_unit,
        out_unit,
        a0,
        norm_freq,
        zeros,
        poles,
    })
}

fn parse_b053(payload: &[u8], path: &Path) -> Result<SeedPaz, StationError> {
    parse_b053_body(payload, 7, u32::MAX, path)
}

fn parse_b043(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedPaz)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "043.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "043.name", path)?;
    let paz = parse_b053_body(payload, c, 0, path)?;
    Ok(Some((key, paz)))
}

fn parse_b054_body(
    payload: &[u8],
    start: usize,
    stage: u32,
    path: &Path,
) -> Result<SeedCoeff, StationError> {
    let resp_type = *payload.get(start).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: "truncated B054/044 response type".to_string(),
    })?;
    let mut c = start + 1;
    let stage = if stage == u32::MAX {
        let s = parse_seed_u32(payload, c..c + 2, "054.stage", path)?;
        c += 2;
        s
    } else {
        stage
    };
    let in_unit = parse_seed_u32(payload, c..c + 3, "054.in_unit", path)?;
    c += 3;
    let out_unit = parse_seed_u32(payload, c..c + 3, "054.out_unit", path)?;
    c += 3;
    let num_n = parse_seed_u32(payload, c..c + 4, "054.num_n", path)? as usize;
    c += 4;
    let mut numerators = Vec::with_capacity(num_n);
    for _ in 0..num_n {
        numerators.push(parse_seed_f64(payload, c..c + 12, "054.num", path)?);
        c += 24;
    }
    let num_d = parse_seed_u32(payload, c..c + 4, "054.num_d", path)? as usize;
    c += 4;
    let mut denominators = Vec::with_capacity(num_d);
    for _ in 0..num_d {
        denominators.push(parse_seed_f64(payload, c..c + 12, "054.den", path)?);
        c += 24;
    }
    Ok(SeedCoeff {
        stage,
        resp_type,
        in_unit,
        out_unit,
        numerators,
        denominators,
    })
}

fn parse_b054(payload: &[u8], path: &Path) -> Result<SeedCoeff, StationError> {
    parse_b054_body(payload, 7, u32::MAX, path)
}

fn parse_b044(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedCoeff)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "044.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "044.name", path)?;
    let coeff = parse_b054_body(payload, c, 0, path)?;
    Ok(Some((key, coeff)))
}

fn parse_b055_body(
    payload: &[u8],
    start: usize,
    stage: u32,
    path: &Path,
) -> Result<SeedRespList, StationError> {
    let mut c = start;
    let stage = if stage == u32::MAX {
        let s = parse_seed_u32(payload, c..c + 2, "055.stage", path)?;
        c += 2;
        s
    } else {
        stage
    };
    let in_unit = parse_seed_u32(payload, c..c + 3, "055.in_unit", path)?;
    c += 3;
    let out_unit = parse_seed_u32(payload, c..c + 3, "055.out_unit", path)?;
    c += 3;
    let count = parse_seed_u32(payload, c..c + 4, "055.count", path)? as usize;
    c += 4;
    let mut elements = Vec::with_capacity(count);
    for _ in 0..count {
        let freq = parse_seed_f64(payload, c..c + 12, "055.freq", path)?;
        let amp = parse_seed_f64(payload, c + 12..c + 24, "055.amp", path)?;
        let phase = parse_seed_f64(payload, c + 36..c + 48, "055.phase", path)?;
        c += 60;
        elements.push((freq, amp, phase));
    }
    Ok(SeedRespList {
        stage,
        in_unit,
        out_unit,
        elements,
    })
}

fn parse_b055(payload: &[u8], path: &Path) -> Result<SeedRespList, StationError> {
    parse_b055_body(payload, 7, u32::MAX, path)
}

fn parse_b045(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedRespList)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "045.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "045.name", path)?;
    let list = parse_b055_body(payload, c, 0, path)?;
    Ok(Some((key, list)))
}

fn parse_b057_body(
    payload: &[u8],
    start: usize,
    stage: u32,
    path: &Path,
) -> Result<SeedDecim, StationError> {
    let mut c = start;
    let stage = if stage == u32::MAX {
        let s = parse_seed_u32(payload, c..c + 2, "057.stage", path)?;
        c += 2;
        s
    } else {
        stage
    };
    let input_sample_rate = parse_seed_f64(payload, c..c + 10, "057.rate", path)?;
    c += 10;
    let factor = parse_seed_u32(payload, c..c + 5, "057.factor", path)?;
    c += 5;
    let offset = parse_seed_i32(payload, c..c + 5, "057.offset", path)?;
    c += 5;
    let delay = parse_seed_f64(payload, c..c + 11, "057.delay", path)?;
    c += 11;
    let correction = parse_seed_f64(payload, c..c + 11, "057.corr", path)?;
    Ok(SeedDecim {
        stage,
        input_sample_rate,
        factor,
        offset,
        delay,
        correction,
    })
}

fn parse_b057(payload: &[u8], path: &Path) -> Result<SeedDecim, StationError> {
    parse_b057_body(payload, 7, u32::MAX, path)
}

fn parse_b047(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedDecim)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "047.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "047.name", path)?;
    let d = parse_b057_body(payload, c, 0, path)?;
    Ok(Some((key, d)))
}

fn parse_b058(payload: &[u8], path: &Path) -> Result<SeedGain, StationError> {
    let stage = parse_seed_u32(payload, 7..9, "058.stage", path)?;
    let gain = parse_seed_f64(payload, 9..21, "058.gain", path)?;
    let freq = if payload.len() >= 33 {
        parse_seed_f64(payload, 21..33, "058.freq", path).unwrap_or(0.0)
    } else {
        0.0
    };
    Ok(SeedGain { stage, gain, freq })
}

fn parse_b048(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedGain)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "048.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "048.name", path)?;
    let gain = parse_seed_f64(payload, c..c + 12, "048.gain", path)?;
    let freq = parse_seed_f64(payload, c + 12..c + 24, "048.freq", path).unwrap_or(0.0);
    Ok(Some((
        key,
        SeedGain {
            stage: 0,
            gain,
            freq,
        },
    )))
}

fn parse_b061(payload: &[u8], path: &Path) -> Result<SeedFir, StationError> {
    let stage = parse_seed_u32(payload, 7..9, "061.stage", path)?;
    let mut c = 9usize;
    let _name = read_tilde_field(payload, &mut c, "061.name", path)?;
    let symmetry = *payload.get(c).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: "truncated B061 symmetry".to_string(),
    })?;
    c += 1;
    let in_unit = parse_seed_u32(payload, c..c + 3, "061.in_unit", path)?;
    c += 3;
    let out_unit = parse_seed_u32(payload, c..c + 3, "061.out_unit", path)?;
    c += 3;
    let count = parse_seed_u32(payload, c..c + 4, "061.count", path)? as usize;
    c += 4;
    let mut coeffs = Vec::with_capacity(count);
    for _ in 0..count {
        coeffs.push(parse_seed_f64(payload, c..c + 14, "061.coeff", path)?);
        c += 14;
    }
    Ok(SeedFir {
        stage,
        symmetry,
        in_unit,
        out_unit,
        coeffs,
    })
}

fn parse_b041(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedFir)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "041.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "041.name", path)?;
    let symmetry = *payload.get(c).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: "truncated B041 symmetry".to_string(),
    })?;
    c += 1;
    let in_unit = parse_seed_u32(payload, c..c + 3, "041.in_unit", path)?;
    c += 3;
    let out_unit = parse_seed_u32(payload, c..c + 3, "041.out_unit", path)?;
    c += 3;
    let count = parse_seed_u32(payload, c..c + 4, "041.count", path)? as usize;
    c += 4;
    let mut coeffs = Vec::with_capacity(count);
    for _ in 0..count {
        coeffs.push(parse_seed_f64(payload, c..c + 14, "041.coeff", path)?);
        c += 14;
    }
    Ok(Some((
        key,
        SeedFir {
            stage: 0,
            symmetry,
            in_unit,
            out_unit,
            coeffs,
        },
    )))
}

fn parse_b062(payload: &[u8], path: &Path) -> Result<SeedPoly, StationError> {
    let stage = parse_seed_u32(payload, 8..10, "062.stage", path)?;
    let in_unit = parse_seed_u32(payload, 10..13, "062.in_unit", path)?;
    let out_unit = parse_seed_u32(payload, 13..16, "062.out_unit", path)?;
    let freq_low = parse_seed_f64(payload, 18..30, "062.freq_low", path)?;
    let freq_high = parse_seed_f64(payload, 30..42, "062.freq_high", path)?;
    let approx_low = parse_seed_f64(payload, 42..54, "062.approx_low", path)?;
    let approx_high = parse_seed_f64(payload, 54..66, "062.approx_high", path)?;
    let max_error = parse_seed_f64(payload, 66..78, "062.max_error", path)?;
    let count = parse_seed_u32(payload, 78..81, "062.count", path)? as usize;
    let mut c = 81usize;
    let mut coeffs = Vec::with_capacity(count);
    for _ in 0..count {
        coeffs.push(parse_seed_f64(payload, c..c + 12, "062.coeff", path)?);
        c += 24;
    }
    Ok(SeedPoly {
        stage,
        in_unit,
        out_unit,
        freq_low,
        freq_high,
        approx_low,
        approx_high,
        max_error,
        coeffs,
    })
}

fn apply_b060(
    payload: &[u8],
    dict: &HashMap<u32, SeedDictEntry>,
    ch: &mut SeedChannelAccum,
    path: &Path,
) -> Result<(), StationError> {
    let num_stages = parse_seed_u32(payload, 7..9, "060.num_stages", path)? as usize;
    let mut c = 9usize;
    for _ in 0..num_stages {
        let stage_no = parse_seed_u32(payload, c..c + 2, "060.stage", path)?;
        c += 2;
        let num_refs = parse_seed_u32(payload, c..c + 2, "060.num_refs", path)? as usize;
        c += 2;
        for _ in 0..num_refs {
            let key = parse_seed_u32(payload, c..c + 4, "060.ref", path)?;
            c += 4;
            if let Some(entry) = dict.get(&key) {
                match entry {
                    SeedDictEntry::Fir(f) => {
                        let mut f = f.clone();
                        f.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().fir = Some(f);
                    }
                    SeedDictEntry::Paz(p) => {
                        let mut p = p.clone();
                        p.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().paz = Some(p);
                    }
                    SeedDictEntry::Coeff(cf) => {
                        let mut cf = cf.clone();
                        cf.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().coeff = Some(cf);
                    }
                    SeedDictEntry::List(l) => {
                        let mut l = l.clone();
                        l.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().list = Some(l);
                    }
                    SeedDictEntry::Decim(d) => {
                        let mut d = d.clone();
                        d.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().decim = Some(d);
                    }
                    SeedDictEntry::Gain(g) => {
                        let mut g = g.clone();
                        g.stage = stage_no;
                        if stage_no == 0 {
                            ch.stage0 = Some(g);
                        } else {
                            ch.stages.entry(stage_no).or_default().gain = Some(g);
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

// ============================================================================
// Canonical StationXML 1.2 <Response> Compiler
// ============================================================================

struct CompiledDecimation {
    input_sample_rate: f64,
    factor: u32,
    offset: i32,
    delay: f64,
    correction: f64,
}

enum CompiledFilter {
    PolesZeros {
        input_units: String,
        output_units: String,
        pz_type: String,
        norm_factor: f64,
        norm_freq: f64,
        zeros: Vec<(f64, f64)>,
        poles: Vec<(f64, f64)>,
    },
    Coefficients {
        input_units: String,
        output_units: String,
        cf_type: String,
        numerators: Vec<f64>,
        denominators: Vec<f64>,
    },
    Fir {
        input_units: String,
        output_units: String,
        symmetry: String,
        coeffs: Vec<f64>,
    },
    ResponseList {
        input_units: String,
        output_units: String,
        elements: Vec<(f64, f64, f64)>,
    },
    Polynomial {
        input_units: String,
        output_units: String,
        approx_type: String,
        freq_low: f64,
        freq_high: f64,
        approx_low: f64,
        approx_high: f64,
        max_error: f64,
        coeffs: Vec<f64>,
    },
}

impl CompiledFilter {
    fn input_units(&self) -> &str {
        match self {
            Self::PolesZeros { input_units, .. }
            | Self::Coefficients { input_units, .. }
            | Self::Fir { input_units, .. }
            | Self::ResponseList { input_units, .. }
            | Self::Polynomial { input_units, .. } => input_units,
        }
    }

    fn output_units(&self) -> &str {
        match self {
            Self::PolesZeros { output_units, .. }
            | Self::Coefficients { output_units, .. }
            | Self::Fir { output_units, .. }
            | Self::ResponseList { output_units, .. }
            | Self::Polynomial { output_units, .. } => output_units,
        }
    }
}

struct CompiledStage {
    number: u32,
    filter: Option<CompiledFilter>,
    decimation: Option<CompiledDecimation>,
    gain: f64,
    gain_freq: f64,
}

fn write_text_elem<W: std::io::Write>(w: &mut Writer<W>, name: &str, text: &str) {
    let _ = w.write_event(Event::Start(BytesStart::new(name)));
    let _ = w.write_event(Event::Text(BytesText::new(text)));
    let _ = w.write_event(Event::End(BytesEnd::new(name)));
}

fn write_units<W: std::io::Write>(w: &mut Writer<W>, tag: &str, unit_name: &str) {
    let _ = w.write_event(Event::Start(BytesStart::new(tag)));
    write_text_elem(w, "Name", unit_name);
    let _ = w.write_event(Event::End(BytesEnd::new(tag)));
}

fn render_sensitivity_response_xml(
    sensitivity: f64,
    frequency: f64,
    input_unit: &str,
    output_unit: &str,
    stages: &[CompiledStage],
) -> String {
    let mut w = Writer::new(Cursor::new(Vec::new()));
    let _ = w.write_event(Event::Start(BytesStart::new("Response")));

    let _ = w.write_event(Event::Start(BytesStart::new("InstrumentSensitivity")));
    write_text_elem(&mut w, "Value", &sensitivity.to_string());
    write_text_elem(&mut w, "Frequency", &frequency.to_string());
    write_units(&mut w, "InputUnits", input_unit);
    write_units(&mut w, "OutputUnits", output_unit);
    let _ = w.write_event(Event::End(BytesEnd::new("InstrumentSensitivity")));

    for stage in stages {
        write_compiled_stage(&mut w, stage);
    }

    let _ = w.write_event(Event::End(BytesEnd::new("Response")));
    String::from_utf8(w.into_inner().into_inner()).unwrap_or_default()
}

fn render_polynomial_response_xml(
    input_unit: &str,
    output_unit: &str,
    poly: &Sc3Poly,
    stages: &[CompiledStage],
) -> String {
    let mut w = Writer::new(Cursor::new(Vec::new()));
    let _ = w.write_event(Event::Start(BytesStart::new("Response")));

    let _ = w.write_event(Event::Start(BytesStart::new("InstrumentPolynomial")));
    write_units(&mut w, "InputUnits", input_unit);
    write_units(&mut w, "OutputUnits", output_unit);
    write_text_elem(&mut w, "ApproximationType", "MACLAURIN");
    write_text_elem(
        &mut w,
        "FrequencyLowerBound",
        &poly.freq_low.unwrap_or(0.0).to_string(),
    );
    write_text_elem(
        &mut w,
        "FrequencyUpperBound",
        &poly.freq_high.unwrap_or(1.0).to_string(),
    );
    write_text_elem(
        &mut w,
        "ApproximationLowerBound",
        &poly.approx_low.unwrap_or(0.0).to_string(),
    );
    write_text_elem(
        &mut w,
        "ApproximationUpperBound",
        &poly.approx_high.unwrap_or(1.0).to_string(),
    );
    write_text_elem(
        &mut w,
        "MaximumError",
        &poly.max_error.unwrap_or(0.0).to_string(),
    );
    for (idx, c) in poly.coeffs.iter().enumerate() {
        let mut coeff = BytesStart::new("Coefficient");
        let n_s = idx.to_string();
        coeff.push_attribute(("number", n_s.as_str()));
        let _ = w.write_event(Event::Start(coeff));
        let _ = w.write_event(Event::Text(BytesText::new(&c.to_string())));
        let _ = w.write_event(Event::End(BytesEnd::new("Coefficient")));
    }
    let _ = w.write_event(Event::End(BytesEnd::new("InstrumentPolynomial")));

    for stage in stages {
        write_compiled_stage(&mut w, stage);
    }

    let _ = w.write_event(Event::End(BytesEnd::new("Response")));
    String::from_utf8(w.into_inner().into_inner()).unwrap_or_default()
}

fn write_compiled_stage<W: std::io::Write>(w: &mut Writer<W>, stage: &CompiledStage) {
    let mut st = BytesStart::new("Stage");
    let num_s = stage.number.to_string();
    st.push_attribute(("number", num_s.as_str()));
    let _ = w.write_event(Event::Start(st));

    let mut is_poly = false;
    if let Some(filter) = &stage.filter {
        match filter {
            CompiledFilter::PolesZeros {
                input_units,
                output_units,
                pz_type,
                norm_factor,
                norm_freq,
                zeros,
                poles,
            } => {
                let _ = w.write_event(Event::Start(BytesStart::new("PolesZeros")));
                write_units(w, "InputUnits", input_units);
                write_units(w, "OutputUnits", output_units);
                write_text_elem(w, "PzTransferFunctionType", pz_type);
                write_text_elem(w, "NormalizationFactor", &norm_factor.to_string());
                write_text_elem(w, "NormalizationFrequency", &norm_freq.to_string());
                for (idx, (re, im)) in zeros.iter().enumerate() {
                    write_complex_elem(w, "Zero", idx, *re, *im);
                }
                for (idx, (re, im)) in poles.iter().enumerate() {
                    write_complex_elem(w, "Pole", idx, *re, *im);
                }
                let _ = w.write_event(Event::End(BytesEnd::new("PolesZeros")));
            }
            CompiledFilter::Coefficients {
                input_units,
                output_units,
                cf_type,
                numerators,
                denominators,
            } => {
                let _ = w.write_event(Event::Start(BytesStart::new("Coefficients")));
                write_units(w, "InputUnits", input_units);
                write_units(w, "OutputUnits", output_units);
                write_text_elem(w, "CfTransferFunctionType", cf_type);
                for num in numerators {
                    write_text_elem(w, "Numerator", &num.to_string());
                }
                for den in denominators {
                    write_text_elem(w, "Denominator", &den.to_string());
                }
                let _ = w.write_event(Event::End(BytesEnd::new("Coefficients")));
            }
            CompiledFilter::Fir {
                input_units,
                output_units,
                symmetry,
                coeffs,
            } => {
                let _ = w.write_event(Event::Start(BytesStart::new("FIR")));
                write_units(w, "InputUnits", input_units);
                write_units(w, "OutputUnits", output_units);
                write_text_elem(w, "Symmetry", symmetry);
                for (idx, c) in coeffs.iter().enumerate() {
                    let mut nc = BytesStart::new("NumeratorCoefficient");
                    let i_s = (idx + 1).to_string();
                    nc.push_attribute(("i", i_s.as_str()));
                    let _ = w.write_event(Event::Start(nc));
                    let _ = w.write_event(Event::Text(BytesText::new(&c.to_string())));
                    let _ = w.write_event(Event::End(BytesEnd::new("NumeratorCoefficient")));
                }
                let _ = w.write_event(Event::End(BytesEnd::new("FIR")));
            }
            CompiledFilter::ResponseList {
                input_units,
                output_units,
                elements,
            } => {
                let _ = w.write_event(Event::Start(BytesStart::new("ResponseList")));
                write_units(w, "InputUnits", input_units);
                write_units(w, "OutputUnits", output_units);
                for (freq, amp, phase) in elements {
                    let _ = w.write_event(Event::Start(BytesStart::new("ResponseListElement")));
                    write_text_elem(w, "Frequency", &freq.to_string());
                    write_text_elem(w, "Amplitude", &amp.to_string());
                    write_text_elem(w, "Phase", &phase.to_string());
                    let _ = w.write_event(Event::End(BytesEnd::new("ResponseListElement")));
                }
                let _ = w.write_event(Event::End(BytesEnd::new("ResponseList")));
            }
            CompiledFilter::Polynomial {
                input_units,
                output_units,
                approx_type,
                freq_low,
                freq_high,
                approx_low,
                approx_high,
                max_error,
                coeffs,
            } => {
                is_poly = true;
                let _ = w.write_event(Event::Start(BytesStart::new("Polynomial")));
                write_units(w, "InputUnits", input_units);
                write_units(w, "OutputUnits", output_units);
                write_text_elem(w, "ApproximationType", approx_type);
                write_text_elem(w, "FrequencyLowerBound", &freq_low.to_string());
                write_text_elem(w, "FrequencyUpperBound", &freq_high.to_string());
                write_text_elem(w, "ApproximationLowerBound", &approx_low.to_string());
                write_text_elem(w, "ApproximationUpperBound", &approx_high.to_string());
                write_text_elem(w, "MaximumError", &max_error.to_string());
                for (idx, c) in coeffs.iter().enumerate() {
                    let mut cf = BytesStart::new("Coefficient");
                    let n_s = idx.to_string();
                    cf.push_attribute(("number", n_s.as_str()));
                    let _ = w.write_event(Event::Start(cf));
                    let _ = w.write_event(Event::Text(BytesText::new(&c.to_string())));
                    let _ = w.write_event(Event::End(BytesEnd::new("Coefficient")));
                }
                let _ = w.write_event(Event::End(BytesEnd::new("Polynomial")));
            }
        }
    }

    if let Some(decim) = &stage.decimation {
        let _ = w.write_event(Event::Start(BytesStart::new("Decimation")));
        write_text_elem(w, "InputSampleRate", &decim.input_sample_rate.to_string());
        write_text_elem(w, "Factor", &decim.factor.to_string());
        write_text_elem(w, "Offset", &decim.offset.to_string());
        write_text_elem(w, "Delay", &decim.delay.to_string());
        write_text_elem(w, "Correction", &decim.correction.to_string());
        let _ = w.write_event(Event::End(BytesEnd::new("Decimation")));
    }

    // StationXML 1.1/1.2 prohibits <StageGain> inside a <Polynomial> stage.
    if !is_poly {
        let _ = w.write_event(Event::Start(BytesStart::new("StageGain")));
        write_text_elem(w, "Value", &stage.gain.to_string());
        write_text_elem(w, "Frequency", &stage.gain_freq.to_string());
        let _ = w.write_event(Event::End(BytesEnd::new("StageGain")));
    }

    let _ = w.write_event(Event::End(BytesEnd::new("Stage")));
}

fn write_complex_elem<W: std::io::Write>(
    w: &mut Writer<W>,
    tag: &str,
    number: usize,
    re: f64,
    im: f64,
) {
    let mut el = BytesStart::new(tag);
    let n_s = number.to_string();
    el.push_attribute(("number", n_s.as_str()));
    let _ = w.write_event(Event::Start(el));
    write_text_elem(w, "Real", &re.to_string());
    write_text_elem(w, "Imaginary", &im.to_string());
    let _ = w.write_event(Event::End(BytesEnd::new(tag)));
}

/// Format an `NsTime` nanosecond instant as StationXML `xs:dateTime` UTC with `Z`.
pub fn format_stationxml_time(ns: i64) -> String {
    let raw = NsTime(ns)
        .format(TimeFormat::IsoMonthDay, Subseconds::NanoNone)
        .unwrap_or_else(|_| "1970-01-01T00:00:00".to_string());
    if let Some((head, frac)) = raw.split_once('.') {
        let trimmed = frac.trim_end_matches('0');
        if trimmed.is_empty() {
            format!("{head}Z")
        } else {
            format!("{head}.{trimmed}Z")
        }
    } else {
        format!("{raw}Z")
    }
}
