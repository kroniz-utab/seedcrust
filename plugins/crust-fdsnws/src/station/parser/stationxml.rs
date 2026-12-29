use std::io::Cursor;
use std::path::Path;

use quick_xml::events::{BytesEnd, BytesStart, BytesText, Event};
use quick_xml::{Reader, Writer};

use crate::station::cache::{
    ChannelEntry, CommentEntry, EquipmentEntry, NetworkEntry, OperatorEntry, ResponsePoolBuilder,
    RestrictedStatus, StationCacheData, StationEntry, StationError,
};
use crate::station::parser::xml_util::{
    BaseNodeAttrs, FORMAT_STATIONXML, attr_value, copy_attributes_to_tag, decode_general_ref,
    derive_channel_source_id, parse_f64, parse_optional_time_ns,
};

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
    fn from_attrs(
        attrs: BaseNodeAttrs,
        network: String,
        station: String,
        location: String,
    ) -> Self {
        Self {
            network,
            station,
            location,
            code: attrs.code,
            start_ns: attrs.start_ns,
            end_ns: attrs.end_ns,
            restricted_status: attrs.restricted_status,
            source_id: attrs.source_id,
            alternate_code: attrs.alternate_code,
            historical_code: attrs.historical_code,
            ..Self::default()
        }
    }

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
    has_lat: bool,
    has_lon: bool,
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

impl StationXmlStationBuilder {
    fn from_attrs(attrs: BaseNodeAttrs, network: String) -> Self {
        Self {
            network,
            code: attrs.code,
            start_ns: attrs.start_ns,
            end_ns: attrs.end_ns,
            restricted_status: attrs.restricted_status,
            source_id: attrs.source_id,
            alternate_code: attrs.alternate_code,
            historical_code: attrs.historical_code,
            ..Self::default()
        }
    }

    fn into_entry(self, updated_ns: i64) -> StationEntry {
        StationEntry {
            network: self.network,
            code: self.code,
            latitude: self.latitude,
            longitude: self.longitude,
            elevation: self.elevation,
            has_coordinates: self.has_lat && self.has_lon,
            site_name: self.site_name,
            site_country: self.site_country,
            vault: self.vault,
            geology: self.geology,
            water_level: self.water_level,
            start_ns: self.start_ns,
            end_ns: self.end_ns,
            creation_ns: self.creation_ns,
            termination_ns: self.termination_ns,
            updated_ns,
            restricted_status: self.restricted_status,
            source_id: self.source_id,
            alternate_code: self.alternate_code,
            historical_code: self.historical_code,
            identifiers: self.identifiers,
            comments: self.comments,
            operators: self.operators,
            equipment: self.equipment,
            channels: self.channels,
        }
    }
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

impl StationXmlNetBuilder {
    fn from_attrs(attrs: BaseNodeAttrs) -> Self {
        Self {
            code: attrs.code,
            start_ns: attrs.start_ns,
            end_ns: attrs.end_ns,
            restricted_status: attrs.restricted_status,
            source_id: attrs.source_id,
            alternate_code: attrs.alternate_code,
            historical_code: attrs.historical_code,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EquipKind {
    Sensor,
    PreAmplifier,
    DataLogger,
    Equipment,
}

struct StationXmlParser<'a> {
    path: &'a Path,
    file_mtime_ns: i64,
    stack: Vec<String>,
    text_buf: String,
    saw_root: bool,
    doc_created_ns: Option<i64>,
    pool: ResponsePoolBuilder,
    networks: Vec<StationXmlNetBuilder>,
    cur_net: Option<StationXmlNetBuilder>,
    cur_sta: Option<StationXmlStationBuilder>,
    cur_chan: Option<StationXmlChanBuilder>,
    cur_resp: Option<ResponseCapture>,
    cur_comment: Option<CommentEntry>,
    cur_operator: Option<OperatorEntry>,
    cur_equip: Option<(EquipKind, EquipmentEntry)>,
    cur_cal_units: Option<(String, Option<String>)>,
}

impl<'a> StationXmlParser<'a> {
    fn new(path: &'a Path, file_mtime_ns: i64) -> Self {
        Self {
            path,
            file_mtime_ns,
            stack: Vec::new(),
            text_buf: String::new(),
            saw_root: false,
            doc_created_ns: None,
            pool: ResponsePoolBuilder::new(),
            networks: Vec::new(),
            cur_net: None,
            cur_sta: None,
            cur_chan: None,
            cur_resp: None,
            cur_comment: None,
            cur_operator: None,
            cur_equip: None,
            cur_cal_units: None,
        }
    }

    fn on_start(&mut self, e: &BytesStart<'_>) -> Result<(), StationError> {
        if let Some(resp) = self.cur_resp.as_mut() {
            return resp.on_start(e, self.path);
        }

        let name = e.local_name().as_ref().to_string();
        self.text_buf.clear();
        if !self.saw_root && name == "FDSNStationXML" {
            self.saw_root = true;
        }

        match name.as_str() {
            "Network" => {
                let attrs = BaseNodeAttrs::parse_xml(e, "Network", FORMAT_STATIONXML, self.path)?;
                self.cur_net = Some(StationXmlNetBuilder::from_attrs(attrs));
            }
            "Station" => {
                let net_code = self
                    .cur_net
                    .as_ref()
                    .map(|n| n.code.clone())
                    .ok_or_else(|| StationError::Parse {
                        format: FORMAT_STATIONXML,
                        path: self.path.to_path_buf(),
                        reason: "<Station> encountered outside <Network>".to_string(),
                    })?;
                let attrs = BaseNodeAttrs::parse_xml(e, "Station", FORMAT_STATIONXML, self.path)?;
                self.cur_sta = Some(StationXmlStationBuilder::from_attrs(attrs, net_code));
            }
            "Channel" => {
                let sta = self.cur_sta.as_ref().ok_or_else(|| StationError::Parse {
                    format: FORMAT_STATIONXML,
                    path: self.path.to_path_buf(),
                    reason: "<Channel> encountered outside <Station>".to_string(),
                })?;
                let attrs = BaseNodeAttrs::parse_xml(e, "Channel", FORMAT_STATIONXML, self.path)?;
                let location = attr_value(e, "locationCode", FORMAT_STATIONXML, self.path)?
                    .unwrap_or_default()
                    .trim()
                    .to_string();
                self.cur_chan = Some(StationXmlChanBuilder::from_attrs(
                    attrs,
                    sta.network.clone(),
                    sta.code.clone(),
                    location,
                ));
            }
            "Response" if self.cur_chan.is_some() => {
                self.cur_resp = Some(ResponseCapture::start(e, self.path)?);
                return Ok(());
            }
            "Comment" => {
                let id = attr_value(e, "id", FORMAT_STATIONXML, self.path)?
                    .and_then(|v| v.trim().parse::<u32>().ok());
                let subject = attr_value(e, "subject", FORMAT_STATIONXML, self.path)?;
                self.cur_comment = Some(CommentEntry {
                    id,
                    subject,
                    ..CommentEntry::default()
                });
            }
            "Operator" => {
                self.cur_operator = Some(OperatorEntry::default());
            }
            "Sensor" | "PreAmplifier" | "DataLogger" if self.cur_chan.is_some() => {
                let kind = match name.as_str() {
                    "Sensor" => EquipKind::Sensor,
                    "PreAmplifier" => EquipKind::PreAmplifier,
                    _ => EquipKind::DataLogger,
                };
                let rid = attr_value(e, "resourceId", FORMAT_STATIONXML, self.path)?;
                self.cur_equip = Some((
                    kind,
                    EquipmentEntry {
                        resource_id: rid,
                        ..EquipmentEntry::default()
                    },
                ));
            }
            "Equipment" if self.cur_chan.is_some() || self.cur_sta.is_some() => {
                let rid = attr_value(e, "resourceId", FORMAT_STATIONXML, self.path)?;
                self.cur_equip = Some((
                    EquipKind::Equipment,
                    EquipmentEntry {
                        resource_id: rid,
                        ..EquipmentEntry::default()
                    },
                ));
            }
            "CalibrationUnits" if self.cur_chan.is_some() => {
                self.cur_cal_units = Some((String::new(), None));
            }
            _ => {}
        }

        self.stack.push(name);
        Ok(())
    }

    fn on_empty(&mut self, e: &BytesStart<'_>) -> Result<(), StationError> {
        if let Some(resp) = self.cur_resp.as_mut() {
            return resp.on_empty(e, self.path);
        }
        let name = e.local_name().as_ref().to_string();
        self.on_start(e)?;
        self.on_end(&name)
    }

    fn on_end(&mut self, end_name: &str) -> Result<(), StationError> {
        if let Some(mut resp) = self.cur_resp.take() {
            let done = resp.on_end(end_name, self.path)?;
            if done {
                let fin = resp.finish(self.path)?;
                let blob_id = self.pool.intern(fin.xml);
                if let Some(chan) = self.cur_chan.as_mut() {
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
                self.cur_resp = Some(resp);
            }
            return Ok(());
        }

        let expected = self.stack.pop();
        if expected.as_deref() != Some(end_name) {
            return Err(StationError::Parse {
                format: FORMAT_STATIONXML,
                path: self.path.to_path_buf(),
                reason: format!("mismatched closing tag </{end_name}>"),
            });
        }

        let parent_owned = self.stack.last().cloned();
        let parent = parent_owned.as_deref();
        let trimmed = self.text_buf.trim().to_string();

        if parent == Some("FDSNStationXML") && end_name == "Created" && !trimmed.is_empty() {
            self.doc_created_ns = parse_optional_time_ns(Some(&trimmed));
        }

        if !trimmed.is_empty() {
            if self.cur_comment.is_some() {
                self.apply_comment_text(parent, end_name, &trimmed);
            } else if self.cur_operator.is_some() {
                self.apply_operator_text(parent, end_name, &trimmed);
            } else if self.cur_equip.is_some() {
                self.apply_equipment_text(end_name, &trimmed);
            } else if self.cur_cal_units.is_some() {
                if let Some((ref mut cu_name, ref mut cu_desc)) = self.cur_cal_units {
                    match end_name {
                        "Name" => *cu_name = trimmed,
                        "Description" => *cu_desc = Some(trimmed),
                        _ => {}
                    }
                }
            } else if self.cur_chan.is_some() {
                self.apply_channel_text(parent, end_name, &trimmed)?;
            } else if self.cur_sta.is_some() {
                self.apply_station_text(parent, end_name, &trimmed)?;
            } else if self.cur_net.is_some() {
                self.apply_network_text(parent, end_name, &trimmed);
            }
        }

        self.finish_element(end_name);
        self.text_buf.clear();
        Ok(())
    }

    fn apply_comment_text(&mut self, parent: Option<&str>, end_name: &str, trimmed: &str) {
        let Some(comment) = self.cur_comment.as_mut() else {
            return;
        };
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

    fn apply_operator_text(&mut self, parent: Option<&str>, end_name: &str, trimmed: &str) {
        let Some(op) = self.cur_operator.as_mut() else {
            return;
        };
        match (parent, end_name) {
            (Some("Operator"), "Agency") => op.agency = trimmed.to_string(),
            (Some("Operator"), "WebSite") => op.website = Some(trimmed.to_string()),
            (Some("Contact"), "Name") => op.contacts.push(trimmed.to_string()),
            _ => {}
        }
    }

    fn apply_equipment_text(&mut self, end_name: &str, trimmed: &str) {
        let Some((_, eq)) = self.cur_equip.as_mut() else {
            return;
        };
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

    fn apply_channel_text(
        &mut self,
        parent: Option<&str>,
        end_name: &str,
        trimmed: &str,
    ) -> Result<(), StationError> {
        let Some(chan) = self.cur_chan.as_mut() else {
            return Ok(());
        };
        match (parent, end_name) {
            (Some("Channel"), "Latitude") => {
                chan.latitude = Some(parse_f64(
                    trimmed,
                    "Latitude",
                    FORMAT_STATIONXML,
                    self.path,
                )?);
            }
            (Some("Channel"), "Longitude") => {
                chan.longitude = Some(parse_f64(
                    trimmed,
                    "Longitude",
                    FORMAT_STATIONXML,
                    self.path,
                )?);
            }
            (Some("Channel"), "Elevation") => {
                chan.elevation = Some(parse_f64(
                    trimmed,
                    "Elevation",
                    FORMAT_STATIONXML,
                    self.path,
                )?);
            }
            (Some("Channel"), "Depth") => {
                chan.depth = parse_f64(trimmed, "Depth", FORMAT_STATIONXML, self.path)?;
            }
            (Some("Channel"), "Azimuth") => {
                chan.azimuth = parse_f64(trimmed, "Azimuth", FORMAT_STATIONXML, self.path)?;
            }
            (Some("Channel"), "Dip") => {
                chan.dip = parse_f64(trimmed, "Dip", FORMAT_STATIONXML, self.path)?;
            }
            (Some("Channel"), "WaterLevel") => {
                chan.water_level = Some(parse_f64(
                    trimmed,
                    "WaterLevel",
                    FORMAT_STATIONXML,
                    self.path,
                )?);
            }
            (Some("Channel"), "Type") => chan.types.push(trimmed.to_string()),
            (Some("Channel"), "SampleRate") => {
                chan.sample_rate = Some(parse_f64(
                    trimmed,
                    "SampleRate",
                    FORMAT_STATIONXML,
                    self.path,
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
                    self.path,
                )?);
            }
            (Some("Channel"), "Identifier") => chan.identifiers.push(trimmed.to_string()),
            _ => {}
        }
        Ok(())
    }

    fn apply_station_text(
        &mut self,
        parent: Option<&str>,
        end_name: &str,
        trimmed: &str,
    ) -> Result<(), StationError> {
        let Some(sta) = self.cur_sta.as_mut() else {
            return Ok(());
        };
        match (parent, end_name) {
            (Some("Station"), "Latitude") => {
                sta.latitude = parse_f64(trimmed, "Latitude", FORMAT_STATIONXML, self.path)?;
                sta.has_lat = true;
            }
            (Some("Station"), "Longitude") => {
                sta.longitude = parse_f64(trimmed, "Longitude", FORMAT_STATIONXML, self.path)?;
                sta.has_lon = true;
            }
            (Some("Station"), "Elevation") => {
                sta.elevation = parse_f64(trimmed, "Elevation", FORMAT_STATIONXML, self.path)?;
            }
            (Some("Site"), "Name") => sta.site_name = trimmed.to_string(),
            (Some("Site"), "Country") => sta.site_country = Some(trimmed.to_string()),
            (Some("Station"), "WaterLevel") => {
                sta.water_level = Some(parse_f64(
                    trimmed,
                    "WaterLevel",
                    FORMAT_STATIONXML,
                    self.path,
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
            (Some("Station"), "Identifier") => sta.identifiers.push(trimmed.to_string()),
            _ => {}
        }
        Ok(())
    }

    fn apply_network_text(&mut self, parent: Option<&str>, end_name: &str, trimmed: &str) {
        let Some(net) = self.cur_net.as_mut() else {
            return;
        };
        match (parent, end_name) {
            (Some("Network"), "Description") => net.description = Some(trimmed.to_string()),
            (Some("Network"), "Identifier") => net.identifiers.push(trimmed.to_string()),
            (Some("Network"), "TotalNumberStations") => {
                net.total_number_stations = trimmed.parse::<u32>().ok();
            }
            _ => {}
        }
    }

    fn finish_element(&mut self, end_name: &str) {
        match end_name {
            "Comment" => {
                if let Some(c) = self.cur_comment.take() {
                    if let Some(chan) = self.cur_chan.as_mut() {
                        chan.comments.push(c);
                    } else if let Some(sta) = self.cur_sta.as_mut() {
                        sta.comments.push(c);
                    } else if let Some(net) = self.cur_net.as_mut() {
                        net.comments.push(c);
                    }
                }
            }
            "Operator" => {
                if let Some(op) = self.cur_operator.take() {
                    if let Some(sta) = self.cur_sta.as_mut() {
                        sta.operators.push(op);
                    } else if let Some(net) = self.cur_net.as_mut() {
                        net.operators.push(op);
                    }
                }
            }
            "Sensor" | "PreAmplifier" | "DataLogger" | "Equipment" if self.cur_equip.is_some() => {
                let matches_kind = matches!(
                    (&self.cur_equip, end_name),
                    (Some((EquipKind::Sensor, _)), "Sensor")
                        | (Some((EquipKind::PreAmplifier, _)), "PreAmplifier")
                        | (Some((EquipKind::DataLogger, _)), "DataLogger")
                        | (Some((EquipKind::Equipment, _)), "Equipment")
                );
                if matches_kind && let Some((kind, eq)) = self.cur_equip.take() {
                    if let Some(chan) = self.cur_chan.as_mut() {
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
                    } else if let Some(sta) = self.cur_sta.as_mut() {
                        sta.equipment.push(eq);
                    }
                }
            }
            "CalibrationUnits" => {
                if let (Some(chan), Some(cu)) = (self.cur_chan.as_mut(), self.cur_cal_units.take())
                    && !cu.0.is_empty()
                {
                    chan.calibration_units = Some(cu);
                }
            }
            "Channel" => {
                if let (Some(sta), Some(chan)) = (self.cur_sta.as_mut(), self.cur_chan.take()) {
                    let sta_upd = sta
                        .creation_ns
                        .or(self.doc_created_ns)
                        .unwrap_or(self.file_mtime_ns);
                    sta.channels.push(chan.build(
                        sta.latitude,
                        sta.longitude,
                        sta.elevation,
                        sta_upd,
                    ));
                }
            }
            "Station" => {
                if let (Some(net), Some(sta)) = (self.cur_net.as_mut(), self.cur_sta.take()) {
                    let updated_ns = sta
                        .creation_ns
                        .or(self.doc_created_ns)
                        .unwrap_or(self.file_mtime_ns);
                    net.stations.push(sta.into_entry(updated_ns));
                }
            }
            "Network" => {
                if let Some(net) = self.cur_net.take() {
                    self.networks.push(net);
                }
            }
            _ => {}
        }
    }

    fn finish(self) -> Result<StationCacheData, StationError> {
        if !self.stack.is_empty() || self.cur_resp.is_some() {
            return Err(StationError::Parse {
                format: FORMAT_STATIONXML,
                path: self.path.to_path_buf(),
                reason: format!("unclosed XML element(s): {}", self.stack.join(", ")),
            });
        }
        if !self.saw_root {
            return Err(StationError::Parse {
                format: FORMAT_STATIONXML,
                path: self.path.to_path_buf(),
                reason: "missing <FDSNStationXML> root element".to_string(),
            });
        }

        let mut data = StationCacheData::empty();
        let default_net_updated = self.doc_created_ns.unwrap_or(self.file_mtime_ns);
        for net in self.networks {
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
        data.response_blobs = self.pool.into_blobs();
        data.normalize();
        Ok(data)
    }
}

pub(crate) fn parse_stationxml(
    xml: &str,
    path: &Path,
    file_mtime_ns: i64,
) -> Result<StationCacheData, StationError> {
    let mut reader = Reader::from_str(xml);
    let mut parser = StationXmlParser::new(path, file_mtime_ns);

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => parser.on_start(&e)?,
            Ok(Event::Empty(e)) => parser.on_empty(&e)?,
            Ok(Event::Text(e)) => {
                if let Some(resp) = parser.cur_resp.as_mut() {
                    resp.text_buf.push_str(&e.xml10_content());
                } else {
                    parser.text_buf.push_str(&e.xml10_content());
                }
            }
            Ok(Event::CData(e)) => {
                if let Some(resp) = parser.cur_resp.as_mut() {
                    resp.text_buf.push_str(&e.xml10_content());
                } else {
                    parser.text_buf.push_str(&e.xml10_content());
                }
            }
            Ok(Event::GeneralRef(e)) => {
                if let Some(resp) = parser.cur_resp.as_mut() {
                    decode_general_ref(&e, FORMAT_STATIONXML, path, &mut resp.text_buf)?;
                } else {
                    decode_general_ref(&e, FORMAT_STATIONXML, path, &mut parser.text_buf)?;
                }
            }
            Ok(Event::End(e)) => {
                let local = e.local_name();
                parser.on_end(local.as_ref())?;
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

    parser.finish()
}
