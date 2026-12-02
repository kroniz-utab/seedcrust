use std::collections::HashMap;
use std::path::Path;

use quick_xml::Reader;
use quick_xml::events::{BytesStart, Event};

use crate::station::cache::{
    ChannelEntry, EquipmentEntry, NetworkEntry, ResponsePoolBuilder, RestrictedStatus,
    StationCacheData, StationEntry, StationError,
};
use crate::station::parser::response_xml::{
    CompiledDecimation, CompiledFilter, CompiledPolynomial, CompiledResponse, CompiledStage,
    cf_transfer_function_type, fir_symmetry_name, pz_transfer_function_type,
    render_polynomial_response_xml, render_sensitivity_response_xml,
};
use crate::station::parser::xml_util::{
    FORMAT_SC3ML, attr_value, decode_general_ref, derive_channel_source_id, parse_f64,
    parse_optional_time_ns, required_attr,
};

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
    has_lat: bool,
    has_lon: bool,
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

struct Sc3mlParser<'a> {
    path: &'a Path,
    file_mtime_ns: i64,
    stack: Vec<String>,
    text_buf: String,
    saw_root: bool,
    sensors: HashMap<String, Sc3Sensor>,
    dataloggers: HashMap<String, Sc3Datalogger>,
    responses: HashMap<String, Sc3Response>,
    networks: Vec<Sc3Network>,
    cur_sensor: Option<(String, Sc3Sensor)>,
    cur_dl: Option<(String, Sc3Datalogger)>,
    cur_decim: Option<Sc3Decimation>,
    cur_paz: Option<(String, Sc3Paz)>,
    cur_fir: Option<(String, Sc3Fir)>,
    cur_iir: Option<(String, Sc3Iir)>,
    cur_poly: Option<(String, Sc3Poly)>,
    cur_fap: Option<(String, Sc3Fap)>,
    cur_net: Option<Sc3Network>,
    cur_sta: Option<Sc3Station>,
    cur_loc: Option<Sc3Loc>,
    cur_stream: Option<Sc3Stream>,
}

impl<'a> Sc3mlParser<'a> {
    fn new(path: &'a Path, file_mtime_ns: i64) -> Self {
        Self {
            path,
            file_mtime_ns,
            stack: Vec::new(),
            text_buf: String::new(),
            saw_root: false,
            sensors: HashMap::new(),
            dataloggers: HashMap::new(),
            responses: HashMap::new(),
            networks: Vec::new(),
            cur_sensor: None,
            cur_dl: None,
            cur_decim: None,
            cur_paz: None,
            cur_fir: None,
            cur_iir: None,
            cur_poly: None,
            cur_fap: None,
            cur_net: None,
            cur_sta: None,
            cur_loc: None,
            cur_stream: None,
        }
    }

    fn on_start(&mut self, e: &BytesStart<'_>) -> Result<(), StationError> {
        let name = e.local_name().as_ref().to_string();
        self.text_buf.clear();
        if !self.saw_root && (name == "seiscomp" || name == "Inventory") {
            self.saw_root = true;
        }

        match name.as_str() {
            "sensor" if self.cur_stream.is_none() => {
                if let Some(id) = attr_value(e, "publicID", FORMAT_SC3ML, self.path)? {
                    let attr_name =
                        attr_value(e, "name", FORMAT_SC3ML, self.path)?.unwrap_or_default();
                    let attr_resp = attr_value(e, "response", FORMAT_SC3ML, self.path)?
                        .filter(|s| !s.is_empty());
                    self.cur_sensor = Some((
                        id,
                        Sc3Sensor {
                            name: attr_name,
                            response_ref: attr_resp,
                            ..Sc3Sensor::default()
                        },
                    ));
                }
            }
            "datalogger" if self.cur_stream.is_none() => {
                if let Some(id) = attr_value(e, "publicID", FORMAT_SC3ML, self.path)? {
                    let attr_name =
                        attr_value(e, "name", FORMAT_SC3ML, self.path)?.unwrap_or_default();
                    self.cur_dl = Some((
                        id,
                        Sc3Datalogger {
                            name: attr_name,
                            ..Sc3Datalogger::default()
                        },
                    ));
                }
            }
            "decimation" if self.cur_dl.is_some() => {
                let num = attr_value(e, "sampleRateNumerator", FORMAT_SC3ML, self.path)?
                    .and_then(|v| v.trim().parse::<u32>().ok())
                    .unwrap_or(0);
                let den = attr_value(e, "sampleRateDenominator", FORMAT_SC3ML, self.path)?
                    .and_then(|v| v.trim().parse::<u32>().ok())
                    .unwrap_or(1);
                self.cur_decim = Some(Sc3Decimation {
                    num,
                    den,
                    analogue_chain: Vec::new(),
                    digital_chain: Vec::new(),
                });
            }
            "responsePAZ" => {
                if let Some(id) = attr_value(e, "publicID", FORMAT_SC3ML, self.path)? {
                    self.cur_paz = Some((id, Sc3Paz::default()));
                }
            }
            "responseFIR" => {
                if let Some(id) = attr_value(e, "publicID", FORMAT_SC3ML, self.path)? {
                    self.cur_fir = Some((id, Sc3Fir::default()));
                }
            }
            "responseIIR" => {
                if let Some(id) = attr_value(e, "publicID", FORMAT_SC3ML, self.path)? {
                    self.cur_iir = Some((id, Sc3Iir::default()));
                }
            }
            "responsePolynomial" => {
                if let Some(id) = attr_value(e, "publicID", FORMAT_SC3ML, self.path)? {
                    self.cur_poly = Some((id, Sc3Poly::default()));
                }
            }
            "responseFAP" => {
                if let Some(id) = attr_value(e, "publicID", FORMAT_SC3ML, self.path)? {
                    self.cur_fap = Some((id, Sc3Fap::default()));
                }
            }
            "network" => {
                let code = required_attr(e, "code", "network", FORMAT_SC3ML, self.path)?;
                let restricted = attr_value(e, "restricted", FORMAT_SC3ML, self.path)?
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                self.cur_net = Some(Sc3Network {
                    code,
                    restricted,
                    ..Sc3Network::default()
                });
            }
            "station" => {
                let net_code = self
                    .cur_net
                    .as_ref()
                    .map(|n| n.code.clone())
                    .ok_or_else(|| StationError::Parse {
                        format: FORMAT_SC3ML,
                        path: self.path.to_path_buf(),
                        reason: "<station> encountered outside <network>".to_string(),
                    })?;
                let code = required_attr(e, "code", "station", FORMAT_SC3ML, self.path)?;
                let restricted = attr_value(e, "restricted", FORMAT_SC3ML, self.path)?
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                self.cur_sta = Some(Sc3Station {
                    network: net_code,
                    code,
                    restricted,
                    ..Sc3Station::default()
                });
            }
            "sensorLocation" => {
                let code = attr_value(e, "code", FORMAT_SC3ML, self.path)?
                    .unwrap_or_default()
                    .trim()
                    .to_string();
                self.cur_loc = Some(Sc3Loc {
                    code,
                    latitude: None,
                    longitude: None,
                    elevation: None,
                });
            }
            "stream" => {
                let sta = self.cur_sta.as_ref().ok_or_else(|| StationError::Parse {
                    format: FORMAT_SC3ML,
                    path: self.path.to_path_buf(),
                    reason: "<stream> encountered outside <station>".to_string(),
                })?;
                let code = required_attr(e, "code", "stream", FORMAT_SC3ML, self.path)?;
                let sensor_ref = attr_value(e, "sensor", FORMAT_SC3ML, self.path)?;
                let datalogger_ref = attr_value(e, "datalogger", FORMAT_SC3ML, self.path)?;
                let restricted = attr_value(e, "restricted", FORMAT_SC3ML, self.path)?
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                let (loc_code, loc_lat, loc_lon, loc_elev) = match self.cur_loc.as_ref() {
                    Some(loc) => (
                        loc.code.clone(),
                        loc.latitude.unwrap_or(sta.latitude),
                        loc.longitude.unwrap_or(sta.longitude),
                        loc.elevation.unwrap_or(sta.elevation),
                    ),
                    None => (String::new(), sta.latitude, sta.longitude, sta.elevation),
                };
                self.cur_stream = Some(Sc3Stream {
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

        self.stack.push(name);
        Ok(())
    }

    fn on_empty(&mut self, e: &BytesStart<'_>) -> Result<(), StationError> {
        let name = e.local_name().as_ref().to_string();
        self.on_start(e)?;
        self.on_end(&name)
    }

    fn on_end(&mut self, end_name: &str) -> Result<(), StationError> {
        let expected = self.stack.pop();
        if expected.as_deref() != Some(end_name) {
            return Err(StationError::Parse {
                format: FORMAT_SC3ML,
                path: self.path.to_path_buf(),
                reason: format!("mismatched closing tag </{end_name}>"),
            });
        }

        let parent_owned = self.stack.last().cloned();
        let parent = parent_owned.as_deref();
        let trimmed = self.text_buf.trim().to_string();

        if !trimmed.is_empty() {
            if self.cur_sensor.is_some() {
                self.apply_sensor_text(parent, end_name, &trimmed);
            } else if self.cur_decim.is_some() {
                self.apply_decim_text(parent, end_name, &trimmed);
            } else if self.cur_dl.is_some() {
                self.apply_datalogger_text(parent, end_name, &trimmed)?;
            } else if self.cur_paz.is_some() {
                self.apply_paz_text(parent, end_name, &trimmed)?;
            } else if self.cur_fir.is_some() {
                self.apply_fir_text(parent, end_name, &trimmed)?;
            } else if self.cur_iir.is_some() {
                self.apply_iir_text(parent, end_name, &trimmed)?;
            } else if self.cur_poly.is_some() {
                self.apply_poly_text(parent, end_name, &trimmed)?;
            } else if self.cur_fap.is_some() {
                self.apply_fap_text(parent, end_name, &trimmed)?;
            } else if self.cur_stream.is_some() {
                self.apply_stream_text(parent, end_name, &trimmed)?;
            } else if self.cur_loc.is_some() {
                self.apply_loc_text(parent, end_name, &trimmed)?;
            } else if self.cur_sta.is_some() {
                self.apply_station_text(parent, end_name, &trimmed)?;
            } else if parent == Some("network")
                && let Some(net) = self.cur_net.as_mut()
            {
                match end_name {
                    "start" => net.start_ns = parse_optional_time_ns(Some(&trimmed)),
                    "end" => net.end_ns = parse_optional_time_ns(Some(&trimmed)),
                    "description" => net.description = Some(trimmed),
                    "restricted" => net.restricted = trimmed.eq_ignore_ascii_case("true"),
                    _ => {}
                }
            }
        }

        self.finish_element(end_name);
        self.text_buf.clear();
        Ok(())
    }

    fn apply_sensor_text(&mut self, parent: Option<&str>, end_name: &str, trimmed: &str) {
        let Some((_, sensor)) = self.cur_sensor.as_mut() else {
            return;
        };
        if parent == Some("sensor") {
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
    }

    fn apply_decim_text(&mut self, parent: Option<&str>, end_name: &str, trimmed: &str) {
        let Some(decim) = self.cur_decim.as_mut() else {
            return;
        };
        if parent == Some("decimation") {
            match end_name {
                "analogueFilterChain" => {
                    decim.analogue_chain = trimmed.split_whitespace().map(str::to_string).collect();
                }
                "digitalFilterChain" => {
                    decim.digital_chain = trimmed.split_whitespace().map(str::to_string).collect();
                }
                _ => {}
            }
        }
    }

    fn apply_datalogger_text(
        &mut self,
        parent: Option<&str>,
        end_name: &str,
        trimmed: &str,
    ) -> Result<(), StationError> {
        let Some((_, dl)) = self.cur_dl.as_mut() else {
            return Ok(());
        };
        if parent == Some("datalogger") {
            match end_name {
                "name" => dl.name = trimmed.to_string(),
                "description" => dl.description = trimmed.to_string(),
                "digitizerModel" | "recorderModel" if dl.model.is_empty() => {
                    dl.model = trimmed.to_string();
                }
                "digitizerManufacturer" | "recorderManufacturer" if dl.manufacturer.is_empty() => {
                    dl.manufacturer = trimmed.to_string();
                }
                "gain" => dl.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, self.path)?),
                "maxClockDrift" => {
                    dl.max_clock_drift = Some(parse_f64(
                        trimmed,
                        "maxClockDrift",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn apply_paz_text(
        &mut self,
        parent: Option<&str>,
        end_name: &str,
        trimmed: &str,
    ) -> Result<(), StationError> {
        let Some((_, paz)) = self.cur_paz.as_mut() else {
            return Ok(());
        };
        if parent == Some("responsePAZ") {
            match end_name {
                "type" => paz.pz_type = trimmed.to_string(),
                "gain" => paz.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, self.path)?),
                "gainFrequency" => {
                    paz.gain_freq = Some(parse_f64(
                        trimmed,
                        "gainFrequency",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "normalizationFactor" => {
                    paz.norm_factor = Some(parse_f64(
                        trimmed,
                        "normalizationFactor",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "normalizationFrequency" => {
                    paz.norm_freq = Some(parse_f64(
                        trimmed,
                        "normalizationFrequency",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "zeros" => paz.zeros = parse_sc3ml_complex_list(trimmed),
                "poles" => paz.poles = parse_sc3ml_complex_list(trimmed),
                _ => {}
            }
        }
        Ok(())
    }

    fn apply_fir_text(
        &mut self,
        parent: Option<&str>,
        end_name: &str,
        trimmed: &str,
    ) -> Result<(), StationError> {
        let Some((_, fir)) = self.cur_fir.as_mut() else {
            return Ok(());
        };
        if parent == Some("responseFIR") {
            match end_name {
                "gain" => fir.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, self.path)?),
                "gainFrequency" => {
                    fir.gain_freq = Some(parse_f64(
                        trimmed,
                        "gainFrequency",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "decimationFactor" => fir.decimation_factor = trimmed.parse::<u32>().ok(),
                "delay" => fir.delay = Some(parse_f64(trimmed, "delay", FORMAT_SC3ML, self.path)?),
                "correction" => {
                    fir.correction =
                        Some(parse_f64(trimmed, "correction", FORMAT_SC3ML, self.path)?);
                }
                "symmetry" => fir.symmetry = trimmed.to_string(),
                "coefficients" => fir.coeffs = parse_float_list(trimmed),
                _ => {}
            }
        }
        Ok(())
    }

    fn apply_iir_text(
        &mut self,
        parent: Option<&str>,
        end_name: &str,
        trimmed: &str,
    ) -> Result<(), StationError> {
        let Some((_, iir)) = self.cur_iir.as_mut() else {
            return Ok(());
        };
        if parent == Some("responseIIR") {
            match end_name {
                "type" => iir.cf_type = trimmed.to_string(),
                "gain" => iir.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, self.path)?),
                "gainFrequency" => {
                    iir.gain_freq = Some(parse_f64(
                        trimmed,
                        "gainFrequency",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "decimationFactor" => iir.decimation_factor = trimmed.parse::<u32>().ok(),
                "delay" => iir.delay = Some(parse_f64(trimmed, "delay", FORMAT_SC3ML, self.path)?),
                "correction" => {
                    iir.correction =
                        Some(parse_f64(trimmed, "correction", FORMAT_SC3ML, self.path)?);
                }
                "numerators" => iir.numerators = parse_float_list(trimmed),
                "denominators" => iir.denominators = parse_float_list(trimmed),
                _ => {}
            }
        }
        Ok(())
    }

    fn apply_poly_text(
        &mut self,
        parent: Option<&str>,
        end_name: &str,
        trimmed: &str,
    ) -> Result<(), StationError> {
        let Some((_, poly)) = self.cur_poly.as_mut() else {
            return Ok(());
        };
        if parent == Some("responsePolynomial") {
            match end_name {
                "gain" => poly.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, self.path)?),
                "gainFrequency" => {
                    poly.gain_freq = Some(parse_f64(
                        trimmed,
                        "gainFrequency",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "approximationType" => poly.approx_type = trimmed.to_string(),
                "frequencyLowerBound" => {
                    poly.freq_low = Some(parse_f64(
                        trimmed,
                        "frequencyLowerBound",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "frequencyUpperBound" => {
                    poly.freq_high = Some(parse_f64(
                        trimmed,
                        "frequencyUpperBound",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "approximationLowerBound" => {
                    poly.approx_low = Some(parse_f64(
                        trimmed,
                        "approximationLowerBound",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "approximationUpperBound" => {
                    poly.approx_high = Some(parse_f64(
                        trimmed,
                        "approximationUpperBound",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "approximationError" => {
                    poly.max_error = Some(parse_f64(
                        trimmed,
                        "approximationError",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "coefficients" => poly.coeffs = parse_float_list(trimmed),
                _ => {}
            }
        }
        Ok(())
    }

    fn apply_fap_text(
        &mut self,
        parent: Option<&str>,
        end_name: &str,
        trimmed: &str,
    ) -> Result<(), StationError> {
        let Some((_, fap)) = self.cur_fap.as_mut() else {
            return Ok(());
        };
        if parent == Some("responseFAP") {
            match end_name {
                "gain" => fap.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, self.path)?),
                "gainFrequency" => {
                    fap.gain_freq = Some(parse_f64(
                        trimmed,
                        "gainFrequency",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "tuples" => fap.tuples = parse_sc3ml_fap_tuples(trimmed),
                _ => {}
            }
        }
        Ok(())
    }

    fn apply_stream_text(
        &mut self,
        parent: Option<&str>,
        end_name: &str,
        trimmed: &str,
    ) -> Result<(), StationError> {
        let Some(stream) = self.cur_stream.as_mut() else {
            return Ok(());
        };
        if parent == Some("stream") {
            match end_name {
                "start" => stream.start_ns = parse_optional_time_ns(Some(trimmed)),
                "end" => stream.end_ns = parse_optional_time_ns(Some(trimmed)),
                "depth" => stream.depth = parse_f64(trimmed, "depth", FORMAT_SC3ML, self.path)?,
                "azimuth" => {
                    stream.azimuth = parse_f64(trimmed, "azimuth", FORMAT_SC3ML, self.path)?;
                }
                "dip" => stream.dip = parse_f64(trimmed, "dip", FORMAT_SC3ML, self.path)?,
                "sampleRate" => {
                    stream.sample_rate =
                        Some(parse_f64(trimmed, "sampleRate", FORMAT_SC3ML, self.path)?);
                }
                "sampleRateNumerator" => stream.sample_rate_num = trimmed.parse::<u32>().ok(),
                "sampleRateDenominator" => stream.sample_rate_den = trimmed.parse::<u32>().ok(),
                "gain" => stream.gain = Some(parse_f64(trimmed, "gain", FORMAT_SC3ML, self.path)?),
                "gainFrequency" => {
                    stream.gain_freq = Some(parse_f64(
                        trimmed,
                        "gainFrequency",
                        FORMAT_SC3ML,
                        self.path,
                    )?);
                }
                "gainUnit" => stream.gain_unit = trimmed.to_string(),
                "sensor" => stream.sensor_ref = Some(trimmed.to_string()),
                "datalogger" => stream.datalogger_ref = Some(trimmed.to_string()),
                "restricted" => stream.restricted = trimmed.eq_ignore_ascii_case("true"),
                _ => {}
            }
        }
        Ok(())
    }

    fn apply_loc_text(
        &mut self,
        parent: Option<&str>,
        end_name: &str,
        trimmed: &str,
    ) -> Result<(), StationError> {
        let Some(loc) = self.cur_loc.as_mut() else {
            return Ok(());
        };
        if parent == Some("sensorLocation") {
            match end_name {
                "latitude" => {
                    loc.latitude = Some(parse_f64(trimmed, "latitude", FORMAT_SC3ML, self.path)?);
                }
                "longitude" => {
                    loc.longitude = Some(parse_f64(trimmed, "longitude", FORMAT_SC3ML, self.path)?);
                }
                "elevation" => {
                    loc.elevation = Some(parse_f64(trimmed, "elevation", FORMAT_SC3ML, self.path)?);
                }
                _ => {}
            }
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
        if parent == Some("station") {
            match end_name {
                "start" => sta.start_ns = parse_optional_time_ns(Some(trimmed)),
                "end" => sta.end_ns = parse_optional_time_ns(Some(trimmed)),
                "description" => sta.site_name = trimmed.to_string(),
                "place" if sta.site_name.is_empty() => sta.site_name = trimmed.to_string(),
                "country" => sta.country = Some(trimmed.to_string()),
                "latitude" => {
                    sta.latitude = parse_f64(trimmed, "latitude", FORMAT_SC3ML, self.path)?;
                    sta.has_lat = true;
                }
                "longitude" => {
                    sta.longitude = parse_f64(trimmed, "longitude", FORMAT_SC3ML, self.path)?;
                    sta.has_lon = true;
                }
                "elevation" => {
                    sta.elevation = parse_f64(trimmed, "elevation", FORMAT_SC3ML, self.path)?;
                }
                "restricted" => sta.restricted = trimmed.eq_ignore_ascii_case("true"),
                _ => {}
            }
        }
        Ok(())
    }

    fn finish_element(&mut self, end_name: &str) {
        match end_name {
            "sensor" if self.cur_stream.is_none() => {
                if let Some((id, s)) = self.cur_sensor.take() {
                    self.sensors.insert(id, s);
                }
            }
            "decimation" if self.cur_dl.is_some() => {
                if let (Some((_, dl)), Some(decim)) = (self.cur_dl.as_mut(), self.cur_decim.take())
                {
                    dl.decimations.push(decim);
                }
            }
            "datalogger" if self.cur_stream.is_none() => {
                if let Some((id, dl)) = self.cur_dl.take() {
                    self.dataloggers.insert(id, dl);
                }
            }
            "responsePAZ" => {
                if let Some((id, p)) = self.cur_paz.take() {
                    self.responses.insert(id, Sc3Response::Paz(p));
                }
            }
            "responseFIR" => {
                if let Some((id, f)) = self.cur_fir.take() {
                    self.responses.insert(id, Sc3Response::Fir(f));
                }
            }
            "responseIIR" => {
                if let Some((id, i)) = self.cur_iir.take() {
                    self.responses.insert(id, Sc3Response::Iir(i));
                }
            }
            "responsePolynomial" => {
                if let Some((id, p)) = self.cur_poly.take() {
                    self.responses.insert(id, Sc3Response::Polynomial(p));
                }
            }
            "responseFAP" => {
                if let Some((id, f)) = self.cur_fap.take() {
                    self.responses.insert(id, Sc3Response::Fap(f));
                }
            }
            "stream" => {
                if let (Some(sta), Some(s)) = (self.cur_sta.as_mut(), self.cur_stream.take()) {
                    sta.streams.push(s);
                }
            }
            "sensorLocation" => self.cur_loc = None,
            "station" => {
                if let (Some(net), Some(sta)) = (self.cur_net.as_mut(), self.cur_sta.take()) {
                    net.stations.push(sta);
                }
            }
            "network" => {
                if let Some(net) = self.cur_net.take() {
                    self.networks.push(net);
                }
            }
            _ => {}
        }
    }

    fn finish(self) -> Result<StationCacheData, StationError> {
        if !self.stack.is_empty() {
            return Err(StationError::Parse {
                format: FORMAT_SC3ML,
                path: self.path.to_path_buf(),
                reason: format!("unclosed XML element(s): {}", self.stack.join(", ")),
            });
        }
        if !self.saw_root {
            return Err(StationError::Parse {
                format: FORMAT_SC3ML,
                path: self.path.to_path_buf(),
                reason: "missing <seiscomp> or <Inventory> root element".to_string(),
            });
        }

        let mut pool = ResponsePoolBuilder::new();
        let mut data = StationCacheData::empty();

        for net in self.networks {
            let mut stations = Vec::with_capacity(net.stations.len());
            for sta in net.stations {
                let mut channels = Vec::with_capacity(sta.streams.len());
                for stream in sta.streams {
                    let sensor = stream
                        .sensor_ref
                        .as_deref()
                        .and_then(|id| self.sensors.get(id));
                    let dl = stream
                        .datalogger_ref
                        .as_deref()
                        .and_then(|id| self.dataloggers.get(id));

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
                        &self.responses,
                        self.path,
                    )?;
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
                        updated_ns: self.file_mtime_ns,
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
                    has_coordinates: sta.has_lat && sta.has_lon,
                    site_name: sta.site_name,
                    site_country: sta.country,
                    updated_ns: self.file_mtime_ns,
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
                updated_ns: self.file_mtime_ns,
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
}

pub(crate) fn parse_sc3ml(
    xml: &str,
    path: &Path,
    file_mtime_ns: i64,
) -> Result<StationCacheData, StationError> {
    let mut reader = Reader::from_str(xml);
    let mut parser = Sc3mlParser::new(path, file_mtime_ns);

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => parser.on_start(&e)?,
            Ok(Event::Empty(e)) => parser.on_empty(&e)?,
            Ok(Event::Text(e)) => {
                parser.text_buf.push_str(&e.xml10_content());
            }
            Ok(Event::CData(e)) => {
                parser.text_buf.push_str(&e.xml10_content());
            }
            Ok(Event::GeneralRef(e)) => {
                decode_general_ref(&e, FORMAT_SC3ML, path, &mut parser.text_buf)?;
            }
            Ok(Event::End(e)) => {
                let local = e.local_name();
                parser.on_end(local.as_ref())?;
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

    parser.finish()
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

fn find_matching_decimation<'a>(
    dl: &'a Sc3Datalogger,
    stream: &Sc3Stream,
    sample_rate: f64,
) -> Option<&'a Sc3Decimation> {
    if let (Some(n), Some(dn)) = (stream.sample_rate_num, stream.sample_rate_den)
        && let Some(exact) = dl
            .decimations
            .iter()
            .find(|dec| dec.num == n && dec.den == dn)
    {
        return Some(exact);
    }
    if sample_rate > 0.0 {
        return dl.decimations.iter().find(|dec| {
            if dec.den == 0 {
                return false;
            }
            let dec_sr = f64::from(dec.num) / f64::from(dec.den);
            (dec_sr - sample_rate).abs() <= 1e-6 * sample_rate.max(1.0)
        });
    }
    None
}

fn compile_sc3ml_response(
    stream: &Sc3Stream,
    sample_rate: f64,
    input_unit: &str,
    sensor: Option<&Sc3Sensor>,
    dl: Option<&Sc3Datalogger>,
    responses: &HashMap<String, Sc3Response>,
    path: &Path,
) -> Result<Option<CompiledResponse>, StationError> {
    let sensor_resp = sensor
        .and_then(|s| s.response_ref.as_deref())
        .and_then(|id| responses.get(id));

    let matched_decim = dl.and_then(|d| find_matching_decimation(d, stream, sample_rate));

    let has_any_response = sensor_resp.is_some()
        || matched_decim.is_some()
        || stream.gain.is_some()
        || dl.and_then(|d| d.gain).is_some();
    if !has_any_response {
        return Ok(None);
    }

    let mut stages: Vec<CompiledStage> = Vec::new();
    let mut is_polynomial = false;
    let mut poly_info: Option<CompiledPolynomial> = None;

    if let Some(resp) = sensor_resp {
        match resp {
            Sc3Response::Paz(paz) => {
                stages.push(CompiledStage {
                    number: 1,
                    filter: Some(CompiledFilter::PolesZeros {
                        input_units: input_unit.to_string(),
                        output_units: "V".to_string(),
                        pz_type: pz_transfer_function_type(&paz.pz_type).to_string(),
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
                let compiled_poly = CompiledPolynomial {
                    approx_type: if poly.approx_type.trim().is_empty()
                        || poly.approx_type.trim().eq_ignore_ascii_case("M")
                    {
                        "MACLAURIN".to_string()
                    } else {
                        poly.approx_type.trim().to_string()
                    },
                    freq_low: poly.freq_low.unwrap_or(0.0),
                    freq_high: poly.freq_high.unwrap_or(1.0),
                    approx_low: poly.approx_low.unwrap_or(0.0),
                    approx_high: poly.approx_high.unwrap_or(1.0),
                    max_error: poly.max_error.unwrap_or(0.0),
                    coeffs: poly.coeffs.clone(),
                };
                poly_info = Some(compiled_poly.clone());
                stages.push(CompiledStage {
                    number: 1,
                    filter: Some(CompiledFilter::Polynomial {
                        input_units: input_unit.to_string(),
                        output_units: "COUNTS".to_string(),
                        poly: compiled_poly,
                    }),
                    decimation: None,
                    gain: poly.gain.unwrap_or(1.0),
                    gain_freq: poly.gain_freq.unwrap_or(0.0),
                });
            }
            Sc3Response::Fir(_) | Sc3Response::Iir(_) => {}
        }
    }

    if !is_polynomial {
        // 1. Analogue filter chain BEFORE the digitizer stage.
        if let Some(decim) = matched_decim {
            for id in &decim.analogue_chain {
                let Some(resp) = responses.get(id) else {
                    continue;
                };
                let stage_no = u32::try_from(stages.len() + 1).unwrap_or(u32::MAX);
                match resp {
                    Sc3Response::Paz(paz) => {
                        stages.push(CompiledStage {
                            number: stage_no,
                            filter: Some(CompiledFilter::PolesZeros {
                                input_units: "V".to_string(),
                                output_units: "V".to_string(),
                                pz_type: pz_transfer_function_type(&paz.pz_type).to_string(),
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
                    Sc3Response::Iir(iir) => {
                        stages.push(CompiledStage {
                            number: stage_no,
                            filter: Some(CompiledFilter::Coefficients {
                                input_units: "V".to_string(),
                                output_units: "V".to_string(),
                                cf_type: cf_transfer_function_type(&iir.cf_type).to_string(),
                                numerators: iir.numerators.clone(),
                                denominators: iir.denominators.clone(),
                            }),
                            decimation: None,
                            gain: iir.gain.unwrap_or(1.0),
                            gain_freq: iir.gain_freq.unwrap_or(0.0),
                        });
                    }
                    Sc3Response::Fir(fir) => {
                        stages.push(CompiledStage {
                            number: stage_no,
                            filter: Some(CompiledFilter::Fir {
                                input_units: "V".to_string(),
                                output_units: "V".to_string(),
                                symmetry: fir_symmetry_name(&fir.symmetry).to_string(),
                                coeffs: fir.coeffs.clone(),
                            }),
                            decimation: None,
                            gain: fir.gain.unwrap_or(1.0),
                            gain_freq: fir.gain_freq.unwrap_or(0.0),
                        });
                    }
                    _ => {}
                }
            }
        }

        // 2. Digitizer stage (V -> COUNTS, DIGITAL Coefficients).
        if let Some(dl_gain) = dl.and_then(|d| d.gain) {
            let stage_no = u32::try_from(stages.len() + 1).unwrap_or(u32::MAX);
            stages.push(CompiledStage {
                number: stage_no,
                filter: Some(CompiledFilter::Coefficients {
                    input_units: "V".to_string(),
                    output_units: "COUNTS".to_string(),
                    cf_type: "DIGITAL".to_string(),
                    numerators: Vec::new(),
                    denominators: Vec::new(),
                }),
                decimation: None,
                gain: dl_gain,
                gain_freq: 0.0,
            });
        }

        // 3. Digital filter chain AFTER the digitizer stage.
        if let Some(decim) = matched_decim {
            let total_factor: u64 = decim
                .digital_chain
                .iter()
                .filter_map(|id| responses.get(id))
                .map(|r| match r {
                    Sc3Response::Fir(f) => u64::from(f.decimation_factor.unwrap_or(1).max(1)),
                    Sc3Response::Iir(i) => u64::from(i.decimation_factor.unwrap_or(1).max(1)),
                    _ => 1,
                })
                .fold(1u64, |acc, f| acc.saturating_mul(f));
            let mut current_sr = if sample_rate > 0.0 {
                sample_rate * (total_factor as f64)
            } else {
                0.0
            };

            for id in &decim.digital_chain {
                let Some(resp) = responses.get(id) else {
                    continue;
                };
                let stage_no = u32::try_from(stages.len() + 1).unwrap_or(u32::MAX);
                match resp {
                    Sc3Response::Fir(fir) => {
                        let factor = fir.decimation_factor.unwrap_or(1).max(1);
                        let in_sr = if current_sr > 0.0 { current_sr } else { 1.0 };
                        let delay_s = fir.delay.unwrap_or(0.0) / in_sr;
                        let corr_s = fir.correction.unwrap_or(0.0) / in_sr;
                        stages.push(CompiledStage {
                            number: stage_no,
                            filter: Some(CompiledFilter::Fir {
                                input_units: "COUNTS".to_string(),
                                output_units: "COUNTS".to_string(),
                                symmetry: fir_symmetry_name(&fir.symmetry).to_string(),
                                coeffs: fir.coeffs.clone(),
                            }),
                            decimation: Some(CompiledDecimation {
                                input_sample_rate: in_sr,
                                factor,
                                offset: 0,
                                delay: delay_s,
                                correction: corr_s,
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
                        let in_sr = if current_sr > 0.0 { current_sr } else { 1.0 };
                        let delay_s = iir.delay.unwrap_or(0.0) / in_sr;
                        let corr_s = iir.correction.unwrap_or(0.0) / in_sr;
                        stages.push(CompiledStage {
                            number: stage_no,
                            filter: Some(CompiledFilter::Coefficients {
                                input_units: "COUNTS".to_string(),
                                output_units: "COUNTS".to_string(),
                                cf_type: cf_transfer_function_type(&iir.cf_type).to_string(),
                                numerators: iir.numerators.clone(),
                                denominators: iir.denominators.clone(),
                            }),
                            decimation: iir.decimation_factor.map(|f| CompiledDecimation {
                                input_sample_rate: in_sr,
                                factor: f.max(1),
                                offset: 0,
                                delay: delay_s,
                                correction: corr_s,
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
                                input_units: "COUNTS".to_string(),
                                output_units: "COUNTS".to_string(),
                                pz_type: pz_transfer_function_type(&paz.pz_type).to_string(),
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
    }

    if let Some(p) = poly_info.as_ref() {
        let xml =
            render_polynomial_response_xml(input_unit, "COUNTS", p, &stages, FORMAT_SC3ML, path)?;
        return Ok(Some(CompiledResponse {
            xml,
            scale: stream.gain,
            scale_freq: stream.gain_freq,
            scale_units: Some(input_unit.to_string()),
        }));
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

    let xml = render_sensitivity_response_xml(
        overall_gain.unwrap_or(1.0),
        overall_freq,
        input_unit,
        "COUNTS",
        &stages,
        FORMAT_SC3ML,
        path,
    )?;

    Ok(Some(CompiledResponse {
        xml,
        scale: overall_gain,
        scale_freq: Some(overall_freq),
        scale_units: Some(input_unit.to_string()),
    }))
}
