use std::collections::HashMap;
use std::fmt::Display;
use std::fs;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use crust_config::CrustRoot;
use crust_inventory::{
    ChannelResponse, CommentEntry as InvCommentEntry, EquipmentEntry as InvEquipmentEntry,
    MmapResponseInventory, OperatorEntry as InvOperatorEntry, ResponseChannel, ResponseFilter,
    ResponseInventoryReader, RestrictedStatus as InvRestrictedStatus,
};
use crust_plugin_sdk::{PluginContext, log_structured};

use crate::station::cache::{
    ChannelEntry, CommentEntry, EquipmentEntry, NetworkEntry, OperatorEntry, ResponsePoolBuilder,
    RestrictedStatus, StationCache, StationCacheData, StationEntry, system_time_to_ns,
};
use crate::station::parser::{
    collect_inventory_files, derive_channel_source_id, detect_format, parse_optional_time_ns,
};

const HEADER_PROBE_BYTES: u64 = 64 * 1024;

/// Result of attempting to load `StationCacheData` from CrustComP's Tier 2
/// `var/cache/inventory-responses.rkyv` snapshot.
#[derive(Debug)]
pub enum Tier2LoadOutcome {
    /// Tier 2 snapshot passed all preconditions and was converted into `StationCacheData`.
    Loaded {
        data: StationCacheData,
        source_path: PathBuf,
    },
    /// Tier 2 snapshot was absent, stale, incomplete, or configured for a custom `inventory_dir`.
    Fallback { reason: String },
}

/// Attempt to load `StationCacheData` from Tier 2 `inventory-responses.rkyv` via [`PluginContext`].
pub fn try_load_tier2_from_context(
    ctx: &PluginContext,
    resolved_inventory_dir: &Path,
) -> Tier2LoadOutcome {
    evaluate_and_convert(
        ctx.root(),
        resolved_inventory_dir,
        ctx.open_response_inventory(),
    )
}

/// Attempt to load `StationCacheData` from Tier 2 `inventory-responses.rkyv` via [`CrustRoot`].
pub fn try_load_tier2_from_root(
    root: &CrustRoot,
    resolved_inventory_dir: &Path,
) -> Tier2LoadOutcome {
    evaluate_and_convert(
        root,
        resolved_inventory_dir,
        MmapResponseInventory::open_optional_root(root),
    )
}

/// Build the startup [`StationCache`] from a pre-evaluated Tier 2 outcome, falling back to
/// [`StationCache::load_or_build`] on [`Tier2LoadOutcome::Fallback`].
pub(crate) fn load_startup_station_cache(
    plugin_name: &str,
    inventory_dir: PathBuf,
    cache_path: PathBuf,
    startup_tier2: Option<Tier2LoadOutcome>,
) -> Arc<StationCache> {
    match startup_tier2 {
        Some(Tier2LoadOutcome::Loaded { data, source_path }) => {
            let (nets, stas, chans) = data.counts();
            let unique_responses = data.response_blobs.len();
            log_structured(
                "INFO",
                plugin_name,
                &format!(
                    "loaded StationCache from CrustComP Tier 2 response inventory '{}' (networks={nets}, stations={stas}, channels={chans}, unique_responses={unique_responses})",
                    source_path.display()
                ),
            );
            Arc::new(StationCache::from_data_with_paths(
                data,
                inventory_dir,
                cache_path,
            ))
        }
        Some(Tier2LoadOutcome::Fallback { reason }) => {
            log_structured(
                "INFO",
                plugin_name,
                &format!(
                    "Tier 2 response inventory unavailable ({reason}); falling back to StationCache::load_or_build()"
                ),
            );
            load_station_cache_or_empty(plugin_name, inventory_dir, cache_path)
        }
        None => load_station_cache_or_empty(plugin_name, inventory_dir, cache_path),
    }
}

fn load_station_cache_or_empty(
    plugin_name: &str,
    inventory_dir: PathBuf,
    cache_path: PathBuf,
) -> Arc<StationCache> {
    match StationCache::load_or_build(&inventory_dir, &cache_path) {
        Ok(cache) => Arc::new(cache),
        Err(err) => {
            log_structured(
                "WARN",
                plugin_name,
                &format!(
                    "failed to load/build StationCache on startup: {err}; starting with empty cache"
                ),
            );
            Arc::new(StationCache::with_paths(inventory_dir, cache_path))
        }
    }
}

fn evaluate_and_convert<E: Display>(
    root: &CrustRoot,
    resolved_inventory_dir: &Path,
    opened_result: Result<Option<MmapResponseInventory>, E>,
) -> Tier2LoadOutcome {
    let default_dir = root.inventory_dir();
    if !paths_match(resolved_inventory_dir, &default_dir) {
        return Tier2LoadOutcome::Fallback {
            reason: "configured [inventory].inventory_dir differs from default etc/inventory"
                .to_string(),
        };
    }

    let inv = match opened_result {
        Ok(Some(inv)) => inv,
        Ok(None) => {
            return Tier2LoadOutcome::Fallback {
                reason: "var/cache/inventory-responses.rkyv not present".to_string(),
            };
        }
        Err(err) => {
            return Tier2LoadOutcome::Fallback {
                reason: format!(
                    "failed to open/validate var/cache/inventory-responses.rkyv: {err}"
                ),
            };
        }
    };

    let tier2_mtime = match fs::metadata(inv.path()).and_then(|m| m.modified()) {
        Ok(t) => t,
        Err(err) => {
            return Tier2LoadOutcome::Fallback {
                reason: format!("failed to read mtime of '{}': {err}", inv.path().display()),
            };
        }
    };
    let tier2_mtime_ns = system_time_to_ns(tier2_mtime);

    let files = match collect_inventory_files(resolved_inventory_dir) {
        Ok(files) => files,
        Err(err) => {
            return Tier2LoadOutcome::Fallback {
                reason: format!(
                    "failed to scan inventory directory '{}': {err}",
                    resolved_inventory_dir.display()
                ),
            };
        }
    };

    let inv_is_empty = inv.network_count() == 0;
    for path in &files {
        let meta = match fs::metadata(path) {
            Ok(m) => m,
            Err(err) => {
                return Tier2LoadOutcome::Fallback {
                    reason: format!("failed to stat inventory file '{}': {err}", path.display()),
                };
            }
        };
        let file_mtime = match meta.modified() {
            Ok(t) => t,
            Err(err) => {
                return Tier2LoadOutcome::Fallback {
                    reason: format!("failed to read mtime of '{}': {err}", path.display()),
                };
            }
        };

        let is_newer = file_mtime > tier2_mtime;
        if is_newer || inv_is_empty {
            match is_recognized_inventory_file(path) {
                Ok(true) if is_newer => {
                    return Tier2LoadOutcome::Fallback {
                        reason: format!(
                            "inventory-responses.rkyv is older than '{}'",
                            path.display()
                        ),
                    };
                }
                Ok(true) => {
                    return Tier2LoadOutcome::Fallback {
                        reason: "inventory-responses.rkyv is empty while etc/inventory contains recognized files"
                            .to_string(),
                    };
                }
                Ok(false) => {}
                Err(err) => {
                    return Tier2LoadOutcome::Fallback {
                        reason: format!(
                            "failed to inspect inventory file '{}': {err}",
                            path.display()
                        ),
                    };
                }
            }
        }
    }

    let source_path = inv.path().to_path_buf();
    match convert_tier2_inventory(&inv, tier2_mtime_ns) {
        Ok(data) => Tier2LoadOutcome::Loaded { data, source_path },
        Err(reason) => Tier2LoadOutcome::Fallback { reason },
    }
}

fn paths_match(a: &Path, b: &Path) -> bool {
    if let (Ok(ca), Ok(cb)) = (fs::canonicalize(a), fs::canonicalize(b)) {
        return ca == cb;
    }
    lexical_normalize(a) == lexical_normalize(b)
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut parts: Vec<Component<'_>> = Vec::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => match parts.last() {
                Some(Component::Normal(_)) => {
                    parts.pop();
                }
                Some(Component::RootDir | Component::Prefix(_)) => {}
                _ => parts.push(comp),
            },
            _ => parts.push(comp),
        }
    }
    parts.into_iter().collect()
}

fn is_recognized_inventory_file(path: &Path) -> Result<bool, std::io::Error> {
    let file = fs::File::open(path)?;
    let mut buf = Vec::with_capacity(8192);
    file.take(HEADER_PROBE_BYTES).read_to_end(&mut buf)?;
    // Avoid failing UTF-8 validation when the bounded read cuts inside a multi-byte character.
    let probe = match std::str::from_utf8(&buf) {
        Ok(_) => buf.as_slice(),
        Err(err) if err.error_len().is_none() => &buf[..err.valid_up_to()],
        Err(_) => buf.as_slice(),
    };
    Ok(detect_format(Some(path), probe).is_ok())
}

type RespScaleDefaults = (Option<f64>, Option<f64>, Option<String>);

fn convert_tier2_inventory(
    inv: &MmapResponseInventory,
    tier2_mtime_ns: i64,
) -> Result<StationCacheData, String> {
    let mut pool = ResponsePoolBuilder::new();
    let mut resp_cache: HashMap<u32, (u32, RespScaleDefaults)> = HashMap::new();
    let mut networks = Vec::with_capacity(inv.network_count());

    for net in inv.networks() {
        let net_updated_ns =
            parse_optional_time_ns(net.updated.as_deref()).unwrap_or(tier2_mtime_ns);
        let mut stations = Vec::with_capacity(net.stations.len());

        for sta in net.stations {
            let creation_ns = parse_optional_time_ns(sta.creation_date.as_deref());
            let termination_ns = parse_optional_time_ns(sta.termination_date.as_deref());
            let sta_updated_ns = parse_optional_time_ns(sta.updated.as_deref())
                .or(creation_ns)
                .unwrap_or(tier2_mtime_ns);
            let has_coordinates = sta.latitude.is_finite() && sta.longitude.is_finite();

            let mut channels = Vec::with_capacity(sta.channels.len());
            for ch in sta.channels {
                let response_blob_id = if let Some(rid) = ch.response_id {
                    if let Some((blob_id, _)) = resp_cache.get(&rid) {
                        Some(*blob_id)
                    } else {
                        let Some(resp) = inv.channel_response(rid) else {
                            return Err(format!(
                                "dangling response_id {rid} on {}.{}.{}.{}",
                                net.code, sta.code, ch.location, ch.code
                            ));
                        };
                        let Some(xml) = resp
                            .response_xml
                            .as_deref()
                            .filter(|s| !s.trim().is_empty())
                        else {
                            return Err(format!(
                                "missing response_xml for response_id {rid} on {}.{}.{}.{}",
                                net.code, sta.code, ch.location, ch.code
                            ));
                        };
                        let defaults = derive_resp_scale_defaults(&resp);
                        let blob_id = pool.intern(xml.to_string());
                        resp_cache.insert(rid, (blob_id, defaults));
                        Some(blob_id)
                    }
                } else {
                    None
                };

                let resp_defaults = ch
                    .response_id
                    .and_then(|rid| resp_cache.get(&rid).map(|(_, d)| d));
                channels.push(convert_channel(
                    &net.code,
                    &sta.code,
                    ch,
                    sta_updated_ns,
                    response_blob_id,
                    resp_defaults,
                ));
            }

            stations.push(StationEntry {
                network: net.code.clone(),
                code: sta.code,
                latitude: sta.latitude,
                longitude: sta.longitude,
                elevation: sta.elevation,
                has_coordinates,
                site_name: sta.site_name,
                site_country: sta.site_country,
                vault: sta.vault,
                geology: sta.geology,
                water_level: sta.water_level,
                start_ns: parse_optional_time_ns(sta.start.as_deref()),
                end_ns: parse_optional_time_ns(sta.end.as_deref()),
                creation_ns,
                termination_ns,
                updated_ns: sta_updated_ns,
                restricted_status: convert_restricted_status(sta.restricted_status),
                source_id: sta.source_id,
                alternate_code: sta.alternate_code,
                historical_code: sta.historical_code,
                identifiers: sta.identifiers,
                comments: sta.comments.into_iter().map(convert_comment).collect(),
                operators: sta.operators.into_iter().map(convert_operator).collect(),
                equipment: sta.equipment.into_iter().map(convert_equipment).collect(),
                channels,
            });
        }

        networks.push(NetworkEntry {
            code: net.code,
            description: net.description,
            start_ns: parse_optional_time_ns(net.start.as_deref()),
            end_ns: parse_optional_time_ns(net.end.as_deref()),
            updated_ns: net_updated_ns,
            restricted_status: convert_restricted_status(net.restricted_status),
            source_id: net.source_id,
            alternate_code: net.alternate_code,
            historical_code: net.historical_code,
            identifiers: net.identifiers,
            comments: net.comments.into_iter().map(convert_comment).collect(),
            operators: net.operators.into_iter().map(convert_operator).collect(),
            total_number_stations: net.total_number_stations,
            stations,
        });
    }

    let mut data = StationCacheData::empty();
    data.built_at_ns = tier2_mtime_ns;
    data.networks = networks;
    data.response_blobs = pool.into_blobs();
    data.normalize();
    Ok(data)
}

fn convert_channel(
    net_code: &str,
    sta_code: &str,
    ch: ResponseChannel,
    sta_updated_ns: i64,
    response_blob_id: Option<u32>,
    resp_defaults: Option<&RespScaleDefaults>,
) -> ChannelEntry {
    let (scale, scale_freq, scale_units) = derive_scale_fields(&ch, resp_defaults);
    let sensor = ch.sensor.map(convert_equipment);
    let sensor_description = if !ch.sensor_description.is_empty() {
        ch.sensor_description
    } else {
        sensor
            .as_ref()
            .map(EquipmentEntry::summary_description)
            .unwrap_or_default()
    };
    let source_id = if !ch.source_id.trim().is_empty() {
        ch.source_id
    } else {
        derive_channel_source_id(net_code, sta_code, &ch.location, &ch.code)
    };
    let updated_ns = parse_optional_time_ns(ch.updated.as_deref()).unwrap_or(sta_updated_ns);

    ChannelEntry {
        network: net_code.to_string(),
        station: sta_code.to_string(),
        location: ch.location,
        code: ch.code,
        latitude: ch.latitude,
        longitude: ch.longitude,
        elevation: ch.elevation,
        depth: ch.depth,
        azimuth: ch.azimuth,
        dip: ch.dip,
        water_level: ch.water_level,
        sample_rate: ch.sample_rate,
        sample_rate_num: ch.sample_rate_num,
        sample_rate_den: ch.sample_rate_den,
        clock_drift: ch.clock_drift,
        calibration_units: ch.calibration_units,
        scale,
        scale_freq,
        scale_units,
        sensor_description,
        sensor,
        pre_amplifier: ch.pre_amplifier.map(convert_equipment),
        data_logger: ch.data_logger.map(convert_equipment),
        equipment: ch.equipment.into_iter().map(convert_equipment).collect(),
        types: ch.types,
        start_ns: parse_optional_time_ns(ch.start.as_deref()),
        end_ns: parse_optional_time_ns(ch.end.as_deref()),
        updated_ns,
        restricted_status: convert_restricted_status(ch.restricted_status),
        source_id,
        alternate_code: ch.alternate_code,
        historical_code: ch.historical_code,
        identifiers: ch.identifiers,
        comments: ch.comments.into_iter().map(convert_comment).collect(),
        response_blob_id,
    }
}

fn derive_resp_scale_defaults(resp: &ChannelResponse) -> RespScaleDefaults {
    let mut scale: Option<f64> = None;
    let mut scale_freq: Option<f64> = None;
    let mut scale_units: Option<String> = None;

    if let Some(sens) = resp.sensitivity.as_ref() {
        scale = sens.value.is_finite().then_some(sens.value);
        scale_freq = sens.frequency.is_finite().then_some(sens.frequency);
        scale_units = non_empty(&sens.input_units);
    } else if let Some(poly) = resp.polynomial.as_ref() {
        scale_freq = poly
            .frequency_lower_bound
            .is_finite()
            .then_some(poly.frequency_lower_bound);
        scale_units = non_empty(&poly.input_units);
    }

    if let Some(stage1) = resp
        .stages
        .iter()
        .find(|s| s.number == 1)
        .or_else(|| resp.stages.first())
    {
        if scale.is_none() {
            scale = stage1.stage_gain.filter(|v| v.is_finite());
        }
        if scale_freq.is_none() {
            scale_freq = stage1.stage_gain_frequency.filter(|v| v.is_finite());
        }
        if scale_units.is_none() {
            scale_units = stage1.filter.as_ref().and_then(filter_input_units);
        }
    }

    (scale, scale_freq, scale_units)
}

fn derive_scale_fields(
    ch: &ResponseChannel,
    resp_defaults: Option<&RespScaleDefaults>,
) -> RespScaleDefaults {
    let (mut scale, mut scale_freq, mut scale_units) = resp_defaults.cloned().unwrap_or_default();

    if scale.is_none() && ch.stage_gain.is_finite() && ch.stage_gain != 0.0 {
        scale = Some(ch.stage_gain);
    }
    if scale_freq.is_none() {
        scale_freq = ch.gain_frequency.filter(|v| v.is_finite());
    }
    if scale_units.is_none() {
        scale_units = non_empty(&ch.gain_units);
    }

    (scale, scale_freq, scale_units)
}

fn non_empty(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn filter_input_units(filter: &ResponseFilter) -> Option<String> {
    let units = match filter {
        ResponseFilter::PolesZeros { input_units, .. }
        | ResponseFilter::Coefficients { input_units, .. }
        | ResponseFilter::Fir { input_units, .. }
        | ResponseFilter::ResponseList { input_units, .. } => input_units,
        ResponseFilter::Polynomial(poly) => &poly.input_units,
    };
    non_empty(units)
}

fn convert_restricted_status(status: InvRestrictedStatus) -> RestrictedStatus {
    match status {
        InvRestrictedStatus::Open => RestrictedStatus::Open,
        InvRestrictedStatus::Closed => RestrictedStatus::Closed,
        InvRestrictedStatus::Partial => RestrictedStatus::Partial,
    }
}

fn convert_comment(c: InvCommentEntry) -> CommentEntry {
    CommentEntry {
        id: c.id,
        subject: c.subject,
        value: c.value,
        begin_effective_ns: parse_optional_time_ns(c.begin_effective.as_deref()),
        end_effective_ns: parse_optional_time_ns(c.end_effective.as_deref()),
        authors: c.authors,
    }
}

fn convert_operator(op: InvOperatorEntry) -> OperatorEntry {
    OperatorEntry {
        agency: op.agency,
        contacts: op.contacts,
        website: op.website,
    }
}

fn convert_equipment(eq: InvEquipmentEntry) -> EquipmentEntry {
    EquipmentEntry {
        resource_id: eq.resource_id,
        eq_type: eq.eq_type,
        description: eq.description,
        manufacturer: eq.manufacturer,
        vendor: eq.vendor,
        model: eq.model,
        serial_number: eq.serial_number,
        installation_date_ns: parse_optional_time_ns(eq.installation_date.as_deref()),
        removal_date_ns: parse_optional_time_ns(eq.removal_date.as_deref()),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    use axum::body::Body;
    use axum::http::header::{ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED};
    use axum::http::{Request, StatusCode};
    use crust_config::{CrustRoot, init_root};
    use crust_inventory::{
        ChannelResponse as InvChannelResponse, EquipmentEntry as InvEquipmentEntry,
        InstrumentPolynomial as InvInstrumentPolynomial,
        InstrumentSensitivity as InvInstrumentSensitivity, RESPONSE_CACHE_FILE_NAME,
        RESPONSE_INVENTORY_SCHEMA_VERSION, ResponseChannel as InvResponseChannel,
        ResponseFilter as InvResponseFilter, ResponseInventorySnapshot,
        ResponseNetwork as InvResponseNetwork, ResponseStage as InvResponseStage,
        ResponseStation as InvResponseStation, sync_response_inventory,
    };
    use crust_plugin_sdk::PluginContext;
    use http_body_util::BodyExt;
    use tempfile::TempDir;
    use tower::ServiceExt;

    use super::*;
    use crate::config::FdsnwsConfig;
    use crate::runtime::FdsnwsState;
    use crate::server::{ListenerContext, build_router};
    use crate::station::cache::{StationCache, system_time_to_ns};

    const TEST_STATIONXML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">
  <Source>TestNet</Source>
  <Created>2024-06-01T00:00:00Z</Created>
  <Network code="IU" startDate="1988-01-01T00:00:00Z" restrictedStatus="partial">
    <Description>Global Seismograph Network</Description>
    <Station code="ANMO" startDate="1990-01-01T00:00:00Z" restrictedStatus="open">
      <Latitude>34.94591</Latitude>
      <Longitude>-106.4572</Longitude>
      <Elevation>1820.0</Elevation>
      <Site><Name>Albuquerque, NM, USA</Name></Site>
      <CreationDate>2024-05-01T00:00:00Z</CreationDate>
      <Channel code="BHZ" locationCode="00" startDate="2010-01-01T00:00:00Z" restrictedStatus="open">
        <Latitude>34.94591</Latitude>
        <Longitude>-106.4572</Longitude>
        <Elevation>1820.0</Elevation>
        <Depth>100.0</Depth>
        <Azimuth>0.0</Azimuth>
        <Dip>-90.0</Dip>
        <SampleRate>20.0</SampleRate>
        <Sensor><Description>Streckeisen STS-1</Description></Sensor>
        <Response>
          <InstrumentSensitivity>
            <Value>3276800000</Value>
            <Frequency>0.02</Frequency>
            <InputUnits><Name>M/S</Name></InputUnits>
            <OutputUnits><Name>COUNTS</Name></OutputUnits>
          </InstrumentSensitivity>
          <Stage number="1">
            <PolesZeros>
              <InputUnits><Name>M/S</Name></InputUnits>
              <OutputUnits><Name>V</Name></OutputUnits>
              <PzTransferFunctionType>LAPLACE (RADIANS/SECOND)</PzTransferFunctionType>
              <NormalizationFactor>1.0</NormalizationFactor>
              <NormalizationFrequency>0.02</NormalizationFrequency>
            </PolesZeros>
            <StageGain><Value>2400</Value><Frequency>0.02</Frequency></StageGain>
          </Stage>
        </Response>
      </Channel>
      <Channel code="LDO" locationCode="00" startDate="2010-01-01T00:00:00Z" restrictedStatus="open">
        <Latitude>34.94591</Latitude>
        <Longitude>-106.4572</Longitude>
        <Elevation>1820.0</Elevation>
        <Depth>0.0</Depth>
        <Azimuth>0.0</Azimuth>
        <Dip>0.0</Dip>
        <SampleRate>1.0</SampleRate>
        <Sensor><Description>Barometer</Description></Sensor>
      </Channel>
    </Station>
    <Station code="SAMO" startDate="2000-01-01T00:00:00Z" restrictedStatus="closed">
      <Latitude>-13.8</Latitude>
      <Longitude>-171.8</Longitude>
      <Elevation>100.0</Elevation>
      <Site><Name>Apia, Samoa</Name></Site>
      <CreationDate>2025-02-01T00:00:00Z</CreationDate>
      <Channel code="BHZ" locationCode="00" startDate="2000-01-01T00:00:00Z" restrictedStatus="closed">
        <Latitude>-13.8</Latitude>
        <Longitude>-171.8</Longitude>
        <Elevation>100.0</Elevation>
        <Depth>0.0</Depth>
        <Azimuth>0.0</Azimuth>
        <Dip>-90.0</Dip>
        <SampleRate>20.0</SampleRate>
        <Sensor><Description>STS-2</Description></Sensor>
      </Channel>
    </Station>
  </Network>
</FDSNStationXML>
"#;

    const TEST_SC3ML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<seiscomp xmlns="http://geofon.gfz-potsdam.de/ns/seiscomp3-schema/0.12" version="0.12">
  <Inventory>
    <sensor publicID="Sensor/STS2">
      <name>STS-2</name>
      <description>Streckeisen STS-2</description>
      <model>STS-2</model>
      <manufacturer>Streckeisen</manufacturer>
      <unit>M/S</unit>
      <response>ResponsePAZ/STS2</response>
    </sensor>
    <datalogger publicID="Datalogger/Q330">
      <name>Q330</name>
      <gain>419430.0</gain>
      <decimation sampleRateNumerator="20" sampleRateDenominator="1">
        <digitalFilterChain>ResponseFIR/FIR20</digitalFilterChain>
      </decimation>
    </datalogger>
    <responsePAZ publicID="ResponsePAZ/STS2">
      <type>A</type>
      <gain>1500.0</gain>
      <gainFrequency>1.0</gainFrequency>
      <normalizationFactor>49200000</normalizationFactor>
      <normalizationFrequency>1.0</normalizationFrequency>
      <zeros>(0,0) (0,0)</zeros>
      <poles>(-0.037,0.037) (-0.037,-0.037)</poles>
    </responsePAZ>
    <responseFIR publicID="ResponseFIR/FIR20">
      <gain>1.0</gain>
      <gainFrequency>0.0</gainFrequency>
      <decimationFactor>2</decimationFactor>
      <delay>0.05</delay>
      <correction>0.05</correction>
      <symmetry>C</symmetry>
      <coefficients>0.1 0.4 0.1</coefficients>
    </responseFIR>
    <network code="GE">
      <start>2005-01-01 00:00:00.0000</start>
      <description>GEOFON Network</description>
      <station code="BER">
        <start>2005-01-01 00:00:00.0000</start>
        <description>Bergen Station</description>
        <latitude>60.383</latitude>
        <longitude>5.332</longitude>
        <elevation>40.0</elevation>
        <sensorLocation code="">
          <stream code="BHZ" sensor="Sensor/STS2" datalogger="Datalogger/Q330">
            <start>2010-01-01 00:00:00.0000</start>
            <depth>2.0</depth>
            <azimuth>0.0</azimuth>
            <dip>-90.0</dip>
            <sampleRateNumerator>20</sampleRateNumerator>
            <sampleRateDenominator>1</sampleRateDenominator>
            <gain>629145000.0</gain>
            <gainFrequency>1.0</gainFrequency>
            <gainUnit>M/S</gainUnit>
          </stream>
        </sensorLocation>
      </station>
    </network>
  </Inventory>
</seiscomp>
"#;

    fn make_seed_blockette(kind: &str, body: &str) -> String {
        let total_len = 7 + body.len();
        format!("{kind}{total_len:04}{body}")
    }

    fn build_test_dataless_seed() -> Vec<u8> {
        let b010 = make_seed_blockette(
            "010",
            "02.4121990,001,00:00:00.0000~2038,019,03:14:07.0000~2024,001~SeedCrust~TEST~",
        );
        let b033 = make_seed_blockette("033", "001Broadband Seismometer~");
        let b034_ms = make_seed_blockette("034", "001M/S~Velocity in meters per second~");
        let b034_v = make_seed_blockette("034", "002V~Volts~");
        let b034_cnt = make_seed_blockette("034", "003COUNTS~Digital Counts~");
        let b050 = make_seed_blockette(
            "050",
            "TEST +52.380600+013.064200+0040.00001000Potsdam~0013210101995,001,00:00:00.0000~2500,365,23:59:59.0000~NGS",
        );
        let b052 = make_seed_blockette(
            "052",
            "00BHZ0000001~001002+52.380600+013.064200+0040.0005.0000.0-90.000011220.00000000.000000000000CG~2000,001,00:00:00.0000~2500,365,23:59:59.0000~N",
        );
        let b053 = make_seed_blockette(
            "053",
            "A01001002+1.00000E+00+1.00000E+00001+0.00000E+00+0.00000E+00+0.00000E+00+0.00000E+00001-3.70000E-02+3.70000E-02+0.00000E+00+0.00000E+00",
        );
        let b057 = make_seed_blockette("057", "02 40.0000000000200000+0.0000E+00+0.0000E+00");
        let b058_1 = make_seed_blockette("058", "01+1.50000E+03+1.00000E+0000");
        let b058_0 = make_seed_blockette("058", "00+6.00000E+08+1.00000E+0000");
        let b061 = make_seed_blockette("061", "02FIR_20~C0030030002+2.5000000E-01+5.0000000E-01");

        let mut vol = Vec::new();
        let rec_len = 4096usize;
        let pack_rec = |seq: usize, kind: char, content: &str| -> Vec<u8> {
            let mut rec = vec![b' '; rec_len];
            let hdr = format!("{seq:06}{kind} ");
            rec[..8].copy_from_slice(hdr.as_bytes());
            let bytes = content.as_bytes();
            rec[8..8 + bytes.len()].copy_from_slice(bytes);
            rec
        };

        vol.extend_from_slice(&pack_rec(1, 'V', &b010));
        vol.extend_from_slice(&pack_rec(
            2,
            'A',
            &format!("{b033}{b034_ms}{b034_v}{b034_cnt}"),
        ));
        vol.extend_from_slice(&pack_rec(
            3,
            'S',
            &format!("{b050}{b052}{b053}{b057}{b058_1}{b061}{b058_0}"),
        ));
        vol
    }

    fn setup_root_with_stationxml() -> (TempDir, CrustRoot) {
        let dir = TempDir::new().unwrap();
        let root = CrustRoot::from_path(dir.path()).unwrap();
        init_root(&root).unwrap();
        fs::create_dir_all(root.plugins_dir().join("crust-fdsnws")).unwrap();
        fs::write(
            root.plugins_dir().join("crust-fdsnws/plugin.toml"),
            "name = \"crust-fdsnws\"\n",
        )
        .unwrap();
        fs::write(root.inventory_dir().join("iu_anmo.xml"), TEST_STATIONXML).unwrap();
        (dir, root)
    }

    fn write_tier2_snapshot(root: &CrustRoot, snapshot: &ResponseInventorySnapshot) -> PathBuf {
        let path = root.var_cache_dir().join(RESPONSE_CACHE_FILE_NAME);
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(snapshot).unwrap();
        fs::write(&path, bytes).unwrap();
        path
    }

    fn strip_xml_element(mut xml: String, tag: &str) -> String {
        let open = format!("<{tag}>");
        let close = format!("</{tag}>");
        while let Some(start) = xml.find(&open) {
            let Some(rel_end) = xml[start..].find(&close) else {
                break;
            };
            let end = start + rel_end + close.len();
            xml = format!("{}{}", &xml[..start], &xml[end..]);
        }
        xml
    }

    fn strip_created_tag(xml: &str) -> String {
        strip_xml_element(xml.to_string(), "Created")
    }

    fn normalize_known_richer_tier2_xml(xml: &str) -> String {
        let mut s = strip_created_tag(xml);
        // `crust-inventory` preserves SC3ML `resourceId`, Dataless SEED B052 `<CalibrationUnits>`,
        // and B034 unit `<Description>`s, and omits synthetic `<StageGain>1</StageGain>` when
        // B058 is absent on a SEED stage.
        for attr in [
            " resourceId=\"Sensor/STS2\"",
            " resourceId=\"Datalogger/Q330\"",
        ] {
            s = s.replace(attr, "");
        }
        s = strip_xml_element(s, "CalibrationUnits");
        s = strip_xml_element(s, "Description");
        s = s.replace(
            "</Decimation><StageGain><Value>1</Value><Frequency>0</Frequency></StageGain>",
            "</Decimation>",
        );
        s
    }

    #[test]
    fn tier2_fast_path_loads_without_writing_station_cache_rkyv() {
        let (_dir, root) = setup_root_with_stationxml();
        let report = sync_response_inventory(&root).unwrap();
        assert_eq!(report.networks, 1);
        assert_eq!(report.stations, 2);
        assert_eq!(report.channels, 3);

        let xml_time = SystemTime::now() - Duration::from_secs(10);
        let tier2_time = SystemTime::now();
        fs::File::open(root.inventory_dir().join("iu_anmo.xml"))
            .unwrap()
            .set_modified(xml_time)
            .unwrap();
        fs::File::open(&report.cache_path)
            .unwrap()
            .set_modified(tier2_time)
            .unwrap();
        let expected_built_at_ns = system_time_to_ns(
            fs::metadata(&report.cache_path)
                .unwrap()
                .modified()
                .unwrap(),
        );

        let inv_dir = root.inventory_dir();
        let station_cache_path = root.var_cache_dir().join("crust-fdsnws/station-cache.rkyv");

        let data_root = match try_load_tier2_from_root(&root, &inv_dir) {
            Tier2LoadOutcome::Loaded { data, source_path } => {
                assert_eq!(source_path, report.cache_path);
                data
            }
            Tier2LoadOutcome::Fallback { reason } => {
                panic!("expected Tier 2 load via root, got fallback: {reason}");
            }
        };
        assert_eq!(data_root.built_at_ns, expected_built_at_ns);
        assert_eq!(data_root.counts(), (1, 2, 3));
        assert!(!station_cache_path.exists());

        let ctx = PluginContext::load_with_root(root.clone(), "crust-fdsnws").unwrap();
        let data_ctx = match try_load_tier2_from_context(&ctx, &inv_dir) {
            Tier2LoadOutcome::Loaded { data, source_path } => {
                assert_eq!(source_path, report.cache_path);
                data
            }
            Tier2LoadOutcome::Fallback { reason } => {
                panic!("expected Tier 2 load via context, got fallback: {reason}");
            }
        };

        let cache = StationCache::from_data_with_paths(
            data_ctx,
            inv_dir.clone(),
            station_cache_path.clone(),
        );
        assert_eq!(cache.inventory_dir(), Some(inv_dir.as_path()));
        assert_eq!(cache.cache_path(), Some(station_cache_path.as_path()));
        assert!(!station_cache_path.exists());
        assert_eq!(cache.snapshot().counts(), (1, 2, 3));
    }

    #[test]
    fn tier2_falls_back_when_missing_or_corrupt() {
        let (_dir, root) = setup_root_with_stationxml();
        let inv_dir = root.inventory_dir();
        let station_cache_path = root.var_cache_dir().join("crust-fdsnws/station-cache.rkyv");
        let tier2_path = root.var_cache_dir().join(RESPONSE_CACHE_FILE_NAME);

        let ctx = PluginContext::load_with_root(root.clone(), "crust-fdsnws").unwrap();
        assert!(matches!(
            try_load_tier2_from_context(&ctx, &inv_dir),
            Tier2LoadOutcome::Fallback { .. }
        ));

        let fallback_cache = StationCache::load_or_build(&inv_dir, &station_cache_path).unwrap();
        assert_eq!(fallback_cache.snapshot().counts(), (1, 2, 3));
        assert!(station_cache_path.is_file());

        fs::write(&tier2_path, b"not-valid-rkyv-garbage-bytes").unwrap();
        assert!(matches!(
            try_load_tier2_from_root(&root, &inv_dir),
            Tier2LoadOutcome::Fallback { .. }
        ));
    }

    #[test]
    fn tier2_falls_back_on_stale_mtime_custom_dir_empty_snapshot_and_missing_response_xml() {
        let (dir, root) = setup_root_with_stationxml();
        let report = sync_response_inventory(&root).unwrap();
        let inv_dir = root.inventory_dir();
        let xml_path = inv_dir.join("iu_anmo.xml");

        let base_time = SystemTime::now() - Duration::from_secs(20);
        fs::File::open(&xml_path)
            .unwrap()
            .set_modified(base_time)
            .unwrap();
        fs::File::open(&report.cache_path)
            .unwrap()
            .set_modified(base_time)
            .unwrap();

        // 1. Equal mtime (tier2_mtime == file_mtime) passes freshness check.
        assert!(matches!(
            try_load_tier2_from_root(&root, &inv_dir),
            Tier2LoadOutcome::Loaded { .. }
        ));

        // 2. Lexically non-normalized default path (`./etc/inventory`) still matches default.
        let dot_inv_dir = root.path().join("./etc/inventory");
        assert!(matches!(
            try_load_tier2_from_root(&root, &dot_inv_dir),
            Tier2LoadOutcome::Loaded { .. }
        ));

        // 3. Unrecognized non-inventory file newer than Tier 2 does NOT trigger staleness fallback.
        let readme_path = inv_dir.join("README.txt");
        fs::write(&readme_path, b"notes").unwrap();
        fs::File::open(&readme_path)
            .unwrap()
            .set_modified(base_time + Duration::from_secs(30))
            .unwrap();
        assert!(matches!(
            try_load_tier2_from_root(&root, &inv_dir),
            Tier2LoadOutcome::Loaded { .. }
        ));
        fs::remove_file(&readme_path).unwrap();

        // 4. Custom [inventory].inventory_dir -> Fallback.
        let custom_dir = dir.path().join("custom_inventory");
        fs::create_dir_all(&custom_dir).unwrap();
        fs::write(custom_dir.join("iu_anmo.xml"), TEST_STATIONXML).unwrap();
        assert!(matches!(
            try_load_tier2_from_root(&root, &custom_dir),
            Tier2LoadOutcome::Fallback { ref reason } if reason.contains("differs from default")
        ));

        // 5. Stale Tier 2 (inventory file newer than inventory-responses.rkyv) -> Fallback.
        fs::File::open(&xml_path)
            .unwrap()
            .set_modified(base_time + Duration::from_secs(10))
            .unwrap();
        assert!(matches!(
            try_load_tier2_from_root(&root, &inv_dir),
            Tier2LoadOutcome::Fallback { ref reason } if reason.contains("older than")
        ));

        // 6. Empty Tier 2 snapshot while etc/inventory has recognized files -> Fallback.
        let empty_snap = ResponseInventorySnapshot::empty("files");
        let tier2_path = write_tier2_snapshot(&root, &empty_snap);
        fs::File::open(&tier2_path)
            .unwrap()
            .set_modified(base_time + Duration::from_secs(20))
            .unwrap();
        assert!(matches!(
            try_load_tier2_from_root(&root, &inv_dir),
            Tier2LoadOutcome::Fallback { ref reason } if reason.contains("empty")
        ));

        // 7. Channel referencing response_id with response_xml = None -> Fallback.
        let missing_xml_snap = ResponseInventorySnapshot {
            schema_version: RESPONSE_INVENTORY_SCHEMA_VERSION,
            source: "files".to_string(),
            networks: vec![InvResponseNetwork {
                code: "IU".to_string(),
                stations: vec![InvResponseStation {
                    network: "IU".to_string(),
                    code: "ANMO".to_string(),
                    latitude: 34.9,
                    longitude: -106.4,
                    channels: vec![InvResponseChannel {
                        network: "IU".to_string(),
                        station: "ANMO".to_string(),
                        location: "00".to_string(),
                        code: "BHZ".to_string(),
                        response_id: Some(0),
                        ..InvResponseChannel::default()
                    }],
                    ..InvResponseStation::default()
                }],
                ..InvResponseNetwork::default()
            }],
            responses: vec![InvChannelResponse {
                response_xml: None,
                ..InvChannelResponse::default()
            }],
        };
        let tier2_path = write_tier2_snapshot(&root, &missing_xml_snap);
        fs::File::open(&tier2_path)
            .unwrap()
            .set_modified(base_time + Duration::from_secs(25))
            .unwrap();
        assert!(matches!(
            try_load_tier2_from_root(&root, &inv_dir),
            Tier2LoadOutcome::Fallback { ref reason } if reason.contains("missing response_xml")
        ));

        // 8. Dangling response_id -> Fallback.
        let mut dangling_snap = missing_xml_snap;
        dangling_snap.responses.clear();
        let tier2_path = write_tier2_snapshot(&root, &dangling_snap);
        fs::File::open(&tier2_path)
            .unwrap()
            .set_modified(base_time + Duration::from_secs(30))
            .unwrap();
        assert!(matches!(
            try_load_tier2_from_root(&root, &inv_dir),
            Tier2LoadOutcome::Fallback { ref reason } if reason.contains("dangling response_id")
        ));
    }

    #[test]
    fn tier2_schema_mapping_polynomial_stage1_channel_fallback_and_has_coordinates() {
        let dir = TempDir::new().unwrap();
        let root = CrustRoot::from_path(dir.path()).unwrap();
        init_root(&root).unwrap();

        let resp_sens = InvChannelResponse {
            sensitivity: Some(InvInstrumentSensitivity {
                value: 1_000_000.0,
                frequency: 1.0,
                input_units: "M/S".to_string(),
                output_units: "COUNTS".to_string(),
                ..InvInstrumentSensitivity::default()
            }),
            response_xml: Some("<Response><InstrumentSensitivity/></Response>".to_string()),
            ..InvChannelResponse::default()
        };
        let resp_poly = InvChannelResponse {
            sensitivity: None,
            polynomial: Some(InvInstrumentPolynomial {
                input_units: "PA".to_string(),
                output_units: "COUNTS".to_string(),
                frequency_lower_bound: 0.01,
                ..InvInstrumentPolynomial::default()
            }),
            response_xml: Some("<Response><InstrumentPolynomial/></Response>".to_string()),
            ..InvChannelResponse::default()
        };
        let resp_stage1 = InvChannelResponse {
            sensitivity: None,
            polynomial: None,
            stages: vec![InvResponseStage {
                number: 1,
                filter: Some(InvResponseFilter::PolesZeros {
                    input_units: "M/S".to_string(),
                    input_units_description: None,
                    output_units: "V".to_string(),
                    output_units_description: None,
                    pz_transfer_function_type: "LAPLACE (RADIANS/SECOND)".to_string(),
                    normalization_factor: 1.0,
                    normalization_frequency: 1.0,
                    zeros: Vec::new(),
                    poles: Vec::new(),
                }),
                decimation: None,
                stage_gain: Some(1500.0),
                stage_gain_frequency: Some(0.5),
            }],
            response_xml: Some("<Response><Stage number=\"1\"/></Response>".to_string()),
        };
        let resp_empty_fields = InvChannelResponse {
            sensitivity: None,
            polynomial: None,
            stages: Vec::new(),
            response_xml: Some("<Response/>".to_string()),
        };

        let snapshot = ResponseInventorySnapshot {
            schema_version: RESPONSE_INVENTORY_SCHEMA_VERSION,
            source: "files".to_string(),
            networks: vec![InvResponseNetwork {
                code: "XX".to_string(),
                stations: vec![
                    InvResponseStation {
                        network: "XX".to_string(),
                        code: "GOOD".to_string(),
                        latitude: 52.0,
                        longitude: 13.0,
                        elevation: 100.0,
                        channels: vec![
                            InvResponseChannel {
                                location: "00".to_string(),
                                code: "C1Z".to_string(),
                                response_id: Some(0),
                                ..InvResponseChannel::default()
                            },
                            InvResponseChannel {
                                location: "00".to_string(),
                                code: "C2O".to_string(),
                                response_id: Some(1),
                                ..InvResponseChannel::default()
                            },
                            InvResponseChannel {
                                location: "00".to_string(),
                                code: "C3Z".to_string(),
                                response_id: Some(2),
                                ..InvResponseChannel::default()
                            },
                            InvResponseChannel {
                                location: "00".to_string(),
                                code: "C4Z".to_string(),
                                stage_gain: 500.0,
                                gain_frequency: Some(2.0),
                                gain_units: "M/S**2".to_string(),
                                response_id: Some(3),
                                ..InvResponseChannel::default()
                            },
                            InvResponseChannel {
                                location: "00".to_string(),
                                code: "C5Z".to_string(),
                                stage_gain: 0.0,
                                sensor: Some(InvEquipmentEntry {
                                    manufacturer: Some("Streckeisen".to_string()),
                                    model: Some("STS-2".to_string()),
                                    ..InvEquipmentEntry::default()
                                }),
                                response_id: None,
                                ..InvResponseChannel::default()
                            },
                        ],
                        ..InvResponseStation::default()
                    },
                    InvResponseStation {
                        network: "XX".to_string(),
                        code: "NOCOORD".to_string(),
                        latitude: f64::NAN,
                        longitude: 10.0,
                        ..InvResponseStation::default()
                    },
                ],
                ..InvResponseNetwork::default()
            }],
            responses: vec![resp_sens, resp_poly, resp_stage1, resp_empty_fields],
        };
        write_tier2_snapshot(&root, &snapshot);

        let Tier2LoadOutcome::Loaded { data, .. } =
            try_load_tier2_from_root(&root, &root.inventory_dir())
        else {
            panic!("expected Tier 2 load to succeed");
        };

        let net = &data.networks[0];
        let good = net.stations.iter().find(|s| s.code == "GOOD").unwrap();
        assert!(good.has_coordinates);
        let nocoord = net.stations.iter().find(|s| s.code == "NOCOORD").unwrap();
        assert!(!nocoord.has_coordinates);

        let ch = |code: &str| good.channels.iter().find(|c| c.code == code).unwrap();
        // 1. Sensitivity
        assert_eq!(ch("C1Z").scale, Some(1_000_000.0));
        assert_eq!(ch("C1Z").scale_freq, Some(1.0));
        assert_eq!(ch("C1Z").scale_units.as_deref(), Some("M/S"));
        // 2. Polynomial fallback (scale remains None, scale_freq + scale_units populated)
        assert_eq!(ch("C2O").scale, None);
        assert_eq!(ch("C2O").scale_freq, Some(0.01));
        assert_eq!(ch("C2O").scale_units.as_deref(), Some("PA"));
        // 3. Stage 1 fallback
        assert_eq!(ch("C3Z").scale, Some(1500.0));
        assert_eq!(ch("C3Z").scale_freq, Some(0.5));
        assert_eq!(ch("C3Z").scale_units.as_deref(), Some("M/S"));
        // 4. ResponseChannel fallback when stage_gain != 0
        assert_eq!(ch("C4Z").scale, Some(500.0));
        assert_eq!(ch("C4Z").scale_freq, Some(2.0));
        assert_eq!(ch("C4Z").scale_units.as_deref(), Some("M/S**2"));
        // 5. Absent / zero gain leaves scale=None (never Some(0.0)), derives source_id & sensor_description
        assert_eq!(ch("C5Z").scale, None);
        assert_eq!(ch("C5Z").scale_freq, None);
        assert_eq!(ch("C5Z").scale_units, None);
        assert_eq!(ch("C5Z").source_id, "FDSN:XX_GOOD_00_C_5_Z");
        assert_eq!(ch("C5Z").sensor_description, "Streckeisen STS-2");
    }

    #[tokio::test]
    async fn tier2_fdsn_http_parity_across_stationxml_sc3ml_and_dataless_seed() {
        let (_dir, root) = setup_root_with_stationxml();
        let inv_dir = root.inventory_dir();
        fs::write(inv_dir.join("02_sc3ml.sc3ml"), TEST_SC3ML).unwrap();
        fs::write(inv_dir.join("03_seed.dataless"), build_test_dataless_seed()).unwrap();

        let report = sync_response_inventory(&root).unwrap();
        assert_eq!(report.files_parsed, 3);

        let Tier2LoadOutcome::Loaded {
            data: tier2_data, ..
        } = try_load_tier2_from_root(&root, &inv_dir)
        else {
            panic!("expected Tier 2 load to succeed");
        };
        let direct_data = StationCache::build_from_dir(&inv_dir).unwrap();

        let tier2_app = build_router(
            FdsnwsState::with_station_cache(
                FdsnwsConfig::default(),
                Arc::new(StationCache::from_data(tier2_data.clone())),
            )
            .unwrap(),
            ListenerContext::default(),
        );
        let direct_app = build_router(
            FdsnwsState::with_station_cache(
                FdsnwsConfig::default(),
                Arc::new(StationCache::from_data(direct_data)),
            )
            .unwrap(),
            ListenerContext::default(),
        );

        let queries = [
            "/fdsnws/station/1/query?level=network&format=xml&includerestricted=true",
            "/fdsnws/station/1/query?level=station&format=xml&includerestricted=true",
            "/fdsnws/station/1/query?level=channel&format=xml&includerestricted=true",
            "/fdsnws/station/1/query?level=response&format=xml&includerestricted=true",
            "/fdsnws/station/1/query?net=IU&level=response&format=xml&includerestricted=true",
            "/fdsnws/station/1/query?net=GE&level=response&format=xml&includerestricted=true",
            "/fdsnws/station/1/query?level=network&format=text&includerestricted=true",
            "/fdsnws/station/1/query?level=station&format=text&includerestricted=true",
            "/fdsnws/station/1/query?level=channel&format=text&includerestricted=true",
        ];

        for uri in queries {
            let r_tier2 = tier2_app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let r_direct = direct_app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();

            assert_eq!(r_tier2.status(), StatusCode::OK, "tier2 status for {uri}");
            assert_eq!(r_direct.status(), StatusCode::OK, "direct status for {uri}");
            assert!(r_tier2.headers().get(ETAG).is_some(), "ETag for {uri}");
            assert!(
                r_tier2.headers().get(LAST_MODIFIED).is_some(),
                "Last-Modified for {uri}"
            );

            let body_tier2 = String::from_utf8(
                r_tier2
                    .into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .to_vec(),
            )
            .unwrap();
            let body_direct = String::from_utf8(
                r_direct
                    .into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .to_vec(),
            )
            .unwrap();

            if uri.contains("format=xml") {
                if uri.contains("net=IU")
                    || uri.contains("level=network")
                    || uri.contains("level=station")
                {
                    assert_eq!(
                        strip_created_tag(&body_tier2),
                        strip_created_tag(&body_direct),
                        "exact XML mismatch for {uri}"
                    );
                } else {
                    assert_eq!(
                        normalize_known_richer_tier2_xml(&body_tier2),
                        normalize_known_richer_tier2_xml(&body_direct),
                        "XML mismatch for {uri}"
                    );
                }
                if uri.contains("level=response") && uri.contains("net=GE") {
                    let r_start_t = body_tier2.find("<Response>").unwrap();
                    let r_end_t = body_tier2.find("</Response>").unwrap();
                    let r_start_d = body_direct.find("<Response>").unwrap();
                    let r_end_d = body_direct.find("</Response>").unwrap();
                    assert_eq!(
                        &body_tier2[r_start_t..r_end_t],
                        &body_direct[r_start_d..r_end_d],
                        "SC3ML <Response> subtree mismatch"
                    );
                }
                if uri.contains("level=response") && !uri.contains("net=") {
                    assert!(body_tier2.contains("<Response>"));
                    assert!(body_tier2.contains("<PolesZeros>"));
                    assert!(body_tier2.contains("<FIR>"));
                    assert!(body_tier2.contains("<Decimation>"));
                    assert!(body_tier2.contains("<InstrumentSensitivity>"));
                    assert!(body_tier2.contains("restrictedStatus=\"closed\""));
                    assert!(body_tier2.contains("sourceID=\"FDSN:GE_BER__B_H_Z\""));
                    assert!(body_tier2.contains("sourceID=\"FDSN:GS_TEST_00_B_H_Z\""));
                    assert!(body_tier2.contains("sourceID=\"FDSN:IU_ANMO_00_B_H_Z\""));
                }
            } else {
                assert_eq!(body_tier2, body_direct, "text mismatch for {uri}");
                if uri.contains("level=channel") {
                    assert!(body_tier2.contains("IU|ANMO|00|LDO|"));
                    assert!(body_tier2.contains("|Barometer||||1|"));
                    assert!(!body_tier2.contains("|Barometer|0|"));
                    assert!(body_tier2.contains("GE|BER||BHZ|"));
                    assert!(body_tier2.contains("|629145000|1|M/S|"));
                    assert!(body_tier2.contains("GS|TEST|00|BHZ|"));
                    assert!(body_tier2.contains("|600000000|1|M/S|"));
                }
            }
        }

        // Verify deterministic ETag/Last-Modified and 304 Not Modified on If-None-Match / If-Modified-Since.
        let Tier2LoadOutcome::Loaded {
            data: tier2_data_2, ..
        } = try_load_tier2_from_root(&root, &inv_dir)
        else {
            panic!("expected second Tier 2 load to succeed");
        };
        assert_eq!(tier2_data.content_etag, tier2_data_2.content_etag);
        assert_eq!(tier2_data.built_at_ns, tier2_data_2.built_at_ns);

        let tier2_app_2 = build_router(
            FdsnwsState::with_station_cache(
                FdsnwsConfig::default(),
                Arc::new(StationCache::from_data(tier2_data_2)),
            )
            .unwrap(),
            ListenerContext::default(),
        );
        let resp1 = tier2_app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/fdsnws/station/1/query?level=response")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let etag1 = resp1
            .headers()
            .get(ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let lm1 = resp1
            .headers()
            .get(LAST_MODIFIED)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();

        let resp2 = tier2_app_2
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/fdsnws/station/1/query?level=response")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp2.headers().get(ETAG).unwrap().to_str().unwrap(), etag1);
        assert_eq!(
            resp2
                .headers()
                .get(LAST_MODIFIED)
                .unwrap()
                .to_str()
                .unwrap(),
            lm1
        );

        let resp_304_etag = tier2_app_2
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/fdsnws/station/1/query?level=response")
                    .header(IF_NONE_MATCH, &etag1)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_304_etag.status(), StatusCode::NOT_MODIFIED);

        let resp_304_lm = tier2_app_2
            .oneshot(
                Request::builder()
                    .uri("/fdsnws/station/1/query?level=response")
                    .header(IF_MODIFIED_SINCE, &lm1)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_304_lm.status(), StatusCode::NOT_MODIFIED);
    }

    #[test]
    fn tier2_detects_staleness_when_large_xml_splits_multibyte_utf8_at_probe_boundary() {
        let dir = TempDir::new().unwrap();
        let root = CrustRoot::from_path(dir.path()).unwrap();
        init_root(&root).unwrap();

        let prefix = concat!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n",
            "<FDSNStationXML xmlns=\"http://www.fdsn.org/xml/station/1\" schemaVersion=\"1.2\">\n",
            "  <Source>Test</Source>\n",
            "  <Network code=\"IU\" startDate=\"1988-01-01T00:00:00Z\">\n",
            "    <Station code=\"ANMO\" startDate=\"1990-01-01T00:00:00Z\">\n",
            "      <Latitude>34.95</Latitude><Longitude>-106.46</Longitude><Elevation>1820.0</Elevation>\n",
            "      <Site><Name>",
        );
        let pad_len = (HEADER_PROBE_BYTES as usize) - 1 - prefix.len();
        let mut xml = String::with_capacity(HEADER_PROBE_BYTES as usize + 256);
        xml.push_str(prefix);
        for _ in 0..pad_len {
            xml.push('a');
        }
        // Place a 2-byte UTF-8 char across byte offset HEADER_PROBE_BYTES - 1..HEADER_PROBE_BYTES + 1.
        xml.push('é');
        xml.push_str("</Name></Site>\n    </Station>\n  </Network>\n</FDSNStationXML>\n");

        let xml_path = root.inventory_dir().join("large_utf8.xml");
        fs::write(&xml_path, xml).unwrap();
        let report = sync_response_inventory(&root).unwrap();

        let base_time = SystemTime::now() - Duration::from_secs(20);
        fs::File::open(&report.cache_path)
            .unwrap()
            .set_modified(base_time)
            .unwrap();
        fs::File::open(&xml_path)
            .unwrap()
            .set_modified(base_time + Duration::from_secs(10))
            .unwrap();

        assert!(matches!(
            try_load_tier2_from_root(&root, &root.inventory_dir()),
            Tier2LoadOutcome::Fallback { ref reason } if reason.contains("older than")
        ));
    }
}
