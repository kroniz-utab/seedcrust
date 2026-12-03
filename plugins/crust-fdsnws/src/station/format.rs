use std::io::Write;
use std::sync::Arc;

use axum::body::Bytes;
use quick_xml::escape::resolve_predefined_entity;
use quick_xml::events::{BytesDecl, BytesEnd, BytesStart, BytesText, Event};
use quick_xml::{Reader, Writer};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use crate::config::ServicesConfig;
use crate::server::STATION_VERSION;
use crate::station::cache::{
    ChannelEntry, CommentEntry, EquipmentEntry, NetworkEntry, OperatorEntry, StationCacheData,
    StationEntry,
};
use crate::station::parser::{
    BaseNodeAttrsRef, format_iso_trimmed, format_stationxml_time, push_base_node_attrs,
};

/// Fixed 64 KiB streaming chunk size for O(1)-RAM `fdsnws-station` responses.
pub const STATION_STREAM_CHUNK_BYTES: usize = 65_536;

/// Bounded streaming channel depth (`4 × 64 KiB = 256 KiB` max buffered per response).
pub const STATION_STREAM_CHANNEL_CAPACITY: usize = 4;

/// Canonical FDSN `fdsnws-station` v1.1 `format=text` header at `level=network`.
pub const STATION_TEXT_NETWORK_HEADER: &str =
    "#Network|Description|StartTime|EndTime|TotalStations\n";

/// Canonical FDSN `fdsnws-station` v1.1 `format=text` header at `level=station`.
pub const STATION_TEXT_STATION_HEADER: &str =
    "#Network|Station|Latitude|Longitude|Elevation|SiteName|StartTime|EndTime\n";

/// Canonical FDSN `fdsnws-station` v1.1 `format=text` header at `level=channel` (exact `ScaleFrequency` spec name).
pub const STATION_TEXT_CHANNEL_HEADER: &str = "#Network|Station|Location|Channel|Latitude|Longitude|Elevation|Depth|Azimuth|Dip|SensorDescription|Scale|ScaleFrequency|ScaleUnits|SampleRate|StartTime|EndTime\n";

/// Requested detail level for `fdsnws-station`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StationLevel {
    Network,
    Station,
    Channel,
    Response,
}

impl StationLevel {
    pub fn parse(raw: Option<&str>) -> Self {
        match raw.map(str::to_ascii_lowercase).as_deref() {
            Some("network" | "net") => Self::Network,
            Some("channel" | "cha" | "chan") => Self::Channel,
            Some("response" | "res" | "resp") => Self::Response,
            _ => Self::Station,
        }
    }
}

/// Merged contiguous availability span attached when `includeavailability=true`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvailabilitySpanItem {
    pub start_ns: i64,
    pub end_ns: i64,
    pub number_segments: u64,
}

/// Per-channel availability extent + merged spans for `<DataAvailability>` injection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelAvailability {
    pub earliest_ns: i64,
    pub latest_ns: i64,
    pub spans: Vec<AvailabilitySpanItem>,
}

/// Index reference to a matched channel inside [`StationCacheData`].
#[derive(Debug, Clone)]
pub struct MatchedChannel {
    pub chan_idx: usize,
    pub availability: Option<ChannelAvailability>,
}

/// Index reference to a matched station inside [`StationCacheData`].
#[derive(Debug, Clone)]
pub struct MatchedStation {
    pub sta_idx: usize,
    pub visible_total_channels: u32,
    pub availability_extent: Option<(i64, i64)>,
    pub channels: Vec<MatchedChannel>,
}

/// Index reference to a matched network inside [`StationCacheData`].
#[derive(Debug, Clone)]
pub struct MatchedNetwork {
    pub net_idx: usize,
    pub visible_total_stations: u32,
    pub availability_extent: Option<(i64, i64)>,
    pub stations: Vec<MatchedStation>,
}

/// Serialization parameters for streaming `fdsnws-station` output.
#[derive(Debug, Clone)]
pub struct StationRenderOptions {
    pub level: StationLevel,
    pub format: String,
    pub formatted: bool,
    pub include_availability: bool,
    pub coordinate_precision: u8,
    pub agency_id: String,
    pub source: String,
    pub module_uri: String,
    pub created_ns: i64,
}

impl StationRenderOptions {
    pub fn from_services(
        services: &ServicesConfig,
        inventory: &crate::config::InventoryConfig,
        level: StationLevel,
        ro: &crate::request::RequestOptions,
        include_availability: bool,
        public_base: &str,
        created_ns: i64,
    ) -> Self {
        let base = public_base.trim_end_matches('/');
        Self {
            level,
            format: ro.format.clone(),
            formatted: ro.formatted.unwrap_or(false),
            include_availability,
            coordinate_precision: inventory.coordinate_precision,
            agency_id: services.agency_id.clone(),
            source: services.source.clone(),
            module_uri: format!("{base}/fdsnws/station/1"),
            created_ns,
        }
    }
}

/// Bounded `64 KiB` chunked writer piping serialized bytes over a Tokio `mpsc` channel.
struct ChunkChannelWriter {
    tx: mpsc::Sender<Result<Bytes, std::io::Error>>,
    buf: Vec<u8>,
}

impl ChunkChannelWriter {
    fn new(tx: mpsc::Sender<Result<Bytes, std::io::Error>>) -> Self {
        Self {
            tx,
            buf: Vec::with_capacity(STATION_STREAM_CHUNK_BYTES),
        }
    }

    fn flush_chunk(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = std::mem::replace(
            &mut self.buf,
            Vec::with_capacity(STATION_STREAM_CHUNK_BYTES),
        );
        self.tx
            .blocking_send(Ok(Bytes::from(chunk)))
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "client disconnected"))
    }
}

impl Write for ChunkChannelWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let mut offset = 0usize;
        while offset < data.len() {
            let space = STATION_STREAM_CHUNK_BYTES.saturating_sub(self.buf.len());
            if space == 0 {
                self.flush_chunk()?;
                continue;
            }
            let take = space.min(data.len() - offset);
            self.buf.extend_from_slice(&data[offset..offset + take]);
            offset += take;
            if self.buf.len() >= STATION_STREAM_CHUNK_BYTES {
                self.flush_chunk()?;
            }
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.flush_chunk()
    }
}

const FAST_PATH_INITIAL_CAPACITY: usize = 8 * 1024;
const FAST_PATH_OVERFLOW_MSG: &str = "station fast-path buffer exceeded";

/// Output of `render_or_stream_station`: buffered bytes below 64 KiB, an O(1)-memory stream,
/// or `Saturated` when concurrent streaming permits are exhausted.
pub enum StationRenderOutput {
    Buffered(Bytes),
    Streaming(mpsc::Receiver<Result<Bytes, std::io::Error>>),
    Saturated,
}

struct BoundedFastBuffer {
    buf: Vec<u8>,
    limit: usize,
    overflowed: bool,
}

impl BoundedFastBuffer {
    fn new(limit: usize) -> Self {
        Self {
            buf: Vec::with_capacity(FAST_PATH_INITIAL_CAPACITY.min(limit)),
            limit,
            overflowed: false,
        }
    }
}

impl Write for BoundedFastBuffer {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if self.overflowed || self.buf.len().saturating_add(data.len()) >= self.limit {
            self.overflowed = true;
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                FAST_PATH_OVERFLOW_MSG,
            ));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn render_station<W: Write>(
    w: &mut W,
    cache: &StationCacheData,
    matched: &[MatchedNetwork],
    opts: &StationRenderOptions,
) -> std::io::Result<()> {
    if opts.format == "text" {
        stream_station_text(w, cache, matched, opts)
    } else {
        stream_station_xml(w, cache, matched, opts)
    }
}

/// Render small `station/1` payloads (`< STATION_STREAM_CHUNK_BYTES`) synchronously, falling back
/// to [`spawn_station_stream`] once output reaches `STATION_STREAM_CHUNK_BYTES` if a permit from
/// `station_semaphore` is available.
pub fn render_or_stream_station(
    cache: Arc<StationCacheData>,
    matched: Vec<MatchedNetwork>,
    opts: StationRenderOptions,
    station_semaphore: &Arc<Semaphore>,
) -> Result<StationRenderOutput, std::io::Error> {
    let mut fast = BoundedFastBuffer::new(STATION_STREAM_CHUNK_BYTES);
    match render_station(&mut fast, &cache, &matched, &opts) {
        Ok(()) => Ok(StationRenderOutput::Buffered(Bytes::from(fast.buf))),
        Err(_) if fast.overflowed => {
            drop(fast);
            match Arc::clone(station_semaphore).try_acquire_owned() {
                Ok(permit) => Ok(StationRenderOutput::Streaming(spawn_station_stream(
                    cache, matched, opts, permit,
                ))),
                Err(_) => Ok(StationRenderOutput::Saturated),
            }
        }
        Err(err) => Err(err),
    }
}

/// Spawn a bounded O(1)-RAM streaming serialization task returning the `mpsc::Receiver` for
/// `crate::server::streaming_body`. Moves `permit` into the blocking task so it is released when
/// serialization finishes or the client disconnects (`BrokenPipe`).
pub fn spawn_station_stream(
    cache: Arc<StationCacheData>,
    matched: Vec<MatchedNetwork>,
    opts: StationRenderOptions,
    permit: OwnedSemaphorePermit,
) -> mpsc::Receiver<Result<Bytes, std::io::Error>> {
    let (tx, rx) = mpsc::channel(STATION_STREAM_CHANNEL_CAPACITY);
    tokio::task::spawn_blocking(move || {
        // Declared before `writer` so `_permit` drops before the closure releases captured `tx`.
        let _permit = permit;
        let mut writer = ChunkChannelWriter::new(tx.clone());
        let res = render_station(&mut writer, &cache, &matched, &opts);
        match res {
            Ok(()) => {
                let _ = writer.flush();
            }
            Err(err) if err.kind() == std::io::ErrorKind::BrokenPipe => {}
            Err(err) => {
                let _ = tx.blocking_send(Err(err));
            }
        }
    });
    rx
}

fn round_coord(val: f64, precision: u8) -> f64 {
    if !val.is_finite() {
        return 0.0;
    }
    if precision == 0 {
        return if val == 0.0 { 0.0 } else { val };
    }
    let p = i32::from(precision.min(12));
    let factor = 10f64.powi(p);
    let rounded = (val * factor).round() / factor;
    if rounded == 0.0 { 0.0 } else { rounded }
}

fn format_coord(val: f64, precision: u8) -> String {
    round_coord(val, precision).to_string()
}

fn sanitize_text_cell(raw: &str) -> String {
    raw.replace(['|', '\r', '\n'], " ")
}

fn stream_station_text<W: Write>(
    w: &mut W,
    cache: &StationCacheData,
    matched: &[MatchedNetwork],
    opts: &StationRenderOptions,
) -> std::io::Result<()> {
    match opts.level {
        StationLevel::Network => {
            w.write_all(STATION_TEXT_NETWORK_HEADER.as_bytes())?;
            for mnet in matched {
                let Some(net) = cache.networks.get(mnet.net_idx) else {
                    continue;
                };
                let desc = sanitize_text_cell(net.description.as_deref().unwrap_or(""));
                let start = net.start_ns.map(format_iso_trimmed).unwrap_or_default();
                let end = net.end_ns.map(format_iso_trimmed).unwrap_or_default();
                let total = mnet.visible_total_stations;
                writeln!(w, "{}|{desc}|{start}|{end}|{total}", net.code)?;
            }
        }
        StationLevel::Station => {
            w.write_all(STATION_TEXT_STATION_HEADER.as_bytes())?;
            for mnet in matched {
                let Some(net) = cache.networks.get(mnet.net_idx) else {
                    continue;
                };
                for msta in &mnet.stations {
                    let Some(sta) = net.stations.get(msta.sta_idx) else {
                        continue;
                    };
                    let lat = format_coord(sta.latitude, opts.coordinate_precision);
                    let lon = format_coord(sta.longitude, opts.coordinate_precision);
                    let elev = format_coord(sta.elevation, 0);
                    let site = sanitize_text_cell(&sta.site_name);
                    let start = sta.start_ns.map(format_iso_trimmed).unwrap_or_default();
                    let end = sta.end_ns.map(format_iso_trimmed).unwrap_or_default();
                    writeln!(
                        w,
                        "{}|{}|{lat}|{lon}|{elev}|{site}|{start}|{end}",
                        net.code, sta.code
                    )?;
                }
            }
        }
        StationLevel::Channel | StationLevel::Response => {
            w.write_all(STATION_TEXT_CHANNEL_HEADER.as_bytes())?;
            for mnet in matched {
                let Some(net) = cache.networks.get(mnet.net_idx) else {
                    continue;
                };
                for msta in &mnet.stations {
                    let Some(sta) = net.stations.get(msta.sta_idx) else {
                        continue;
                    };
                    for mch in &msta.channels {
                        let Some(ch) = sta.channels.get(mch.chan_idx) else {
                            continue;
                        };
                        let lat = format_coord(ch.latitude, opts.coordinate_precision);
                        let lon = format_coord(ch.longitude, opts.coordinate_precision);
                        let elev = format_coord(ch.elevation, 0);
                        let sensor = sanitize_text_cell(&ch.sensor_description);
                        let scale = ch.scale.map(|v| v.to_string()).unwrap_or_default();
                        let scale_freq = ch.scale_freq.map(|v| v.to_string()).unwrap_or_default();
                        let scale_units =
                            sanitize_text_cell(ch.scale_units.as_deref().unwrap_or(""));
                        let start = ch.start_ns.map(format_iso_trimmed).unwrap_or_default();
                        let end = ch.end_ns.map(format_iso_trimmed).unwrap_or_default();
                        writeln!(
                            w,
                            "{}|{}|{}|{}|{lat}|{lon}|{elev}|{}|{}|{}|{sensor}|{scale}|{scale_freq}|{scale_units}|{}|{start}|{end}",
                            net.code,
                            sta.code,
                            ch.location,
                            ch.code,
                            ch.depth,
                            ch.azimuth,
                            ch.dip,
                            ch.sample_rate
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn stream_station_xml<W: Write>(
    raw_writer: &mut W,
    cache: &StationCacheData,
    matched: &[MatchedNetwork],
    opts: &StationRenderOptions,
) -> std::io::Result<()> {
    let mut w = if opts.formatted {
        Writer::new_with_indent(raw_writer, b' ', 2)
    } else {
        Writer::new(raw_writer)
    };

    w.write_event(Event::Decl(BytesDecl::new("1.0", Some("UTF-8"), None)))?;

    let mut root = BytesStart::new("FDSNStationXML");
    root.push_attribute(("xmlns", "http://www.fdsn.org/xml/station/1"));
    root.push_attribute(("schemaVersion", "1.2"));
    w.write_event(Event::Start(root))?;

    let source = if opts.source.trim().is_empty() {
        "SeedCrust"
    } else {
        opts.source.trim()
    };
    write_xml_text_elem(&mut w, "Source", source)?;
    if !opts.agency_id.trim().is_empty() {
        write_xml_text_elem(&mut w, "Sender", opts.agency_id.trim())?;
    }
    write_xml_text_elem(&mut w, "Module", &format!("crust-fdsnws/{STATION_VERSION}"))?;
    write_xml_text_elem(&mut w, "ModuleURI", &opts.module_uri)?;
    write_xml_text_elem(&mut w, "Created", &format_stationxml_time(opts.created_ns))?;

    for mnet in matched {
        let Some(net) = cache.networks.get(mnet.net_idx) else {
            continue;
        };
        write_network_xml(&mut w, cache, net, mnet, opts)?;
    }

    w.write_event(Event::End(BytesEnd::new("FDSNStationXML")))?;
    Ok(())
}

fn write_network_xml<W: Write>(
    w: &mut Writer<W>,
    cache: &StationCacheData,
    net: &NetworkEntry,
    mnet: &MatchedNetwork,
    opts: &StationRenderOptions,
) -> std::io::Result<()> {
    let mut el = BytesStart::new("Network");
    let derived_sid;
    let sid = match &net.source_id {
        Some(s) if !s.is_empty() => s.as_str(),
        _ => {
            derived_sid = format!("FDSN:{}", net.code);
            derived_sid.as_str()
        }
    };
    push_base_node_attrs(
        &mut el,
        &BaseNodeAttrsRef {
            code: &net.code,
            start_ns: net.start_ns,
            end_ns: net.end_ns,
            restricted_status: net.restricted_status,
            source_id: sid,
            alternate_code: net.alternate_code.as_deref(),
            historical_code: net.historical_code.as_deref(),
        },
    );
    w.write_event(Event::Start(el))?;

    if let Some(desc) = &net.description {
        write_xml_text_elem(w, "Description", desc)?;
    }
    for id in &net.identifiers {
        write_xml_text_elem(w, "Identifier", id)?;
    }
    for comment in &net.comments {
        write_comment_xml(w, comment)?;
    }
    if opts.level == StationLevel::Network
        && opts.include_availability
        && let Some((earliest, latest)) = mnet.availability_extent
    {
        write_extent_only_availability(w, earliest, latest)?;
    }
    for op in &net.operators {
        write_operator_xml(w, op)?;
    }
    write_xml_text_elem(
        w,
        "TotalNumberStations",
        &mnet.visible_total_stations.to_string(),
    )?;
    let selected_sta = u32::try_from(mnet.stations.len()).unwrap_or(u32::MAX);
    if opts.level != StationLevel::Network {
        write_xml_text_elem(w, "SelectedNumberStations", &selected_sta.to_string())?;
        for msta in &mnet.stations {
            let Some(sta) = net.stations.get(msta.sta_idx) else {
                continue;
            };
            write_station_xml(w, cache, sta, msta, opts)?;
        }
    }

    w.write_event(Event::End(BytesEnd::new("Network")))?;
    Ok(())
}

fn write_station_xml<W: Write>(
    w: &mut Writer<W>,
    cache: &StationCacheData,
    sta: &StationEntry,
    msta: &MatchedStation,
    opts: &StationRenderOptions,
) -> std::io::Result<()> {
    let mut el = BytesStart::new("Station");
    let derived_sid;
    let sid = match &sta.source_id {
        Some(s) if !s.is_empty() => s.as_str(),
        _ => {
            derived_sid = format!("FDSN:{}_{}", sta.network, sta.code);
            derived_sid.as_str()
        }
    };
    push_base_node_attrs(
        &mut el,
        &BaseNodeAttrsRef {
            code: &sta.code,
            start_ns: sta.start_ns,
            end_ns: sta.end_ns,
            restricted_status: sta.restricted_status,
            source_id: sid,
            alternate_code: sta.alternate_code.as_deref(),
            historical_code: sta.historical_code.as_deref(),
        },
    );
    w.write_event(Event::Start(el))?;

    for id in &sta.identifiers {
        write_xml_text_elem(w, "Identifier", id)?;
    }
    for comment in &sta.comments {
        write_comment_xml(w, comment)?;
    }
    if opts.level == StationLevel::Station
        && opts.include_availability
        && let Some((earliest, latest)) = msta.availability_extent
    {
        write_extent_only_availability(w, earliest, latest)?;
    }

    write_xml_text_elem(
        w,
        "Latitude",
        &format_coord(sta.latitude, opts.coordinate_precision),
    )?;
    write_xml_text_elem(
        w,
        "Longitude",
        &format_coord(sta.longitude, opts.coordinate_precision),
    )?;
    write_xml_text_elem(w, "Elevation", &format_coord(sta.elevation, 0))?;

    w.write_event(Event::Start(BytesStart::new("Site")))?;
    write_xml_text_elem(w, "Name", &sta.site_name)?;
    if let Some(country) = &sta.site_country {
        write_xml_text_elem(w, "Country", country)?;
    }
    w.write_event(Event::End(BytesEnd::new("Site")))?;

    if let Some(wl) = sta.water_level {
        write_xml_text_elem(w, "WaterLevel", &wl.to_string())?;
    }
    if let Some(vault) = &sta.vault {
        write_xml_text_elem(w, "Vault", vault)?;
    }
    if let Some(geology) = &sta.geology {
        write_xml_text_elem(w, "Geology", geology)?;
    }
    for eq in &sta.equipment {
        write_equipment_xml(w, "Equipment", eq)?;
    }
    for op in &sta.operators {
        write_operator_xml(w, op)?;
    }
    if let Some(cr) = sta.creation_ns {
        write_xml_text_elem(w, "CreationDate", &format_stationxml_time(cr))?;
    }
    if let Some(term) = sta.termination_ns {
        write_xml_text_elem(w, "TerminationDate", &format_stationxml_time(term))?;
    }

    write_xml_text_elem(
        w,
        "TotalNumberChannels",
        &msta.visible_total_channels.to_string(),
    )?;
    if matches!(opts.level, StationLevel::Channel | StationLevel::Response) {
        let sel_ch = u32::try_from(msta.channels.len()).unwrap_or(u32::MAX);
        write_xml_text_elem(w, "SelectedNumberChannels", &sel_ch.to_string())?;
        for mch in &msta.channels {
            let Some(ch) = sta.channels.get(mch.chan_idx) else {
                continue;
            };
            write_channel_xml(w, cache, ch, mch, opts)?;
        }
    }

    w.write_event(Event::End(BytesEnd::new("Station")))?;
    Ok(())
}

fn write_channel_xml<W: Write>(
    w: &mut Writer<W>,
    cache: &StationCacheData,
    ch: &ChannelEntry,
    mch: &MatchedChannel,
    opts: &StationRenderOptions,
) -> std::io::Result<()> {
    let mut el = BytesStart::new("Channel");
    push_base_node_attrs(
        &mut el,
        &BaseNodeAttrsRef {
            code: &ch.code,
            start_ns: ch.start_ns,
            end_ns: ch.end_ns,
            restricted_status: ch.restricted_status,
            source_id: &ch.source_id,
            alternate_code: ch.alternate_code.as_deref(),
            historical_code: ch.historical_code.as_deref(),
        },
    );
    el.push_attribute(("locationCode", ch.location.as_str()));
    w.write_event(Event::Start(el))?;

    for id in &ch.identifiers {
        write_xml_text_elem(w, "Identifier", id)?;
    }
    for comment in &ch.comments {
        write_comment_xml(w, comment)?;
    }
    if opts.include_availability
        && let Some(avail) = &mch.availability
    {
        write_channel_availability_xml(w, avail)?;
    }

    write_xml_text_elem(
        w,
        "Latitude",
        &format_coord(ch.latitude, opts.coordinate_precision),
    )?;
    write_xml_text_elem(
        w,
        "Longitude",
        &format_coord(ch.longitude, opts.coordinate_precision),
    )?;
    write_xml_text_elem(w, "Elevation", &format_coord(ch.elevation, 0))?;
    write_xml_text_elem(w, "Depth", &ch.depth.to_string())?;
    write_xml_text_elem(w, "Azimuth", &ch.azimuth.to_string())?;
    write_xml_text_elem(w, "Dip", &ch.dip.to_string())?;
    if let Some(wl) = ch.water_level {
        write_xml_text_elem(w, "WaterLevel", &wl.to_string())?;
    }
    for ty in &ch.types {
        write_xml_text_elem(w, "Type", ty)?;
    }
    write_xml_text_elem(w, "SampleRate", &ch.sample_rate.to_string())?;
    if let (Some(num), Some(den)) = (ch.sample_rate_num, ch.sample_rate_den) {
        w.write_event(Event::Start(BytesStart::new("SampleRateRatio")))?;
        write_xml_text_elem(w, "NumberSamples", &num.to_string())?;
        write_xml_text_elem(w, "NumberSeconds", &den.to_string())?;
        w.write_event(Event::End(BytesEnd::new("SampleRateRatio")))?;
    }
    if let Some(drift) = ch.clock_drift {
        write_xml_text_elem(w, "ClockDrift", &drift.to_string())?;
    }
    if let Some((cu_name, cu_desc)) = &ch.calibration_units {
        w.write_event(Event::Start(BytesStart::new("CalibrationUnits")))?;
        write_xml_text_elem(w, "Name", cu_name)?;
        if let Some(d) = cu_desc {
            write_xml_text_elem(w, "Description", d)?;
        }
        w.write_event(Event::End(BytesEnd::new("CalibrationUnits")))?;
    }
    if let Some(sensor) = &ch.sensor {
        write_equipment_xml(w, "Sensor", sensor)?;
    } else if !ch.sensor_description.is_empty() {
        w.write_event(Event::Start(BytesStart::new("Sensor")))?;
        write_xml_text_elem(w, "Description", &ch.sensor_description)?;
        w.write_event(Event::End(BytesEnd::new("Sensor")))?;
    }
    if let Some(preamp) = &ch.pre_amplifier {
        write_equipment_xml(w, "PreAmplifier", preamp)?;
    }
    if let Some(dl) = &ch.data_logger {
        write_equipment_xml(w, "DataLogger", dl)?;
    }
    for eq in &ch.equipment {
        write_equipment_xml(w, "Equipment", eq)?;
    }

    if opts.level == StationLevel::Response
        && let Some(blob_id) = ch.response_blob_id
        && let Some(resp_xml) = cache.response_blobs.get(blob_id as usize)
    {
        if opts.formatted {
            write_formatted_response_xml(w, resp_xml)?;
        } else {
            // Stream Tier 2 <Response> verbatim with zero extra allocation when compact.
            w.get_mut().write_all(resp_xml.as_bytes())?;
        }
    }

    w.write_event(Event::End(BytesEnd::new("Channel")))?;
    Ok(())
}

/// Stream a compact Tier 2 `<Response>` XML blob through the active indented `Writer` in O(1)
/// memory so `formatted=true` produces cleanly indented StationXML.
fn write_formatted_response_xml<W: Write>(
    w: &mut Writer<W>,
    resp_xml: &str,
) -> std::io::Result<()> {
    let mut reader = Reader::from_str(resp_xml);
    let mut text_buf = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                flush_formatted_text(w, &mut text_buf)?;
                w.write_event(Event::Start(e.into_owned()))?;
            }
            Ok(Event::Empty(e)) => {
                flush_formatted_text(w, &mut text_buf)?;
                w.write_event(Event::Empty(e.into_owned()))?;
            }
            Ok(Event::End(e)) => {
                flush_formatted_text(w, &mut text_buf)?;
                w.write_event(Event::End(e.into_owned()))?;
            }
            Ok(Event::Text(e)) => {
                text_buf.push_str(&e.xml10_content());
            }
            Ok(Event::CData(e)) => {
                text_buf.push_str(&e.xml10_content());
            }
            Ok(Event::GeneralRef(e)) => {
                if let Ok(Some(ch)) = e.resolve_char_ref() {
                    text_buf.push(ch);
                } else {
                    let name = e.xml10_content();
                    if let Some(resolved) = resolve_predefined_entity(&name) {
                        text_buf.push_str(resolved);
                    }
                }
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(err) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("failed to stream formatted <Response>: {err}"),
                ));
            }
        }
    }
    Ok(())
}

fn flush_formatted_text<W: Write>(w: &mut Writer<W>, text_buf: &mut String) -> std::io::Result<()> {
    let trimmed = text_buf.trim();
    if !trimmed.is_empty() {
        w.write_event(Event::Text(BytesText::new(trimmed)))?;
    }
    text_buf.clear();
    Ok(())
}

fn write_extent_only_availability<W: Write>(
    w: &mut Writer<W>,
    earliest_ns: i64,
    latest_ns: i64,
) -> std::io::Result<()> {
    w.write_event(Event::Start(BytesStart::new("DataAvailability")))?;
    let start_s = format_stationxml_time(earliest_ns);
    let end_s = format_stationxml_time(latest_ns);
    let mut ext = BytesStart::new("Extent");
    ext.push_attribute(("start", start_s.as_str()));
    ext.push_attribute(("end", end_s.as_str()));
    w.write_event(Event::Empty(ext))?;
    w.write_event(Event::End(BytesEnd::new("DataAvailability")))?;
    Ok(())
}

fn write_channel_availability_xml<W: Write>(
    w: &mut Writer<W>,
    avail: &ChannelAvailability,
) -> std::io::Result<()> {
    w.write_event(Event::Start(BytesStart::new("DataAvailability")))?;
    let ext_s = format_stationxml_time(avail.earliest_ns);
    let ext_e = format_stationxml_time(avail.latest_ns);
    let mut ext = BytesStart::new("Extent");
    ext.push_attribute(("start", ext_s.as_str()));
    ext.push_attribute(("end", ext_e.as_str()));
    w.write_event(Event::Empty(ext))?;

    for sp in &avail.spans {
        let s = format_stationxml_time(sp.start_ns);
        let e = format_stationxml_time(sp.end_ns);
        let segs = sp.number_segments.to_string();
        let mut el = BytesStart::new("Span");
        el.push_attribute(("start", s.as_str()));
        el.push_attribute(("end", e.as_str()));
        el.push_attribute(("numberSegments", segs.as_str()));
        el.push_attribute(("maximumTimeTear", "0"));
        w.write_event(Event::Empty(el))?;
    }

    w.write_event(Event::End(BytesEnd::new("DataAvailability")))?;
    Ok(())
}

fn write_comment_xml<W: Write>(w: &mut Writer<W>, c: &CommentEntry) -> std::io::Result<()> {
    let mut el = BytesStart::new("Comment");
    let id_s = c.id.map(|v| v.to_string());
    if let Some(id) = &id_s {
        el.push_attribute(("id", id.as_str()));
    }
    if let Some(subj) = &c.subject {
        el.push_attribute(("subject", subj.as_str()));
    }
    w.write_event(Event::Start(el))?;
    write_xml_text_elem(w, "Value", &c.value)?;
    if let Some(b) = c.begin_effective_ns {
        write_xml_text_elem(w, "BeginEffectiveTime", &format_stationxml_time(b))?;
    }
    if let Some(e) = c.end_effective_ns {
        write_xml_text_elem(w, "EndEffectiveTime", &format_stationxml_time(e))?;
    }
    for author in &c.authors {
        w.write_event(Event::Start(BytesStart::new("Author")))?;
        write_xml_text_elem(w, "Name", author)?;
        w.write_event(Event::End(BytesEnd::new("Author")))?;
    }
    w.write_event(Event::End(BytesEnd::new("Comment")))?;
    Ok(())
}

fn write_operator_xml<W: Write>(w: &mut Writer<W>, op: &OperatorEntry) -> std::io::Result<()> {
    w.write_event(Event::Start(BytesStart::new("Operator")))?;
    if !op.agency.is_empty() {
        write_xml_text_elem(w, "Agency", &op.agency)?;
    }
    for contact in &op.contacts {
        w.write_event(Event::Start(BytesStart::new("Contact")))?;
        write_xml_text_elem(w, "Name", contact)?;
        w.write_event(Event::End(BytesEnd::new("Contact")))?;
    }
    if let Some(web) = &op.website {
        write_xml_text_elem(w, "WebSite", web)?;
    }
    w.write_event(Event::End(BytesEnd::new("Operator")))?;
    Ok(())
}

fn write_equipment_xml<W: Write>(
    w: &mut Writer<W>,
    tag: &str,
    eq: &EquipmentEntry,
) -> std::io::Result<()> {
    let mut el = BytesStart::new(tag);
    if let Some(rid) = &eq.resource_id {
        el.push_attribute(("resourceId", rid.as_str()));
    }
    w.write_event(Event::Start(el))?;
    if let Some(t) = &eq.eq_type {
        write_xml_text_elem(w, "Type", t)?;
    }
    if let Some(d) = &eq.description {
        write_xml_text_elem(w, "Description", d)?;
    }
    if let Some(m) = &eq.manufacturer {
        write_xml_text_elem(w, "Manufacturer", m)?;
    }
    if let Some(v) = &eq.vendor {
        write_xml_text_elem(w, "Vendor", v)?;
    }
    if let Some(m) = &eq.model {
        write_xml_text_elem(w, "Model", m)?;
    }
    if let Some(s) = &eq.serial_number {
        write_xml_text_elem(w, "SerialNumber", s)?;
    }
    if let Some(inst) = eq.installation_date_ns {
        write_xml_text_elem(w, "InstallationDate", &format_stationxml_time(inst))?;
    }
    if let Some(rem) = eq.removal_date_ns {
        write_xml_text_elem(w, "RemovalDate", &format_stationxml_time(rem))?;
    }
    w.write_event(Event::End(BytesEnd::new(tag)))?;
    Ok(())
}

fn write_xml_text_elem<W: Write>(w: &mut Writer<W>, name: &str, text: &str) -> std::io::Result<()> {
    w.write_event(Event::Start(BytesStart::new(name)))?;
    w.write_event(Event::Text(BytesText::new(text)))?;
    w.write_event(Event::End(BytesEnd::new(name)))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::station::cache::RestrictedStatus;

    async fn collect_stream(mut rx: mpsc::Receiver<Result<Bytes, std::io::Error>>) -> Vec<u8> {
        let mut out = Vec::new();
        while let Some(chunk) = rx.recv().await {
            out.extend_from_slice(&chunk.unwrap());
        }
        out
    }

    fn base_opts(level: StationLevel, format: &str, formatted: bool) -> StationRenderOptions {
        StationRenderOptions {
            level,
            format: format.to_string(),
            formatted,
            include_availability: false,
            coordinate_precision: 6,
            agency_id: "TEST".to_string(),
            source: "SeedCrust".to_string(),
            module_uri: "http://localhost/fdsnws/station/1".to_string(),
            created_ns: 1_700_000_000_000_000_000,
        }
    }

    fn build_network_text_fixture(desc_len: usize) -> (Arc<StationCacheData>, Vec<MatchedNetwork>) {
        let net = NetworkEntry {
            code: "IU".to_string(),
            description: Some("A".repeat(desc_len)),
            start_ns: Some(1_000_000_000_000_000_000),
            end_ns: None,
            updated_ns: 1_700_000_000_000_000_000,
            restricted_status: RestrictedStatus::Open,
            source_id: Some("FDSN:IU".to_string()),
            ..NetworkEntry::default()
        };
        let mut data = StationCacheData::empty();
        data.networks.push(net);
        let matched = vec![MatchedNetwork {
            net_idx: 0,
            visible_total_stations: 1,
            availability_extent: None,
            stations: Vec::new(),
        }];
        (Arc::new(data), matched)
    }

    fn build_response_xml_fixture(
        channel_count: usize,
    ) -> (Arc<StationCacheData>, Vec<MatchedNetwork>) {
        let resp_xml = "<Response><InstrumentSensitivity><Value>1000</Value><Frequency>1</Frequency><InputUnits><Name>M/S</Name></InputUnits><OutputUnits><Name>COUNTS</Name></OutputUnits></InstrumentSensitivity></Response>".to_string();
        let mut data = StationCacheData::empty();
        data.response_blobs.push(resp_xml);

        let mut channels = Vec::with_capacity(channel_count);
        let mut matched_channels = Vec::with_capacity(channel_count);
        for i in 0..channel_count {
            let code = format!("BH{}", (b'A' + (i % 26) as u8) as char);
            let loc = format!("{:02}", i / 26);
            channels.push(ChannelEntry {
                network: "IU".to_string(),
                station: "ANMO".to_string(),
                location: loc.clone(),
                code: code.clone(),
                latitude: 34.94591,
                longitude: -106.4572,
                elevation: 1820.0,
                depth: 100.0,
                azimuth: 0.0,
                dip: -90.0,
                sample_rate: 20.0,
                sensor_description: "STS-1".to_string(),
                source_id: format!("FDSN:IU_ANMO_{loc}_{code}"),
                response_blob_id: Some(0),
                ..ChannelEntry::default()
            });
            matched_channels.push(MatchedChannel {
                chan_idx: i,
                availability: None,
            });
        }

        let sta = StationEntry {
            network: "IU".to_string(),
            code: "ANMO".to_string(),
            latitude: 34.94591,
            longitude: -106.4572,
            elevation: 1820.0,
            has_coordinates: true,
            site_name: "Albuquerque".to_string(),
            channels,
            ..StationEntry::default()
        };
        let net = NetworkEntry {
            code: "IU".to_string(),
            description: Some("GSN".to_string()),
            stations: vec![sta],
            ..NetworkEntry::default()
        };
        data.networks.push(net);
        let matched = vec![MatchedNetwork {
            net_idx: 0,
            visible_total_stations: 1,
            availability_extent: None,
            stations: vec![MatchedStation {
                sta_idx: 0,
                visible_total_channels: channel_count as u32,
                availability_extent: None,
                channels: matched_channels,
            }],
        }];
        (Arc::new(data), matched)
    }

    #[tokio::test]
    async fn render_or_stream_station_enforces_exact_64kib_boundary_and_text_parity() {
        let sem = Arc::new(Semaphore::new(4));
        let opts = base_opts(StationLevel::Network, "text", false);
        let (probe_cache, probe_matched) = build_network_text_fixture(0);
        let base_len = collect_stream(spawn_station_stream(
            probe_cache,
            probe_matched,
            opts.clone(),
            Arc::clone(&sem).try_acquire_owned().unwrap(),
        ))
        .await
        .len();

        let exact_under_desc = STATION_STREAM_CHUNK_BYTES - 1 - base_len;
        let (under_cache, under_matched) = build_network_text_fixture(exact_under_desc);
        let expected_under = collect_stream(spawn_station_stream(
            Arc::clone(&under_cache),
            under_matched.clone(),
            opts.clone(),
            Arc::clone(&sem).try_acquire_owned().unwrap(),
        ))
        .await;
        assert_eq!(expected_under.len(), STATION_STREAM_CHUNK_BYTES - 1);

        match render_or_stream_station(under_cache, under_matched, opts.clone(), &sem).unwrap() {
            StationRenderOutput::Buffered(bytes) => {
                assert_eq!(bytes.as_ref(), expected_under.as_slice());
            }
            StationRenderOutput::Streaming(_) | StationRenderOutput::Saturated => {
                panic!("expected Buffered for 65535-byte payload");
            }
        }

        let exact_at_desc = STATION_STREAM_CHUNK_BYTES - base_len;
        let (at_cache, at_matched) = build_network_text_fixture(exact_at_desc);
        let expected_at = collect_stream(spawn_station_stream(
            Arc::clone(&at_cache),
            at_matched.clone(),
            opts.clone(),
            Arc::clone(&sem).try_acquire_owned().unwrap(),
        ))
        .await;
        assert_eq!(expected_at.len(), STATION_STREAM_CHUNK_BYTES);

        match render_or_stream_station(at_cache, at_matched, opts, &sem).unwrap() {
            StationRenderOutput::Streaming(rx) => {
                let actual = collect_stream(rx).await;
                assert_eq!(actual, expected_at);
            }
            StationRenderOutput::Buffered(_) | StationRenderOutput::Saturated => {
                panic!("expected Streaming for 65536-byte payload");
            }
        }
    }

    #[tokio::test]
    async fn render_or_stream_station_matches_xml_stream_byte_for_byte() {
        let sem = Arc::new(Semaphore::new(4));
        for formatted in [false, true] {
            let opts = base_opts(StationLevel::Response, "xml", formatted);
            let (small_cache, small_matched) = build_response_xml_fixture(2);
            let expected_small = collect_stream(spawn_station_stream(
                Arc::clone(&small_cache),
                small_matched.clone(),
                opts.clone(),
                Arc::clone(&sem).try_acquire_owned().unwrap(),
            ))
            .await;
            assert!(expected_small.len() < STATION_STREAM_CHUNK_BYTES);

            match render_or_stream_station(small_cache, small_matched, opts.clone(), &sem).unwrap()
            {
                StationRenderOutput::Buffered(bytes) => {
                    assert_eq!(bytes.as_ref(), expected_small.as_slice());
                }
                StationRenderOutput::Streaming(_) | StationRenderOutput::Saturated => {
                    panic!("expected Buffered for small XML response (formatted={formatted})");
                }
            }

            let (large_cache, large_matched) = build_response_xml_fixture(200);
            let expected_large = collect_stream(spawn_station_stream(
                Arc::clone(&large_cache),
                large_matched.clone(),
                opts.clone(),
                Arc::clone(&sem).try_acquire_owned().unwrap(),
            ))
            .await;
            assert!(expected_large.len() >= STATION_STREAM_CHUNK_BYTES);

            match render_or_stream_station(large_cache, large_matched, opts, &sem).unwrap() {
                StationRenderOutput::Streaming(rx) => {
                    let actual = collect_stream(rx).await;
                    assert_eq!(actual, expected_large);
                }
                StationRenderOutput::Buffered(_) | StationRenderOutput::Saturated => {
                    panic!("expected Streaming for large XML response (formatted={formatted})");
                }
            }
        }
    }

    #[tokio::test]
    async fn render_or_stream_station_gates_only_overflow_and_releases_permit_on_finish_or_drop() {
        assert_eq!(STATION_STREAM_CHANNEL_CAPACITY, 4);

        let sem = Arc::new(tokio::sync::Semaphore::new(1));
        let held = Arc::clone(&sem).try_acquire_owned().unwrap();
        assert_eq!(sem.available_permits(), 0);

        // 1. Small (< 64 KiB) response never contends for a permit even when saturated.
        let opts_small = base_opts(StationLevel::Network, "text", false);
        let (small_cache, small_matched) = build_network_text_fixture(16);
        assert!(matches!(
            render_or_stream_station(small_cache, small_matched, opts_small, &sem).unwrap(),
            StationRenderOutput::Buffered(_)
        ));

        // 2. Overflowing response returns Saturated while permit is held (both xml and text).
        let opts_xml = base_opts(StationLevel::Response, "xml", false);
        let (large_cache, large_matched) = build_response_xml_fixture(200);
        assert!(matches!(
            render_or_stream_station(
                Arc::clone(&large_cache),
                large_matched.clone(),
                opts_xml.clone(),
                &sem
            )
            .unwrap(),
            StationRenderOutput::Saturated
        ));

        let opts_txt = base_opts(StationLevel::Network, "text", false);
        let (large_txt_cache, large_txt_matched) =
            build_network_text_fixture(STATION_STREAM_CHUNK_BYTES);
        assert!(matches!(
            render_or_stream_station(large_txt_cache, large_txt_matched, opts_txt, &sem).unwrap(),
            StationRenderOutput::Saturated
        ));

        // 3. Once permit is released, overflowing render acquires it and releases after stream completion.
        drop(held);
        assert_eq!(sem.available_permits(), 1);
        let rx = match render_or_stream_station(
            Arc::clone(&large_cache),
            large_matched.clone(),
            opts_xml.clone(),
            &sem,
        )
        .unwrap()
        {
            StationRenderOutput::Streaming(rx) => rx,
            _ => panic!("expected Streaming once permit is available"),
        };
        assert_eq!(sem.available_permits(), 0);
        let body = collect_stream(rx).await;
        assert!(body.len() >= STATION_STREAM_CHUNK_BYTES);
        tokio::task::yield_now().await;
        assert_eq!(sem.available_permits(), 1);

        // 4. Dropping the receiver early (client disconnect / BrokenPipe) releases the permit.
        let (huge_cache, huge_matched) = build_response_xml_fixture(1500);
        let rx_drop =
            match render_or_stream_station(huge_cache, huge_matched, opts_xml, &sem).unwrap() {
                StationRenderOutput::Streaming(rx) => rx,
                _ => panic!("expected Streaming for huge response"),
            };
        assert_eq!(sem.available_permits(), 0);
        drop(rx_drop);

        for _ in 0..100 {
            if sem.available_permits() == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(sem.available_permits(), 1);
    }
}
