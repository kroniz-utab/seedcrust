#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fmt::Write as _;
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::header::{
    ACCEPT_ENCODING, AUTHORIZATION, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_TYPE, ETAG,
    IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED,
};
use axum::http::{Method, Request, StatusCode};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use crust_fdsnws::config::{FdsnwsConfig, IndexConfig};
use crust_fdsnws::index::{
    AvailabilityIndexDriver, ResolvedArchiveRoot, SqlAvailabilityIndexDriver,
    reconcile_archive_root,
};
use crust_fdsnws::runtime::FdsnwsState;
use crust_fdsnws::server::{ListenerContext, build_router};
use crust_fdsnws::station::{StationCache, parse_inventory_bytes, spawn_station_cache_watcher};
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use http_body_util::BodyExt;
use tempfile::TempDir;
use tokio::sync::watch;
use tower::ServiceExt;

async fn read_body_bytes(body: Body) -> Vec<u8> {
    body.collect().await.unwrap().to_bytes().to_vec()
}

async fn read_body_string(body: Body) -> String {
    String::from_utf8(read_body_bytes(body).await).unwrap()
}

fn sign_hs256_jwt(secret: &str, sub: &str, stations: &[&str], exp_secs: u64) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let stations_json: Vec<String> = stations.iter().map(|s| format!("\"{s}\"")).collect();
    let payload_json = format!(
        r#"{{"sub":"{sub}","exp":{exp_secs},"stations":[{}]}}"#,
        stations_json.join(",")
    );
    let payload = URL_SAFE_NO_PAD.encode(payload_json.as_bytes());
    let signing_input = format!("{header}.{payload}");
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes());
    let sig = ring::hmac::sign(&key, signing_input.as_bytes());
    format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
}

const SAMPLE_STATIONXML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">
  <Source>TestNet</Source>
  <Created>2024-06-01T00:00:00Z</Created>
  <Network code="IU" startDate="1988-01-01T00:00:00Z" restrictedStatus="partial">
    <Description>Global Seismograph Network &amp; Partners</Description>
    <Station code="ANMO" startDate="1990-01-01T00:00:00Z" restrictedStatus="open">
      <Latitude>34.94591</Latitude>
      <Longitude>-106.4572</Longitude>
      <Elevation>1820.0</Elevation>
      <Site>
        <Name>Albuquerque &amp; NM, USA</Name>
        <Country>USA</Country>
      </Site>
      <WaterLevel>12.5</WaterLevel>
      <Comment id="1" subject="install">
        <Value>Borehole &amp; vault verified</Value>
      </Comment>
      <Equipment resourceId="eq:1">
        <Type>Vault</Type>
        <Manufacturer>Kinemetrics</Manufacturer>
        <Model>STS-1</Model>
      </Equipment>
      <CreationDate>2024-05-01T00:00:00Z</CreationDate>
      <Channel code="BHZ" locationCode="00" startDate="2010-01-01T00:00:00Z" restrictedStatus="open">
        <Latitude>34.94591</Latitude>
        <Longitude>-106.4572</Longitude>
        <Elevation>1820.0</Elevation>
        <Depth>100.0</Depth>
        <Azimuth>0.0</Azimuth>
        <Dip>-90.0</Dip>
        <SampleRate>20.0</SampleRate>
        <Sensor>
          <Description>Streckeisen STS-1V/VBB &amp; Q330</Description>
        </Sensor>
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
              <NormalizationFactor>3948.58</NormalizationFactor>
              <NormalizationFrequency>0.02</NormalizationFrequency>
              <Zero number="0"><Real>0</Real><Imaginary>0</Imaginary></Zero>
              <Zero number="1"><Real>0</Real><Imaginary>0</Imaginary></Zero>
              <Pole number="0"><Real>-0.01234</Real><Imaginary>0.01234</Imaginary></Pole>
              <Pole number="1"><Real>-0.01234</Real><Imaginary>-0.01234</Imaginary></Pole>
            </PolesZeros>
            <StageGain><Value>2400</Value><Frequency>0.02</Frequency></StageGain>
          </Stage>
        </Response>
      </Channel>
      <Channel code="BHN" locationCode="00" startDate="2010-01-01T00:00:00Z" restrictedStatus="open">
        <Latitude>34.94591</Latitude>
        <Longitude>-106.4572</Longitude>
        <Elevation>1820.0</Elevation>
        <Depth>100.0</Depth>
        <Azimuth>0.0</Azimuth>
        <Dip>0.0</Dip>
        <SampleRate>20.0</SampleRate>
        <Sensor>
          <Description>Streckeisen STS-1V/VBB &amp; Q330</Description>
        </Sensor>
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
              <NormalizationFactor>3948.58</NormalizationFactor>
              <NormalizationFrequency>0.02</NormalizationFrequency>
              <Zero number="0"><Real>0</Real><Imaginary>0</Imaginary></Zero>
              <Zero number="1"><Real>0</Real><Imaginary>0</Imaginary></Zero>
              <Pole number="0"><Real>-0.01234</Real><Imaginary>0.01234</Imaginary></Pole>
              <Pole number="1"><Real>-0.01234</Real><Imaginary>-0.01234</Imaginary></Pole>
            </PolesZeros>
            <StageGain><Value>2400</Value><Frequency>0.02</Frequency></StageGain>
          </Stage>
        </Response>
      </Channel>
      <Channel code="BHZ" locationCode="" startDate="1995-01-01T00:00:00Z" endDate="2005-01-01T00:00:00Z" restrictedStatus="open">
        <Latitude>34.94591</Latitude>
        <Longitude>-106.4572</Longitude>
        <Elevation>1820.0</Elevation>
        <Depth>100.0</Depth>
        <Azimuth>0.0</Azimuth>
        <Dip>-90.0</Dip>
        <SampleRate>20.0</SampleRate>
        <Sensor>
          <Description>Legacy STS-1</Description>
        </Sensor>
        <Response>
          <InstrumentSensitivity>
            <Value>1000000</Value>
            <Frequency>1.0</Frequency>
            <InputUnits><Name>M/S</Name></InputUnits>
            <OutputUnits><Name>COUNTS</Name></OutputUnits>
          </InstrumentSensitivity>
        </Response>
      </Channel>
    </Station>
    <Station code="FIJI" startDate="2000-01-01T00:00:00Z" restrictedStatus="open">
      <Latitude>-18.1</Latitude>
      <Longitude>178.4</Longitude>
      <Elevation>50.0</Elevation>
      <Site><Name>Suva, Fiji</Name></Site>
      <CreationDate>2020-01-01T00:00:00Z</CreationDate>
      <Channel code="BHZ" locationCode="00" startDate="2000-01-01T00:00:00Z" restrictedStatus="open">
        <Latitude>-18.1</Latitude>
        <Longitude>178.4</Longitude>
        <Elevation>50.0</Elevation>
        <Depth>0.0</Depth>
        <Azimuth>0.0</Azimuth>
        <Dip>-90.0</Dip>
        <SampleRate>20.0</SampleRate>
        <Sensor><Description>STS-2</Description></Sensor>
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
  <Network code="XX" startDate="2020-01-01T00:00:00Z" restrictedStatus="open">
    <Description>Restricted Auth Test Network</Description>
    <Station code="PRIV1" startDate="2020-01-01T00:00:00Z" restrictedStatus="open">
      <Latitude>40.0</Latitude>
      <Longitude>10.0</Longitude>
      <Elevation>200.0</Elevation>
      <Site><Name>Private 1</Name></Site>
      <CreationDate>2024-01-01T00:00:00Z</CreationDate>
      <Channel code="HHZ" locationCode="00" startDate="2020-01-01T00:00:00Z" restrictedStatus="open">
        <Latitude>40.0</Latitude>
        <Longitude>10.0</Longitude>
        <Elevation>200.0</Elevation>
        <Depth>0.0</Depth>
        <Azimuth>0.0</Azimuth>
        <Dip>-90.0</Dip>
        <SampleRate>100.0</SampleRate>
        <Sensor><Description>Trillium 120</Description></Sensor>
      </Channel>
    </Station>
    <Station code="PRIV2" startDate="2020-01-01T00:00:00Z" restrictedStatus="open">
      <Latitude>41.0</Latitude>
      <Longitude>11.0</Longitude>
      <Elevation>250.0</Elevation>
      <Site><Name>Private 2</Name></Site>
      <CreationDate>2024-01-01T00:00:00Z</CreationDate>
      <Channel code="HHZ" locationCode="00" startDate="2020-01-01T00:00:00Z" restrictedStatus="open">
        <Latitude>41.0</Latitude>
        <Longitude>11.0</Longitude>
        <Elevation>250.0</Elevation>
        <Depth>0.0</Depth>
        <Azimuth>0.0</Azimuth>
        <Dip>-90.0</Dip>
        <SampleRate>100.0</SampleRate>
        <Sensor><Description>Trillium 120</Description></Sensor>
      </Channel>
    </Station>
  </Network>
</FDSNStationXML>
"#;

const SAMPLE_SC3ML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<seiscomp xmlns="http://geofon.gfz-potsdam.de/ns/seiscomp3-schema/0.12" version="0.12">
  <Inventory>
    <sensor publicID="Sensor/STS2">
      <name>STS-2</name>
      <description>Streckeisen STS-2 &amp; Gen3</description>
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
          <stream code="BHE" sensor="Sensor/STS2" datalogger="Datalogger/Q330">
            <start>2010-01-01 00:00:00.0000</start>
            <depth>2.0</depth>
            <azimuth>90.0</azimuth>
            <dip>0.0</dip>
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

fn build_synthetic_dataless_seed() -> Vec<u8> {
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

#[test]
fn multi_format_parsing_dedup_and_rkyv_roundtrip() {
    let tmp = TempDir::new().unwrap();
    let inv_dir = tmp.path().join("etc/inventory");
    let cache_path = tmp.path().join("var/cache/crust-fdsnws/station-cache.rkyv");
    fs::create_dir_all(&inv_dir).unwrap();

    fs::write(inv_dir.join("01_stationxml.xml"), SAMPLE_STATIONXML).unwrap();
    fs::write(inv_dir.join("02_sc3ml.sc3ml"), SAMPLE_SC3ML).unwrap();
    fs::write(
        inv_dir.join("03_seed.dataless"),
        build_synthetic_dataless_seed(),
    )
    .unwrap();

    let cache = StationCache::load_or_build(&inv_dir, &cache_path).unwrap();
    assert!(cache_path.is_file());

    // Ensure no leftover temp files exist next to station-cache.rkyv
    let cache_dir_entries: Vec<_> = fs::read_dir(cache_path.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    assert_eq!(cache_dir_entries, vec!["station-cache.rkyv".to_string()]);

    let snap = cache.snapshot();
    // Networks: GE (SC3ML), GS (SEED), IU (StationXML), XX (StationXML) -> sorted alphabetically
    let net_codes: Vec<&str> = snap.networks.iter().map(|n| n.code.as_str()).collect();
    assert_eq!(net_codes, vec!["GE", "GS", "IU", "XX"]);

    // Verify &amp; entity decoding was preserved in StationXML and SC3ML
    let iu = snap.networks.iter().find(|n| n.code == "IU").unwrap();
    assert_eq!(
        iu.description.as_deref(),
        Some("Global Seismograph Network & Partners")
    );
    let anmo = iu.stations.iter().find(|s| s.code == "ANMO").unwrap();
    assert_eq!(anmo.site_name, "Albuquerque & NM, USA");
    assert_eq!(anmo.water_level, Some(12.5));
    assert_eq!(anmo.comments[0].value, "Borehole & vault verified");
    assert_eq!(anmo.equipment[0].model.as_deref(), Some("STS-1"));

    // Verify deterministic channel sorting: ("", BHZ, 1995) < ("00", BHN, 2010) < ("00", BHZ, 2010)
    let chan_keys: Vec<(&str, &str)> = anmo
        .channels
        .iter()
        .map(|c| (c.location.as_str(), c.code.as_str()))
        .collect();
    assert_eq!(chan_keys, vec![("", "BHZ"), ("00", "BHN"), ("00", "BHZ")]);
    assert_eq!(
        anmo.channels[1].sensor_description,
        "Streckeisen STS-1V/VBB & Q330"
    );
    assert_eq!(anmo.channels[1].source_id, "FDSN:IU_ANMO_00_B_H_N");

    // Tier-2 SHA-256 deduplication:
    // IU.ANMO.00.BHZ and IU.ANMO.00.BHN share identical <Response> -> same blob_id
    assert_eq!(
        anmo.channels[1].response_blob_id,
        anmo.channels[2].response_blob_id
    );
    assert!(anmo.channels[1].response_blob_id.is_some());

    // GE.BER.BHE and GE.BER.BHZ compiled from SC3ML share identical <Response> -> same blob_id
    let ge = snap.networks.iter().find(|n| n.code == "GE").unwrap();
    let ber = &ge.stations[0];
    assert_eq!(ber.channels.len(), 2);
    assert_eq!(
        ber.channels[0].response_blob_id,
        ber.channels[1].response_blob_id
    );
    let ge_blob = &snap.response_blobs[ber.channels[0].response_blob_id.unwrap() as usize];
    assert!(ge_blob.contains("<PolesZeros>"));
    assert!(ge_blob.contains("<FIR>"));
    assert!(ge_blob.contains("<Decimation>"));
    assert!(ge_blob.contains("<InstrumentSensitivity>"));

    // GS.TEST (Dataless SEED) compiled <Response> + 2500 sentinel endDate omitted
    let gs = snap.networks.iter().find(|n| n.code == "GS").unwrap();
    let test_sta = &gs.stations[0];
    assert_eq!(test_sta.code, "TEST");
    assert!(test_sta.end_ns.is_none());
    assert_eq!(test_sta.channels[0].scale, Some(600_000_000.0));
    assert_eq!(test_sta.channels[0].scale_freq, Some(1.0));
    assert_eq!(test_sta.channels[0].scale_units.as_deref(), Some("M/S"));
    let seed_blob = &snap.response_blobs[test_sta.channels[0].response_blob_id.unwrap() as usize];
    assert!(seed_blob.contains("<PolesZeros>"));
    assert!(seed_blob.contains("<FIR>"));

    // Total unique blobs: 4 (IU.ANMO.00.*, IU.ANMO..BHZ, GE.BER.*, GS.TEST.*) across 6 channels with responses
    assert_eq!(snap.response_blobs.len(), 4);

    // Reload from rkyv file on disk and verify exact equality
    let reloaded = StationCache::load_from_file(&cache_path).unwrap();
    assert_eq!(&*snap, &reloaded);

    // Also verify direct parse_inventory_bytes
    let parsed_xml = parse_inventory_bytes(None, SAMPLE_STATIONXML.as_bytes()).unwrap();
    assert_eq!(parsed_xml.networks.len(), 2);
}

#[tokio::test]
async fn notify_watcher_hot_reloads_station_cache_atomically() {
    let tmp = TempDir::new().unwrap();
    let inv_dir = tmp.path().join("etc/inventory");
    let cache_path = tmp.path().join("var/cache/crust-fdsnws/station-cache.rkyv");
    fs::create_dir_all(&inv_dir).unwrap();

    fs::write(inv_dir.join("base.xml"), SAMPLE_STATIONXML).unwrap();
    let cache = Arc::new(StationCache::load_or_build(&inv_dir, &cache_path).unwrap());

    let mut cfg = FdsnwsConfig::default();
    cfg.inventory.inventory_dir = inv_dir.to_string_lossy().to_string();
    cfg.inventory.cache_path = cache_path.to_string_lossy().to_string();
    let state = FdsnwsState::with_station_cache(cfg, Arc::clone(&cache)).unwrap();

    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = spawn_station_cache_watcher(
        "crust-fdsnws-test".to_string(),
        None,
        Arc::clone(&state),
        Arc::clone(&cache),
        reload_rx,
        shutdown_rx,
    );

    assert!(!cache.snapshot().networks.iter().any(|n| n.code == "GE"));

    // Allow the background notify watcher to complete initial directory watch registration.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Atomic temp write + rename into watched inventory_dir
    let tmp_sc3ml = inv_dir.join(".added.sc3ml.tmp");
    fs::write(&tmp_sc3ml, SAMPLE_SC3ML).unwrap();
    fs::rename(&tmp_sc3ml, inv_dir.join("added.sc3ml")).unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if cache.snapshot().networks.iter().any(|n| n.code == "GE") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for notify watcher to reload StationCache"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Also test explicit reload_tx trigger after deleting added.sc3ml
    fs::remove_file(inv_dir.join("added.sc3ml")).unwrap();
    let _ = reload_tx.send(1);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if !cache.snapshot().networks.iter().any(|n| n.code == "GE") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for reload_tx to rebuild StationCache"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = shutdown_tx.send(true);
    handle.await.unwrap();
}

async fn setup_station_app(
    mutate_cfg: impl FnOnce(&mut FdsnwsConfig),
) -> (axum::Router, Arc<StationCache>, Arc<FdsnwsState>) {
    let mut data = parse_inventory_bytes(None, SAMPLE_STATIONXML.as_bytes()).unwrap();
    let sc3 = parse_inventory_bytes(None, SAMPLE_SC3ML.as_bytes()).unwrap();
    let mut pool = crust_fdsnws::station::cache::ResponsePoolBuilder::new();
    let mut combined = crust_fdsnws::station::StationCacheData::empty();
    combined.merge_from(std::mem::take(&mut data), &mut pool);
    combined.merge_from(sc3, &mut pool);
    combined.response_blobs = pool.into_blobs();
    combined.normalize();

    let cache = Arc::new(StationCache::from_data(combined));
    let mut cfg = FdsnwsConfig::default();
    mutate_cfg(&mut cfg);
    let state = FdsnwsState::with_station_cache(cfg, Arc::clone(&cache)).unwrap();
    let app = build_router(Arc::clone(&state), ListenerContext::default());
    (app, cache, state)
}

#[tokio::test]
async fn station_levels_formats_precision_and_validation_errors() {
    let (app, _, _) = setup_station_app(|cfg| {
        cfg.inventory.coordinate_precision = 2;
    })
    .await;

    // 1. level=network format=xml
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?level=network&net=IU")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(CONTENT_TYPE).unwrap(),
        "application/xml; charset=utf-8"
    );
    assert!(resp.headers().get(LAST_MODIFIED).is_some());
    assert!(resp.headers().get(ETAG).is_some());
    let xml_net = read_body_string(resp.into_body()).await;
    assert!(xml_net.contains("schemaVersion=\"1.2\""));
    assert!(xml_net.contains("Global Seismograph Network &amp; Partners"));
    assert!(!xml_net.contains("<Station "));

    // 2. level=station (default) format=text with coordinate_precision=2
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(CONTENT_TYPE).unwrap(),
        "text/plain; charset=utf-8"
    );
    let text_sta = read_body_string(resp.into_body()).await;
    assert!(
        text_sta.starts_with(
            "#Network|Station|Latitude|Longitude|Elevation|SiteName|StartTime|EndTime\n"
        )
    );
    assert!(text_sta.contains("IU|ANMO|34.95|-106.46|1820|Albuquerque & NM, USA|"));

    // 3. level=channel format=text -> exact ScaleFrequency header (NOT ScaleFreq) + sorted rows
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO&level=channel&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let text_cha = read_body_string(resp.into_body()).await;
    let mut lines = text_cha.lines();
    let header = lines.next().unwrap();
    assert_eq!(
        header,
        "#Network|Station|Location|Channel|Latitude|Longitude|Elevation|Depth|Azimuth|Dip|SensorDescription|Scale|ScaleFrequency|ScaleUnits|SampleRate|StartTime|EndTime"
    );
    assert!(!header.contains("ScaleFreq|"));
    let row_lines: Vec<&str> = lines.collect();
    assert_eq!(row_lines.len(), 3);
    assert!(row_lines[0].starts_with("IU|ANMO||BHZ|"));
    assert!(row_lines[1].starts_with("IU|ANMO|00|BHN|"));
    assert!(row_lines[2].starts_with("IU|ANMO|00|BHZ|"));

    // 4. level=channel format=xml omits <Response>, level=response includes <Response> and sourceID
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO&loc=00&cha=BHZ&level=channel")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let xml_cha = read_body_string(resp.into_body()).await;
    assert!(xml_cha.contains("sourceID=\"FDSN:IU_ANMO_00_B_H_Z\""));
    assert!(!xml_cha.contains("<Response"));

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO&loc=00&cha=BHZ&level=response")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let xml_resp = read_body_string(resp.into_body()).await;
    assert!(xml_resp.contains("<Response>"));
    assert!(xml_resp.contains("<PolesZeros>"));
    assert!(xml_resp.contains("<NormalizationFactor>3948.58</NormalizationFactor>"));

    // 5. level=response + format=text -> 400 Bad Request
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?level=response&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // 6. POST epoch boundary parameters -> 400 Bad Request
    for param in ["startbefore", "startafter", "endbefore", "endafter"] {
        let body = format!("{param}=2020-01-01T00:00:00Z\nIU ANMO 00 BHZ 2010-01-01T00:00:00Z\n");
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/fdsnws/station/1/query")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    // 7. POST stream lines work across wildcards
    let post_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/station/1/query")
                .body(Body::from(
                    "level=channel\nformat=text\nGE BER -- BHZ 2015-01-01T00:00:00Z 2016-01-01T00:00:00Z\n",
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_resp.status(), StatusCode::OK);
    let post_txt = read_body_string(post_resp.into_body()).await;
    assert!(post_txt.contains("GE|BER||BHZ|"));
    assert!(!post_txt.contains("GE|BER||BHE|"));

    // 8. Strict updatedafter spelling (updateafter rejected with 400)
    let bad_spell = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?updateafter=2020-01-01T00:00:00Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_spell.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn station_geo_temporal_and_updatedafter_filtering() {
    let (app, _, _) = setup_station_app(|_| {}).await;

    // Antimeridian wrap: FIJI (lon=178.4) inside [170, -170]; ANMO (-106.45) and BER (5.33) outside
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?minlat=-30&maxlat=0&minlon=170&maxlon=-170&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let txt = read_body_string(resp.into_body()).await;
    assert!(txt.contains("IU|FIJI|"));
    assert!(!txt.contains("IU|ANMO|"));
    assert!(!txt.contains("GE|BER|"));

    // Radial Haversine: centered near Bergen (60.383, 5.332) within 1.0 deg
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?lat=60.0&lon=5.0&maxradius=1.0&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let txt = read_body_string(resp.into_body()).await;
    assert!(txt.contains("GE|BER|"));
    assert!(!txt.contains("IU|ANMO|"));

    // GET-only epoch boundaries:
    // ANMO channels: ("", BHZ) [1995..2005], ("00", BHN/BHZ) [2010..None]
    // endbefore=2006-01-01T00:00:00Z selects only closed 1995..2005 epoch
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO&level=channel&endbefore=2006-01-01T00:00:00Z&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let txt = read_body_string(resp.into_body()).await;
    assert!(txt.contains("IU|ANMO||BHZ|"));
    assert!(!txt.contains("IU|ANMO|00|BHZ|"));

    // startafter=2009-01-01 selects only 2010..None epochs
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO&level=channel&startafter=2009-01-01T00:00:00Z&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let txt = read_body_string(resp.into_body()).await;
    assert!(!txt.contains("IU|ANMO||BHZ|"));
    assert!(txt.contains("IU|ANMO|00|BHZ|"));

    // updatedafter=2024-04-01T00:00:00Z -> includes ANMO (2024-05-01) and excludes FIJI (2020-01-01)
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&updatedafter=2024-04-01T00:00:00Z&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let txt = read_body_string(resp.into_body()).await;
    assert!(txt.contains("IU|ANMO|"));
    assert!(!txt.contains("IU|FIJI|"));
}

#[tokio::test]
async fn station_includerestricted_auth_and_scope_filter() {
    let secret = "station-jwt-secret";
    let (app, _, state) = setup_station_app(|cfg| {
        cfg.auth.restricted_stations = vec!["XX.*".to_string()];
        cfg.auth.jwt_hs256_secret = secret.to_string();
    })
    .await;

    // 1. Default includerestricted=false -> omits SAMO (restrictedStatus="closed") and XX.* ([auth].restricted_stations)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let txt = read_body_string(resp.into_body()).await;
    assert!(txt.contains("IU|ANMO|"));
    assert!(txt.contains("GE|BER|"));
    assert!(!txt.contains("IU|SAMO|"));
    assert!(!txt.contains("XX|PRIV1|"));
    assert!(!txt.contains("XX|PRIV2|"));

    // 2. includerestricted=true anonymous -> reveals metadata-closed SAMO (not in [auth].restricted_stations),
    // still blocks XX.PRIV1/PRIV2
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?includerestricted=true&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let txt = read_body_string(resp.into_body()).await;
    assert!(txt.contains("IU|ANMO|"));
    assert!(txt.contains("IU|SAMO|"));
    assert!(!txt.contains("XX|PRIV1|"));
    assert!(!txt.contains("XX|PRIV2|"));

    // 3. includerestricted=true with JWT allowing XX.PRIV1 -> sees public OPEN stations + XX.PRIV1, NOT XX.PRIV2
    let token = sign_hs256_jwt(secret, "alice", &["XX.PRIV1"], 4_000_000_000);
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?includerestricted=true&format=text")
                .header(AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let txt = read_body_string(resp.into_body()).await;
    assert!(txt.contains("IU|ANMO|"));
    assert!(txt.contains("XX|PRIV1|"));
    assert!(!txt.contains("XX|PRIV2|"));

    // 4. ScopeFilter narrows visibility unconditionally even for authorized JWT
    state.update_visibility(|vis| {
        vis.set_scope(&["net:XX".to_string()]).unwrap();
    });
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?includerestricted=true&format=text")
                .header(AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let txt = read_body_string(resp.into_body()).await;
    assert!(txt.contains("XX|PRIV1|"));
    assert!(!txt.contains("IU|ANMO|"));
    assert!(!txt.contains("GE|BER|"));
}

#[tokio::test]
async fn conditional_304_vs_nodata_precedence_and_max_objects_413() {
    let (app, _, _) = setup_station_app(|cfg| {
        cfg.limits.station_max_objects = 3;
    })
    .await;

    // 1. station_max_objects=3 exceeded by 4 visible stations (ANMO, FIJI, BER, ... wait 3: ANMO, FIJI, BER -> use channel level which has 5)
    let resp_413 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?level=channel")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_413.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // 2. Initial 200 OK returns Last-Modified and ETag
    let resp_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_ok.status(), StatusCode::OK);
    let last_mod = resp_ok
        .headers()
        .get(LAST_MODIFIED)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let etag = resp_ok
        .headers()
        .get(ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    // 3. If-Modified-Since matching Last-Modified -> 304 Not Modified with zero Content-* headers (even with Accept-Encoding: gzip)
    let resp_304 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO")
                .header(IF_MODIFIED_SINCE, &last_mod)
                .header(ACCEPT_ENCODING, "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_304.status(), StatusCode::NOT_MODIFIED);
    assert!(resp_304.headers().get(CONTENT_TYPE).is_none());
    assert!(resp_304.headers().get(CONTENT_DISPOSITION).is_none());
    assert!(resp_304.headers().get(CONTENT_ENCODING).is_none());
    assert!(read_body_bytes(resp_304.into_body()).await.is_empty());

    // 4. If-None-Match also returns clean 304
    let resp_etag_304 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO")
                .header(IF_NONE_MATCH, &etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_etag_304.status(), StatusCode::NOT_MODIFIED);

    // 5. nodata=204 and nodata=404 take precedence over If-Modified-Since 304
    let resp_204 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=NOPE&If-Modified-Since=0")
                .header(IF_MODIFIED_SINCE, "Wed, 01 Jan 2099 00:00:00 GMT")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Wait: query param If-Modified-Since=0 would be invalid param; test with header only:
    assert_eq!(resp_204.status(), StatusCode::BAD_REQUEST);

    let resp_nodata_204 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=NOPE")
                .header(IF_MODIFIED_SINCE, "Wed, 01 Jan 2099 00:00:00 GMT")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_nodata_204.status(), StatusCode::NO_CONTENT);
    assert!(resp_nodata_204.headers().get(CONTENT_TYPE).is_none());

    let resp_nodata_404 = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=NOPE&nodata=404")
                .header(IF_MODIFIED_SINCE, "Wed, 01 Jan 2099 00:00:00 GMT")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_nodata_404.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn station_availability_join_matchtimeseries_and_includeavailability() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("availability.db");
    let archive_dir = tmp.path().join("archive");
    fs::create_dir_all(&archive_dir).unwrap();

    // Write miniSEED data ONLY for IU.ANMO.00.BHZ (NOT for BHN or FIJI)
    let sid = SourceId::from_nslc("IU", "ANMO", "00", "BHZ").unwrap();
    let start = NsTime::parse_str("2024-03-01T00:00:00Z").unwrap();
    let mut opts = PackOptions::new(sid, start, 20.0);
    opts.encoding = Encoding::Int32;
    opts.record_len = 512;
    let samples: Vec<i32> = (0..200).collect();
    let (recs, _) = pack_v2(&opts, SampleSlice::I32(&samples)).unwrap();
    let mseed_bytes: Vec<u8> = recs.into_iter().flatten().collect();

    let sds_dir = archive_dir.join("2024/IU/ANMO/BHZ.D");
    fs::create_dir_all(&sds_dir).unwrap();
    fs::write(sds_dir.join("IU.ANMO.00.BHZ.D.2024.061"), &mseed_bytes).unwrap();

    let index_cfg = IndexConfig {
        database_url: format!("sqlite://{}", db_path.display()),
        subindex_secs: 3600,
        sweep_interval_secs: 60,
        watch_enabled: false,
        read_pool_size: 4,
        ..IndexConfig::default()
    };
    let driver_impl = SqlAvailabilityIndexDriver::connect(&index_cfg, None)
        .await
        .unwrap();
    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(driver_impl);
    let root = ResolvedArchiveRoot {
        root_id: 0,
        name: "default".to_string(),
        layout: "sds".to_string(),
        root_path: archive_dir,
        template: String::new(),
    };
    reconcile_archive_root(&driver, &root, 3600).await.unwrap();

    let (app, _, state) = setup_station_app(|_| {}).await;
    state.set_availability_index(Some(driver));

    // 1. matchtimeseries=true filters out channels without overlapping spans
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&level=channel&matchtimeseries=true&starttime=2024-03-01T00:00:00Z&endtime=2024-03-01T01:00:00Z&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let txt = read_body_string(resp.into_body()).await;
    assert!(txt.contains("IU|ANMO|00|BHZ|"));
    assert!(!txt.contains("IU|ANMO|00|BHN|"));
    assert!(!txt.contains("IU|FIJI|"));

    // 2. matchtimeseries=true outside data window -> 204 No Content
    let resp_empty = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&level=channel&matchtimeseries=true&starttime=2024-04-01T00:00:00Z&endtime=2024-04-02T00:00:00Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_empty.status(), StatusCode::NO_CONTENT);

    // 3. includeavailability=true injects <DataAvailability><Extent .../><Span .../></DataAvailability>
    let resp_xml = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO&loc=00&cha=BHZ&level=channel&includeavailability=true&matchtimeseries=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_xml.status(), StatusCode::OK);
    let xml = read_body_string(resp_xml.into_body()).await;
    assert!(xml.contains("<DataAvailability>"));
    assert!(xml.contains("<Extent start=\"2024-03-01T00:00:00Z\""));
    assert!(xml.contains("<Span start=\"2024-03-01T00:00:00Z\""));
    assert!(xml.contains("numberSegments=\"1\""));
}

#[tokio::test]
async fn station_availability_join_serves_from_span_snapshot_without_sql() {
    use crust_fdsnws::index::{
        AvailabilitySpanCache, BoxFuture, IndexError, SpanQuery, SpanRecord,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct SpyDriver {
        inner: SqlAvailabilityIndexDriver,
        query_calls: AtomicUsize,
    }

    impl AvailabilityIndexDriver for SpyDriver {
        fn backend_name(&self) -> &'static str {
            self.inner.backend_name()
        }
        fn ensure_schema(&self) -> BoxFuture<'_, Result<(), IndexError>> {
            self.inner.ensure_schema()
        }
        fn list_files_for_root(
            &self,
            root_id: i64,
        ) -> BoxFuture<'_, Result<Vec<crust_fdsnws::index::ArchiveFileRecord>, IndexError>>
        {
            self.inner.list_files_for_root(root_id)
        }
        fn get_file_state(
            &self,
            root_id: i64,
            rel_path: &str,
        ) -> BoxFuture<'_, Result<Option<crust_fdsnws::index::FileIndexState>, IndexError>>
        {
            self.inner.get_file_state(root_id, rel_path)
        }
        fn replace_file_index(
            &self,
            file: crust_fdsnws::index::NewArchiveFile,
            sections: Vec<crust_fdsnws::index::NewSection>,
        ) -> BoxFuture<'_, Result<i64, IndexError>> {
            self.inner.replace_file_index(file, sections)
        }
        fn append_file_index(
            &self,
            update: crust_fdsnws::index::AppendFileUpdate,
        ) -> BoxFuture<'_, Result<(), IndexError>> {
            self.inner.append_file_index(update)
        }
        fn delete_file(&self, file_id: i64) -> BoxFuture<'_, Result<(), IndexError>> {
            self.inner.delete_file(file_id)
        }
        fn delete_files_under(
            &self,
            root_id: i64,
            rel_dir: &str,
        ) -> BoxFuture<'_, Result<u64, IndexError>> {
            self.inner.delete_files_under(root_id, rel_dir)
        }

        fn delete_files_not_in(
            &self,
            root_id: i64,
            present_rel_paths: &std::collections::HashSet<String>,
        ) -> BoxFuture<'_, Result<u64, IndexError>> {
            self.inner.delete_files_not_in(root_id, present_rel_paths)
        }
        fn delete_roots_not_in(
            &self,
            active_root_ids: &std::collections::HashSet<i64>,
        ) -> BoxFuture<'_, Result<u64, IndexError>> {
            self.inner.delete_roots_not_in(active_root_ids)
        }
        fn count_spans(&self) -> BoxFuture<'_, Result<u64, IndexError>> {
            self.inner.count_spans()
        }
        fn query_spans(
            &self,
            query: &SpanQuery,
        ) -> BoxFuture<'_, Result<Vec<SpanRecord>, IndexError>> {
            self.query_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.query_spans(query)
        }
        fn query_sections(
            &self,
            query: &SpanQuery,
        ) -> BoxFuture<'_, Result<Vec<crust_fdsnws::index::SectionWithFile>, IndexError>> {
            self.inner.query_sections(query)
        }
        fn checkpoint(&self) -> BoxFuture<'_, Result<(), IndexError>> {
            self.inner.checkpoint()
        }
    }

    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("archive");
    fs::create_dir_all(&archive_dir).unwrap();

    let sid = SourceId::from_nslc("IU", "ANMO", "00", "BHZ").unwrap();
    let start = NsTime::parse_str("2024-03-01T00:00:00Z").unwrap();
    let mut opts = PackOptions::new(sid, start, 20.0);
    opts.encoding = Encoding::Int32;
    opts.record_len = 512;
    let samples: Vec<i32> = (0..200).collect();
    let (recs, _) = pack_v2(&opts, SampleSlice::I32(&samples)).unwrap();
    let mseed_bytes: Vec<u8> = recs.into_iter().flatten().collect();

    let sds_dir = archive_dir.join("2024/IU/ANMO/BHZ.D");
    fs::create_dir_all(&sds_dir).unwrap();
    fs::write(sds_dir.join("IU.ANMO.00.BHZ.D.2024.061"), &mseed_bytes).unwrap();

    let driver_impl = SqlAvailabilityIndexDriver::connect_in_memory()
        .await
        .unwrap();
    let spy = Arc::new(SpyDriver {
        inner: driver_impl,
        query_calls: AtomicUsize::new(0),
    });
    let driver: Arc<dyn AvailabilityIndexDriver> = spy.clone();
    let root = ResolvedArchiveRoot {
        root_id: 0,
        name: "default".to_string(),
        layout: "sds".to_string(),
        root_path: archive_dir,
        template: String::new(),
    };
    reconcile_archive_root(&driver, &root, 3600).await.unwrap();

    let (app, _, state) = setup_station_app(|_| {}).await;
    let span_cache = Arc::new(AvailabilitySpanCache::new());
    span_cache
        .refresh(driver.as_ref(), &IndexConfig::default(), "crust-fdsnws")
        .await
        .unwrap();
    state.set_availability_index(Some(driver));
    state.set_span_cache(Some(Arc::clone(&span_cache)));

    let calls_before = spy.query_calls.load(Ordering::SeqCst);
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO&loc=00&cha=BHZ&level=channel&includeavailability=true&matchtimeseries=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let cached_xml = read_body_string(resp.into_body()).await;
    assert!(cached_xml.contains("<DataAvailability>"));
    assert_eq!(
        spy.query_calls.load(Ordering::SeqCst),
        calls_before,
        "station/1 availability join must read from Span Snapshot without SQL"
    );

    // Clearing Span Snapshot falls back transparently to SQL with identical availability output.
    span_cache.clear();
    let resp_sql = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO&loc=00&cha=BHZ&level=channel&includeavailability=true&matchtimeseries=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_sql.status(), StatusCode::OK);
    let sql_xml = read_body_string(resp_sql.into_body()).await;
    assert_eq!(spy.query_calls.load(Ordering::SeqCst), calls_before + 1);
    assert!(sql_xml.contains("<Extent start=\"2024-03-01T00:00:00Z\""));
    assert!(sql_xml.contains("<Span start=\"2024-03-01T00:00:00Z\""));
}

#[tokio::test]
async fn streaming_stationxml_exceeds_single_64kib_chunk_cleanly() {
    let mut xml = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">
  <Source>Bulk</Source>
  <Created>2024-01-01T00:00:00Z</Created>
  <Network code="BK" startDate="2020-01-01T00:00:00Z">
"#,
    );
    for i in 0..350 {
        let _ = write!(
            xml,
            r#"    <Station code="S{i:04}" startDate="2020-01-01T00:00:00Z">
      <Latitude>10.0</Latitude><Longitude>20.0</Longitude><Elevation>100.0</Elevation>
      <Site><Name>Bulk Station {i:04}</Name></Site>
      <Channel code="BHZ" locationCode="00" startDate="2020-01-01T00:00:00Z">
        <Latitude>10.0</Latitude><Longitude>20.0</Longitude><Elevation>100.0</Elevation>
        <Depth>0.0</Depth><Azimuth>0.0</Azimuth><Dip>-90.0</Dip><SampleRate>20.0</SampleRate>
        <Response><InstrumentSensitivity><Value>1000</Value><Frequency>1.0</Frequency><InputUnits><Name>M/S</Name></InputUnits><OutputUnits><Name>COUNTS</Name></OutputUnits></InstrumentSensitivity></Response>
      </Channel>
    </Station>
"#
        );
    }
    xml.push_str("  </Network>\n</FDSNStationXML>\n");

    let data = parse_inventory_bytes(None, xml.as_bytes()).unwrap();
    assert_eq!(data.response_blobs.len(), 1);
    let cache = Arc::new(StationCache::from_data(data));
    let state = FdsnwsState::with_station_cache(FdsnwsConfig::default(), cache).unwrap();
    let app = build_router(state, ListenerContext::default());

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?level=response")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = read_body_string(resp.into_body()).await;
    assert!(body.len() > 128 * 1024);
    assert!(body.contains("S0000"));
    assert!(body.contains("S0349"));
    assert!(body.ends_with("</FDSNStationXML>"));
}

#[test]
fn sc3ml_attributes_chains_iir_poly_fap_and_sample_to_second_conversion() {
    let sc3ml = r#"<?xml version="1.0" encoding="UTF-8"?>
<seiscomp xmlns="http://geofon.gfz.de/ns/seiscomp-schema/0.14" version="0.14">
  <Inventory>
    <sensor publicID="Sensor/Attr" name="AttrSensor" response="ResponsePAZ/Pre">
      <unit>M/S</unit>
    </sensor>
    <sensor publicID="Sensor/Poly" name="PolySensor" response="ResponsePoly/Baro">
      <unit>PA</unit>
    </sensor>
    <sensor publicID="Sensor/Fap" name="FapSensor" response="ResponseFAP/Tab">
      <unit>M/S</unit>
    </sensor>
    <datalogger publicID="Datalogger/Chain" name="ChainDL">
      <gain>1000.0</gain>
      <decimation sampleRateNumerator="50" sampleRateDenominator="1">
        <analogueFilterChain>ResponsePAZ/Analog</analogueFilterChain>
        <digitalFilterChain>ResponseIIR/IIR2 ResponseFIR/FIR4</digitalFilterChain>
      </decimation>
    </datalogger>
    <responsePAZ publicID="ResponsePAZ/Pre">
      <type>A</type>
      <gain>2.0</gain>
      <gainFrequency>1.0</gainFrequency>
      <normalizationFactor>1.0</normalizationFactor>
      <normalizationFrequency>1.0</normalizationFrequency>
      <zeros>(0,0)</zeros>
      <poles>(-1,0)</poles>
    </responsePAZ>
    <responsePAZ publicID="ResponsePAZ/Analog">
      <type>B</type>
      <gain>4.0</gain>
      <gainFrequency>1.0</gainFrequency>
      <normalizationFactor>1.0</normalizationFactor>
      <normalizationFrequency>1.0</normalizationFrequency>
      <zeros></zeros>
      <poles>(-10,0)</poles>
    </responsePAZ>
    <responseIIR publicID="ResponseIIR/IIR2">
      <type>D</type>
      <gain>1.0</gain>
      <gainFrequency>0.0</gainFrequency>
      <decimationFactor>2</decimationFactor>
      <delay>4.0</delay>
      <correction>2.0</correction>
      <numerators>0.5 0.5</numerators>
      <denominators>1.0 -0.2</denominators>
    </responseIIR>
    <responseFIR publicID="ResponseFIR/FIR4">
      <gain>1.0</gain>
      <gainFrequency>0.0</gainFrequency>
      <decimationFactor>4</decimationFactor>
      <delay>10.0</delay>
      <correction>4.0</correction>
      <symmetry>B</symmetry>
      <coefficients>0.25 0.5</coefficients>
    </responseFIR>
    <responsePolynomial publicID="ResponsePoly/Baro">
      <gain>1.0</gain>
      <gainFrequency>0.0</gainFrequency>
      <approximationType>M</approximationType>
      <frequencyLowerBound>0.01</frequencyLowerBound>
      <frequencyUpperBound>10.0</frequencyUpperBound>
      <approximationLowerBound>500.0</approximationLowerBound>
      <approximationUpperBound>1100.0</approximationUpperBound>
      <approximationError>0.1</approximationError>
      <coefficients>0.0 1.5 0.002</coefficients>
    </responsePolynomial>
    <responseFAP publicID="ResponseFAP/Tab">
      <gain>500.0</gain>
      <gainFrequency>1.0</gainFrequency>
      <tuples>(0.1,0.9,5.0) (1.0,1.0,0.0)</tuples>
    </responseFAP>
    <network code="SC">
      <station code="TST">
        <latitude>52.0</latitude>
        <longitude>13.0</longitude>
        <elevation>10.0</elevation>
        <sensorLocation code="00">
          <stream code="HHZ" sensor="Sensor/Attr" datalogger="Datalogger/Chain">
            <sampleRate>50</sampleRate>
            <depth>0.0</depth>
            <azimuth>0.0</azimuth>
            <dip>-90.0</dip>
          </stream>
          <stream code="LDO" sensor="Sensor/Poly">
            <sampleRate>1</sampleRate>
            <depth>0.0</depth>
            <azimuth>0.0</azimuth>
            <dip>0.0</dip>
          </stream>
          <stream code="BHZ" sensor="Sensor/Fap">
            <sampleRate>20</sampleRate>
            <depth>0.0</depth>
            <azimuth>0.0</azimuth>
            <dip>-90.0</dip>
          </stream>
        </sensorLocation>
      </station>
    </network>
  </Inventory>
</seiscomp>
"#;

    let data = parse_inventory_bytes(None, sc3ml.as_bytes()).unwrap();
    let sta = &data.networks[0].stations[0];

    // Channel HHZ: omitted sampleRateNumerator/Denominator -> matches decimation via sampleRate=50
    let hhz = sta.channels.iter().find(|c| c.code == "HHZ").unwrap();
    assert_eq!(hhz.sensor_description, "AttrSensor");
    assert_eq!(
        hhz.data_logger.as_ref().unwrap().description.as_deref(),
        Some("ChainDL")
    );
    let hhz_xml = &data.response_blobs[hhz.response_blob_id.unwrap() as usize];
    // Stage order: Stage 1 (sensor PAZ), Stage 2 (analogue PAZ), Stage 3 (digitizer Coefficients V->COUNTS),
    // Stage 4 (digital IIR factor 2 @ 400 Hz -> delay 4/400 = 0.01s), Stage 5 (digital FIR factor 4 @ 200 Hz -> delay 10/200 = 0.05s)
    let pos_analog = hhz_xml.find("<Stage number=\"2\"><PolesZeros>").unwrap();
    let pos_dig = hhz_xml
        .find("<Stage number=\"3\"><Coefficients><InputUnits><Name>V</Name></InputUnits><OutputUnits><Name>COUNTS</Name></OutputUnits><CfTransferFunctionType>DIGITAL</CfTransferFunctionType>")
        .unwrap();
    let pos_iir = hhz_xml.find("<Stage number=\"4\"><Coefficients>").unwrap();
    let pos_fir = hhz_xml.find("<Stage number=\"5\"><FIR>").unwrap();
    assert!(pos_analog < pos_dig && pos_dig < pos_iir && pos_iir < pos_fir);
    assert!(hhz_xml.contains("<InputSampleRate>400</InputSampleRate><Factor>2</Factor><Offset>0</Offset><Delay>0.01</Delay><Correction>0.005</Correction>"));
    assert!(hhz_xml.contains("<InputSampleRate>200</InputSampleRate><Factor>4</Factor><Offset>0</Offset><Delay>0.05</Delay><Correction>0.02</Correction>"));
    assert_eq!(hhz.scale, Some(8000.0)); // 2 * 4 * 1000 * 1 * 1

    // Channel LDO: responsePolynomial with 1-based <Coefficient number>
    let ldo = sta.channels.iter().find(|c| c.code == "LDO").unwrap();
    let ldo_xml = &data.response_blobs[ldo.response_blob_id.unwrap() as usize];
    assert!(ldo_xml.contains("<InstrumentPolynomial>"));
    assert!(ldo_xml.contains("<Coefficient number=\"1\">0</Coefficient>"));
    assert!(ldo_xml.contains("<Coefficient number=\"2\">1.5</Coefficient>"));
    assert!(ldo_xml.contains("<Coefficient number=\"3\">0.002</Coefficient>"));
    assert!(!ldo_xml.contains("<StageGain>"));

    // Channel BHZ: responseFAP -> <ResponseList>
    let bhz = sta.channels.iter().find(|c| c.code == "BHZ").unwrap();
    let bhz_xml = &data.response_blobs[bhz.response_blob_id.unwrap() as usize];
    assert!(bhz_xml.contains("<ResponseList>"));
    assert!(bhz_xml.contains("<ResponseListElement><Frequency>0.1</Frequency><Amplitude>0.9</Amplitude><Phase>5</Phase></ResponseListElement>"));
}

#[test]
fn seed_blockettes_031_042_054_055_060_062_and_continuations() {
    let b010 = make_seed_blockette(
        "010",
        "02.4081990,001,00:00:00.0000~2038,019,03:14:07.0000~2024,001~SeedCrust~TEST~",
    );
    let b031_sta = make_seed_blockette("031", "0001SStation comment via B031~000");
    let b031_cha = make_seed_blockette("031", "0002CChannel comment via B031~000");
    let b033 = make_seed_blockette("033", "001Wrong B033 Comment~");
    let b033_inst = make_seed_blockette("033", "002Broadband Sensor~");
    let b034_ms = make_seed_blockette("034", "001M/S~Velocity~");
    let b034_v = make_seed_blockette("034", "002V~Volts~");
    let b034_cnt = make_seed_blockette("034", "003COUNTS~Counts~");
    let b034_pa = make_seed_blockette("034", "004PA~Pascals~");

    // Dictionary blockettes 041-048 (including 042 polynomial)
    let b041 = make_seed_blockette(
        "041",
        "0001FIR_DICT~C0030030002+2.5000000E-01+5.0000000E-01",
    );
    let b042 = make_seed_blockette(
        "042",
        "0002POLY_DICT~P004003MH+0.00000E+00+1.00000E+01+5.00000E+02+1.10000E+03+1.00000E-01002+1.00000E+00+0.00000E+00+2.50000E+00+0.00000E+00",
    );
    let b043 = make_seed_blockette(
        "043",
        "0003PAZ_DICT~A001002+1.00000E+00+1.00000E+00001+0.00000E+00+0.00000E+00+0.00000E+00+0.00000E+00001-1.00000E+00+0.00000E+00+0.00000E+00+0.00000E+00",
    );
    let b044 = make_seed_blockette(
        "044",
        "0004IIR_DICT~D0030030001+5.00000E-01+0.00000E+000000",
    );
    let b045 = make_seed_blockette(
        "045",
        "0005LIST_DICT~0010020001+1.00000E+00+2.00000E+00+0.00000E+00+0.00000E+00+0.00000E+00",
    );
    let b047 = make_seed_blockette(
        "047",
        "0006DEC_DICT~ 40.0000000000200000+0.0000E+00+0.0000E+00",
    );
    let b048 = make_seed_blockette("048", "0007GAIN_DICT~+2.00000E+03+1.00000E+00");

    let b050 = make_seed_blockette(
        "050",
        "SD01 +50.000000+010.000000+0100.00001000SeedCity~0013210101995,001,00:00:00.0000~2500,365,23:59:59.0000~XX",
    );
    let b051 = make_seed_blockette(
        "051",
        "2000,001,00:00:00.0000~2500,365,23:59:59.0000~0001000000",
    );

    // Channel 1 (BHZ): uses B060 referencing 043, 048, 044, 045, 041, 047 + B059 comment
    let b052_bhz = make_seed_blockette(
        "052",
        "00BHZ0000002~001002+50.000000+010.000000+0100.0000.0000.0-90.000011220.00000000.000000000001CG~2000,001,00:00:00.0000~2500,365,23:59:59.0000~N",
    );
    let b059 = make_seed_blockette("059", "2000,001,00:00:00.0000~~0002000000");
    let b060_bhz = make_seed_blockette("060", "03010200030007020200040005030200010006");
    let b058_0 = make_seed_blockette("058", "00+4.00000E+03+1.00000E+0000");

    // Channel 2 (HHZ): inline 054, 055
    let b052_hhz = make_seed_blockette(
        "052",
        "00HHZ0000002~001002+50.000000+010.000000+0100.0000.0000.0-90.0000112100.0000000.000000000000CG~2000,001,00:00:00.0000~~N",
    );
    let b054 = make_seed_blockette("054", "D010020030001+1.00000E+00+0.00000E+000000");
    let b055 = make_seed_blockette(
        "055",
        "020010020001+5.00000E+00+1.20000E+00+0.00000E+00+1.50000E+01+0.00000E+00",
    );

    // Channel 3 (LDO): B060 referencing B042
    let b052_ldo = make_seed_blockette(
        "052",
        "00LDO0000002~004003+50.000000+010.000000+0100.0000.0000.0000.00001121.00000000.000000000000CG~2000,001,00:00:00.0000~~N",
    );
    let b060_ldo = make_seed_blockette("060", "0101010002");

    // Channel 4 (LDI): inline B062
    let b052_ldi = make_seed_blockette(
        "052",
        "00LDI0000002~004003+50.000000+010.000000+0100.0000.0000.0000.00001121.00000000.000000000000CG~2000,001,00:00:00.0000~~N",
    );
    let b062 = make_seed_blockette(
        "062",
        "P01004003MH+0.00000E+00+5.00000E+00+0.00000E+00+1.00000E+02+5.00000E-02002+3.00000E+00+0.00000E+00+4.00000E+00+0.00000E+00",
    );

    let rec_len = 256usize;
    let payload_cap = rec_len - 8;
    let pack_stream = |start_seq: usize, kind: char, content: &str| -> (Vec<u8>, usize) {
        let raw = content.as_bytes();
        let mut out = Vec::new();
        let mut seq = start_seq;
        let mut offset = 0usize;
        while offset < raw.len() {
            let cont = if offset == 0 { ' ' } else { '*' };
            let mut rec = vec![b' '; rec_len];
            let hdr = format!("{seq:06}{kind}{cont}");
            rec[..8].copy_from_slice(hdr.as_bytes());
            let take = payload_cap.min(raw.len() - offset);
            rec[8..8 + take].copy_from_slice(&raw[offset..offset + take]);
            out.extend_from_slice(&rec);
            offset += take;
            seq += 1;
        }
        (out, seq)
    };

    let mut vol = Vec::new();
    let (v_bytes, seq) = pack_stream(1, 'V', &b010);
    vol.extend_from_slice(&v_bytes);
    let abbr_content = format!(
        "{b031_sta}{b031_cha}{b033}{b033_inst}{b034_ms}{b034_v}{b034_cnt}{b034_pa}{b041}{b042}{b043}{b044}{b045}{b047}{b048}"
    );
    let (a_bytes, seq) = pack_stream(seq, 'A', &abbr_content);
    vol.extend_from_slice(&a_bytes);
    let sta_content = format!(
        "{b050}{b051}{b052_bhz}{b059}{b060_bhz}{b058_0}{b052_hhz}{b054}{b055}{b052_ldo}{b060_ldo}{b052_ldi}{b062}"
    );
    let (s_bytes, _) = pack_stream(seq, 'S', &sta_content);
    // Verify multi-record '*' continuation was actually exercised.
    assert!(s_bytes.len() > rec_len);
    vol.extend_from_slice(&s_bytes);

    let data = parse_inventory_bytes(None, &vol).unwrap();
    let sta = &data.networks[0].stations[0];
    assert_eq!(sta.comments.len(), 1);
    assert_eq!(sta.comments[0].value, "Station comment via B031");

    let bhz = sta.channels.iter().find(|c| c.code == "BHZ").unwrap();
    assert_eq!(bhz.comments[0].value, "Channel comment via B031");
    assert_eq!(bhz.sensor_description, "Broadband Sensor");
    let bhz_xml = &data.response_blobs[bhz.response_blob_id.unwrap() as usize];
    assert!(bhz_xml.contains("<PolesZeros>"));
    assert!(bhz_xml.contains("<Coefficients>"));
    assert!(bhz_xml.contains("<FIR>"));

    let hhz = sta.channels.iter().find(|c| c.code == "HHZ").unwrap();
    let hhz_xml = &data.response_blobs[hhz.response_blob_id.unwrap() as usize];
    assert!(hhz_xml.contains("<Coefficients>"));
    assert!(hhz_xml.contains("<ResponseList>"));

    let ldo = sta.channels.iter().find(|c| c.code == "LDO").unwrap();
    let ldo_xml = &data.response_blobs[ldo.response_blob_id.unwrap() as usize];
    assert!(ldo_xml.contains("<InstrumentPolynomial>"));
    assert!(ldo_xml.contains("<Coefficient number=\"1\">1</Coefficient>"));
    assert!(ldo_xml.contains("<Coefficient number=\"2\">2.5</Coefficient>"));

    let ldi = sta.channels.iter().find(|c| c.code == "LDI").unwrap();
    let ldi_xml = &data.response_blobs[ldi.response_blob_id.unwrap() as usize];
    assert!(ldi_xml.contains("<InstrumentPolynomial>"));
    assert!(ldi_xml.contains("<Coefficient number=\"1\">3</Coefficient>"));
    assert!(ldi_xml.contains("<Coefficient number=\"2\">4</Coefficient>"));
}

#[tokio::test]
async fn stationxml_10_xsd_order_precision_empty_tags_nocoord_and_formatted_response() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.0">
  <Source>CompatTest</Source>
  <Created>2024-06-01T00:00:00Z</Created>
  <Network code="ST" startDate="2020-01-01T00:00:00Z">
    <Description>CharRef &#x26; SelfClosing &#65;</Description>
    <Station code="FULL" startDate="2020-01-01T00:00:00Z">
      <Latitude>52.12345</Latitude>
      <Longitude>13.98765</Longitude>
      <Elevation>1820.345</Elevation>
      <Site><Name>Full Station</Name></Site>
      <Operator><Agency>AgencyFirstInInput</Agency></Operator>
      <Equipment resourceId="eq:vault"><Type>Vault</Type></Equipment>
      <Channel code="BHZ" locationCode="00" startDate="2020-01-01T00:00:00Z">
        <Latitude>52.12345</Latitude>
        <Longitude>13.98765</Longitude>
        <Elevation>1820.345</Elevation>
        <Depth>0.0</Depth><Azimuth>0.0</Azimuth><Dip>-90.0</Dip><SampleRate>20.0</SampleRate>
        <Sensor resourceId="sens:1"/>
        <DataLogger resourceId="dl:1"/>
        <Response>
          <InstrumentSensitivity>
            <Value>1000</Value><Frequency>1.0</Frequency>
            <InputUnits><Name>M/S</Name></InputUnits>
            <OutputUnits><Name/></OutputUnits>
          </InstrumentSensitivity>
        </Response>
      </Channel>
      <Channel code="BHN" locationCode="00" startDate="2020-01-01T00:00:00Z" restrictedStatus="closed">
        <Latitude>52.12345</Latitude><Longitude>13.98765</Longitude><Elevation>1820.345</Elevation>
        <Depth>0.0</Depth><Azimuth>0.0</Azimuth><Dip>0.0</Dip><SampleRate>20.0</SampleRate>
      </Channel>
    </Station>
    <Station code="NOCOORD" startDate="2020-01-01T00:00:00Z">
      <Site><Name>Coordinate-less Station</Name></Site>
      <Channel code="HHZ" locationCode="" startDate="2020-01-01T00:00:00Z">
        <Depth>0.0</Depth><Azimuth>0.0</Azimuth><Dip>-90.0</Dip><SampleRate>100.0</SampleRate>
      </Channel>
    </Station>
    <Station code="CLOSED" startDate="2020-01-01T00:00:00Z" restrictedStatus="closed">
      <Latitude>10.0</Latitude><Longitude>10.0</Longitude><Elevation>10.0</Elevation>
      <Site><Name>Closed Station</Name></Site>
    </Station>
  </Network>
  <Network code="EMPTY"/>
</FDSNStationXML>
"#;

    let data = parse_inventory_bytes(None, xml.as_bytes()).unwrap();
    assert_eq!(data.networks.len(), 2);
    let st = data.networks.iter().find(|n| n.code == "ST").unwrap();
    assert_eq!(st.description.as_deref(), Some("CharRef & SelfClosing A"));
    let full = st.stations.iter().find(|s| s.code == "FULL").unwrap();
    assert!(full.has_coordinates);
    let bhz = full.channels.iter().find(|c| c.code == "BHZ").unwrap();
    assert_eq!(
        bhz.sensor.as_ref().unwrap().resource_id.as_deref(),
        Some("sens:1")
    );
    assert_eq!(
        bhz.data_logger.as_ref().unwrap().resource_id.as_deref(),
        Some("dl:1")
    );
    let nocoord = st.stations.iter().find(|s| s.code == "NOCOORD").unwrap();
    assert!(!nocoord.has_coordinates);

    let cache = Arc::new(StationCache::from_data(data));
    let mut cfg = FdsnwsConfig::default();
    cfg.inventory.coordinate_precision = 2;
    let state = FdsnwsState::with_station_cache(cfg, cache).unwrap();
    let app = build_router(state, ListenerContext::default());

    // 1. Geo box filter skips NOCOORD instead of matching (0.0, 0.0)
    let geo_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?minlat=-90&maxlat=90&minlon=-180&maxlon=180&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let geo_txt = read_body_string(geo_resp.into_body()).await;
    assert!(geo_txt.contains("ST|FULL|52.12|13.99|1820.345|"));
    assert!(!geo_txt.contains("NOCOORD"));

    // 2. Radial filter skips NOCOORD even around (0, 0)
    let rad_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?lat=0&lon=0&maxradius=180&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let rad_txt = read_body_string(rad_resp.into_body()).await;
    assert!(!rad_txt.contains("NOCOORD"));

    // 3. formatted=true indents <Response>, <Equipment> precedes <Operator>, Elevation is unrounded,
    //    and TotalNumberStations=2 / TotalNumberChannels=1 omit hidden restricted counts
    let xml_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=ST&sta=FULL&level=response&formatted=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = read_body_string(xml_resp.into_body()).await;
    assert!(body.contains("<Latitude>52.12</Latitude>"));
    assert!(body.contains("<Longitude>13.99</Longitude>"));
    assert!(body.contains("<Elevation>1820.345</Elevation>"));
    assert!(body.contains("<TotalNumberStations>2</TotalNumberStations>"));
    assert!(body.contains("<TotalNumberChannels>1</TotalNumberChannels>"));
    let eq_pos = body.find("<Equipment resourceId=\"eq:vault\">").unwrap();
    let op_pos = body.find("<Operator>").unwrap();
    assert!(eq_pos < op_pos);
    assert!(body.contains("\n        <Response>\n          <InstrumentSensitivity>"));

    // 4. includerestricted=true exposes CLOSED station and BHN channel in totals
    let rest_resp = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=ST&sta=FULL&level=channel&includerestricted=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let rest_body = read_body_string(rest_resp.into_body()).await;
    assert!(rest_body.contains("<TotalNumberStations>3</TotalNumberStations>"));
    assert!(rest_body.contains("<TotalNumberChannels>2</TotalNumberChannels>"));
}

#[test]
fn disk_cache_invalidation_corrupt_skip_symlink_and_multifile_merge() {
    let tmp = TempDir::new().unwrap();
    let inv_dir = tmp.path().join("etc/inventory");
    let sub_dir = tmp.path().join("external");
    let cache_path = tmp.path().join("var/cache/crust-fdsnws/station-cache.rkyv");
    fs::create_dir_all(&inv_dir).unwrap();
    fs::create_dir_all(&sub_dir).unwrap();

    let net_a = r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">
  <Source>A</Source>
  <Network code="MF" startDate="2020-01-01T00:00:00Z" restrictedStatus="open">
    <TotalNumberStations>1</TotalNumberStations>
    <Comment id="1"><Value>From A</Value></Comment>
    <Station code="S1" startDate="2020-01-01T00:00:00Z" restrictedStatus="open">
      <Latitude>10.0</Latitude><Longitude>20.0</Longitude><Elevation>50.0</Elevation>
      <Site><Name>Station 1</Name></Site>
    </Station>
  </Network>
</FDSNStationXML>"#;
    let net_b = r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">
  <Source>B</Source>
  <Network code="MF" startDate="2020-01-01T00:00:00Z" restrictedStatus="closed">
    <TotalNumberStations>1</TotalNumberStations>
    <Comment id="2"><Value>From B</Value></Comment>
    <Station code="S2" startDate="2020-01-01T00:00:00Z" restrictedStatus="open">
      <Latitude>11.0</Latitude><Longitude>21.0</Longitude><Elevation>60.0</Elevation>
      <Site><Name>Station 2</Name></Site>
    </Station>
  </Network>
</FDSNStationXML>"#;

    let file_a = inv_dir.join("a.xml");
    let file_b_target = sub_dir.join("b.xml");
    let garbage = inv_dir.join("README.txt");
    fs::write(&file_a, net_a).unwrap();
    fs::write(&file_b_target, net_b).unwrap();
    fs::write(&garbage, b"not an inventory file").unwrap();

    // Direct parse on unrecognized file still fails with Err.
    assert!(parse_inventory_bytes(Some(&garbage), b"not an inventory file").is_err());

    // Symlink to regular file is followed; symlinked directory loop is skipped.
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&file_b_target, inv_dir.join("b_link.xml")).unwrap();
        std::os::unix::fs::symlink(&inv_dir, inv_dir.join("loop_dir")).unwrap();
    }
    #[cfg(not(unix))]
    {
        fs::write(inv_dir.join("b_link.xml"), net_b).unwrap();
    }

    let cache = StationCache::load_or_build(&inv_dir, &cache_path).unwrap();
    let snap = cache.snapshot();
    assert_eq!(snap.networks.len(), 1);
    let mf = &snap.networks[0];
    assert_eq!(mf.stations.len(), 2);
    assert_eq!(mf.total_number_stations, Some(2));
    assert_eq!(
        mf.restricted_status,
        crust_fdsnws::station::RestrictedStatus::Partial
    );
    assert_eq!(mf.comments.len(), 2);

    // 1. Corrupt cache file triggers rebuild
    fs::write(&cache_path, b"corrupt rkyv payload").unwrap();
    let rebuilt = StationCache::load_or_build(&inv_dir, &cache_path).unwrap();
    assert_eq!(rebuilt.snapshot().networks[0].stations.len(), 2);

    // 2. Schema-version mismatch triggers rebuild
    let mut old_data = (*rebuilt.snapshot()).clone();
    old_data.schema_version = 1;
    StationCache::save_atomic(&cache_path, &old_data).unwrap();
    assert!(StationCache::load_from_file(&cache_path).is_err());
    let rebuilt2 = StationCache::load_or_build(&inv_dir, &cache_path).unwrap();
    assert_eq!(
        rebuilt2.snapshot().schema_version,
        crust_fdsnws::station::STATION_CACHE_SCHEMA_VERSION
    );

    // 3. Adding a file with an OLDER mtime invalidates manifest and triggers rebuild
    let extra = inv_dir.join("c_old.xml");
    fs::write(
        &extra,
        r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">
  <Source>C</Source>
  <Network code="OL" startDate="2020-01-01T00:00:00Z">
    <Station code="OLD1" startDate="2020-01-01T00:00:00Z">
      <Latitude>1.0</Latitude><Longitude>2.0</Longitude><Elevation>3.0</Elevation>
      <Site><Name>Old</Name></Site>
    </Station>
  </Network>
</FDSNStationXML>"#,
    )
    .unwrap();
    let past = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
    fs::File::options()
        .write(true)
        .open(&extra)
        .unwrap()
        .set_modified(past)
        .unwrap();
    let rebuilt3 = StationCache::load_or_build(&inv_dir, &cache_path).unwrap();
    assert!(rebuilt3.snapshot().networks.iter().any(|n| n.code == "OL"));

    // 4. Deleting a file invalidates manifest and triggers rebuild
    fs::remove_file(&extra).unwrap();
    let rebuilt4 = StationCache::load_or_build(&inv_dir, &cache_path).unwrap();
    assert!(!rebuilt4.snapshot().networks.iter().any(|n| n.code == "OL"));
}

#[tokio::test]
async fn post_isolation_no_304_etag_variants_weak_inm_and_disabled_availability() {
    let (app, _, _) = setup_station_app(|_| {}).await;

    // 1. Multi-line POST cross-window isolation:
    // Line 1 rejects IU/ANMO at station level (ANMO starts 1990, query is 1980..1985),
    // Line 2 selects IU/FIJI (starts 2000, query is 2005..2006).
    // Line 1 must NOT resurrect at channel level, and Line 2 must NOT match ANMO.
    let post_body = "\
        level=channel\n\
        format=text\n\
        IU ANMO 00 BHZ 1980-01-01T00:00:00Z 1985-01-01T00:00:00Z\n\
        IU FIJI 00 BHZ 2005-01-01T00:00:00Z 2006-01-01T00:00:00Z\n";
    let post_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/station/1/query")
                .header(IF_NONE_MATCH, "*")
                .header(IF_MODIFIED_SINCE, "Wed, 01 Jan 2099 00:00:00 GMT")
                .body(Body::from(post_body))
                .unwrap(),
        )
        .await
        .unwrap();
    // 2. POST never returns 304 Not Modified
    assert_eq!(post_resp.status(), StatusCode::OK);
    let post_txt = read_body_string(post_resp.into_body()).await;
    assert!(post_txt.contains("IU|FIJI|00|BHZ|"));
    assert!(!post_txt.contains("IU|ANMO|"));

    // 3. ETag differentiates format, level, formatted, and query selection
    let get_etag = |uri: &str| {
        let app = app.clone();
        let uri = uri.to_string();
        async move {
            let r = app
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK);
            r.headers().get(ETAG).unwrap().to_str().unwrap().to_string()
        }
    };
    let e_xml_sta = get_etag("/fdsnws/station/1/query?net=IU&sta=ANMO").await;
    let e_txt_sta = get_etag("/fdsnws/station/1/query?net=IU&sta=ANMO&format=text").await;
    let e_xml_cha = get_etag("/fdsnws/station/1/query?net=IU&sta=ANMO&level=channel").await;
    let e_xml_fmt = get_etag("/fdsnws/station/1/query?net=IU&sta=ANMO&formatted=true").await;
    let e_xml_fiji = get_etag("/fdsnws/station/1/query?net=IU&sta=FIJI").await;
    assert_ne!(e_xml_sta, e_txt_sta);
    assert_ne!(e_xml_sta, e_xml_cha);
    assert_ne!(e_xml_sta, e_xml_fmt);
    assert_ne!(e_xml_sta, e_xml_fiji);

    // 4. Weak If-None-Match (W/"...") matches strong ETag -> 304 Not Modified
    let weak_resp = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&sta=ANMO")
                .header(IF_NONE_MATCH, format!("W/{e_xml_sta}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(weak_resp.status(), StatusCode::NOT_MODIFIED);

    // 5. services.availability=false rejects includeavailability=true and matchtimeseries=true with 400
    let (disabled_app, _, _) = setup_station_app(|cfg| {
        cfg.services.availability = false;
    })
    .await;
    for q in ["includeavailability=true", "matchtimeseries=true"] {
        let r = disabled_app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/fdsnws/station/1/query?{q}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn station_level_scoped_updatedafter_and_parent_includeavailability() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("avail.db");
    let archive_dir = tmp.path().join("archive");
    fs::create_dir_all(&archive_dir).unwrap();

    let sid = SourceId::from_nslc("IU", "ANMO", "00", "BHZ").unwrap();
    let start = NsTime::parse_str("2024-03-01T00:00:00Z").unwrap();
    let mut opts = PackOptions::new(sid, start, 20.0);
    opts.encoding = Encoding::Int32;
    opts.record_len = 512;
    let samples: Vec<i32> = (0..200).collect();
    let (recs, _) = pack_v2(&opts, SampleSlice::I32(&samples)).unwrap();
    let mseed_bytes: Vec<u8> = recs.into_iter().flatten().collect();

    let sds_dir = archive_dir.join("2024/IU/ANMO/BHZ.D");
    fs::create_dir_all(&sds_dir).unwrap();
    fs::write(sds_dir.join("IU.ANMO.00.BHZ.D.2024.061"), &mseed_bytes).unwrap();

    let index_cfg = IndexConfig {
        database_url: format!("sqlite://{}", db_path.display()),
        subindex_secs: 3600,
        sweep_interval_secs: 60,
        watch_enabled: false,
        read_pool_size: 4,
        ..IndexConfig::default()
    };
    let driver_impl = SqlAvailabilityIndexDriver::connect(&index_cfg, None)
        .await
        .unwrap();
    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(driver_impl);
    let root = ResolvedArchiveRoot {
        root_id: 0,
        name: "default".to_string(),
        layout: "sds".to_string(),
        root_path: archive_dir,
        template: String::new(),
    };
    reconcile_archive_root(&driver, &root, 3600).await.unwrap();

    // Build custom inventory where Network updated_ns >= Station updated_ns >= Channel updated_ns,
    // and test station-level updatedafter with an older channel still contributing availability.
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">
  <Source>Test</Source>
  <Created>2024-01-01T00:00:00Z</Created>
  <Network code="IU" startDate="1988-01-01T00:00:00Z">
    <Station code="ANMO" startDate="1990-01-01T00:00:00Z">
      <Latitude>34.95</Latitude><Longitude>-106.46</Longitude><Elevation>1820.0</Elevation>
      <Site><Name>Albuquerque</Name></Site>
      <CreationDate>2024-06-01T00:00:00Z</CreationDate>
      <Channel code="BHZ" locationCode="00" startDate="2010-01-01T00:00:00Z">
        <Latitude>34.95</Latitude><Longitude>-106.46</Longitude><Elevation>1820.0</Elevation>
        <Depth>100.0</Depth><Azimuth>0.0</Azimuth><Dip>-90.0</Dip><SampleRate>20.0</SampleRate>
      </Channel>
    </Station>
    <Station code="FIJI" startDate="2000-01-01T00:00:00Z">
      <Latitude>-18.1</Latitude><Longitude>178.4</Longitude><Elevation>50.0</Elevation>
      <Site><Name>Suva</Name></Site>
      <CreationDate>2020-01-01T00:00:00Z</CreationDate>
      <Channel code="BHZ" locationCode="00" startDate="2000-01-01T00:00:00Z">
        <Latitude>-18.1</Latitude><Longitude>178.4</Longitude><Elevation>50.0</Elevation>
        <Depth>0.0</Depth><Azimuth>0.0</Azimuth><Dip>-90.0</Dip><SampleRate>20.0</SampleRate>
      </Channel>
    </Station>
  </Network>
</FDSNStationXML>
"#;
    let mut data = parse_inventory_bytes(None, xml.as_bytes()).unwrap();
    // Simulate older channel updated_ns while station/network carry newer updated_ns.
    let old_ch_ns = NsTime::parse_str("2022-01-01T00:00:00Z")
        .unwrap()
        .as_nanos();
    data.networks[0].stations[0].channels[0].updated_ns = old_ch_ns;
    data.normalize();

    let cache = Arc::new(StationCache::from_data(data));
    let state = FdsnwsState::with_station_cache(FdsnwsConfig::default(), cache).unwrap();
    state.set_availability_index(Some(driver));
    let app = build_router(state, ListenerContext::default());

    // 1. level=network + includeavailability=true
    let net_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&level=network&includeavailability=true&updatedafter=2024-05-01T00:00:00Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(net_resp.status(), StatusCode::OK);
    let net_xml = read_body_string(net_resp.into_body()).await;
    assert!(net_xml.contains("<DataAvailability><Extent start=\"2024-03-01T00:00:00Z\""));

    // 2. level=station + updatedafter=2024-05-01 + includeavailability=true:
    //    ANMO passes station updatedafter and still aggregates BHZ availability despite BHZ updated_ns=2022.
    let sta_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&level=station&includeavailability=true&updatedafter=2024-05-01T00:00:00Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sta_resp.status(), StatusCode::OK);
    let sta_xml = read_body_string(sta_resp.into_body()).await;
    assert!(sta_xml.contains("code=\"ANMO\""));
    assert!(!sta_xml.contains("code=\"FIJI\""));
    assert!(sta_xml.contains("<DataAvailability><Extent start=\"2024-03-01T00:00:00Z\""));

    // 3. level=channel + updatedafter=2024-05-01: BHZ (2022) is filtered out -> 204
    let ch_resp = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/station/1/query?net=IU&level=channel&updatedafter=2024-05-01T00:00:00Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ch_resp.status(), StatusCode::NO_CONTENT);
}
