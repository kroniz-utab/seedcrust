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
