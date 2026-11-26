#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crust_auth::{DigestAlgorithm, DigestQop, compute_digest_ha1, compute_digest_response};
use crust_mseed::{
    Encoding, NsTime, PackOptions, SampleSlice, SourceId, Subseconds, TimeFormat,
    detect_record_len, pack_v2, parse_record,
};
use quick_xml::Reader;
use quick_xml::events::Event;
use reqwest::Client;
use reqwest::header::{
    AUTHORIZATION, CONTENT_DISPOSITION, CONTENT_TYPE, IF_MODIFIED_SINCE, IF_NONE_MATCH,
    LAST_MODIFIED, WWW_AUTHENTICATE,
};
use seedcrust_e2e::{
    ALL_PLUGINS, SupervisorGuard, WEBSERVICES_PLUGINS, alloc_free_port, build_temp_marketplace,
    collect_files_recursive, ensure_test_prerequisites, find_crustcomp_bin,
    find_seiscomp_fdsnws_test_data, make_ms2_at, read_proc_vmrss_kib, run_cmd, run_crustcomp,
    short_temp_dir, stationxml_payload, status_json, wait_plugins_healthy, wait_until_with_logs,
    workspace_root, write_fifo_record,
};
use serde_json::Value;

fn current_utc_secs() -> i64 {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(1_700_000_000);
    i64::try_from(secs).unwrap_or(1_700_000_000)
}

fn format_sds_rel_path(net: &str, sta: &str, loc: &str, cha: &str, t: NsTime) -> String {
    let seed_ord = t
        .format(TimeFormat::SeedOrdinal, Subseconds::None)
        .expect("format doy");
    let mut parts = seed_ord.split(',');
    let year = parts.next().expect("year");
    let doy = parts.next().expect("doy");
    format!("{year}/{net}/{sta}/{cha}.D/{net}.{sta}.{loc}.{cha}.D.{year}.{doy}")
}

fn validate_obspy_wadl(xml: &str) -> Vec<(String, String)> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);
    let mut saw_ns = false;
    let mut params = Vec::new();
    let mut active_param: Option<(String, bool)> = None;
    let mut in_doc = false;

    loop {
        match reader.read_event().expect("valid WADL xml") {
            Event::Start(e) => match e.name().as_ref() {
                "application" => {
                    for attr in e.attributes().filter_map(Result::ok) {
                        if attr.key.as_ref() == "xmlns"
                            && attr.value.as_ref() == "http://wadl.dev.java.net/2009/02"
                        {
                            saw_ns = true;
                        }
                    }
                }
                "param" => {
                    let mut name = None;
                    let mut xsd_type = None;
                    for attr in e.attributes().filter_map(Result::ok) {
                        let v = attr.value.into_owned();
                        match attr.key.as_ref() {
                            "name" => name = Some(v),
                            "type" => xsd_type = Some(v),
                            _ => {}
                        }
                    }
                    let name = name.expect("param name");
                    let xsd_type = xsd_type.expect("param xsd type");
                    assert!(
                        xsd_type.starts_with("xsd:"),
                        "param {name} must use xsd:* type, got {xsd_type}"
                    );
                    params.push((name.clone(), xsd_type));
                    active_param = Some((name, false));
                }
                "doc" if active_param.is_some() => in_doc = true,
                _ => {}
            },
            Event::Empty(e) => {
                assert_ne!(
                    e.name().as_ref(),
                    "param",
                    "ObsPy WADLParser requires non-empty <doc> inside every <param>"
                );
            }
            Event::Text(t) if in_doc => {
                if let Some((_, ref mut has_doc)) = active_param
                    && !t.as_ref().trim().is_empty()
                {
                    *has_doc = true;
                }
            }
            Event::End(e) => match e.name().as_ref() {
                "doc" => in_doc = false,
                "param" => {
                    let (name, has_doc) = active_param.take().expect("param close");
                    assert!(has_doc, "param '{name}' missing non-empty <doc>");
                }
                _ => {}
            },
            Event::Eof => break,
            _ => {}
        }
    }

    assert!(saw_ns, "WADL missing expected namespace");
    assert!(!params.is_empty(), "WADL had zero <param> entries");
    params
}

fn assert_zero_cdn_html(html: &str) {
    assert!(
        !html.contains("https://")
            && !html.contains("http://cdn")
            && !html.contains("<script src="),
        "UI HTML unexpectedly referenced external CDN or script src"
    );
}

fn parse_mseed_stream_records(mut bytes: &[u8]) -> Vec<(String, i64, u32, u8)> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        let (_ver, len) = detect_record_len(bytes).expect("detect_record_len");
        assert!(bytes.len() >= len, "truncated miniSEED record");
        let rec_bytes = &bytes[..len];
        let parsed = parse_record(rec_bytes).expect("parse_record");
        out.push((
            parsed.header.source_id.as_urn(),
            parsed.header.start_time.as_nanos(),
            parsed.header.sample_count,
            parsed.header.format_version,
        ));
        bytes = &bytes[len..];
    }
    out
}

fn parse_digest_challenge_field<'a>(header: &'a str, key: &str) -> Option<&'a str> {
    let prefix = format!("{key}=\"");
    let start = header.find(&prefix)? + prefix.len();
    let rest = &header[start..];
    let end = rest.find('"')?;
    Some(&rest[..end])
}

fn build_digest_header(
    challenge_header: &str,
    username: &str,
    password: &str,
    method: &str,
    uri: &str,
) -> String {
    let realm = parse_digest_challenge_field(challenge_header, "realm").unwrap_or("fdsnws");
    let nonce = parse_digest_challenge_field(challenge_header, "nonce").expect("nonce");
    let alg = if challenge_header.contains("SHA-256") {
        DigestAlgorithm::Sha256
    } else {
        DigestAlgorithm::Md5
    };
    let nc = "00000001";
    let cnonce = "0a4f113b";
    let qop = DigestQop {
        qop: "auth",
        nc,
        cnonce,
    };
    let ha1_hex = compute_digest_ha1(alg, username, realm, password);
    let resp = compute_digest_response(alg, &ha1_hex, method, uri, nonce, Some(qop));
    format!(
        "Digest username=\"{username}\", realm=\"{realm}\", nonce=\"{nonce}\", uri=\"{uri}\", qop=auth, nc={nc}, cnonce=\"{cnonce}\", response=\"{resp}\", algorithm={}",
        alg.as_rfc_str()
    )
}

fn sample_quakeml_v7_style() -> &'static str {
    r#"<?xml version="1.0" encoding="UTF-8"?>
<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2">
  <eventParameters publicID="smi:org.seedcrust/EventParameters">
    <event publicID="smi:org.gfz-potsdam.de/geofon/gfz2021meng">
      <description><text>Loyalty Islands Region</text><type>region name</type></description>
      <creationInfo><agencyID>GFZ</agencyID><creationTime>2021-06-23T05:45:26.54056Z</creationTime></creationInfo>
      <origin publicID="smi:org.gfz-potsdam.de/geofon/Origin/20210623065752.1">
        <time><value>2021-06-23T05:39:42.26Z</value></time>
        <longitude><value>171.769</value></longitude>
        <latitude><value>-22.619</value></latitude>
        <depth><value>30200</value></depth>
        <creationInfo><agencyID>GFZ</agencyID><creationTime>2021-06-23T06:57:52.157611Z</creationTime></creationInfo>
      </origin>
      <magnitude publicID="smi:org.gfz-potsdam.de/geofon/Magnitude/20210623070200.1">
        <mag><value>5.39</value></mag>
        <type>Mw</type>
        <creationInfo><agencyID>GFZ</agencyID><creationTime>2021-06-23T07:02:00.092143Z</creationTime></creationInfo>
      </magnitude>
      <preferredOriginID>smi:org.gfz-potsdam.de/geofon/Origin/20210623065752.1</preferredOriginID>
      <preferredMagnitudeID>smi:org.gfz-potsdam.de/geofon/Magnitude/20210623070200.1</preferredMagnitudeID>
      <type>earthquake</type>
    </event>
    <event publicID="smi:org.gfz-potsdam.de/geofon/gfz2021jtmw">
      <description><text>Southern East Pacific Rise</text><type>region name</type></description>
      <creationInfo><agencyID>GFZ</agencyID><creationTime>2021-05-19T18:02:39.515659Z</creationTime></creationInfo>
      <origin publicID="smi:org.gfz-potsdam.de/geofon/Origin/20210519184903.1">
        <time><value>2021-05-19T17:54:36.232216Z</value></time>
        <longitude><value>-110.2756348</value></longitude>
        <latitude><value>-36.6749115</value></latitude>
        <depth><value>10000</value></depth>
        <creationInfo><agencyID>GFZ</agencyID><creationTime>2021-05-19T18:49:03.568603Z</creationTime></creationInfo>
      </origin>
      <magnitude publicID="smi:org.gfz-potsdam.de/geofon/Magnitude/20210519191535.1">
        <mag><value>5.491027531</value></mag>
        <type>Mw</type>
        <creationInfo><agencyID>GFZ</agencyID><creationTime>2021-05-19T19:15:35.241457Z</creationTime></creationInfo>
      </magnitude>
      <preferredOriginID>smi:org.gfz-potsdam.de/geofon/Origin/20210519184903.1</preferredOriginID>
      <preferredMagnitudeID>smi:org.gfz-potsdam.de/geofon/Magnitude/20210519191535.1</preferredMagnitudeID>
      <type>earthquake</type>
    </event>
    <event publicID="smi:org.gfz-potsdam.de/geofon/rs2019qsodmc">
      <description><text>Solomon Islands</text><type>region name</type></description>
      <creationInfo><agencyID>gempa</agencyID><author>scevent@mars</author><creationTime>2019-08-25T17:36:07.108647Z</creationTime></creationInfo>
      <origin publicID="smi:org.gfz-potsdam.de/geofon/Origin/20190826002935.1">
        <time><value>2019-08-25T17:28:52.37413Z</value></time>
        <longitude><value>159.243103</value></longitude>
        <latitude><value>-7.916882038</value></latitude>
        <depth><value>63714.57291</value></depth>
        <creationInfo><agencyID>gempa</agencyID><author>scolv@user</author><creationTime>2019-08-26T00:29:35.184417Z</creationTime></creationInfo>
      </origin>
      <magnitude publicID="smi:org.gfz-potsdam.de/geofon/Magnitude/20190826002948.1">
        <mag><value>5.283150143</value></mag>
        <type>M</type>
        <creationInfo><agencyID>gempa</agencyID><author>scmag@mars</author><creationTime>2019-08-26T00:29:48.972817Z</creationTime></creationInfo>
      </magnitude>
      <preferredOriginID>smi:org.gfz-potsdam.de/geofon/Origin/20190826002935.1</preferredOriginID>
      <preferredMagnitudeID>smi:org.gfz-potsdam.de/geofon/Magnitude/20190826002948.1</preferredMagnitudeID>
      <type>earthquake</type>
    </event>
    <event publicID="smi:org.gfz-potsdam.de/geofon/rs2019qtevor">
      <description><text>Tarapaca, Chile</text><type>region name</type></description>
      <creationInfo><agencyID>gempa</agencyID><author>scevent@mars</author><creationTime>2019-08-26T01:53:28.821501Z</creationTime></creationInfo>
      <origin publicID="smi:org.gfz-potsdam.de/geofon/Origin/20190826015403.1">
        <time><value>2019-08-26T01:52:33.931644Z</value></time>
        <longitude><value>-69.32772827</value></longitude>
        <latitude><value>-19.6568737</value></latitude>
        <depth><value>95146.85822</value></depth>
        <creationInfo><agencyID>gempa</agencyID><author>scanloc_CX</author><creationTime>2019-08-26T01:54:03.595853Z</creationTime></creationInfo>
      </origin>
      <magnitude publicID="smi:org.gfz-potsdam.de/geofon/Magnitude/20190826015407.1">
        <mag><value>2.532054686</value></mag>
        <type>M</type>
        <creationInfo><agencyID>gempa</agencyID><author>scmag@mars</author><creationTime>2019-08-26T01:54:07.442864Z</creationTime></creationInfo>
      </magnitude>
      <preferredOriginID>smi:org.gfz-potsdam.de/geofon/Origin/20190826015403.1</preferredOriginID>
      <preferredMagnitudeID>smi:org.gfz-potsdam.de/geofon/Magnitude/20190826015407.1</preferredMagnitudeID>
      <type>other event</type>
    </event>
  </eventParameters>
</q:quakeml>
"#
}

fn build_v7_stationxml_payload() -> &'static str {
    r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.2">
  <Network code="AM" startDate="2016-01-01T00:00:00Z" restrictedStatus="open">
    <Description>RASPBERRY SHAKE NETWORK</Description>
    <Station code="R0F05" startDate="2019-03-02T09:25:47.846Z" restrictedStatus="closed">
      <Latitude>52.412345</Latitude>
      <Longitude>13.019123</Longitude>
      <Elevation>42.0</Elevation>
      <Site><Name>Raspberry Shake Citizen Science Station</Name></Site>
      <Channel code="SHZ" startDate="2019-03-02T09:25:47.846Z" restrictedStatus="closed" locationCode="00">
        <Latitude>52.412345</Latitude>
        <Longitude>13.019123</Longitude>
        <Elevation>42.0</Elevation>
        <Depth>0.0</Depth>
        <Azimuth>0.0</Azimuth>
        <Dip>-90.0</Dip>
        <SampleRate>50.0</SampleRate>
        <Response>
          <InstrumentSensitivity>
            <Value>469087000</Value>
            <Frequency>5</Frequency>
            <InputUnits><Name>M/S</Name></InputUnits>
            <OutputUnits><Name>COUNTS</Name></OutputUnits>
          </InstrumentSensitivity>
        </Response>
      </Channel>
    </Station>
    <Station code="R187C" startDate="2019-08-02T17:37:01.521Z" endDate="2019-08-02T18:55:29.097Z" restrictedStatus="open">
      <Latitude>52.3347</Latitude>
      <Longitude>12.9852</Longitude>
      <Elevation>37.0</Elevation>
      <Site><Name>Raspberry Shake Citizen Science Station</Name></Site>
      <Channel code="EHZ" startDate="2019-08-02T17:37:01.521Z" endDate="2019-08-02T18:55:29.097Z" restrictedStatus="open" locationCode="00">
        <Latitude>52.3347</Latitude>
        <Longitude>12.9852</Longitude>
        <Elevation>37.0</Elevation>
        <SampleRate>100.0</SampleRate>
      </Channel>
      <Channel code="HDF" startDate="2019-08-02T17:37:01.521Z" endDate="2019-08-02T18:55:29.097Z" restrictedStatus="open" locationCode="00">
        <Latitude>52.3347</Latitude>
        <Longitude>12.9852</Longitude>
        <Elevation>37.0</Elevation>
        <SampleRate>100.0</SampleRate>
      </Channel>
    </Station>
  </Network>
  <Network code="DK" startDate="1980-01-01T00:00:00Z" restrictedStatus="open">
    <Description>Danish National Seismic Network</Description>
    <Station code="OVD" startDate="2015-10-09T00:00:00Z" restrictedStatus="open">
      <Latitude>57.317</Latitude>
      <Longitude>10.206</Longitude>
      <Elevation>10.0</Elevation>
      <Site><Name>Station Oster Vra, Denmark</Name></Site>
      <Channel code="HHZ" startDate="2015-10-09T00:00:00Z" restrictedStatus="open" locationCode="">
        <Latitude>57.317</Latitude>
        <Longitude>10.206</Longitude>
        <Elevation>10.0</Elevation>
        <SampleRate>100.0</SampleRate>
      </Channel>
    </Station>
  </Network>
</FDSNStationXML>
"#
}

#[test]
fn webservices_bundle_standalone_lifecycle_reload_and_scope_e2e() {
    let Some((crustcomp, ws)) = ensure_test_prerequisites(&ALL_PLUGINS) else {
        return;
    };

    let tmp = short_temp_dir("sc-ws-").expect("tempdir");
    let mkt_dir = tmp.path().join("mkt");
    let root = tmp.path().join("root");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, false).expect("build temp marketplace");

    run_crustcomp(&crustcomp, &root, &["init"]).expect("init");
    let inv_dir = root.join("etc/inventory");
    fs::create_dir_all(&inv_dir).expect("inv dir");
    fs::write(inv_dir.join("stations.xml"), stationxml_payload(false)).expect("stations.xml");
    run_crustcomp(&crustcomp, &root, &["inventory", "sync"]).expect("inv sync");

    run_crustcomp(
        &crustcomp,
        &root,
        &[
            "marketplace",
            "add",
            "seedcrust",
            &mkt_dir.to_string_lossy(),
        ],
    )
    .expect("marketplace add");
    run_crustcomp(
        &crustcomp,
        &root,
        &["plugin", "install", "--bundle", "webservices@seedcrust"],
    )
    .expect("install webservices bundle");

    // Confirm standalone installation without acquisition plugins.
    let list_out = run_crustcomp(&crustcomp, &root, &["plugin", "list"]).expect("plugin list");
    let list_txt = String::from_utf8_lossy(&list_out.stdout);
    assert!(list_txt.lines().any(|l| l.starts_with("crust-fdsnws ")));
    assert!(!root.join("plugins/seedcrust").exists());
    assert!(!root.join("plugins/crustarc").exists());
    assert!(!root.join("plugins/crust-watcher").exists());

    // Populate offline SDS archive and QuakeML catalog before starting crust-fdsnws.
    let t_iu = NsTime::from_ymd_hms_ns(2024, 6, 15, 12, 0, 1, 0).expect("t_iu");
    let t_xx = NsTime::from_ymd_hms_ns(2024, 6, 15, 12, 0, 2, 0).expect("t_xx");
    let archive_root = root.join("var/data/archive");
    let iu_path = archive_root.join(format_sds_rel_path("IU", "ANMO", "00", "BHZ", t_iu));
    let xx_path = archive_root.join(format_sds_rel_path("XX", "TEST", "00", "BHZ", t_xx));
    fs::create_dir_all(iu_path.parent().expect("iu parent")).expect("mkdir iu");
    fs::create_dir_all(xx_path.parent().expect("xx parent")).expect("mkdir xx");
    fs::write(
        &iu_path,
        make_ms2_at("IU", "ANMO", "00", "BHZ", t_iu, 100.0, &[10, 11, 12, 13]).expect("ms2 iu"),
    )
    .expect("write iu sds");
    fs::write(
        &xx_path,
        make_ms2_at("XX", "TEST", "00", "BHZ", t_xx, 100.0, &[20, 21, 22, 23]).expect("ms2 xx"),
    )
    .expect("write xx sds");

    let quakeml_dir = root.join("var/data/crust-fdsnws/quakeml");
    fs::create_dir_all(&quakeml_dir).expect("mkdir quakeml");
    fs::write(quakeml_dir.join("catalog.xml"), sample_quakeml_v7_style()).expect("write quakeml");

    let http_port = alloc_free_port().expect("http port");
    let base_url = format!("http://127.0.0.1:{http_port}");
    let write_fdsnws_cfg = |prometheus_enabled: bool| {
        fs::write(
            root.join("etc/plugins/crust-fdsnws.toml"),
            format!(
                r#"[http]
enabled = true
bind = "127.0.0.1:{http_port}"

[realtime]
enabled = false

[index]
sweep_interval_secs = 1
watch_enabled = true

[events]
sweep_interval_secs = 1
watch_enabled = true

[metrics]
prometheus_enabled = {prometheus_enabled}
"#
            ),
        )
        .expect("write crust-fdsnws.toml");
    };
    write_fdsnws_cfg(false);

    run_crustcomp(&crustcomp, &root, &["enable", "crust-fdsnws"]).expect("enable");
    let _guard = SupervisorGuard {
        crustcomp: crustcomp.clone(),
        root: root.clone(),
    };
    run_crustcomp(&crustcomp, &root, &["start"]).expect("start");
    wait_plugins_healthy(&crustcomp, &root, &WEBSERVICES_PLUGINS, 2).expect("healthy");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio rt");
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("reqwest client");

    rt.block_on(async {
        // Health, OpenAPI, UI, and disabled /metrics
        let health: Value = client
            .get(format!("{base_url}/healthz"))
            .send()
            .await
            .expect("healthz")
            .json()
            .await
            .expect("healthz json");
        assert_eq!(health["status"].as_str(), Some("ok"));
        assert_eq!(health["plugin"].as_str(), Some("crust-fdsnws"));
        assert_eq!(health["services"]["dataselect"].as_bool(), Some(true));
        assert_eq!(health["services"]["station"].as_bool(), Some(true));
        assert_eq!(health["services"]["event"].as_bool(), Some(true));
        assert_eq!(health["services"]["availability"].as_bool(), Some(true));

        let metrics_off = client
            .get(format!("{base_url}/metrics"))
            .send()
            .await
            .expect("metrics off");
        assert_eq!(metrics_off.status(), 404);

        let openapi: Value = client
            .get(format!("{base_url}/openapi.json"))
            .send()
            .await
            .expect("openapi")
            .json()
            .await
            .expect("openapi json");
        assert!(openapi["paths"]["/fdsnws/dataselect/1/query"].is_object());
        assert!(openapi["paths"]["/fdsnws/station/1/query"].is_object());
        assert!(openapi["paths"]["/fdsnws/event/1/query"].is_object());
        assert!(openapi["paths"]["/fdsnws/availability/1/query"].is_object());

        for ui_path in [
            "/",
            "/fdsnws/dataselect/1/builder",
            "/fdsnws/station/1/builder",
            "/fdsnws/event/1/builder",
            "/fdsnws/availability/1/builder",
        ] {
            let resp = client
                .get(format!("{base_url}{ui_path}"))
                .send()
                .await
                .expect("ui get");
            assert_eq!(resp.status(), 200, "UI path {ui_path}");
            let html = resp.text().await.expect("ui html");
            assert_zero_cdn_html(&html);
        }

        // Versions and ObsPy-hardened WADLs for all 4 services
        for (svc, expected_ver) in [
            ("dataselect", "1.1.0"),
            ("station", "1.1.0"),
            ("event", "1.2.0"),
            ("availability", "1.0.0"),
        ] {
            let ver = client
                .get(format!("{base_url}/fdsnws/{svc}/1/version"))
                .send()
                .await
                .expect("version")
                .text()
                .await
                .expect("version text");
            assert_eq!(ver.trim(), expected_ver);

            let wadl = client
                .get(format!("{base_url}/fdsnws/{svc}/1/application.wadl"))
                .send()
                .await
                .expect("wadl")
                .text()
                .await
                .expect("wadl text");
            validate_obspy_wadl(&wadl);
        }

        // Station query
        let sta_txt = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?format=text&level=station"
            ))
            .send()
            .await
            .expect("station text")
            .text()
            .await
            .expect("station text body");
        assert!(sta_txt.contains("IU|ANMO|"));
        assert!(sta_txt.contains("XX|TEST|"));

        // Event query (wait for background QuakeML ingest)
        let ev_deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let resp = client
                .get(format!("{base_url}/fdsnws/event/1/query?format=text"))
                .send()
                .await
                .expect("event text");
            if resp.status() == 200 {
                let body = resp.text().await.expect("event body");
                if body.contains("gfz2021meng") && body.contains("rs2019qsodmc") {
                    break;
                }
            }
            assert!(
                Instant::now() < ev_deadline,
                "timed out waiting for event ingestion"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // Availability query (wait for background AvailabilityIndexDriver)
        let av_deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let resp = client
                .get(format!("{base_url}/fdsnws/availability/1/query"))
                .send()
                .await
                .expect("availability query");
            if resp.status() == 200 {
                let body = resp.text().await.expect("availability body");
                if body.contains("IU")
                    && body.contains("ANMO")
                    && body.contains("XX")
                    && body.contains("TEST")
                {
                    break;
                }
            }
            assert!(
                Instant::now() < av_deadline,
                "timed out waiting for availability index"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // Dataselect query
        let ds_resp = client
            .get(format!(
                "{base_url}/fdsnws/dataselect/1/query?net=IU&sta=ANMO&cha=BHZ"
            ))
            .send()
            .await
            .expect("dataselect get");
        assert_eq!(ds_resp.status(), 200);
        let ds_bytes = ds_resp.bytes().await.expect("ds bytes");
        let parsed = parse_mseed_stream_records(&ds_bytes);
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].0, "FDSN:IU_ANMO_00_B_H_Z");
    });

    // Live reload: update inventory (add ZZ.EXTRA) + enable Prometheus /metrics
    fs::write(inv_dir.join("stations.xml"), stationxml_payload(true)).expect("update stations.xml");
    run_crustcomp(&crustcomp, &root, &["inventory", "sync"]).expect("inv sync reload");
    write_fdsnws_cfg(true);
    let reload_out = run_crustcomp(&crustcomp, &root, &["reload", "--json"]).expect("reload");
    let reload_json: Value = serde_json::from_slice(&reload_out.stdout).expect("reload json");
    let reloaded = reload_json["reloaded"].as_array().expect("reloaded array");
    assert_eq!(reloaded.len(), 1);
    assert_eq!(reloaded[0]["ok"].as_bool(), Some(true));
    assert_eq!(reloaded[0]["inventory"]["stations"].as_u64(), Some(3));

    rt.block_on(async {
        let m_resp = client
            .get(format!("{base_url}/metrics"))
            .send()
            .await
            .expect("metrics on");
        assert_eq!(m_resp.status(), 200);
        let m_body = m_resp.text().await.expect("metrics text");
        assert!(m_body.contains("crust_fdsnws_requests_total"));

        let inv_deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let body = client
                .get(format!(
                    "{base_url}/fdsnws/station/1/query?format=text&level=station"
                ))
                .send()
                .await
                .expect("station reload")
                .text()
                .await
                .expect("station reload body");
            if body.contains("ZZ|EXTRA|") {
                break;
            }
            assert!(
                Instant::now() < inv_deadline,
                "timed out waiting for StationCache live reload ZZ.EXTRA"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // Apply SetScope `net:IU` and verify enforcement across station, availability, and dataselect
        run_crustcomp(
            &crustcomp,
            &root,
            &["plugin", "set-scope", "crust-fdsnws", "net:IU"],
        )
        .expect("set-scope");

        let vis_out = run_crustcomp(
            &crustcomp,
            &root,
            &["plugin", "visible-stations", "crust-fdsnws", "--json"],
        )
        .expect("visible-stations");
        let vis_json: Value = serde_json::from_slice(&vis_out.stdout).expect("vis json");
        assert_eq!(vis_json["visible_stations"], serde_json::json!(["IU.ANMO"]));

        let sta_iu = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?format=text&sta=ANMO"
            ))
            .send()
            .await
            .expect("sta iu");
        assert_eq!(sta_iu.status(), 200);
        let sta_xx = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?format=text&sta=TEST"
            ))
            .send()
            .await
            .expect("sta xx");
        assert_eq!(sta_xx.status(), 204);

        let av_xx = client
            .get(format!("{base_url}/fdsnws/availability/1/query?sta=TEST"))
            .send()
            .await
            .expect("av xx");
        assert_eq!(av_xx.status(), 204);

        let ds_xx = client
            .get(format!("{base_url}/fdsnws/dataselect/1/query?sta=TEST"))
            .send()
            .await
            .expect("ds xx");
        assert_eq!(ds_xx.status(), 204);

        // Clear scope -> XX.TEST visible again
        run_crustcomp(&crustcomp, &root, &["plugin", "set-scope", "crust-fdsnws"])
            .expect("clear scope");
        let sta_xx_restored = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?format=text&sta=TEST"
            ))
            .send()
            .await
            .expect("sta xx restored");
        assert_eq!(sta_xx_restored.status(), 200);
    });

    run_crustcomp(&crustcomp, &root, &["stop"]).expect("stop");
    let stopped = status_json(&crustcomp, &root).expect("status stopped");
    assert_eq!(stopped["daemon_running"].as_bool(), Some(false));
}

#[test]
fn full_bundle_colocated_stitching_and_availability_e2e() {
    let Some((crustcomp, ws)) = ensure_test_prerequisites(&ALL_PLUGINS) else {
        return;
    };

    let tmp = short_temp_dir("sc-full-").expect("tempdir");
    let mkt_dir = tmp.path().join("mkt");
    let root = tmp.path().join("root");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, false).expect("build temp marketplace");

    run_crustcomp(&crustcomp, &root, &["init"]).expect("init");
    let inv_dir = root.join("etc/inventory");
    fs::create_dir_all(&inv_dir).expect("inv dir");
    fs::write(inv_dir.join("stations.xml"), stationxml_payload(false)).expect("stations.xml");
    run_crustcomp(&crustcomp, &root, &["inventory", "sync"]).expect("inv sync");

    run_crustcomp(
        &crustcomp,
        &root,
        &[
            "marketplace",
            "add",
            "seedcrust",
            &mkt_dir.to_string_lossy(),
        ],
    )
    .expect("marketplace add");
    run_crustcomp(
        &crustcomp,
        &root,
        &["plugin", "install", "--bundle", "full@seedcrust"],
    )
    .expect("install full bundle");

    let sl_port = alloc_free_port().expect("sl port");
    let watcher_port = alloc_free_port().expect("watcher port");
    let fdsnws_port = alloc_free_port().expect("fdsnws port");
    let fifo_path = root.join("var/run/ingest.fifo");
    let shm_path = root.join("var/run/seedcrust-waveforms.shm");

    fs::write(
        root.join("etc/plugins/seedcrust.toml"),
        format!(
            r#"[server]
bind_addr = "127.0.0.1"
port = {sl_port}

[ringbuffer]
size_bytes = 524288
flush_interval_ms = 50

[shm]
enabled = true
slot_count = 256
slot_data_capacity = 4352

[[drivers.mseedfifo]]
name = "fifo_in"
enabled = true
fifo_path = "{}"
create_fifo = true
reopen_on_eof = true
"#,
            fifo_path.display()
        ),
    )
    .expect("seedcrust.toml");

    fs::write(
        root.join("etc/plugins/crustarc.toml"),
        format!(
            r#"source = "shm"
shm_path = "{}"
seedlink_url = "slink://127.0.0.1:{sl_port}"
state_file = "var/data/crustarc/crustarc.state"
state_format = "v2"
state_interval = 1
buffer_blocks = 0

[[archives]]
layout = "sds"
path = "var/data/archive"
"#,
            shm_path.display()
        ),
    )
    .expect("crustarc.toml");

    fs::write(
        root.join("etc/plugins/crust-watcher.toml"),
        format!(
            r#"[http]
bind = "127.0.0.1:{watcher_port}"

[polling]
interval_secs = 1
persist_interval_secs = 1

[[targets]]
name = "local"
endpoint = "auto"
shm_path = "{}"
seedlink_url = "slink://127.0.0.1:{sl_port}"
stations = ["*"]
live_stream = true
"#,
            shm_path.display()
        ),
    )
    .expect("crust-watcher.toml");

    fs::write(
        root.join("etc/plugins/crust-fdsnws.toml"),
        format!(
            r#"[http]
enabled = true
bind = "127.0.0.1:{fdsnws_port}"

[[archives]]
name = "default"
layout = "sds"
path = "var/data/archive"

[index]
sweep_interval_secs = 1
watch_enabled = true

[realtime]
enabled = true
source = "auto"
shm_path = "{}"
seedlink_url = "slink://127.0.0.1:{sl_port}"
hot_cache_secs = 300
realtime_gap_secs = 0
"#,
            shm_path.display()
        ),
    )
    .expect("crust-fdsnws.toml");

    run_crustcomp(
        &crustcomp,
        &root,
        &[
            "enable",
            "seedcrust",
            "crustarc",
            "crust-watcher",
            "crust-fdsnws",
        ],
    )
    .expect("enable full");
    let _guard = SupervisorGuard {
        crustcomp: crustcomp.clone(),
        root: root.clone(),
    };
    run_crustcomp(&crustcomp, &root, &["start", "seedcrust"]).expect("start seedcrust");
    wait_plugins_healthy(&crustcomp, &root, &["seedcrust"], 2).expect("seedcrust healthy");
    run_crustcomp(
        &crustcomp,
        &root,
        &["start", "crustarc", "crust-watcher", "crust-fdsnws"],
    )
    .expect("start consumers");
    wait_plugins_healthy(&crustcomp, &root, &ALL_PLUGINS, 2).expect("all 4 healthy");

    let now_secs = current_utc_secs();
    let t1 = NsTime((now_secs - 40) * 1_000_000_000);
    let t2 = NsTime((now_secs - 30) * 1_000_000_000);
    let t3 = NsTime((now_secs - 10) * 1_000_000_000);

    let rec1 =
        make_ms2_at("IU", "ANMO", "00", "BHZ", t1, 100.0, &[101, 102, 103, 104]).expect("r1");
    let rec2 =
        make_ms2_at("IU", "ANMO", "00", "BHZ", t2, 100.0, &[201, 202, 203, 204]).expect("r2");
    let rec3 =
        make_ms2_at("IU", "ANMO", "00", "BHZ", t3, 100.0, &[301, 302, 303, 304]).expect("r3");

    // Feed rec1 and rec2 into seedcrust -> crustarc archives to SDS -> crust-fdsnws indexes them.
    write_fifo_record(&fifo_path, &rec1).expect("fifo r1");
    write_fifo_record(&fifo_path, &rec2).expect("fifo r2");

    let archive_root = root.join("var/data/archive");
    wait_until_with_logs(
        Duration::from_secs(10),
        "crustarc SDS archive for IU.ANMO",
        &[&root],
        || {
            let mut files = Vec::new();
            collect_files_recursive(&archive_root, &mut files);
            files
                .iter()
                .any(|p| p.to_string_lossy().contains("IU.ANMO.00.BHZ.D"))
        },
    )
    .expect("wait sds");

    let base_url = format!("http://127.0.0.1:{fdsnws_port}");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio rt");
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client");

    rt.block_on(async {
        // Wait for AvailabilityIndexDriver + station includeavailability=true
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let av_resp = client
                .get(format!(
                    "{base_url}/fdsnws/availability/1/query?net=IU&sta=ANMO&cha=BHZ&mergegaps=30"
                ))
                .send()
                .await
                .expect("av query");
            let sta_resp = client
                .get(format!(
                    "{base_url}/fdsnws/station/1/query?net=IU&sta=ANMO&level=channel&includeavailability=true"
                ))
                .send()
                .await
                .expect("station includeavailability");
            if av_resp.status() == 200 && sta_resp.status() == 200 {
                let av_txt = av_resp.text().await.expect("av txt");
                let sta_xml = sta_resp.text().await.expect("sta xml");
                if av_txt.contains("IU")
                    && av_txt.contains("ANMO")
                    && sta_xml.contains("<DataAvailability>")
                    && sta_xml.contains("<Extent ")
                {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for availability index & station includeavailability=true"
            );
            tokio::time::sleep(Duration::from_millis(150)).await;
        }

        // Stop crustarc so rec3 lives solely in seedcrust + HotWaveformCache (cold+hot stitching).
        run_crustcomp(&crustcomp, &root, &["stop", "crustarc"]).expect("stop crustarc");
        thread::sleep(Duration::from_millis(200));

        // Re-inject overlapping rec2 + new hot tail rec3 via seedcrust FIFO.
        write_fifo_record(&fifo_path, &rec2).expect("fifo r2 overlap");
        write_fifo_record(&fifo_path, &rec3).expect("fifo r3 hot");

        let stitch_deadline = Instant::now() + Duration::from_secs(10);
        let records = loop {
            let ds_resp = client
                .get(format!(
                    "{base_url}/fdsnws/dataselect/1/query?net=IU&sta=ANMO&loc=00&cha=BHZ"
                ))
                .send()
                .await
                .expect("dataselect stitched");
            if ds_resp.status() == 200 {
                let bytes = ds_resp.bytes().await.expect("ds bytes");
                let recs = parse_mseed_stream_records(&bytes);
                if recs.len() >= 3 {
                    break recs;
                }
            }
            assert!(
                Instant::now() < stitch_deadline,
                "timed out waiting for hot-cold stitched dataselect response"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };

        let start_times: Vec<i64> = records.iter().map(|r| r.1).collect();
        let unique_times: BTreeSet<i64> = start_times.iter().copied().collect();
        assert_eq!(
            start_times.len(),
            3,
            "expected exactly 3 stitched records (no duplicate overlap), got {start_times:?}"
        );
        assert_eq!(unique_times.len(), 3);
        assert_eq!(start_times, vec![t1.as_nanos(), t2.as_nanos(), t3.as_nanos()]);
    });

    run_crustcomp(&crustcomp, &root, &["stop"]).expect("stop all");
}

#[test]
fn seiscomp_v7_golden_contract_supervisor_e2e() {
    let Some((crustcomp, ws)) = ensure_test_prerequisites(&WEBSERVICES_PLUGINS) else {
        return;
    };

    let tmp = short_temp_dir("sc-v7-").expect("tempdir");
    let mkt_dir = tmp.path().join("mkt");
    let root = tmp.path().join("root");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, false).expect("build temp marketplace");

    run_crustcomp(&crustcomp, &root, &["init"]).expect("init");
    let inv_dir = root.join("etc/inventory");
    fs::create_dir_all(&inv_dir).expect("inv dir");
    fs::write(
        inv_dir.join("v7_stations.xml"),
        build_v7_stationxml_payload(),
    )
    .expect("write inv");
    run_crustcomp(&crustcomp, &root, &["inventory", "sync"]).expect("inv sync");

    run_crustcomp(
        &crustcomp,
        &root,
        &[
            "marketplace",
            "add",
            "seedcrust",
            &mkt_dir.to_string_lossy(),
        ],
    )
    .expect("marketplace add");
    run_crustcomp(
        &crustcomp,
        &root,
        &["plugin", "install", "--bundle", "webservices@seedcrust"],
    )
    .expect("install webservices");

    // Create SDS fixtures mirroring SeisComP/main@v7 test-dataselect / test-availability:
    // - AM.R187C.00.EHZ (open, 100 Hz)
    // - AM.R187C.00.HDF (open, 80 Hz + 100 Hz gap test)
    // - AM.R0F05.00.SHZ (restricted, 50 Hz)
    let archive_root = root.join("var/data/archive");
    let t_ehz = NsTime::from_ymd_hms_ns(2019, 8, 2, 18, 0, 32, 0).expect("t_ehz");
    let t_hdf1 = NsTime::from_ymd_hms_ns(2019, 8, 2, 18, 0, 0, 0).expect("t_hdf1");
    let t_hdf2 = NsTime::from_ymd_hms_ns(2019, 8, 2, 18, 0, 5, 0).expect("t_hdf2");
    let t_shz = NsTime::from_ymd_hms_ns(2019, 8, 2, 18, 0, 10, 0).expect("t_shz");

    let p_ehz = archive_root.join(format_sds_rel_path("AM", "R187C", "00", "EHZ", t_ehz));
    let p_hdf = archive_root.join(format_sds_rel_path("AM", "R187C", "00", "HDF", t_hdf1));
    let p_shz = archive_root.join(format_sds_rel_path("AM", "R0F05", "00", "SHZ", t_shz));
    for p in [&p_ehz, &p_hdf, &p_shz] {
        fs::create_dir_all(p.parent().expect("sds parent")).expect("mkdir sds");
    }
    fs::write(
        &p_ehz,
        make_ms2_at("AM", "R187C", "00", "EHZ", t_ehz, 100.0, &[1, 2, 3, 4]).expect("ehz"),
    )
    .expect("write ehz");
    let mut hdf_bytes =
        make_ms2_at("AM", "R187C", "00", "HDF", t_hdf1, 80.0, &[10, 20, 30, 40]).expect("hdf1");
    hdf_bytes.extend_from_slice(
        &make_ms2_at("AM", "R187C", "00", "HDF", t_hdf2, 100.0, &[50, 60, 70, 80]).expect("hdf2"),
    );
    fs::write(&p_hdf, hdf_bytes).expect("write hdf");
    fs::write(
        &p_shz,
        make_ms2_at("AM", "R0F05", "00", "SHZ", t_shz, 50.0, &[91, 92, 93, 94]).expect("shz"),
    )
    .expect("write shz");

    let quakeml_dir = root.join("var/data/crust-fdsnws/quakeml");
    fs::create_dir_all(&quakeml_dir).expect("mkdir quakeml");
    fs::write(quakeml_dir.join("v7_events.xml"), sample_quakeml_v7_style()).expect("write qml");

    let htdigest_path = root.join("etc/fdsnws.htdigest");
    let digest_pass = format!("{}-v7-fixture", "sysop");
    let ha1_hex = compute_digest_ha1(DigestAlgorithm::Sha256, "sysop", "fdsnws", &digest_pass);
    fs::write(&htdigest_path, format!("sysop:fdsnws:{ha1_hex}\n")).expect("write htdigest");

    let http_port = alloc_free_port().expect("http port");
    let base_url = format!("http://127.0.0.1:{http_port}");
    let write_cfg = |precision: u8, allow_mseed3: bool| {
        fs::write(
            root.join("etc/plugins/crust-fdsnws.toml"),
            format!(
                r#"[http]
enabled = true
bind = "127.0.0.1:{http_port}"

[services]
allow_miniseed3 = {allow_mseed3}
agency_id = "Test"

[realtime]
enabled = false

[index]
sweep_interval_secs = 1
watch_enabled = true

[inventory]
coordinate_precision = {precision}
conditional_requests = true

[events]
sweep_interval_secs = 1
watch_enabled = true
hide_station_magnitudes = false

[auth]
htdigest_path = "{}"
digest_realm = "fdsnws"
digest_algorithm = "SHA-256"
restricted_stations = ["AM.R0F05"]
"#,
                htdigest_path.display()
            ),
        )
        .expect("write crust-fdsnws.toml");
    };
    write_cfg(0, false);

    run_crustcomp(&crustcomp, &root, &["enable", "crust-fdsnws"]).expect("enable");
    let _guard = SupervisorGuard {
        crustcomp: crustcomp.clone(),
        root: root.clone(),
    };
    run_crustcomp(&crustcomp, &root, &["start"]).expect("start");
    wait_plugins_healthy(&crustcomp, &root, &WEBSERVICES_PLUGINS, 3).expect("healthy");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio rt");
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client");

    rt.block_on(async {
        // Wait for background index + event ingest
        wait_urls_ready_async(
            &client,
            &format!("{base_url}/fdsnws/availability/1/extent"),
            &format!("{base_url}/fdsnws/event/1/query?format=text"),
            Duration::from_secs(10),
            &root,
            "v7 availability and event ingestion",
        )
        .await;

        // 1. test-static.py parity
        for path in [
            "/",
            "/fdsnws/event/1/",
            "/fdsnws/event/1/builder",
            "/fdsnws/event/1/catalogs",
            "/fdsnws/event/1/contributors",
            "/fdsnws/station/1/",
            "/fdsnws/station/1/builder",
            "/fdsnws/dataselect/1/",
            "/fdsnws/dataselect/1/builder",
            "/fdsnws/availability/1/",
            "/fdsnws/availability/1/builder",
            "/fdsnws/ext/availability/1/version",
        ] {
            let r = client.get(format!("{base_url}{path}")).send().await.expect("static get");
            assert_eq!(r.status(), 200, "static path {path}");
        }

        // 2. test-availability.py parity (formats: text, geocsv, json, request; merges; auth)
        for q in [
            "extent",
            "extent?merge=samplerate",
            "extent?merge=quality",
            "extent?merge=quality,samplerate",
            "extent?network=AM&channel=HDF&orderby=timespancount_desc",
            "extent?orderby=latestupdate_desc&format=request",
            "query?net=AM",
            "query?net=AM&mergegaps=10.0",
            "query?net=AM&mergegaps=10.0&merge=overlap,samplerate,quality",
            "query?net=AM&format=geocsv&show=latestupdate",
            "query?net=AM&format=json&show=latestupdate",
            "query?net=AM&format=request",
        ] {
            let r = client
                .get(format!("{base_url}/fdsnws/availability/1/{q}"))
                .send()
                .await
                .expect("av get");
            assert_eq!(r.status(), 200, "availability {q}");
            let body = r.text().await.expect("av body");
            assert!(!body.contains("R0F05"), "unauthenticated query leaked restricted R0F05: {q}");
        }

        // Authenticated /extentauth & /queryauth for restricted AM.R0F05
        let extentauth_uri = "/fdsnws/availability/1/extentauth?station=R0F05&includerestricted=true&format=geocsv";
        let unauth_av = client
            .get(format!("{base_url}{extentauth_uri}"))
            .send()
            .await
            .expect("extentauth 401");
        assert_eq!(unauth_av.status(), 401);
        let challenge = unauth_av
            .headers()
            .get(WWW_AUTHENTICATE)
            .expect("WWW-Authenticate")
            .to_str()
            .expect("header str")
            .to_string();
        let auth_hdr = build_digest_header(&challenge, "sysop", &digest_pass, "GET", extentauth_uri);
        let auth_av = client
            .get(format!("{base_url}{extentauth_uri}"))
            .header(AUTHORIZATION, auth_hdr)
            .send()
            .await
            .expect("extentauth 200");
        assert_eq!(auth_av.status(), 200);
        let auth_av_body = auth_av.text().await.expect("extentauth body");
        assert!(auth_av_body.contains("AM|R0F05|00|SHZ|"));
        assert!(auth_av_body.contains("RESTRICTED"));

        // 3. test-dataselect.py + HTTP error compliance (403, 400, 413, 414, 204 zero-header hygiene)
        let ds_403 = client
            .get(format!("{base_url}/fdsnws/dataselect/1/query?station=R0F05"))
            .send()
            .await
            .expect("ds 403");
        assert_eq!(ds_403.status(), 403);

        let ds_200 = client
            .get(format!(
                "{base_url}/fdsnws/dataselect/1/query?net=AM&sta=R187C&loc=00&cha=EHZ&starttime=2019-08-02T18:00:30&endtime=2019-08-02T18:00:40"
            ))
            .send()
            .await
            .expect("ds 200");
        assert_eq!(ds_200.status(), 200);
        assert_eq!(
            ds_200.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some("application/vnd.fdsn.mseed")
        );
        let ds_bytes = ds_200.bytes().await.expect("ds bytes");
        assert_eq!(parse_mseed_stream_records(&ds_bytes).len(), 1);

        let ds_auth_uri = "/fdsnws/dataselect/1/queryauth?network=AM&station=R0F05&starttime=2019-08-02T12:00:00";
        let ds_401 = client.get(format!("{base_url}{ds_auth_uri}")).send().await.expect("ds 401");
        assert_eq!(ds_401.status(), 401);
        let ds_chal = ds_401
            .headers()
            .get(WWW_AUTHENTICATE)
            .expect("ds www-auth")
            .to_str()
            .expect("hdr")
            .to_string();
        let ds_hdr = build_digest_header(&ds_chal, "sysop", &digest_pass, "GET", ds_auth_uri);
        let ds_auth_200 = client
            .get(format!("{base_url}{ds_auth_uri}"))
            .header(AUTHORIZATION, ds_hdr)
            .send()
            .await
            .expect("ds queryauth 200");
        assert_eq!(ds_auth_200.status(), 200);
        let ds_auth_recs = parse_mseed_stream_records(&ds_auth_200.bytes().await.expect("bytes"));
        assert_eq!(ds_auth_recs[0].0, "FDSN:AM_R0F05_00_S_H_Z");

        // 204 zero-header hygiene + 404 nodata + 414 URI too long + 400 malformed
        let ds_204 = client
            .get(format!("{base_url}/fdsnws/dataselect/1/query?station=NONE"))
            .send()
            .await
            .expect("ds 204");
        assert_eq!(ds_204.status(), 204);
        assert!(ds_204.headers().get(CONTENT_TYPE).is_none());
        assert!(ds_204.headers().get(CONTENT_DISPOSITION).is_none());

        let ds_404 = client
            .get(format!("{base_url}/fdsnws/dataselect/1/query?station=NONE&nodata=404"))
            .send()
            .await
            .expect("ds 404");
        assert_eq!(ds_404.status(), 404);

        let long_station = "A".repeat(2050);
        let ds_414 = client
            .get(format!("{base_url}/fdsnws/dataselect/1/query?station={long_station}"))
            .send()
            .await
            .expect("ds 414");
        assert_eq!(ds_414.status(), 414);

        let ds_400 = client
            .get(format!("{base_url}/fdsnws/dataselect/1/query?starttime=not-a-date"))
            .send()
            .await
            .expect("ds 400");
        assert_eq!(ds_400.status(), 400);

        // Reload to allow_miniseed3 = true and verify miniSEED3 output
        write_cfg(0, true);
        run_crustcomp(&crustcomp, &root, &["reload", "--json"]).expect("reload mseed3");
        let ds_ms3 = client
            .get(format!(
                "{base_url}/fdsnws/dataselect/1/query?net=AM&sta=R187C&cha=EHZ&format=miniseed3"
            ))
            .send()
            .await
            .expect("ds ms3");
        assert_eq!(ds_ms3.status(), 200);
        assert_eq!(
            ds_ms3.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some("application/vnd.fdsn.mseed3")
        );
        let ms3_recs = parse_mseed_stream_records(&ds_ms3.bytes().await.expect("ms3 bytes"));
        assert_eq!(ms3_recs[0].3, 3);

        // 4. test-event.py parity (updatedafter, antimeridian, radial, maxdepth=0 -> 204, POST -> 405)
        let ev_text = client
            .get(format!(
                "{base_url}/fdsnws/event/1/query?format=text&minlon=150&maxlon=-150"
            ))
            .send()
            .await
            .expect("ev dateline")
            .text()
            .await
            .expect("ev dateline body");
        assert!(ev_text.contains("gfz2021meng"));
        assert!(ev_text.contains("rs2019qsodmc"));
        assert!(!ev_text.contains("rs2019qtevor"));

        let ev_radial = client
            .get(format!(
                "{base_url}/fdsnws/event/1/query?format=text&lat=-7.916882046&lon=159.24310297&maxradius=0.001"
            ))
            .send()
            .await
            .expect("ev radial")
            .text()
            .await
            .expect("ev radial body");
        assert!(ev_radial.contains("rs2019qsodmc"));

        let ev_204 = client
            .get(format!("{base_url}/fdsnws/event/1/query?format=text&maxdepth=0"))
            .send()
            .await
            .expect("ev 204");
        assert_eq!(ev_204.status(), 204);
        assert!(ev_204.headers().get(CONTENT_TYPE).is_none());

        let ev_405 = client
            .post(format!("{base_url}/fdsnws/event/1/query"))
            .body("format=text\n")
            .send()
            .await
            .expect("ev 405");
        assert_eq!(ev_405.status(), 405);

        // 5. test-station.py + test-station-conditional.py + test-station-precision.py parity
        let sta_open = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?format=text&includerestricted=false"
            ))
            .send()
            .await
            .expect("sta open")
            .text()
            .await
            .expect("sta open body");
        assert!(!sta_open.contains("R0F05"));
        assert!(sta_open.contains("AM|R187C|"));
        assert!(sta_open.contains("DK|OVD|"));

        // Conditional requests: 200 with Last-Modified, 304 on future If-Modified-Since, 204 on non-matching FOO
        let sta_cond_200 = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?level=station&format=text&net=AM&sta=R187C"
            ))
            .header(IF_MODIFIED_SINCE, "Thu, 01 Jan 1970 00:00:00 GMT")
            .send()
            .await
            .expect("cond 200");
        assert_eq!(sta_cond_200.status(), 200);
        assert!(sta_cond_200.headers().get(LAST_MODIFIED).is_some());
        let etag = sta_cond_200
            .headers()
            .get("etag")
            .expect("etag")
            .to_str()
            .expect("etag str")
            .to_string();

        let sta_cond_304 = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?level=station&format=text&net=AM&sta=R187C"
            ))
            .header(IF_NONE_MATCH, etag)
            .send()
            .await
            .expect("cond 304");
        assert_eq!(sta_cond_304.status(), 304);
        assert!(sta_cond_304.headers().get(CONTENT_TYPE).is_none());

        let sta_cond_204 = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?level=station&format=text&net=FOO"
            ))
            .header(IF_MODIFIED_SINCE, "Wed, 01 Jan 2099 00:00:00 GMT")
            .send()
            .await
            .expect("cond 204");
        assert_eq!(sta_cond_204.status(), 204);

        // Reload with coordinate_precision = 2 (test-station-precision.py)
        write_cfg(2, true);
        run_crustcomp(&crustcomp, &root, &["reload", "--json"]).expect("reload prec 2");
        let sta_prec = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?format=text&level=channel&net=AM&sta=R187C&cha=EHZ"
            ))
            .send()
            .await
            .expect("sta prec")
            .text()
            .await
            .expect("sta prec body");
        assert!(sta_prec.contains("|52.33|12.99|"), "expected 2-decimal coords, got {sta_prec}");
    });

    run_crustcomp(&crustcomp, &root, &["stop"]).expect("stop v7");

    // Optional direct read-only replay against reference/seiscomp-main/apps/fdsnws/test/data if present on disk
    if let Some(ref_data) = find_seiscomp_fdsnws_test_data(&ws) {
        replay_against_reference_v7_data(&crustcomp, &mkt_dir, &ref_data);
    }
}

fn replay_against_reference_v7_data(crustcomp: &Path, mkt_dir: &Path, ref_data: &Path) {
    let tmp = short_temp_dir("sc-refv7-").expect("tempdir");
    let root = tmp.path().join("root");
    run_crustcomp(crustcomp, &root, &["init"]).expect("init");
    let inv_dir = root.join("etc/inventory");
    fs::create_dir_all(&inv_dir).expect("inv dir");
    fs::copy(
        ref_data.join("results/station-4.txt"),
        inv_dir.join("station-4.xml"),
    )
    .expect("copy readonly fixture");
    run_crustcomp(crustcomp, &root, &["inventory", "sync"]).expect("inv sync");
    run_crustcomp(
        crustcomp,
        &root,
        &[
            "marketplace",
            "add",
            "seedcrust",
            &mkt_dir.to_string_lossy(),
        ],
    )
    .expect("marketplace add");
    run_crustcomp(
        crustcomp,
        &root,
        &["plugin", "install", "--bundle", "webservices@seedcrust"],
    )
    .expect("install webservices");

    let quakeml_dir = root.join("var/data/crust-fdsnws/quakeml");
    fs::create_dir_all(&quakeml_dir).expect("mkdir quakeml");
    fs::copy(
        ref_data.join("results/event-6.txt"),
        quakeml_dir.join("event-6.xml"),
    )
    .expect("copy event-6.txt");

    let http_port = alloc_free_port().expect("http port");
    let base_url = format!("http://127.0.0.1:{http_port}");
    fs::write(
        root.join("etc/plugins/crust-fdsnws.toml"),
        format!(
            r#"[http]
enabled = true
bind = "127.0.0.1:{http_port}"

[[archives]]
name = "ref"
layout = "sds"
path = "{}"

[realtime]
enabled = false

[index]
sweep_interval_secs = 2
watch_enabled = false

[events]
sweep_interval_secs = 2
watch_enabled = false
"#,
            ref_data.join("sds").display()
        ),
    )
    .expect("write cfg");

    run_crustcomp(crustcomp, &root, &["enable", "crust-fdsnws"]).expect("enable");
    let _guard = SupervisorGuard {
        crustcomp: crustcomp.to_path_buf(),
        root: root.clone(),
    };
    run_crustcomp(crustcomp, &root, &["start"]).expect("start");
    wait_plugins_healthy(crustcomp, &root, &WEBSERVICES_PLUGINS, 4).expect("healthy");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client");

    rt.block_on(async {
        wait_urls_ready_async(
            &client,
            &format!("{base_url}/fdsnws/availability/1/extent?sta=R187C&cha=EHZ"),
            &format!("{base_url}/fdsnws/event/1/query?format=text"),
            Duration::from_secs(10),
            &root,
            "ref v7 availability + event readiness",
        )
        .await;

        let ext_txt = client
            .get(format!("{base_url}/fdsnws/availability/1/extent"))
            .send()
            .await
            .expect("ext")
            .text()
            .await
            .expect("ext txt");
        assert!(
            ext_txt.contains("R187C"),
            "availability extent missing R187C: {ext_txt}"
        );

        let ds_resp = client
            .get(format!(
                "{base_url}/fdsnws/dataselect/1/query?net=AM&sta=R187C&loc=00&cha=EHZ&starttime=2019-08-02T18:00:30&endtime=2019-08-02T18:00:40"
            ))
            .send()
            .await
            .expect("ref ds");
        assert_eq!(
            ds_resp.status(),
            200,
            "ref dataselect failed; availability extent was:\n{ext_txt}"
        );
        let got_recs = parse_mseed_stream_records(&ds_resp.bytes().await.expect("ds bytes"));
        let expected_raw = fs::read(ref_data.join("results/dataselect-3.mseed")).expect("ref mseed");
        let exp_recs = parse_mseed_stream_records(&expected_raw);
        assert_eq!(got_recs.len(), exp_recs.len());
        assert_eq!(got_recs[0].0, exp_recs[0].0);

        let ds2_resp = client
            .get(format!("{base_url}/fdsnws/dataselect/1/query?channel=EHZ"))
            .send()
            .await
            .expect("ref ds2");
        assert_eq!(ds2_resp.status(), 200);
        let got2_recs = parse_mseed_stream_records(&ds2_resp.bytes().await.expect("ds2 bytes"));
        let exp2_raw = fs::read(ref_data.join("results/dataselect-2.mseed")).expect("ref ds2 mseed");
        let exp2_recs = parse_mseed_stream_records(&exp2_raw);
        assert_eq!(got2_recs.len(), exp2_recs.len());

        let post7 = fs::read_to_string(ref_data.join("post/station-7.txt")).expect("post 7");
        let post7_resp = client
            .post(format!("{base_url}/fdsnws/station/1/query"))
            .body(post7)
            .send()
            .await
            .expect("post 7");
        assert_eq!(post7_resp.status(), 204);

        let ev_resp = client
            .get(format!("{base_url}/fdsnws/event/1/query?format=text&minmag=3&mindepth=20&minlon=150"))
            .send()
            .await
            .expect("ref ev");
        assert_eq!(ev_resp.status(), 200);
        let ev_body = ev_resp.text().await.expect("ev body");
        assert!(ev_body.contains("gfz2021meng"));
        assert!(ev_body.contains("rs2019qsodmc"));
    });

    run_crustcomp(crustcomp, &root, &["stop"]).expect("stop ref");
}

async fn wait_urls_ready_async(
    client: &Client,
    url1: &str,
    url2: &str,
    timeout: Duration,
    log_root: &Path,
    desc: &str,
) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let r1 = client.get(url1).send().await;
        let r2 = client.get(url2).send().await;
        if matches!((r1, r2), (Ok(a), Ok(b)) if a.status() == 200 && b.status() == 200) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Reuse wait_until_with_logs panic formatting on timeout.
    wait_until_with_logs(Duration::from_millis(0), desc, &[log_root], || false)
        .expect("wait_urls_ready_async timeout");
}

#[test]
#[ignore = "footprint and throughput benchmark run explicitly for MAP.md measurements"]
fn benchmark_fdsnws_footprint_and_throughput() {
    let ws = workspace_root().expect("workspace root");
    let Some(crustcomp) = find_crustcomp_bin() else {
        println!("BENCH_FDSNWS: crustcomp not found");
        return;
    };
    let release_missing = ALL_PLUGINS
        .iter()
        .any(|p| !ws.join("target/release").join(p).is_file());
    if release_missing {
        println!("BENCH_FDSNWS: release binaries missing; run cargo build --release first");
        return;
    }

    let tmp = short_temp_dir("sc-bench-ws-").expect("tempdir");
    let stage = tmp.path().join("strip");
    fs::create_dir_all(&stage).expect("mkdir stage");

    // 1. Measure stripped release binary sizes and dist/*.tar.zst archive sizes for all 4 plugins.
    for name in ALL_PLUGINS {
        let src = ws.join("target/release").join(name);
        let dst = stage.join(name);
        fs::copy(&src, &dst).expect("copy bin");
        let strip_bin = PathBuf::from("strip");
        run_cmd(&strip_bin, &[&dst.to_string_lossy()]).expect("strip bin");
        let stripped_bytes = fs::metadata(&dst).expect("stat stripped").len();
        let archive_path = ws.join(format!("dist/{name}-0.1.2.tar.zst"));
        let archive_bytes = fs::metadata(&archive_path).map(|m| m.len()).unwrap_or(0);
        println!(
            "BENCH_SIZE: {name} stripped={stripped_bytes} bytes dist_archive={archive_bytes} bytes"
        );
    }

    // 2. Measure idle VmRSS across all 4 release plugins under crustcompd (full Bundle).
    let mkt_dir = tmp.path().join("mkt");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, true).expect("build release mkt");

    let root = tmp.path().join("root");
    run_crustcomp(&crustcomp, &root, &["init"]).expect("init");
    let inv_dir = root.join("etc/inventory");
    fs::create_dir_all(&inv_dir).expect("inv dir");
    fs::write(inv_dir.join("stations.xml"), stationxml_payload(false)).expect("stations.xml");
    run_crustcomp(&crustcomp, &root, &["inventory", "sync"]).expect("inv sync");
    run_crustcomp(
        &crustcomp,
        &root,
        &[
            "marketplace",
            "add",
            "seedcrust",
            &mkt_dir.to_string_lossy(),
        ],
    )
    .expect("mkt add");
    run_crustcomp(
        &crustcomp,
        &root,
        &["plugin", "install", "--bundle", "full@seedcrust"],
    )
    .expect("install full");

    // Populate 10 x 512 B SDS records for dataselect/availability query benchmarking.
    let archive_root = root.join("var/data/archive");
    let t_base = NsTime::from_ymd_hms_ns(2024, 6, 15, 12, 0, 0, 0).expect("t_base");
    let sds_path = archive_root.join(format_sds_rel_path("IU", "ANMO", "00", "BHZ", t_base));
    fs::create_dir_all(sds_path.parent().expect("sds parent")).expect("mkdir sds");
    let sid = SourceId::from_nslc("IU", "ANMO", "00", "BHZ").expect("sid");
    let mut sds_buf = Vec::new();
    for i in 0..10i64 {
        let t = NsTime(t_base.as_nanos() + i * 1_000_000_000);
        let mut opts = PackOptions::new(sid.clone(), t, 100.0);
        opts.encoding = Encoding::Steim2;
        opts.record_len = 512;
        let samples: Vec<i32> = (0..100).map(|x| (i as i32) * 100 + x).collect();
        let (recs, _) = pack_v2(&opts, SampleSlice::I32(&samples)).expect("pack_v2");
        for r in recs {
            sds_buf.extend_from_slice(&r);
        }
    }
    fs::write(&sds_path, sds_buf).expect("write sds");

    let sl_port = alloc_free_port().expect("sl port");
    let watcher_port = alloc_free_port().expect("watcher port");
    let fdsnws_port = alloc_free_port().expect("fdsnws port");
    fs::write(
        root.join("etc/plugins/seedcrust.toml"),
        format!("[server]\nbind_addr = \"127.0.0.1\"\nport = {sl_port}\n"),
    )
    .expect("seedcrust.toml");
    fs::write(
        root.join("etc/plugins/crustarc.toml"),
        format!("seedlink_url = \"slink://127.0.0.1:{sl_port}\"\n"),
    )
    .expect("crustarc.toml");
    fs::write(
        root.join("etc/plugins/crust-watcher.toml"),
        format!(
            "[http]\nbind = \"127.0.0.1:{watcher_port}\"\n\n[[targets]]\nname = \"local\"\nendpoint = \"slink://127.0.0.1:{sl_port}\"\nstations = [\"*\"]\n"
        ),
    )
    .expect("crust-watcher.toml");
    fs::write(
        root.join("etc/plugins/crust-fdsnws.toml"),
        format!(
            r#"[http]
enabled = true
bind = "127.0.0.1:{fdsnws_port}"

[realtime]
enabled = false

[index]
sweep_interval_secs = 1
watch_enabled = true
"#
        ),
    )
    .expect("crust-fdsnws.toml");

    run_crustcomp(
        &crustcomp,
        &root,
        &[
            "enable",
            "seedcrust",
            "crustarc",
            "crust-watcher",
            "crust-fdsnws",
        ],
    )
    .expect("enable");
    let _guard = SupervisorGuard {
        crustcomp: crustcomp.clone(),
        root: root.clone(),
    };
    run_crustcomp(&crustcomp, &root, &["start"]).expect("start");
    let st = wait_plugins_healthy(&crustcomp, &root, &ALL_PLUGINS, 2).expect("healthy");
    thread::sleep(Duration::from_secs(1));

    for p in st["plugins"].as_array().expect("plugins") {
        let name = p["name"].as_str().expect("name");
        let pid = p["pid"].as_u64().expect("pid");
        let vmrss_kib = read_proc_vmrss_kib(pid).expect("VmRSS");
        println!("BENCH_RSS_012: {name} pid={pid} VmRSS={vmrss_kib} kB");
    }

    // 3. Measure concurrent HTTP query throughput for station, availability, and dataselect.
    let base_url = format!("http://127.0.0.1:{fdsnws_port}");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("rt");
    let client = Arc::new(
        Client::builder()
            .pool_max_idle_per_host(16)
            .timeout(Duration::from_secs(10))
            .build()
            .expect("client"),
    );

    rt.block_on(async {
        wait_urls_ready_async(
            &client,
            &format!("{base_url}/fdsnws/availability/1/extent"),
            &format!("{base_url}/fdsnws/availability/1/extent"),
            Duration::from_secs(10),
            &root,
            "benchmark availability index ready",
        )
        .await;

        for (label, path) in [
            ("station", "/fdsnws/station/1/query?format=text&level=channel"),
            ("availability", "/fdsnws/availability/1/query?net=IU&sta=ANMO"),
            ("dataselect", "/fdsnws/dataselect/1/query?net=IU&sta=ANMO&cha=BHZ"),
        ] {
            let total_reqs: usize = 400;
            let workers: usize = 8;
            let per_worker = total_reqs / workers;
            let url = format!("{base_url}{path}");
            let t0 = Instant::now();
            let mut tasks = Vec::with_capacity(workers);
            for _ in 0..workers {
                let c = Arc::clone(&client);
                let u = url.clone();
                tasks.push(tokio::spawn(async move {
                    for _ in 0..per_worker {
                        let resp = c.get(&u).send().await.expect("bench req");
                        assert_eq!(resp.status(), 200, "bench {u}");
                        let _ = resp.bytes().await.expect("bench bytes");
                    }
                }));
            }
            for task in tasks {
                task.await.expect("worker join");
            }
            let elapsed = t0.elapsed();
            let rps = total_reqs as f64 / elapsed.as_secs_f64();
            println!(
                "BENCH_FDSNWS_{}: {total_reqs} reqs ({workers} workers) in {elapsed:?} = {rps:.1} req/sec",
                label.to_ascii_uppercase()
            );
        }
    });

    run_crustcomp(&crustcomp, &root, &["stop"]).expect("stop");
}
