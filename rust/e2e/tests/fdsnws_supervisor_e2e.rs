#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crust_auth::{DigestAlgorithm, DigestQop, compute_digest_ha1, compute_digest_response};
use crust_marketplace::PluginManifest;
use crust_mseed::{
    DecodedSamples, Encoding, NsTime, PackOptions, SampleSlice, SourceId, Subseconds, TimeFormat,
    detect_record_len, pack_v2, parse_record,
};
use quick_xml::Reader;
use quick_xml::events::Event;
use reqwest::header::{
    AUTHORIZATION, CONTENT_DISPOSITION, CONTENT_TYPE, IF_MODIFIED_SINCE, IF_NONE_MATCH,
    LAST_MODIFIED, WWW_AUTHENTICATE,
};
use reqwest::{Certificate, Client};
use seedcrust_e2e::{
    ALL_PLUGINS, SupervisorGuard, WEBSERVICES_PLUGINS, alloc_free_port, build_temp_marketplace,
    collect_files_recursive, ensure_test_prerequisites, find_crustcomp_bin,
    find_seiscomp_fdsnws_test_data, init_supervisor_node, make_ms2_at, read_proc_vmrss_kib,
    run_cmd, run_crustcomp, short_temp_dir, stationxml_payload, status_json, wait_plugins_healthy,
    wait_until_with_logs, workspace_root, write_fifo_record,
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

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedMseedRecord {
    source_id: String,
    start_ns: i64,
    sample_count: u32,
    format_version: u8,
    i32_samples: Option<Vec<i32>>,
}

fn parse_mseed_stream_records(mut bytes: &[u8]) -> Vec<ParsedMseedRecord> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        let (_ver, len) = detect_record_len(bytes).expect("detect_record_len");
        assert!(bytes.len() >= len, "truncated miniSEED record");
        let rec_bytes = &bytes[..len];
        let parsed = parse_record(rec_bytes).expect("parse_record");
        let i32_samples = match parsed.decode_samples().expect("decode_samples") {
            DecodedSamples::I32(v) => Some(v),
            _ => None,
        };
        out.push(ParsedMseedRecord {
            source_id: parsed.header.source_id.as_urn(),
            start_ns: parsed.header.start_time.as_nanos(),
            sample_count: parsed.header.sample_count,
            format_version: parsed.header.format_version,
            i32_samples,
        });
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

async fn get_with_digest_auth(
    client: &Client,
    base_url: &str,
    uri: &str,
    username: &str,
    password: &str,
) -> reqwest::Response {
    let unauth = client
        .get(format!("{base_url}{uri}"))
        .send()
        .await
        .expect("unauthenticated request");
    assert_eq!(unauth.status(), 401, "expected 401 for {uri}");
    let challenge = unauth
        .headers()
        .get(WWW_AUTHENTICATE)
        .expect("WWW-Authenticate")
        .to_str()
        .expect("header str")
        .to_string();
    let auth_hdr = build_digest_header(&challenge, username, password, "GET", uri);
    client
        .get(format!("{base_url}{uri}"))
        .header(AUTHORIZATION, auth_hdr)
        .send()
        .await
        .expect("authenticated request")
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
    let Some((crustcomp, ws)) = ensure_test_prerequisites(&WEBSERVICES_PLUGINS) else {
        return;
    };

    let tmp = short_temp_dir("sc-ws-").expect("tempdir");
    let mkt_dir = tmp.path().join("mkt");
    let root = tmp.path().join("root");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, &WEBSERVICES_PLUGINS, false)
        .expect("build temp marketplace");

    let initial_inv = stationxml_payload(false);
    init_supervisor_node(
        &crustcomp,
        &root,
        &mkt_dir,
        &[("stations.xml", &initial_inv)],
        &[&["--bundle", "webservices@seedcrust"]],
    )
    .expect("init webservices node");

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

    // Generate ephemeral TLS cert/key so both [http] and [tls] listeners are exercised.
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".to_string(), "127.0.0.1".to_string()])
            .expect("rcgen tls cert");
    let cert_pem = cert.cert.pem();
    let key_pem = cert.key_pair.serialize_pem();
    let tls_dir = tmp.path().join("tls");
    fs::create_dir_all(&tls_dir).expect("mkdir tls");
    let cert_path = tls_dir.join("server.crt");
    let key_path = tls_dir.join("server.key");
    fs::write(&cert_path, cert_pem.as_bytes()).expect("write cert");
    fs::write(&key_path, key_pem.as_bytes()).expect("write key");

    let http_port = alloc_free_port().expect("http port");
    let tls_port = alloc_free_port().expect("tls port");
    let base_url = format!("http://127.0.0.1:{http_port}");
    let tls_base_url = format!("https://127.0.0.1:{tls_port}");
    let write_fdsnws_cfg = |prometheus_enabled: bool| {
        fs::write(
            root.join("etc/plugins/crust-fdsnws.toml"),
            format!(
                r#"[http]
enabled = true
bind = "127.0.0.1:{http_port}"

[tls]
enabled = true
bind = "127.0.0.1:{tls_port}"
cert_path = "{}"
key_path = "{}"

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
"#,
                cert_path.display(),
                key_path.display()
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
    let tls_cert = Certificate::from_pem(cert_pem.as_bytes()).expect("parse cert pem");
    let tls_client = Client::builder()
        .add_root_certificate(tls_cert)
        .timeout(Duration::from_secs(5))
        .build()
        .expect("reqwest tls client");

    rt.block_on(verify_standalone_initial_endpoints(
        &client,
        &tls_client,
        &base_url,
        &tls_base_url,
        &root,
    ));

    // Live reload: update inventory (add ZZ.EXTRA) + enable Prometheus /metrics.
    fs::write(
        root.join("etc/inventory/stations.xml"),
        stationxml_payload(true),
    )
    .expect("update stations.xml");
    run_crustcomp(&crustcomp, &root, &["inventory", "sync"]).expect("inv sync reload");
    write_fdsnws_cfg(true);
    let reload_out = run_crustcomp(&crustcomp, &root, &["reload", "--json"]).expect("reload");
    let reload_json: Value = serde_json::from_slice(&reload_out.stdout).expect("reload json");
    let reloaded = reload_json["reloaded"].as_array().expect("reloaded array");
    assert_eq!(reloaded.len(), 1);
    assert_eq!(reloaded[0]["ok"].as_bool(), Some(true));
    assert_eq!(reloaded[0]["inventory"]["stations"].as_u64(), Some(3));

    rt.block_on(verify_standalone_reload_and_scope(
        &client, &crustcomp, &root, &base_url,
    ));

    run_crustcomp(&crustcomp, &root, &["stop"]).expect("stop");
    let stopped = status_json(&crustcomp, &root).expect("status stopped");
    assert_eq!(stopped["daemon_running"].as_bool(), Some(false));
}

async fn verify_standalone_initial_endpoints(
    client: &Client,
    tls_client: &Client,
    base_url: &str,
    tls_base_url: &str,
    root: &Path,
) {
    // Health, OpenAPI, UI, and disabled /metrics
    let health_resp = client
        .get(format!("{base_url}/healthz"))
        .send()
        .await
        .expect("healthz");
    assert_eq!(health_resp.status(), 200);
    assert!(
        health_resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.contains("application/json"))
    );
    let health: Value = health_resp.json().await.expect("healthz json");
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

    let openapi_resp = client
        .get(format!("{base_url}/openapi.json"))
        .send()
        .await
        .expect("openapi");
    assert_eq!(openapi_resp.status(), 200);
    assert!(
        openapi_resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.contains("application/json"))
    );
    let openapi: Value = openapi_resp.json().await.expect("openapi json");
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
        assert!(
            resp.headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.contains("text/html")),
            "UI path {ui_path} missing text/html"
        );
        let html = resp.text().await.expect("ui html");
        assert_zero_cdn_html(&html);
    }

    // Versions and ObsPy-hardened WADLs over HTTP and TLS
    for (svc, expected_ver) in [
        ("dataselect", "1.1.0"),
        ("station", "1.1.0"),
        ("event", "1.2.0"),
        ("availability", "1.0.0"),
    ] {
        let ver_resp = client
            .get(format!("{base_url}/fdsnws/{svc}/1/version"))
            .send()
            .await
            .expect("version");
        assert_eq!(ver_resp.status(), 200);
        assert!(
            ver_resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.contains("text/plain"))
        );
        let ver = ver_resp.text().await.expect("version text");
        assert_eq!(ver.trim(), expected_ver);

        let wadl_resp = client
            .get(format!("{base_url}/fdsnws/{svc}/1/application.wadl"))
            .send()
            .await
            .expect("wadl");
        assert_eq!(wadl_resp.status(), 200);
        assert!(
            wadl_resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.contains("application/xml"))
        );
        let wadl = wadl_resp.text().await.expect("wadl text");
        assert!(
            wadl.contains("<resources base=\"http://"),
            "expected http:// base in WADL: {wadl}"
        );
        validate_obspy_wadl(&wadl);
    }

    let tls_wadl_resp = tls_client
        .get(format!("{tls_base_url}/fdsnws/station/1/application.wadl"))
        .send()
        .await
        .expect("tls wadl");
    assert_eq!(tls_wadl_resp.status(), 200);
    let tls_wadl = tls_wadl_resp.text().await.expect("tls wadl text");
    assert!(
        tls_wadl.contains("<resources base=\"https://"),
        "expected https:// base in TLS WADL: {tls_wadl}"
    );
    validate_obspy_wadl(&tls_wadl);

    // Station query
    let sta_resp = client
        .get(format!(
            "{base_url}/fdsnws/station/1/query?format=text&level=station"
        ))
        .send()
        .await
        .expect("station text");
    assert_eq!(sta_resp.status(), 200);
    let sta_txt = sta_resp.text().await.expect("station text body");
    assert!(sta_txt.contains("IU|ANMO|"));
    assert!(sta_txt.contains("XX|TEST|"));

    // Wait for background QuakeML and SDS availability indexing.
    wait_urls_ready_async(
        client,
        &[
            &format!("{base_url}/fdsnws/event/1/query?format=text"),
            &format!("{base_url}/fdsnws/availability/1/query"),
        ],
        Duration::from_secs(10),
        root,
        "standalone event and availability ingestion",
    )
    .await;

    let ev_body = client
        .get(format!("{base_url}/fdsnws/event/1/query?format=text"))
        .send()
        .await
        .expect("event text")
        .text()
        .await
        .expect("event text body");
    assert!(ev_body.contains("gfz2021meng") && ev_body.contains("rs2019qsodmc"));

    let av_body = client
        .get(format!("{base_url}/fdsnws/availability/1/query"))
        .send()
        .await
        .expect("availability body")
        .text()
        .await
        .expect("availability text");
    assert!(
        av_body.contains("IU")
            && av_body.contains("ANMO")
            && av_body.contains("XX")
            && av_body.contains("TEST")
    );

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
    assert_eq!(parsed[0].source_id, "FDSN:IU_ANMO_00_B_H_Z");
}

async fn verify_standalone_reload_and_scope(
    client: &Client,
    crustcomp: &Path,
    root: &Path,
    base_url: &str,
) {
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

    // Apply SetScope `net:IU` and verify enforcement across station, availability, and dataselect.
    run_crustcomp(
        crustcomp,
        root,
        &["plugin", "set-scope", "crust-fdsnws", "net:IU"],
    )
    .expect("set-scope");

    let vis_out = run_crustcomp(
        crustcomp,
        root,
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

    // Clear scope -> XX.TEST visible again.
    run_crustcomp(crustcomp, root, &["plugin", "set-scope", "crust-fdsnws"]).expect("clear scope");
    let sta_xx_restored = client
        .get(format!(
            "{base_url}/fdsnws/station/1/query?format=text&sta=TEST"
        ))
        .send()
        .await
        .expect("sta xx restored");
    assert_eq!(sta_xx_restored.status(), 200);
}

#[test]
fn full_bundle_colocated_stitching_and_availability_e2e() {
    let Some((crustcomp, ws)) = ensure_test_prerequisites(&ALL_PLUGINS) else {
        return;
    };

    let tmp = short_temp_dir("sc-full-").expect("tempdir");
    let mkt_dir = tmp.path().join("mkt");
    let root = tmp.path().join("root");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, &ALL_PLUGINS, false)
        .expect("build temp marketplace");

    let full_inv = stationxml_payload(false);
    init_supervisor_node(
        &crustcomp,
        &root,
        &mkt_dir,
        &[("stations.xml", &full_inv)],
        &[&["--bundle", "full@seedcrust"]],
    )
    .expect("init full node");

    let sl_port = alloc_free_port().expect("sl port");
    let watcher_port = alloc_free_port().expect("watcher port");
    let fdsnws_port = alloc_free_port().expect("fdsnws port");
    let fifo_path = root.join("var/run/ingest.fifo");
    let shm_path = crust_config::CrustRoot::from_path(&root)
        .expect("crust root")
        .shm_dir()
        .join("seedcrust-waveforms.shm");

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

        // Re-inject overlapping t2 with distinct sentinel samples alongside new hot tail rec3.
        let rec2_hot =
            make_ms2_at("IU", "ANMO", "00", "BHZ", t2, 100.0, &[901, 902, 903, 904])
                .expect("r2 hot sentinel");
        write_fifo_record(&fifo_path, &rec2_hot).expect("fifo r2 overlap");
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

        let start_times: Vec<i64> = records.iter().map(|r| r.start_ns).collect();
        let unique_times: BTreeSet<i64> = start_times.iter().copied().collect();
        assert_eq!(
            start_times.len(),
            3,
            "expected exactly 3 stitched records (no duplicate overlap), got {start_times:?}"
        );
        assert_eq!(unique_times.len(), 3);
        assert_eq!(start_times, vec![t1.as_nanos(), t2.as_nanos(), t3.as_nanos()]);
        assert_eq!(
            records[0].i32_samples.as_deref(),
            Some(&[101, 102, 103, 104][..])
        );
        assert_eq!(
            records[1].i32_samples.as_deref(),
            Some(&[201, 202, 203, 204][..]),
            "archival t2 record must take precedence over overlapping HotWaveformCache sentinel"
        );
        assert_eq!(
            records[2].i32_samples.as_deref(),
            Some(&[301, 302, 303, 304][..])
        );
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
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, &WEBSERVICES_PLUGINS, false)
        .expect("build temp marketplace");

    init_supervisor_node(
        &crustcomp,
        &root,
        &mkt_dir,
        &[("v7_stations.xml", build_v7_stationxml_payload())],
        &[&["--bundle", "webservices@seedcrust"]],
    )
    .expect("init v7 node");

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
        wait_urls_ready_async(
            &client,
            &[
                &format!("{base_url}/fdsnws/availability/1/extent?sta=R187C&cha=HDF"),
                &format!("{base_url}/fdsnws/availability/1/extent?sta=R187C&cha=EHZ"),
                &format!("{base_url}/fdsnws/event/1/query?format=text"),
            ],
            Duration::from_secs(10),
            &root,
            "v7 availability and event ingestion",
        )
        .await;

        verify_v7_static(&client, &base_url).await;
        verify_v7_availability(&client, &base_url, &digest_pass).await;
        verify_v7_dataselect(
            &client,
            &base_url,
            &digest_pass,
            &crustcomp,
            &root,
            &write_cfg,
        )
        .await;
        verify_v7_event(&client, &base_url).await;
        verify_v7_station_and_conditional(&client, &base_url, &crustcomp, &root, &write_cfg).await;
    });

    run_crustcomp(&crustcomp, &root, &["stop"]).expect("stop v7");

    // Optional direct read-only replay against reference/seiscomp-main/apps/fdsnws/test/data.
    match find_seiscomp_fdsnws_test_data(&ws).expect("SEISCOMP_FDSNWS_TEST_DATA lookup failed") {
        Some(ref_data) => replay_against_reference_v7_data(&crustcomp, &mkt_dir, &ref_data),
        None => eprintln!(
            "SKIP reference/seiscomp-main/apps/fdsnws/test/data replay: test data not found in workspace, git worktrees, or SEISCOMP_FDSNWS_TEST_DATA"
        ),
    }
}

async fn verify_v7_static(client: &Client, base_url: &str) {
    for (path, expected_ct) in [
        ("/", "text/html"),
        ("/fdsnws/event/1/", "text/html"),
        ("/fdsnws/event/1/builder", "text/html"),
        ("/fdsnws/event/1/catalogs", "application/xml"),
        ("/fdsnws/event/1/contributors", "application/xml"),
        ("/fdsnws/station/1/", "text/html"),
        ("/fdsnws/station/1/builder", "text/html"),
        ("/fdsnws/dataselect/1/", "text/html"),
        ("/fdsnws/dataselect/1/builder", "text/html"),
        ("/fdsnws/availability/1/", "text/html"),
        ("/fdsnws/availability/1/builder", "text/html"),
        ("/fdsnws/ext/availability/1/version", "text/plain"),
    ] {
        let r = client
            .get(format!("{base_url}{path}"))
            .send()
            .await
            .expect("static get");
        assert_eq!(r.status(), 200, "static path {path}");
        let ct = r
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            ct.contains(expected_ct),
            "static path {path}: expected Content-Type containing '{expected_ct}', got '{ct}'"
        );
    }
}

async fn verify_v7_availability(client: &Client, base_url: &str, digest_pass: &str) {
    for (q, expected_ct) in [
        ("extent", "text/plain"),
        ("extent?merge=samplerate", "text/plain"),
        ("extent?merge=quality", "text/plain"),
        ("extent?merge=quality,samplerate", "text/plain"),
        (
            "extent?network=AM&channel=HDF&orderby=timespancount_desc",
            "text/plain",
        ),
        (
            "extent?orderby=latestupdate_desc&format=request",
            "text/plain",
        ),
        ("query?net=AM", "text/plain"),
        ("query?net=AM&mergegaps=10.0", "text/plain"),
        (
            "query?net=AM&mergegaps=10.0&merge=overlap,samplerate,quality",
            "text/plain",
        ),
        ("query?net=AM&show=latestupdate&limit=1", "text/plain"),
        ("query?net=AM&format=geocsv&show=latestupdate", "text/csv"),
        (
            "query?net=AM&format=json&show=latestupdate",
            "application/json",
        ),
        ("query?net=AM&format=request", "text/plain"),
    ] {
        let r = client
            .get(format!("{base_url}/fdsnws/availability/1/{q}"))
            .send()
            .await
            .expect("av get");
        assert_eq!(r.status(), 200, "availability {q}");
        let ct = r
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        assert!(
            ct.contains(expected_ct),
            "availability {q}: expected Content-Type containing '{expected_ct}', got '{ct}'"
        );
        let body = r.text().await.expect("av body");
        assert!(
            !body.contains("R0F05"),
            "unauthenticated query leaked restricted R0F05: {q}"
        );
        if q.contains("format=geocsv") {
            assert!(body.contains("#dataset: GeoCSV 2.0"));
        } else if q.contains("format=json") {
            let parsed: Value = serde_json::from_str(&body).expect("availability json");
            assert!(parsed["datasources"].is_array());
            assert!(parsed.get("version").is_some());
        } else if q.contains("limit=1") {
            let data_lines: Vec<&str> = body.lines().filter(|l| !l.starts_with('#')).collect();
            assert_eq!(data_lines.len(), 1, "limit=1 returned {body}");
        }
    }

    let extentauth_uri =
        "/fdsnws/availability/1/extentauth?station=R0F05&includerestricted=true&format=geocsv";
    let auth_av =
        get_with_digest_auth(client, base_url, extentauth_uri, "sysop", digest_pass).await;
    assert_eq!(auth_av.status(), 200);
    let auth_av_body = auth_av.text().await.expect("extentauth body");
    assert!(auth_av_body.contains("AM|R0F05|00|SHZ|"));
    assert!(auth_av_body.contains("RESTRICTED"));
}

async fn verify_v7_dataselect(
    client: &Client,
    base_url: &str,
    digest_pass: &str,
    crustcomp: &Path,
    root: &Path,
    write_cfg: &dyn Fn(u8, bool),
) {
    let ds_403 = client
        .get(format!(
            "{base_url}/fdsnws/dataselect/1/query?station=R0F05"
        ))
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
        ds_200
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("application/vnd.fdsn.mseed")
    );
    let ds_bytes = ds_200.bytes().await.expect("ds bytes");
    assert_eq!(parse_mseed_stream_records(&ds_bytes).len(), 1);

    let ds_auth_uri =
        "/fdsnws/dataselect/1/queryauth?network=AM&station=R0F05&starttime=2019-08-02T12:00:00";
    let ds_auth_200 =
        get_with_digest_auth(client, base_url, ds_auth_uri, "sysop", digest_pass).await;
    assert_eq!(ds_auth_200.status(), 200);
    let ds_auth_recs = parse_mseed_stream_records(&ds_auth_200.bytes().await.expect("bytes"));
    assert_eq!(ds_auth_recs[0].source_id, "FDSN:AM_R0F05_00_S_H_Z");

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
        .get(format!(
            "{base_url}/fdsnws/dataselect/1/query?station=NONE&nodata=404"
        ))
        .send()
        .await
        .expect("ds 404");
    assert_eq!(ds_404.status(), 404);

    let long_station = "A".repeat(2050);
    let ds_414 = client
        .get(format!(
            "{base_url}/fdsnws/dataselect/1/query?station={long_station}"
        ))
        .send()
        .await
        .expect("ds 414");
    assert_eq!(ds_414.status(), 414);

    let ds_400 = client
        .get(format!(
            "{base_url}/fdsnws/dataselect/1/query?starttime=not-a-date"
        ))
        .send()
        .await
        .expect("ds 400");
    assert_eq!(ds_400.status(), 400);

    // Reload to allow_miniseed3 = true and verify miniSEED3 output.
    write_cfg(0, true);
    run_crustcomp(crustcomp, root, &["reload", "--json"]).expect("reload mseed3");
    let ds_ms3 = client
        .get(format!(
            "{base_url}/fdsnws/dataselect/1/query?net=AM&sta=R187C&cha=EHZ&format=miniseed3"
        ))
        .send()
        .await
        .expect("ds ms3");
    assert_eq!(ds_ms3.status(), 200);
    assert_eq!(
        ds_ms3
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("application/vnd.fdsn.mseed3")
    );
    let ms3_recs = parse_mseed_stream_records(&ds_ms3.bytes().await.expect("ms3 bytes"));
    assert_eq!(ms3_recs[0].format_version, 3);
}

async fn verify_v7_event(client: &Client, base_url: &str) {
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

    let ev_updated_hi = client
        .get(format!(
            "{base_url}/fdsnws/event/1/query?format=text&updatedafter=2021-06-01T00:00:00"
        ))
        .send()
        .await
        .expect("ev updatedafter high")
        .text()
        .await
        .expect("ev updatedafter high body");
    assert!(ev_updated_hi.contains("gfz2021meng"));
    assert!(!ev_updated_hi.contains("gfz2021jtmw"));

    let ev_by_id = client
        .get(format!(
            "{base_url}/fdsnws/event/1/query?eventid=smi:org.gfz-potsdam.de/geofon/gfz2021meng"
        ))
        .send()
        .await
        .expect("ev id xml");
    assert_eq!(ev_by_id.status(), 200);
    assert!(
        ev_by_id
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.contains("application/xml"))
    );
    let ev_xml = ev_by_id.text().await.expect("ev xml");
    assert!(ev_xml.contains("quakeml") && ev_xml.contains("gfz2021meng"));

    let ev_400_mutex = client
        .get(format!(
            "{base_url}/fdsnws/event/1/query?eventid=smi:org.gfz-potsdam.de/geofon/gfz2021meng&minmag=3"
        ))
        .send()
        .await
        .expect("ev 400 mutex");
    assert_eq!(ev_400_mutex.status(), 400);

    let ev_204 = client
        .get(format!(
            "{base_url}/fdsnws/event/1/query?format=text&maxdepth=0"
        ))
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
}

async fn verify_v7_station_and_conditional(
    client: &Client,
    base_url: &str,
    crustcomp: &Path,
    root: &Path,
    write_cfg: &dyn Fn(u8, bool),
) {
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

    // Conditional requests: 200 with Last-Modified, 304 on future If-Modified-Since (text & xml)
    // and If-None-Match, 204 on non-matching FOO.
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

    let sta_cond_etag_304 = client
        .get(format!(
            "{base_url}/fdsnws/station/1/query?level=station&format=text&net=AM&sta=R187C"
        ))
        .header(IF_NONE_MATCH, etag)
        .send()
        .await
        .expect("cond etag 304");
    assert_eq!(sta_cond_etag_304.status(), 304);
    assert!(sta_cond_etag_304.headers().get(CONTENT_TYPE).is_none());

    for fmt in ["text", "xml"] {
        let sta_ims_304 = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?level=station&format={fmt}&net=AM&sta=R187C"
            ))
            .header(IF_MODIFIED_SINCE, "Wed, 01 Jan 2099 00:00:00 GMT")
            .send()
            .await
            .expect("cond ims 304");
        assert_eq!(sta_ims_304.status(), 304, "expected 304 for format={fmt}");
        assert!(sta_ims_304.headers().get(CONTENT_TYPE).is_none());
    }

    let sta_cond_204 = client
        .get(format!(
            "{base_url}/fdsnws/station/1/query?level=station&format=text&net=FOO"
        ))
        .header(IF_MODIFIED_SINCE, "Wed, 01 Jan 2099 00:00:00 GMT")
        .send()
        .await
        .expect("cond 204");
    assert_eq!(sta_cond_204.status(), 204);

    // Reload with coordinate_precision = 2 (test-station-precision.py).
    write_cfg(2, true);
    run_crustcomp(crustcomp, root, &["reload", "--json"]).expect("reload prec 2");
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
    assert!(
        sta_prec.contains("|52.33|12.99|"),
        "expected 2-decimal coords, got {sta_prec}"
    );
}

fn channel_tuples_from_station_text(body: &str) -> Vec<(String, String, String, String)> {
    let mut rows: Vec<(String, String, String, String)> = body
        .lines()
        .filter(|l| !l.trim().is_empty() && !l.starts_with('#'))
        .map(|line| {
            let cols: Vec<&str> = line.split('|').collect();
            assert!(
                cols.len() >= 4,
                "unexpected station text row '{line}' in:\n{body}"
            );
            (
                cols[0].to_string(),
                cols[1].to_string(),
                cols[2].to_string(),
                cols[3].to_string(),
            )
        })
        .collect();
    rows.sort();
    rows
}

fn replay_against_reference_v7_data(crustcomp: &Path, mkt_dir: &Path, ref_data: &Path) {
    let tmp = short_temp_dir("sc-refv7-").expect("tempdir");
    let root = tmp.path().join("root");
    let station4_xml =
        fs::read_to_string(ref_data.join("results/station-4.txt")).expect("read station-4.txt");
    init_supervisor_node(
        crustcomp,
        &root,
        mkt_dir,
        &[("station-4.xml", &station4_xml)],
        &[&["--bundle", "webservices@seedcrust"]],
    )
    .expect("init ref v7 node");

    let quakeml_dir = root.join("var/data/crust-fdsnws/quakeml");
    fs::create_dir_all(&quakeml_dir).expect("mkdir quakeml");
    fs::copy(
        ref_data.join("results/event-6.txt"),
        quakeml_dir.join("event-6.xml"),
    )
    .expect("copy event-6.txt");

    let htdigest_path = root.join("etc/fdsnws.htdigest");
    let digest_pass = format!("{}-refv7", "sysop");
    let ha1_hex = compute_digest_ha1(DigestAlgorithm::Sha256, "sysop", "fdsnws", &digest_pass);
    fs::write(&htdigest_path, format!("sysop:fdsnws:{ha1_hex}\n")).expect("write htdigest");

    let http_port = alloc_free_port().expect("http port");
    let base_url = format!("http://127.0.0.1:{http_port}");
    let write_ref_cfg = |enable_auth_restriction: bool| {
        let auth_section = if enable_auth_restriction {
            format!(
                r#"[auth]
htdigest_path = "{}"
digest_realm = "fdsnws"
digest_algorithm = "SHA-256"
restricted_stations = ["AM.R0F05"]
"#,
                htdigest_path.display()
            )
        } else {
            String::new()
        };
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

[services]
station_includerestricted_default = true
availability_includerestricted_default = false

[realtime]
enabled = false

[index]
sweep_interval_secs = 1
watch_enabled = false

[inventory]
conditional_requests = true

[events]
sweep_interval_secs = 1
watch_enabled = false

{auth_section}"#,
                ref_data.join("sds").display()
            ),
        )
        .expect("write cfg");
    };
    write_ref_cfg(false);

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
            &[
                &format!("{base_url}/fdsnws/availability/1/extent?sta=R187C&cha=EHZ"),
                &format!("{base_url}/fdsnws/availability/1/extent?sta=R187C&cha=HDF"),
                &format!("{base_url}/fdsnws/event/1/query?format=text"),
            ],
            Duration::from_secs(10),
            &root,
            "ref v7 availability + event readiness",
        )
        .await;

        verify_ref_v7_station_post_and_conditional(&client, &base_url, ref_data).await;
    });

    // Enable [auth] restricted_stations for dataselect/availability auth replay, then reload live.
    write_ref_cfg(true);
    run_crustcomp(crustcomp, &root, &["reload", "--json"]).expect("reload ref auth");

    rt.block_on(async {
        verify_ref_v7_dataselect_and_availability(&client, &base_url, ref_data, &digest_pass).await;
        verify_ref_v7_events(&client, &base_url, ref_data).await;
    });

    run_crustcomp(crustcomp, &root, &["stop"]).expect("stop ref");
}

async fn verify_ref_v7_station_post_and_conditional(
    client: &Client,
    base_url: &str,
    ref_data: &Path,
) {
    let post7 = fs::read_to_string(ref_data.join("post/station-7.txt")).expect("post 7");
    let post7_resp = client
        .post(format!("{base_url}/fdsnws/station/1/query"))
        .body(post7)
        .send()
        .await
        .expect("post 7");
    assert_eq!(post7_resp.status(), 200);
    let post7_body = post7_resp.text().await.expect("post 7 body");
    let exp7 = fs::read_to_string(ref_data.join("results/station-7.txt")).expect("res 7");
    assert_eq!(
        channel_tuples_from_station_text(&post7_body),
        channel_tuples_from_station_text(&exp7),
        "post/station-7.txt mismatch"
    );

    let post8 = fs::read_to_string(ref_data.join("post/station-8.txt")).expect("post 8");
    let post8_resp = client
        .post(format!("{base_url}/fdsnws/station/1/query"))
        .body(post8)
        .send()
        .await
        .expect("post 8");
    assert_eq!(post8_resp.status(), 200);
    let post8_body = post8_resp.text().await.expect("post 8 body");
    let exp8 = fs::read_to_string(ref_data.join("results/station-8.txt")).expect("res 8");
    assert_eq!(
        channel_tuples_from_station_text(&post8_body),
        channel_tuples_from_station_text(&exp8),
        "post/station-8.txt mismatch"
    );

    for fmt in ["text", "xml"] {
        let ims_304 = client
            .get(format!(
                "{base_url}/fdsnws/station/1/query?level=station&format={fmt}&net=AM&sta=R187C"
            ))
            .header(IF_MODIFIED_SINCE, "Wed, 01 Jan 2099 00:00:00 GMT")
            .send()
            .await
            .expect("ref ims 304");
        assert_eq!(ims_304.status(), 304, "ref conditional {fmt}");
    }
    let foo_204 = client
        .get(format!(
            "{base_url}/fdsnws/station/1/query?level=station&format=text&net=FOO"
        ))
        .header(IF_MODIFIED_SINCE, "Wed, 01 Jan 2099 00:00:00 GMT")
        .send()
        .await
        .expect("ref foo 204");
    assert_eq!(foo_204.status(), 204);
}

async fn verify_ref_v7_dataselect_and_availability(
    client: &Client,
    base_url: &str,
    ref_data: &Path,
    digest_pass: &str,
) {
    let sig = |recs: &[ParsedMseedRecord]| -> Vec<(String, i64, u32)> {
        recs.iter()
            .map(|r| (r.source_id.clone(), r.start_ns, r.sample_count))
            .collect()
    };

    for (uri, golden_file) in [
        (
            "/fdsnws/dataselect/1/query?channel=EHZ",
            "results/dataselect-2.mseed",
        ),
        (
            "/fdsnws/dataselect/1/query?net=AM&sta=R187C&loc=00&cha=EHZ&starttime=2019-08-02T18:00:30&endtime=2019-08-02T18:00:40",
            "results/dataselect-3.mseed",
        ),
    ] {
        let resp = client
            .get(format!("{base_url}{uri}"))
            .send()
            .await
            .expect("ref ds");
        assert_eq!(resp.status(), 200, "ref ds {uri}");
        let got = parse_mseed_stream_records(&resp.bytes().await.expect("ds bytes"));
        let exp =
            parse_mseed_stream_records(&fs::read(ref_data.join(golden_file)).expect("golden"));
        assert_eq!(sig(&got), sig(&exp), "dataselect golden mismatch for {uri}");
    }

    let auth_ds = get_with_digest_auth(
        client,
        base_url,
        "/fdsnws/dataselect/1/queryauth?network=AM&station=R0F05&starttime=2019-08-02T12:00:00",
        "sysop",
        digest_pass,
    )
    .await;
    assert_eq!(auth_ds.status(), 200);
    let got_auth = parse_mseed_stream_records(&auth_ds.bytes().await.expect("auth ds bytes"));
    let exp_auth = parse_mseed_stream_records(
        &fs::read(ref_data.join("results/dataselect-4.mseed")).expect("dataselect-4"),
    );
    assert_eq!(sig(&got_auth), sig(&exp_auth), "dataselect-4 mismatch");

    // Availability checks against reference SDS
    let av_csv = client
        .get(format!(
            "{base_url}/fdsnws/availability/1/query?net=AM&format=geocsv&show=latestupdate"
        ))
        .send()
        .await
        .expect("ref av geocsv");
    assert_eq!(av_csv.status(), 200);
    let av_csv_txt = av_csv.text().await.expect("av csv txt");
    assert!(
        av_csv_txt.contains("AM|R187C|00|HDF|D|100.0|2019-08-02T17:59:58.364000Z|"),
        "unexpected ref av geocsv:\n{av_csv_txt}"
    );
    assert!(
        av_csv_txt.contains("AM|R187C|00|EHZ|D|100.0|2019-08-02T17:59:59.354000Z|"),
        "unexpected ref av geocsv:\n{av_csv_txt}"
    );

    let av_req = client
        .get(format!(
            "{base_url}/fdsnws/availability/1/query?net=AM&format=request"
        ))
        .send()
        .await
        .expect("ref av req")
        .text()
        .await
        .expect("ref av req body");
    assert!(av_req.contains("AM R187C 00 HDF 2019-08-02T17:59:58.364000Z"));
    assert!(av_req.contains("AM R187C 00 EHZ 2019-08-02T17:59:59.354000Z"));

    let av_json: Value = client
        .get(format!(
            "{base_url}/fdsnws/availability/1/query?net=AM&format=json&show=latestupdate"
        ))
        .send()
        .await
        .expect("ref av json")
        .json()
        .await
        .expect("ref av json parse");
    assert!(
        !av_json["datasources"]
            .as_array()
            .expect("datasources")
            .is_empty()
    );

    let auth_av = get_with_digest_auth(
        client,
        base_url,
        "/fdsnws/availability/1/extentauth?station=R0F05&orderby=latestupdate_desc&includerestricted=true&format=geocsv",
        "sysop",
        digest_pass,
    )
    .await;
    assert_eq!(auth_av.status(), 200);
    let auth_av_body = auth_av.text().await.expect("auth av body");
    assert!(
        auth_av_body.contains("AM|R0F05|00|SHZ|D|50.0|2019-08-02T17:59:58."),
        "unexpected auth extent geocsv:\n{auth_av_body}"
    );
    assert!(
        auth_av_body.contains("|1|RESTRICTED"),
        "expected RESTRICTED row in auth extent geocsv:\n{auth_av_body}"
    );
}

async fn verify_ref_v7_events(client: &Client, base_url: &str, ref_data: &Path) {
    let event_ids_from_text = |txt: &str| -> BTreeSet<String> {
        txt.lines()
            .filter(|l| !l.trim().is_empty() && !l.starts_with('#'))
            .filter_map(|l| {
                l.split('|')
                    .next()
                    .map(|id| id.rsplit('/').next().unwrap_or(id).to_string())
            })
            .collect()
    };

    // In QuakeML `results/event-6.txt`, `gfz2021jtmw`'s latest creationTime is
    // `2021-05-19T19:15:35.241457Z`; verify strict `updated_ns > updatedafter` semantics.
    for (qs, golden) in [
        (
            "updatedafter=2021-05-19T19:15:35.241457",
            "results/event-updatedafter-2.txt",
        ),
        (
            "updatedafter=2021-05-19T19:15:35.241456",
            "results/event-updatedafter-3.txt",
        ),
    ] {
        let body = client
            .get(format!("{base_url}/fdsnws/event/1/query?format=text&{qs}"))
            .send()
            .await
            .expect("ref ev updatedafter")
            .text()
            .await
            .expect("ref ev body");
        let exp = fs::read_to_string(ref_data.join(golden)).expect("golden ev");
        assert_eq!(
            event_ids_from_text(&body),
            event_ids_from_text(&exp),
            "event golden mismatch for {qs}"
        );
    }

    let ev_resp = client
        .get(format!(
            "{base_url}/fdsnws/event/1/query?format=text&minmag=3&mindepth=20&minlon=150"
        ))
        .send()
        .await
        .expect("ref ev");
    assert_eq!(ev_resp.status(), 200);
    let ev_body = ev_resp.text().await.expect("ev body");
    assert!(ev_body.contains("gfz2021meng"));
    assert!(ev_body.contains("rs2019qsodmc"));
}

async fn wait_urls_ready_async(
    client: &Client,
    urls: &[&str],
    timeout: Duration,
    log_root: &Path,
    desc: &str,
) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let mut all_ok = true;
        for url in urls {
            match client.get(*url).send().await {
                Ok(resp) if resp.status() == 200 => {}
                _ => {
                    all_ok = false;
                    break;
                }
            }
        }
        if all_ok {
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
        let manifest_path = ws.join("plugins").join(name).join("plugin.toml");
        let manifest_raw = fs::read_to_string(&manifest_path).expect("read plugin.toml");
        let manifest = PluginManifest::from_toml_str(&manifest_path, &manifest_raw)
            .expect("parse plugin.toml");
        let archive_path = ws.join(format!("dist/{name}-{}.tar.zst", manifest.version));
        let archive_bytes = fs::metadata(&archive_path).map(|m| m.len()).unwrap_or(0);
        println!(
            "BENCH_SIZE: {name} stripped={stripped_bytes} bytes dist_archive={archive_bytes} bytes"
        );
    }

    // 2. Measure idle VmRSS across all 4 release plugins under crustcompd (full Bundle).
    let mkt_dir = tmp.path().join("mkt");
    build_temp_marketplace(&crustcomp, &ws, &mkt_dir, &ALL_PLUGINS, true)
        .expect("build release mkt");

    let root = tmp.path().join("root");
    let bench_inv = stationxml_payload(false);
    init_supervisor_node(
        &crustcomp,
        &root,
        &mkt_dir,
        &[("stations.xml", &bench_inv)],
        &[&["--bundle", "full@seedcrust"]],
    )
    .expect("init bench full");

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
            &[&format!("{base_url}/fdsnws/availability/1/extent")],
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
