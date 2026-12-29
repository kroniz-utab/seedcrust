use std::collections::HashMap;
use std::fs;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use crust_config::{CrustRoot, init_root};
use crust_inventory::sync_inventory;
use crust_ipc::ShmRingWriter;
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2};
use crust_plugin_sdk::{ControlRequest, PluginContext, PluginRuntime, send_control_request};
use crust_recordstream::{SeedLinkEndpoint, WaveformEnvelope};
use crust_slink_proto::{
    HelloResponse, InfoLevel, ProtocolVersion, ServerAction, ServerSession, V4Frame,
    chunk_v3_info_xml,
};
use crust_watcher::config::{PollingConfig, TargetConfig, WatcherConfig};
use crust_watcher::http::{SharedStore, build_router};
use crust_watcher::ingest::{poll_seedlink_once, run_persistence_loop, run_target_loop};
use crust_watcher::persistence::{load_state, save_state_atomic, state_file_path};
use crust_watcher::runtime::WatcherHooks;
use crust_watcher::state::{InventoryLookup, WatcherStore};
use serde_json::Value;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

struct HttpReply {
    status: u16,
    headers: HashMap<String, String>,
    body: String,
}

async fn http_request(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    req_headers: &[(&str, &str)],
) -> HttpReply {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    let mut raw = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    for (k, v) in req_headers {
        raw.push_str(&format!("{k}: {v}\r\n"));
    }
    raw.push_str("\r\n");
    stream.write_all(raw.as_bytes()).await.expect("write http");

    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read http");
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").expect("split http");
    let mut lines = head.lines();
    let status_line = lines.next().expect("status line");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("parse status");
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    HttpReply {
        status,
        headers,
        body: body.to_string(),
    }
}

async fn spawn_http_server(store: SharedStore) -> (std::net::SocketAddr, watch::Sender<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind http");
    let addr = listener.local_addr().expect("addr");
    let (tx, mut rx) = watch::channel(false);
    tokio::spawn(async move {
        let app = build_router(store);
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                while !*rx.borrow() {
                    if rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
    });
    (addr, tx)
}

async fn spawn_mock_info_server(
    v4: bool,
    info_streams_payload: String,
    info_gaps_payload: Option<String>,
) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock sl");
    let port = listener.local_addr().expect("port").port();
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let streams_body = info_streams_payload.clone();
            let gaps_body = info_gaps_payload.clone();
            tokio::spawn(async move {
                let mut session = ServerSession::new(false).with_single_station("IU_ANMO");
                let mut buf = Vec::new();
                let mut tmp = [0u8; 2048];
                loop {
                    while let Some((line_bytes, _, consumed)) =
                        crust_slink_proto::try_read_command_line(&buf)
                    {
                        let line = String::from_utf8_lossy(line_bytes).into_owned();
                        buf.drain(..consumed);
                        for act in session.handle_command(&line) {
                            match act {
                                ServerAction::SendHello => {
                                    let caps = if v4 {
                                        vec!["SLPROTO:4.0".into(), "SLPROTO:3.1".into()]
                                    } else {
                                        vec!["SLPROTO:3.1".into(), "CAP".into()]
                                    };
                                    let hello = HelloResponse {
                                        software: "SeedLink mock".into(),
                                        organization: "Test".into(),
                                        capabilities: caps,
                                    };
                                    if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    let wire = match session.protocol {
                                        ProtocolVersion::V3_1 => rep.to_wire_v3(),
                                        ProtocolVersion::V4_0 => rep.to_wire_v4(),
                                    };
                                    if tcp.write_all(wire.as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendInfo { level, .. } => match session.protocol {
                                    ProtocolVersion::V3_1 => {
                                        let xml = match level {
                                            InfoLevel::Gaps => gaps_body
                                                .clone()
                                                .unwrap_or_else(|| streams_body.clone()),
                                            _ => streams_body.clone(),
                                        };
                                        for frame in chunk_v3_info_xml(xml.as_bytes()).unwrap() {
                                            if tcp
                                                .write_all(&frame.encode().unwrap())
                                                .await
                                                .is_err()
                                            {
                                                return;
                                            }
                                        }
                                    }
                                    ProtocolVersion::V4_0 => {
                                        if level == InfoLevel::Gaps {
                                            let err = V4Frame::json_error(
                                                    1,
                                                    "",
                                                    br#"{"code":"UNSUPPORTED","message":"GAPS removed in v4"}"#
                                                        .to_vec(),
                                                );
                                            let _ = tcp.write_all(&err.encode().unwrap()).await;
                                        } else {
                                            let frame = V4Frame::json_info(
                                                1,
                                                streams_body.as_bytes().to_vec(),
                                            );
                                            if tcp
                                                .write_all(&frame.encode().unwrap())
                                                .await
                                                .is_err()
                                            {
                                                return;
                                            }
                                        }
                                    }
                                },
                                ServerAction::Close => return,
                                _ => {}
                            }
                        }
                    }
                    match tcp.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
            });
        }
    });
    port
}

fn setup_test_root_with_inventory() -> (TempDir, CrustRoot) {
    let dir = TempDir::new().expect("tempdir");
    let root = CrustRoot::from_path(dir.path()).expect("root");
    init_root(&root).expect("init_root");

    let stationxml = r#"<?xml version="1.0" encoding="UTF-8"?>
<FDSNStationXML xmlns="http://www.fdsn.org/xml/station/1" schemaVersion="1.1">
  <Source>TEST</Source>
  <Created>2026-01-01T00:00:00Z</Created>
  <Network code="IU">
    <Station code="ANMO">
      <Latitude>34.9459</Latitude>
      <Longitude>-106.4572</Longitude>
      <Elevation>1820.0</Elevation>
      <Site><Name>Albuquerque, New Mexico</Name></Site>
    </Station>
  </Network>
  <Network code="GE">
    <Station code="APE">
      <Latitude>37.0728</Latitude>
      <Longitude>25.5230</Longitude>
      <Elevation>620.0</Elevation>
      <Site><Name>Apiranthos, Greece</Name></Site>
    </Station>
  </Network>
</FDSNStationXML>"#;
    fs::write(root.inventory_dir().join("stations.xml"), stationxml).expect("write stationxml");
    sync_inventory(&root).expect("sync_inventory");

    // Tag GE.APE with "island" and IU.ANMO with "continent"
    fs::write(
        root.stations_dir().join("GE_APE.toml"),
        "tags = [\"island\", \"mediterranean\"]\n",
    )
    .expect("write GE_APE binding");
    fs::write(
        root.stations_dir().join("IU_ANMO.toml"),
        "tags = [\"continent\"]\n",
    )
    .expect("write IU_ANMO binding");

    (dir, root)
}

#[tokio::test]
async fn dual_v3_v4_info_ingestion_inventory_scope_endpoints_metrics_and_auth() {
    let (_dir, root) = setup_test_root_with_inventory();
    let ctx = PluginContext::load_with_root(root.clone(), "crust-watcher").expect("load ctx");
    let inv = InventoryLookup::from_context(&ctx);

    let v3_gaps_xml = r#"<seedlink software="SeedLink v3.1" organization="GFZ" started="2026/11/24 00:00:00.0000">
  <station name="APE" network="GE" description="Apiranthos" begin_seq="000001" end_seq="000010" stream_check="enabled">
    <stream location="00" seedname="HHZ" type="D" begin_time="2026/11/24 05:00:00.0000" end_time="2026/11/24 05:59:50.0000" begin_recno="000001" end_recno="000010" gap_check="enabled" gap_treshold="1000">
      <gap begin_time="2026/11/24 05:10:00.0000" end_time="2026/11/24 05:10:30.0000"/>
    </stream>
    <stream location="00" seedname="LHZ" type="D" begin_time="2026/11/24 05:00:00.0000" end_time="2026/11/24 05:50:00.0000" begin_recno="000001" end_recno="000005" gap_check="disabled" gap_treshold="1000"/>
  </station>
</seedlink>"#.to_string();

    let v4_json = r#"{
  "software": "SeedLink v4.0",
  "organization": "IRIS",
  "station": [
    {
      "id": "IU_ANMO",
      "description": "Albuquerque",
      "start_seq": 1,
      "end_seq": 20,
      "stream": [
        {
          "id": "00_B_H_Z",
          "format": "3D",
          "start_time": "2026-11-24T05:00:00Z",
          "end_time": "2026-11-24T05:59:55Z"
        }
      ]
    },
    {
      "id": "XX_SKIP",
      "description": "Filtered out by target",
      "start_seq": 1,
      "end_seq": 2,
      "stream": [
        {
          "id": "00_H_H_Z",
          "format": "2D",
          "start_time": "2026-11-24T05:00:00Z",
          "end_time": "2026-11-24T05:59:55Z"
        }
      ]
    }
  ]
}"#
    .to_string();

    let v3_port = spawn_mock_info_server(false, v3_gaps_xml.clone(), Some(v3_gaps_xml)).await;
    let v4_port = spawn_mock_info_server(true, v4_json, None).await;

    let t1 = TargetConfig {
        name: "v3-ge".into(),
        endpoint: format!("slink://127.0.0.1:{v3_port}"),
        group: Some("europe".into()),
        ..Default::default()
    };
    let t2 = TargetConfig {
        name: "v4-iu".into(),
        endpoint: format!("slink://127.0.0.1:{v4_port}"),
        stations: vec!["IU_*".into()],
        group: Some("americas".into()),
        ..Default::default()
    };

    let cfg = WatcherConfig {
        targets: vec![t1.clone(), t2.clone()],
        ..Default::default()
    };

    let store: SharedStore = Arc::new(RwLock::new(WatcherStore::new(cfg, inv)));

    poll_seedlink_once(
        &SeedLinkEndpoint::plaintext("127.0.0.1", v3_port),
        &t1,
        Duration::from_secs(5),
        true,
        &store,
    )
    .await
    .expect("poll v3");

    poll_seedlink_once(
        &SeedLinkEndpoint::plaintext("127.0.0.1", v4_port),
        &t2,
        Duration::from_secs(5),
        true,
        &store,
    )
    .await
    .expect("poll v4");

    let (addr, shutdown_tx) = spawn_http_server(Arc::clone(&store)).await;

    // 1. Healthz
    let h = http_request(addr, "GET", "/healthz", &[]).await;
    assert_eq!(h.status, 200);
    let h_json: Value = serde_json::from_str(&h.body).unwrap();
    assert_eq!(h_json["status"], "ok");
    assert_eq!(h_json["targets_total"], 2);
    assert_eq!(h_json["targets_healthy"], 2);

    // 2. Metrics disabled by default -> 404
    let m_off = http_request(addr, "GET", "/metrics", &[]).await;
    assert_eq!(m_off.status, 404);

    // 3. Stations list + MmapInventory coordinates + per-target filter excluded XX_SKIP
    let s_all = http_request(addr, "GET", "/api/v1/stations", &[]).await;
    assert_eq!(s_all.status, 200);
    let s_json: Value = serde_json::from_str(&s_all.body).unwrap();
    assert_eq!(s_json["count"], 2);
    assert_eq!(s_json["stations"][0]["id"], "GE_APE");
    assert!(
        (s_json["stations"][0]["coordinates"]["lat"]
            .as_f64()
            .unwrap()
            - 37.0728)
            .abs()
            < 1e-4
    );
    assert_eq!(s_json["stations"][1]["id"], "IU_ANMO");
    assert!(
        (s_json["stations"][1]["coordinates"]["elev"]
            .as_f64()
            .unwrap()
            - 1820.0)
            .abs()
            < 1e-4
    );

    // 4. Query filters: tag, group, net, sta
    let by_tag = http_request(addr, "GET", "/api/v1/stations?tag=island", &[]).await;
    let by_tag_json: Value = serde_json::from_str(&by_tag.body).unwrap();
    assert_eq!(by_tag_json["count"], 1);
    assert_eq!(by_tag_json["stations"][0]["id"], "GE_APE");

    let by_group = http_request(addr, "GET", "/api/v1/stations?group=americas", &[]).await;
    let by_group_json: Value = serde_json::from_str(&by_group.body).unwrap();
    assert_eq!(by_group_json["count"], 1);
    assert_eq!(by_group_json["stations"][0]["id"], "IU_ANMO");

    // 5. Underscore routing {net}_{sta} vs dot rejection
    let detail_ok = http_request(addr, "GET", "/api/v1/stations/GE_APE", &[]).await;
    assert_eq!(detail_ok.status, 200);
    let detail_json: Value = serde_json::from_str(&detail_ok.body).unwrap();
    assert_eq!(detail_json["streams"].as_array().unwrap().len(), 2);
    assert_eq!(detail_json["gaps"].as_array().unwrap().len(), 1);

    let detail_dot = http_request(addr, "GET", "/api/v1/stations/GE.APE", &[]).await;
    assert_eq!(detail_dot.status, 400);

    // 6. Streams and Gaps endpoints
    let streams = http_request(addr, "GET", "/api/v1/streams?band=HH", &[]).await;
    let streams_json: Value = serde_json::from_str(&streams.body).unwrap();
    assert_eq!(streams_json["count"], 1);
    assert_eq!(streams_json["streams"][0]["channel"], "HHZ");

    let gaps = http_request(addr, "GET", "/api/v1/gaps", &[]).await;
    let gaps_json: Value = serde_json::from_str(&gaps.body).unwrap();
    assert_eq!(gaps_json["count"], 1);
    assert!((gaps_json["gaps"][0]["duration_secs"].as_f64().unwrap() - 30.0).abs() < 1e-6);

    // 7. ScopeFilter restricts visible stations across summary, stations, detail, streams, gaps, metrics
    store
        .write()
        .unwrap()
        .visibility
        .set_scope(&["tag:island".into()])
        .unwrap();

    let scoped_summary = http_request(addr, "GET", "/api/v1/summary", &[]).await;
    let scoped_summary_json: Value = serde_json::from_str(&scoped_summary.body).unwrap();
    assert_eq!(scoped_summary_json["total_stations"], 1);

    let hidden_detail = http_request(addr, "GET", "/api/v1/stations/IU_ANMO", &[]).await;
    assert_eq!(hidden_detail.status, 404);

    // 8. Enable Prometheus /metrics -> 200 OpenMetrics, respects ScopeFilter
    store.write().unwrap().config.metrics.prometheus_enabled = true;
    let m_on = http_request(addr, "GET", "/metrics", &[]).await;
    assert_eq!(m_on.status, 200);
    assert!(
        m_on.body
            .contains("crust_watcher_station_data_latency_seconds")
    );
    assert!(m_on.body.contains("station=\"APE\""));
    assert!(!m_on.body.contains("station=\"ANMO\""));

    // 9. Bearer + X-API-Key + CORS enforcement
    {
        let mut g = store.write().unwrap();
        g.config.http.bearer_token = Some("secret-bearer-token".into());
        g.config.http.api_key = Some("secret-api-key".into());
        g.config.http.cors_allowed_origins = vec!["https://noc.example.org".into()];
    }

    // /healthz stays open
    assert_eq!(http_request(addr, "GET", "/healthz", &[]).await.status, 200);
    // Missing/wrong credentials -> 401
    assert_eq!(
        http_request(addr, "GET", "/api/v1/stations", &[])
            .await
            .status,
        401
    );
    assert_eq!(
        http_request(
            addr,
            "GET",
            "/api/v1/stations",
            &[("Authorization", "Bearer wrong")]
        )
        .await
        .status,
        401
    );
    // Valid Bearer + allowed Origin
    let authed_bearer = http_request(
        addr,
        "GET",
        "/api/v1/stations",
        &[
            ("Authorization", "Bearer secret-bearer-token"),
            ("Origin", "https://noc.example.org"),
        ],
    )
    .await;
    assert_eq!(authed_bearer.status, 200);
    assert_eq!(
        authed_bearer
            .headers
            .get("access-control-allow-origin")
            .map(String::as_str),
        Some("https://noc.example.org")
    );
    // Valid X-API-Key + disallowed Origin (no ACAO header)
    let authed_key = http_request(
        addr,
        "GET",
        "/api/v1/stations",
        &[
            ("X-API-Key", "secret-api-key"),
            ("Origin", "https://evil.example.org"),
        ],
    )
    .await;
    assert_eq!(authed_key.status, 200);
    assert!(
        !authed_key
            .headers
            .contains_key("access-control-allow-origin")
    );

    // CORS preflight OPTIONS
    let preflight_ok = http_request(
        addr,
        "OPTIONS",
        "/api/v1/stations",
        &[("Origin", "https://noc.example.org")],
    )
    .await;
    assert_eq!(preflight_ok.status, 204);
    let preflight_bad = http_request(
        addr,
        "OPTIONS",
        "/api/v1/stations",
        &[("Origin", "https://evil.example.org")],
    )
    .await;
    assert_eq!(preflight_bad.status, 403);

    // 10. Atomic state.json persistence & restart recovery
    let spath = state_file_path(&root);
    let snap = store
        .read()
        .unwrap()
        .snapshot_for_persistence(1_795_500_000_000_000_000);
    save_state_atomic(&spath, &snap).expect("save state.json");
    assert!(!spath.with_file_name("state.json.tmp").exists());

    let loaded = load_state(&spath).expect("load state").expect("some state");
    let mut restored_store =
        WatcherStore::new(WatcherConfig::default(), InventoryLookup::default());
    restored_store.restore_from_persistence(loaded);
    assert_eq!(restored_store.stations.len(), 2);
    assert_eq!(restored_store.streams.len(), 3);

    let _ = shutdown_tx.send(true);
}

#[tokio::test]
async fn shm_live_ingestion_updates_last_data_and_last_feed() {
    let dir = TempDir::new().expect("tempdir");
    let shm_path = dir.path().join("wave.shm");
    let mut writer = ShmRingWriter::create(&shm_path, 4, 4352).expect("create shm");

    let sid = SourceId::from_nslc("GE", "APE", "00", "HHZ").unwrap();
    let t = NsTime::from_ymd_hms_ns(2026, 11, 24, 5, 0, 0, 0).unwrap();
    let mut opts = PackOptions::new(sid, t, 100.0);
    opts.encoding = Encoding::Steim2;
    opts.record_len = 512;
    let rec = pack_v2(&opts, SampleSlice::I32(&[1, 2, 3, 4]))
        .unwrap()
        .0
        .pop()
        .unwrap();
    let env = WaveformEnvelope::from_mseed_record(1, rec).unwrap();
    let frame = env.to_ipc_frame().unwrap();
    writer.write_frame(&frame).expect("push shm frame");

    let target = TargetConfig {
        name: "local-shm".into(),
        endpoint: format!("shm://{}", shm_path.display()),
        live_stream: true,
        ..Default::default()
    };
    let cfg = WatcherConfig {
        targets: vec![target.clone()],
        ..Default::default()
    };
    let store: SharedStore = Arc::new(RwLock::new(WatcherStore::new(
        cfg,
        InventoryLookup::default(),
    )));

    let (stop_tx, stop_rx) = watch::channel(false);
    let bg_store = Arc::clone(&store);
    let handle = tokio::spawn(async move {
        run_target_loop(
            target,
            shm_path,
            PollingConfig {
                interval_secs: 60,
                io_timeout_secs: 2,
                fetch_gaps: false,
                persist_interval_secs: 60,
            },
            bg_store,
            stop_rx,
        )
        .await;
    });

    for _ in 0..50 {
        if !store.read().unwrap().streams.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = stop_tx.send(true);
    let _ = handle.await;

    let guard = store.read().unwrap();
    assert_eq!(guard.stations.len(), 1);
    assert_eq!(guard.streams.len(), 1);
    let strm = guard.streams.values().next().unwrap();
    assert!(strm.last_data_ns.is_some());
    assert!(strm.last_feed_ns.is_some());
    assert!(strm.last_feed_ns.unwrap() > strm.last_data_ns.unwrap());
}

#[test]
fn plugin_runtime_uds_hooks_bridge_scope_assign_reload_and_shutdown() {
    let (_dir, root) = setup_test_root_with_inventory();
    fs::create_dir_all(root.var_run_dir()).expect("var/run");

    let ctx = PluginContext::load_with_root(root.clone(), "crust-watcher").expect("ctx");
    let cfg: WatcherConfig = ctx.config().deserialize().expect("cfg");
    let inv = InventoryLookup::from_context(&ctx);
    let store: SharedStore = Arc::new(RwLock::new(WatcherStore::new(cfg, inv)));

    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let hooks = WatcherHooks::new(Arc::clone(&store), reload_tx, shutdown_tx);

    let mut rt = PluginRuntime::with_hooks(ctx, Box::new(hooks)).expect("runtime");
    rt.bind().expect("bind");
    let sock = rt.socket_path().to_path_buf();

    let t = std::thread::spawn(move || rt.run().map_err(|e| e.to_string()));

    let resp = send_control_request(
        &sock,
        "test-ctl",
        &ControlRequest::SetScope {
            rules: vec!["tag:island".into()],
        },
    )
    .expect("set scope");
    assert!(resp.ok);
    assert_eq!(resp.visible_stations, vec!["GE.APE".to_string()]);

    let resp = send_control_request(
        &sock,
        "test-ctl",
        &ControlRequest::AssignStations {
            generation: 1,
            stations: vec!["GE.APE".into()],
        },
    )
    .expect("assign");
    assert!(resp.ok);

    let resp = send_control_request(
        &sock,
        "test-ctl",
        &ControlRequest::UnassignStations {
            generation: 2,
            stations: vec!["GE.APE".into()],
        },
    )
    .expect("unassign");
    assert!(resp.ok);
    assert!(resp.visible_stations.is_empty());

    let resp = send_control_request(&sock, "test-ctl", &ControlRequest::Reload).expect("reload");
    assert!(resp.ok);
    assert_eq!(*reload_rx.borrow(), 1);

    let resp =
        send_control_request(&sock, "test-ctl", &ControlRequest::Shutdown).expect("shutdown");
    assert!(resp.ok);

    t.join().expect("join runtime").expect("runtime clean exit");
    assert!(*shutdown_rx.borrow());
}

#[test]
fn plugin_manifest_and_defaults_toml_parse_cleanly() {
    let manifest_raw = include_str!("../plugin.toml");
    let manifest: toml::Value = toml::from_str(manifest_raw).expect("parse plugin.toml");
    assert_eq!(manifest["name"].as_str(), Some("crust-watcher"));
    assert_eq!(
        manifest["version"].as_str(),
        Some(env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(manifest["entrypoint"].as_str(), Some("crust-watcher"));
    assert_eq!(manifest["crustcomp_api"].as_str(), Some("^0.1.0"));
    assert_eq!(manifest["ipc_proto"].as_str(), Some("1.0"));
    assert_eq!(manifest["os"].as_str(), Some("linux"));
    assert_eq!(manifest["arch"].as_str(), Some("x86_64"));
    assert_eq!(manifest["dependencies"].as_array().map(Vec::len), Some(0));
    assert_eq!(manifest["provides"].as_array().map(Vec::len), Some(0));
    let consumes: Vec<&str> = manifest["consumes"]
        .as_array()
        .expect("consumes")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert_eq!(consumes, vec!["waveform-shm", "seedlink-server"]);

    let defaults_raw = include_str!("../defaults.toml");
    let cfg: WatcherConfig = toml::from_str(defaults_raw).expect("parse defaults.toml");
    assert_eq!(cfg.http.bind, "127.0.0.1:18080");
    assert!(!cfg.metrics.prometheus_enabled);
    assert_eq!(cfg.targets.len(), 1);
    assert_eq!(cfg.targets[0].effective_stations(), &["*".to_string()]);
}

#[tokio::test]
async fn issue72_live_target_loop_does_not_cancel_seedlink_backoff_or_slow_handshake_on_info_tick()
{
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::Mutex;

    let sid_iu = SourceId::from_nslc("IU", "ANMO", "00", "BHZ").unwrap();
    let t0 = NsTime::from_ymd_hms_ns(2026, 11, 24, 5, 0, 0, 0).unwrap();
    let mut opts_iu = PackOptions::new(sid_iu, t0, 100.0);
    opts_iu.encoding = Encoding::Steim2;
    opts_iu.record_len = 512;
    let rec_iu = pack_v2(&opts_iu, SampleSlice::I32(&[1, 2, 3, 4]))
        .unwrap()
        .0
        .pop()
        .unwrap();

    let sid_ge = SourceId::from_nslc("GE", "APE", "00", "HHZ").unwrap();
    let mut opts_ge = PackOptions::new(sid_ge, t0, 100.0);
    opts_ge.encoding = Encoding::Steim2;
    opts_ge.record_len = 512;
    let rec_ge = pack_v2(&opts_ge, SampleSlice::I32(&[5, 6, 7, 8]))
        .unwrap()
        .0
        .pop()
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().unwrap().port();

    let conns = Arc::new(AtomicUsize::new(0));
    let conn1_info_calls = Arc::new(AtomicUsize::new(0));
    let aborted_handshakes = Arc::new(AtomicUsize::new(0));
    let disconnect_at: Arc<Mutex<Option<tokio::time::Instant>>> = Arc::new(Mutex::new(None));
    let reconnect_at: Arc<Mutex<Option<tokio::time::Instant>>> = Arc::new(Mutex::new(None));
    let test_done = Arc::new(AtomicBool::new(false));

    let conns_bg = Arc::clone(&conns);
    let conn1_info_bg = Arc::clone(&conn1_info_calls);
    let aborted_bg = Arc::clone(&aborted_handshakes);
    let disc_bg = Arc::clone(&disconnect_at);
    let reconn_bg = Arc::clone(&reconnect_at);
    let done_bg = Arc::clone(&test_done);

    let srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let rec_iu = rec_iu.clone();
            let rec_ge = rec_ge.clone();
            let conns_bg = Arc::clone(&conns_bg);
            let conn1_info_bg = Arc::clone(&conn1_info_bg);
            let aborted_bg = Arc::clone(&aborted_bg);
            let disc_bg = Arc::clone(&disc_bg);
            let reconn_bg = Arc::clone(&reconn_bg);
            let done_bg = Arc::clone(&done_bg);

            tokio::spawn(async move {
                let mut session = ServerSession::new(false);
                let mut buf = Vec::new();
                let mut tmp = [0u8; 2048];
                let mut in_handshake = true;
                let mut conn_idx: usize = 0;
                let mut disconnect_deadline: Option<tokio::time::Instant> = None;

                loop {
                    while let Some((line_bytes, _, consumed)) =
                        crust_slink_proto::try_read_command_line(&buf)
                    {
                        let line = String::from_utf8_lossy(line_bytes).into_owned();
                        buf.drain(..consumed);
                        for act in session.handle_command(&line) {
                            match act {
                                ServerAction::SendHello => {
                                    if conn_idx == 0 {
                                        conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
                                        if conn_idx == 2 {
                                            let mut g = reconn_bg.lock().await;
                                            if g.is_none() {
                                                *g = Some(tokio::time::Instant::now());
                                            }
                                        }
                                    }
                                    if conn_idx >= 2 {
                                        tokio::time::sleep(Duration::from_millis(280)).await;
                                    }
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (watcher mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec!["SLPROTO:4.0".into()],
                                    };
                                    if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        if in_handshake && !done_bg.load(Ordering::SeqCst) {
                                            aborted_bg.fetch_add(1, Ordering::SeqCst);
                                        }
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    if conn_idx == 0 {
                                        // Ignore stray non-SeedLink HTTP/port probes before HELLO.
                                        return;
                                    }
                                    if conn_idx >= 2 {
                                        tokio::time::sleep(Duration::from_millis(280)).await;
                                    }
                                    if tcp.write_all(rep.to_wire_v4().as_bytes()).await.is_err() {
                                        if in_handshake && !done_bg.load(Ordering::SeqCst) {
                                            aborted_bg.fetch_add(1, Ordering::SeqCst);
                                        }
                                        return;
                                    }
                                }
                                ServerAction::SendInfo { level, .. } => {
                                    if conn_idx == 0 {
                                        return;
                                    }
                                    if conn_idx == 1 && level == InfoLevel::Streams {
                                        conn1_info_bg.fetch_add(1, Ordering::SeqCst);
                                    }
                                    let body = if level == InfoLevel::Streams {
                                        r#"{"software":"mock","station":[{"id":"IU_ANMO","stream":[{"id":"00_B_H_Z","format":"2","earliest":"2026-11-24T05:00:00Z","latest":"2026-11-24T05:00:01Z"}]}]}"#
                                    } else {
                                        r#"{"software":"mock"}"#
                                    };
                                    let frame = V4Frame::json_info(1, body.as_bytes().to_vec());
                                    if tcp.write_all(&frame.encode().unwrap()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { .. } => {
                                    if conn_idx == 0 {
                                        return;
                                    }
                                    in_handshake = false;
                                    if conn_idx == 1 {
                                        let pkt =
                                            V4Frame::mseed_data(2, 1, "IU_ANMO", rec_iu.clone())
                                                .unwrap()
                                                .encode()
                                                .unwrap();
                                        let _ = tcp.write_all(&pkt).await;
                                        disconnect_deadline = Some(
                                            tokio::time::Instant::now()
                                                + Duration::from_millis(250),
                                        );
                                    } else {
                                        let pkt =
                                            V4Frame::mseed_data(2, 2, "GE_APE", rec_ge.clone())
                                                .unwrap()
                                                .encode()
                                                .unwrap();
                                        if tcp.write_all(&pkt).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_) | ServerAction::SendCat => {}
                            }
                        }
                    }
                    if done_bg.load(Ordering::SeqCst) {
                        return;
                    }
                    tokio::select! {
                        _ = async {
                            if let Some(dl) = disconnect_deadline {
                                tokio::time::sleep_until(dl).await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        }, if disconnect_deadline.is_some() => {
                            *disc_bg.lock().await = Some(tokio::time::Instant::now());
                            return;
                        }
                        res = tcp.read(&mut tmp) => {
                            match res {
                                Ok(0) | Err(_) => {
                                    if conn_idx > 0 && in_handshake && !done_bg.load(Ordering::SeqCst) {
                                        aborted_bg.fetch_add(1, Ordering::SeqCst);
                                    }
                                    return;
                                }
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        }
                    }
                }
            });
        }
    });

    let dir = TempDir::new().expect("tempdir");
    let dummy_shm = dir.path().join("unused.shm");
    let target = TargetConfig {
        name: "live-slink".into(),
        endpoint: format!("slink://127.0.0.1:{port}"),
        live_stream: true,
        ..Default::default()
    };
    let cfg = WatcherConfig {
        targets: vec![target.clone()],
        ..Default::default()
    };
    let store: SharedStore = Arc::new(RwLock::new(WatcherStore::new(
        cfg,
        InventoryLookup::default(),
    )));

    let (stop_tx, stop_rx) = watch::channel(false);
    let bg_store = Arc::clone(&store);
    let handle = tokio::spawn(async move {
        run_target_loop(
            target,
            dummy_shm,
            PollingConfig {
                interval_secs: 1,
                io_timeout_secs: 5,
                fetch_gaps: false,
                persist_interval_secs: 60,
            },
            bg_store,
            stop_rx,
        )
        .await;
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(7);
    let mut got_both = false;
    while tokio::time::Instant::now() < deadline {
        {
            let guard = store.read().unwrap();
            let has_iu = guard
                .stations
                .keys()
                .any(|k| k.network == "IU" && k.station == "ANMO");
            let has_ge = guard
                .stations
                .keys()
                .any(|k| k.network == "GE" && k.station == "APE");
            if has_iu && has_ge {
                got_both = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    test_done.store(true, Ordering::SeqCst);
    let _ = stop_tx.send(true);
    tokio::time::timeout(Duration::from_secs(1), handle)
        .await
        .expect("run_target_loop must exit within 1s after shutdown")
        .unwrap();
    srv.abort();

    assert!(got_both, "expected both IU_ANMO and GE_APE in WatcherStore");
    assert_eq!(conns.load(Ordering::SeqCst), 2);
    assert_eq!(
        conn1_info_calls.load(Ordering::SeqCst),
        1,
        "initial INFO must reset ticker so no immediate duplicate INFO fires during conn 1's 250ms window"
    );
    assert_eq!(
        aborted_handshakes.load(Ordering::SeqCst),
        0,
        "1s INFO ticker must not cancel active SeedLink handshake"
    );
    let disc = disconnect_at.lock().await.expect("disconnect_at recorded");
    let reconn = reconnect_at.lock().await.expect("reconnect_at recorded");
    let elapsed = reconn.saturating_duration_since(disc);
    assert!(
        elapsed >= Duration::from_millis(850),
        "expected >=850ms backoff preserved across 1s INFO ticker, reconnected in {}ms",
        elapsed.as_millis()
    );
}

#[tokio::test]
async fn issue72_live_target_loop_does_not_block_shutdown_in_info_tick_during_reconnect() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::Notify;

    let sid_iu = SourceId::from_nslc("IU", "ANMO", "00", "BHZ").unwrap();
    let t0 = NsTime::from_ymd_hms_ns(2026, 11, 24, 5, 0, 0, 0).unwrap();
    let mut opts_iu = PackOptions::new(sid_iu, t0, 100.0);
    opts_iu.encoding = Encoding::Steim2;
    opts_iu.record_len = 512;
    let rec_iu = pack_v2(&opts_iu, SampleSlice::I32(&[1, 2, 3, 4]))
        .unwrap()
        .0
        .pop()
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let hold_notify = Arc::new(Notify::new());
    let test_done = Arc::new(AtomicBool::new(false));

    let conns_bg = Arc::clone(&conns);
    let hold_bg = Arc::clone(&hold_notify);
    let done_bg = Arc::clone(&test_done);

    let srv = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let conn_idx = conns_bg.fetch_add(1, Ordering::SeqCst) + 1;
            let rec_iu = rec_iu.clone();
            let hold_bg = Arc::clone(&hold_bg);
            let done_bg = Arc::clone(&done_bg);

            tokio::spawn(async move {
                if conn_idx >= 2 {
                    while !done_bg.load(Ordering::SeqCst) {
                        hold_bg.notified().await;
                    }
                    return;
                }
                let mut session = ServerSession::new(false);
                let mut buf = Vec::new();
                let mut tmp = [0u8; 2048];
                let mut disconnect_deadline: Option<tokio::time::Instant> = None;

                loop {
                    while let Some((line_bytes, _, consumed)) =
                        crust_slink_proto::try_read_command_line(&buf)
                    {
                        let line = String::from_utf8_lossy(line_bytes).into_owned();
                        buf.drain(..consumed);
                        for act in session.handle_command(&line) {
                            match act {
                                ServerAction::SendHello => {
                                    let hello = HelloResponse {
                                        software: "SeedLink v4.0 (shutdown-hang mock)".into(),
                                        organization: "Test".into(),
                                        capabilities: vec!["SLPROTO:4.0".into()],
                                    };
                                    if tcp.write_all(hello.to_wire().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendReply(rep) => {
                                    if tcp.write_all(rep.to_wire_v4().as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::SendInfo { level, .. } => {
                                    let body = if level == InfoLevel::Streams {
                                        r#"{"software":"mock","station":[{"id":"IU_ANMO","stream":[{"id":"00_B_H_Z","format":"2","earliest":"2026-11-24T05:00:00Z","latest":"2026-11-24T05:00:01Z"}]}]}"#
                                    } else {
                                        r#"{"software":"mock"}"#
                                    };
                                    let frame = V4Frame::json_info(1, body.as_bytes().to_vec());
                                    if tcp.write_all(&frame.encode().unwrap()).await.is_err() {
                                        return;
                                    }
                                }
                                ServerAction::StartTransfer { .. } => {
                                    let pkt = V4Frame::mseed_data(2, 1, "IU_ANMO", rec_iu.clone())
                                        .unwrap()
                                        .encode()
                                        .unwrap();
                                    let _ = tcp.write_all(&pkt).await;
                                    disconnect_deadline = Some(
                                        tokio::time::Instant::now() + Duration::from_millis(150),
                                    );
                                }
                                ServerAction::Close => return,
                                ServerAction::VerifyAuth(_) | ServerAction::SendCat => {}
                            }
                        }
                    }
                    if done_bg.load(Ordering::SeqCst) {
                        return;
                    }
                    tokio::select! {
                        _ = async {
                            if let Some(dl) = disconnect_deadline {
                                tokio::time::sleep_until(dl).await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        }, if disconnect_deadline.is_some() => {
                            return;
                        }
                        res = tcp.read(&mut tmp) => {
                            match res {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        }
                    }
                }
            });
        }
    });

    let dir = TempDir::new().expect("tempdir");
    let dummy_shm = dir.path().join("unused.shm");
    let target = TargetConfig {
        name: "live-slink-shutdown".into(),
        endpoint: format!("slink://127.0.0.1:{port}"),
        live_stream: true,
        ..Default::default()
    };
    let cfg = WatcherConfig {
        targets: vec![target.clone()],
        ..Default::default()
    };
    let store: SharedStore = Arc::new(RwLock::new(WatcherStore::new(
        cfg,
        InventoryLookup::default(),
    )));

    let (stop_tx, stop_rx) = watch::channel(false);
    let bg_store = Arc::clone(&store);
    let handle = tokio::spawn(async move {
        run_target_loop(
            target,
            dummy_shm,
            PollingConfig {
                interval_secs: 1,
                io_timeout_secs: 5,
                fetch_gaps: false,
                persist_interval_secs: 60,
            },
            bg_store,
            stop_rx,
        )
        .await;
    });

    let wait_iu = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut got_iu = false;
    while tokio::time::Instant::now() < wait_iu {
        if store
            .read()
            .unwrap()
            .stations
            .keys()
            .any(|k| k.network == "IU" && k.station == "ANMO")
        {
            got_iu = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(got_iu, "expected IU_ANMO before disconnect");

    // Let conn 1 drop (150ms), backoff elapse (1s), conn 2 stall on HELLO, and 1s INFO ticker fire.
    tokio::time::sleep(Duration::from_millis(1300)).await;

    let _ = stop_tx.send(true);
    let exit_res = tokio::time::timeout(Duration::from_millis(500), handle).await;

    test_done.store(true, Ordering::SeqCst);
    hold_notify.notify_waiters();
    srv.abort();

    exit_res
        .expect("run_target_loop must exit within 500ms even if INFO tick fired during stalled reconnect")
        .unwrap();
}

#[tokio::test]
async fn issue69_poll_seedlink_once_uses_info_only_and_skips_v4_info_gaps() {
    use tokio::sync::Notify;

    async fn spawn_recording_info_server(
        v4: bool,
        streams_body: String,
        gaps_body: Option<String>,
    ) -> (
        u16,
        Arc<std::sync::Mutex<Vec<String>>>,
        Arc<Notify>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let recorded = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let recorded_bg = Arc::clone(&recorded);
        let bye_notify = Arc::new(Notify::new());
        let bye_notify_bg = Arc::clone(&bye_notify);

        let handle = tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                let recorded_bg = Arc::clone(&recorded_bg);
                let bye_notify_bg = Arc::clone(&bye_notify_bg);
                let streams_body = streams_body.clone();
                let gaps_body = gaps_body.clone();
                tokio::spawn(async move {
                    let mut session = ServerSession::new(false).with_single_station("IU_ANMO");
                    let mut is_seedlink_client = false;
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 2048];
                    loop {
                        while let Some((line_bytes, _, consumed)) =
                            crust_slink_proto::try_read_command_line(&buf)
                        {
                            let line = String::from_utf8_lossy(line_bytes).into_owned();
                            let trimmed = line.trim_end_matches(['\r', '\n']).to_string();
                            buf.drain(..consumed);
                            for act in session.handle_command(&line) {
                                match act {
                                    ServerAction::SendHello => {
                                        is_seedlink_client = true;
                                        recorded_bg.lock().unwrap().push(trimmed.clone());
                                        let caps = if v4 {
                                            vec!["SLPROTO:4.0".into(), "SLPROTO:3.1".into()]
                                        } else {
                                            vec!["SLPROTO:3.1".into(), "CAP".into()]
                                        };
                                        let hello = HelloResponse {
                                            software: "SeedLink mock".into(),
                                            organization: "Test".into(),
                                            capabilities: caps,
                                        };
                                        if tcp.write_all(hello.to_wire().as_bytes()).await.is_err()
                                        {
                                            return;
                                        }
                                    }
                                    ServerAction::SendReply(rep) => {
                                        if !is_seedlink_client {
                                            return;
                                        }
                                        recorded_bg.lock().unwrap().push(trimmed.clone());
                                        let wire = match session.protocol {
                                            ProtocolVersion::V3_1 => rep.to_wire_v3(),
                                            ProtocolVersion::V4_0 => rep.to_wire_v4(),
                                        };
                                        if tcp.write_all(wire.as_bytes()).await.is_err() {
                                            return;
                                        }
                                    }
                                    ServerAction::SendInfo { level, .. } => {
                                        if !is_seedlink_client {
                                            return;
                                        }
                                        recorded_bg.lock().unwrap().push(trimmed.clone());
                                        match session.protocol {
                                            ProtocolVersion::V3_1 => {
                                                let xml = match level {
                                                    InfoLevel::Gaps => gaps_body
                                                        .clone()
                                                        .unwrap_or_else(|| streams_body.clone()),
                                                    _ => streams_body.clone(),
                                                };
                                                for frame in
                                                    chunk_v3_info_xml(xml.as_bytes()).unwrap()
                                                {
                                                    if tcp
                                                        .write_all(&frame.encode().unwrap())
                                                        .await
                                                        .is_err()
                                                    {
                                                        return;
                                                    }
                                                }
                                            }
                                            ProtocolVersion::V4_0 => {
                                                let frame = V4Frame::json_info(
                                                    1,
                                                    streams_body.as_bytes().to_vec(),
                                                );
                                                let _ =
                                                    tcp.write_all(&frame.encode().unwrap()).await;
                                            }
                                        }
                                    }
                                    ServerAction::Close => {
                                        if is_seedlink_client {
                                            recorded_bg.lock().unwrap().push(trimmed.clone());
                                            bye_notify_bg.notify_one();
                                        }
                                        return;
                                    }
                                    _ => {
                                        if !is_seedlink_client {
                                            return;
                                        }
                                        recorded_bg.lock().unwrap().push(trimmed.clone());
                                    }
                                }
                            }
                        }
                        match tcp.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                });
            }
        });
        (port, recorded, bye_notify, handle)
    }

    let (_dir, root) = setup_test_root_with_inventory();
    let ctx = PluginContext::load_with_root(root, "crust-watcher").expect("load ctx");
    let inv = InventoryLookup::from_context(&ctx);

    let v3_gaps_xml = r#"<seedlink software="SeedLink v3.1" organization="GFZ" started="2026/11/24 00:00:00.0000">
  <station name="APE" network="GE" description="Apiranthos" begin_seq="000001" end_seq="000010" stream_check="enabled">
    <stream location="00" seedname="HHZ" type="D" begin_time="2026/11/24 05:00:00.0000" end_time="2026/11/24 05:59:50.0000" begin_recno="000001" end_recno="000010" gap_check="enabled" gap_treshold="1000">
      <gap begin_time="2026/11/24 05:10:00.0000" end_time="2026/11/24 05:10:30.0000"/>
    </stream>
  </station>
</seedlink>"#
        .to_string();

    let v4_json = r#"{
  "software": "SeedLink v4.0",
  "organization": "IRIS",
  "station": [
    {
      "id": "IU_ANMO",
      "description": "Albuquerque",
      "start_seq": 1,
      "end_seq": 20,
      "stream": [
        {
          "id": "00_B_H_Z",
          "format": "3D",
          "start_time": "2026-11-24T05:00:00Z",
          "end_time": "2026-11-24T05:59:55Z"
        }
      ]
    }
  ]
}"#
    .to_string();

    let (v4_port, v4_cmds, v4_bye, v4_srv) = spawn_recording_info_server(true, v4_json, None).await;
    let (v3_port, v3_cmds, v3_bye, v3_srv) =
        spawn_recording_info_server(false, v3_gaps_xml.clone(), Some(v3_gaps_xml)).await;

    let t_v4 = TargetConfig {
        name: "v4-iu".into(),
        endpoint: format!("slink://127.0.0.1:{v4_port}"),
        stations: vec!["IU_*".into()],
        ..Default::default()
    };
    let t_v3 = TargetConfig {
        name: "v3-ge".into(),
        endpoint: format!("slink://127.0.0.1:{v3_port}"),
        stations: vec!["GE_*".into()],
        ..Default::default()
    };

    let cfg = WatcherConfig {
        targets: vec![t_v4.clone(), t_v3.clone()],
        ..Default::default()
    };
    let store: SharedStore = Arc::new(RwLock::new(WatcherStore::new(cfg, inv)));

    poll_seedlink_once(
        &SeedLinkEndpoint::plaintext("127.0.0.1", v4_port),
        &t_v4,
        Duration::from_secs(2),
        true,
        &store,
    )
    .await
    .expect("v4 poll_seedlink_once");
    let _ = tokio::time::timeout(Duration::from_secs(1), v4_bye.notified()).await;

    poll_seedlink_once(
        &SeedLinkEndpoint::plaintext("127.0.0.1", v3_port),
        &t_v3,
        Duration::from_secs(2),
        true,
        &store,
    )
    .await
    .expect("v3 poll_seedlink_once");
    let _ = tokio::time::timeout(Duration::from_secs(1), v3_bye.notified()).await;

    let (addr, shutdown_tx) = spawn_http_server(Arc::clone(&store)).await;
    let s = http_request(addr, "GET", "/api/v1/stations", &[]).await;
    assert_eq!(s.status, 200);
    let s_json: Value = serde_json::from_str(&s.body).unwrap();
    assert_eq!(s_json["count"], 2);
    let _ = shutdown_tx.send(true);

    let forbidden_common = [
        "STATION", "SELECT", "DATA", "FETCH", "TIME", "END", "ENDFETCH", "BATCH",
    ];

    let seen_v4 = v4_cmds.lock().unwrap().clone();
    assert!(seen_v4.iter().any(|c| c == "INFO STREAMS"), "{seen_v4:?}");
    assert!(seen_v4.iter().any(|c| c == "BYE"), "{seen_v4:?}");
    assert!(
        !seen_v4.iter().any(|c| c == "INFO GAPS"),
        "v4 info poll must skip INFO GAPS: {seen_v4:?}"
    );
    for cmd in &seen_v4 {
        let verb = cmd.split_ascii_whitespace().next().unwrap_or("");
        assert!(
            !forbidden_common.contains(&verb),
            "forbidden stream negotiation command {cmd:?} sent on v4 info poll: {seen_v4:?}"
        );
    }

    let seen_v3 = v3_cmds.lock().unwrap().clone();
    assert!(seen_v3.iter().any(|c| c == "INFO STREAMS"), "{seen_v3:?}");
    assert!(seen_v3.iter().any(|c| c == "INFO GAPS"), "{seen_v3:?}");
    assert!(seen_v3.iter().any(|c| c == "BYE"), "{seen_v3:?}");
    for cmd in &seen_v3 {
        let verb = cmd.split_ascii_whitespace().next().unwrap_or("");
        assert!(
            !forbidden_common.contains(&verb),
            "forbidden stream negotiation command {cmd:?} sent on v3 info poll: {seen_v3:?}"
        );
    }

    v4_srv.abort();
    v3_srv.abort();
}

/// #168: a blocked flush must not stall the async worker. A std thread holds the store lock, so
/// `flush_if_dirty` blocks on it; the thread lets go after 2 s so a failing run ends.
#[tokio::test]
async fn persistence_loop_blocked_flush_does_not_stall_other_tasks() {
    let dir = TempDir::new().unwrap();
    let store: SharedStore = Arc::new(RwLock::new(WatcherStore::new(
        WatcherConfig::default(),
        InventoryLookup::default(),
    )));
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder_store = Arc::clone(&store);
    let holder = std::thread::spawn(move || {
        let _guard = holder_store.read().unwrap();
        held_tx.send(()).unwrap();
        let _ = release_rx.recv_timeout(Duration::from_secs(2));
    });
    held_rx.recv().unwrap();

    let (stop_tx, stop_rx) = watch::channel(false);
    let loop_handle = tokio::spawn(run_persistence_loop(
        dir.path().join("state.json"),
        1,
        Arc::clone(&store),
        stop_rx,
    ));
    let started = std::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let waited = started.elapsed();

    let _ = release_tx.send(());
    stop_tx.send(true).unwrap();
    loop_handle.await.unwrap();
    holder.join().unwrap();
    assert!(
        waited < Duration::from_secs(1),
        "worker stalled: {waited:?}"
    );
}
