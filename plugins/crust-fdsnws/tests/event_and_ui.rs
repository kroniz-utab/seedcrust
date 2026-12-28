#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashSet;
use std::fs;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::header::{
    ALLOW, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_TYPE, ETAG, HOST,
    IF_NONE_MATCH,
};
use axum::http::{Method, Request, StatusCode};
use crust_config::{CrustRoot, init_root};
use crust_fdsnws::config::{EventsConfig, FdsnwsConfig, ServicesConfig};
use crust_fdsnws::event::{
    EventDriver, EventOrderBy, EventQuery, QuakeMlRenderOptions, SqlEventDriver,
    filter_quakeml_event_xml, import_quakeml_dir, parse_quakeml_str, render_events_quakeml,
    spawn_quakeml_ingest_task,
};
use crust_fdsnws::request::{GeoBCircle, GeoFilter};
use crust_fdsnws::runtime::FdsnwsState;
use crust_fdsnws::server::{ListenerContext, build_router};
use crust_fdsnws::ui::UiService;
use crust_fdsnws::ui::render::{
    render_root_index_html, render_service_builder_html, render_service_index_html,
};
use http_body_util::BodyExt;
use serde_json::Value;
use tempfile::TempDir;
use tokio::sync::watch;
use tower::ServiceExt;

async fn read_body_bytes(body: Body) -> Vec<u8> {
    body.collect()
        .await
        .expect("collect body")
        .to_bytes()
        .to_vec()
}

async fn read_body_string(body: Body) -> String {
    String::from_utf8(read_body_bytes(body).await).expect("utf-8 body")
}

const SAMPLE_QUAKEML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2">
  <eventParameters publicID="smi:org.seedcrust/EventParameters">
    <event publicID="smi:org.example/event/ev-jp-1" catalog="JMA">
      <preferredOriginID>smi:org.example/origin/jp-pref</preferredOriginID>
      <preferredMagnitudeID>smi:org.example/mag/jp-ml</preferredMagnitudeID>
      <preferredFocalMechanismID>smi:org.example/fm/jp-1</preferredFocalMechanismID>
      <type>earthquake</type>
      <description>
        <text>NEAR EAST COAST OF HONSHU</text>
        <type>region name</type>
      </description>
      <creationInfo>
        <agencyID>GFZ</agencyID>
        <author>scevent@gfz</author>
        <creationTime>2024-05-01T12:00:05.000000Z</creationTime>
      </creationInfo>
      <origin publicID="smi:org.example/origin/jp-pref">
        <time><value>2024-05-01T12:00:00.123456Z</value></time>
        <latitude><value>38.1</value></latitude>
        <longitude><value>142.5</value></longitude>
        <depth><value>35000</value></depth>
        <creationInfo>
          <agencyID>GFZ</agencyID>
          <author>scautoloc@gfz</author>
          <creationTime>2024-05-01T12:00:02.000000Z</creationTime>
        </creationInfo>
        <arrival publicID="smi:org.example/arrival/1">
          <pickID>smi:org.example/pick/1</pickID>
          <phase>P</phase>
        </arrival>
      </origin>
      <origin publicID="smi:org.example/origin/jp-sec">
        <time><value>2024-05-01T12:00:00.100000Z</value></time>
        <latitude><value>38.2</value></latitude>
        <longitude><value>142.6</value></longitude>
        <depth><value>30000</value></depth>
      </origin>
      <magnitude publicID="smi:org.example/mag/jp-ml">
        <mag><value>5.2</value></mag>
        <type>ML</type>
        <originID>smi:org.example/origin/jp-pref</originID>
        <creationInfo>
          <author>scmag@gfz</author>
          <creationTime>2024-05-01T12:00:03.000000Z</creationTime>
        </creationInfo>
        <stationMagnitudeContribution>
          <stationMagnitudeID>smi:org.example/stamag/1</stationMagnitudeID>
        </stationMagnitudeContribution>
      </magnitude>
      <magnitude publicID="smi:org.example/mag/jp-mw">
        <mag><value>5.6</value></mag>
        <type>Mw</type>
        <originID>smi:org.example/origin/jp-sec</originID>
        <creationInfo>
          <author>scmtv@gfz</author>
        </creationInfo>
      </magnitude>
      <focalMechanism publicID="smi:org.example/fm/jp-1">
        <creationInfo>
          <modificationTime>2024-05-01T12:01:00.500000Z</modificationTime>
        </creationInfo>
      </focalMechanism>
      <stationMagnitude publicID="smi:org.example/stamag/1">
        <mag><value>5.1</value></mag>
      </stationMagnitude>
      <pick publicID="smi:org.example/pick/1">
        <time><value>2024-05-01T12:00:10Z</value></time>
      </pick>
      <comment>
        <text>reviewed solution</text>
      </comment>
    </event>

    <event publicID="smi:org.example/event/ev-jp-2">
      <preferredOriginID>smi:org.example/origin/jp-2</preferredOriginID>
      <preferredMagnitudeID>smi:org.example/mag/jp-2</preferredMagnitudeID>
      <type>earthquake</type>
      <description>
        <text>OFF COAST OF HONSHU</text>
        <type>region name</type>
      </description>
      <creationInfo>
        <agencyID>USGS</agencyID>
        <author>us@usgs</author>
        <creationTime>2024-05-01T12:00:10.000000Z</creationTime>
      </creationInfo>
      <origin publicID="smi:org.example/origin/jp-2">
        <time><value>2024-05-01T12:00:00.900000Z</value></time>
        <latitude><value>38.0</value></latitude>
        <longitude><value>142.0</value></longitude>
        <depth><value>10000</value></depth>
      </origin>
      <magnitude publicID="smi:org.example/mag/jp-2">
        <mag><value>6.1</value></mag>
        <type>Mw</type>
        <creationInfo><author>us@usgs</author></creationInfo>
      </magnitude>
    </event>

    <event publicID="smi:org.example/event/ev-anti-east" catalog="ANTIMERIDIAN">
      <preferredOriginID>smi:org.example/origin/anti-e</preferredOriginID>
      <preferredMagnitudeID>smi:org.example/mag/anti-e</preferredMagnitudeID>
      <type>induced earthquake</type>
      <description>
        <text>FIJI REGION</text>
        <type>region name</type>
      </description>
      <creationInfo>
        <agencyID>ISC</agencyID>
        <creationTime>2024-05-02T00:00:00.000000Z</creationTime>
      </creationInfo>
      <origin publicID="smi:org.example/origin/anti-e">
        <time><value>2024-05-02T00:00:00Z</value></time>
        <latitude><value>-18.0</value></latitude>
        <longitude><value>175.5</value></longitude>
        <depth><value>550000</value></depth>
      </origin>
      <magnitude publicID="smi:org.example/mag/anti-e">
        <mag><value>4.8</value></mag>
        <type>mb</type>
      </magnitude>
    </event>

    <event publicID="smi:org.example/event/ev-anti-west" catalog="ANTIMERIDIAN">
      <preferredOriginID>smi:org.example/origin/anti-w</preferredOriginID>
      <type>quarry blast</type>
      <description>
        <text>TONGA REGION</text>
        <type>region name</type>
      </description>
      <creationInfo>
        <agencyID>ISC</agencyID>
        <creationTime>2024-05-03T00:00:00.000000Z</creationTime>
      </creationInfo>
      <origin publicID="smi:org.example/origin/anti-w">
        <time><value>2024-05-03T00:00:00Z</value></time>
        <latitude><value>-19.0</value></latitude>
        <longitude><value>-175.5</value></longitude>
        <depth><value>-1500</value></depth>
        <creationInfo><author>quarry@isc</author></creationInfo>
      </origin>
    </event>

    <event publicID="smi:org.example/event/ev-untyped">
      <preferredOriginID>smi:org.example/origin/untyped</preferredOriginID>
      <preferredMagnitudeID>smi:org.example/mag/untyped</preferredMagnitudeID>
      <description>
        <text>ATLANTIC RIDGE</text>
        <type>region name</type>
      </description>
      <origin publicID="smi:org.example/origin/untyped">
        <time><value>2024-05-04T00:00:00Z</value></time>
        <latitude><value>0.5</value></latitude>
        <longitude><value>-30.0</value></longitude>
      </origin>
      <magnitude publicID="smi:org.example/mag/untyped">
        <mag><value>3.9</value></mag>
        <type>mB</type>
      </magnitude>
    </event>
  </eventParameters>
</q:quakeml>
"#;

async fn setup_test_router(enable_geojson: bool) -> (axum::Router, Arc<SqlEventDriver>) {
    let driver = Arc::new(
        SqlEventDriver::connect("sqlite::memory:")
            .await
            .expect("sqlite memory connect"),
    );
    let mut cfg = FdsnwsConfig::default();
    cfg.services.event_geojson = enable_geojson;
    cfg.events.default_catalog = "DEFAULTCAT".to_string();
    cfg.events.default_contributor = "DEFAULTCONTRIB".to_string();

    let records = parse_quakeml_str(SAMPLE_QUAKEML, &cfg.events).expect("parse sample QuakeML");
    assert_eq!(records.len(), 5);
    let upserted = driver.upsert_events(&records).await.expect("upsert sample");
    assert_eq!(upserted, 5);

    let driver_dyn: Arc<dyn EventDriver> = driver.clone();
    let state = FdsnwsState::with_event_driver(cfg, Some(driver_dyn)).expect("state");
    (build_router(state, ListenerContext::default()), driver)
}

#[tokio::test]
async fn quakeml_parse_and_idempotent_upsert_persists_across_restarts() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("events.db");
    let db_url = format!("sqlite://{}", db_path.display());

    let cfg = EventsConfig {
        default_catalog: "FALLBACK_CAT".to_string(),
        default_contributor: "FALLBACK_CON".to_string(),
        ..Default::default()
    };

    let parsed = parse_quakeml_str(SAMPLE_QUAKEML, &cfg).expect("parse");
    assert_eq!(parsed.len(), 5);
    assert_eq!(parsed[0].depth_km, Some(35.0));
    assert_eq!(parsed[0].catalog, "JMA");
    assert_eq!(parsed[0].contributor, "GFZ");
    assert_eq!(parsed[0].magnitudes.len(), 2);
    assert_eq!(parsed[3].depth_km, Some(-1.5));
    assert_eq!(parsed[4].catalog, "FALLBACK_CAT");
    assert_eq!(parsed[4].contributor, "FALLBACK_CON");
    assert_eq!(parsed[4].depth_km, None);
    assert_eq!(parsed[4].event_type, None);

    let driver1 = SqlEventDriver::connect(&db_url).await.unwrap();
    driver1.upsert_events(&parsed).await.unwrap();

    // Re-upsert same publicID with modified magnitude and region name (must update in place).
    let updated_xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2">
  <eventParameters publicID="smi:org.seedcrust/ep">
    <event publicID="smi:org.example/event/ev-jp-1" catalog="JMA">
      <preferredOriginID>smi:org.example/origin/jp-pref</preferredOriginID>
      <preferredMagnitudeID>smi:org.example/mag/jp-mw</preferredMagnitudeID>
      <type>earthquake</type>
      <description><text>HONSHU UPDATED</text><type>region name</type></description>
      <origin publicID="smi:org.example/origin/jp-pref">
        <time><value>2024-05-01T12:00:00.123456Z</value></time>
        <latitude><value>38.1</value></latitude>
        <longitude><value>142.5</value></longitude>
        <depth><value>36000</value></depth>
      </origin>
      <magnitude publicID="smi:org.example/mag/jp-mw">
        <mag><value>5.8</value></mag>
        <type>Mw</type>
      </magnitude>
    </event>
  </eventParameters>
</q:quakeml>"#;
    let updated = parse_quakeml_str(updated_xml, &cfg).unwrap();
    driver1.upsert_events(&updated).await.unwrap();
    drop(driver1);

    // Reconnect from disk to verify persistence and absence of duplicates.
    let driver2 = SqlEventDriver::connect(&db_url).await.unwrap();
    let all = driver2
        .query_events(&EventQuery::default())
        .await
        .expect("query all");
    assert_eq!(all.len(), 5);
    let ev1 = all
        .iter()
        .find(|e| e.public_id == "smi:org.example/event/ev-jp-1")
        .unwrap();
    assert_eq!(ev1.region_name, "HONSHU UPDATED");
    assert_eq!(ev1.magnitude, Some(5.8));
    assert_eq!(ev1.mag_type.as_deref(), Some("Mw"));
    assert_eq!(ev1.depth_km, Some(36.0));
}

#[tokio::test]
async fn directory_watcher_ingests_initial_and_atomic_renamed_quakeml_files() {
    let dir = TempDir::new().unwrap();
    let qml_dir = dir.path().join("quakeml");
    fs::create_dir_all(&qml_dir).unwrap();

    let ev1_xml = r#"<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2"><eventParameters publicID="smi:a/ep"><event publicID="smi:watch/1"><origin publicID="smi:watch/o1"><time><value>2024-06-01T00:00:00Z</value></time><latitude><value>10.0</value></latitude><longitude><value>20.0</value></longitude></origin></event></eventParameters></q:quakeml>"#;
    fs::write(qml_dir.join("01.xml"), ev1_xml).unwrap();
    fs::write(qml_dir.join("broken.xml"), "<not-valid-xml").unwrap();

    let driver = Arc::new(SqlEventDriver::connect("sqlite::memory:").await.unwrap());
    let full_cfg = FdsnwsConfig {
        events: EventsConfig {
            watch_enabled: true,
            sweep_interval_secs: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let state = FdsnwsState::new(full_cfg).unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = spawn_quakeml_ingest_task(
        "crust-fdsnws".to_string(),
        state,
        driver.clone(),
        qml_dir.clone(),
        shutdown_rx,
    );

    // Wait for initial sweep (must skip broken.xml without failing 01.xml)
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let rows = driver.query_events(&EventQuery::default()).await.unwrap();
            if rows.len() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("initial sweep ingested 01.xml");

    // Atomic temp-file + rename replacement
    let ev2_xml = r#"<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2"><eventParameters publicID="smi:a/ep"><event publicID="smi:watch/2"><origin publicID="smi:watch/o2"><time><value>2024-06-02T00:00:00Z</value></time><latitude><value>11.0</value></latitude><longitude><value>21.0</value></longitude></origin></event></eventParameters></q:quakeml>"#;
    let tmp_path = qml_dir.join(".02.xml.tmp");
    let final_path = qml_dir.join("02.xml");
    fs::write(&tmp_path, ev2_xml).unwrap();
    fs::rename(&tmp_path, &final_path).unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let rows = driver.query_events(&EventQuery::default()).await.unwrap();
            if rows.len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("watcher ingested renamed 02.xml");

    let _ = shutdown_tx.send(true);
    let _ = task.await;
}

#[tokio::test]
async fn cli_event_import_honors_root_and_set_overrides() {
    let dir = TempDir::new().unwrap();
    let root = CrustRoot::from_path(dir.path()).unwrap();
    init_root(&root).unwrap();

    let import_file = dir.path().join("catalog.xml");
    fs::write(&import_file, SAMPLE_QUAKEML).unwrap();

    let custom_db = dir.path().join("custom-events.db");
    let set_arg = format!("events.database_url=sqlite://{}", custom_db.display());
    let bin = env!("CARGO_BIN_EXE_crust-fdsnws");

    let output = Command::new(bin)
        .arg("--root")
        .arg(dir.path())
        .arg("--set")
        .arg(&set_arg)
        .args(["event", "import"])
        .arg(&import_file)
        .output()
        .expect("run crust-fdsnws event import");

    assert!(
        output.status.success(),
        "CLI failed: stdout={}, stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("imported 5 event(s) from 1 file(s)"));

    let driver = SqlEventDriver::connect(&format!("sqlite://{}", custom_db.display()))
        .await
        .unwrap();
    let rows = driver.query_events(&EventQuery::default()).await.unwrap();
    assert_eq!(rows.len(), 5);

    // Nonexistent path returns failure exit code
    let bad_output = Command::new(bin)
        .arg("--root")
        .arg(dir.path())
        .args(["event", "import", "/definitely/missing/file.xml"])
        .output()
        .expect("run bad import");
    assert!(!bad_output.status.success());

    // Directory import via CLI
    let import_dir = dir.path().join("batch");
    fs::create_dir_all(&import_dir).unwrap();
    let dir_ev = r#"<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2"><eventParameters publicID="smi:a/ep"><event publicID="smi:cli/dir-1"><origin publicID="smi:cli/o1"><time><value>2024-07-01T00:00:00Z</value></time><latitude><value>1.0</value></latitude><longitude><value>2.0</value></longitude></origin></event></eventParameters></q:quakeml>"#;
    fs::write(import_dir.join("a.xml"), dir_ev).unwrap();
    let dir_out = Command::new(bin)
        .arg("--root")
        .arg(dir.path())
        .arg("--set")
        .arg(&set_arg)
        .args(["event", "import"])
        .arg(&import_dir)
        .output()
        .expect("run dir import");
    assert!(dir_out.status.success());
    let rows_after = driver.query_events(&EventQuery::default()).await.unwrap();
    assert_eq!(rows_after.len(), 6);
}

#[tokio::test]
async fn event_query_supports_geo_box_antimeridian_radial_depth_magnitude_and_eventtype() {
    let (app, _) = setup_test_router(false).await;

    // 1. Antimeridian wrap box (minlon=170 > maxlon=-170) matches +175.5 and -175.5
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?minlon=170&maxlon=-170&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let text = read_body_string(resp.into_body()).await;
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        lines[0],
        "#EventID|Time|Latitude|Longitude|Depth/km|Author|Catalog|Contributor|ContributorID|MagType|Magnitude|MagAuthor|EventLocationName|EventType"
    );
    assert_eq!(lines.len(), 3);
    assert!(lines[1].starts_with("smi:org.example/event/ev-anti-west|"));
    assert!(lines[2].starts_with("smi:org.example/event/ev-anti-east|"));

    // 2. Radial Haversine search around Honshu (38.0, 142.0, maxradius=1.0)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?lat=38.0&lon=142.0&maxradius=1.0&orderby=time-asc&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let radial_text = read_body_string(resp.into_body()).await;
    let radial_lines: Vec<&str> = radial_text.lines().collect();
    assert_eq!(radial_lines.len(), 3);
    // Sub-second outer ordering: .123456 before .900000
    assert!(radial_lines[1].contains("ev-jp-1|2024-05-01T12:00:00.123456|"));
    assert!(radial_lines[2].contains("ev-jp-2|2024-05-01T12:00:00.9|"));

    // 3. Secondary/derived magnitude search: magnitudetype=Mw&minmagnitude=5.5&maxmagnitude=5.9
    // Matches ev-jp-1 via its secondary Mw=5.6 magnitude (even though preferred mag is ML=5.2),
    // and excludes ev-jp-2 (Mw=6.1).
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?magnitudetype=Mw&minmagnitude=5.5&maxmagnitude=5.9&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mw_text = read_body_string(resp.into_body()).await;
    assert!(mw_text.contains("ev-jp-1"));
    assert!(!mw_text.contains("ev-jp-2"));

    // Case distinction between mb and mB: magnitudetype=mb matches ev-anti-east only
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?magnitudetype=mb&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mb_text = read_body_string(resp.into_body()).await;
    assert!(mb_text.contains("ev-anti-east"));
    assert!(!mb_text.contains("ev-untyped"));

    // 4. Depth filtering (negative depth allowed; NULL depth excluded)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?mindepth=-2&maxdepth=0&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let depth_text = read_body_string(resp.into_body()).await;
    assert!(depth_text.contains("ev-anti-west"));
    assert!(!depth_text.contains("ev-untyped"));

    // 5. eventtype expansion & validation:
    // Only QuakeML 1.2 names filter: no synonym such as "induced earthquake" is added.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?eventtype=induced%20or%20triggered%20event,unknown&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let et_text = read_body_string(resp.into_body()).await;
    assert!(!et_text.contains("ev-anti-east"));
    assert!(et_text.contains("ev-untyped"));
    assert!(!et_text.contains("ev-jp-1"));

    // Invalid eventtype -> 400
    let bad_et = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?eventtype=bogus_type")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_et.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn event_query_supports_updatedafter_pagination_orderby_and_catalogs_contributors() {
    let (app, _) = setup_test_router(false).await;

    // updatedafter strict > against FM modificationTime 2024-05-01T12:01:00.500000Z:
    // Equal timestamp excludes ev-jp-1; 1 microsecond earlier includes ev-jp-1.
    let resp_eq = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?updatedafter=2024-05-01T12:01:00.500000Z&catalog=JMA&format=text&nodata=404")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_eq.status(), StatusCode::NOT_FOUND);

    let resp_before = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?updatedafter=2024-05-01T12:01:00.499999Z&catalog=JMA&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_before.status(), StatusCode::OK);
    let txt_before = read_body_string(resp_before.into_body()).await;
    assert!(txt_before.contains("ev-jp-1"));

    // 1-based offset without limit (offset=2 returns 4 remaining events without i64/u64 overflow)
    let resp_off = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?offset=2&orderby=time-asc&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_off.status(), StatusCode::OK);
    let off_text = read_body_string(resp_off.into_body()).await;
    let off_lines: Vec<&str> = off_text.lines().collect();
    assert_eq!(off_lines.len(), 5); // header + 4 events (ev-jp-1 skipped)
    assert!(off_lines[1].contains("ev-jp-2"));

    // orderby=magnitude places NULL magnitude (ev-anti-west) deterministically last
    let resp_mag = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?orderby=magnitude-asc&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_mag.status(), StatusCode::OK);
    let mag_text = read_body_string(resp_mag.into_body()).await;
    let mag_lines: Vec<&str> = mag_text.lines().collect();
    assert_eq!(mag_lines.len(), 6);
    assert!(mag_lines[1].contains("ev-untyped")); // 3.9
    assert!(mag_lines[4].contains("ev-jp-2")); // 6.1
    assert!(mag_lines[5].contains("ev-anti-west")); // NULL mag always last

    // Radial + offset/limit preserves outer sub-second ordering
    let (_, driver) = setup_test_router(false).await;
    let radial_page = driver
        .query_events(&EventQuery {
            geo: Some(GeoFilter::BCircle(GeoBCircle {
                lat: 38.0,
                lon: 142.0,
                min_radius: None,
                max_radius: Some(1.0),
            })),
            order_by: EventOrderBy::TimeDesc,
            offset: 1,
            limit: Some(1),
            ..EventQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(radial_page.len(), 1);
    assert_eq!(radial_page[0].public_id, "smi:org.example/event/ev-jp-1");

    // max_results=0, limit=None, offset>0 works on SQLite (LIMIT i64::MAX OFFSET ?)
    let uncapped_offset = driver
        .query_events(&EventQuery {
            max_results: 0,
            limit: None,
            offset: 2,
            order_by: EventOrderBy::TimeAsc,
            ..EventQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(uncapped_offset.len(), 3);
    assert_eq!(
        uncapped_offset[0].public_id,
        "smi:org.example/event/ev-anti-east"
    );

    // /catalogs and /contributors XML
    let cat_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/catalogs")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cat_resp.status(), StatusCode::OK);
    assert_eq!(
        cat_resp.headers().get(CONTENT_TYPE).unwrap(),
        "application/xml; charset=utf-8"
    );
    let cat_xml = read_body_string(cat_resp.into_body()).await;
    assert!(cat_xml.contains("<Catalogs>"));
    assert!(cat_xml.contains("<Catalog>ANTIMERIDIAN</Catalog>"));
    assert!(cat_xml.contains("<Catalog>JMA</Catalog>"));

    let con_resp = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/contributors")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(con_resp.status(), StatusCode::OK);
    let con_xml = read_body_string(con_resp.into_body()).await;
    assert!(con_xml.contains("<Contributors>"));
    assert!(con_xml.contains("<Contributor>GFZ</Contributor>"));
    assert!(con_xml.contains("<Contributor>USGS</Contributor>"));
}

#[tokio::test]
async fn event_xml_detail_flags_strict_eventid_post_405_geojson_and_nodata_headers() {
    let (app, _) = setup_test_router(true).await;

    // Default QuakeML XML: preferred origin & magnitude only, no arrivals/picks/stationMagnitudes
    let default_xml_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?eventid=smi:org.example/event/ev-jp-1&formatted=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(default_xml_resp.status(), StatusCode::OK);
    assert_eq!(
        default_xml_resp.headers().get(CONTENT_TYPE).unwrap(),
        "application/xml; charset=utf-8"
    );
    let default_xml = read_body_string(default_xml_resp.into_body()).await;
    assert!(default_xml.contains("http://quakeml.org/xmlns/bed/1.2"));
    assert!(default_xml.contains("smi:org.example/origin/jp-pref"));
    assert!(!default_xml.contains("smi:org.example/origin/jp-sec"));
    assert!(default_xml.contains("smi:org.example/mag/jp-ml"));
    assert!(!default_xml.contains("smi:org.example/mag/jp-mw"));
    assert!(!default_xml.contains("<arrival"));
    assert!(!default_xml.contains("<pick"));
    assert!(!default_xml.contains("<stationMagnitude"));

    // includeallorigins + includeallmagnitudes + includearrivals
    let full_xml_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?eventid=smi:org.example/event/ev-jp-1&includeallorigins=true&includeallmagnitudes=true&includearrivals=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(full_xml_resp.status(), StatusCode::OK);
    let full_xml = read_body_string(full_xml_resp.into_body()).await;
    assert!(full_xml.contains("smi:org.example/origin/jp-sec"));
    assert!(full_xml.contains("smi:org.example/mag/jp-mw"));
    assert!(full_xml.contains("<arrival"));
    assert!(full_xml.contains("<pick"));

    // Strict eventid mutual exclusion (including eventtype -> 400)
    for bad_qs in [
        "eventid=smi:org.example/event/ev-jp-1&eventtype=earthquake",
        "eventid=smi:org.example/event/ev-jp-1&starttime=2024-01-01",
        "eventid=smi:org.example/event/ev-jp-1&limit=1",
        "eventid=smi:org.example/event/ev-jp-1&catalog=JMA",
    ] {
        let bad_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/fdsnws/event/1/query?{bad_qs}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            bad_resp.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for {bad_qs}"
        );
    }

    // POST on fdsnws-event endpoints -> 405 Method Not Allowed with Allow: GET, OPTIONS
    for post_path in [
        "/fdsnws/event/1/query",
        "/fdsnws/event/1/catalogs",
        "/fdsnws/event/1/contributors",
    ] {
        let post_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(post_path)
                    .body(Body::from("eventid=smi:org.example/event/ev-jp-1"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            post_resp.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "expected 405 on POST {post_path}"
        );
        assert_eq!(
            post_resp.headers().get(ALLOW).unwrap(),
            "GET, OPTIONS",
            "expected Allow: GET, OPTIONS on POST {post_path}"
        );
        let body = read_body_string(post_resp.into_body()).await;
        assert!(body.starts_with("Error 405: Method Not Allowed\n\n"));
    }

    // GeoJSON output when enabled
    let gj_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?eventid=smi:org.example/event/ev-jp-1&format=geojson")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gj_resp.status(), StatusCode::OK);
    assert_eq!(
        gj_resp.headers().get(CONTENT_TYPE).unwrap(),
        "application/geo+json; charset=utf-8"
    );
    let gj: Value = serde_json::from_str(&read_body_string(gj_resp.into_body()).await).unwrap();
    assert_eq!(gj["type"], "FeatureCollection");
    assert_eq!(gj["metadata"]["count"], 1);
    assert_eq!(gj["features"][0]["geometry"]["coordinates"][0], 142.5);
    assert_eq!(gj["features"][0]["geometry"]["coordinates"][1], 38.1);
    assert_eq!(gj["features"][0]["geometry"]["coordinates"][2], 35.0);

    // nodata=204 emits empty body and zero representation headers
    let nodata_204 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?maxdepth=-5")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(nodata_204.status(), StatusCode::NO_CONTENT);
    assert!(nodata_204.headers().get(CONTENT_TYPE).is_none());
    assert!(nodata_204.headers().get(CONTENT_DISPOSITION).is_none());
    assert!(nodata_204.headers().get(CONTENT_ENCODING).is_none());
    assert!(read_body_bytes(nodata_204.into_body()).await.is_empty());

    // GeoJSON rejected with 400 when disabled
    let (app_no_gj, _) = setup_test_router(false).await;
    let gj_disabled = app_no_gj
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?format=geojson")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gj_disabled.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn embedded_ui_routes_are_zero_cdn_reflect_config_and_enforce_disabled_404() {
    let mut cfg = FdsnwsConfig::default();
    cfg.http.public_base_url = "https://fdsn.example.org".to_string();
    cfg.services.allow_miniseed3 = true;
    cfg.services.event_geojson = true;
    cfg.auth.eida_auth_enabled = true;
    cfg.auth.eida_hmac_secret = "test-secret".to_string();
    cfg.services.station = false;

    let state = FdsnwsState::new(cfg).unwrap();
    let app = build_router(state, ListenerContext::default());

    // Root index lists enabled services and omits disabled station service
    let root_resp = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(root_resp.status(), StatusCode::OK);
    assert_eq!(
        root_resp.headers().get(CONTENT_TYPE).unwrap(),
        "text/html; charset=utf-8"
    );
    let root_html = read_body_string(root_resp.into_body()).await;
    assert!(root_html.contains("<!DOCTYPE html>"));
    assert!(root_html.contains("https://fdsn.example.org/fdsnws/dataselect/1/builder"));
    assert!(root_html.contains("https://fdsn.example.org/fdsnws/event/1/application.wadl"));
    assert!(root_html.contains("https://fdsn.example.org/fdsnws/availability/1/version"));
    assert!(root_html.contains("https://fdsn.example.org/openapi.json"));
    assert!(!root_html.contains("/fdsnws/station/1/"));
    assert_zero_cdn(&root_html);

    // Disabled station UI routes return 404 FDSN error
    for disabled_path in [
        "/fdsnws/station/1/",
        "/fdsnws/station/1/builder",
        "/fdsnws/station/1/builder/",
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(disabled_path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "expected 404 on {disabled_path}"
        );
        let err = read_body_string(resp.into_body()).await;
        assert!(err.starts_with("Error 404: Not Found\n\n"));
    }

    // Enabled service overview & builder pages (including trailing /builder/)
    let ui_paths = [
        "/fdsnws/dataselect/1/",
        "/fdsnws/dataselect/1/builder",
        "/fdsnws/dataselect/1/builder/",
        "/fdsnws/event/1/",
        "/fdsnws/event/1/builder",
        "/fdsnws/availability/1/",
        "/fdsnws/availability/1/builder",
        "/fdsnws/ext/availability/1/",
        "/fdsnws/ext/availability/1/builder",
    ];
    for path in ui_paths {
        let resp = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "expected 200 on {path}");
        assert_eq!(
            resp.headers().get(CONTENT_TYPE).unwrap(),
            "text/html; charset=utf-8"
        );
        let html = read_body_string(resp.into_body()).await;
        assert!(
            html.contains("<!DOCTYPE html>"),
            "doctype missing on {path}"
        );
        assert_zero_cdn(&html);
        if path.contains("dataselect/1/builder") {
            assert!(html.contains("miniseed3"));
            assert!(html.contains("queryauth"));
            assert!(html.contains("lookup-event-id"));
        }
        if path.contains("event/1/builder") {
            assert!(html.contains("geojson"));
            assert!(html.contains("data-event-filter"));
        }
        if path.contains("availability/1/builder") {
            assert!(html.contains("extentauth"));
            assert!(html.contains("queryauth"));
        }
    }
}

fn assert_zero_cdn(html: &str) {
    let lower = html.to_ascii_lowercase();
    assert!(!lower.contains("<script src="), "external script src found");
    assert!(!lower.contains("<link "), "external link tag found");
    assert!(!lower.contains("googleapis.com"), "Google Fonts ref found");
    assert!(!lower.contains("cdnjs"), "CDN ref found");
    assert!(!lower.contains("jsdelivr"), "CDN ref found");
    assert!(!lower.contains("unpkg.com"), "CDN ref found");
}

fn extract_tag_segments<'a>(html: &'a str, tag: &str) -> (String, Vec<&'a str>) {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut stripped = String::with_capacity(html.len());
    let mut blocks = Vec::new();
    let mut cursor = 0;

    while let Some(rel_start) = html[cursor..].find(&open) {
        let start = cursor + rel_start;
        stripped.push_str(&html[cursor..start]);
        let content_start = start + open.len();
        if let Some(rel_end) = html[content_start..].find(&close) {
            let content_end = content_start + rel_end;
            blocks.push(&html[content_start..content_end]);
            cursor = content_end + close.len();
        } else {
            cursor = content_start;
            break;
        }
    }
    stripped.push_str(&html[cursor..]);
    (stripped, blocks)
}

fn parse_quoted_attrs(tag_body: &str) -> Vec<(&str, &str)> {
    let bytes = tag_body.as_bytes();
    let mut attrs = Vec::new();
    let mut i = 0;

    // Skip tag name before scanning attributes.
    while i < bytes.len() && !bytes[i].is_ascii_whitespace() && bytes[i] != b'/' {
        i += 1;
    }

    while i < bytes.len() {
        while i < bytes.len() && (bytes[i].is_ascii_whitespace() || bytes[i] == b'/') {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let name_start = i;
        while i < bytes.len() && !bytes[i].is_ascii_whitespace() && bytes[i] != b'=' {
            i += 1;
        }
        let name = &tag_body[name_start..i];
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i < bytes.len() && bytes[i] == b'=' {
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i < bytes.len() && (bytes[i] == b'"' || bytes[i] == b'\'') {
                let quote = bytes[i];
                i += 1;
                let val_start = i;
                while i < bytes.len() && bytes[i] != quote {
                    i += 1;
                }
                attrs.push((name, &tag_body[val_start..i]));
                if i < bytes.len() {
                    i += 1;
                }
            } else {
                let val_start = i;
                while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                attrs.push((name, &tag_body[val_start..i]));
            }
        }
    }
    attrs
}

fn assert_ui_a11y_and_hygiene(html: &str, page_label: &str) {
    assert_zero_cdn(html);
    assert!(
        !html.contains('\u{2014}'),
        "{page_label}: em dash found in rendered UI HTML"
    );
    assert!(
        html.contains("href=\"#main-content\""),
        "{page_label}: missing skip-to-main-content link"
    );
    assert!(
        html.contains("<main id=\"main-content\" tabindex=\"-1\">"),
        "{page_label}: missing main landmark target"
    );
    assert!(
        html.contains("<footer class=\"site-footer\">"),
        "{page_label}: missing footer landmark"
    );
    assert!(
        html.contains("aria-label=\"Breadcrumb\"") && html.contains("aria-current=\"page\""),
        "{page_label}: missing accessible breadcrumb landmark"
    );
    assert!(
        html.contains("id=\"theme-toggle\"") && html.contains("aria-pressed="),
        "{page_label}: missing accessible theme toggle"
    );

    let (without_styles, style_blocks) = extract_tag_segments(html, "style");
    let (markup_only, _) = extract_tag_segments(&without_styles, "script");
    assert_eq!(
        style_blocks.len(),
        1,
        "{page_label}: expected 1 inline style block"
    );
    let css = style_blocks[0];
    assert!(
        css.contains("prefers-reduced-motion: reduce"),
        "{page_label}: missing reduced-motion stylesheet guard"
    );
    assert!(
        css.contains("display: flex;")
            && css.contains("flex-direction: column;")
            && css.contains("min-height: 100vh;"),
        "{page_label}: body must be a flex column container for sticky footer"
    );
    for dead_css in [
        ".svc-card .links",
        ".svc-lead-actions .links",
        ".hint",
        "nth-child(4):last-child",
        ".empty-state h2",
        "pre.output.state-info",
        ".preview-meta:empty",
        ".mobile-jump-bar button",
        "notice.is-warn",
    ] {
        assert!(
            !css.contains(dead_css),
            "{page_label}: dead CSS selector/rule still present: {dead_css}"
        );
    }

    // Parse opening tags to verify unique IDs, label/ARIA targets, and single live region.
    let mut ids = HashSet::new();
    let mut refs: Vec<(&str, &str)> = Vec::new();
    for raw_tag in markup_only.split('<').skip(1) {
        if raw_tag.starts_with('/') || raw_tag.starts_with('!') {
            continue;
        }
        let Some(end) = raw_tag.find('>') else {
            continue;
        };
        let tag_body = &raw_tag[..end];
        let attrs = parse_quoted_attrs(tag_body);
        let mut tag_id = None;
        let mut has_aria_live = false;
        let mut has_role_status = false;

        for (name, val) in &attrs {
            match *name {
                "id" => {
                    assert!(
                        ids.insert(*val),
                        "{page_label}: duplicate id attribute '{val}'"
                    );
                    tag_id = Some(*val);
                }
                "for" => refs.push(("for", *val)),
                "aria-labelledby" | "aria-describedby" => {
                    for token in val.split_whitespace() {
                        refs.push((*name, token));
                    }
                }
                "aria-live" => has_aria_live = true,
                "role" if *val == "status" => has_role_status = true,
                _ => {}
            }
        }

        if let Some(id_val) = tag_id
            && matches!(id_val, "lookup-status" | "preview-meta" | "eventid-notice")
        {
            assert!(
                !has_aria_live && !has_role_status,
                "{page_label}: #{id_val} must not duplicate live-region announcements"
            );
        }
        if let Some(id_val) = tag_id
            && matches!(id_val, "lookup-mins-before" | "lookup-mins-after")
        {
            assert!(
                attrs.iter().any(|(k, v)| *k == "min" && *v == "0"),
                "{page_label}: #{id_val} must declare min=\"0\""
            );
        }
    }

    for (attr, target) in refs {
        assert!(
            ids.contains(target),
            "{page_label}: {attr}=\"{target}\" points to missing id"
        );
    }

    // Every <label> tag must either declare `for=` or wrap a control cleanly via `class="check-row"`.
    for (idx, chunk) in markup_only.split("<label").skip(1).enumerate() {
        let open_end = chunk
            .find('>')
            .unwrap_or_else(|| panic!("{page_label}: malformed <label> #{idx}"));
        let attrs = &chunk[..open_end];
        assert!(
            attrs.contains("for=") || attrs.contains("class=\"check-row\""),
            "{page_label}: unassociated bare <label{attrs}> found"
        );
    }

    if let Some(form_start) = markup_only.find("<form id=\"builder-form\"") {
        let form_end = markup_only[form_start..]
            .find("</form>")
            .map(|rel| form_start + rel)
            .unwrap_or(markup_only.len());
        let form_html = &markup_only[form_start..form_end];
        assert!(
            form_html.contains("type=\"submit\""),
            "{page_label}: #builder-form must include a submit button for Enter submission"
        );
    }
}

#[test]
fn embedded_ui_enforces_a11y_landmarks_labels_states_and_hierarchy() {
    let cfg = FdsnwsConfig::default();
    let base = "https://fdsn.example.org";

    let root_html = render_root_index_html(&cfg, base);
    assert_ui_a11y_and_hygiene(&root_html, "root index");
    assert!(root_html.contains("class=\"svc-lead\""));
    assert!(root_html.contains("class=\"compat-bar\""));

    // All services disabled shows explicit honest empty state instead of blank grid.
    let mut none_cfg = FdsnwsConfig::default();
    none_cfg.services.dataselect = false;
    none_cfg.services.station = false;
    none_cfg.services.event = false;
    none_cfg.services.availability = false;
    let empty_root = render_root_index_html(&none_cfg, base);
    assert_ui_a11y_and_hygiene(&empty_root, "empty root index");
    assert!(empty_root.contains("class=\"empty-state\""));
    assert!(!empty_root.contains("class=\"svc-lead\""));
    assert!(!empty_root.contains("class=\"compat-bar\""));

    for svc in [
        UiService::Dataselect,
        UiService::Station,
        UiService::Event,
        UiService::Availability,
        UiService::ExtAvailability,
    ] {
        let overview_html = render_service_index_html(svc, &cfg, base);
        assert_ui_a11y_and_hygiene(&overview_html, &format!("overview {}", svc.slug()));
        assert!(overview_html.contains("<th scope=\"row\">"));

        let builder_html = render_service_builder_html(svc, &cfg, base);
        assert_ui_a11y_and_hygiene(&builder_html, &format!("builder {}", svc.slug()));
        assert!(builder_html.contains("id=\"response-inspector\""));
        assert!(builder_html.contains("No response fetched yet."));
    }
}

#[tokio::test]
async fn embedded_ui_emits_etag_cache_control_and_returns_304_on_if_none_match() {
    let mut cfg = FdsnwsConfig::default();
    cfg.http.public_base_url = "https://fdsn.example.org".to_string();
    let state = FdsnwsState::new(cfg.clone()).unwrap();
    let app = build_router(state.clone(), ListenerContext::default());

    for path in ["/", "/fdsnws/dataselect/1/", "/fdsnws/dataselect/1/builder"] {
        let resp = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "expected 200 on {path}");
        assert_eq!(
            resp.headers().get(CACHE_CONTROL).unwrap(),
            "no-cache",
            "expected Cache-Control: no-cache on {path}"
        );
        let etag = resp
            .headers()
            .get(ETAG)
            .expect("ETag header missing")
            .to_str()
            .unwrap()
            .to_string();
        let body = read_body_string(resp.into_body()).await;
        assert_ui_a11y_and_hygiene(&body, &format!("http {path}"));

        for inm in [etag.as_str(), &format!("W/{etag}")] {
            let hit = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .header(IF_NONE_MATCH, inm)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                hit.status(),
                StatusCode::NOT_MODIFIED,
                "expected 304 for {path} with {inm}"
            );
            assert_eq!(hit.headers().get(ETAG).unwrap().to_str().unwrap(), etag);
            assert_eq!(hit.headers().get(CACHE_CONTROL).unwrap(), "no-cache");
            assert!(hit.headers().get(CONTENT_TYPE).is_none());
            assert!(hit.headers().get(CONTENT_DISPOSITION).is_none());
            assert!(hit.headers().get(CONTENT_ENCODING).is_none());
            assert!(read_body_bytes(hit.into_body()).await.is_empty());
        }
    }

    // Live config changes visible in rendered UI must invalidate the old ETag.
    let root_first = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let old_etag = root_first
        .headers()
        .get(ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let mut updated_cfg = cfg;
    updated_cfg.services.source = "UpdatedSource".to_string();
    updated_cfg.services.allow_miniseed3 = true;
    state.update_config(updated_cfg).unwrap();

    let after_reload = app
        .oneshot(
            Request::builder()
                .uri("/")
                .header(IF_NONE_MATCH, old_etag.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_reload.status(), StatusCode::OK);
    let new_etag = after_reload
        .headers()
        .get(ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_ne!(new_etag, old_etag);
}

#[tokio::test]
async fn embedded_ui_builder_javascript_behavior() {
    let mut cfg = FdsnwsConfig::default();
    cfg.http.public_base_url = "https://fdsn.example.org".to_string();
    cfg.services.allow_miniseed3 = true;
    cfg.services.event_geojson = true;
    let state = FdsnwsState::new(cfg).unwrap();
    let app = build_router(state, ListenerContext::default());

    let fetch_page = |path: &'static str| {
        let router = app.clone();
        async move {
            let resp = router
                .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            read_body_string(resp.into_body()).await
        }
    };

    let ds_html = fetch_page("/fdsnws/dataselect/1/builder").await;
    let ev_html = fetch_page("/fdsnws/event/1/builder").await;
    let av_html = fetch_page("/fdsnws/availability/1/builder").await;

    let (_, ds_scripts) = extract_tag_segments(&ds_html, "script");
    assert_eq!(ds_scripts.len(), 3);
    let (_, ev_scripts) = extract_tag_segments(&ev_html, "script");
    assert_eq!(ev_scripts.len(), 3);
    let (_, av_scripts) = extract_tag_segments(&av_html, "script");
    assert_eq!(av_scripts.len(), 3);

    let dir = TempDir::new().unwrap();
    let payload_path = dir.path().join("pages.json");
    let harness_path = dir.path().join("verify_builder_js.mjs");

    let payload = serde_json::json!({
        "dataselect": { "html": ds_html, "scripts": ds_scripts },
        "event": { "html": ev_html, "scripts": ev_scripts },
        "availability": { "html": av_html, "scripts": av_scripts },
    });
    fs::write(&payload_path, serde_json::to_string(&payload).unwrap()).unwrap();

    let harness_js = r##"
import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";

const pages = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));

function decodeEntities(raw) {
  return raw
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&amp;/g, "&");
}

function parseAttrs(raw) {
  const attrs = new Map();
  const re = /([^\s=/>]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>`]+)))?/g;
  let m;
  while ((m = re.exec(raw)) !== null) {
    const k = m[1].toLowerCase();
    const v = m[2] !== undefined ? m[2] : m[3] !== undefined ? m[3] : m[4] !== undefined ? m[4] : "";
    attrs.set(k, decodeEntities(v));
  }
  return attrs;
}

class MockClassList {
  constructor(el) { this.el = el; }
  _list() {
    const raw = this.el.attrs.get("class") || "";
    return raw ? raw.trim().split(/\s+/) : [];
  }
  _save(arr) { this.el.attrs.set("class", arr.join(" ")); }
  contains(c) { return this._list().includes(c); }
  add(...cs) {
    const arr = this._list();
    for (const c of cs) if (!arr.includes(c)) arr.push(c);
    this._save(arr);
  }
  remove(...cs) { this._save(this._list().filter((x) => !cs.includes(x))); }
  toggle(c, force) {
    const has = this.contains(c);
    const want = force === undefined ? !has : Boolean(force);
    if (want) this.add(c); else this.remove(c);
    return want;
  }
}

class MockElement {
  constructor(tag, attrs = new Map()) {
    this.nodeType = 1;
    this.tagName = tag.toUpperCase();
    this.attrs = attrs;
    this.childNodes = [];
    this.parentNode = null;
    this.listeners = new Map();
    this.classList = new MockClassList(this);
    this.disabled = attrs.has("disabled");
    this.checked = attrs.has("checked");
    this._initialChecked = this.checked;
    this.value = attrs.has("value") ? attrs.get("value") : "";
    this._initialValue = this.value;
    this.type = (attrs.get("type") || (tag === "select" ? "select-one" : "")).toLowerCase();
    this.validity = { badInput: false };
    this.style = {};
    this._doc = null;
  }
  get firstChild() { return this.childNodes[0] || null; }
  appendChild(node) {
    if (node.parentNode) node.parentNode.removeChild(node);
    node.parentNode = this;
    if (this._doc && node.nodeType === 1) node._assignDoc(this._doc);
    this.childNodes.push(node);
    return node;
  }
  removeChild(node) {
    const idx = this.childNodes.indexOf(node);
    if (idx >= 0) {
      this.childNodes.splice(idx, 1);
      node.parentNode = null;
    }
    return node;
  }
  _assignDoc(doc) {
    this._doc = doc;
    for (const ch of this.childNodes) if (ch.nodeType === 1) ch._assignDoc(doc);
  }
  getAttribute(k) {
    const lk = k.toLowerCase();
    return this.attrs.has(lk) ? this.attrs.get(lk) : null;
  }
  setAttribute(k, v) {
    const lk = k.toLowerCase();
    const sv = String(v);
    this.attrs.set(lk, sv);
    if (lk === "disabled") this.disabled = true;
    if (lk === "value") this.value = sv;
  }
  removeAttribute(k) {
    const lk = k.toLowerCase();
    this.attrs.delete(lk);
    if (lk === "disabled") this.disabled = false;
  }
  get textContent() {
    return this.childNodes.map((n) => (n.nodeType === 3 ? n.textContent : n.textContent)).join("");
  }
  set textContent(v) {
    this.childNodes = v ? [{ nodeType: 3, textContent: String(v), parentNode: this }] : [];
  }
  matches(sel) {
    if (sel.startsWith(".")) return this.classList.contains(sel.slice(1));
    const attrM = sel.match(/^([a-z0-9_-]*)\[([^\]=]+)(?:="([^"]*)")?\](:checked)?$/i);
    if (attrM) {
      const [, tag, attr, val, checkedPseudo] = attrM;
      if (tag && this.tagName !== tag.toUpperCase()) return false;
      const got = this.getAttribute(attr);
      if (got === null) return false;
      if (val !== undefined && got !== val) return false;
      if (checkedPseudo && !this.checked) return false;
      return true;
    }
    return false;
  }
  closest(sel) {
    let cur = this;
    while (cur && cur.nodeType === 1) {
      if (cur.matches(sel)) return cur;
      cur = cur.parentNode;
    }
    return null;
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (node) => {
      for (const ch of node.childNodes) {
        if (ch.nodeType === 1) {
          if (ch.matches(sel)) out.push(ch);
          walk(ch);
        }
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  addEventListener(type, fn) {
    if (!this.listeners.has(type)) this.listeners.set(type, []);
    this.listeners.get(type).push(fn);
  }
  dispatchEvent(evt) {
    if (!evt.target) evt.target = this;
    if (evt.type === "submit" && this.tagName === "FORM") {
      // Simulate real HTML implicit submission guard: multi-input forms require an enabled submit button.
      const submitBtns = this.querySelectorAll('button[type="submit"]');
      const hasActiveSubmit = submitBtns.some((b) => !b.disabled && !b.attrs.has("hidden"));
      assert.ok(hasActiveSubmit, "HTML form missing active submit button for Enter submission");
    }
    const fns = this.listeners.get(evt.type) || [];
    for (const fn of fns) fn(evt);
    if (evt.bubbles && this.parentNode && this.parentNode.nodeType === 1) {
      this.parentNode.dispatchEvent(evt);
    }
  }
  focus() { if (this._doc) this._doc.activeElement = this; }
  click() { this.dispatchEvent({ type: "click", target: this, bubbles: true }); }
  reset() {
    const walk = (node) => {
      for (const ch of node.childNodes) {
        if (ch.nodeType === 1) {
          if (ch.tagName === "INPUT" || ch.tagName === "SELECT") {
            ch.value = ch._initialValue;
            ch.checked = ch._initialChecked;
          }
          walk(ch);
        }
      }
    };
    walk(this);
  }
}

function buildDom(html) {
  const voidTags = new Set(["meta", "link", "input", "br", "hr", "wbr", "img"]);
  const docEl = new MockElement("html");
  const body = new MockElement("body");
  docEl.appendChild(body);
  const stack = [body];
  let i = 0;
  while (i < html.length) {
    const lt = html.indexOf("<", i);
    if (lt < 0) break;
    if (lt > i) {
      const txt = html.slice(i, lt);
      if (txt.trim()) {
        stack[stack.length - 1].childNodes.push({
          nodeType: 3,
          textContent: decodeEntities(txt),
          parentNode: stack[stack.length - 1],
        });
      }
    }
    const gt = html.indexOf(">", lt);
    if (gt < 0) break;
    const raw = html.slice(lt + 1, gt).trim();
    i = gt + 1;
    if (!raw || raw.startsWith("!")) continue;
    if (raw.startsWith("/")) {
      const closeTag = raw.slice(1).trim().toLowerCase();
      while (stack.length > 1 && stack[stack.length - 1].tagName.toLowerCase() !== closeTag) {
        stack.pop();
      }
      if (stack.length > 1) stack.pop();
      continue;
    }
    const selfClose = raw.endsWith("/");
    const clean = selfClose ? raw.slice(0, -1).trim() : raw;
    const sp = clean.search(/\s/);
    const tag = (sp < 0 ? clean : clean.slice(0, sp)).toLowerCase();
    const attrStr = sp < 0 ? "" : clean.slice(sp + 1);
    if (tag === "script" || tag === "style") {
      const endTag = html.indexOf(`</${tag}>`, i);
      if (endTag >= 0) i = endTag + tag.length + 3;
      continue;
    }
    if (tag === "html" || tag === "head" || tag === "body") continue;
    const el = new MockElement(tag, parseAttrs(attrStr));
    stack[stack.length - 1].appendChild(el);
    if (!selfClose && !voidTags.has(tag)) {
      stack.push(el);
      if (tag === "select") el._isSelect = true;
    }
  }
  const initSelects = (node) => {
    for (const ch of node.childNodes) {
      if (ch.nodeType === 1) {
        if (ch.tagName === "SELECT") {
          const opts = ch.childNodes.filter((n) => n.nodeType === 1 && n.tagName === "OPTION");
          const chosen = opts.find((o) => o.attrs.has("selected")) || opts[0];
          ch.value = chosen ? chosen.value : "";
          ch._initialValue = ch.value;
        } else {
          initSelects(ch);
        }
      }
    }
  };
  initSelects(body);

  const doc = {
    documentElement: docEl,
    body,
    activeElement: null,
    createElement(tag) {
      const el = new MockElement(tag);
      el._doc = doc;
      return el;
    },
    createTextNode(text) { return { nodeType: 3, textContent: String(text), parentNode: null }; },
    getElementById(id) {
      let found = null;
      const walk = (n) => {
        if (found) return;
        for (const ch of n.childNodes) {
          if (ch.nodeType === 1) {
            if (ch.getAttribute("id") === id) { found = ch; return; }
            walk(ch);
          }
        }
      };
      walk(docEl);
      return found;
    },
  };
  docEl._assignDoc(doc);
  return doc;
}

function mountPage(page, pathname, fetchImpl) {
  const document = buildDom(page.html);
  const windowListeners = new Map();
  const createdBlobs = [];
  const revokedUrls = [];
  let blobSeq = 0;

  const FakeURL = {
    createObjectURL(blob) {
      blobSeq += 1;
      const u = `blob:test/${blobSeq}`;
      createdBlobs.push({ url: u, size: blob.size, type: blob.type });
      return u;
    },
    revokeObjectURL(u) { revokedUrls.push(u); },
  };

  const windowObj = {
    location: { pathname },
    matchMedia: () => ({ matches: false, addEventListener() {} }),
    requestAnimationFrame: (cb) => cb(),
    setTimeout,
    addEventListener(type, fn) {
      if (!windowListeners.has(type)) windowListeners.set(type, []);
      windowListeners.get(type).push(fn);
    },
    dispatchWindowEvent(type) {
      for (const fn of windowListeners.get(type) || []) fn({ type });
    },
  };

  const sandbox = {
    window: windowObj,
    document,
    localStorage: { getItem: () => null, setItem() {} },
    navigator: {},
    URL: FakeURL,
    Blob,
    TextDecoder,
    AbortController,
    fetch: fetchImpl,
    setTimeout,
    clearTimeout,
    Promise,
    Number,
    String,
    Date,
    encodeURIComponent,
    decodeURIComponent,
    isNaN,
    isFinite,
    Uint8Array,
  };
  sandbox.window.window = windowObj;
  const ctx = vm.createContext(sandbox);
  for (const script of page.scripts) {
    vm.runInContext(script, ctx);
  }
  return { document, windowObj, createdBlobs, revokedUrls };
}

function makeChunkedStream(chunks, onCancel) {
  let idx = 0;
  return new ReadableStream({
    pull(controller) {
      if (idx < chunks.length) {
        controller.enqueue(chunks[idx]);
        idx += 1;
      } else {
        controller.close();
      }
    },
    cancel(reason) {
      if (onCancel) onCancel(idx, reason);
    },
  });
}

async function flush() {
  for (let i = 0; i < 12; i += 1) {
    await new Promise((r) => setTimeout(r, 0));
  }
}

// Verify subpath same-origin fetch, Enter submit, truncated error links, and waveform download filenames.
{
  const fetchCalls = [];
  let mode = "error-long";
  let cancelCount = 0;

  const env = mountPage(pages.dataselect, "/crust/fdsnws/dataselect/1/builder", async (url, opts) => {
    fetchCalls.push({ url, opts });
    if (url.includes("/fdsnws/event/1/query")) {
      return {
        ok: true,
        status: 200,
        statusText: "OK",
        headers: new Headers({ "content-type": "text/plain; charset=utf-8" }),
        async text() {
          return "#EventID|Time\nsmi:org.example/ev/1|2024-06-01T12:00:00.123456Z\n";
        },
      };
    }
    if (mode === "error-long") {
      const longErr = "E".repeat(70000);
      return {
        ok: false,
        status: 400,
        statusText: "Bad Request",
        headers: new Headers({ "content-type": "text/plain; charset=utf-8" }),
        body: makeChunkedStream([new TextEncoder().encode(longErr)]),
      };
    }
    if (mode === "text-stream-cancel") {
      const chunks = Array.from({ length: 12 }, () => new TextEncoder().encode("X".repeat(10000)));
      return {
        ok: true,
        status: 200,
        statusText: "OK",
        headers: new Headers({ "content-type": "text/plain; charset=utf-8" }),
        body: makeChunkedStream(chunks, (readIdx) => {
          cancelCount += 1;
          assert.ok(readIdx < chunks.length, `expected early stream cancel, read ${readIdx}/${chunks.length}`);
        }),
      };
    }
    if (mode === "mseed3") {
      return {
        ok: true,
        status: 200,
        statusText: "OK",
        headers: new Headers({ "content-type": "application/vnd.fdsn.mseed3" }),
        body: makeChunkedStream([new Uint8Array([1, 2, 3, 4])]),
      };
    }
    if (mode === "mseed2-cd") {
      return {
        ok: true,
        status: 200,
        statusText: "OK",
        headers: new Headers({
          "content-type": "application/vnd.fdsn.mseed",
          "content-disposition": 'attachment; filename="../../safe-name.mseed"',
        }),
        body: makeChunkedStream([new Uint8Array([5, 6, 7])]),
      };
    }
    if (mode === "oversized-binary") {
      return {
        ok: true,
        status: 200,
        statusText: "OK",
        headers: new Headers({
          "content-type": "application/vnd.fdsn.mseed3",
          "content-length": String(20 * 1024 * 1024),
        }),
        body: makeChunkedStream([new Uint8Array([9])], () => { cancelCount += 1; }),
      };
    }
    throw new Error(`unexpected mode: ${mode}`);
  });

  const { document, windowObj, createdBlobs, revokedUrls } = env;
  const form = document.getElementById("builder-form");
  const builtUrl = document.getElementById("built-url");
  const openBtn = document.getElementById("open-url-btn");
  const netInput = document.getElementById("f-net");
  const evLookupInput = document.getElementById("lookup-event-id");
  const actions = document.getElementById("preview-actions");
  const trunc = document.getElementById("preview-truncation-notice");

  assert.equal(document.getElementById("lookup-mins-before").getAttribute("min"), "0");
  assert.equal(document.getElementById("lookup-mins-after").getAttribute("min"), "0");

  netInput.value = "IU";
  form.dispatchEvent({ type: "input", target: netInput, bubbles: true });
  assert.equal(builtUrl.textContent, "https://fdsn.example.org/fdsnws/dataselect/1/query?network=IU");
  assert.equal(openBtn.getAttribute("href"), "https://fdsn.example.org/fdsnws/dataselect/1/query?network=IU");

  // Enter while focused on lookup input triggers Event Lookup once on same-origin subpath.
  evLookupInput.value = "smi:org.example/ev/1";
  evLookupInput.focus();
  let prevented = false;
  form.dispatchEvent({ type: "submit", preventDefault() { prevented = true; } });
  assert.equal(prevented, true);
  await flush();
  assert.equal(fetchCalls.length, 1);
  assert.ok(fetchCalls[0].url.startsWith("/crust/fdsnws/event/1/query?eventid="));
  assert.equal(document.getElementById("f-start").value, "2024-06-01T11:58:00.123Z");
  assert.equal(document.getElementById("f-end").value, "2024-06-01T12:10:00.123Z");

  // Enter while focused on network input triggers Fetch Preview once on same-origin subpath.
  netInput.focus();
  form.dispatchEvent({ type: "submit", preventDefault() {} });
  await flush();
  assert.equal(fetchCalls.length, 2);
  assert.ok(fetchCalls[1].url.startsWith("/crust/fdsnws/dataselect/1/query?"));
  assert.equal(trunc.classList.contains("hidden"), false);
  const errButtons = actions.childNodes.map((n) => n.textContent);
  assert.ok(errButtons.includes("Retry Request"), "missing Retry Request on truncated error");
  assert.ok(errButtons.includes("Open Full Response"), "missing Open Full Response on truncated error");
  const fullLink = actions.childNodes.find((n) => n.textContent === "Open Full Response");
  assert.ok(fullLink.getAttribute("href").startsWith("https://fdsn.example.org/fdsnws/dataselect/1/query?"));

  mode = "text-stream-cancel";
  document.getElementById("fetch-url-btn").click();
  await flush();
  assert.equal(cancelCount, 1);
  assert.ok(trunc.textContent.includes("stream stopped early"));

  mode = "mseed3";
  document.getElementById("fetch-url-btn").click();
  await flush();
  let dl = actions.childNodes.find((n) => n.textContent === "Download miniSEED");
  assert.equal(dl.getAttribute("download"), "fdsnws-waveform.mseed3");
  assert.equal(createdBlobs.length, 1);

  mode = "mseed2-cd";
  document.getElementById("fetch-url-btn").click();
  await flush();
  dl = actions.childNodes.find((n) => n.textContent === "Download miniSEED");
  assert.equal(dl.getAttribute("download"), "safe-name.mseed");
  assert.equal(revokedUrls.length, 1);

  windowObj.dispatchWindowEvent("pagehide");
  assert.equal(revokedUrls.length, 2);

  // Oversized binary (> 16 MiB) skips Blob buffering and links directly to public display URL.
  mode = "oversized-binary";
  document.getElementById("fetch-url-btn").click();
  await flush();
  dl = actions.childNodes.find((n) => n.textContent === "Download miniSEED");
  assert.equal(createdBlobs.length, 2);
  assert.ok(dl.getAttribute("href").startsWith("https://fdsn.example.org/fdsnws/dataselect/1/query?"));
  assert.equal(dl.getAttribute("download"), "fdsnws-waveform.mseed3");
}

// Verify Event builder mutual exclusion toggles #eventid-notice and [data-event-filter].
{
  const { document } = mountPage(pages.event, "/fdsnws/event/1/builder", async () => ({
    ok: true, status: 204, statusText: "No Content", headers: new Headers(),
  }));
  const form = document.getElementById("builder-form");
  const evInput = document.getElementById("f-eventid");
  const notice = document.getElementById("eventid-notice");
  const minMag = document.getElementById("f-minmag");

  assert.equal(notice.classList.contains("hidden"), true);
  assert.equal(minMag.disabled, false);

  evInput.value = "smi:org.example/event/1";
  minMag.value = "5.0";
  form.dispatchEvent({ type: "input", target: evInput, bubbles: true });
  assert.equal(notice.classList.contains("hidden"), false);
  assert.equal(minMag.disabled, true);
  assert.equal(
    document.getElementById("built-url").textContent,
    "https://fdsn.example.org/fdsnws/event/1/query?eventid=smi%3Aorg.example%2Fevent%2F1"
  );

  evInput.value = "";
  form.dispatchEvent({ type: "input", target: evInput, bubbles: true });
  assert.equal(notice.classList.contains("hidden"), true);
  assert.equal(minMag.disabled, false);
}

// Verify Availability builder endpoint toggling hides query-only fields on extent.
{
  const { document } = mountPage(pages.availability, "/fdsnws/availability/1/builder", async () => ({
    ok: true, status: 204, statusText: "No Content", headers: new Headers(),
  }));
  const form = document.getElementById("builder-form");
  const radios = form.querySelectorAll('input[name="endpoint-mode"]');
  const overlapWrap = document.getElementById("merge-overlap-wrap");

  assert.equal(document.getElementById("lookup-mins-before").getAttribute("min"), "0");
  assert.equal(document.getElementById("lookup-mins-after").getAttribute("min"), "0");

  assert.equal(overlapWrap.classList.contains("hidden"), false);
  for (const r of radios) r.checked = r.value === "extent";
  form.dispatchEvent({ type: "change", target: radios[2], bubbles: true });
  assert.equal(overlapWrap.classList.contains("hidden"), true);
  assert.equal(
    document.getElementById("built-url").textContent,
    "https://fdsn.example.org/fdsnws/availability/1/extent"
  );
}

// Verify Event Time Window Lookup preserves non-zero ms and strips only .000Z.
{
  let originTime = "";
  const { document } = mountPage(pages.dataselect, "/fdsnws/dataselect/1/builder", async () => ({
    ok: true,
    status: 200,
    statusText: "OK",
    headers: new Headers({ "content-type": "text/plain; charset=utf-8" }),
    async text() {
      return `#EventID|Time\nsmi:org.example/ev/1|${originTime}\n`;
    },
  }));
  const evLookupInput = document.getElementById("lookup-event-id");
  const lookupBtn = document.getElementById("event-lookup-btn");
  const startEl = document.getElementById("f-start");
  const endEl = document.getElementById("f-end");
  evLookupInput.value = "smi:org.example/ev/1";

  for (const tc of [
    { origin: "2024-06-01T12:00:00.123456", start: "2024-06-01T11:58:00.123Z", end: "2024-06-01T12:10:00.123Z" },
    { origin: "2024-06-01T12:00:00.000Z", start: "2024-06-01T11:58:00Z", end: "2024-06-01T12:10:00Z" },
    { origin: "2024-06-01T12:00:00", start: "2024-06-01T11:58:00Z", end: "2024-06-01T12:10:00Z" },
  ]) {
    originTime = tc.origin;
    lookupBtn.click();
    await flush();
    assert.equal(startEl.value, tc.start, `origin=${tc.origin} starttime`);
    assert.equal(endEl.value, tc.end, `origin=${tc.origin} endtime`);
  }
}
"##;
    fs::write(&harness_path, harness_js).unwrap();

    let output = Command::new("node")
        .arg(&harness_path)
        .arg(&payload_path)
        .output()
        .expect("execute node JS behavior suite");
    assert!(
        output.status.success(),
        "node JS behavior harness failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn event_limits_disabled_service_and_xml_hide_flags() {
    let driver = Arc::new(SqlEventDriver::connect("sqlite::memory:").await.unwrap());
    let mut cfg = FdsnwsConfig::default();
    cfg.limits.event_max_results = 2;
    cfg.events.hide_comments = true;
    cfg.events.hide_station_magnitudes = false;

    let records = parse_quakeml_str(SAMPLE_QUAKEML, &cfg.events).unwrap();
    driver.upsert_events(&records).await.unwrap();

    let driver_dyn: Arc<dyn EventDriver> = driver;
    let state = FdsnwsState::with_event_driver(cfg.clone(), Some(driver_dyn)).unwrap();
    let app = build_router(state, ListenerContext::default());

    // limit > event_max_results -> 413
    let resp_limit = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?limit=3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_limit.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Unbounded query matching > event_max_results -> 413
    let resp_overflow = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_overflow.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // limit <= event_max_results -> 200 and honors hide_comments + hide_station_magnitudes=false
    let resp_ok = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?eventid=smi:org.example/event/ev-jp-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_ok.status(), StatusCode::OK);
    let xml = read_body_string(resp_ok.into_body()).await;
    assert!(!xml.contains("<comment>"));
    assert!(xml.contains("<stationMagnitude"));

    // Disabled event service returns 404 across query, catalogs, contributors, and UI
    let mut disabled_cfg = FdsnwsConfig::default();
    disabled_cfg.services.event = false;
    let disabled_app = build_router(
        FdsnwsState::new(disabled_cfg).unwrap(),
        ListenerContext::default(),
    );
    for path in [
        "/fdsnws/event/1/query",
        "/fdsnws/event/1/catalogs",
        "/fdsnws/event/1/contributors",
        "/fdsnws/event/1/",
        "/fdsnws/event/1/builder",
    ] {
        let resp = disabled_app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "expected 404 for {path}"
        );
    }
    for post_path in [
        "/fdsnws/event/1/query",
        "/fdsnws/event/1/catalogs",
        "/fdsnws/event/1/contributors",
    ] {
        let post_disabled = disabled_app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(post_path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            post_disabled.status(),
            StatusCode::NOT_FOUND,
            "expected 404 for POST {post_path} when event service is disabled"
        );
    }
}

#[tokio::test]
async fn update_config_preserves_event_driver_across_live_reloads() {
    let driver = Arc::new(SqlEventDriver::connect("sqlite::memory:").await.unwrap());
    let cfg = FdsnwsConfig::default();
    let records = parse_quakeml_str(SAMPLE_QUAKEML, &cfg.events).unwrap();
    driver.upsert_events(&records).await.unwrap();

    let driver_dyn: Arc<dyn EventDriver> = driver;
    let state = FdsnwsState::with_event_driver(cfg.clone(), Some(driver_dyn)).unwrap();
    assert!(state.snapshot().event_driver.is_some());

    let mut reloaded = cfg;
    reloaded.services.event_geojson = true;
    reloaded.events.hide_comments = true;
    state.update_config(reloaded).unwrap();

    let snap = state.snapshot();
    assert!(snap.event_driver.is_some());
    assert!(snap.config.services.event_geojson);
    assert!(snap.config.events.hide_comments);
}

#[tokio::test]
async fn ui_escapes_hostile_headers_and_config_and_uses_prefixed_brand_link() {
    let mut cfg = FdsnwsConfig::default();
    cfg.services.source = "Net<script>\"'&".to_string();
    cfg.services.agency_id = "AG&\"'<>".to_string();

    let hostile_base = "https://evil.example/\"><script>alert(1)</script>";
    let root_html = render_root_index_html(&cfg, hostile_base);
    assert!(!root_html.contains("<script>alert(1)</script>"));
    assert!(!root_html.contains("Net<script>"));
    assert!(root_html.contains("Net&lt;script&gt;&quot;&#39;&amp;"));
    assert!(root_html.contains("AG&amp;&quot;&#39;&lt;&gt;"));
    assert!(root_html.contains(
        "class=\"brand\" href=\"https://evil.example/&quot;&gt;&lt;script&gt;alert(1)&lt;/script&gt;/\""
    ));

    let idx_html = render_service_index_html(UiService::Event, &cfg, hostile_base);
    assert!(!idx_html.contains("<script>alert(1)</script>"));

    let builder_html = render_service_builder_html(UiService::Dataselect, &cfg, hostile_base);
    assert!(!builder_html.contains("<script>alert(1)</script>"));
    assert!(builder_html.contains("replace(/(\\.\\d{3})\\d+/, \"$1\")"));

    // Prefixed public_base_url preserves prefix on brand link
    let mut prefixed_cfg = FdsnwsConfig::default();
    prefixed_cfg.http.public_base_url = "https://fdsn.example.org/crust".to_string();
    let prefixed_root = render_root_index_html(&prefixed_cfg, &prefixed_cfg.http.public_base_url);
    assert!(prefixed_root.contains("<a class=\"brand\" href=\"https://fdsn.example.org/crust/\">"));

    // Hostile Host header through router when public_base_url is unset (no '/' so sanitize_host passes it through)
    let state = FdsnwsState::new(cfg).unwrap();
    let app = build_router(state, ListenerContext::default());
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/")
                .header(HOST, "evil.example\"onmouseover=\"alert(1)&'<>")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = read_body_string(resp.into_body()).await;
    assert!(!body.contains("\"onmouseover=\""));
    assert!(body.contains("evil.example&quot;onmouseover=&quot;alert(1)&amp;&#39;&lt;&gt;"));
}

#[test]
fn quakeml_preserves_xml_entities_ancestor_xmlns_and_multiline_text_when_formatted() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2"
           xmlns:q="http://quakeml.org/xmlns/quakeml/1.2"
           xmlns:catalog="http://anss.org/xmlns/catalog/0.1"
           xmlns:iris="http://service.iris.edu/fdsnws/event/1/">
  <eventParameters publicID="smi:a/ep" xmlns:bed="http://quakeml.org/xmlns/bed/1.2">
    <event publicID="smi:ent/1" catalog:datasource="us" iris:catalog="ISC">
      <preferredOriginID>smi:ent/o1</preferredOriginID>
      <description>
        <text>Foo &amp; Bar &lt;1&gt; &#x2014; Baz
line2 &amp; trailing
&amp; start and end &amp;
&amp; &lt; spaced</text>
        <type>region name</type>
      </description>
      <origin publicID="smi:ent/o1">
        <time><value>2024-05-01T00:00:00Z</value></time>
        <latitude><value>10.0</value></latitude>
        <longitude><value>20.0</value></longitude>
      </origin>
    </event>
  </eventParameters>
</q:quakeml>"#;

    let records = parse_quakeml_str(xml, &EventsConfig::default()).unwrap();
    assert_eq!(records.len(), 1);
    let ev = &records[0];
    assert_eq!(
        ev.region_name,
        "Foo & Bar <1> \u{2014} Baz\nline2 & trailing\n& start and end &\n& < spaced"
    );
    assert!(
        ev.quakeml_event_xml
            .contains("xmlns:catalog=\"http://anss.org/xmlns/catalog/0.1\"")
    );
    assert!(
        ev.quakeml_event_xml
            .contains("xmlns:iris=\"http://service.iris.edu/fdsnws/event/1/\"")
    );
    assert!(
        ev.quakeml_event_xml
            .contains("xmlns:bed=\"http://quakeml.org/xmlns/bed/1.2\"")
    );
    // Do not duplicate envelope default namespaces onto <event>
    assert!(
        !ev.quakeml_event_xml
            .contains("xmlns=\"http://quakeml.org/xmlns/bed/1.2\"")
    );
    assert!(
        !ev.quakeml_event_xml
            .contains("xmlns:q=\"http://quakeml.org/xmlns/quakeml/1.2\"")
    );

    let rendered_pretty = render_events_quakeml(
        &records,
        &ServicesConfig::default(),
        QuakeMlRenderOptions {
            formatted: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(rendered_pretty.contains("Foo &amp; Bar &lt;1&gt; &#x2014; Baz\nline2 &amp; trailing\n&amp; start and end &amp;\n&amp; &lt; spaced</text>"));
    assert!(!rendered_pretty.contains("\n    line2"));
    assert!(rendered_pretty.contains("xmlns:catalog=\"http://anss.org/xmlns/catalog/0.1\""));
    assert!(rendered_pretty.contains("xmlns:iris=\"http://service.iris.edu/fdsnws/event/1/\""));

    // Round-trip re-parse of rendered pretty QuakeML must yield identical region_name
    let reparsed = parse_quakeml_str(&rendered_pretty, &EventsConfig::default()).unwrap();
    assert_eq!(reparsed.len(), 1);
    assert_eq!(reparsed[0].region_name, ev.region_name);
}

#[test]
fn quakeml_fallback_untrimmed_preferred_ids_and_derived_origin_retention() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2">
  <eventParameters publicID="smi:a/ep">
    <event publicID="smi:fb/1">
      <preferredOriginID>smi:missing/origin</preferredOriginID>
      <preferredMagnitudeID>smi:missing/mag</preferredMagnitudeID>
      <origin publicID=" smi:fb/o1 ">
        <time><value>2024-05-01T00:00:00Z</value></time>
        <latitude><value>1.0</value></latitude>
        <longitude><value>2.0</value></longitude>
      </origin>
      <origin publicID="smi:fb/o2">
        <time><value>2024-05-01T00:00:05Z</value></time>
        <latitude><value>3.0</value></latitude>
        <longitude><value>4.0</value></longitude>
      </origin>
      <magnitude publicID=" smi:fb/m1 ">
        <mag><value>4.5</value></mag>
        <type>ML</type>
      </magnitude>
    </event>
    <event publicID="smi:derived/1">
      <preferredOriginID> smi:derived/o-pref </preferredOriginID>
      <preferredMagnitudeID> smi:derived/m-mw </preferredMagnitudeID>
      <origin publicID="smi:derived/o-pref">
        <time><value>2024-05-02T00:00:00Z</value></time>
        <latitude><value>10.0</value></latitude>
        <longitude><value>20.0</value></longitude>
      </origin>
      <origin publicID="smi:derived/o-mag">
        <time><value>2024-05-02T00:00:01Z</value></time>
        <latitude><value>10.1</value></latitude>
        <longitude><value>20.1</value></longitude>
      </origin>
      <origin publicID="smi:derived/o-extra">
        <time><value>2024-05-02T00:00:02Z</value></time>
        <latitude><value>10.2</value></latitude>
        <longitude><value>20.2</value></longitude>
      </origin>
      <magnitude publicID="smi:derived/m-mw">
        <mag><value>5.7</value></mag>
        <type>Mw</type>
        <originID>smi:derived/o-mag</originID>
      </magnitude>
    </event>
  </eventParameters>
</q:quakeml>"#;

    let records = parse_quakeml_str(xml, &EventsConfig::default()).unwrap();
    assert_eq!(records.len(), 2);

    // Fallback when <preferredOriginID>/<preferredMagnitudeID> are unmatched
    let fb = &records[0];
    assert_eq!(fb.preferred_origin_id.as_deref(), Some("smi:fb/o1"));
    assert_eq!(fb.preferred_magnitude_id.as_deref(), Some("smi:fb/m1"));
    assert_eq!(fb.magnitude, Some(4.5));
    let fb_filtered = filter_quakeml_event_xml(
        &fb.quakeml_event_xml,
        fb.preferred_origin_id.as_deref(),
        fb.preferred_magnitude_id.as_deref(),
        QuakeMlRenderOptions::default(),
    )
    .unwrap();
    assert!(fb_filtered.contains("smi:fb/o1"));
    assert!(!fb_filtered.contains("smi:fb/o2"));
    assert!(fb_filtered.contains("smi:fb/m1"));

    // Untrimmed preferred IDs match + derived origin referenced by preferred magnitude is retained
    let drv = &records[1];
    assert_eq!(
        drv.preferred_origin_id.as_deref(),
        Some("smi:derived/o-pref")
    );
    assert_eq!(
        drv.preferred_magnitude_id.as_deref(),
        Some("smi:derived/m-mw")
    );
    let drv_filtered = filter_quakeml_event_xml(
        &drv.quakeml_event_xml,
        drv.preferred_origin_id.as_deref(),
        drv.preferred_magnitude_id.as_deref(),
        QuakeMlRenderOptions::default(),
    )
    .unwrap();
    assert!(drv_filtered.contains("smi:derived/o-pref"));
    assert!(drv_filtered.contains("smi:derived/o-mag"));
    assert!(!drv_filtered.contains("smi:derived/o-extra"));
}

#[tokio::test]
async fn orderby_magnitude_with_magnitudetype_sorts_by_matched_secondary_magnitude() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2">
  <eventParameters publicID="smi:a/ep">
    <event publicID="smi:sort/ev-high-ml-low-mw">
      <preferredOriginID>smi:sort/o1</preferredOriginID>
      <preferredMagnitudeID>smi:sort/m1-ml</preferredMagnitudeID>
      <origin publicID="smi:sort/o1">
        <time><value>2024-05-01T00:00:00Z</value></time>
        <latitude><value>1.0</value></latitude>
        <longitude><value>1.0</value></longitude>
      </origin>
      <magnitude publicID="smi:sort/m1-ml"><mag><value>6.5</value></mag><type>ML</type></magnitude>
      <magnitude publicID="smi:sort/m1-mw"><mag><value>5.4</value></mag><type>Mw</type></magnitude>
    </event>
    <event publicID="smi:sort/ev-low-ml-high-mw">
      <preferredOriginID>smi:sort/o2</preferredOriginID>
      <preferredMagnitudeID>smi:sort/m2-ml</preferredMagnitudeID>
      <origin publicID="smi:sort/o2">
        <time><value>2024-05-01T01:00:00Z</value></time>
        <latitude><value>2.0</value></latitude>
        <longitude><value>2.0</value></longitude>
      </origin>
      <magnitude publicID="smi:sort/m2-ml"><mag><value>4.9</value></mag><type>ML</type></magnitude>
      <magnitude publicID="smi:sort/m2-mw"><mag><value>5.9</value></mag><type>Mw</type></magnitude>
    </event>
  </eventParameters>
</q:quakeml>"#;

    let driver = Arc::new(SqlEventDriver::connect("sqlite::memory:").await.unwrap());
    let cfg = FdsnwsConfig::default();
    let records = parse_quakeml_str(xml, &cfg.events).unwrap();
    driver.upsert_events(&records).await.unwrap();
    let driver_dyn: Arc<dyn EventDriver> = driver;
    let state = FdsnwsState::with_event_driver(cfg, Some(driver_dyn)).unwrap();
    let app = build_router(state, ListenerContext::default());

    let desc_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?magnitudetype=Mw&orderby=magnitude&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(desc_resp.status(), StatusCode::OK);
    let desc_txt = read_body_string(desc_resp.into_body()).await;
    let desc_lines: Vec<&str> = desc_txt.lines().collect();
    assert_eq!(desc_lines.len(), 3);
    assert!(desc_lines[1].starts_with("smi:sort/ev-low-ml-high-mw|"));
    assert!(desc_lines[2].starts_with("smi:sort/ev-high-ml-low-mw|"));

    let asc_resp = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/event/1/query?magnitudetype=Mw&orderby=magnitude-asc&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(asc_resp.status(), StatusCode::OK);
    let asc_txt = read_body_string(asc_resp.into_body()).await;
    let asc_lines: Vec<&str> = asc_txt.lines().collect();
    assert_eq!(asc_lines.len(), 3);
    assert!(asc_lines[1].starts_with("smi:sort/ev-high-ml-low-mw|"));
    assert!(asc_lines[2].starts_with("smi:sort/ev-low-ml-high-mw|"));
}

#[cfg(unix)]
#[tokio::test]
async fn quakeml_directory_import_guards_against_symlink_cycles() {
    let dir = TempDir::new().unwrap();
    let root_dir = dir.path().join("qml");
    let sub_dir = root_dir.join("sub");
    fs::create_dir_all(&sub_dir).unwrap();

    let ev_xml = r#"<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2"><eventParameters publicID="smi:a/ep"><event publicID="smi:sym/1"><origin publicID="smi:sym/o1"><time><value>2024-06-01T00:00:00Z</value></time><latitude><value>1.0</value></latitude><longitude><value>2.0</value></longitude></origin></event></eventParameters></q:quakeml>"#;
    fs::write(sub_dir.join("ev.xml"), ev_xml).unwrap();
    std::os::unix::fs::symlink(&root_dir, sub_dir.join("loop")).unwrap();
    std::os::unix::fs::symlink(root_dir.join("missing.xml"), sub_dir.join("broken.xml")).unwrap();

    let driver = SqlEventDriver::connect("sqlite::memory:").await.unwrap();
    let stats = import_quakeml_dir(&driver, &root_dir, &EventsConfig::default(), true)
        .await
        .unwrap();
    assert_eq!(stats.files_scanned, 1);
    assert_eq!(stats.events_upserted, 1);
}
