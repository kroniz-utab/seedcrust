#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::header::{
    AUTHORIZATION, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_TYPE, WWW_AUTHENTICATE,
};
use axum::http::{Method, Request, StatusCode};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use crust_auth::{
    DigestAlgorithm, DigestQop, UserPassEntry, compute_digest_response, format_digest_ha1_entry,
};
use crust_fdsnws::config::{ArchiveConfig, FdsnwsConfig, IndexConfig};
use crust_fdsnws::index::{
    AvailabilityIndexDriver, ResolvedArchiveRoot, SpanQuery, SqlAvailabilityIndexDriver,
    decode_timeindex, lookup_timeindex_offset, reconcile_all_archives, reconcile_archive_root,
    spawn_availability_indexer,
};
use crust_fdsnws::runtime::FdsnwsState;
use crust_fdsnws::server::{ListenerContext, build_router};
use crust_mseed::{Encoding, NsTime, PackOptions, SampleSlice, SourceId, pack_v2, pack_v3};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::watch;
use tower::ServiceExt;

async fn read_body_string(body: Body) -> String {
    let bytes = body.collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[allow(clippy::too_many_arguments)]
fn make_mseed_v2_records(
    net: &str,
    sta: &str,
    loc: &str,
    cha: &str,
    quality: char,
    start_iso: &str,
    sample_rate: f64,
    sample_count: usize,
) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, loc, cha).unwrap();
    let start = NsTime::parse_str(start_iso).unwrap();
    let mut opts = PackOptions::new(sid, start, sample_rate);
    opts.encoding = Encoding::Int32;
    opts.record_len = 512;
    let samples: Vec<i32> = (0..sample_count).map(|i| i as i32).collect();
    let (recs, packed) = pack_v2(&opts, SampleSlice::I32(&samples)).unwrap();
    assert_eq!(packed, sample_count);
    let mut out = Vec::new();
    for mut rec in recs {
        rec[6] = quality as u8;
        out.extend_from_slice(&rec);
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn make_mseed_v3_record(
    net: &str,
    sta: &str,
    loc: &str,
    cha: &str,
    quality: &str,
    start_iso: &str,
    sample_rate: f64,
    sample_count: usize,
) -> Vec<u8> {
    let sid = SourceId::from_nslc(net, sta, loc, cha).unwrap();
    let start = NsTime::parse_str(start_iso).unwrap();
    let mut opts = PackOptions::new(sid, start, sample_rate);
    opts.encoding = Encoding::Int32;
    opts.record_len = 4096;
    opts.extra_json = Some(json!({ "FDSN": { "DataQuality": quality } }));
    let samples: Vec<i32> = (0..sample_count).map(|i| (i * 2) as i32).collect();
    let (recs, packed) = pack_v3(&opts, SampleSlice::I32(&samples)).unwrap();
    assert_eq!(packed, sample_count);
    recs.into_iter().flatten().collect()
}

#[allow(clippy::too_many_arguments)]
fn write_sds_file(
    root: &Path,
    net: &str,
    sta: &str,
    loc: &str,
    cha: &str,
    year: &str,
    jday: &str,
    bytes: &[u8],
) -> std::path::PathBuf {
    let dir = root.join(year).join(net).join(sta).join(format!("{cha}.D"));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{net}.{sta}.{loc}.{cha}.D.{year}.{jday}"));
    fs::write(&path, bytes).unwrap();
    path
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

fn parse_digest_challenge_field<'a>(header: &'a str, key: &str) -> Option<&'a str> {
    let rest = header.strip_prefix("Digest ")?;
    let prefix = format!("{key}=");
    for part in rest.split(',') {
        let trimmed = part.trim();
        if let Some(val) = trimmed.strip_prefix(&prefix) {
            return Some(val.trim_matches('"'));
        }
    }
    None
}

fn build_digest_auth_header(
    www_auth: &str,
    username: &str,
    password: &str,
    method: &str,
    uri: &str,
) -> String {
    let realm = parse_digest_challenge_field(www_auth, "realm").unwrap();
    let nonce = parse_digest_challenge_field(www_auth, "nonce").unwrap();
    let opaque = parse_digest_challenge_field(www_auth, "opaque").unwrap();
    let qop = parse_digest_challenge_field(www_auth, "qop").unwrap_or("auth");
    let alg_str = parse_digest_challenge_field(www_auth, "algorithm").unwrap_or("MD5");
    let alg = DigestAlgorithm::parse_rfc(alg_str).unwrap();
    let ha1 = crust_auth::compute_digest_ha1(alg, username, realm, password);
    let nc = "00000001";
    let cnonce = "0a4f113b";
    let response = compute_digest_response(
        alg,
        &ha1,
        method,
        uri,
        nonce,
        Some(DigestQop { qop, nc, cnonce }),
    );
    format!(
        "Digest username=\"{username}\", realm=\"{realm}\", nonce=\"{nonce}\", uri=\"{uri}\", algorithm={alg_str}, qop={qop}, nc={nc}, cnonce=\"{cnonce}\", opaque=\"{opaque}\", response=\"{response}\""
    )
}

#[tokio::test]
async fn sqlite_wal_incremental_indexing_append_rotate_truncate_delete_and_restart() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("var/data/crust-fdsnws/availability.db");
    let archive_dir = tmp.path().join("archive");
    fs::create_dir_all(&archive_dir).unwrap();

    let index_cfg = IndexConfig {
        database_url: format!("sqlite://{}", db_path.display()),
        subindex_secs: 60,
        sweep_interval_secs: 60,
        watch_enabled: false,
        read_pool_size: 4,
        ..IndexConfig::default()
    };
    let driver_impl = SqlAvailabilityIndexDriver::connect(&index_cfg, None)
        .await
        .unwrap();
    assert_eq!(driver_impl.backend_name(), "sqlite");
    assert_eq!(
        driver_impl.sqlite_journal_mode().await.unwrap().as_deref(),
        Some("wal")
    );
    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(driver_impl);

    let root = ResolvedArchiveRoot {
        root_id: 0,
        name: "default".to_string(),
        layout: "sds".to_string(),
        root_path: archive_dir.clone(),
        template: String::new(),
    };

    // Write initial miniSEED v2 file with 200 samples @ 1 Hz (200s, spanning > subindex_secs=60)
    // so multiple timeindex_blob anchors are produced.
    let part1 = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "LHZ",
        'D',
        "2024-01-01T00:00:00Z",
        1.0,
        200,
    );
    let sds_file = write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "LHZ",
        "2024",
        "001",
        &part1,
    );

    // Write miniSEED v3 file in BUD-like path with FDSN.DataQuality="M" and empty location.
    let v3_bytes = make_mseed_v3_record(
        "GE",
        "BER",
        "",
        "BHZ",
        "M",
        "2024-01-01T01:00:00Z",
        10.0,
        100,
    );
    let bud_file = archive_dir.join("GE/BER/BER.GE..BHZ.2024.001");
    fs::create_dir_all(bud_file.parent().unwrap()).unwrap();
    fs::write(&bud_file, &v3_bytes).unwrap();

    let r1 = reconcile_archive_root(&driver, &root, 60).await.unwrap();
    assert_eq!(r1.files_seen, 2);
    assert_eq!(r1.files_reindexed, 2);
    assert_eq!(r1.files_appended, 0);

    // Verify sparse timeindex_blob entries on the v2 file.
    let sections = driver.query_sections(&SpanQuery::default()).await.unwrap();
    assert_eq!(sections.len(), 2);
    let lhz_sec = sections
        .iter()
        .find(|s| s.section.channel == "LHZ")
        .unwrap();
    let blob = lhz_sec
        .section
        .timeindex_blob
        .as_ref()
        .expect("monotonic timeindex_blob");
    let entries = decode_timeindex(blob);
    assert!(
        entries.len() >= 2,
        "expected multiple sparse timeindex anchors, got {}",
        entries.len()
    );
    let t_start = NsTime::parse_str("2024-01-01T00:00:00Z")
        .unwrap()
        .as_nanos();
    let t_mid = NsTime::parse_str("2024-01-01T00:02:00Z")
        .unwrap()
        .as_nanos();
    assert_eq!(lookup_timeindex_offset(blob, t_start), Some(0));
    assert!(lookup_timeindex_offset(blob, t_mid).unwrap() > 0);

    let bhz_sec = sections
        .iter()
        .find(|s| s.section.channel == "BHZ")
        .unwrap();
    assert_eq!(bhz_sec.section.format_version, 3);
    assert_eq!(bhz_sec.section.quality, "M");
    assert_eq!(bhz_sec.section.location, "");

    // Second scan with no changes -> zero reads, skipped unchanged.
    let r2 = reconcile_archive_root(&driver, &root, 60).await.unwrap();
    assert_eq!(r2.files_seen, 2);
    assert_eq!(r2.files_skipped_unchanged, 2);
    assert_eq!(r2.files_appended, 0);
    assert_eq!(r2.files_reindexed, 0);

    // Append contiguous data (200s -> 320s) on same inode -> append-only fast path.
    let part2_cont = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "LHZ",
        'D',
        "2024-01-01T00:03:20Z",
        1.0,
        120,
    );
    {
        let mut f = OpenOptions::new().append(true).open(&sds_file).unwrap();
        f.write_all(&part2_cont).unwrap();
    }
    let r3 = reconcile_archive_root(&driver, &root, 60).await.unwrap();
    assert_eq!(r3.files_appended, 1);
    assert_eq!(r3.files_skipped_unchanged, 1);
    let spans = driver.query_spans(&SpanQuery::default()).await.unwrap();
    let lhz_spans: Vec<_> = spans.iter().filter(|s| s.channel == "LHZ").collect();
    assert_eq!(lhz_spans.len(), 1);
    assert_eq!(
        lhz_spans[0].end_ns,
        NsTime::parse_str("2024-01-01T00:05:20Z")
            .unwrap()
            .as_nanos()
    );

    // Append gapped data (starting at 00:06:00Z) on same inode -> extends section, adds 2nd span.
    let part3_gap = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "LHZ",
        'D',
        "2024-01-01T00:06:00Z",
        1.0,
        60,
    );
    {
        let mut f = OpenOptions::new().append(true).open(&sds_file).unwrap();
        f.write_all(&part3_gap).unwrap();
    }
    let r4 = reconcile_archive_root(&driver, &root, 60).await.unwrap();
    assert_eq!(r4.files_appended, 1);
    let lhz_spans: Vec<_> = driver
        .query_spans(&SpanQuery::default())
        .await
        .unwrap()
        .into_iter()
        .filter(|s| s.channel == "LHZ")
        .collect();
    assert_eq!(lhz_spans.len(), 2);

    // Restart recovery: drop driver, reconnect new SqlAvailabilityIndexDriver on same SQLite WAL DB.
    drop(driver);
    let reopened: Arc<dyn AvailabilityIndexDriver> = Arc::new(
        SqlAvailabilityIndexDriver::connect(&index_cfg, None)
            .await
            .unwrap(),
    );
    let r5 = reconcile_archive_root(&reopened, &root, 60).await.unwrap();
    assert_eq!(r5.files_skipped_unchanged, 2);

    // Truncate/shrink file -> triggers full reindex instead of append.
    fs::write(&sds_file, &part1).unwrap();
    let r6 = reconcile_archive_root(&reopened, &root, 60).await.unwrap();
    assert_eq!(r6.files_reindexed, 1);
    let lhz_spans: Vec<_> = reopened
        .query_spans(&SpanQuery::default())
        .await
        .unwrap()
        .into_iter()
        .filter(|s| s.channel == "LHZ")
        .collect();
    assert_eq!(lhz_spans.len(), 1);
    assert_eq!(
        lhz_spans[0].end_ns,
        NsTime::parse_str("2024-01-01T00:03:20Z")
            .unwrap()
            .as_nanos()
    );

    // Rotation via atomic rename (new inode at same path, larger size) -> triggers full reindex.
    let rotated_tmp = archive_dir.join(".tmp-rotate");
    let mut rotated_bytes = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "LHZ",
        'R',
        "2024-01-01T02:00:00Z",
        1.0,
        300,
    );
    rotated_bytes.extend_from_slice(&part1); // extra size so size > old_size
    fs::write(&rotated_tmp, &rotated_bytes).unwrap();
    fs::rename(&rotated_tmp, &sds_file).unwrap();
    let r7 = reconcile_archive_root(&reopened, &root, 60).await.unwrap();
    assert_eq!(r7.files_reindexed, 1);
    let lhz_spans: Vec<_> = reopened
        .query_spans(&SpanQuery::default())
        .await
        .unwrap()
        .into_iter()
        .filter(|s| s.channel == "LHZ")
        .collect();
    assert!(lhz_spans.iter().any(|s| s.quality == "R"));

    // Out-of-order timestamps inside one section clear timeindex_blob to None.
    let mut ooo_bytes = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "LHZ",
        'D',
        "2024-01-01T05:00:00Z",
        1.0,
        10,
    );
    ooo_bytes.extend_from_slice(&make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "LHZ",
        'D',
        "2024-01-01T04:00:00Z",
        1.0,
        10,
    ));
    fs::write(&sds_file, &ooo_bytes).unwrap();
    reconcile_archive_root(&reopened, &root, 60).await.unwrap();
    let ooo_secs = reopened
        .query_sections(&SpanQuery::default())
        .await
        .unwrap();
    let ooo_lhz = ooo_secs
        .iter()
        .find(|s| s.section.channel == "LHZ")
        .unwrap();
    assert!(ooo_lhz.section.timeindex_blob.is_none());

    // Delete file from disk -> pruned from archive_files, sections, and spans.
    fs::remove_file(&bud_file).unwrap();
    let r8 = reconcile_archive_root(&reopened, &root, 60).await.unwrap();
    assert_eq!(r8.files_deleted, 1);
    let remaining_files = reopened.list_files_for_root(0).await.unwrap();
    assert_eq!(remaining_files.len(), 1);
    assert!(!remaining_files.iter().any(|f| f.rel_path.contains("BER")));
}

#[tokio::test]
async fn background_indexer_reconciles_non_blockingly_and_reacts_to_changes() {
    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("var/data/archive");
    fs::create_dir_all(&archive_dir).unwrap();

    let cfg = FdsnwsConfig {
        archives: vec![ArchiveConfig {
            name: "default".to_string(),
            layout: "sds".to_string(),
            path: "var/data/archive".to_string(),
            template: String::new(),
        }],
        index: IndexConfig {
            database_url: "sqlite://var/data/crust-fdsnws/availability.db".to_string(),
            subindex_secs: 3600,
            sweep_interval_secs: 1,
            watch_enabled: true,
            watch_debounce_ms: 200,
            watch_flush_max_ms: 1000,
            read_pool_size: 2,
            ..IndexConfig::default()
        },
        ..Default::default()
    };

    let bytes = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        "2024-02-01T00:00:00Z",
        10.0,
        100,
    );
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "032",
        &bytes,
    );

    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
        SqlAvailabilityIndexDriver::connect(&cfg.index, Some(tmp.path()))
            .await
            .unwrap(),
    );
    let state = FdsnwsState::with_availability_index(cfg, Arc::clone(&driver)).unwrap();
    let (_reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let handle = spawn_availability_indexer(
        "crust-fdsnws".to_string(),
        Some(tmp.path().to_path_buf()),
        Arc::clone(&state),
        Arc::clone(&driver),
        reload_rx,
        shutdown_rx,
    );

    // Wait for startup reconciliation to populate the index.
    let mut found = false;
    for _ in 0..40 {
        let spans = driver.query_spans(&SpanQuery::default()).await.unwrap();
        if !spans.is_empty() {
            found = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(found, "background indexer did not index initial file");

    // Add a second channel file and let watcher/sweep pick it up.
    let bytes2 = make_mseed_v2_records(
        "IU",
        "HRV",
        "--",
        "LHZ",
        'D',
        "2024-02-01T00:00:00Z",
        1.0,
        20,
    );
    write_sds_file(&archive_dir, "IU", "HRV", "", "LHZ", "2024", "032", &bytes2);

    let mut found_second = false;
    for _ in 0..80 {
        let spans = driver.query_spans(&SpanQuery::default()).await.unwrap();
        if spans.iter().any(|s| s.station == "HRV") {
            found_second = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(found_second, "background indexer did not detect new file");

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("indexer shutdown timeout")
        .unwrap();
}

#[tokio::test]
async fn jitter_boundary_merge_mergegaps_orderby_limit_and_extent_error() {
    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("archive");
    fs::create_dir_all(&archive_dir).unwrap();

    // Build 100 Hz channel IU.JITT.00.BHZ using miniSEED v3 (nanosecond precision) with exact
    // jitter boundary tests (jitter = 5_000_000 ns = 5 ms):
    // Seg 1: [00:00:00.000, 00:00:01.000) (100 samples @ 100 Hz)
    // Seg 2: [00:00:01.005, 00:00:02.005) (+5ms == jitter -> MERGES with Seg 1!)
    // Seg 3: [00:00:02.010000001, 00:00:03.010000001) (+5ms + 1ns -> SPLITS!)
    let mut jitt_bytes = Vec::new();
    jitt_bytes.extend_from_slice(&make_mseed_v3_record(
        "IU",
        "JITT",
        "00",
        "BHZ",
        "D",
        "2024-03-01T00:00:00.000000Z",
        100.0,
        100,
    ));
    jitt_bytes.extend_from_slice(&make_mseed_v3_record(
        "IU",
        "JITT",
        "00",
        "BHZ",
        "D",
        "2024-03-01T00:00:01.005000Z",
        100.0,
        100,
    ));
    jitt_bytes.extend_from_slice(&make_mseed_v3_record(
        "IU",
        "JITT",
        "00",
        "BHZ",
        "D",
        "2024-03-01T00:00:02.010000001Z",
        100.0,
        100,
    ));
    write_sds_file(
        &archive_dir,
        "IU",
        "JITT",
        "00",
        "BHZ",
        "2024",
        "061",
        &jitt_bytes,
    );

    // Channel IU.OVLP..BHZ with overlapping segments, different quality, and different sample rate:
    // - Q=D, 100 Hz: [00:00:00, 00:00:10) and overlapping [00:00:05, 00:00:15)
    // - Q=M, 100 Hz: [00:00:15, 00:00:25)
    // - Q=D, 1 Hz:   [00:00:25, 00:00:35) and [00:00:35.400, 00:00:45.400) (+400ms <= 500ms jitter @ 1Hz!)
    let mut ovlp_bytes = Vec::new();
    ovlp_bytes.extend_from_slice(&make_mseed_v2_records(
        "IU",
        "OVLP",
        "",
        "BHZ",
        'D',
        "2024-03-01T00:00:00Z",
        100.0,
        1000,
    ));
    ovlp_bytes.extend_from_slice(&make_mseed_v2_records(
        "IU",
        "OVLP",
        "",
        "BHZ",
        'D',
        "2024-03-01T00:00:05Z",
        100.0,
        1000,
    ));
    ovlp_bytes.extend_from_slice(&make_mseed_v2_records(
        "IU",
        "OVLP",
        "",
        "BHZ",
        'M',
        "2024-03-01T00:00:15Z",
        100.0,
        1000,
    ));
    ovlp_bytes.extend_from_slice(&make_mseed_v2_records(
        "IU",
        "OVLP",
        "",
        "BHZ",
        'D',
        "2024-03-01T00:00:25Z",
        1.0,
        10,
    ));
    ovlp_bytes.extend_from_slice(&make_mseed_v2_records(
        "IU",
        "OVLP",
        "",
        "BHZ",
        'D',
        "2024-03-01T00:00:35.400Z",
        1.0,
        10,
    ));
    write_sds_file(
        &archive_dir,
        "IU",
        "OVLP",
        "",
        "BHZ",
        "2024",
        "061",
        &ovlp_bytes,
    );

    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
        SqlAvailabilityIndexDriver::connect_in_memory()
            .await
            .unwrap(),
    );
    let roots = vec![ResolvedArchiveRoot {
        root_id: 0,
        name: "default".to_string(),
        layout: "sds".to_string(),
        root_path: archive_dir,
        template: String::new(),
    }];
    reconcile_all_archives(&driver, &roots, 3600).await.unwrap();

    let jwt_secret = "jitt-jwt-secret-key-0123456789abcdef";
    let mut cfg = FdsnwsConfig::default();
    cfg.auth.jwt_hs256_secret = jwt_secret.to_string();
    let state = FdsnwsState::with_availability_index(cfg, driver).unwrap();
    let app = build_router(state, ListenerContext::default());
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let jwt = sign_hs256_jwt(jwt_secret, "tester@example.org", &["*.*"], now_secs + 600);

    // 1. Exact jitter check on IU.JITT -> 2 spans (Seg1+Seg2 merged, Seg3 split by 1ns)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/query?net=IU&sta=JITT&format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let doc: Value = serde_json::from_str(&read_body_string(resp.into_body()).await).unwrap();
    assert_eq!(doc["version"], json!(1.0));
    let spans = doc["datasources"][0]["timespans"].as_array().unwrap();
    assert_eq!(spans.len(), 2);
    assert_eq!(spans[0][0], "2024-03-01T00:00:00.000000Z");
    assert_eq!(spans[0][1], "2024-03-01T00:00:02.005000Z");
    assert_eq!(spans[1][0], "2024-03-01T00:00:02.010000Z");

    // 2. mergegaps=0.01 bridges that 5ms+1ns gap -> 1 span!
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/query?net=IU&sta=JITT&mergegaps=0.01&format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let doc: Value = serde_json::from_str(&read_body_string(resp.into_body()).await).unwrap();
    assert_eq!(
        doc["datasources"][0]["timespans"].as_array().unwrap().len(),
        1
    );

    // 3. Query window truncation vs /extent untruncated bounds.
    let q_trunc = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/query?net=IU&sta=JITT&starttime=2024-03-01T00:00:00.500Z&endtime=2024-03-01T00:00:01.500Z&format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let q_doc: Value = serde_json::from_str(&read_body_string(q_trunc.into_body()).await).unwrap();
    let q_spans = q_doc["datasources"][0]["timespans"].as_array().unwrap();
    assert_eq!(q_spans.len(), 1);
    assert_eq!(q_spans[0][0], "2024-03-01T00:00:00.500000Z");
    assert_eq!(q_spans[0][1], "2024-03-01T00:00:01.500000Z");

    let ext_full = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/extent?net=IU&sta=JITT&starttime=2024-03-01T00:00:00.500Z&endtime=2024-03-01T00:00:01.500Z&format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let ext_doc: Value =
        serde_json::from_str(&read_body_string(ext_full.into_body()).await).unwrap();
    let ext_ds = &ext_doc["datasources"][0];
    assert_eq!(ext_ds["earliest"], "2024-03-01T00:00:00.000000Z");
    assert_eq!(ext_ds["latest"], "2024-03-01T00:00:03.010000Z");
    assert_eq!(ext_ds["timespanCount"], 2);
    assert_eq!(ext_ds["restriction"], "OPEN");

    // 4. merge=overlap,quality,samplerate on IU.OVLP merges ALL 5 segments (including trailing 1Hz 400ms jitter!).
    let merged_all = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/query?net=IU&sta=OVLP&merge=overlap,quality,samplerate&show=latestupdate&format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let m_doc: Value =
        serde_json::from_str(&read_body_string(merged_all.into_body()).await).unwrap();
    let m_ds = &m_doc["datasources"][0];
    assert!(m_ds.get("quality").is_none());
    assert!(m_ds.get("samplerate").is_none());
    assert!(m_ds.get("updated").is_some());
    assert_eq!(m_ds["timespans"].as_array().unwrap().len(), 1);
    assert_eq!(m_ds["timespans"][0][0], "2024-03-01T00:00:00.000000Z");
    assert_eq!(m_ds["timespans"][0][1], "2024-03-01T00:00:45.400000Z");

    // 5. merge=overlap on /extent and /extentauth (GET + POST) MUST return 400 Bad Request 5-section error.
    for (method, uri, body) in [
        (
            Method::GET,
            "/fdsnws/availability/1/extent?merge=overlap",
            Body::empty(),
        ),
        (
            Method::GET,
            "/fdsnws/availability/1/extentauth?merge=quality,overlap",
            Body::empty(),
        ),
        (
            Method::GET,
            "/fdsnws/ext/availability/1/extent?merge=overlap",
            Body::empty(),
        ),
        (
            Method::POST,
            "/fdsnws/availability/1/extent",
            Body::from("merge=overlap\nIU * * * 2024-03-01T00:00:00Z 2024-03-01T01:00:00Z\n"),
        ),
    ] {
        let mut builder = Request::builder().method(method).uri(uri);
        if uri.contains("extentauth") {
            builder = builder.header(AUTHORIZATION, format!("Bearer {jwt}"));
        }
        let err_resp = app
            .clone()
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap();
        assert_eq!(
            err_resp.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for {uri}"
        );
        let err_body = read_body_string(err_resp.into_body()).await;
        assert!(err_body.starts_with("Error 400: Bad Request\n\n"));
        assert!(err_body.contains("Service version:\n1.0.0\n"));
    }

    // 6. All orderby modes and limit on /extent
    for orderby in [
        "nslc_time_quality_samplerate",
        "timespancount",
        "timespancount_desc",
        "latestupdate",
        "latestupdate_desc",
    ] {
        let ord_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/fdsnws/availability/1/extent?merge=quality,samplerate&orderby={orderby}&format=json"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ord_resp.status(), StatusCode::OK, "orderby={orderby}");
        let ord_doc: Value =
            serde_json::from_str(&read_body_string(ord_resp.into_body()).await).unwrap();
        let arr = ord_doc["datasources"].as_array().unwrap();
        assert_eq!(arr.len(), 2);
        if orderby == "timespancount" {
            assert!(
                arr[0]["timespanCount"].as_u64().unwrap()
                    <= arr[1]["timespanCount"].as_u64().unwrap()
            );
        } else if orderby == "timespancount_desc" {
            assert!(
                arr[0]["timespanCount"].as_u64().unwrap()
                    >= arr[1]["timespanCount"].as_u64().unwrap()
            );
        }
    }

    let lim_resp = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/extent?merge=quality,samplerate&limit=1&format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let lim_doc: Value =
        serde_json::from_str(&read_body_string(lim_resp.into_body()).await).unwrap();
    assert_eq!(lim_doc["datasources"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn all_four_formats_post_ext_alias_and_clean_nodata_headers() {
    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("archive");
    fs::create_dir_all(&archive_dir).unwrap();

    // Empty location code + sub-1Hz sample rate (0.5 Hz) + normal 20 Hz channel.
    write_sds_file(
        &archive_dir,
        "GE",
        "BER",
        "",
        "VHZ",
        "2024",
        "001",
        &make_mseed_v2_records("GE", "BER", "", "VHZ", 'D', "2024-01-01T00:00:00Z", 0.5, 10),
    );
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "001",
        &make_mseed_v2_records(
            "IU",
            "ANMO",
            "00",
            "BHZ",
            'M',
            "2024-01-01T00:00:00Z",
            20.0,
            200,
        ),
    );

    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
        SqlAvailabilityIndexDriver::connect_in_memory()
            .await
            .unwrap(),
    );
    let roots = vec![ResolvedArchiveRoot {
        root_id: 0,
        name: "default".to_string(),
        layout: "sds".to_string(),
        root_path: archive_dir,
        template: String::new(),
    }];
    reconcile_all_archives(&driver, &roots, 3600).await.unwrap();

    let state = FdsnwsState::with_availability_index(FdsnwsConfig::default(), driver).unwrap();
    let app = build_router(Arc::clone(&state), ListenerContext::default());

    // 1. format=text (query + show=latestupdate)
    let text_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/query?net=GE&show=latestupdate&format=text")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(text_resp.status(), StatusCode::OK);
    assert!(
        text_resp
            .headers()
            .get(CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/plain")
    );
    assert!(
        text_resp
            .headers()
            .get(CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("fdsnws-availability_")
    );
    let text_body = read_body_string(text_resp.into_body()).await;
    assert!(text_body.starts_with("#Network Station Location Channel "));
    assert!(text_body.contains("Updated"));
    assert!(text_body.contains("GE       BER     --       VHZ"));
    assert!(text_body.contains("0.5"));

    // 2. format=geocsv (GeoCSV 2.0, clean pipes, empty location stays "")
    let csv_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/ext/availability/1/extent?net=GE&format=geocsv")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(csv_resp.status(), StatusCode::OK);
    assert!(
        csv_resp
            .headers()
            .get(CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/csv")
    );
    let csv_body = read_body_string(csv_resp.into_body()).await;
    assert!(csv_body.starts_with("#dataset: GeoCSV 2.0\n#delimiter: |\n"));
    assert!(
        !csv_body.lines().skip(2).any(|line| line.contains(" |")),
        "GeoCSV must not contain SeisComP space-before-pipe bug"
    );
    assert!(
        csv_body
            .contains("GE|BER||VHZ|D|0.5|2024-01-01T00:00:00.000000Z|2024-01-01T00:00:20.000000Z|")
    );
    assert!(csv_body.contains("|1|OPEN\n"));

    // 3. format=request via POST with both 5-token (no END) and 6-token (with END) lines!
    let post_body = "\
# batch request
format=request
GE BER -- VHZ 2024-01-01T00:00:00Z
IU ANMO 00 BHZ 2024-01-01T00:00:02Z 2024-01-01T00:00:08Z
";
    let post_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/ext/availability/1/query")
                .body(Body::from(post_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_resp.status(), StatusCode::OK);
    let req_body = read_body_string(post_resp.into_body()).await;
    let lines: Vec<&str> = req_body.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(!lines[0].starts_with('#'));
    assert_eq!(
        lines[0],
        "GE BER -- VHZ 2024-01-01T00:00:00.000000Z 2024-01-01T00:00:20.000000Z"
    );
    assert_eq!(
        lines[1],
        "IU ANMO 00 BHZ 2024-01-01T00:00:02.000000Z 2024-01-01T00:00:08.000000Z"
    );

    // 4. nodata=204 has ZERO Content-Type, ZERO Content-Disposition, ZERO Content-Encoding, empty body.
    let nodata_204 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/query?net=NOPE&format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(nodata_204.status(), StatusCode::NO_CONTENT);
    assert!(nodata_204.headers().get(CONTENT_TYPE).is_none());
    assert!(nodata_204.headers().get(CONTENT_DISPOSITION).is_none());
    assert!(nodata_204.headers().get(CONTENT_ENCODING).is_none());
    assert!(read_body_string(nodata_204.into_body()).await.is_empty());

    // 5. nodata=404 returns 404 FDSN 5-section error.
    let nodata_404 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/extent?net=NOPE&nodata=404")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(nodata_404.status(), StatusCode::NOT_FOUND);
    assert!(
        read_body_string(nodata_404.into_body())
            .await
            .starts_with("Error 404: Not Found\n\n")
    );

    // 6. Disabling ext_availability_alias returns 404 on /fdsnws/ext/availability/1/* while keeping /fdsnws/availability/1/*.
    let mut no_ext_cfg = FdsnwsConfig::default();
    no_ext_cfg.services.ext_availability_alias = false;
    state.update_config(no_ext_cfg).unwrap();

    let ext_disabled = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/ext/availability/1/query?net=IU")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ext_disabled.status(), StatusCode::NOT_FOUND);

    let canonical_ok = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/query?net=IU")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(canonical_ok.status(), StatusCode::OK);
}

#[tokio::test]
async fn includerestricted_auth_and_scope_filter_intersection() {
    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("archive");
    fs::create_dir_all(&archive_dir).unwrap();

    // Open station IU.ANMO + Restricted stations XX.PRIV1 and XX.PRIV2.
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "001",
        &make_mseed_v2_records(
            "IU",
            "ANMO",
            "00",
            "BHZ",
            'D',
            "2024-01-01T00:00:00Z",
            10.0,
            50,
        ),
    );
    write_sds_file(
        &archive_dir,
        "XX",
        "PRIV1",
        "00",
        "BHZ",
        "2024",
        "001",
        &make_mseed_v2_records(
            "XX",
            "PRIV1",
            "00",
            "BHZ",
            'D',
            "2024-01-01T00:00:00Z",
            10.0,
            50,
        ),
    );
    write_sds_file(
        &archive_dir,
        "XX",
        "PRIV2",
        "00",
        "BHZ",
        "2024",
        "001",
        &make_mseed_v2_records(
            "XX",
            "PRIV2",
            "00",
            "BHZ",
            'D',
            "2024-01-01T00:00:00Z",
            10.0,
            50,
        ),
    );

    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
        SqlAvailabilityIndexDriver::connect_in_memory()
            .await
            .unwrap(),
    );
    let roots = vec![ResolvedArchiveRoot {
        root_id: 0,
        name: "default".to_string(),
        layout: "sds".to_string(),
        root_path: archive_dir,
        template: String::new(),
    }];
    reconcile_all_archives(&driver, &roots, 3600).await.unwrap();

    let jwt_secret = "avail-jwt-secret-key-0123456789abcd";
    let mut cfg = FdsnwsConfig::default();
    cfg.auth.restricted_stations = vec!["XX.*".to_string()];
    cfg.auth.digest_realm = "fdsnws".to_string();
    cfg.auth.digest_nonce_secret = "avail-nonce-secret-key-0123456789abcd".to_string();
    cfg.auth.digest_algorithm = DigestAlgorithm::Sha256;
    cfg.auth.jwt_hs256_secret = jwt_secret.to_string();
    cfg.auth.users = vec![
        UserPassEntry {
            username: "alice".to_string(),
            password_hash: format_digest_ha1_entry(
                DigestAlgorithm::Sha256,
                "alice",
                "fdsnws",
                "alice-secret",
            ),
            allow_stations: vec!["IU.*".to_string(), "XX.PRIV1".to_string()],
        },
        UserPassEntry {
            username: "priv1_only".to_string(),
            password_hash: format_digest_ha1_entry(
                DigestAlgorithm::Sha256,
                "priv1_only",
                "fdsnws",
                "priv1-secret",
            ),
            allow_stations: vec!["XX.PRIV1".to_string()],
        },
    ];

    let state = FdsnwsState::with_availability_index(cfg, driver).unwrap();
    let app = build_router(Arc::clone(&state), ListenerContext::default());

    // 1. Anonymous /query and /extent omit restricted stations even if includerestricted=true.
    for uri in [
        "/fdsnws/availability/1/query?format=json",
        "/fdsnws/availability/1/query?includerestricted=true&format=json",
        "/fdsnws/availability/1/extent?includerestricted=true&format=json",
    ] {
        let resp = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{uri}");
        let doc: Value = serde_json::from_str(&read_body_string(resp.into_body()).await).unwrap();
        let stations: Vec<&str> = doc["datasources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["station"].as_str().unwrap())
            .collect();
        assert_eq!(stations, vec!["ANMO"], "anonymous {uri}");
    }

    // 1b. Authenticated callers WITHOUT includerestricted=true do NOT receive restricted channels
    // when availability_includerestricted_default=false.
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let jwt = sign_hs256_jwt(jwt_secret, "alice@example.org", &["*.*"], now_secs + 600);
    for uri in [
        "/fdsnws/availability/1/query?format=json",
        "/fdsnws/availability/1/queryauth?format=json",
        "/fdsnws/availability/1/extentauth?format=json",
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header(AUTHORIZATION, format!("Bearer {jwt}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "default restricted {uri}");
        let doc: Value = serde_json::from_str(&read_body_string(resp.into_body()).await).unwrap();
        let stations: Vec<&str> = doc["datasources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["station"].as_str().unwrap())
            .collect();
        assert_eq!(
            stations,
            vec!["ANMO"],
            "authenticated without includerestricted=true must omit restricted on {uri}"
        );
    }

    // 2. Digest auth on /extentauth with includerestricted=true includes authorized XX.PRIV1 (RESTRICTED) and IU.ANMO (OPEN), excludes unauthorized XX.PRIV2.
    let ext_uri = "/fdsnws/availability/1/extentauth?includerestricted=true&format=json";
    let challenge = app
        .clone()
        .oneshot(Request::builder().uri(ext_uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(challenge.status(), StatusCode::UNAUTHORIZED);
    let www = challenge
        .headers()
        .get(WWW_AUTHENTICATE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let digest_hdr = build_digest_auth_header(&www, "alice", "alice-secret", "GET", ext_uri);

    let ext_authed = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(ext_uri)
                .header(AUTHORIZATION, digest_hdr)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ext_authed.status(), StatusCode::OK);
    let ext_doc: Value =
        serde_json::from_str(&read_body_string(ext_authed.into_body()).await).unwrap();
    let ds = ext_doc["datasources"].as_array().unwrap();
    assert_eq!(ds.len(), 2);
    assert_eq!(ds[0]["station"], "ANMO");
    assert_eq!(ds[0]["restriction"], "OPEN");
    assert_eq!(ds[1]["station"], "PRIV1");
    assert_eq!(ds[1]["restriction"], "RESTRICTED");

    // 2b. Authenticated caller whose allow_stations lists ONLY a restricted station (XX.PRIV1)
    // retains access to public OPEN stations (IU.ANMO).
    let priv1_jwt = sign_hs256_jwt(
        jwt_secret,
        "priv1@example.org",
        &["XX.PRIV1"],
        now_secs + 600,
    );
    let priv1_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/extentauth?includerestricted=true&format=json")
                .header(AUTHORIZATION, format!("Bearer {priv1_jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(priv1_resp.status(), StatusCode::OK);
    let priv1_doc: Value =
        serde_json::from_str(&read_body_string(priv1_resp.into_body()).await).unwrap();
    let priv1_stas: Vec<&str> = priv1_doc["datasources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["station"].as_str().unwrap())
        .collect();
    assert_eq!(priv1_stas, vec!["ANMO", "PRIV1"]);

    // 3. Explicit includerestricted=false on /queryauth excludes XX.PRIV1 even for authorized caller.
    let excl_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/queryauth?includerestricted=false&format=json")
                .header(AUTHORIZATION, format!("Bearer {jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(excl_resp.status(), StatusCode::OK);
    let excl_doc: Value =
        serde_json::from_str(&read_body_string(excl_resp.into_body()).await).unwrap();
    let excl_stas: Vec<&str> = excl_doc["datasources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["station"].as_str().unwrap())
        .collect();
    assert_eq!(excl_stas, vec!["ANMO"]);

    // 4. ScopeFilter + AssignStations intersection: restrict visibility to XX.PRIV1 only -> hides IU.ANMO and XX.PRIV2 even for *.* JWT!
    state.update_visibility(|vis| {
        vis.set_assigned(1, &["XX.PRIV1".to_string(), "IU.ANMO".to_string()]);
        vis.set_scope(&["net:XX".to_string()]).unwrap();
    });

    let scoped_resp = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/queryauth?includerestricted=true&format=json")
                .header(AUTHORIZATION, format!("Bearer {jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(scoped_resp.status(), StatusCode::OK);
    let scoped_doc: Value =
        serde_json::from_str(&read_body_string(scoped_resp.into_body()).await).unwrap();
    let scoped_stas: BTreeSet<&str> = scoped_doc["datasources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["station"].as_str().unwrap())
        .collect();
    assert_eq!(scoped_stas, BTreeSet::from(["PRIV1"]));
}

#[tokio::test]
async fn point_in_time_query_extent_request_truncation_and_validation_without_index() {
    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("archive");
    fs::create_dir_all(&archive_dir).unwrap();

    // Span [2024-04-01T00:00:00Z, 2024-04-01T00:00:10Z)
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "092",
        &make_mseed_v2_records(
            "IU",
            "ANMO",
            "00",
            "BHZ",
            'D',
            "2024-04-01T00:00:00Z",
            10.0,
            100,
        ),
    );

    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
        SqlAvailabilityIndexDriver::connect_in_memory()
            .await
            .unwrap(),
    );
    let roots = vec![ResolvedArchiveRoot {
        root_id: 0,
        name: "default".to_string(),
        layout: "sds".to_string(),
        root_path: archive_dir,
        template: String::new(),
    }];
    reconcile_all_archives(&driver, &roots, 3600).await.unwrap();

    let state = FdsnwsState::with_availability_index(FdsnwsConfig::default(), driver).unwrap();
    let app = build_router(state, ListenerContext::default());

    // 1. Interior point-in-time query (starttime == endtime) returns matching point span instead of 204.
    let pt_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/query?net=IU&starttime=2024-04-01T00:00:05Z&endtime=2024-04-01T00:00:05Z&format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pt_resp.status(), StatusCode::OK);
    let pt_doc: Value = serde_json::from_str(&read_body_string(pt_resp.into_body()).await).unwrap();
    let pt_spans = pt_doc["datasources"][0]["timespans"].as_array().unwrap();
    assert_eq!(pt_spans.len(), 1);
    assert_eq!(pt_spans[0][0], "2024-04-01T00:00:05.000000Z");
    assert_eq!(pt_spans[0][1], "2024-04-01T00:00:05.000000Z");

    // 2. Non-zero window touching only exclusive endpoint returns 204.
    let edge_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/query?net=IU&starttime=2024-04-01T00:00:10Z&endtime=2024-04-01T00:00:20Z&format=json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(edge_resp.status(), StatusCode::NO_CONTENT);

    // 3. /extent with format=request truncates output to requested [starttime, endtime].
    let ext_req = app
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/extent?net=IU&starttime=2024-04-01T00:00:02Z&endtime=2024-04-01T00:00:07Z&format=request")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ext_req.status(), StatusCode::OK);
    let ext_req_body = read_body_string(ext_req.into_body()).await;
    assert_eq!(
        ext_req_body.trim(),
        "IU ANMO 00 BHZ 2024-04-01T00:00:02.000000Z 2024-04-01T00:00:07.000000Z"
    );

    // 4. starttime > endtime returns 400 Bad Request even when availability_index is None (GET & POST).
    let no_idx_state = FdsnwsState::new(FdsnwsConfig::default()).unwrap();
    let no_idx_app = build_router(no_idx_state, ListenerContext::default());
    let bad_get = no_idx_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/fdsnws/availability/1/query?starttime=2024-04-01T00:00:10Z&endtime=2024-04-01T00:00:00Z")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_get.status(), StatusCode::BAD_REQUEST);

    let bad_post = no_idx_app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fdsnws/availability/1/extent")
                .body(Body::from(
                    "IU ANMO 00 BHZ 2024-04-01T00:00:10Z 2024-04-01T00:00:00Z\n",
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_post.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn scanner_timeindex_overlap_sample_rate_split_and_partial_flush() {
    use crust_fdsnws::index::{SingleFileOutcome, index_single_file};

    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("archive");
    fs::create_dir_all(&archive_dir).unwrap();

    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
        SqlAvailabilityIndexDriver::connect_in_memory()
            .await
            .unwrap(),
    );
    let root = ResolvedArchiveRoot {
        root_id: 0,
        name: "default".to_string(),
        layout: "sds".to_string(),
        root_path: archive_dir.clone(),
        template: String::new(),
    };

    // 1. Overlapping records in full scan where rec2.start_ns >= rec1.start_ns but rec2.start_ns < rec1.end_ns
    // must invalidate timeindex_blob to None.
    let mut ovlp_full = make_mseed_v2_records(
        "IU",
        "OVL1",
        "00",
        "LHZ",
        'D',
        "2024-05-01T00:00:00Z",
        1.0,
        120,
    );
    ovlp_full.extend_from_slice(&make_mseed_v2_records(
        "IU",
        "OVL1",
        "00",
        "LHZ",
        'D',
        "2024-05-01T00:01:00Z",
        1.0,
        120,
    ));
    let f_ovlp = write_sds_file(
        &archive_dir,
        "IU",
        "OVL1",
        "00",
        "LHZ",
        "2024",
        "122",
        &ovlp_full,
    );
    reconcile_archive_root(&driver, &root, 60).await.unwrap();
    let secs = driver.query_sections(&SpanQuery::default()).await.unwrap();
    let ovl1_sec = secs.iter().find(|s| s.section.station == "OVL1").unwrap();
    assert!(
        ovl1_sec.section.timeindex_blob.is_none(),
        "overlapping records in full scan must invalidate timeindex_blob"
    );

    // 2. Append with overlapping record on same inode also clears timeindex_blob to None.
    let part_initial = make_mseed_v2_records(
        "IU",
        "OVL2",
        "00",
        "LHZ",
        'D',
        "2024-05-01T00:00:00Z",
        1.0,
        120,
    );
    let f_ovl2 = write_sds_file(
        &archive_dir,
        "IU",
        "OVL2",
        "00",
        "LHZ",
        "2024",
        "122",
        &part_initial,
    );
    reconcile_archive_root(&driver, &root, 60).await.unwrap();
    let secs_before = driver.query_sections(&SpanQuery::default()).await.unwrap();
    let ovl2_before = secs_before
        .iter()
        .find(|s| s.section.station == "OVL2")
        .unwrap();
    assert!(ovl2_before.section.timeindex_blob.is_some());

    let part_overlap_append = make_mseed_v2_records(
        "IU",
        "OVL2",
        "00",
        "LHZ",
        'D',
        "2024-05-01T00:01:00Z",
        1.0,
        120,
    );
    {
        let mut f = OpenOptions::new().append(true).open(&f_ovl2).unwrap();
        f.write_all(&part_overlap_append).unwrap();
    }
    let rep_ovl2 = reconcile_archive_root(&driver, &root, 60).await.unwrap();
    assert_eq!(rep_ovl2.files_appended, 1);
    let secs_after = driver.query_sections(&SpanQuery::default()).await.unwrap();
    let ovl2_after = secs_after
        .iter()
        .find(|s| s.section.station == "OVL2")
        .unwrap();
    assert!(
        ovl2_after.section.timeindex_blob.is_none(),
        "overlapping append must clear timeindex_blob"
    );
    fs::remove_file(&f_ovlp).unwrap();
    fs::remove_file(&f_ovl2).unwrap();

    // 3. Sample-rate change splits sections (both in full scan and on append).
    let sr_1hz = make_mseed_v2_records(
        "IU",
        "RATE",
        "00",
        "BHZ",
        'D',
        "2024-05-01T00:00:00Z",
        1.0,
        10,
    );
    let f_rate = write_sds_file(
        &archive_dir,
        "IU",
        "RATE",
        "00",
        "BHZ",
        "2024",
        "122",
        &sr_1hz,
    );
    reconcile_archive_root(&driver, &root, 60).await.unwrap();
    let sr_10hz = make_mseed_v2_records(
        "IU",
        "RATE",
        "00",
        "BHZ",
        'D',
        "2024-05-01T00:00:10Z",
        10.0,
        100,
    );
    {
        let mut f = OpenOptions::new().append(true).open(&f_rate).unwrap();
        f.write_all(&sr_10hz).unwrap();
    }
    let rep_rate = reconcile_archive_root(&driver, &root, 60).await.unwrap();
    assert_eq!(rep_rate.files_appended, 1);
    let rate_secs: Vec<_> = driver
        .query_sections(&SpanQuery::default())
        .await
        .unwrap()
        .into_iter()
        .filter(|s| s.section.station == "RATE")
        .collect();
    assert_eq!(rate_secs.len(), 2);
    assert!((rate_secs[0].section.sample_rate - 1.0).abs() < 1e-6);
    assert!((rate_secs[1].section.sample_rate - 10.0).abs() < 1e-6);
    fs::remove_file(&f_rate).unwrap();

    // 4. Incomplete trailing record mid-flush on same-inode append returns Unchanged without full reindex,
    // and completing the record flush takes the Appended fast path.
    let rec1 = make_mseed_v2_records(
        "IU",
        "PART",
        "00",
        "LHZ",
        'D',
        "2024-05-01T00:00:00Z",
        1.0,
        10,
    );
    let f_part = write_sds_file(
        &archive_dir,
        "IU",
        "PART",
        "00",
        "LHZ",
        "2024",
        "122",
        &rec1,
    );
    assert_eq!(
        index_single_file(&driver, &root, &f_part, 60)
            .await
            .unwrap(),
        SingleFileOutcome::IndexedFull
    );
    let rec2 = make_mseed_v2_records(
        "IU",
        "PART",
        "00",
        "LHZ",
        'D',
        "2024-05-01T00:00:10Z",
        1.0,
        10,
    );
    let split = rec2.len() / 2;
    {
        let mut f = OpenOptions::new().append(true).open(&f_part).unwrap();
        f.write_all(&rec2[..split]).unwrap();
    }
    assert_eq!(
        index_single_file(&driver, &root, &f_part, 60)
            .await
            .unwrap(),
        SingleFileOutcome::Unchanged
    );
    {
        let mut f = OpenOptions::new().append(true).open(&f_part).unwrap();
        f.write_all(&rec2[split..]).unwrap();
    }
    assert_eq!(
        index_single_file(&driver, &root, &f_part, 60)
            .await
            .unwrap(),
        SingleFileOutcome::Appended
    );
}

#[tokio::test]
async fn stable_root_ids_orphan_pruning_deleted_dir_and_late_root_watch_upgrade() {
    let tmp = TempDir::new().unwrap();
    let root_a = tmp.path().join("arch_a");
    let root_b = tmp.path().join("arch_b");
    fs::create_dir_all(&root_a).unwrap();
    fs::create_dir_all(&root_b).unwrap();

    write_sds_file(
        &root_a,
        "IU",
        "AAAA",
        "00",
        "LHZ",
        "2024",
        "001",
        &make_mseed_v2_records(
            "IU",
            "AAAA",
            "00",
            "LHZ",
            'D',
            "2024-01-01T00:00:00Z",
            1.0,
            10,
        ),
    );
    write_sds_file(
        &root_b,
        "IU",
        "BBBB",
        "00",
        "LHZ",
        "2024",
        "001",
        &make_mseed_v2_records(
            "IU",
            "BBBB",
            "00",
            "LHZ",
            'D',
            "2024-01-01T00:00:00Z",
            1.0,
            10,
        ),
    );

    let cfg_a = ArchiveConfig {
        name: "a".to_string(),
        layout: "sds".to_string(),
        path: root_a.to_string_lossy().into_owned(),
        template: String::new(),
    };
    let cfg_b = ArchiveConfig {
        name: "b".to_string(),
        layout: "sds".to_string(),
        path: root_b.to_string_lossy().into_owned(),
        template: String::new(),
    };

    let roots_ab = ResolvedArchiveRoot::from_configs(&[cfg_a, cfg_b.clone()], None);
    let roots_b_only = ResolvedArchiveRoot::from_configs(&[cfg_b], None);
    assert_eq!(
        roots_ab[1].root_id, roots_b_only[0].root_id,
        "root_id must remain stable when earlier archive entries are removed"
    );

    let driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
        SqlAvailabilityIndexDriver::connect_in_memory()
            .await
            .unwrap(),
    );
    reconcile_all_archives(&driver, &roots_ab, 3600)
        .await
        .unwrap();
    assert_eq!(
        driver
            .query_spans(&SpanQuery::default())
            .await
            .unwrap()
            .len(),
        2
    );

    // Reconciling with only root_b prunes orphaned root_a rows automatically.
    reconcile_all_archives(&driver, &roots_b_only, 3600)
        .await
        .unwrap();
    let spans_after = driver.query_spans(&SpanQuery::default()).await.unwrap();
    assert_eq!(spans_after.len(), 1);
    assert_eq!(spans_after[0].station, "BBBB");

    // Background watcher: start with non-existent root_c, create root_c later, write file, then delete subdir.
    let root_c = tmp.path().join("arch_c");
    let cfg = FdsnwsConfig {
        archives: vec![ArchiveConfig {
            name: "c".to_string(),
            layout: "sds".to_string(),
            path: root_c.to_string_lossy().into_owned(),
            template: String::new(),
        }],
        index: IndexConfig {
            database_url: "sqlite::memory:".to_string(),
            subindex_secs: 3600,
            sweep_interval_secs: 3600, // rely on notify watcher, not periodic sweep
            watch_enabled: true,
            watch_debounce_ms: 200,
            watch_flush_max_ms: 1000,
            read_pool_size: 1,
            ..IndexConfig::default()
        },
        ..Default::default()
    };
    let w_driver: Arc<dyn AvailabilityIndexDriver> = Arc::new(
        SqlAvailabilityIndexDriver::connect_in_memory()
            .await
            .unwrap(),
    );
    let state = FdsnwsState::with_availability_index(cfg, Arc::clone(&w_driver)).unwrap();
    let (_reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = spawn_availability_indexer(
        "crust-fdsnws".to_string(),
        None,
        state,
        Arc::clone(&w_driver),
        reload_rx,
        shutdown_rx,
    );

    tokio::time::sleep(Duration::from_millis(150)).await;
    fs::create_dir_all(&root_c).unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;

    write_sds_file(
        &root_c,
        "IU",
        "LATE",
        "00",
        "LHZ",
        "2024",
        "001",
        &make_mseed_v2_records(
            "IU",
            "LATE",
            "00",
            "LHZ",
            'D',
            "2024-01-01T00:00:00Z",
            1.0,
            10,
        ),
    );
    let mut seen_late = false;
    for _ in 0..40 {
        if w_driver
            .query_spans(&SpanQuery::default())
            .await
            .unwrap()
            .iter()
            .any(|s| s.station == "LATE")
        {
            seen_late = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(seen_late, "watcher did not upgrade non-existent root watch");

    // Delete entire station directory -> watcher reconciles and prunes indexed files.
    fs::remove_dir_all(root_c.join("2024/IU/LATE")).unwrap();
    let mut pruned = false;
    for _ in 0..40 {
        if w_driver
            .query_spans(&SpanQuery::default())
            .await
            .unwrap()
            .is_empty()
        {
            pruned = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(pruned, "watcher did not prune deleted directory");

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .unwrap()
        .unwrap();
}

#[derive(Debug)]
struct CountingSqliteDriver {
    inner: SqlAvailabilityIndexDriver,
    query_spans_calls: std::sync::atomic::AtomicUsize,
}

impl AvailabilityIndexDriver for CountingSqliteDriver {
    fn backend_name(&self) -> &'static str {
        self.inner.backend_name()
    }

    fn ensure_schema(
        &self,
    ) -> crust_fdsnws::index::BoxFuture<'_, Result<(), crust_fdsnws::index::IndexError>> {
        self.inner.ensure_schema()
    }

    fn list_files_for_root(
        &self,
        root_id: i64,
    ) -> crust_fdsnws::index::BoxFuture<
        '_,
        Result<Vec<crust_fdsnws::index::ArchiveFileRecord>, crust_fdsnws::index::IndexError>,
    > {
        self.inner.list_files_for_root(root_id)
    }

    fn get_file_state(
        &self,
        root_id: i64,
        rel_path: &str,
    ) -> crust_fdsnws::index::BoxFuture<
        '_,
        Result<Option<crust_fdsnws::index::FileIndexState>, crust_fdsnws::index::IndexError>,
    > {
        self.inner.get_file_state(root_id, rel_path)
    }

    fn replace_file_index(
        &self,
        file: crust_fdsnws::index::NewArchiveFile,
        sections: Vec<crust_fdsnws::index::NewSection>,
    ) -> crust_fdsnws::index::BoxFuture<'_, Result<i64, crust_fdsnws::index::IndexError>> {
        self.inner.replace_file_index(file, sections)
    }

    fn append_file_index(
        &self,
        update: crust_fdsnws::index::AppendFileUpdate,
    ) -> crust_fdsnws::index::BoxFuture<'_, Result<(), crust_fdsnws::index::IndexError>> {
        self.inner.append_file_index(update)
    }

    fn delete_file(
        &self,
        file_id: i64,
    ) -> crust_fdsnws::index::BoxFuture<'_, Result<(), crust_fdsnws::index::IndexError>> {
        self.inner.delete_file(file_id)
    }

    fn delete_files_under(
        &self,
        root_id: i64,
        rel_dir: &str,
    ) -> crust_fdsnws::index::BoxFuture<'_, Result<u64, crust_fdsnws::index::IndexError>> {
        self.inner.delete_files_under(root_id, rel_dir)
    }

    fn delete_files_not_in(
        &self,
        root_id: i64,
        present_rel_paths: &std::collections::HashSet<String>,
    ) -> crust_fdsnws::index::BoxFuture<'_, Result<u64, crust_fdsnws::index::IndexError>> {
        self.inner.delete_files_not_in(root_id, present_rel_paths)
    }

    fn delete_roots_not_in(
        &self,
        active_root_ids: &std::collections::HashSet<i64>,
    ) -> crust_fdsnws::index::BoxFuture<'_, Result<u64, crust_fdsnws::index::IndexError>> {
        self.inner.delete_roots_not_in(active_root_ids)
    }

    fn count_spans(
        &self,
    ) -> crust_fdsnws::index::BoxFuture<'_, Result<u64, crust_fdsnws::index::IndexError>> {
        self.inner.count_spans()
    }

    fn query_spans(
        &self,
        query: &SpanQuery,
    ) -> crust_fdsnws::index::BoxFuture<
        '_,
        Result<Vec<crust_fdsnws::index::SpanRecord>, crust_fdsnws::index::IndexError>,
    > {
        self.query_spans_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.query_spans(query)
    }

    fn query_sections(
        &self,
        query: &SpanQuery,
    ) -> crust_fdsnws::index::BoxFuture<
        '_,
        Result<Vec<crust_fdsnws::index::SectionWithFile>, crust_fdsnws::index::IndexError>,
    > {
        self.inner.query_sections(query)
    }

    fn checkpoint(
        &self,
    ) -> crust_fdsnws::index::BoxFuture<'_, Result<(), crust_fdsnws::index::IndexError>> {
        self.inner.checkpoint()
    }
}

async fn http_get_text(app: &axum::Router, uri: &str) -> (StatusCode, String) {
    let resp = app
        .clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let body = read_body_string(resp.into_body()).await;
    (status, body)
}

#[tokio::test]
async fn span_snapshot_lifecycle_mutations_sweep_and_reload_transitions() {
    use crust_fdsnws::index::{NewArchiveFile, NewSection, NewSpan};
    use std::sync::atomic::Ordering;

    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("var/data/archive");
    fs::create_dir_all(&archive_dir).unwrap();

    let cfg = FdsnwsConfig {
        archives: vec![ArchiveConfig {
            name: "default".to_string(),
            layout: "sds".to_string(),
            path: "var/data/archive".to_string(),
            template: String::new(),
        }],
        index: IndexConfig {
            database_url: "sqlite://var/data/crust-fdsnws/availability.db".to_string(),
            subindex_secs: 3600,
            sweep_interval_secs: 1,
            watch_enabled: true,
            read_pool_size: 2,
            ..IndexConfig::default()
        },
        ..Default::default()
    };

    let bytes1 = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        "2024-02-01T00:00:00Z",
        10.0,
        100,
    );
    let file1 = write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "032",
        &bytes1,
    );

    let inner = SqlAvailabilityIndexDriver::connect(&cfg.index, Some(tmp.path()))
        .await
        .unwrap();
    let counting = Arc::new(CountingSqliteDriver {
        inner,
        query_spans_calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let driver: Arc<dyn AvailabilityIndexDriver> = counting.clone();
    let state = FdsnwsState::with_archive_base_dir(
        cfg.clone(),
        Arc::clone(&driver),
        tmp.path().to_path_buf(),
    )
    .unwrap();
    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let handle = spawn_availability_indexer(
        "crust-fdsnws".to_string(),
        Some(tmp.path().to_path_buf()),
        Arc::clone(&state),
        Arc::clone(&driver),
        reload_rx,
        shutdown_rx,
    );

    // 1. Startup reconciliation populates Span Snapshot.
    let mut ready = false;
    for _ in 0..80 {
        if state
            .snapshot()
            .span_cache
            .as_ref()
            .and_then(|c| c.snapshot())
            .is_some_and(|s| !s.is_empty())
        {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(ready, "startup reconciliation must populate Span Snapshot");

    let app = build_router(
        Arc::clone(&state),
        ListenerContext {
            scheme: "http",
            local_addr: "127.0.0.1:8080".parse().unwrap(),
        },
    );

    let calls_before = counting.query_spans_calls.load(Ordering::SeqCst);
    let (status, body) = http_get_text(&app, "/fdsnws/availability/1/query?net=IU&sta=ANMO").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("ANMO") && body.contains("BHZ"));
    let (ext_status, ext_body) =
        http_get_text(&app, "/fdsnws/availability/1/extent?net=IU&sta=ANMO").await;
    assert_eq!(ext_status, StatusCode::OK);
    assert!(ext_body.contains("2024-02-01T00:00:00"));
    assert_eq!(
        counting.query_spans_calls.load(Ordering::SeqCst),
        calls_before,
        "HTTP availability requests must be served from Span Snapshot without SQL queries"
    );

    // 2. Add a second file -> watcher indexes it and the next periodic sweep refreshes Span Snapshot.
    let bytes2 = make_mseed_v2_records(
        "IU",
        "HRV",
        "00",
        "LHZ",
        'D',
        "2024-02-01T00:00:00Z",
        1.0,
        20,
    );
    let file2 = write_sds_file(
        &archive_dir,
        "IU",
        "HRV",
        "00",
        "LHZ",
        "2024",
        "032",
        &bytes2,
    );
    let mut saw_hrv = false;
    for _ in 0..80 {
        if state
            .snapshot()
            .span_cache
            .as_ref()
            .and_then(|c| c.snapshot())
            .is_some_and(|s| s.len() >= 2)
        {
            saw_hrv = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_hrv,
        "next sweep must refresh Span Snapshot after watcher file add"
    );
    let (_, hrv_body) = http_get_text(&app, "/fdsnws/availability/1/query?sta=HRV").await;
    assert!(hrv_body.contains("HRV"));

    // 3. Append to first file -> watcher indexes it and the next periodic sweep refreshes Span Snapshot with extended end time.
    let append_bytes = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        "2024-02-01T00:00:10Z",
        10.0,
        100,
    );
    {
        let mut f = OpenOptions::new().append(true).open(&file1).unwrap();
        f.write_all(&append_bytes).unwrap();
        f.sync_all().unwrap();
    }
    let mut saw_extended = false;
    for _ in 0..80 {
        let (_, b) = http_get_text(&app, "/fdsnws/availability/1/extent?sta=ANMO").await;
        if b.contains("2024-02-01T00:00:20") {
            saw_extended = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_extended,
        "next sweep must refresh Span Snapshot after watcher file append"
    );

    // 4. Delete second file -> watcher prunes it and the next periodic sweep refreshes Span Snapshot.
    fs::remove_file(&file2).unwrap();
    let mut hrv_removed = false;
    for _ in 0..80 {
        let (st, _) = http_get_text(&app, "/fdsnws/availability/1/query?sta=HRV").await;
        if st == StatusCode::NO_CONTENT {
            hrv_removed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        hrv_removed,
        "next sweep must refresh Span Snapshot after watcher file delete"
    );

    // 5. External writer (DB update matching file1's stat so sweep sees 0 mutations) ->
    //    unconditional periodic sweep still refreshes Span Snapshot.
    let active_root =
        crust_fdsnws::index::ResolvedArchiveRoot::from_configs(&cfg.archives, Some(tmp.path()))
            .into_iter()
            .next()
            .unwrap();
    let indexed_file = driver
        .list_files_for_root(active_root.root_id)
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    driver
        .replace_file_index(
            NewArchiveFile {
                root_id: indexed_file.root_id,
                rel_path: indexed_file.rel_path,
                size_bytes: indexed_file.size_bytes,
                mtime_ns: indexed_file.mtime_ns,
                inode: indexed_file.inode,
                scanned_ns: indexed_file.scanned_ns,
                replaces: crust_fdsnws::index::ExpectedRow::Any,
            },
            vec![NewSection {
                network: "XX".to_string(),
                station: "EXTW".to_string(),
                location: "00".to_string(),
                channel: "BHZ".to_string(),
                quality: "D".to_string(),
                sample_rate: 10.0,
                format_version: 2,
                start_ns: 1_700_000_000_000_000_000,
                end_ns: 1_700_000_020_000_000_000,
                byte_offset: 0,
                byte_len: 512,
                timeindex_blob: None,
                updated_ns: 1_700_000_000_000_000_000,
                spans: vec![
                    NewSpan {
                        network: "XX".to_string(),
                        station: "EXTW".to_string(),
                        location: "00".to_string(),
                        channel: "BHZ".to_string(),
                        quality: "D".to_string(),
                        sample_rate: 10.0,
                        start_ns: 1_700_000_000_000_000_000,
                        end_ns: 1_700_000_010_000_000_000,
                        updated_ns: 1_700_000_000_000_000_000,
                    },
                    NewSpan {
                        network: "IU".to_string(),
                        station: "ANMO".to_string(),
                        location: "00".to_string(),
                        channel: "BHZ".to_string(),
                        quality: "D".to_string(),
                        sample_rate: 10.0,
                        start_ns: 1_700_000_015_000_000_000,
                        end_ns: 1_700_000_020_000_000_000,
                        updated_ns: 1_700_000_000_000_000_000,
                    },
                ],
            }],
        )
        .await
        .unwrap();

    let mut saw_external = false;
    for _ in 0..80 {
        let (st, b) = http_get_text(&app, "/fdsnws/availability/1/query?sta=EXTW").await;
        if st == StatusCode::OK && b.contains("EXTW") {
            saw_external = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_external,
        "periodic sweep must unconditionally refresh Span Snapshot for external writers"
    );

    // 6. Reload transitions:
    // 6a. Disable (max_rows = 0) clears snapshot immediately and falls back to SQL.
    let mut cfg_zero = cfg.clone();
    cfg_zero.index.span_cache_max_rows = 0;
    state.update_config(cfg_zero).unwrap();
    assert!(
        state
            .snapshot()
            .span_cache
            .as_ref()
            .unwrap()
            .snapshot()
            .is_none(),
        "reload to span_cache_max_rows = 0 must clear snapshot immediately"
    );
    let _ = reload_tx.send(1);
    let calls_before_zero = counting.query_spans_calls.load(Ordering::SeqCst);
    let (st_zero, body_zero) = http_get_text(&app, "/fdsnws/availability/1/query?sta=ANMO").await;
    assert_eq!(st_zero, StatusCode::OK);
    assert!(body_zero.contains("ANMO"));
    assert!(counting.query_spans_calls.load(Ordering::SeqCst) > calls_before_zero);

    // 6b. Re-enable (0 -> 250_000).
    state.update_config(cfg.clone()).unwrap();
    let _ = reload_tx.send(2);
    let mut reenabled = false;
    for _ in 0..60 {
        if state
            .snapshot()
            .span_cache
            .as_ref()
            .unwrap()
            .snapshot()
            .is_some_and(|s| s.len() >= 2)
        {
            reenabled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(reenabled, "reload 0 -> 250_000 must re-populate snapshot");

    // 6c. Resize below active row count (max_rows = 1, while 2 rows exist) -> clears & stays None.
    let mut cfg_small = cfg.clone();
    cfg_small.index.span_cache_max_rows = 1;
    state.update_config(cfg_small).unwrap();
    assert!(
        state
            .snapshot()
            .span_cache
            .as_ref()
            .unwrap()
            .snapshot()
            .is_none(),
        "resize below active row count must clear snapshot immediately"
    );
    let _ = reload_tx.send(3);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        state
            .snapshot()
            .span_cache
            .as_ref()
            .unwrap()
            .snapshot()
            .is_none(),
        "reload with row count > max_rows must keep snapshot None"
    );

    // 6d. Resize back above active row count (1 -> 100) -> re-populates.
    let mut cfg_fit = cfg.clone();
    cfg_fit.index.span_cache_max_rows = 100;
    state.update_config(cfg_fit).unwrap();
    let _ = reload_tx.send(4);
    let mut repopulated = false;
    for _ in 0..60 {
        if state
            .snapshot()
            .span_cache
            .as_ref()
            .unwrap()
            .snapshot()
            .is_some_and(|s| s.len() >= 2)
        {
            repopulated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(repopulated, "resize 1 -> 100 must re-populate snapshot");

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn span_snapshot_live_appends_skip_per_flush_reload_and_refresh_on_sweep() {
    use std::sync::atomic::Ordering;

    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("var/data/archive");
    fs::create_dir_all(&archive_dir).unwrap();

    let cfg = FdsnwsConfig {
        archives: vec![ArchiveConfig {
            name: "default".to_string(),
            layout: "sds".to_string(),
            path: "var/data/archive".to_string(),
            template: String::new(),
        }],
        index: IndexConfig {
            database_url: "sqlite://var/data/crust-fdsnws/availability.db".to_string(),
            subindex_secs: 3600,
            sweep_interval_secs: 3600,
            watch_enabled: true,
            watch_debounce_ms: 200,
            watch_flush_max_ms: 1000,
            read_pool_size: 2,
            ..IndexConfig::default()
        },
        ..Default::default()
    };

    let bytes0 = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        "2024-02-01T00:00:00Z",
        10.0,
        100,
    );
    let file1 = write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "032",
        &bytes0,
    );

    let inner = SqlAvailabilityIndexDriver::connect(&cfg.index, Some(tmp.path()))
        .await
        .unwrap();
    let counting = Arc::new(CountingSqliteDriver {
        inner,
        query_spans_calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let driver: Arc<dyn AvailabilityIndexDriver> = counting.clone();
    let state = FdsnwsState::with_archive_base_dir(
        cfg.clone(),
        Arc::clone(&driver),
        tmp.path().to_path_buf(),
    )
    .unwrap();
    let (reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let handle = spawn_availability_indexer(
        "crust-fdsnws".to_string(),
        Some(tmp.path().to_path_buf()),
        Arc::clone(&state),
        Arc::clone(&driver),
        reload_rx,
        shutdown_rx,
    );

    let mut ready = false;
    for _ in 0..200 {
        if state
            .snapshot()
            .span_cache
            .as_ref()
            .and_then(|c| c.snapshot())
            .is_some_and(|s| !s.is_empty())
        {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ready, "startup reconciliation must populate Span Snapshot");

    // Allow the notify watcher task to attach before starting live appends.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let reloads_after_startup = counting.query_spans_calls.load(Ordering::SeqCst);

    // Append 10 chunks (~300 ms apart, ~3 s total) to a live SDS file while sweep_interval_secs = 3600.
    for i in 1..=10u64 {
        let start_iso = format!("2024-02-01T00:{:02}:{:02}Z", (i * 10) / 60, (i * 10) % 60);
        let chunk = make_mseed_v2_records("IU", "ANMO", "00", "BHZ", 'D', &start_iso, 10.0, 100);
        let mut f = OpenOptions::new().append(true).open(&file1).unwrap();
        f.write_all(&chunk).unwrap();
        f.sync_all().unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    // Confirm the watcher actually indexed all 10 appends into SQLite without triggering snapshot reloads.
    let expected_after_10_ns = NsTime::parse_str("2024-02-01T00:01:49Z").unwrap().0;
    let mut sql_caught_up = false;
    for _ in 0..200 {
        let spans = counting
            .inner
            .query_spans(&SpanQuery::default())
            .await
            .unwrap();
        if spans.iter().any(|s| s.end_ns >= expected_after_10_ns) {
            sql_caught_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        sql_caught_up,
        "watcher must still index live appends into SQLite"
    );
    // Give any trailing debounced watcher flush time to finish before asserting zero reloads.
    tokio::time::sleep(Duration::from_millis(400)).await;

    let reloads_during_appends =
        counting.query_spans_calls.load(Ordering::SeqCst) - reloads_after_startup;
    assert_eq!(
        reloads_during_appends, 0,
        "live appends between sweeps must cause 0 full query_spans reloads (got {reloads_during_appends})"
    );

    // Switch sweep_interval_secs to 1 s via reload, then append one more chunk and verify the sweep refreshes Span Snapshot.
    let mut sweep_cfg = cfg.clone();
    sweep_cfg.index.sweep_interval_secs = 1;
    state.update_config(sweep_cfg).unwrap();
    reload_tx.send(1).unwrap();

    let mut reloaded = false;
    for _ in 0..200 {
        if counting.query_spans_calls.load(Ordering::SeqCst) > reloads_after_startup {
            reloaded = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(reloaded, "config reload must refresh Span Snapshot");
    let reloads_before_sweep = counting.query_spans_calls.load(Ordering::SeqCst);

    let chunk11 = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        "2024-02-01T00:01:50Z",
        10.0,
        100,
    );
    {
        let mut f = OpenOptions::new().append(true).open(&file1).unwrap();
        f.write_all(&chunk11).unwrap();
        f.sync_all().unwrap();
    }

    let expected_after_11_ns = NsTime::parse_str("2024-02-01T00:01:59Z").unwrap().0;
    let mut sweep_refreshed = false;
    for _ in 0..200 {
        if let Some(snap) = state
            .snapshot()
            .span_cache
            .as_ref()
            .and_then(|c| c.snapshot())
        {
            let spans = snap.query(&SpanQuery::default());
            if spans.iter().any(|s| s.end_ns >= expected_after_11_ns)
                && counting.query_spans_calls.load(Ordering::SeqCst) > reloads_before_sweep
            {
                sweep_refreshed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        sweep_refreshed,
        "1s periodic sweep must refresh Span Snapshot so newly appended data appears"
    );

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn span_snapshot_supports_max_fdsn_source_id_code_lengths() {
    use crust_fdsnws::index::query_spans_cached;
    use std::sync::atomic::Ordering;

    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("var/data/archive");
    fs::create_dir_all(&archive_dir).unwrap();

    let cfg = FdsnwsConfig {
        archives: vec![ArchiveConfig {
            name: "default".to_string(),
            layout: "sds".to_string(),
            path: "var/data/archive".to_string(),
            template: String::new(),
        }],
        index: IndexConfig {
            database_url: "sqlite://var/data/crust-fdsnws/availability.db".to_string(),
            subindex_secs: 3600,
            sweep_interval_secs: 1,
            watch_enabled: false,
            read_pool_size: 2,
            ..IndexConfig::default()
        },
        ..Default::default()
    };

    // Normal miniSEED v2 file.
    let v2_bytes = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        "2024-02-01T00:00:00Z",
        10.0,
        100,
    );
    write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "032",
        &v2_bytes,
    );

    // Valid miniSEED v3 record at FDSN Source Identifiers v1.0 maxima:
    // network = 8 chars, location = 8 chars, channel (band_source_subsource) = 9 chars.
    let long_sid = SourceId::parse("FDSN:ABCDEFGH_STA_LOCLOC12_A_XYZ_ABC").unwrap();
    let start = NsTime::parse_str("2024-02-01T00:00:00Z").unwrap();
    let mut opts = PackOptions::new(long_sid, start, 20.0);
    opts.encoding = Encoding::Int32;
    opts.record_len = 4096;
    opts.extra_json = Some(json!({ "FDSN": { "DataQuality": "D" } }));
    let samples: Vec<i32> = (0..40).map(|i| i * 2).collect();
    let (recs, packed) = pack_v3(&opts, SampleSlice::I32(&samples)).unwrap();
    assert_eq!(packed, 40);
    let v3_bytes: Vec<u8> = recs.into_iter().flatten().collect();
    write_sds_file(
        &archive_dir,
        "ABCDEFGH",
        "STA",
        "LOCLOC12",
        "A_XYZ_ABC",
        "2024",
        "032",
        &v3_bytes,
    );

    let inner = SqlAvailabilityIndexDriver::connect(&cfg.index, Some(tmp.path()))
        .await
        .unwrap();
    let counting = Arc::new(CountingSqliteDriver {
        inner,
        query_spans_calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let driver: Arc<dyn AvailabilityIndexDriver> = counting.clone();
    let state =
        FdsnwsState::with_archive_base_dir(cfg, Arc::clone(&driver), tmp.path().to_path_buf())
            .unwrap();
    let (_reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let handle = spawn_availability_indexer(
        "crust-fdsnws".to_string(),
        Some(tmp.path().to_path_buf()),
        Arc::clone(&state),
        Arc::clone(&driver),
        reload_rx,
        shutdown_rx,
    );

    let mut ready = false;
    for _ in 0..80 {
        if state
            .snapshot()
            .span_cache
            .as_ref()
            .and_then(|c| c.snapshot())
            .is_some_and(|s| !s.is_empty())
        {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        ready,
        "startup reconciliation must populate Span Snapshot when archive contains max-length FDSN Source IDs"
    );

    let calls_before = counting.query_spans_calls.load(Ordering::SeqCst);
    let cached_rows = query_spans_cached(
        &state.snapshot(),
        driver.as_ref(),
        &SpanQuery {
            exact_networks: Some(vec!["ABCDEFGH".to_string()]),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(cached_rows.len(), 1);
    assert_eq!(cached_rows[0].network, "ABCDEFGH");
    assert_eq!(cached_rows[0].station, "STA");
    assert_eq!(cached_rows[0].location, "LOCLOC12");
    assert_eq!(cached_rows[0].channel, "A_XYZ_ABC");

    let app = build_router(
        Arc::clone(&state),
        ListenerContext {
            scheme: "http",
            local_addr: "127.0.0.1:8080".parse().unwrap(),
        },
    );
    let (status, body) = http_get_text(
        &app,
        "/fdsnws/availability/1/query?net=ABCDEFGH&sta=STA&loc=LOCLOC12",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("ABCDEFGH"));
    assert!(body.contains("LOCLOC12"));
    assert!(body.contains("A_XYZ_ABC"));
    assert_eq!(
        counting.query_spans_calls.load(Ordering::SeqCst),
        calls_before,
        "availability query must be served from Span Snapshot without SQL queries"
    );

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn span_snapshot_sweep_zero_refreshes_live_appends() {
    use crust_fdsnws::index::watcher::SWEEP_ZERO_REFRESH_MS;
    use std::sync::atomic::Ordering;

    struct ResetSweepZeroRefresh(u64);
    impl Drop for ResetSweepZeroRefresh {
        fn drop(&mut self) {
            SWEEP_ZERO_REFRESH_MS.store(self.0, Ordering::SeqCst);
        }
    }

    let prev_ms = SWEEP_ZERO_REFRESH_MS.swap(500, Ordering::SeqCst);
    let _reset = ResetSweepZeroRefresh(prev_ms);
    assert_eq!(prev_ms, IndexConfig::default().sweep_interval_secs * 1000);

    let tmp = TempDir::new().unwrap();
    let archive_dir = tmp.path().join("var/data/archive");
    fs::create_dir_all(&archive_dir).unwrap();

    let cfg = FdsnwsConfig {
        archives: vec![ArchiveConfig {
            name: "default".to_string(),
            layout: "sds".to_string(),
            path: "var/data/archive".to_string(),
            template: String::new(),
        }],
        index: IndexConfig {
            database_url: "sqlite://var/data/crust-fdsnws/availability.db".to_string(),
            subindex_secs: 3600,
            sweep_interval_secs: 0,
            watch_enabled: true,
            watch_debounce_ms: 200,
            watch_flush_max_ms: 1000,
            read_pool_size: 2,
            ..IndexConfig::default()
        },
        ..Default::default()
    };

    let bytes0 = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        "2024-02-01T00:00:00Z",
        10.0,
        100,
    );
    let file1 = write_sds_file(
        &archive_dir,
        "IU",
        "ANMO",
        "00",
        "BHZ",
        "2024",
        "032",
        &bytes0,
    );

    let inner = SqlAvailabilityIndexDriver::connect(&cfg.index, Some(tmp.path()))
        .await
        .unwrap();
    let counting = Arc::new(CountingSqliteDriver {
        inner,
        query_spans_calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let driver: Arc<dyn AvailabilityIndexDriver> = counting.clone();
    let state = FdsnwsState::with_archive_base_dir(
        cfg.clone(),
        Arc::clone(&driver),
        tmp.path().to_path_buf(),
    )
    .unwrap();
    let (_reload_tx, reload_rx) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let handle = spawn_availability_indexer(
        "crust-fdsnws".to_string(),
        Some(tmp.path().to_path_buf()),
        Arc::clone(&state),
        Arc::clone(&driver),
        reload_rx,
        shutdown_rx,
    );

    let mut ready = false;
    for _ in 0..200 {
        if state
            .snapshot()
            .span_cache
            .as_ref()
            .and_then(|c| c.snapshot())
            .is_some_and(|s| !s.is_empty())
        {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ready, "startup reconciliation must populate Span Snapshot");

    // Allow the notify watcher task to attach before appending.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let reloads_after_startup = counting.query_spans_calls.load(Ordering::SeqCst);

    let chunk1 = make_mseed_v2_records(
        "IU",
        "ANMO",
        "00",
        "BHZ",
        'D',
        "2024-02-01T00:00:10Z",
        10.0,
        100,
    );
    {
        let mut f = OpenOptions::new().append(true).open(&file1).unwrap();
        f.write_all(&chunk1).unwrap();
        f.sync_all().unwrap();
    }

    let expected_end_ns = NsTime::parse_str("2024-02-01T00:00:19Z").unwrap().0;
    let mut sql_caught_up = false;
    for _ in 0..200 {
        let spans = counting
            .inner
            .query_spans(&SpanQuery::default())
            .await
            .unwrap();
        if spans.iter().any(|s| s.end_ns >= expected_end_ns) {
            sql_caught_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(sql_caught_up, "watcher must index live append into SQLite");

    // Local publication can make the append visible before the periodic SQL refresh.
    let mut refreshed = false;
    for _ in 0..60 {
        if let Some(snap) = state
            .snapshot()
            .span_cache
            .as_ref()
            .and_then(|c| c.snapshot())
        {
            let spans = snap.query(&SpanQuery::default());
            if spans.iter().any(|s| s.end_ns >= expected_end_ns)
                && counting.query_spans_calls.load(Ordering::SeqCst) > reloads_after_startup
            {
                refreshed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        refreshed,
        "sweep_interval_secs = 0 must still refresh Span Snapshot on bounded cadence"
    );

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .unwrap()
        .unwrap();
}
